/*
 * op_stats.c — Streaming aggregates with online algorithms.
 *
 * Config: {"stats": ["count","missing","complete_rate","sum","avg",
 *                     "min","max","var","stddev","median","p25",
 *                     "p75","skewness","kurtosis","distinct",
 *                     "hist","sample"]}
 *   or {} for default stats (count, sum, avg, min, max, var, stddev, median).
 * The scan op uses this engine with profile defaults: count, missing,
 * complete_rate, distinct, min, max, avg, stddev, p25, median, p75,
 * hist, and sample.
 *
 * Algorithms ported from OnlineStats.jl (MIT):
 *   - Welford's online variance (var, stddev)
 *   - Moments via non-central moment tracking (skewness, kurtosis)
 *   - P2 quantile — Jain-Chlamtac (median, p25, p75)
 *   - HyperLogLog cardinality estimation (distinct)
 *   - Streaming histogram with adaptive bins (hist)
 *   - Reservoir sampling — Algorithm R (sample)
 *
 * Output: long format, one row per input column.
 */

#include "internal.h"
#include "quantile.h"
#include "cJSON.h"
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <float.h>
#include <math.h>

/* ---- P2 Quantile (Jain-Chlamtac) ---- */

typedef struct {
    double q[5];       /* marker heights */
    int64_t n[5];      /* marker positions */
    double np[5];      /* desired positions */
    double dn[5];      /* increment for desired positions */
    double tau;        /* target quantile */
    int64_t nobs;
} p2_quantile;

static void p2_init(p2_quantile *p, double tau) {
    memset(p, 0, sizeof(*p));
    p->tau = tau;
    p->dn[0] = 0;
    p->dn[1] = tau / 2.0;
    p->dn[2] = tau;
    p->dn[3] = (1.0 + tau) / 2.0;
    p->dn[4] = 1.0;
}

static int dbl_cmp(const void *a, const void *b) {
    double da = *(const double *)a, db = *(const double *)b;
    return (da > db) - (da < db);
}

static void p2_interpolate(double *q, int64_t *n, int i, int d) {
    double df = (double)d;
    double qi = q[i-1], qm = q[i], qp = q[i+1];
    int64_t ni = n[i-1], nm = n[i], np = n[i+1];

    double v1 = (double)(nm - ni + d) * (qp - qm) / (double)(np - nm);
    double v2 = (double)(np - nm - d) * (qm - qi) / (double)(nm - ni);
    double qnew = qm + df / (double)(np - ni) * (v1 + v2);

    if (qi < qnew && qnew < qp) {
        q[i] = qnew;
    } else {
        /* Opposite signs can overflow the difference of two finite values. */
        double delta = q[i + d] - qm;
        double weight = df / (double)(n[i + d] - nm);
        q[i] = isfinite(delta) ? qm + df * delta / (double)(n[i + d] - nm)
                               : qm * (1.0 - weight) + q[i + d] * weight;
    }
    n[i] += d;
}

static void p2_update(p2_quantile *p, double y) {
    p->nobs++;
    if (p->nobs <= 5) {
        p->q[p->nobs - 1] = y;
        if (p->nobs == 5) {
            qsort(p->q, 5, sizeof(double), dbl_cmp);
            for (int i = 0; i < 5; i++) {
                p->n[i] = i + 1;
            }
            p->np[0] = 1;
            p->np[1] = 1 + 2 * p->tau;
            p->np[2] = 1 + 4 * p->tau;
            p->np[3] = 3 + 2 * p->tau;
            p->np[4] = 5;
        }
        return;
    }

    /* Find cell k */
    int k;
    if (y < p->q[0]) {
        p->q[0] = y;
        k = 0;
    } else if (y >= p->q[4]) {
        p->q[4] = y > p->q[4] ? y : p->q[4];
        k = 3;
    } else {
        k = 0;
        for (int i = 1; i < 5; i++) {
            if (y < p->q[i]) { k = i - 1; break; }
        }
    }

    /* Increment positions */
    for (int i = k + 1; i < 5; i++) p->n[i]++;
    for (int i = 0; i < 5; i++) p->np[i] += p->dn[i];

    /* Adjust markers 1-3 */
    for (int i = 1; i <= 3; i++) {
        double di = p->np[i] - (double)p->n[i];
        if ((di >= 1.0 && p->n[i+1] - p->n[i] > 1) ||
            (di <= -1.0 && p->n[i-1] - p->n[i] < -1)) {
            int d = di >= 0 ? 1 : -1;
            p2_interpolate(p->q, p->n, i, d);
        }
    }
}

/* The exact prefix reuses the space needed by the three streaming sketches.
 * Replay it in arrival order only when the stream outgrows the buffer. */
#define EXACT_QUARTILES 64
typedef union {
    double values[EXACT_QUARTILES];
    p2_quantile markers[3];
} quartiles;

static void update_markers(quartiles *q, const size_t *index, double value) {
    if (index[TF_STAT_MEDIAN]) p2_update(&q->markers[0], value);
    if (index[TF_STAT_P25]) p2_update(&q->markers[1], value);
    if (index[TF_STAT_P75]) p2_update(&q->markers[2], value);
}

static void start_markers(quartiles *q, const size_t *index) {
    double prefix[EXACT_QUARTILES];
    memcpy(prefix, q->values, sizeof(prefix));
    p2_init(&q->markers[0], 0.5);
    p2_init(&q->markers[1], 0.25);
    p2_init(&q->markers[2], 0.75);
    for (size_t i = 0; i < EXACT_QUARTILES; ++i) update_markers(q, index, prefix[i]);
}

static double quartile_value(const quartiles *q, size_t count, tf_stat_id id) {
    if (count > EXACT_QUARTILES) return q->markers[id - TF_STAT_MEDIAN].q[2];
    unsigned rank = (unsigned)(count - 1) * (id == TF_STAT_MEDIAN ? 2 : id == TF_STAT_P25 ? 1 : 3);
    unsigned i = rank / 4;
    if (rank % 4 == 0) return q->values[i];
    return tf_interpolate_quarters(q->values[i], q->values[i + 1], rank % 4);
}

/* ---- HyperLogLog ---- */

#define HLL_P 10
#define HLL_M (1 << HLL_P)  /* 1024 registers */

typedef struct {
    uint8_t M[HLL_M];
} hll_state;

static uint32_t hll_hash(const char *key) {
    /* MurmurHash3 finalizer-style mixing */
    uint32_t h = 0x811c9dc5u;
    for (const char *p = key; *p; p++) {
        h ^= (uint32_t)(unsigned char)*p;
        h *= 0x01000193u;
    }
    h ^= h >> 16;
    h *= 0x85ebca6bu;
    h ^= h >> 13;
    h *= 0xc2b2ae35u;
    h ^= h >> 16;
    return h;
}

static int hll_clz32(uint32_t x) {
    if (x == 0) return 32;
#if defined(__GNUC__) || defined(__clang__)
    return __builtin_clz(x);
#else
    int n = 0;
    if (!(x & 0xFFFF0000u)) { n += 16; x <<= 16; }
    if (!(x & 0xFF000000u)) { n +=  8; x <<=  8; }
    if (!(x & 0xF0000000u)) { n +=  4; x <<=  4; }
    if (!(x & 0xC0000000u)) { n +=  2; x <<=  2; }
    if (!(x & 0x80000000u)) { n +=  1; }
    return n;
#endif
}

static void hll_update(hll_state *h, const char *val) {
    uint32_t x = hll_hash(val);
    uint32_t idx = x & (HLL_M - 1);
    uint32_t w = x >> HLL_P;
    int rho = w == 0 ? (32 - HLL_P + 1) : (hll_clz32(w) - HLL_P + 1);
    if (rho < 1) rho = 1;
    if (rho > 32 - HLL_P + 1) rho = 32 - HLL_P + 1;
    if ((uint8_t)rho > h->M[idx]) h->M[idx] = (uint8_t)rho;
}

static double hll_estimate(const hll_state *h) {
    double alpha;
    if (HLL_P == 4)      alpha = 0.673;
    else if (HLL_P == 5) alpha = 0.697;
    else if (HLL_P == 6) alpha = 0.709;
    else                  alpha = 0.7213 / (1.0 + 1.079 / HLL_M);

    double sum = 0;
    int V = 0;
    for (int i = 0; i < HLL_M; i++) {
        sum += 1.0 / (1u << h->M[i]);
        if (h->M[i] == 0) V++;
    }
    double E = alpha * HLL_M * HLL_M / sum;

    /* Small/large range corrections */
    if (E <= 2.5 * HLL_M) {
        if (V > 0) return HLL_M * log((double)HLL_M / V);
        return E;
    }
    if (E <= (1.0 / 30.0) * 4294967296.0) return E;
    return -4294967296.0 * log(1.0 - E / 4294967296.0);
}

/* ---- Streaming Histogram (adaptive bins) ---- */

#define HIST_NBINS 32

typedef struct {
    double edges[HIST_NBINS + 1];
    size_t counts[HIST_NBINS];
    size_t n;
    double lo, hi;
    int    initialized;
} hist_state;

static void hist_setup_edges(hist_state *h) {
    double step = (h->hi - h->lo) / HIST_NBINS;
    for (int i = 0; i <= HIST_NBINS; i++)
        h->edges[i] = h->lo + step * i;
}

static int hist_bin(const hist_state *h, double y) {
    if (y < h->edges[0]) return -1;
    if (y >= h->edges[HIST_NBINS]) return HIST_NBINS - 1; /* last bin is closed */
    /* binary search */
    int lo = 0, hi = HIST_NBINS - 1;
    while (lo < hi) {
        int mid = (lo + hi) / 2;
        if (y < h->edges[mid + 1]) hi = mid;
        else lo = mid + 1;
    }
    return lo;
}

static void hist_expand(hist_state *h, double y) {
    if (y >= h->lo && y <= h->hi) return;

    if (y > h->hi) {
        /* Expand right: double range until y fits */
        while (y > h->hi) {
            double w = h->hi - h->lo;
            h->hi = h->lo + w * 2.0;
            /* Merge bin pairs: bins [0,1]→0, [2,3]→1, etc. */
            for (int i = 0; i < HIST_NBINS / 2; i++)
                h->counts[i] = h->counts[2*i] + h->counts[2*i + 1];
            for (int i = HIST_NBINS / 2; i < HIST_NBINS; i++)
                h->counts[i] = 0;
            hist_setup_edges(h);
        }
    } else {
        /* Expand left */
        while (y < h->lo) {
            double w = h->hi - h->lo;
            h->lo = h->hi - w * 2.0;
            for (int i = HIST_NBINS - 1; i >= HIST_NBINS / 2; i--)
                h->counts[i] = h->counts[2*(i - HIST_NBINS/2)] +
                                h->counts[2*(i - HIST_NBINS/2) + 1];
            for (int i = 0; i < HIST_NBINS / 2; i++)
                h->counts[i] = 0;
            hist_setup_edges(h);
        }
    }
}

static void hist_update(hist_state *h, double y) {
    h->n++;
    if (!h->initialized) {
        h->lo = y;
        h->hi = y;
        h->initialized = 1;
        return; /* single value, no bin yet */
    }
    if (h->lo == h->hi) {
        /* Second distinct value; retain the original point before expanding. */
        if (y == h->lo) return;
        double original = h->lo;
        if (y < h->lo) h->lo = y; else h->hi = y;
        /* Put prior observations in appropriate bin */
        double range = h->hi - h->lo;
        h->lo -= range * 0.01;
        h->hi += range * 0.01;
        hist_setup_edges(h);
        /* All prior n-1 points were the same value, assign to their bin */
        int b = hist_bin(h, original);
        if (b >= 0 && b < HIST_NBINS) h->counts[b] = h->n - 1;
        b = hist_bin(h, y);
        if (b >= 0 && b < HIST_NBINS) h->counts[b]++;
        return;
    }

    hist_expand(h, y);
    int b = hist_bin(h, y);
    if (b >= 0 && b < HIST_NBINS) h->counts[b]++;
}

/* ---- Reservoir Sample (Algorithm R) ---- */

#define RESERVOIR_K 10

typedef struct {
    double values[RESERVOIR_K];
    size_t n;
    /* Simple xorshift RNG state */
    uint64_t rng;
} reservoir_state;

static uint64_t reservoir_rand(reservoir_state *r) {
    r->rng ^= r->rng << 13;
    r->rng ^= r->rng >> 7;
    r->rng ^= r->rng << 17;
    return r->rng;
}

static void reservoir_update(reservoir_state *r, double y) {
    r->n++;
    if (r->n <= RESERVOIR_K) {
        r->values[r->n - 1] = y;
    } else {
        uint64_t j = reservoir_rand(r) % r->n;
        if (j < RESERVOIR_K) {
            r->values[j] = y;
        }
    }
}

/* ---- Per-column accumulator ---- */

typedef struct {
    double value;
    int64_t integer;
    bool integral;
} endpoint;

/* Compare rounded ties exactly, also across batches promoted from int to float.
 * INT64_MAX rounds up to 2^63, outside the range of an int64_t cast. */
static bool endpoint_less(endpoint a, endpoint b) {
    if (a.value != b.value) return a.value < b.value;
    if (a.integral && b.integral) return a.integer < b.integer;
    if (a.integral == b.integral) return false;
    if (a.value >= 0x1p63) return a.integral;
    return a.integral ? a.integer < (int64_t)b.value : (int64_t)a.value < b.integer;
}

/* Every finite binary64 is an integer multiple of 2^-1074. The largest uses
 * 2098 bits in those units. Another 64 cover a size_t count of such values.
 * Split signs so ordinary additions touch just one or two adjacent words. */
#define SUM_WORDS 34
typedef struct {
    uint64_t positive[SUM_WORDS], negative[SUM_WORDS];
    double nonfinite;
} exact_sum;

static void sum_add(exact_sum *sum, double value, int64_t integer, bool integral) {
    uint64_t magnitude, *words;
    unsigned shift;
    if (integral) {
        words = integer < 0 ? sum->negative : sum->positive;
        magnitude = integer < 0 ? 0 - (uint64_t)integer : (uint64_t)integer;
        shift = 1074;
    } else {
        uint64_t bits;
        memcpy(&bits, &value, sizeof(bits));
        unsigned exponent = (unsigned)(bits >> 52) & 2047;
        if (exponent == 2047) {
            sum->nonfinite += value;
            return;
        }
        words = bits >> 63 ? sum->negative : sum->positive;
        magnitude = bits & ((UINT64_C(1) << 52) - 1);
        if (exponent) magnitude |= UINT64_C(1) << 52;
        shift = exponent ? exponent - 1 : 0;
    }
    unsigned offset = shift % 64;
    words += shift / 64;
    uint64_t low = magnitude << offset;
    words[0] += low;
    uint64_t high = (offset ? magnitude >> (64 - offset) : 0) + (words[0] < low);
    words[1] += high;
    if (words[1] < high) {
        /* SUM_WORDS includes carry space even for SIZE_MAX copies of DBL_MAX. */
        words += 2;
        while (++(*words) == 0) ++words;
    }
}

/* Subtract once at flush, leaving the absolute difference in the larger side. */
static const uint64_t *sum_magnitude(exact_sum *sum) {
    uint64_t *big = sum->positive, *small = sum->negative;
    for (int i = SUM_WORDS - 1; i >= 0; --i) {
        if (big[i] == small[i]) continue;
        if (big[i] < small[i]) {
            big = sum->negative;
            small = sum->positive;
        }
        break;
    }
    uint64_t borrow = 0;
    for (int i = 0; i < SUM_WORDS; ++i) {
        uint64_t old = big[i];
        big[i] -= small[i] + borrow;
        borrow = old < small[i] || (old == small[i] && borrow);
    }
    return big;
}

/* Divide before rounding so a finite mean survives an overflowing total.
 * Stop at 53 significant bits (earlier for subnormals). One guard bit plus
 * the remainder and unconsumed input give round-to-nearest, ties-to-even. */
static double sum_rounded(const uint64_t *words, uint64_t divisor, bool negative) {
    uint64_t mantissa = 0, remainder = 0;
    int used = SUM_WORDS;
    while (used && !words[used - 1]) --used;
    if (!used) return 0;
    for (int bit = used * 64 - 1; bit >= -1; --bit) {
        uint64_t carry = remainder >> 63;
        remainder <<= 1;
        if (bit >= 0) remainder |= (words[bit / 64] >> (bit % 64)) & 1;
        bool digit = carry || remainder >= divisor;
        if (digit) remainder -= divisor;
        if (bit < 0 || mantissa >= (UINT64_C(1) << 52)) {
            if (digit) {
                for (int i = bit - 1; i >= 0 && !remainder; --i)
                    remainder |= (words[i / 64] >> (i % 64)) & 1;
                if (remainder || (mantissa & 1)) ++mantissa;
            }
            double result = scalbn((double)mantissa, bit + 1 - 1074);
            return negative ? -result : result;
        }
        mantissa = (mantissa << 1) | digit;
    }
    return 0;
}

typedef struct {
    /* Basic stats */
    size_t total;
    size_t count;
    endpoint min, max;
    size_t numeric_count;

    /* Welford's variance */
    double wf_mean;
    double wf_m2;      /* sum of (x - mean)^2 */

    /* Moments (non-central) for skewness/kurtosis */
    double mom[4];      /* E[X], E[X^2], E[X^3], E[X^4] */
} col_accum;

typedef struct {
    tf_stats_layout layout;
    col_accum *accums;
    char **col_names;
    size_t n_cols;
    bool integer_input, float_input;
    /* Each requested sketch owns a contiguous array indexed by input column. */
    exact_sum *sums;
    quartiles *quantiles;
    hll_state *hll;
    hist_state *hist;
    reservoir_state *reservoir;
} stats_state;

static int stats_init(stats_state *st, const tf_batch *in) {
    size_t n = in->n_cols;
    st->n_cols = n;
    st->accums = tf_callocarray_checked(n, sizeof(*st->accums));
    st->col_names = tf_callocarray_checked(n, sizeof(*st->col_names));
    if (!st->accums || !st->col_names) return TF_ERROR;
    if (st->layout.index[TF_STAT_SUM] || st->layout.index[TF_STAT_AVG]) {
        st->sums = tf_callocarray_checked(n, sizeof(*st->sums));
        if (!st->sums) return TF_ERROR;
    }
    if (st->layout.index[TF_STAT_MEDIAN] || st->layout.index[TF_STAT_P25] ||
        st->layout.index[TF_STAT_P75]) {
        st->quantiles = tf_callocarray_checked(n, sizeof(*st->quantiles));
        if (!st->quantiles) return TF_ERROR;
    }
    if (st->layout.index[TF_STAT_DISTINCT]) {
        st->hll = tf_callocarray_checked(n, sizeof(*st->hll));
        if (!st->hll) return TF_ERROR;
    }
    if (st->layout.index[TF_STAT_HIST]) {
        st->hist = tf_callocarray_checked(n, sizeof(*st->hist));
        if (!st->hist) return TF_ERROR;
    }
    if (st->layout.index[TF_STAT_SAMPLE]) {
        st->reservoir = tf_callocarray_checked(n, sizeof(*st->reservoir));
        if (!st->reservoir) return TF_ERROR;
    }
    for (size_t c = 0; c < n; ++c) {
        st->col_names[c] = tf_strdup_checked(in->col_names[c]);
        if (!st->col_names[c]) return TF_ERROR;
        if (st->reservoir) st->reservoir[c].rng = 0x12345678deadbeefULL;
    }
    return TF_OK;
}

static void accum_numeric(stats_state *st, size_t c, double val, int64_t integer, bool integral) {
    col_accum *a = &st->accums[c];
    if (st->sums) sum_add(&st->sums[c], val, integer, integral);
    endpoint point = {val, integer, integral};
    if (st->layout.index[TF_STAT_MIN] && (!a->numeric_count || endpoint_less(point, a->min)))
        a->min = point;
    if (st->layout.index[TF_STAT_MAX] && (!a->numeric_count || endpoint_less(a->max, point)))
        a->max = point;
    ++a->numeric_count;

    if (st->layout.index[TF_STAT_VAR] || st->layout.index[TF_STAT_STDDEV]) {
        double old_mean = a->wf_mean;
        a->wf_mean += (val - a->wf_mean) / (double)a->numeric_count;
        a->wf_m2 += (val - a->wf_mean) * (val - old_mean);
    }
    if (st->layout.index[TF_STAT_SKEWNESS] || st->layout.index[TF_STAT_KURTOSIS]) {
        double gamma = 1.0 / (double)a->numeric_count;
        double y2 = val * val;
        a->mom[0] += gamma * (val      - a->mom[0]);
        a->mom[1] += gamma * (y2       - a->mom[1]);
        a->mom[2] += gamma * (val * y2 - a->mom[2]);
        a->mom[3] += gamma * (y2 * y2  - a->mom[3]);
    }
    if (st->quantiles) {
        quartiles *q = &st->quantiles[c];
        if (a->numeric_count <= EXACT_QUARTILES) {
            q->values[a->numeric_count - 1] = val;
        } else {
            if (a->numeric_count == EXACT_QUARTILES + 1) start_markers(q, st->layout.index);
            update_markers(q, st->layout.index, val);
        }
    }
    if (st->hist) hist_update(&st->hist[c], val);
    if (st->reservoir) reservoir_update(&st->reservoir[c], val);
}

/* ---- Process / Flush / Destroy ---- */

/* Write backwards into at least 21 bytes. Unsigned negation covers INT64_MIN. */
static const char *decimal_integer(char *end, int64_t value) {
    uint64_t n = value < 0 ? 0 - (uint64_t)value : (uint64_t)value;
    *--end = '\0';
    do {
        *--end = (char)('0' + n % 10);
        n /= 10;
    } while (n);
    if (value < 0) *--end = '-';
    return end;
}

static int stats_process(tf_step *self, tf_batch *in, tf_batch **out,
                         tf_side_channels *side) {
    (void)side;
    stats_state *st = self->state;
    *out = NULL;

    /* stats_destroy owns partial initialization on every allocation failure. */
    if (!st->accums && stats_init(st, in) != TF_OK) return TF_ERROR;

    for (size_t c = 0; c < st->n_cols && c < in->n_cols; ++c) {
        col_accum *a = &st->accums[c];
        tf_type type = in->col_types[c];
        st->integer_input |= tf_stats_integral(type);
        st->float_input |= type == TF_TYPE_FLOAT64;
        a->total += in->n_rows;
        for (size_t r = 0; r < in->n_rows; ++r) {
            if (tf_batch_is_null(in, r, c)) continue;
            a->count++;
            int64_t integer = 0;
            double val = 0;
            if (type == TF_TYPE_INT64) integer = tf_batch_get_int64(in, r, c);
            else if (type == TF_TYPE_FLOAT64) val = tf_batch_get_float64(in, r, c);
            else if (type == TF_TYPE_DATE) integer = tf_batch_get_date(in, r, c);
            else if (type == TF_TYPE_TIMESTAMP) integer = tf_batch_get_timestamp(in, r, c);
            if (st->hll) {
                char buf[64];
                const char *text = NULL;
                /* Preserve the historical decimal spelling used by the sketch. */
                if (type == TF_TYPE_INT64) {
                    text = decimal_integer(buf + sizeof(buf), integer);
                } else if (type == TF_TYPE_FLOAT64) {
                    snprintf(buf, sizeof(buf), "%.17g", tf_float_key(val));
                    text = buf;
                } else if (tf_batch_format_cell_as_string(in, r, c, TF_CELL_STRING_NUMERIC_TIME,
                                                          buf, sizeof(buf), &text) != TF_OK) {
                    return TF_ERROR;
                }
                if (text) hll_update(&st->hll[c], text);
            }
            if (type == TF_TYPE_FLOAT64) accum_numeric(st, c, val, 0, false);
            else if (tf_stats_integral(type)) accum_numeric(st, c, (double)integer, integer, true);
        }
    }

    return TF_OK;
}

/* One metric spans all input columns. Mixed endpoints can share float64
 * only when every integer stays within its consecutive integer range. */
static tf_type endpoint_type(const stats_state *st, tf_stat_id id) {
    if (!st->integer_input) return TF_TYPE_FLOAT64;
    if (!st->float_input) return TF_TYPE_INT64;
    for (size_t c = 0; c < st->n_cols; ++c) {
        const col_accum *a = &st->accums[c];
        if (!a->numeric_count) continue;
        endpoint e = id == TF_STAT_MIN ? a->min : a->max;
        if (e.integral && (e.integer > INT64_C(9007199254740991)
                         || e.integer < -INT64_C(9007199254740991))) return TF_TYPE_STRING;
    }
    return TF_TYPE_FLOAT64;
}

static int write_endpoint(tf_batch *out, size_t row, size_t col, endpoint e) {
    if (out->col_types[col] == TF_TYPE_INT64) return tf_batch_set_int64(out, row, col, e.integer);
    if (out->col_types[col] == TF_TYPE_FLOAT64) return tf_batch_set_float64(out, row, col, e.value);
    char buf[64];
    if (e.integral) return tf_batch_set_string(out, row, col, decimal_integer(buf + sizeof(buf), e.integer));
    if (tf_format_float64(buf, sizeof(buf), e.value) != TF_OK) return TF_ERROR;
    return tf_batch_set_string(out, row, col, buf);
}

static int stats_flush(tf_step *self, tf_batch **out, tf_side_channels *side) {
    (void)side;
    stats_state *st = self->state;
    *out = NULL;

    if (!st->accums || st->n_cols == 0) return TF_OK;

    tf_stats_layout *layout = &st->layout;
    for (tf_stat_id id = TF_STAT_MIN; id <= TF_STAT_MAX; ++id) {
        if (layout->index[id]) layout->types[layout->index[id]] = endpoint_type(st, id);
    }
    tf_batch *ob = tf_batch_create(layout->n_cols, st->n_cols);
    if (!ob) return TF_ERROR;
    int rc = TF_ERROR;
#define STATS_WRITE(expr) do { if ((expr) != TF_OK) goto done; } while (0)
    for (size_t i = 0; i < layout->n_cols; ++i)
        STATS_WRITE(tf_batch_set_schema(ob, i, layout->names[i], layout->types[i]));

    /* One row per input column */
    for (size_t c = 0; c < st->n_cols; c++) {
        STATS_WRITE(tf_batch_ensure_capacity(ob, c + 1));
        STATS_WRITE(tf_batch_set_string(ob, c, 0, st->col_names[c]));

        col_accum *a = &st->accums[c];

        size_t ci;
        ci = layout->index[TF_STAT_COUNT];
        if (ci) {
            STATS_WRITE(tf_batch_set_int64(ob, c, ci, (int64_t)a->count));
        }
        ci = layout->index[TF_STAT_MISSING];
        if (ci) {
            size_t missing = a->total >= a->count ? a->total - a->count : 0;
            STATS_WRITE(tf_batch_set_int64(ob, c, ci, (int64_t)missing));
        }
        ci = layout->index[TF_STAT_COMPLETE_RATE];
        if (ci) {
            if (a->total > 0) {
                STATS_WRITE(tf_batch_set_float64(ob, c, ci, (double)a->count / (double)a->total));
            } else {
                STATS_WRITE(tf_batch_set_null(ob, c, ci));
            }
        }
        if (st->sums) {
            exact_sum *sum = &st->sums[c];
            const uint64_t *words = sum_magnitude(sum);
            for (tf_stat_id id = TF_STAT_SUM; id <= TF_STAT_AVG; ++id) {
                ci = layout->index[id];
                if (!ci) continue;
                if (!a->numeric_count) {
                    STATS_WRITE(tf_batch_set_null(ob, c, ci));
                    continue;
                }
                double value = isfinite(sum->nonfinite)
                    ? sum_rounded(words, id == TF_STAT_SUM ? 1 : a->numeric_count, words == sum->negative)
                    : sum->nonfinite;
                STATS_WRITE(tf_batch_set_float64(ob, c, ci, value));
            }
        }
        for (tf_stat_id id = TF_STAT_MIN; id <= TF_STAT_MAX; ++id) {
            ci = layout->index[id];
            if (!ci) continue;
            if (a->numeric_count) STATS_WRITE(write_endpoint(ob, c, ci, id == TF_STAT_MIN ? a->min : a->max));
            else STATS_WRITE(tf_batch_set_null(ob, c, ci));
        }
        ci = layout->index[TF_STAT_VAR];
        if (ci) {
            if (a->numeric_count > 1)
                STATS_WRITE(tf_batch_set_float64(ob, c, ci, a->wf_m2 / (double)(a->numeric_count - 1)));
            else STATS_WRITE(tf_batch_set_null(ob, c, ci));
        }
        ci = layout->index[TF_STAT_STDDEV];
        if (ci) {
            if (a->numeric_count > 1)
                STATS_WRITE(tf_batch_set_float64(ob, c, ci, sqrt(a->wf_m2 / (double)(a->numeric_count - 1))));
            else STATS_WRITE(tf_batch_set_null(ob, c, ci));
        }
        if (st->quantiles) {
            quartiles *q = &st->quantiles[c];
            if (a->numeric_count && a->numeric_count <= EXACT_QUARTILES)
                qsort(q->values, a->numeric_count, sizeof(double), dbl_cmp);
            for (tf_stat_id id = TF_STAT_MEDIAN; id <= TF_STAT_P75; ++id) {
                ci = layout->index[id];
                if (!ci) continue;
                if (a->numeric_count)
                    STATS_WRITE(tf_batch_set_float64(ob, c, ci, quartile_value(q, a->numeric_count, id)));
                else STATS_WRITE(tf_batch_set_null(ob, c, ci));
            }
        }
        ci = layout->index[TF_STAT_SKEWNESS];
        if (ci) {
            if (a->numeric_count > 2) {
                double m1 = a->mom[0], m2 = a->mom[1], m3 = a->mom[2];
                double vr = m2 - m1 * m1;
                if (vr > 1e-15) {
                    double sk = (m3 - 3.0*m1*vr - m1*m1*m1) / pow(vr, 1.5);
                    STATS_WRITE(tf_batch_set_float64(ob, c, ci, sk));
                } else {
                    STATS_WRITE(tf_batch_set_float64(ob, c, ci, 0.0));
                }
            } else STATS_WRITE(tf_batch_set_null(ob, c, ci));
        }
        ci = layout->index[TF_STAT_KURTOSIS];
        if (ci) {
            if (a->numeric_count > 3) {
                double m1 = a->mom[0], m2 = a->mom[1];
                double m3 = a->mom[2], m4 = a->mom[3];
                double vr = m2 - m1 * m1;
                if (vr > 1e-15) {
                    double kt = (m4 - 4.0*m1*m3 + 6.0*m1*m1*m2
                                 - 3.0*m1*m1*m1*m1) / (vr*vr) - 3.0;
                    STATS_WRITE(tf_batch_set_float64(ob, c, ci, kt));
                } else {
                    STATS_WRITE(tf_batch_set_float64(ob, c, ci, 0.0));
                }
            } else STATS_WRITE(tf_batch_set_null(ob, c, ci));
        }
        ci = layout->index[TF_STAT_DISTINCT];
        if (ci) {
            if (a->count > 0)
                STATS_WRITE(tf_batch_set_int64(ob, c, ci, (int64_t)round(hll_estimate(&st->hll[c]))));
            else STATS_WRITE(tf_batch_set_null(ob, c, ci));
        }
        ci = layout->index[TF_STAT_HIST];
        if (ci) {
            hist_state *hist = &st->hist[c];
            if (hist->n > 1) {
                /* Format: "lo:hi:c1,c2,...,cN" */
                char buf[1024];
                if (hist->lo == hist->hi) {
                    double value = hist->lo;
                    double width = fmax(0.5, fabs(value) * 0.01);
                    hist->lo = value - width;
                    hist->hi = value + width;
                    hist_setup_edges(hist);
                    hist->counts[hist_bin(hist, value)] = hist->n;
                }
                char lo[64], hi[64];
                STATS_WRITE(tf_format_float64(lo, sizeof(lo), hist->edges[0]));
                STATS_WRITE(tf_format_float64(hi, sizeof(hi), hist->edges[HIST_NBINS]));
                int pos = snprintf(buf, sizeof(buf), "%s:%s:", lo, hi);
                for (int b = 0; b < HIST_NBINS && pos < (int)sizeof(buf) - 16; b++) {
                    if (b > 0) buf[pos++] = ',';
                    pos += snprintf(buf + pos, sizeof(buf) - pos, "%zu", hist->counts[b]);
                }
                STATS_WRITE(tf_batch_set_string(ob, c, ci, buf));
            } else {
                STATS_WRITE(tf_batch_set_null(ob, c, ci));
            }
        }
        ci = layout->index[TF_STAT_SAMPLE];
        if (ci) {
            reservoir_state *reservoir = &st->reservoir[c];
            if (reservoir->n > 0) {
                char buf[512];
                int pos = 0;
                size_t k = reservoir->n < RESERVOIR_K ? reservoir->n : RESERVOIR_K;
                for (size_t s = 0; s < k && pos < (int)sizeof(buf) - 32; s++) {
                    if (s > 0) buf[pos++] = ',';
                    pos += snprintf(buf + pos, sizeof(buf) - pos,
                                    "%.6g", reservoir->values[s]);
                }
                STATS_WRITE(tf_batch_set_string(ob, c, ci, buf));
            } else {
                STATS_WRITE(tf_batch_set_null(ob, c, ci));
            }
        }
        STATS_WRITE(tf_batch_expose_row(ob, c));
    }

    *out = ob;
    ob = NULL;
    rc = TF_OK;

done:
    if (ob) tf_batch_free(ob);
#undef STATS_WRITE
    return rc;
}

static void stats_destroy(tf_step *self) {
    stats_state *st = self->state;
    if (st) {
        if (st->col_names) {
            for (size_t c = 0; c < st->n_cols; ++c) free(st->col_names[c]);
        }
        free(st->col_names);
        free(st->accums);
        free(st->sums);
        free(st->quantiles);
        free(st->hll);
        free(st->hist);
        free(st->reservoir);
        free(st);
    }
    free(self);
}

static const struct {
    const char *name;
    const char *alias;
    tf_type type;
    int basic, scan;
} stats_fields[TF_STAT_N] = {
    [TF_STAT_COLUMN]         = {"column", NULL, TF_TYPE_STRING, 0, 0},
    [TF_STAT_COUNT]          = {"count", NULL, TF_TYPE_INT64, 1, 1},
    [TF_STAT_MISSING]        = {"missing", NULL, TF_TYPE_INT64, 0, 1},
    [TF_STAT_COMPLETE_RATE]  = {"complete_rate", NULL, TF_TYPE_FLOAT64, 0, 1},
    [TF_STAT_SUM]            = {"sum", NULL, TF_TYPE_FLOAT64, 1, 0},
    [TF_STAT_AVG]            = {"avg", "mean", TF_TYPE_FLOAT64, 1, 1},
    [TF_STAT_MIN]            = {"min", NULL, TF_TYPE_FLOAT64, 1, 1},
    [TF_STAT_MAX]            = {"max", NULL, TF_TYPE_FLOAT64, 1, 1},
    [TF_STAT_VAR]            = {"var", "variance", TF_TYPE_FLOAT64, 1, 0},
    [TF_STAT_STDDEV]         = {"stddev", "sd", TF_TYPE_FLOAT64, 1, 1},
    [TF_STAT_MEDIAN]         = {"median", NULL, TF_TYPE_FLOAT64, 1, 1},
    [TF_STAT_P25]            = {"p25", "q1", TF_TYPE_FLOAT64, 0, 1},
    [TF_STAT_P75]            = {"p75", "q3", TF_TYPE_FLOAT64, 0, 1},
    [TF_STAT_SKEWNESS]       = {"skewness", "skew", TF_TYPE_FLOAT64, 0, 0},
    [TF_STAT_KURTOSIS]       = {"kurtosis", "kurt", TF_TYPE_FLOAT64, 0, 0},
    [TF_STAT_DISTINCT]       = {"distinct", NULL, TF_TYPE_INT64, 0, 1},
    [TF_STAT_HIST]           = {"hist", NULL, TF_TYPE_STRING, 0, 1},
    [TF_STAT_SAMPLE]         = {"sample", NULL, TF_TYPE_STRING, 0, 1},
};

static tf_stat_id stats_find(const char *name) {
    for (size_t i = 1; i < TF_STAT_N; i++) {
        if (!strcmp(name, stats_fields[i].name) ||
            (stats_fields[i].alias && !strcmp(name, stats_fields[i].alias))) return (tf_stat_id)i;
    }
    return TF_STAT_COLUMN;
}

int tf_stats_name_valid(const char *name) {
    return stats_find(name) != TF_STAT_COLUMN;
}

void tf_stats_select(tf_stats_layout *layout, const cJSON *args, int scan) {
    const cJSON *list = cJSON_GetObjectItemCaseSensitive(args, "stats");
    *layout = (tf_stats_layout){0};
    if (cJSON_IsArray(list)) {
        const cJSON *item;
        cJSON_ArrayForEach(item, list) {
            if (cJSON_IsString(item)) layout->index[stats_find(item->valuestring)] = 1;
        }
    } else {
        for (size_t i = 1; i < TF_STAT_N; ++i)
            layout->index[i] = scan ? stats_fields[i].scan : stats_fields[i].basic;
    }
    for (size_t i = 0; i < TF_STAT_N; ++i) {
        if (i && !layout->index[i]) continue;
        size_t col = layout->n_cols++;
        layout->index[i] = col;
        layout->names[col] = stats_fields[i].name;
        layout->types[col] = stats_fields[i].type;
    }
}

static tf_step *stats_create_common(const cJSON *args, int scan_defaults) {
    stats_state *st = tf_callocarray_checked(1, sizeof(stats_state));
    if (!st) return NULL;
    tf_stats_select(&st->layout, args, scan_defaults);

    tf_step *step = tf_callocarray_checked(1, sizeof(tf_step));
    if (!step) { free(st); return NULL; }
    step->process = stats_process;
    step->flush = stats_flush;
    step->destroy = stats_destroy;
    step->state = st;
    return step;
}

tf_step *tf_stats_create(const cJSON *args) {
    return stats_create_common(args, 0);
}

tf_step *tf_scan_create(const cJSON *args) {
    return stats_create_common(args, 1);
}
