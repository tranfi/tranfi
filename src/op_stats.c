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
        /* linear fallback */
        q[i] = qm + df * (q[i + d] - qm) / (double)(n[i + d] - nm);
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

static double p2_value(const p2_quantile *p) {
    if (!p->nobs) return NAN;
    if (p->nobs > 5) return p->q[2];
    /* The five initial markers still contain every observation. Their
     * middle marker is the median even for the other two quantiles. */
    double values[5];
    size_t n = (size_t)p->nobs;
    memcpy(values, p->q, n * sizeof(double));
    if (n < 5) qsort(values, n, sizeof(double), dbl_cmp);
    unsigned rank = (unsigned)(4 * p->tau * (n - 1));
    unsigned i = rank / 4;
    if (rank % 4 == 0) return values[i];
    return tf_interpolate_quarters(values[i], values[i + 1], rank % 4);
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
    /* Basic stats */
    size_t total;
    size_t count;
    double sum;
    double correction;
    double residual;
    double min;
    double max;
    int    has_numeric;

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
    /* Each requested sketch owns a contiguous array indexed by input column. */
    p2_quantile *median, *p25, *p75;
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
    if (st->layout.index[TF_STAT_MEDIAN]) {
        st->median = tf_callocarray_checked(n, sizeof(*st->median));
        if (!st->median) return TF_ERROR;
    }
    if (st->layout.index[TF_STAT_P25]) {
        st->p25 = tf_callocarray_checked(n, sizeof(*st->p25));
        if (!st->p25) return TF_ERROR;
    }
    if (st->layout.index[TF_STAT_P75]) {
        st->p75 = tf_callocarray_checked(n, sizeof(*st->p75));
        if (!st->p75) return TF_ERROR;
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
        st->accums[c].min = DBL_MAX;
        st->accums[c].max = -DBL_MAX;
        if (st->median) p2_init(&st->median[c], 0.5);
        if (st->p25) p2_init(&st->p25[c], 0.25);
        if (st->p75) p2_init(&st->p75[c], 0.75);
        if (st->reservoir) st->reservoir[c].rng = 0x12345678deadbeefULL;
    }
    return TF_OK;
}

/* Return the roundoff of an addition (Neumaier). Compensate the correction
 * too: in 1e100, 1e16, 1, -1e16, -1e100 the correction itself cancels. */
static double add_with_error(double *total, double value) {
    double prev = *total;
    double sum = prev + value;
    *total = sum;
    if (!isfinite(sum)) return 0.0;
    return fabs(prev) >= fabs(value) ? (prev - sum) + value : (value - sum) + prev;
}

static void accum_sum(col_accum *a, double value) {
    double error = add_with_error(&a->sum, value);
    if (error != 0.0) a->residual += add_with_error(&a->correction, error);
}

static void accum_numeric(stats_state *st, size_t c, double val, int64_t integer) {
    col_accum *a = &st->accums[c];
    a->has_numeric = 1;
    if (st->layout.index[TF_STAT_SUM] || st->layout.index[TF_STAT_AVG]) {
        if (integer > INT64_C(9007199254740992) || integer < -INT64_C(9007199254740992)) {
            /* Preserve all 64 input bits before cancellation. Each piece
             * converts exactly, including at the signed integer limits. */
            const int64_t base = INT64_C(1) << 32;
            accum_sum(a, (double)(integer / base) * (double)base);
            accum_sum(a, (double)(integer % base));
        } else {
            accum_sum(a, val);
        }
    }
    if (st->layout.index[TF_STAT_MIN] && val < a->min) a->min = val;
    if (st->layout.index[TF_STAT_MAX] && val > a->max) a->max = val;

    if (st->layout.index[TF_STAT_VAR] || st->layout.index[TF_STAT_STDDEV]) {
        double old_mean = a->wf_mean;
        a->wf_mean += (val - a->wf_mean) / (double)a->count;
        a->wf_m2 += (val - a->wf_mean) * (val - old_mean);
    }
    if (st->layout.index[TF_STAT_SKEWNESS] || st->layout.index[TF_STAT_KURTOSIS]) {
        double gamma = 1.0 / (double)a->count;
        double y2 = val * val;
        a->mom[0] += gamma * (val      - a->mom[0]);
        a->mom[1] += gamma * (y2       - a->mom[1]);
        a->mom[2] += gamma * (val * y2 - a->mom[2]);
        a->mom[3] += gamma * (y2 * y2  - a->mom[3]);
    }
    if (st->median) p2_update(&st->median[c], val);
    if (st->p25) p2_update(&st->p25[c], val);
    if (st->p75) p2_update(&st->p75[c], val);
    if (st->hist) hist_update(&st->hist[c], val);
    if (st->reservoir) reservoir_update(&st->reservoir[c], val);
}

/* ---- Process / Flush / Destroy ---- */

static int stats_process(tf_step *self, tf_batch *in, tf_batch **out,
                         tf_side_channels *side) {
    (void)side;
    stats_state *st = self->state;
    *out = NULL;

    /* stats_destroy owns partial initialization on every allocation failure. */
    if (!st->accums && stats_init(st, in) != TF_OK) return TF_ERROR;

    for (size_t r = 0; r < in->n_rows; r++) {
        for (size_t c = 0; c < st->n_cols && c < in->n_cols; c++) {
            col_accum *a = &st->accums[c];
            a->total++;
            if (tf_batch_is_null(in, r, c)) continue;

            a->count++;
            if (st->hll) {
                char buf[64];
                const char *text = NULL;
                if (in->col_types[c] == TF_TYPE_FLOAT64) {
                    /* The distinct sketch hashes the historical 17-digit spelling. */
                    snprintf(buf, sizeof(buf), "%.17g", tf_batch_get_float64(in, r, c));
                    text = buf;
                } else if (tf_batch_format_cell_as_string(in, r, c, TF_CELL_STRING_NUMERIC_TIME,
                                                          buf, sizeof(buf), &text) != TF_OK) {
                    return TF_ERROR;
                }
                if (text) hll_update(&st->hll[c], text);
            }
            double val;
            int64_t integer = 0;
            switch (in->col_types[c]) {
                case TF_TYPE_INT64:
                    integer = tf_batch_get_int64(in, r, c);
                    val = (double)integer;
                    break;
                case TF_TYPE_FLOAT64: val = tf_batch_get_float64(in, r, c); break;
                case TF_TYPE_DATE: val = (double)tf_batch_get_date(in, r, c); break;
                case TF_TYPE_TIMESTAMP:
                    integer = tf_batch_get_timestamp(in, r, c);
                    val = (double)integer;
                    break;
                default: continue;
            }
            accum_numeric(st, c, val, integer);
        }
    }

    return TF_OK;
}

static int stats_flush(tf_step *self, tf_batch **out, tf_side_channels *side) {
    (void)side;
    stats_state *st = self->state;
    *out = NULL;

    if (!st->accums || st->n_cols == 0) return TF_OK;

    const tf_stats_layout *layout = &st->layout;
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
        /* Combine the two leading terms first. They can cancel, leaving
         * only a residual too small to add directly to the correction. */
        double sum = a->sum;
        double error = add_with_error(&sum, a->correction);
        sum += error + a->residual;
        ci = layout->index[TF_STAT_SUM];
        if (ci) {
            if (a->has_numeric) STATS_WRITE(tf_batch_set_float64(ob, c, ci, sum));
            else STATS_WRITE(tf_batch_set_null(ob, c, ci));
        }
        ci = layout->index[TF_STAT_AVG];
        if (ci) {
            if (a->has_numeric && a->count > 0)
                STATS_WRITE(tf_batch_set_float64(ob, c, ci, sum / (double)a->count));
            else STATS_WRITE(tf_batch_set_null(ob, c, ci));
        }
        ci = layout->index[TF_STAT_MIN];
        if (ci) {
            if (a->has_numeric && a->count > 0) STATS_WRITE(tf_batch_set_float64(ob, c, ci, a->min));
            else STATS_WRITE(tf_batch_set_null(ob, c, ci));
        }
        ci = layout->index[TF_STAT_MAX];
        if (ci) {
            if (a->has_numeric && a->count > 0) STATS_WRITE(tf_batch_set_float64(ob, c, ci, a->max));
            else STATS_WRITE(tf_batch_set_null(ob, c, ci));
        }
        ci = layout->index[TF_STAT_VAR];
        if (ci) {
            if (a->has_numeric && a->count > 1)
                STATS_WRITE(tf_batch_set_float64(ob, c, ci, a->wf_m2 / (double)(a->count - 1)));
            else STATS_WRITE(tf_batch_set_null(ob, c, ci));
        }
        ci = layout->index[TF_STAT_STDDEV];
        if (ci) {
            if (a->has_numeric && a->count > 1)
                STATS_WRITE(tf_batch_set_float64(ob, c, ci, sqrt(a->wf_m2 / (double)(a->count - 1))));
            else STATS_WRITE(tf_batch_set_null(ob, c, ci));
        }
        ci = layout->index[TF_STAT_MEDIAN];
        if (ci) {
            if (a->has_numeric && a->count > 0)
                STATS_WRITE(tf_batch_set_float64(ob, c, ci, p2_value(&st->median[c])));
            else STATS_WRITE(tf_batch_set_null(ob, c, ci));
        }
        ci = layout->index[TF_STAT_P25];
        if (ci) {
            if (a->has_numeric && a->count > 0)
                STATS_WRITE(tf_batch_set_float64(ob, c, ci, p2_value(&st->p25[c])));
            else STATS_WRITE(tf_batch_set_null(ob, c, ci));
        }
        ci = layout->index[TF_STAT_P75];
        if (ci) {
            if (a->has_numeric && a->count > 0)
                STATS_WRITE(tf_batch_set_float64(ob, c, ci, p2_value(&st->p75[c])));
            else STATS_WRITE(tf_batch_set_null(ob, c, ci));
        }
        ci = layout->index[TF_STAT_SKEWNESS];
        if (ci) {
            if (a->has_numeric && a->count > 2) {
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
            if (a->has_numeric && a->count > 3) {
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
        free(st->median);
        free(st->p25);
        free(st->p75);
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
