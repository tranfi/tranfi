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
 *   - HyperLogLog cardinality estimation (distinct)
 *   - Streaming histogram with adaptive bins (hist)
 *   - Reservoir sampling — Algorithm R (sample)
 *
 * Output: long format, one row per input column.
 */

#include "internal.h"
#include "quantile.h"
#include "moments.h"
#include "exact_sum.h"
#include "cJSON.h"
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <float.h>
#include <math.h>

/* Each level stores observations of equal weight. On overflow sort the
 * level and promote alternate observations, each with twice the weight.
 * Flip the starting parity at each compaction to avoid a persistent bias
 * on ordered input. A nonzero exact_limit disables compaction. */
#define QUARTILE_BLOCK 256
typedef struct quartiles {
    double *values;
    size_t count, capacity, cursor;
    unsigned parity;
    struct quartiles *next;
} quartiles;

static int dbl_cmp(const void *a, const void *b) {
    double da = *(const double *)a, db = *(const double *)b;
    return (da > db) - (da < db);
}

/* The hot path always sorts a power-of-two block. Merge adjacent runs
 * using one shared half-block. Once the left run is empty the remaining
 * right-hand values are already in place. */
static void sort_block(double *a, double *tmp, size_t n) {
    if (n <= 16) {
        for (size_t i = 1; i < n; ++i) {
            double x = a[i];
            size_t j = i;
            while (j && a[j - 1] > x) {
                a[j] = a[j - 1];
                --j;
            }
            a[j] = x;
        }
        return;
    }
    size_t m = n / 2;
    sort_block(a, tmp, m);
    sort_block(a + m, tmp, m);
    if (a[m - 1] <= a[m]) return;
    memcpy(tmp, a, m * sizeof(double));
    size_t i = 0, j = m, k = 0;
    while (i < m)
        a[k++] = j == n || tmp[i] <= a[j] ? tmp[i++] : a[j++];
}

static int retain_quartile(quartiles *q, size_t limit, double value, const char *name) {
    if (limit && q->count == limit) {
        char error[256];
        snprintf(error, sizeof(error), "column '%.128s' exceeds quartile exact_limit=%zu", name, limit);
        tf_set_last_error(error);
        return TF_ERROR;
    }
    if (!limit && q->count == QUARTILE_BLOCK) {
        if (!q->next) {
            q->next = tf_callocarray_checked(1, sizeof(*q));
            if (!q->next) return TF_ERROR;
        }
        double tmp[QUARTILE_BLOCK / 2];
        sort_block(q->values, tmp, QUARTILE_BLOCK);
        for (size_t i = q->parity; i < q->count; i += 2)
            if (retain_quartile(q->next, 0, q->values[i], name) != TF_OK) return TF_ERROR;
        q->parity ^= 1;
        q->count = 0;
    }
    if (q->count == q->capacity) {
        size_t cap = q->capacity ? q->capacity * 2 : 64;
        if (limit && cap > limit) cap = limit;
        double *values = tf_reallocarray_checked(q->values, cap, sizeof(double));
        if (!values) return TF_ERROR;
        q->values = values;
        q->capacity = cap;
    }
    q->values[q->count++] = value;
    return TF_OK;
}

/* Merge only the retained values. A level k entry occupies 2^k ranks. */
static double quartile_at(quartiles *q, size_t rank) {
    if (!q->next) return q->values[rank];
    for (quartiles *p = q; p; p = p->next) p->cursor = 0;
    for (;;) {
        quartiles *first = NULL;
        size_t weight = 1, step = 1;
        for (quartiles *p = q; p; p = p->next, step *= 2) {
            if (p->cursor == p->count) continue;
            if (!first || p->values[p->cursor] < first->values[first->cursor]) {
                first = p;
                weight = step;
            }
        }
        if (rank < weight) return first->values[first->cursor];
        rank -= weight;
        first->cursor++;
    }
}

static double quartile_value(quartiles *q, size_t count, tf_stat_id id) {
    unsigned fraction;
    size_t rank = tf_quarter_rank(count, id == TF_STAT_MEDIAN ? 2 : id == TF_STAT_P25 ? 1 : 3, &fraction);
    double lower = quartile_at(q, rank);
    return fraction ? tf_interpolate_quarters(lower, quartile_at(q, rank + 1), fraction) : lower;
}

static void quartiles_free(quartiles *q) {
    if (q->next) quartiles_free(q->next);
    free(q->next);
    free(q->values);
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

typedef struct {
    /* Basic stats */
    size_t total;
    size_t count;
    endpoint min, max;
    size_t numeric_count;

    tf_moments moments;
} col_accum;

typedef struct {
    tf_stats_layout layout;
    col_accum *accums;
    char **col_names;
    size_t n_cols;
    bool integer_input, float_input;
    /* Each requested sketch owns a contiguous array indexed by input column. */
    tf_exact_sum *sums;
    quartiles *quantiles;
    size_t exact_limit;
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

static int accum_numeric(stats_state *st, size_t c, double val, int64_t integer, bool integral) {
    col_accum *a = &st->accums[c];
    if (st->sums) tf_exact_sum_add(&st->sums[c], val, integer, integral, 0);
    endpoint point = {val, integer, integral};
    if (st->layout.index[TF_STAT_MIN] && (!a->numeric_count || endpoint_less(point, a->min)))
        a->min = point;
    if (st->layout.index[TF_STAT_MAX] && (!a->numeric_count || endpoint_less(a->max, point)))
        a->max = point;
    if (st->quantiles &&
        retain_quartile(&st->quantiles[c], st->exact_limit, val, st->col_names[c]) != TF_OK)
        return TF_ERROR;
    ++a->numeric_count;

    bool higher = st->layout.index[TF_STAT_SKEWNESS] || st->layout.index[TF_STAT_KURTOSIS];
    if (higher || st->layout.index[TF_STAT_VAR] || st->layout.index[TF_STAT_STDDEV]) {
        tf_point x = {val, integral ? tf_integer_roundoff(integer) : 0};
        tf_moments_push(&a->moments, a->numeric_count, x, higher);
    }
    if (st->hist) hist_update(&st->hist[c], val);
    if (st->reservoir) reservoir_update(&st->reservoir[c], val);
    return TF_OK;
}

/* ---- Process / Flush / Destroy ---- */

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
                    text = tf_decimal_integer(buf + sizeof(buf), integer);
                } else if (type == TF_TYPE_FLOAT64) {
                    snprintf(buf, sizeof(buf), "%.17g", tf_float_key(val));
                    text = buf;
                } else if (tf_batch_format_cell_as_string(in, r, c, TF_CELL_STRING_NUMERIC_TIME,
                                                          buf, sizeof(buf), &text) != TF_OK) {
                    return TF_ERROR;
                }
                if (text) hll_update(&st->hll[c], text);
            }
            bool integral = tf_stats_integral(type);
            if ((integral || type == TF_TYPE_FLOAT64) &&
                accum_numeric(st, c, integral ? (double)integer : val, integer, integral) != TF_OK)
                return TF_ERROR;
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
    if (e.integral) return tf_batch_set_string(out, row, col, tf_decimal_integer(buf + sizeof(buf), e.integer));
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
            tf_exact_sum *sum = &st->sums[c];
            const uint64_t *words = tf_exact_sum_magnitude(sum);
            for (tf_stat_id id = TF_STAT_SUM; id <= TF_STAT_AVG; ++id) {
                ci = layout->index[id];
                if (!ci) continue;
                if (!a->numeric_count) {
                    STATS_WRITE(tf_batch_set_null(ob, c, ci));
                    continue;
                }
                double value = isfinite(sum->nonfinite)
                    ? tf_exact_sum_rounded(words, id == TF_STAT_SUM ? 1 : a->numeric_count, words == sum->negative, 0)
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
        const tf_moments *m = &a->moments;
        ci = layout->index[TF_STAT_VAR];
        if (ci) {
            if (a->numeric_count > 1)
                STATS_WRITE(tf_batch_set_float64(ob, c, ci, scalbn(m->m2 / (double)(a->numeric_count - 1), 2 * m->exponent)));
            else STATS_WRITE(tf_batch_set_null(ob, c, ci));
        }
        ci = layout->index[TF_STAT_STDDEV];
        if (ci) {
            if (a->numeric_count > 1)
                STATS_WRITE(tf_batch_set_float64(ob, c, ci, scalbn(sqrt(m->m2 / (double)(a->numeric_count - 1)), m->exponent)));
            else STATS_WRITE(tf_batch_set_null(ob, c, ci));
        }
        if (st->quantiles) {
            quartiles *q = &st->quantiles[c];
            for (quartiles *p = q; p; p = p->next)
                if (p->count) qsort(p->values, p->count, sizeof(double), dbl_cmp);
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
                double sk = m->m2 > 0 ? sqrt((double)a->numeric_count) *
                    (m->m3 / m->m2) / sqrt(m->m2) : 0;
                STATS_WRITE(tf_batch_set_float64(ob, c, ci, sk));
            } else STATS_WRITE(tf_batch_set_null(ob, c, ci));
        }
        ci = layout->index[TF_STAT_KURTOSIS];
        if (ci) {
            if (a->numeric_count > 3) {
                double kt = m->m2 > 0 ? (double)a->numeric_count *
                    (m->m4 / m->m2) / m->m2 - 3.0 : 0;
                STATS_WRITE(tf_batch_set_float64(ob, c, ci, kt));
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
        if (st->quantiles)
            for (size_t c = 0; c < st->n_cols; ++c) quartiles_free(&st->quantiles[c]);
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
    if (tf_stats_exact_limit(args, &st->exact_limit) < 0) {
        free(st);
        return NULL;
    }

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
