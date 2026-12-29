#ifndef TF_MOMENTS_H
#define TF_MOMENTS_H

#include "aggregate.h"
#include <stdbool.h>

/* The low part holds the integer bits lost on conversion to double. */
typedef struct {
    double value;
    int16_t low;
} tf_point;

typedef struct {
    tf_point origin;
    int exponent;
    double mean, m2, m3, m4;
} tf_moments;

static inline double tf_point_delta(tf_point x, tf_point origin, int exponent) {
    double diff = x.value - origin.value + (x.low - origin.low);
    if (!exponent) return diff;
    if (isfinite(diff)) return scalbn(diff, -exponent);
    return scalbn(x.value, -exponent) - scalbn(origin.value, -exponent);
}

/* Work in units of 2^exponent about the first value. The fourth powers
 * of offsets up to 2^200 still leave room for a 64-bit observation count.
 * A tiny first nonzero difference needs scaling before taking powers too. */
static inline double tf_moments_offset(tf_moments *m, tf_point point) {
    double x = tf_point_delta(point, m->origin, m->exponent);
    if (fabs(x) > 0x1p200 || (m->m2 == 0 && x != 0 && fabs(x) < 0x1p-200)) {
        double diff = tf_point_delta(point, m->origin, 0);
        int e = isfinite(diff) ? ilogb(fabs(diff)) : 1024;
        int k = m->exponent - e;
        m->mean = scalbn(m->mean, k);
        m->m2 = scalbn(m->m2, 2 * k);
        m->m3 = scalbn(m->m3, 3 * k);
        m->m4 = scalbn(m->m4, 4 * k);
        m->exponent = e;
        x = tf_point_delta(point, m->origin, e);
    }
    return x;
}

static inline void tf_moments_push(tf_moments *m, uint64_t count, tf_point point, bool higher) {
    if (count == 1) {
        m->origin = point;
        return;
    }
    double x = tf_moments_offset(m, point);
    double n = (double)count;
    double delta = x - m->mean;
    double d = delta / n;
    double term = delta * d * (n - 1);
    /* M4 and M3 need the previous lower central moments. */
    if (higher) {
        m->m4 += term * d * d * (n*n - 3*n + 3) + 6*d*d*m->m2 - 4*d*m->m3;
        m->m3 += term * d * (n - 2) - 3*d*m->m2;
    }
    m->m2 += term;
    m->mean += d;
}

#endif
