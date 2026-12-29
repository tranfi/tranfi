#ifndef TF_AGGREGATE_H
#define TF_AGGREGATE_H

#include <ctype.h>
#include <errno.h>
#include <math.h>
#include <stdint.h>
#include <stdlib.h>

/* Neumaier summation retains small terms across cancellation. Combine the
 * two parts only when emitting a result, never when resuming a stream. */
static inline void tf_sum_add(double *value, double *correction, double v) {
    double sum = *value + v;
    if (isfinite(sum)) {
        *correction += fabs(*value) >= fabs(v)
            ? (*value - sum) + v : (v - sum) + *value;
    }
    *value = sum;
}

/* Binary64 rounding loses at most 10 low bits of an int64. Avoid a
 * conversion outside int64 range when INT64_MAX rounds up to 2^63. */
static inline int16_t tf_integer_roundoff(int64_t integer) {
    double v = (double)integer;
    return (int16_t)(v == 0x1p63 ? (integer - INT64_MAX) - 1 : integer - (int64_t)v);
}

static inline void tf_sum_add_integer(double *value, double *correction, int64_t integer) {
    tf_sum_add(value, correction, (double)integer);
    int16_t residual = tf_integer_roundoff(integer);
    if (residual) tf_sum_add(value, correction, (double)residual);
}

/* strtod can signal underflow for a representable nonzero subnormal.
 * Callers check their own token boundaries and nonfinite literal policy. */
static inline int tf_strtod_in_range(const char *s, char **end, double *out) {
    errno = 0;
    *out = strtod(s, end);
    return !errno || (errno == ERANGE && isfinite(*out) && *out != 0.0);
}

static inline int tf_parse_aggregate_number(const char *s, double *out) {
    if (!s) return 0;
    while (*s && isspace((unsigned char)*s)) s++;
    if (!*s) return 0;
    char *end;
    double v;
    if (!tf_strtod_in_range(s, &end, &v) || end == s || !isfinite(v)) return 0;
    while (*end && isspace((unsigned char)*end)) end++;
    if (*end != '\0') return 0;
    *out = v;
    return 1;
}

#endif
