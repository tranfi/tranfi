#ifndef TRANFI_QUANTILE_H
#define TRANFI_QUANTILE_H

#include <float.h>
#include <math.h>

/* Interpolate in quarters. Scaling the weights to integers before the final
 * division avoids rounding subnormal contributions to zero independently.
 * For large endpoints, divide first so the weighted sum cannot overflow. */
static inline double tf_interpolate_quarters(double lower, double upper, unsigned quarters) {
    if (lower == upper) return lower == 0.0 ? 0.0 : lower;
    if (fabs(lower) <= DBL_MAX / 4.0 && fabs(upper) <= DBL_MAX / 4.0)
        return (lower * (4 - quarters) + upper * quarters) / 4.0;
    double fraction = (double)quarters / 4.0;
    return lower * (1.0 - fraction) + upper * fraction;
}

#endif
