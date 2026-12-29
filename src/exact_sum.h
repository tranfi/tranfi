#ifndef TF_EXACT_SUM_H
#define TF_EXACT_SUM_H

#include <math.h>
#include <stdbool.h>
#include <stdint.h>
#include <string.h>

/* Every finite binary64 is an integer multiple of 2^-1074. The largest uses
 * 2098 bits in those units. Another 64 cover a size_t count of such values.
 * Split signs so ordinary additions touch just one or two adjacent words. */
#define TF_SUM_WORDS 34
typedef struct {
    uint64_t positive[TF_SUM_WORDS], negative[TF_SUM_WORDS];
    double nonfinite;
} tf_exact_sum;

static inline void tf_exact_sum_add(tf_exact_sum *sum, double value, int64_t integer, bool integral, unsigned extra_shift) {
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
    shift += extra_shift;
    unsigned offset = shift % 64;
    words += shift / 64;
    uint64_t low = magnitude << offset;
    words[0] += low;
    uint64_t high = (offset ? magnitude >> (64 - offset) : 0) + (words[0] < low);
    words[1] += high;
    if (words[1] < high) {
        /* TF_SUM_WORDS includes carry space even for SIZE_MAX copies of DBL_MAX. */
        words += 2;
        while (++(*words) == 0) ++words;
    }
}

/* Subtract once at flush, leaving the absolute difference in the larger side. */
static inline const uint64_t *tf_exact_sum_magnitude(tf_exact_sum *sum) {
    uint64_t *big = sum->positive, *small = sum->negative;
    for (int i = TF_SUM_WORDS - 1; i >= 0; --i) {
        if (big[i] == small[i]) continue;
        if (big[i] < small[i]) {
            big = sum->negative;
            small = sum->positive;
        }
        break;
    }
    uint64_t borrow = 0;
    for (int i = 0; i < TF_SUM_WORDS; ++i) {
        uint64_t old = big[i];
        big[i] -= small[i] + borrow;
        borrow = old < small[i] || (old == small[i] && borrow);
    }
    return big;
}

/* Divide before rounding so a finite mean survives an overflowing total.
 * Stop at 53 significant bits (earlier for subnormals). One guard bit plus
 * the remainder and unconsumed input give round-to-nearest, ties-to-even. */
static inline double tf_exact_sum_rounded(const uint64_t *words, uint64_t divisor,
                                          bool negative, int exponent) {
    uint64_t mantissa = 0, remainder = 0;
    int used = TF_SUM_WORDS;
    while (used && !words[used - 1]) --used;
    if (!used) return 0;
    /* Divide in units of 2^exponent. For a scaled offset we may need
     * fractional bits below 2^-1074 before rounding to binary64. */
    for (int bit = used * 64 - 1; bit >= exponent - 1; --bit) {
        uint64_t carry = remainder >> 63;
        remainder <<= 1;
        if (bit >= 0) remainder |= (words[bit / 64] >> (bit % 64)) & 1;
        bool digit = carry || remainder >= divisor;
        if (digit) remainder -= divisor;
        if (bit < exponent || mantissa >= (UINT64_C(1) << 52)) {
            if (digit) {
                for (int i = bit - 1; i >= 0 && !remainder; --i)
                    remainder |= (words[i / 64] >> (i % 64)) & 1;
                if (remainder || (mantissa & 1)) ++mantissa;
            }
            double result = scalbn((double)mantissa, bit + 1 - 1074 - exponent);
            return negative ? -result : result;
        }
        mantissa = (mantissa << 1) | digit;
    }
    return 0;
}

/* Add a repeated value in at most 64 steps without rounding its sum. */
static inline void tf_exact_sum_repeat(tf_exact_sum *sum, double value, uint64_t copies) {
    for (unsigned bit = 0; copies; copies >>= 1, ++bit) {
        if (copies & 1) tf_exact_sum_add(sum, value, 0, false, bit);
    }
}

static inline double tf_exact_mean(const tf_exact_sum *sum, uint64_t count,
                                   double fill, uint64_t copies, int exponent) {
    tf_exact_sum total = *sum;
    tf_exact_sum_repeat(&total, fill, copies);
    const uint64_t *words = tf_exact_sum_magnitude(&total);
    return tf_exact_sum_rounded(words, count, words == total.negative, exponent);
}

#endif
