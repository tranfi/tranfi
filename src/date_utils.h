/*
 * date_utils.h — Date/timestamp conversion utilities (header-only).
 *
 * Uses Howard Hinnant's civil date algorithms (public domain).
 * Epoch: 1970-01-01.  Date = int32_t days.  Timestamp = int64_t microseconds.
 */

#ifndef TF_DATE_UTILS_H
#define TF_DATE_UTILS_H

#include <stdint.h>
#include <stdio.h>

/* Days from civil date to epoch (1970-01-01 = 0). */
static inline int32_t tf_date_from_ymd(int y, int m, int d) {
    y -= (m <= 2);
    int era = (y >= 0 ? y : y - 399) / 400;
    unsigned yoe = (unsigned)(y - era * 400);
    unsigned doy = (153 * (m > 2 ? m - 3 : m + 9) + 2) / 5 + (unsigned)d - 1;
    unsigned doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    return era * 146097 + (int)doe - 719468;
}

/* Epoch days back to civil date. */
static inline void tf_date_to_ymd(int32_t days, int *y, int *m, int *d) {
    days += 719468;
    int era = (days >= 0 ? days : days - 146096) / 146097;
    unsigned doe = (unsigned)(days - era * 146097);
    unsigned yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    *y = (int)yoe + era * 400;
    unsigned doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    unsigned mp = (5 * doy + 2) / 153;
    *d = (int)(doy - (153 * mp + 2) / 5 + 1);
    *m = (int)(mp < 10 ? mp + 3 : mp - 9);
    *y += (*m <= 2);
}

/* Microseconds since epoch to date/time components. */
static inline void tf_timestamp_to_parts(int64_t us, int *y, int *mo, int *d,
                                          int *h, int *mi, int *s, int *frac_us) {
    int64_t day_us = 86400LL * 1000000LL;
    int32_t days = (int32_t)(us / day_us);
    int64_t rem = us % day_us;
    if (rem < 0) { days--; rem += day_us; }
    tf_date_to_ymd(days, y, mo, d);
    *frac_us = (int)(rem % 1000000);
    rem /= 1000000;
    *s = (int)(rem % 60); rem /= 60;
    *mi = (int)(rem % 60); rem /= 60;
    *h = (int)rem;
}

/* Date/time components to microseconds since epoch. */
static inline int64_t tf_timestamp_from_parts(int y, int mo, int d,
                                               int h, int mi, int s, int frac_us) {
    int32_t days = tf_date_from_ymd(y, mo, d);
    return (int64_t)days * 86400LL * 1000000LL
         + (int64_t)h * 3600000000LL
         + (int64_t)mi * 60000000LL
         + (int64_t)s * 1000000LL
         + frac_us;
}

static inline int tf_date_pair(const char *s) {
    if (s[0] < '0' || s[0] > '9' || s[1] < '0' || s[1] > '9') return -1;
    return (s[0] - '0') * 10 + s[1] - '0';
}

static inline int tf_parse_iso_date(const char *s, size_t len, int32_t *out) {
    if (len != 10 || s[4] != '-' || s[7] != '-') return 0;
    int century = tf_date_pair(s), yy = tf_date_pair(s + 2);
    int m = tf_date_pair(s + 5), d = tf_date_pair(s + 8);
    if (century < 0 || yy < 0 || m < 1 || m > 12 || d < 1) return 0;
    int y = century * 100 + yy;
    static const int lengths[] = {31,28,31,30,31,30,31,31,30,31,30,31};
    int leap = m == 2 && y % 4 == 0 && (y % 100 != 0 || y % 400 == 0);
    if (d > lengths[m - 1] + leap) return 0;
    *out = tf_date_from_ymd(y, m, d);
    return 1;
}

#define TF_DAY_US 86400000000LL

/* Divide toward the preceding midnight, including for negative timestamps. */
static inline int32_t tf_timestamp_day(int64_t us) {
    return (int32_t)(us / TF_DAY_US - (us % TF_DAY_US < 0));
}

/* YYYY-MM-DD[T ]HH:MM:SS[.fraction][Z|+HH[:MM]|-HH[:MM]] */
static inline int tf_parse_iso_timestamp(const char *s, size_t len, int64_t *out) {
    int32_t days;
    if (len < 19 || !tf_parse_iso_date(s, 10, &days) ||
        (s[10] != 'T' && s[10] != ' ') || s[13] != ':' || s[16] != ':') return 0;
    int h = tf_date_pair(s + 11), mi = tf_date_pair(s + 14), se = tf_date_pair(s + 17);
    if (h < 0 || h > 23 || mi < 0 || mi > 59 || se < 0 || se > 59) return 0;
    int frac = 0, offset = 0;
    size_t pos = 19;
    if (pos < len && s[pos] == '.') {
        pos++;
        if (pos == len || s[pos] < '0' || s[pos] > '9') return 0;
        /* Consume every digit, retaining only microsecond precision. */
        int scale = 100000;
        while (pos < len && s[pos] >= '0' && s[pos] <= '9') {
            frac += (s[pos++] - '0') * scale;
            scale /= 10;
        }
    }
    if (pos < len && s[pos] == 'Z') pos++;
    else if (pos < len && (s[pos] == '+' || s[pos] == '-')) {
        int sign = s[pos++] == '-' ? -1 : 1;
        if (len - pos < 2) return 0;
        int hours = tf_date_pair(s + pos), minutes = 0;
        pos += 2;
        if (len - pos == 3 && s[pos] == ':') {
            minutes = tf_date_pair(s + pos + 1);
            pos += 3;
        }
        if (hours < 0 || hours > 23 || minutes < 0 || minutes > 59) return 0;
        offset = sign * (hours * 60 + minutes);
    }
    if (pos != len) return 0;
    *out = days * TF_DAY_US + ((h * 60 + mi - offset) * 60 + se) * 1000000LL + frac;
    return 1;
}

typedef enum {
    TF_TRUNC_YEAR, TF_TRUNC_MONTH, TF_TRUNC_DAY,
    TF_TRUNC_HOUR, TF_TRUNC_MINUTE, TF_TRUNC_SECOND
} tf_trunc_level;

static inline int32_t tf_trunc_date(int32_t days, tf_trunc_level level) {
    if (level >= TF_TRUNC_DAY) return days;
    int y, m, d;
    tf_date_to_ymd(days, &y, &m, &d);
    return tf_date_from_ymd(y, level == TF_TRUNC_YEAR ? 1 : m, 1);
}

/* Subtract the elapsed interval directly. Midnight on the earliest
 * representable day is itself outside the int64 microsecond range. */
static inline int tf_trunc_timestamp(int64_t us, tf_trunc_level level, int64_t *out) {
    int64_t unit = level == TF_TRUNC_HOUR ? 3600000000LL :
                   level == TF_TRUNC_MINUTE ? 60000000LL :
                   level == TF_TRUNC_SECOND ? 1000000LL : TF_DAY_US;
    int64_t delta = us % unit;
    if (delta < 0) delta += unit;
    if (level < TF_TRUNC_DAY) {
        int32_t days = tf_timestamp_day(us);
        delta += (days - tf_trunc_date(days, level)) * TF_DAY_US;
    }
    if (us < INT64_MIN + delta) return 0;
    *out = us - delta;
    return 1;
}

/* Weekday: 0=Sunday..6=Saturday. */
static inline int tf_date_weekday(int32_t days) {
    return days >= -4 ? (days + 4) % 7 : (days + 5) % 7 + 6;
}

/* Format date as YYYY-MM-DD into buf (must be >= 11 bytes). Returns buf. */
static inline char *tf_date_format(int32_t days, char *buf, size_t buflen) {
    int y, m, d;
    tf_date_to_ymd(days, &y, &m, &d);
    snprintf(buf, buflen, "%04d-%02d-%02d", y, m, d);
    return buf;
}

/* Format timestamp as ISO 8601 into buf (must be >= 32 bytes). Returns buf. */
static inline char *tf_timestamp_format(int64_t us, char *buf, size_t buflen) {
    int y, mo, d, h, mi, s, frac;
    tf_timestamp_to_parts(us, &y, &mo, &d, &h, &mi, &s, &frac);
    if (frac > 0) {
        int len = snprintf(buf, buflen, "%04d-%02d-%02dT%02d:%02d:%02d.%06d",
                           y, mo, d, h, mi, s, frac);
        if (len < 0 || (size_t)len + 1 >= buflen) return buf;
        /* Trim trailing zeros */
        while (len > 0 && buf[len - 1] == '0') len--;
        buf[len++] = 'Z';
        buf[len] = '\0';
    } else {
        snprintf(buf, buflen, "%04d-%02d-%02dT%02d:%02d:%02dZ", y, mo, d, h, mi, s);
    }
    return buf;
}

#endif /* TF_DATE_UTILS_H */
