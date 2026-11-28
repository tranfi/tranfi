#ifndef TRANFI_REGEX_UTF8_H
#define TRANFI_REGEX_UTF8_H

#include <locale.h>
#include <regex.h>

typedef struct {
    regex_t value;
    locale_t locale;
    int compiled;
} tf_utf8_regex;

/* POSIX regex uses the locale at both compilation and execution. Keep UTF-8
 * character matching independent of the host's C locale without changing its
 * process-wide settings. Each compiled expression owns its locale. */
static inline int tf_utf8_regex_compile(
    tf_utf8_regex *regex, const char *pattern, int flags) {
    locale_t base = newlocale(LC_ALL_MASK, "C", (locale_t)0);
    if (!base) return REG_ESPACE;
    static const char *const names[] = {
        "C.UTF-8", "C.utf8", "UTF-8", "en_US.UTF-8"
    };
    for (size_t i = 0; i < sizeof(names) / sizeof(names[0]); ++i) {
        regex->locale = newlocale(LC_CTYPE_MASK, names[i], base);
        if (regex->locale) break;
    }
    if (!regex->locale) {
        freelocale(base);
        tf_set_last_error("regex: a UTF-8 character locale is required");
        return REG_ESPACE;
    }
    locale_t previous = uselocale(regex->locale);
    if (!previous) {
        freelocale(regex->locale);
        regex->locale = (locale_t)0;
        return REG_ESPACE;
    }
    int code = regcomp(&regex->value, pattern, flags);
    uselocale(previous);
    if (code) {
        freelocale(regex->locale);
        regex->locale = (locale_t)0;
    } else regex->compiled = 1;
    return code;
}

static inline int tf_utf8_regex_exec(
    const tf_utf8_regex *regex, const char *text, size_t count,
    regmatch_t *matches, int flags) {
    locale_t previous = uselocale(regex->locale);
    if (!previous) return REG_ESPACE;
    int code = regexec(&regex->value, text, count, matches, flags);
    uselocale(previous);
    return code;
}

static inline void tf_utf8_regex_free(tf_utf8_regex *regex) {
    if (regex->compiled) regfree(&regex->value);
    if (regex->locale) freelocale(regex->locale);
    regex->compiled = 0;
    regex->locale = (locale_t)0;
}

#endif
