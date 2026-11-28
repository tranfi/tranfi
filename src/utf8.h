#ifndef TRANFI_UTF8_H
#define TRANFI_UTF8_H

#include <stddef.h>
#include <stdint.h>

/* Width of one Unicode scalar, or zero for invalid/truncated UTF-8 or NUL.
 * Table strings use C terminators, so U+0000 cannot be represented faithfully.
 * Callers retain their own cancellation, error location and streaming policy. */
static inline size_t tf_utf8_scalar_bytes(const uint8_t *data, size_t len) {
    if (!len) return 0;
    uint8_t c = data[0];
    if (c <= 0x7f) return c != 0;
    uint32_t code;
    size_t needed;
    if (c >= 0xc2 && c <= 0xdf) {
        code = (uint32_t)(c & 0x1f);
        needed = 1;
    } else if (c >= 0xe0 && c <= 0xef) {
        code = (uint32_t)(c & 0x0f);
        needed = 2;
    } else if (c >= 0xf0 && c <= 0xf4) {
        code = (uint32_t)(c & 0x07);
        needed = 3;
    } else return 0;
    if (needed >= len) return 0;
    for (size_t i = 1; i <= needed; ++i) {
        uint8_t next = data[i];
        if ((next & 0xc0) != 0x80) return 0;
        code = (code << 6) | (uint32_t)(next & 0x3f);
    }
    if ((needed == 1 && code < 0x80)
        || (needed == 2 && code < 0x800)
        || (needed == 3 && code < 0x10000)
        || code > 0x10ffff
        || (code >= 0xd800 && code <= 0xdfff)) return 0;
    return needed + 1;
}

#endif
