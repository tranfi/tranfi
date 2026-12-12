/* One decoder batch, rendered in terminal cells. No terminal controls or
 * assumptions about the host locale (including in WASM). */
#include "internal.h"
#include "cJSON.h"
#include "utf8.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef struct {
    tf_encoder encoder;
    size_t width, rows;
    int vertical, displayed;
} view_encoder;

/* Common combining marks, CJK and emoji. Terminals differ on ambiguous
 * widths, ligatures and multi-code-point emoji. */
static size_t display_width(uint32_t c) {
    if ((c >= 0x300 && c <= 0x36f) || (c >= 0x1ab0 && c <= 0x1aff) ||
        (c >= 0x1dc0 && c <= 0x1dff) || (c >= 0x200b && c <= 0x200d) ||
        (c >= 0x20d0 && c <= 0x20ff) || (c >= 0xfe00 && c <= 0xfe0f) ||
        (c >= 0xfe20 && c <= 0xfe2f)) return 0;
    if ((c >= 0x1100 && c <= 0x115f) || (c >= 0x2e80 && c <= 0xa4cf) ||
        (c >= 0xac00 && c <= 0xd7a3) || (c >= 0xf900 && c <= 0xfaff) ||
        (c >= 0xfe10 && c <= 0xfe6f) || (c >= 0xff01 && c <= 0xff60) ||
        (c >= 0xffe0 && c <= 0xffe6) || (c >= 0x1f300 && c <= 0x1faff) ||
        (c >= 0x20000 && c <= 0x3fffd)) return 2;
    return 1;
}

static int repeat(tf_buffer *out, char c, size_t count) {
    uint8_t bytes[TF_VIEW_MAX_WIDTH];
    memset(bytes, c, count);
    return tf_buffer_write(out, bytes, count);
}

/* Measure and print with the same escaping and truncation rules. Keep a
 * boundary for the ellipsis so we never split a scalar or an escape. */
static int cell(tf_buffer *out, const char *text, size_t limit, size_t *measured, int pad) {
    const uint8_t *p = (const uint8_t *)text;
    uint8_t bytes[4 * TF_VIEW_MAX_WIDTH + 32];
    size_t used = 0, width = 0, safe = 0, safe_width = 0;
    while (*p) {
        size_t len = *p < 128 ? 1 : tf_utf8_scalar_bytes(p, strnlen((const char *)p, 4));
        uint32_t c = *p;
        if (len > 1) {
            c &= 0x7f >> len;
            for (size_t j = 1; j < len; ++j) c = (c << 6) | (p[j] & 63);
        }
        const uint8_t *s = p;
        size_t n = len, w = display_width(c);
        char escaped[8];
        if (!len || c < 32 || (c >= 127 && c <= 159) || c == '\\' ||
            (c >= 0x2028 && c <= 0x202e) || (c >= 0x2066 && c <= 0x2069)) {
            const char *short_code = c == '\n' ? "\\n" : c == '\r' ? "\\r" :
                                     c == '\t' ? "\\t" : c == '\\' ? "\\\\" : NULL;
            if (short_code) { s = (const uint8_t *)short_code; n = 2; }
            else {
                n = (size_t)snprintf(escaped, sizeof(escaped), c < 256 ? "\\x%02x" : "\\u%04x", (unsigned)c);
                s = (const uint8_t *)escaped;
            }
            w = n;
        }
        if (width + w > limit || used + n + 3 > sizeof(bytes)) {
            memcpy(bytes + safe, "\xe2\x80\xa6", 3);
            used = safe + 3;
            width = safe_width + 1;
            break;
        }
        memcpy(bytes + used, s, n);
        used += n;
        width += w;
        if (width < limit) { safe = used; safe_width = width; }
        p += len ? len : 1;
    }
    if (measured && *measured < width) *measured = width;
    if (!out) return TF_OK;
    if (tf_buffer_write(out, bytes, used) != TF_OK) return TF_ERROR;
    return pad ? repeat(out, ' ', limit - width + 2) : TF_OK;
}

static int value(tf_batch *b, size_t r, size_t c, tf_buffer *out, size_t width,
                 size_t *measured, int pad) {
    char buf[64];
    const char *text = "\xe2\x88\x85";
    if (!tf_batch_is_null(b, r, c) &&
        tf_batch_format_cell_as_string(b, r, c, TF_CELL_STRING_ROUNDTRIP, buf, sizeof(buf), &text) != TF_OK)
        return TF_ERROR;
    return cell(out, text, width, measured, pad);
}

static int view_encode(tf_encoder *self, tf_batch *b, tf_buffer *out) {
    view_encoder *view = (view_encoder *)self;
    if (view->displayed) return TF_OK;
    view->displayed = 1;
    char line[64];
    size_t cols = 0;
    if (view->vertical && b->n_rows) {
        size_t key = 1;
        /* Bound vertical output even for very wide sparse input. */
        cols = b->n_cols < 256 ? b->n_cols : 256;
        for (size_t c = 0; c < cols; ++c)
            if (cell(NULL, b->col_names[c], view->width / 2, &key, 0) != TF_OK) return TF_ERROR;
        for (size_t r = 0; r < b->n_rows; ++r) {
            snprintf(line, sizeof(line), "[%zu]\n", r + 1);
            if (tf_buffer_write_str(out, line) != TF_OK) return TF_ERROR;
            for (size_t c = 0; c < cols; ++c) {
                if (cell(out, b->col_names[c], key, NULL, 1) != TF_OK ||
                    value(b, r, c, out, view->width - key - 2, NULL, 0) != TF_OK ||
                    tf_buffer_write_str(out, "\n") != TF_OK) return TF_ERROR;
            }
        }
    } else {
        size_t widths[TF_VIEW_MAX_WIDTH], left = view->width;
        while (cols < b->n_cols && left) {
            size_t width = 1;
            if (cell(NULL, b->col_names[cols], left, &width, 0) != TF_OK) return TF_ERROR;
            for (size_t r = 0; r < b->n_rows && width < left; ++r)
                if (value(b, r, cols, NULL, left, &width, 0) != TF_OK) return TF_ERROR;
            widths[cols++] = width;
            left = left > width + 2 ? left - width - 2 : 0;
        }
        for (size_t c = 0; c < cols; ++c)
            if (cell(out, b->col_names[c], widths[c], NULL, c + 1 < cols) != TF_OK) return TF_ERROR;
        if (tf_buffer_write_str(out, "\n") != TF_OK) return TF_ERROR;
        for (size_t c = 0; c < cols; ++c) {
            if (c && repeat(out, ' ', 2) != TF_OK) return TF_ERROR;
            if (repeat(out, '-', widths[c]) != TF_OK) return TF_ERROR;
        }
        if (tf_buffer_write_str(out, "\n") != TF_OK) return TF_ERROR;
        for (size_t r = 0; r < b->n_rows; ++r) {
            for (size_t c = 0; c < cols; ++c)
                if (value(b, r, c, out, widths[c], NULL, c + 1 < cols) != TF_OK) return TF_ERROR;
            if (tf_buffer_write_str(out, "\n") != TF_OK) return TF_ERROR;
        }
    }
    if (cols < b->n_cols) {
        size_t hidden = b->n_cols - cols;
        snprintf(line, sizeof(line), "+%zu column%s\n", hidden, hidden == 1 ? "" : "s");
        if (tf_buffer_write_str(out, line) != TF_OK) return TF_ERROR;
    }
    snprintf(line, sizeof(line), "%zu row%s%s\n", b->n_rows, b->n_rows == 1 ? "" : "s",
             b->n_rows == view->rows ? " (limit)" : "");
    return tf_buffer_write_str(out, line);
}

static int view_flush(tf_encoder *self, tf_buffer *out) {
    return ((view_encoder *)self)->displayed ? TF_OK : tf_buffer_write_str(out, "0 rows\n");
}

static void view_destroy(tf_encoder *self) { free(self); }

tf_encoder *tf_view_encoder_create(const cJSON *args) {
    view_encoder *view = calloc(1, sizeof(*view));
    if (!view) return NULL;
    view->encoder.encode = view_encode;
    view->encoder.flush = view_flush;
    view->encoder.destroy = view_destroy;
    if (tf_json_get_size_arg(args, "width", TF_VIEW_MIN_WIDTH, TF_VIEW_MAX_WIDTH, &view->width, "view") != 1 ||
        tf_json_get_size_arg(args, "rows", 1, TF_VIEW_MAX_ROWS, &view->rows, "view") != 1) {
        free(view);
        return NULL;
    }
    view->vertical = cJSON_IsTrue(cJSON_GetObjectItemCaseSensitive(args, "vertical"));
    return &view->encoder;
}
