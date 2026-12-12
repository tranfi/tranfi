/* Markdown table encoder. Buffer only the visible parts of cells until the
 * column widths are known. Headers and values use the same display rules. */

#include "internal.h"
#include "cJSON.h"
#include "utf8.h"
#include <stdlib.h>
#include <string.h>

#define TABLE_DEFAULT_WIDTH 40

typedef struct {
    tf_buffer cells;  /* NUL-separated, header first, in row order */
    size_t *widths;
    size_t n_rows;
    size_t n_cols;
    size_t max_width;
    size_t max_rows;
} table_encoder_state;

static int table_append_cell(table_encoder_state *st, size_t col, const char *text) {
    const uint8_t *p = (const uint8_t *)(text ? text : "");
    const uint8_t *start = p;
    size_t width = 0;
    /* Count rendered Unicode scalars, independent of host locale. Escape
     * Markdown separators and control bytes atomically, even at the limit. */
    while (*p && width < st->max_width) {
        uint8_t c = *p;
        if (c >= 0x20 && c < 0x7f && c != '|' && c != '\\') {
            p++;
            width++;
            continue;
        }
        if (c >= 0x80) {
            size_t len = tf_utf8_scalar_bytes(p, strnlen((const char *)p, 4));
            if (len) {
                p += len;
                width++;
                continue;
            }
        }
        if (tf_buffer_write(&st->cells, start, (size_t)(p - start)) != TF_OK) return TF_ERROR;
        static const char hex[] = "0123456789abcdef";
        uint8_t escape[] = {'\\', 'x', hex[c >> 4], hex[c & 15]};
        switch (c) {
            case '|': case '\\': escape[1] = c; break;
            case '\n': escape[1] = 'n'; break;
            case '\r': escape[1] = 'r'; break;
            case '\t': escape[1] = 't'; break;
        }
        size_t len = escape[1] == 'x' ? 4 : 2;
        start = p;
        if (len > st->max_width - width) break;
        if (tf_buffer_write(&st->cells, escape, len) != TF_OK) return TF_ERROR;
        width += len;
        start = ++p;
    }
    if (width > st->widths[col]) st->widths[col] = width;
    if (tf_buffer_write(&st->cells, start, (size_t)(p - start)) != TF_OK) return TF_ERROR;
    return tf_buffer_write(&st->cells, (const uint8_t *)"", 1);
}

static int table_write_repeat(tf_buffer *out, char ch, size_t count) {
    if (!count) return TF_OK;
    char pad[256];
    memset(pad, ch, sizeof(pad));
    while (count > 0) {
        size_t chunk = count < sizeof(pad) ? count : sizeof(pad);
        if (tf_buffer_write(out, (const uint8_t *)pad, chunk) != TF_OK) return TF_ERROR;
        count -= chunk;
    }
    return TF_OK;
}

static int table_encode(tf_encoder *self, tf_batch *in, tf_buffer *out) {
    table_encoder_state *st = self->state;
    (void)out;
    if (!st->widths) {
        if (!in->n_cols) return TF_OK;
        st->n_cols = in->n_cols;
        st->widths = tf_callocarray_checked(st->n_cols, sizeof(size_t));
        if (!st->widths) return TF_ERROR;
        for (size_t c = 0; c < st->n_cols; ++c) {
            st->widths[c] = 1;
            if (table_append_cell(st, c, in->col_names[c]) != TF_OK) return TF_ERROR;
        }
    }
    if (st->n_cols != in->n_cols) {
        tf_set_last_error("table: column count changed between batches");
        return TF_ERROR;
    }
    for (size_t r = 0; r < in->n_rows; ++r) {
        if (st->max_rows && st->n_rows >= st->max_rows) break;
        for (size_t c = 0; c < st->n_cols; ++c) {
            char buf[64];
            const char *text;
            if (tf_batch_format_cell_as_string(in, r, c, TF_CELL_STRING_HUMAN,
                                                buf, sizeof(buf), &text) != TF_OK ||
                table_append_cell(st, c, text) != TF_OK) return TF_ERROR;
        }
        st->n_rows++;
    }
    return TF_OK;
}

static int table_flush(tf_encoder *self, tf_buffer *out) {
    table_encoder_state *st = self->state;
    const uint8_t *p = st->cells.data;
    if (!st->widths) return TF_OK;
    for (size_t r = 0; r <= st->n_rows + 1; ++r) {
        for (size_t c = 0; c < st->n_cols; ++c) {
            if (tf_buffer_write_str(out, "| ") != TF_OK) return TF_ERROR;
            size_t width = 0;
            if (r != 1) {
                const uint8_t *start = p;
                while (*p) {
                    if ((*p & 0xc0) != 0x80) width++;
                    p++;
                }
                if (tf_buffer_write(out, start, (size_t)(p - start)) != TF_OK) return TF_ERROR;
                p++;
            }
            if (table_write_repeat(out, r == 1 ? '-' : ' ', st->widths[c] - width) != TF_OK ||
                tf_buffer_write_str(out, " ") != TF_OK) return TF_ERROR;
        }
        if (tf_buffer_write_str(out, "|\n") != TF_OK) return TF_ERROR;
    }
    return TF_OK;
}

static void table_encoder_destroy(tf_encoder *self) {
    table_encoder_state *st = self->state;
    tf_buffer_free(&st->cells);
    free(st->widths);
    free(st);
    free(self);
}

tf_encoder *tf_table_encoder_create(const cJSON *args) {
    table_encoder_state *st = calloc(1, sizeof(table_encoder_state));
    if (!st) return NULL;

    st->max_width = TABLE_DEFAULT_WIDTH;
    st->max_rows = 0;

    if (args) {
        size_t parsed_size = 0;
        int has_max_width = tf_json_get_size_arg(args, "max_width",
                                                 1, TF_MAX_TABLE_WIDTH,
                                                 &parsed_size, "table");
        if (has_max_width < 0) { free(st); return NULL; }
        if (has_max_width > 0) st->max_width = parsed_size;

        int has_max_rows = tf_json_get_size_arg(args, "max_rows",
                                                0, TF_MAX_TABLE_ROWS,
                                                &parsed_size, "table");
        if (has_max_rows < 0) { free(st); return NULL; }
        if (has_max_rows > 0) st->max_rows = parsed_size;
    }

    tf_encoder *enc = malloc(sizeof(tf_encoder));
    if (!enc) { free(st); return NULL; }
    enc->encode = table_encode;
    enc->flush = table_flush;
    enc->destroy = table_encoder_destroy;
    enc->state = st;
    return enc;
}
