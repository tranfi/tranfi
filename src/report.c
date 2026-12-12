/*
 * report.c — Rich ANSI terminal report for stats output.
 *
 * Renders stats batches directly, with Unicode sparkline histograms.
 */

#include "report.h"
#include "internal.h"
#include "cJSON.h"
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <stdarg.h>
#include <math.h>

/* ---- ANSI escape codes ---- */

#define ANSI_BOLD    "\033[1m"
#define ANSI_DIM     "\033[2m"
#define ANSI_CYAN    "\033[36m"
#define ANSI_GREEN   "\033[32m"
#define ANSI_RESET   "\033[0m"

/* ---- Dynamic string buffer ---- */

typedef struct {
  char  *data;
  size_t len;
  size_t cap;
  int    failed;
} strbuf;

static void sb_init(strbuf *sb) {
  sb->cap = 4096;
  sb->len = 0;
  sb->failed = 0;
  sb->data = tf_mallocarray_checked(sb->cap, sizeof(char));
  if (sb->data) {
    sb->data[0] = '\0';
  } else {
    sb->cap = 0;
    sb->failed = 1;
  }
}

static int sb_ensure(strbuf *sb, size_t extra) {
  if (!sb || sb->failed) return -1;
  size_t need;
  if (tf_size_add(sb->len, extra, &need) != TF_OK ||
      tf_size_add(need, 1, &need) != TF_OK) {
    sb->failed = 1;
    return -1;
  }
  if (need <= sb->cap) return 0;
  size_t new_cap;
  if (tf_size_grow_pow2(sb->cap, need, 4096, &new_cap) != TF_OK) {
    sb->failed = 1;
    return -1;
  }
  char *tmp = tf_reallocarray_checked(sb->data, new_cap, sizeof(char));
  if (!tmp) {
    sb->failed = 1;
    return -1;
  }
  sb->data = tmp;
  sb->cap = new_cap;
  return 0;
}

static void sb_append(strbuf *sb, const char *s) {
  if (!sb || sb->failed || !s) return;
  size_t n = strlen(s);
  if (sb_ensure(sb, n) != 0) return;
  memcpy(sb->data + sb->len, s, n);
  sb->len += n;
  sb->data[sb->len] = '\0';
}

static void sb_printf(strbuf *sb, const char *fmt, ...) {
  if (!sb || sb->failed || !fmt) return;
  va_list ap;
  va_start(ap, fmt);
  int needed = vsnprintf(NULL, 0, fmt, ap);
  va_end(ap);
  if (needed < 0) { sb->failed = 1; return; }
  if (sb_ensure(sb, (size_t)needed) != 0) return;
  va_start(ap, fmt);
  int written = vsnprintf(sb->data + sb->len, (size_t)needed + 1, fmt, ap);
  va_end(ap);
  if (written < 0 || written > needed) { sb->failed = 1; return; }
  sb->len += (size_t)written;
}

/* ---- Sparkline ---- */

static const char *spark_chars[] = {
  "\xe2\x96\x81", /* ▁ U+2581 */
  "\xe2\x96\x82", /* ▂ U+2582 */
  "\xe2\x96\x83", /* ▃ U+2583 */
  "\xe2\x96\x84", /* ▄ U+2584 */
  "\xe2\x96\x85", /* ▅ U+2585 */
  "\xe2\x96\x86", /* ▆ U+2586 */
  "\xe2\x96\x87", /* ▇ U+2587 */
  "\xe2\x96\x88", /* █ U+2588 */
};

/* ---- Histogram parsing ---- */

#define HIST_BINS 32

typedef struct {
  double lo, hi;
  size_t counts[HIST_BINS];
  size_t total;
} parsed_hist;

static int parse_hist(const char *s, parsed_hist *h) {
  if (!s || !*s) return 0;
  memset(h, 0, sizeof(*h));

  /* Format: "lo:hi:c1,c2,...,c32" */
  char *endp;
  h->lo = strtod(s, &endp);
  if (*endp != ':') return 0;
  endp++;
  h->hi = strtod(endp, &endp);
  if (*endp != ':') return 0;
  endp++;

  for (int i = 0; i < HIST_BINS; i++) {
    h->counts[i] = (size_t)strtoul(endp, &endp, 10);
    h->total += h->counts[i];
    if (*endp == ',') endp++;
  }
  return 1;
}

static const char *report_value(const tf_batch *t, size_t r, int c, char buf[64]) {
  const char *text;
  if (c < 0 || tf_batch_format_cell_as_string(t, r, (size_t)c, TF_CELL_STRING_ROUNDTRIP,
                                              buf, 64, &text) != TF_OK) return NULL;
  return text && *text ? text : NULL;
}

static void report_label(strbuf *sb, const char *label) {
  size_t start = sb->len;
  for (const unsigned char *p = (const unsigned char *)label; *p && !sb->failed; ++p) {
    if (*p == '\n') sb_append(sb, "\\n");
    else if (*p == '\r') sb_append(sb, "\\r");
    else if (*p == '\t') sb_append(sb, "\\t");
    else if (*p < 0x20 || *p == 0x7f) sb_printf(sb, "\\x%02x", *p);
    else if (sb_ensure(sb, 1) == 0) sb->data[sb->len++] = (char)*p;
  }
  while (!sb->failed && sb->len - start < 20) sb_append(sb, " ");
  if (!sb->failed) sb->data[sb->len] = '\0';
}

static void histogram(strbuf *sb, const char *text, int color) {
  parsed_hist h;
  if (!parse_hist(text, &h) || !h.total) return;
  size_t peak = 0;
  for (int i = 0; i < HIST_BINS; i++)
    if (h.counts[i] > peak) peak = h.counts[i];
  sb_printf(sb, "  %-20s  %s", "", color ? ANSI_CYAN : "");
  for (int i = 0; i < HIST_BINS; i++) {
    int level = (int)((double)h.counts[i] / (double)peak * 7);
    if (!level && h.counts[i]) level = 1;
    sb_append(sb, spark_chars[level]);
  }
  sb_printf(sb, "%s  %.6g — %.6g\n", color ? ANSI_RESET : "", h.lo, h.hi);
}

static void sample_strip(strbuf *sb, const char *sample, const char *min, const char *max,
                         int color) {
  double lo = min ? strtod(min, NULL) : NAN;
  double hi = max ? strtod(max, NULL) : NAN;
  if (!(hi > lo) || !isfinite(hi - lo)) {
    sb_printf(sb, "  %-20s  sample %s\n", "", sample);
    return;
  }
  int strip[32] = {0};
  for (const char *p = sample; *p;) {
    char *end;
    double v = strtod(p, &end);
    if (end == p || !isfinite(v)) break;
    int pos = v <= lo ? 0 : v >= hi ? 31 : (int)((v - lo) / (hi - lo) * 31);
    strip[pos] = 1;
    p = *end == ',' ? end + 1 : end;
  }
  sb_printf(sb, "  %-20s  %s", "", color ? ANSI_GREEN : "");
  for (size_t i = 0; i < 32; ++i) sb_append(sb, strip[i] ? "·" : " ");
  sb_printf(sb, "%s\n", color ? ANSI_RESET : "");
}

char *tf_report_format_batch(const tf_batch *t, size_t rows, int use_color) {
  if (!t || !t->n_rows) return NULL;
  int name = tf_batch_col_index(t, "column");
  if (name < 0) return NULL;
  int count = tf_batch_col_index(t, "count");
  int min = tf_batch_col_index(t, "min");
  int max = tf_batch_col_index(t, "max");
  int hist = tf_batch_col_index(t, "hist");
  int sample = tf_batch_col_index(t, "sample");
  const char *bold = use_color ? ANSI_BOLD : "";
  const char *dim = use_color ? ANSI_DIM : "";
  const char *reset = use_color ? ANSI_RESET : "";
  strbuf sb;
  sb_init(&sb);
  sb_printf(&sb, "\n  %s%zu column%s%s", bold, t->n_rows, t->n_rows == 1 ? "" : "s", reset);
  if (rows != SIZE_MAX)
    sb_printf(&sb, "  %s%zu row%s%s", dim, rows, rows == 1 ? "" : "s", reset);
  sb_append(&sb, "\n\n");
  for (size_t r = 0; r < t->n_rows && !sb.failed; ++r) {
    char buf[64], other[64];
    const char *label = report_value(t, r, name, buf);
    sb_printf(&sb, "  %s", bold);
    report_label(&sb, label ? label : "");
    sb_append(&sb, reset);
    unsigned shown = 0;
    for (size_t c = 0; c < t->n_cols; ++c) {
      if ((int)c == name || (int)c == hist || (int)c == sample) continue;
      const char *value = report_value(t, r, (int)c, buf);
      if (!value) continue;
      if (shown && shown % 4 == 0) sb_printf(&sb, "\n  %-20s", "");
      sb_printf(&sb, "  %s%s%s %s", dim, t->col_names[c], reset, value);
      shown++;
      if (!strcmp(t->col_names[c], "distinct")) {
        const char *n = report_value(t, r, count, other);
        if (n && strtod(n, NULL) > 0)
          sb_printf(&sb, " (%.1f%%)", 100.0 * strtod(value, NULL) / strtod(n, NULL));
      }
    }
    sb_append(&sb, "\n");
    if (hist >= 0) histogram(&sb, report_value(t, r, hist, buf), use_color);
    const char *s = report_value(t, r, sample, buf);
    if (s) {
      char upper[64];
      sample_strip(&sb, s, report_value(t, r, min, other),
                   report_value(t, r, max, upper), use_color);
    }
  }
  sb_append(&sb, "\n");
  if (!sb.failed) return sb.data;
  free(sb.data);
  return NULL;
}

/* Standalone stats CSV callers lack the pipeline's row counter. Use the
 * regular decoder so quoted labels and null fields have the same semantics. */
char *tf_report_format(const char *stats_csv, size_t stats_len, int use_color) {
  if (!stats_csv || !stats_len) return NULL;
  cJSON *args = cJSON_Parse("{\"infer\":false,\"trim_ws\":false,\"nulls\":[]}");
  if (!args) return NULL;
  /* One report row per source column. Count physical lines as an upper
   * bound so a quoted newline can only increase the batch capacity. */
  size_t capacity = 1;
  for (size_t i = 0; i < stats_len && capacity < TF_MAX_BATCH_ROWS; ++i)
    if (stats_csv[i] == '\n' || stats_csv[i] == '\r') ++capacity;
  if (!cJSON_AddNumberToObject(args, "batch_size", (double)capacity)) {
    cJSON_Delete(args);
    return NULL;
  }
  tf_decoder *decoder = tf_csv_decoder_create(args);
  cJSON_Delete(args);
  if (!decoder) return NULL;
  tf_batch **batches = NULL;
  size_t n = 0;
  char *result = NULL;
  int rc = decoder->decode(decoder, (const uint8_t *)stats_csv, stats_len, &batches, &n, NULL);
  if (rc == TF_OK && !n) {
    free(batches);
    rc = decoder->flush(decoder, &batches, &n, NULL);
    if (rc == TF_OK && n == 1) {
      tf_batch *t = batches[0];
      char buf[64];
      const char *value = report_value(t, 0, tf_batch_col_index(t, "count"), buf);
      size_t rows = value ? (size_t)strtoull(value, NULL, 10) : SIZE_MAX;
      value = report_value(t, 0, tf_batch_col_index(t, "missing"), buf);
      if (value && rows != SIZE_MAX) rows += (size_t)strtoull(value, NULL, 10);
      result = tf_report_format_batch(t, rows, use_color);
    }
  }
  for (size_t i = 0; i < n; ++i) tf_batch_free(batches[i]);
  free(batches);
  decoder->destroy(decoder);
  return result;
}
