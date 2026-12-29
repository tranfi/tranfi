/*
 * spill.c -- secure spill session implementation.
 */

#include "spill.h"
#include <stdlib.h>
#include <string.h>

#ifdef __EMSCRIPTEN__

int tf_spill_session_create(const char *root, tf_spill_session **out) {
    (void)root;
    if (out) *out = NULL;
    tf_set_last_error("spill is not supported in WASM");
    return TF_ERROR;
}

int tf_spill_open_run(tf_spill_session *s, const char *label, int *fd, char **path_out) {
    (void)s; (void)label;
    if (fd) *fd = -1;
    if (path_out) *path_out = NULL;
    tf_set_last_error("spill is not supported in WASM");
    return TF_ERROR;
}

FILE *tf_spill_open_run_file(tf_spill_session *s, const char *label, char **path_out) {
    (void)s; (void)label;
    if (path_out) *path_out = NULL;
    tf_set_last_error("spill is not supported in WASM");
    return NULL;
}

int tf_spill_cleanup(tf_spill_session *s) {
    (void)s;
    return TF_OK;
}

#else

#include <errno.h>
#include <fcntl.h>
#include <stdint.h>
#include <stdatomic.h>
#include <stdio.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <time.h>
#include <unistd.h>

#ifndef O_CLOEXEC
#define O_CLOEXEC 0
#endif
#ifndef O_DIRECTORY
#define O_DIRECTORY 0
#endif
#ifndef O_NOFOLLOW
#define O_NOFOLLOW 0
#endif

struct tf_spill_session {
    int     dirfd;
    char   *path;
    char  **names;
    size_t  n_names;
    size_t  cap_names;
    size_t  seq;
};

static void set_spill_errno(const char *prefix, const char *path) {
    char msg[512];
    snprintf(msg, sizeof(msg), "%s '%s': %s", prefix, path ? path : "", strerror(errno));
    tf_set_last_error(msg);
}

static uint64_t random_u64(void) {
    uint64_t v = 0;
    int fd = open("/dev/urandom", O_RDONLY | O_CLOEXEC);
    if (fd >= 0) {
        ssize_t n = read(fd, &v, sizeof(v));
        close(fd);
        if (n == (ssize_t)sizeof(v)) return v;
    }
    static atomic_uint_fast64_t counter = 0;
    uint64_t c = (uint64_t)atomic_fetch_add_explicit(&counter, 1, memory_order_relaxed) + 1u;
    v = (uint64_t)time(NULL);
    v ^= ((uint64_t)getpid()) << 32;
    v ^= (uint64_t)(uintptr_t)&v;
    v ^= c * UINT64_C(0x9e3779b97f4a7c15);
    return v;
}

static int append_name(tf_spill_session *s, char *name) {
    if (s->n_names == s->cap_names) {
        size_t need = 0;
        size_t new_cap = 0;
        if (tf_size_add(s->n_names, 1, &need) != TF_OK ||
            tf_size_grow_pow2(s->cap_names, need, 16, &new_cap) != TF_OK) {
            return TF_ERROR;
        }
        char **tmp = tf_reallocarray_checked(s->names, new_cap, sizeof(char *));
        if (!tmp) return TF_ERROR;
        s->names = tmp;
        s->cap_names = new_cap;
    }
    s->names[s->n_names++] = name;
    return TF_OK;
}

static char *join_path(const char *dir, const char *name) {
    size_t dlen = strlen(dir);
    size_t nlen = strlen(name);
    int need_sep = dlen > 0 && dir[dlen - 1] != '/';
    char *path = malloc(dlen + (need_sep ? 1u : 0u) + nlen + 1u);
    if (!path) return NULL;
    memcpy(path, dir, dlen);
    size_t off = dlen;
    if (need_sep) path[off++] = '/';
    memcpy(path + off, name, nlen + 1u);
    return path;
}

static void sanitize_label(const char *label, char out[32]) {
    size_t j = 0;
    if (!label || !label[0]) label = "run";
    for (size_t i = 0; label[i] && j < 31; i++) {
        unsigned char ch = (unsigned char)label[i];
        if ((ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') ||
            (ch >= '0' && ch <= '9') || ch == '-' || ch == '_') {
            out[j++] = (char)ch;
        } else {
            out[j++] = '-';
        }
    }
    if (j == 0) out[j++] = 'r';
    out[j] = '\0';
}

static int validate_root_fd(int fd, const char *root) {
    struct stat st;
    if (fstat(fd, &st) != 0) {
        set_spill_errno("spill: cannot stat root", root);
        return TF_ERROR;
    }
    if (!S_ISDIR(st.st_mode)) {
        tf_set_last_error("spill: root is not a directory");
        return TF_ERROR;
    }
#ifdef S_ISVTX
    if ((st.st_mode & S_IWOTH) && !(st.st_mode & S_ISVTX)) {
#else
    if (st.st_mode & S_IWOTH) {
#endif
        tf_set_last_error("spill: root is world-writable without sticky bit");
        return TF_ERROR;
    }
    if (st.st_uid != geteuid()) {
        tf_set_last_error("spill: root is not owned by the current user");
        return TF_ERROR;
    }
    return TF_OK;
}

int tf_spill_session_create(const char *root, tf_spill_session **out) {
    if (!out) {
        tf_set_last_error("spill: output session pointer is required");
        return TF_ERROR;
    }
    *out = NULL;
    if (!root || !root[0]) {
        tf_set_last_error("spill: root directory is required");
        return TF_ERROR;
    }

    int rootfd = open(root, O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
    if (rootfd < 0) {
        set_spill_errno("spill: cannot open root", root);
        return TF_ERROR;
    }
    if (validate_root_fd(rootfd, root) != TF_OK) {
        close(rootfd);
        return TF_ERROR;
    }

    tf_spill_session *s = calloc(1, sizeof(*s));
    if (!s) {
        close(rootfd);
        tf_set_last_error("spill: out of memory");
        return TF_ERROR;
    }
    s->dirfd = -1;

    char name[96];
    int created = 0;
    for (int attempt = 0; attempt < 128; attempt++) {
        snprintf(name, sizeof(name), "tranfi-spill-%016llx-%016llx",
                 (unsigned long long)random_u64(), (unsigned long long)random_u64());
        if (mkdirat(rootfd, name, 0700) == 0) {
            created = 1;
            break;
        }
        if (errno != EEXIST) {
            set_spill_errno("spill: cannot create private directory under", root);
            close(rootfd);
            free(s);
            return TF_ERROR;
        }
    }
    if (!created) {
        tf_set_last_error("spill: could not allocate a unique private directory");
        close(rootfd);
        free(s);
        return TF_ERROR;
    }

    s->path = join_path(root, name);
    if (!s->path) {
        unlinkat(rootfd, name, AT_REMOVEDIR);
        close(rootfd);
        free(s);
        tf_set_last_error("spill: out of memory");
        return TF_ERROR;
    }
    s->dirfd = openat(rootfd, name, O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
    close(rootfd);
    if (s->dirfd < 0) {
        set_spill_errno("spill: cannot open private directory", s->path);
        rmdir(s->path);
        free(s->path);
        free(s);
        return TF_ERROR;
    }
    (void)fchmod(s->dirfd, 0700);
    if (out) *out = s;
    return TF_OK;
}

int tf_spill_open_run(tf_spill_session *s, const char *label, int *fd, char **path_out) {
    if (fd) *fd = -1;
    if (path_out) *path_out = NULL;
    if (!s || s->dirfd < 0) {
        tf_set_last_error("spill: invalid spill session");
        return TF_ERROR;
    }

    char clean[32];
    sanitize_label(label, clean);
    for (int attempt = 0; attempt < 128; attempt++) {
        char name_buf[128];
        snprintf(name_buf, sizeof(name_buf), "%s-%zu-%016llx.bin",
                 clean, s->seq++, (unsigned long long)random_u64());
        int runfd = openat(s->dirfd, name_buf,
                           O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC,
                           0600);
        if (runfd < 0) {
            if (errno == EEXIST) continue;
            set_spill_errno("spill: cannot create run", name_buf);
            return TF_ERROR;
        }
        char *tracked = strdup(name_buf);
        char *path = join_path(s->path, name_buf);
        if (!tracked || !path || append_name(s, tracked) != TF_OK) {
            close(runfd);
            unlinkat(s->dirfd, name_buf, 0);
            free(tracked);
            free(path);
            tf_set_last_error("spill: out of memory");
            return TF_ERROR;
        }
        if (fd) *fd = runfd;
        else close(runfd);
        if (path_out) *path_out = path;
        else free(path);
        return TF_OK;
    }
    tf_set_last_error("spill: could not allocate a unique run file");
    return TF_ERROR;
}

FILE *tf_spill_open_run_file(tf_spill_session *s, const char *label, char **path_out) {
    int fd = -1;
    char *path = NULL;
    if (tf_spill_open_run(s, label, &fd, &path) != TF_OK) return NULL;
    FILE *f = fdopen(fd, "wb");
    if (!f) {
        char msg[512];
        snprintf(msg, sizeof(msg), "spill: cannot fdopen run '%s': %s", path ? path : "", strerror(errno));
        tf_set_last_error(msg);
        close(fd);
        if (path) remove(path);
        free(path);
        if (path_out) *path_out = NULL;
        return NULL;
    }
    if (path_out) *path_out = path;
    else free(path);
    return f;
}

int tf_spill_cleanup(tf_spill_session *s) {
    if (!s) return TF_OK;
    int rc = TF_OK;
    if (s->dirfd >= 0) {
        for (size_t i = 0; i < s->n_names; i++) {
            if (s->names[i] && unlinkat(s->dirfd, s->names[i], 0) != 0 && errno != ENOENT) rc = TF_ERROR;
        }
        close(s->dirfd);
    }
    for (size_t i = 0; i < s->n_names; i++) free(s->names[i]);
    free(s->names);
    if (s->path && rmdir(s->path) != 0 && errno != ENOENT) rc = TF_ERROR;
    free(s->path);
    free(s);
    return rc;
}

#endif

static int write_exact(FILE *f, const void *ptr, size_t len) {
    return fwrite(ptr, 1, len, f) == len ? TF_OK : TF_ERROR;
}

static int read_exact(FILE *f, void *ptr, size_t len) {
    return fread(ptr, 1, len, f) == len ? TF_OK : TF_ERROR;
}

static int write_cell(FILE *f, const tf_batch *b, size_t r, size_t c) {
    uint8_t is_null = tf_batch_is_null(b, r, c) ? 1 : 0;
    if (write_exact(f, &is_null, sizeof(is_null)) != TF_OK) return TF_ERROR;
    if (is_null) return TF_OK;
    switch (b->col_types[c]) {
        case TF_TYPE_BOOL: { uint8_t v = tf_batch_get_bool(b, r, c) ? 1 : 0; return write_exact(f, &v, sizeof(v)); }
        case TF_TYPE_INT64: { int64_t v = tf_batch_get_int64(b, r, c); return write_exact(f, &v, sizeof(v)); }
        case TF_TYPE_FLOAT64: { double v = tf_batch_get_float64(b, r, c); return write_exact(f, &v, sizeof(v)); }
        case TF_TYPE_STRING: {
            const char *s = tf_batch_get_string(b, r, c);
            uint64_t len = s ? (uint64_t)strlen(s) : 0;
            if (write_exact(f, &len, sizeof(len)) != TF_OK) return TF_ERROR;
            return len ? write_exact(f, s, (size_t)len) : TF_OK;
        }
        case TF_TYPE_DATE: { int32_t v = tf_batch_get_date(b, r, c); return write_exact(f, &v, sizeof(v)); }
        case TF_TYPE_TIMESTAMP: { int64_t v = tf_batch_get_timestamp(b, r, c); return write_exact(f, &v, sizeof(v)); }
        default: return TF_OK;
    }
}

static int read_cell_value(FILE *f, tf_spill_row *row, tf_type type, size_t c) {
    switch (type) {
        case TF_TYPE_BOOL: { uint8_t v = 0; if (read_exact(f, &v, sizeof(v)) != TF_OK) return TF_ERROR; row->cells[c].b = v; return TF_OK; }
        case TF_TYPE_INT64: { int64_t v = 0; if (read_exact(f, &v, sizeof(v)) != TF_OK) return TF_ERROR; row->cells[c].i64 = v; return TF_OK; }
        case TF_TYPE_FLOAT64: { double v = 0; if (read_exact(f, &v, sizeof(v)) != TF_OK) return TF_ERROR; row->cells[c].f64 = v; return TF_OK; }
        case TF_TYPE_STRING: {
            uint64_t len = 0;
            if (read_exact(f, &len, sizeof(len)) != TF_OK) return TF_ERROR;
            if (len > (uint64_t)SIZE_MAX - 1) return TF_ERROR;
            char *s = malloc((size_t)len + 1);
            if (!s) return TF_ERROR;
            if (len && read_exact(f, s, (size_t)len) != TF_OK) { free(s); return TF_ERROR; }
            s[len] = '\0';
            row->cells[c].str = s;
            return TF_OK;
        }
        case TF_TYPE_DATE: { int32_t v = 0; if (read_exact(f, &v, sizeof(v)) != TF_OK) return TF_ERROR; row->cells[c].date = v; return TF_OK; }
        case TF_TYPE_TIMESTAMP: { int64_t v = 0; if (read_exact(f, &v, sizeof(v)) != TF_OK) return TF_ERROR; row->cells[c].i64 = v; return TF_OK; }
        default: return TF_OK;
    }
}

static int spill_error(const tf_spill_runs *runs, const char *reason) {
    char message[160];
    snprintf(message, sizeof(message), "%s spill: %s", runs->label, reason);
    tf_set_last_error(message);
    return TF_ERROR;
}

int tf_spill_write_run(tf_spill_runs *runs, tf_spill_session *session, const char *label,
                       const tf_batch *batch, const uint64_t *ordinals,
                       const size_t *indices, size_t n, size_t *total_bytes) {
    if (!n) return TF_OK;
    if (!runs->types) {
        runs->label = label;
        runs->n_cols = batch->n_cols;
        runs->has_ordinal = ordinals != NULL;
        runs->types = tf_mallocarray_checked(batch->n_cols, sizeof(tf_type));
        if (!runs->types) return TF_ERROR;
        memcpy(runs->types, batch->col_types, batch->n_cols * sizeof(tf_type));
    } else if (runs->n_cols != batch->n_cols || runs->has_ordinal != (ordinals != NULL)) {
        return spill_error(runs, "run schema changed");
    } else {
        for (size_t c = 0; c < runs->n_cols; ++c) {
            if (runs->types[c] == batch->col_types[c]) continue;
            if (runs->types[c] != TF_TYPE_INT64 || batch->col_types[c] != TF_TYPE_FLOAT64)
                return spill_error(runs, "run schema changed");
            if (!runs->float_from_run) {
                runs->float_from_run = tf_callocarray_checked(runs->n_cols, sizeof(size_t));
                if (!runs->float_from_run) return TF_ERROR;
            }
            runs->float_from_run[c] = runs->count;
            runs->types[c] = TF_TYPE_FLOAT64;
        }
    }
    if (runs->count == runs->capacity) {
        size_t need, cap;
        if (tf_size_add(runs->count, 1, &need) != TF_OK ||
            tf_size_grow_pow2(runs->capacity, need, 8, &cap) != TF_OK) return TF_ERROR;
        char **paths = tf_reallocarray_checked(runs->paths, cap, sizeof(char *));
        if (!paths) return TF_ERROR;
        runs->paths = paths;
        runs->capacity = cap;
    }
    char *path = NULL;
    FILE *f = tf_spill_open_run_file(session, label, &path);
    if (!f) return TF_ERROR;
    for (size_t i = 0; i < n; ++i) {
        size_t r = indices[i];
        if (ordinals && write_exact(f, &ordinals[r], sizeof(uint64_t)) != TF_OK) goto fail;
        for (size_t c = 0; c < batch->n_cols; ++c) {
            if (write_cell(f, batch, r, c) != TF_OK) goto fail;
        }
    }
    long bytes = ftell(f);
    if (fclose(f) != 0) goto cleanup;
    if (bytes > 0) *total_bytes += (size_t)bytes;
    runs->paths[runs->count++] = path;
    return TF_OK;
fail:
    fclose(f);
cleanup:
    remove(path);
    free(path);
    return spill_error(runs, "failed writing run file");
}

static void clear_row(tf_spill_reader *reader) {
    if (!reader->row.cells) return;
    for (size_t c = 0; c < reader->runs->n_cols; ++c) {
        if (reader->runs->types[c] == TF_TYPE_STRING) {
            free(reader->row.cells[c].str);
            reader->row.cells[c].str = NULL;
        }
    }
    reader->has_row = false;
}

int tf_spill_reader_advance(tf_spill_reader *reader) {
    const tf_spill_runs *runs = reader->runs;
    tf_spill_row *row = &reader->row;
    clear_row(reader);
    /* Only EOF at a row boundary is clean. Sort omits the ordinal. */
    void *first = runs->has_ordinal ? (void *)&row->ordinal : (void *)row->nulls;
    size_t size = runs->has_ordinal ? sizeof(row->ordinal) : 1;
    size_t got = fread(first, 1, size, reader->file);
    if (!got && feof(reader->file) && !ferror(reader->file)) return 0;
    if (got != size) goto corrupt;
    for (size_t c = 0; c < runs->n_cols; ++c) {
        if ((c || runs->has_ordinal) &&
            read_exact(reader->file, &row->nulls[c], 1) != TF_OK) goto corrupt;
        if (row->nulls[c] > 1) goto corrupt;
        if (row->nulls[c]) continue;
        /* Read old runs in their physical type. Converting only exact integers
         * preserves both equality and the sort order established on disk. */
        bool widen = runs->float_from_run && reader->index < runs->float_from_run[c];
        tf_type type = widen ? TF_TYPE_INT64 : runs->types[c];
        if (read_cell_value(reader->file, row, type, c) != TF_OK) goto corrupt;
        if (widen) {
            int64_t value = row->cells[c].i64;
            if (!tf_int64_is_exact_float(value))
                return spill_error(runs, "unsafe integer for float64 in earlier run");
            row->cells[c].f64 = (double)value;
        }
    }
    reader->has_row = true;
    return 1;
corrupt:
    spill_error(runs, "corrupt run file");
    return -1;
}

int tf_spill_open_readers(tf_spill_runs *runs) {
    if (!runs->count) return TF_OK;
    runs->readers = tf_callocarray_checked(runs->count, sizeof(tf_spill_reader));
    if (!runs->readers) return TF_ERROR;
    for (size_t i = 0; i < runs->count; ++i) {
        tf_spill_reader *r = &runs->readers[i];
        r->runs = runs;
        r->index = i;
        r->file = fopen(runs->paths[i], "rb");
        if (!r->file) return spill_error(runs, "cannot reopen run file");
        r->row.nulls = tf_mallocarray_checked(runs->n_cols, sizeof(uint8_t));
        r->row.cells = tf_callocarray_checked(runs->n_cols, sizeof(tf_owned_cell_value));
        if (!r->row.nulls || !r->row.cells || tf_spill_reader_advance(r) < 0)
            return TF_ERROR;
    }
    return TF_OK;
}

void tf_spill_runs_free(tf_spill_runs *runs) {
    for (size_t i = 0; i < runs->count; ++i) {
        if (runs->readers) {
            tf_spill_reader *r = &runs->readers[i];
            if (r->file) fclose(r->file);
            clear_row(r);
            free(r->row.nulls);
            free(r->row.cells);
        }
        remove(runs->paths[i]);
        free(runs->paths[i]);
    }
    free(runs->readers);
    free(runs->paths);
    free(runs->types);
    free(runs->float_from_run);
    memset(runs, 0, sizeof(*runs));
}
