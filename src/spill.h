/*
 * spill.h -- internal secure spill-file helper.
 *
 * Spill users create one private session directory under a host-approved root,
 * then create individual run files inside it with exclusive openat().
 */

#ifndef TF_SPILL_H
#define TF_SPILL_H

#include "internal.h"
#include <stdio.h>

typedef struct tf_spill_session tf_spill_session;

int   tf_spill_session_create(const char *root, tf_spill_session **out);
int   tf_spill_open_run(tf_spill_session *s, const char *label, int *fd, char **path_out);
FILE *tf_spill_open_run_file(tf_spill_session *s, const char *label, char **path_out);
int   tf_spill_cleanup(tf_spill_session *s);

typedef struct {
    uint64_t ordinal;
    uint8_t *nulls;
    tf_owned_cell_value *cells;
} tf_spill_row;

typedef struct tf_spill_runs tf_spill_runs;

typedef struct {
    FILE *file;
    const tf_spill_runs *runs;
    size_t index;
    tf_spill_row row;
    bool has_row;
} tf_spill_reader;

/* Zero-initialize one set per merge input. Types describe the merged rows.
 * An int64 column can widen once, so one boundary per column suffices. */
struct tf_spill_runs {
    const char *label;
    char **paths;
    size_t count, capacity;
    tf_type *types;
    size_t *float_from_run;
    size_t n_cols;
    bool has_ordinal;
    tf_spill_reader *readers;
};

int tf_spill_write_run(tf_spill_runs *runs, tf_spill_session *session, const char *label,
                       const tf_batch *batch, const uint64_t *ordinals,
                       const size_t *indices, size_t n, size_t *total_bytes);
int tf_spill_open_readers(tf_spill_runs *runs);
int tf_spill_reader_advance(tf_spill_reader *reader);
void tf_spill_runs_free(tf_spill_runs *runs);

#endif
