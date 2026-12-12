#ifndef TF_CLI_PLAN_H
#define TF_CLI_PLAN_H

#include "ir.h"

#define TF_CLI_SAMPLE_LIMIT 65536

/* NULL without an error asks the host to sample the input and replay it.
 * A compile-only host supplies "csv" as its fallback without reading input. */
tf_ir_plan *tf_cli_resolve(size_t argc, const char *const *argv, const char *from, const char *to,
                           const char *input, const char *output, const char *detected,
                           int terminal_width, char **error);
const char *tf_cli_sniff(const unsigned char *data, size_t length, int final);
char *tf_cli_compile(const char *request, size_t length, char **error);

#endif
