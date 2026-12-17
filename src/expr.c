/*
 * expr.c — Expression parser and evaluator for filter and derive operations.
 *
 * Grammar:
 *   expr     = or_expr
 *   or_expr  = and_expr ('or' and_expr)*
 *   and_expr = not_expr ('and' not_expr)*
 *   not_expr = 'not' not_expr | cmp_expr
 *   cmp_expr = add_expr (cmp_op add_expr)?
 *   cmp_op   = '>' | '>=' | '<' | '<=' | '==' | '!='
 *   add_expr = mul_expr (('+' | '-') mul_expr)*
 *   mul_expr = unary (('*' | '/') unary)*
 *   unary    = '-' unary | atom
 *   atom     = NUMBER | STRING | BOOL | col_ref | '(' expr ')'
 *   col_ref  = 'col(' STRING ')'
 *   NUMBER   = [0-9]+('.'[0-9]+)?
 *   STRING   = '\'' [^']* '\'' | '"' [^"]* '"'
 */

#include "internal.h"
#include "date_utils.h"
#include "utf8.h"
#include <stdlib.h>
#include <string.h>
#include <ctype.h>
#include <stdio.h>
#include <math.h>
#include <errno.h>

/* ---- AST node types (defined in expr.h) ---- */

#include "expr.h"

/* ---- Lexer ---- */

typedef struct {
    const char *src;
    size_t      pos;
    size_t      len;
    int         depth_error;
    char        error[160];
} parser_state;

static void skip_ws(parser_state *p) {
    while (p->pos < p->len && isspace((unsigned char)p->src[p->pos]))
        p->pos++;
}

static int match_char(parser_state *p, char c) {
    skip_ws(p);
    if (p->pos < p->len && p->src[p->pos] == c) {
        p->pos++;
        return 1;
    }
    return 0;
}

static int match_keyword(parser_state *p, const char *kw) {
    skip_ws(p);
    size_t kwlen = strlen(kw);
    if (p->pos + kwlen <= p->len &&
        strncmp(p->src + p->pos, kw, kwlen) == 0 &&
        (p->pos + kwlen == p->len || !isalnum((unsigned char)p->src[p->pos + kwlen]))) {
        p->pos += kwlen;
        return 1;
    }
    return 0;
}

static int peek_cmp_op(parser_state *p, cmp_op *op) {
    skip_ws(p);
    size_t pos = p->pos;
    if (pos >= p->len) return 0;

    if (pos + 1 < p->len) {
        if (p->src[pos] == '>' && p->src[pos + 1] == '=') { *op = CMP_GE; return 1; }
        if (p->src[pos] == '<' && p->src[pos + 1] == '=') { *op = CMP_LE; return 1; }
        if (p->src[pos] == '=' && p->src[pos + 1] == '=') { *op = CMP_EQ; return 1; }
        if (p->src[pos] == '!' && p->src[pos + 1] == '=') { *op = CMP_NE; return 1; }
    }
    if (p->src[pos] == '>') { *op = CMP_GT; return 1; }
    if (p->src[pos] == '<') { *op = CMP_LT; return 1; }
    return 0;
}

static void consume_cmp_op(parser_state *p, cmp_op op) {
    skip_ws(p);
    switch (op) {
        case CMP_GE: case CMP_LE: case CMP_EQ: case CMP_NE:
            p->pos += 2; break;
        case CMP_GT: case CMP_LT:
            p->pos += 1; break;
    }
}

/* ---- Recursive descent parser ---- */

#define TF_EXPR_MAX_DEPTH 256

static tf_expr *parse_expr_d(parser_state *p, unsigned depth);

static int expr_depth_exceeded(parser_state *p, unsigned depth) {
    if (depth <= TF_EXPR_MAX_DEPTH) return 0;
    p->depth_error = 1;
    return 1;
}

static tf_expr *make_expr(expr_kind kind) {
    tf_expr *e = calloc(1, sizeof(tf_expr));
    if (e) e->kind = kind;
    return e;
}

static tf_expr *parse_string_literal(parser_state *p) {
    skip_ws(p);
    char quote = p->src[p->pos];
    if (quote != '\'' && quote != '"') return NULL;
    p->pos++; /* skip opening quote */

    size_t start = p->pos;
    while (p->pos < p->len && p->src[p->pos] != quote)
        p->pos++;
    if (p->pos >= p->len) return NULL; /* unterminated */

    size_t slen = p->pos - start;
    p->pos++; /* skip closing quote */

    tf_expr *e = make_expr(EXPR_LIT_STR);
    if (!e) return NULL;
    size_t alloc_len = 0;
    if (tf_size_add(slen, 1, &alloc_len) != TF_OK) {
        tf_expr_free(e);
        return NULL;
    }
    e->lit_str = tf_mallocarray_checked(alloc_len, sizeof(char));
    if (!e->lit_str) {
        tf_expr_free(e);
        return NULL;
    }
    memcpy(e->lit_str, p->src + start, slen);
    e->lit_str[slen] = '\0';
    return e;
}

/* Parse a comma-separated argument list inside parentheses.
 * Assumes '(' has already been consumed. Consumes the closing ')'.
 * Returns allocated array of expressions, sets *n_args. */
static tf_expr **parse_arg_list(parser_state *p, int *n_args, unsigned depth) {
    *n_args = 0;
    size_t cap = 4;
    tf_expr **args = tf_mallocarray_checked(cap, sizeof(tf_expr *));
    if (!args) return NULL;

    skip_ws(p);
    /* Empty arg list: func() */
    if (p->pos < p->len && p->src[p->pos] == ')') {
        p->pos++;
        return args;
    }

    for (;;) {
        tf_expr *arg = parse_expr_d(p, depth);
        if (!arg) goto fail;
        if ((size_t)*n_args >= cap) {
            size_t need = 0;
            size_t new_cap = 0;
            if (tf_size_add((size_t)*n_args, 1, &need) != TF_OK ||
                tf_size_grow_pow2(cap, need, 4, &new_cap) != TF_OK) {
                tf_expr_free(arg);
                goto fail;
            }
            tf_expr **na = tf_reallocarray_checked(args, new_cap, sizeof(tf_expr *));
            if (!na) { tf_expr_free(arg); goto fail; }
            args = na;
            cap = new_cap;
        }
        args[(*n_args)++] = arg;
        skip_ws(p);
        if (p->pos < p->len && p->src[p->pos] == ',') {
            p->pos++;
            continue;
        }
        break;
    }
    if (!match_char(p, ')')) goto fail;
    return args;

fail:
    for (int i = 0; i < *n_args; i++) tf_expr_free(args[i]);
    free(args);
    *n_args = 0;
    return NULL;
}

/* Read the magnitude separately so the negative int64 endpoint is legal. */
static tf_expr *parse_number(parser_state *p, int negative) {
    size_t start = p->pos;
    while (p->pos < p->len && isdigit((unsigned char)p->src[p->pos])) p->pos++;
    int floating = 0;
    if (p->pos < p->len && p->src[p->pos] == '.') {
        floating = 1;
        p->pos++;
        while (p->pos < p->len && isdigit((unsigned char)p->src[p->pos])) p->pos++;
    }
    if (p->pos < p->len && (p->src[p->pos] == 'e' || p->src[p->pos] == 'E')) {
        floating = 1;
        p->pos++;
        if (p->pos < p->len && (p->src[p->pos] == '+' || p->src[p->pos] == '-')) p->pos++;
        if (p->pos == p->len || !isdigit((unsigned char)p->src[p->pos])) return NULL;
        while (p->pos < p->len && isdigit((unsigned char)p->src[p->pos])) p->pos++;
    }
    char *end;
    errno = 0;
    if (floating) {
        double n = strtod(p->src + start, &end);
        if (end != p->src + p->pos || !isfinite(n) || (errno == ERANGE && n == 0)) return NULL;
        tf_expr *e = make_expr(EXPR_LIT_FLOAT);
        if (e) e->lit_float = negative ? -n : n;
        return e;
    }
    unsigned long long n = strtoull(p->src + start, &end, 10);
    if (end != p->src + p->pos || errno == ERANGE || n > (uint64_t)INT64_MAX + negative)
        return NULL;
    tf_expr *e = make_expr(EXPR_LIT_INT);
    if (e) e->lit_int = n > INT64_MAX ? INT64_MIN : negative ? -(int64_t)n : (int64_t)n;
    return e;
}

static int check_call(parser_state *p, const char *name, tf_expr **args, int n);

static tf_expr *parse_atom(parser_state *p, unsigned depth) {
    if (expr_depth_exceeded(p, depth)) return NULL;
    skip_ws(p);
    if (p->pos >= p->len) return NULL;

    /* Parenthesized expression */
    if (p->src[p->pos] == '(') {
        p->pos++;
        tf_expr *e = parse_expr_d(p, depth + 1);
        if (!e) return NULL;
        if (!match_char(p, ')')) { tf_expr_free(e); return NULL; }
        return e;
    }

    /* String literal */
    if (p->src[p->pos] == '\'' || p->src[p->pos] == '"') {
        return parse_string_literal(p);
    }

    if (isdigit((unsigned char)p->src[p->pos])) return parse_number(p, 0);

    /* Identifier: could be col(), function call, or keyword */
    if (isalpha((unsigned char)p->src[p->pos]) || p->src[p->pos] == '_') {
        size_t start = p->pos;
        while (p->pos < p->len &&
               (isalnum((unsigned char)p->src[p->pos]) || p->src[p->pos] == '_'))
            p->pos++;
        size_t id_len = p->pos - start;

        /* Check for keywords — don't consume them here, let caller handle */
        /* "and", "or", "not" are handled at higher precedence levels */
        if ((id_len == 3 && strncmp(p->src + start, "and", 3) == 0) ||
            (id_len == 2 && strncmp(p->src + start, "or", 2) == 0) ||
            (id_len == 3 && strncmp(p->src + start, "not", 3) == 0)) {
            p->pos = start; /* rewind */
            return NULL;
        }

        size_t name_len = 0;
        if (tf_size_add(id_len, 1, &name_len) != TF_OK) return NULL;
        char *name = tf_mallocarray_checked(name_len, sizeof(char));
        if (!name) return NULL;
        memcpy(name, p->src + start, id_len);
        name[id_len] = '\0';

        skip_ws(p);
        if (p->pos < p->len && p->src[p->pos] == '(') {
            p->pos++; /* consume '(' */

            /* Special case: col() — column reference */
            if (strcmp(name, "col") == 0) {
                free(name);
                skip_ws(p);
                if (p->pos >= p->len) return NULL;

                char *col_name = NULL;
                if (p->src[p->pos] == '\'' || p->src[p->pos] == '"') {
                    tf_expr *str = parse_string_literal(p);
                    if (!str) return NULL;
                    col_name = str->lit_str;
                    str->lit_str = NULL;
                    tf_expr_free(str);
                } else {
                    size_t cstart = p->pos;
                    while (p->pos < p->len &&
                           (isalnum((unsigned char)p->src[p->pos]) || p->src[p->pos] == '_'))
                        p->pos++;
                    if (p->pos == cstart) return NULL;
                    size_t col_len = p->pos - cstart;
                    size_t col_alloc_len = 0;
                    if (tf_size_add(col_len, 1, &col_alloc_len) != TF_OK) return NULL;
                    col_name = tf_mallocarray_checked(col_alloc_len, sizeof(char));
                    if (!col_name) return NULL;
                    memcpy(col_name, p->src + cstart, col_len);
                    col_name[col_len] = '\0';
                }

                if (!match_char(p, ')')) { free(col_name); return NULL; }
                tf_expr *e = make_expr(EXPR_COL_REF);
                if (!e) { free(col_name); return NULL; }
                e->col_name = col_name;
                return e;
            }

            /* General function call: name(arg1, arg2, ...) */
            int n_args = 0;
            tf_expr **args = parse_arg_list(p, &n_args, depth + 1);
            if (!args) { free(name); return NULL; }

            tf_expr *e = check_call(p, name, args, n_args) ? make_expr(EXPR_FUNC_CALL) : NULL;
            if (!e) {
                for (int i = 0; i < n_args; i++) tf_expr_free(args[i]);
                free(args);
                free(name);
                return NULL;
            }
            e->func.name = name;
            e->func.args = args;
            e->func.n_args = n_args;
            return e;
        }

        if (strcmp(name, "true") == 0 || strcmp(name, "false") == 0) {
            tf_expr *e = make_expr(EXPR_LIT_BOOL);
            if (!e) { free(name); return NULL; }
            e->lit_bool = (strcmp(name, "true") == 0);
            free(name);
            return e;
        }

        /* Bare identifier — treat as column reference */
        tf_expr *e = make_expr(EXPR_COL_REF);
        if (!e) { free(name); return NULL; }
        e->col_name = name;
        return e;
    }

    return NULL; /* parse error */
}

/* Unary minus: -expr */
static tf_expr *parse_unary(parser_state *p, unsigned depth) {
    if (expr_depth_exceeded(p, depth)) return NULL;
    skip_ws(p);
    if (p->pos < p->len && p->src[p->pos] == '-') {
        p->pos++;
        skip_ws(p);
        if (p->pos < p->len && isdigit((unsigned char)p->src[p->pos])) return parse_number(p, 1);
        tf_expr *child = parse_unary(p, depth + 1);
        if (!child) return NULL;
        /* Optimize: fold literal negation */
        if (child->kind == EXPR_LIT_INT) {
            if (child->lit_int == INT64_MIN) { tf_expr_free(child); return NULL; }
            child->lit_int = -child->lit_int;
            return child;
        }
        if (child->kind == EXPR_LIT_FLOAT) {
            child->lit_float = -child->lit_float;
            return child;
        }
        tf_expr *e = make_expr(EXPR_NEG);
        if (!e) { tf_expr_free(child); return NULL; }
        e->child = child;
        return e;
    }
    return parse_atom(p, depth);
}

/* Multiplicative: unary (('*' | '/') unary)* */
static tf_expr *parse_mul(parser_state *p, unsigned depth) {
    tf_expr *left = parse_unary(p, depth);
    if (!left) return NULL;

    for (;;) {
        skip_ws(p);
        if (p->pos >= p->len) break;
        char op_char = p->src[p->pos];
        if (op_char != '*' && op_char != '/') break;
        p->pos++;

        tf_expr *right = parse_unary(p, depth);
        if (!right) { tf_expr_free(left); return NULL; }

        expr_kind kind = (op_char == '*') ? EXPR_MUL : EXPR_DIV;
        tf_expr *e = make_expr(kind);
        if (!e) { tf_expr_free(left); tf_expr_free(right); return NULL; }
        e->binary.left = left;
        e->binary.right = right;
        left = e;
    }
    return left;
}

/* Additive: mul_expr (('+' | '-') mul_expr)* */
static tf_expr *parse_add(parser_state *p, unsigned depth) {
    tf_expr *left = parse_mul(p, depth);
    if (!left) return NULL;

    for (;;) {
        skip_ws(p);
        if (p->pos >= p->len) break;
        char op_char = p->src[p->pos];
        if (op_char != '+' && op_char != '-') break;
        /* Disambiguate: '-' followed by digit could be subtraction.
         * But we need to avoid consuming '-' that's part of a comparison like '<=' etc.
         * Since we're at the add level, '+' and '-' are always arithmetic. */
        p->pos++;

        tf_expr *right = parse_mul(p, depth);
        if (!right) { tf_expr_free(left); return NULL; }

        expr_kind kind = (op_char == '+') ? EXPR_ADD : EXPR_SUB;
        tf_expr *e = make_expr(kind);
        if (!e) { tf_expr_free(left); tf_expr_free(right); return NULL; }
        e->binary.left = left;
        e->binary.right = right;
        left = e;
    }
    return left;
}

static tf_expr *parse_cmp(parser_state *p, unsigned depth) {
    tf_expr *left = parse_add(p, depth);
    if (!left) return NULL;

    cmp_op op;
    if (peek_cmp_op(p, &op)) {
        consume_cmp_op(p, op);
        tf_expr *right = parse_add(p, depth);
        if (!right) { tf_expr_free(left); return NULL; }

        tf_expr *e = make_expr(EXPR_CMP);
        if (!e) { tf_expr_free(left); tf_expr_free(right); return NULL; }
        e->cmp.left = left;
        e->cmp.right = right;
        e->cmp.op = op;
        return e;
    }

    return left;
}

static tf_expr *parse_not(parser_state *p, unsigned depth) {
    if (expr_depth_exceeded(p, depth)) return NULL;
    if (match_keyword(p, "not")) {
        tf_expr *child = parse_not(p, depth + 1);
        if (!child) return NULL;
        tf_expr *e = make_expr(EXPR_NOT);
        if (!e) { tf_expr_free(child); return NULL; }
        e->child = child;
        return e;
    }
    return parse_cmp(p, depth);
}

static tf_expr *parse_and(parser_state *p, unsigned depth) {
    tf_expr *left = parse_not(p, depth);
    if (!left) return NULL;
    while (match_keyword(p, "and")) {
        tf_expr *right = parse_not(p, depth);
        if (!right) { tf_expr_free(left); return NULL; }
        tf_expr *e = make_expr(EXPR_AND);
        if (!e) { tf_expr_free(left); tf_expr_free(right); return NULL; }
        e->binary.left = left;
        e->binary.right = right;
        left = e;
    }
    return left;
}

static tf_expr *parse_or(parser_state *p, unsigned depth) {
    tf_expr *left = parse_and(p, depth);
    if (!left) return NULL;
    while (match_keyword(p, "or")) {
        tf_expr *right = parse_and(p, depth);
        if (!right) { tf_expr_free(left); return NULL; }
        tf_expr *e = make_expr(EXPR_OR);
        if (!e) { tf_expr_free(left); tf_expr_free(right); return NULL; }
        e->binary.left = left;
        e->binary.right = right;
        left = e;
    }
    return left;
}

static tf_expr *parse_expr_d(parser_state *p, unsigned depth) {
    if (expr_depth_exceeded(p, depth)) return NULL;
    return parse_or(p, depth);
}

tf_expr *tf_expr_parse(const char *text) {
    if (!text || !*text) {
        tf_set_last_error("expression: empty expression");
        return NULL;
    }
    parser_state p = { .src = text, .pos = 0, .len = strlen(text), .depth_error = 0 };
    tf_expr *e = parse_expr_d(&p, 0);
    if (!e) {
        tf_set_last_error(p.error[0] ? p.error : p.depth_error ? "expression: nesting too deep" : "expression: invalid syntax");
        return NULL;
    }
    /* Ensure we consumed all input */
    skip_ws(&p);
    if (p.pos < p.len) {
        char buf[128];
        snprintf(buf, sizeof(buf), "expression: unexpected input near byte %zu", p.pos);
        tf_set_last_error(buf);
        tf_expr_free(e);
        return NULL;
    }
    return e;
}

void tf_expr_free(tf_expr *e) {
    if (!e) return;
    tf_arena_free(e->scratch);
    switch (e->kind) {
        case EXPR_LIT_STR: free(e->lit_str); break;
        case EXPR_COL_REF: free(e->col_name); break;
        case EXPR_CMP:
            tf_expr_free(e->cmp.left);
            tf_expr_free(e->cmp.right);
            break;
        case EXPR_AND: case EXPR_OR:
        case EXPR_ADD: case EXPR_SUB: case EXPR_MUL: case EXPR_DIV:
            tf_expr_free(e->binary.left);
            tf_expr_free(e->binary.right);
            break;
        case EXPR_NOT: case EXPR_NEG:
            tf_expr_free(e->child);
            break;
        case EXPR_FUNC_CALL:
            free(e->func.name);
            for (int i = 0; i < e->func.n_args; i++)
                tf_expr_free(e->func.args[i]);
            free(e->func.args);
            break;
        default: break;
    }
    free(e);
}

/* ---- Evaluator ---- */

/* String values borrow from a batch, a literal or the current evaluation. */
typedef struct {
    enum { VAL_NULL, VAL_INT, VAL_FLOAT, VAL_STR, VAL_BOOL, VAL_DATE, VAL_TIMESTAMP } tag;
    union {
        int64_t i;
        double  f;
        const char *s;
        int     b;
        int32_t date;  /* days since epoch */
        int64_t ts;    /* microseconds since epoch */
    };
} eval_val;

/* Keep all child results alive until the parent consumes them. The arena
 * belongs to the compiled root so returned text survives this call. */
typedef struct {
    tf_expr *root;
    int failed;
} eval_context;

static void *eval_alloc(eval_context *ctx, size_t bytes) {
    if (ctx->failed) return NULL;
    if (!ctx->root->scratch) ctx->root->scratch = tf_arena_create(1024);
    void *result = tf_arena_alloc(ctx->root->scratch, bytes);
    if (!result) {
        tf_set_last_error("expression: out of memory");
        ctx->failed = 1;
    }
    return result;
}

static char *string_alloc(eval_context *ctx, size_t len) {
    if (tf_check_byte_limit(len, TF_MAX_CELL_BYTES, "expression", "cell") != TF_OK) {
        ctx->failed = 1;
        return NULL;
    }
    return eval_alloc(ctx, len + 1);
}

static eval_val val_null(void) { return (eval_val){ .tag = VAL_NULL }; }
static eval_val val_int(int64_t v) { return (eval_val){ .tag = VAL_INT, .i = v }; }
static eval_val val_float(double v) { return (eval_val){ .tag = VAL_FLOAT, .f = v }; }
static eval_val val_str(const char *v) { return (eval_val){ .tag = VAL_STR, .s = v }; }
static eval_val val_bool(int v) { return (eval_val){ .tag = VAL_BOOL, .b = v }; }
static eval_val val_date(int32_t v) { return (eval_val){ .tag = VAL_DATE, .date = v }; }
static eval_val val_timestamp(int64_t v) { return (eval_val){ .tag = VAL_TIMESTAMP, .ts = v }; }

static int expr_parse_trunc_level(const char *s, tf_trunc_level *level) {
    if (!s || !level) return 0;
    if (strcmp(s, "year") == 0 || strcmp(s, "years") == 0) {
        *level = TF_TRUNC_YEAR; return 1;
    }
    if (strcmp(s, "month") == 0 || strcmp(s, "months") == 0) {
        *level = TF_TRUNC_MONTH; return 1;
    }
    if (strcmp(s, "day") == 0 || strcmp(s, "days") == 0) {
        *level = TF_TRUNC_DAY; return 1;
    }
    if (strcmp(s, "hour") == 0 || strcmp(s, "hours") == 0) {
        *level = TF_TRUNC_HOUR; return 1;
    }
    if (strcmp(s, "minute") == 0 || strcmp(s, "minutes") == 0) {
        *level = TF_TRUNC_MINUTE; return 1;
    }
    if (strcmp(s, "second") == 0 || strcmp(s, "seconds") == 0) {
        *level = TF_TRUNC_SECOND; return 1;
    }
    return 0;
}

/* A maximum of zero denotes a variadic function. Both native and SQL
 * compilation go through this parser, including nested function calls. */
static int check_call(parser_state *p, const char *name, tf_expr **args, int n) {
    static const struct { const char *name; int min, max; } functions[] = {
        {"upper",1,1}, {"lower",1,1}, {"initcap",1,1}, {"len",1,1}, {"length",1,1},
        {"trim",1,1}, {"left",2,2}, {"right",2,2}, {"slice",2,3}, {"substr",2,3},
        {"pad_left",2,3}, {"pad_right",2,3}, {"lpad",2,3}, {"rpad",2,3},
        {"concat",1,0}, {"replace",3,3}, {"starts_with",2,2}, {"ends_with",2,2},
        {"contains",2,2}, {"between",3,3}, {"inrange",3,3},
        {"year",1,1}, {"month",1,1}, {"day",1,1}, {"hour",1,1}, {"minute",1,1},
        {"second",1,1}, {"weekday",1,1}, {"epoch",1,1}, {"date_trunc",2,2},
        {"if",3,3}, {"case_when",2,0}, {"case_match",3,0}, {"coalesce",1,0},
        {"if_any",0,0}, {"if_all",0,0}, {"nullif",2,2},
        {"abs",1,1}, {"round",1,1}, {"floor",1,1}, {"ceil",1,1}, {"sign",1,1},
        {"pow",2,2}, {"sqrt",1,1}, {"log",1,1}, {"exp",1,1}, {"mod",2,2},
        {"greatest",2,0}, {"least",2,0}, {"min",2,0}, {"max",2,0},
    };
    for (size_t i = 0; i < sizeof(functions) / sizeof(functions[0]); i++) {
        if (strcmp(name, functions[i].name)) continue;
        if (n < functions[i].min || (functions[i].max && n > functions[i].max)) {
            snprintf(p->error, sizeof(p->error), "expression: wrong argument count for '%s' (%d)", name, n);
            return 0;
        }
        if (!strcmp(name, "date_trunc")) {
            tf_trunc_level level;
            expr_kind unit = args[1]->kind;
            if ((unit == EXPR_LIT_STR && !expr_parse_trunc_level(args[1]->lit_str, &level)) ||
                unit == EXPR_LIT_BOOL || unit == EXPR_LIT_INT || unit == EXPR_LIT_FLOAT) {
                snprintf(p->error, sizeof(p->error), "expression: invalid date_trunc unit");
                return 0;
            }
        }
        return 1;
    }
    snprintf(p->error, sizeof(p->error), "expression: unknown function '%.100s'", name);
    return 0;
}

static eval_val parse_temporal(const char *s) {
    int32_t days;
    int64_t us;
    size_t len = s ? strlen(s) : 0;
    if (tf_parse_iso_date(s, len, &days)) return val_date(days);
    if (tf_parse_iso_timestamp(s, len, &us)) return val_timestamp(us);
    return val_null();
}

static int eval_temporal_parts(eval_val v, int *y, int *mo, int *d,
                               int *h, int *mi, int *se, int *frac_us,
                               int32_t *date_days, int64_t *timestamp_us,
                               int *is_timestamp, int *is_string) {
    *y = *mo = *d = *h = *mi = *se = *frac_us = 0;
    *date_days = 0;
    *timestamp_us = 0;
    *is_timestamp = 0;
    *is_string = v.tag == VAL_STR;
    if (*is_string) v = parse_temporal(v.s);

    if (v.tag == VAL_DATE) {
        tf_date_to_ymd(v.date, y, mo, d);
        *date_days = v.date;
        return 1;
    }
    if (v.tag == VAL_TIMESTAMP) {
        tf_timestamp_to_parts(v.ts, y, mo, d, h, mi, se, frac_us);
        *date_days = tf_date_from_ymd(*y, *mo, *d);
        *timestamp_us = v.ts;
        *is_timestamp = 1;
        return 1;
    }
    return 0;
}

static int64_t timestamp_epoch_seconds(int64_t us) {
    return us / 1000000LL - (us % 1000000LL < 0);
}

/* Convert to double for numeric comparison */
static double to_double(eval_val v) {
    if (v.tag == VAL_INT) return (double)v.i;
    if (v.tag == VAL_FLOAT) return v.f;
    return 0.0;
}

static int is_numeric(eval_val v) {
    return v.tag == VAL_INT || v.tag == VAL_FLOAT;
}

static int eval_truthy(eval_val v) {
    if (v.tag == VAL_BOOL) return v.b;
    if (v.tag == VAL_INT) return v.i != 0;
    if (v.tag == VAL_FLOAT) return v.f != 0.0;
    return v.tag != VAL_NULL;
}

static eval_val compare_order(int order, cmp_op op) {
    switch (op) {
        case CMP_GT: return val_bool(order > 0);
        case CMP_GE: return val_bool(order >= 0);
        case CMP_LT: return val_bool(order < 0);
        case CMP_LE: return val_bool(order <= 0);
        case CMP_EQ: return val_bool(order == 0);
        case CMP_NE: return val_bool(order != 0);
    }
    return val_null();
}

/* Never round the integer to double for comparison. Truncation only
 * needs a fractional tie-breaker when the integer parts match. */
static int compare_int_float(int64_t i, double f) {
    if (f >= 0x1p63) return -1;
    if (f < -0x1p63) return 1;
    int64_t whole = (int64_t)f;
    if (i != whole) return i > whole ? 1 : -1;
    return ((double)whole > f) - ((double)whole < f);
}

static eval_val eval_cmp(eval_val lv, eval_val rv, cmp_op op) {
    if (lv.tag == VAL_NULL || rv.tag == VAL_NULL) {
        if (op == CMP_EQ) return val_bool(lv.tag == rv.tag);
        if (op == CMP_NE) return val_bool(lv.tag != rv.tag);
        return val_bool(0);
    }
    if (lv.tag == VAL_STR && rv.tag == VAL_STR) return compare_order(strcmp(lv.s, rv.s), op);
    if (lv.tag == VAL_BOOL && rv.tag == VAL_BOOL) return compare_order(lv.b - rv.b, op);
    if (is_numeric(lv) && is_numeric(rv)) {
        if (lv.tag == VAL_INT && rv.tag == VAL_INT)
            return compare_order((lv.i > rv.i) - (lv.i < rv.i), op);
        if ((lv.tag == VAL_FLOAT && isnan(lv.f)) || (rv.tag == VAL_FLOAT && isnan(rv.f)))
            return val_bool(op == CMP_NE);
        if (lv.tag == VAL_INT) return compare_order(compare_int_float(lv.i, rv.f), op);
        if (rv.tag == VAL_INT) return compare_order(-compare_int_float(rv.i, lv.f), op);
        return compare_order((lv.f > rv.f) - (lv.f < rv.f), op);
    }

    /* Date/timestamp comparison — promote date to timestamp (midnight),
     * and try parsing string literals as dates/timestamps */
    if (lv.tag == VAL_DATE || lv.tag == VAL_TIMESTAMP ||
        rv.tag == VAL_DATE || rv.tag == VAL_TIMESTAMP) {
        if (lv.tag == VAL_STR) lv = parse_temporal(lv.s);
        if (rv.tag == VAL_STR) rv = parse_temporal(rv.s);
        if ((lv.tag != VAL_DATE && lv.tag != VAL_TIMESTAMP) ||
            (rv.tag != VAL_DATE && rv.tag != VAL_TIMESTAMP)) return val_bool(op == CMP_NE);
        int32_t ld = lv.tag == VAL_DATE ? lv.date : tf_timestamp_day(lv.ts);
        int32_t rd = rv.tag == VAL_DATE ? rv.date : tf_timestamp_day(rv.ts);
        if (ld != rd) return compare_order(ld > rd ? 1 : -1, op);
        int64_t l = lv.tag == VAL_DATE ? 0 : lv.ts % TF_DAY_US;
        int64_t r = rv.tag == VAL_DATE ? 0 : rv.ts % TF_DAY_US;
        if (l < 0) l += TF_DAY_US;
        if (r < 0) r += TF_DAY_US;
        return compare_order((l > r) - (l < r), op);
    }
    return val_bool(op == CMP_NE);
}

/* Integer overflow follows the same null policy as division by zero. */
static eval_val integer_arith(int64_t x, int64_t y, expr_kind kind) {
    if (kind == EXPR_ADD) {
        if ((y > 0 && x > INT64_MAX - y) || (y < 0 && x < INT64_MIN - y)) return val_null();
        return val_int(x + y);
    }
    if (kind == EXPR_SUB) {
        if ((y > 0 && x < INT64_MIN + y) || (y < 0 && x > INT64_MAX + y)) return val_null();
        return val_int(x - y);
    }
    if (kind == EXPR_MUL) {
        if (x > 0 && (y > INT64_MAX / x || y < INT64_MIN / x)) return val_null();
        if (x < 0 && ((y > 0 && x < INT64_MIN / y) || (y < 0 && y < INT64_MAX / x)))
            return val_null();
        return val_int(x * y);
    }
    return val_null();
}

static eval_val eval_arith(eval_val lv, eval_val rv, expr_kind kind) {
    if (lv.tag == VAL_NULL || rv.tag == VAL_NULL) return val_null();
    if (kind == EXPR_SUB && lv.tag == VAL_DATE && rv.tag == VAL_DATE)
        return val_int((int64_t)lv.date - rv.date);
    if (kind == EXPR_SUB && lv.tag == VAL_TIMESTAMP && rv.tag == VAL_TIMESTAMP)
        return integer_arith(lv.ts, rv.ts, kind);
    if (kind == EXPR_ADD && lv.tag == VAL_INT && (rv.tag == VAL_DATE || rv.tag == VAL_TIMESTAMP))
        return eval_arith(rv, lv, kind);
    if ((kind == EXPR_ADD || kind == EXPR_SUB) && rv.tag == VAL_INT) {
        if (lv.tag == VAL_DATE) {
            eval_val days = integer_arith(lv.date, rv.i, kind);
            if (days.tag == VAL_NULL || days.i < tf_date_from_ymd(0, 1, 1) ||
                days.i > tf_date_from_ymd(9999, 12, 31)) return val_null();
            return val_date((int32_t)days.i);
        }
        if (lv.tag == VAL_TIMESTAMP) {
            eval_val us = integer_arith(lv.ts, rv.i, kind);
            return us.tag == VAL_NULL ? us : val_timestamp(us.i);
        }
    }
    if (!is_numeric(lv) || !is_numeric(rv)) return val_null();
    if (lv.tag == VAL_INT && rv.tag == VAL_INT && kind != EXPR_DIV)
        return integer_arith(lv.i, rv.i, kind);

    /* Float domain */
    double l = to_double(lv);
    double r = to_double(rv);
    switch (kind) {
        case EXPR_ADD: return val_float(l + r);
        case EXPR_SUB: return val_float(l - r);
        case EXPR_MUL: return val_float(l * r);
        case EXPR_DIV:
            if (r == 0.0) return val_null();
            return val_float(l / r);
        default: return val_null();
    }
}

/* Get string representation of a value for string functions */
static const char *val_to_str(eval_val v, char *buf, size_t buf_sz) {
    switch (v.tag) {
        case VAL_STR:  return v.s;
        case VAL_INT:  snprintf(buf, buf_sz, "%lld", (long long)v.i); return buf;
        case VAL_FLOAT:
            if (tf_format_float64(buf, buf_sz, v.f) != TF_OK && buf_sz > 0) buf[0] = '\0';
            return buf;
        case VAL_BOOL: return v.b ? "true" : "false";
        case VAL_DATE: tf_date_format(v.date, buf, buf_sz); return buf;
        case VAL_TIMESTAMP: tf_timestamp_format(v.ts, buf, buf_sz); return buf;
        default: return "";
    }
}

static int index_value(eval_val arg, int64_t *value) {
    if (arg.tag == VAL_INT) *value = arg.i;
    else if (arg.tag == VAL_FLOAT && arg.f >= -0x1p63 && arg.f < 0x1p63)
        *value = (int64_t)arg.f;
    else return 0;
    return 1;
}

/* Return a byte offset at a Unicode scalar boundary. SIZE_MAX counts the
 * entire string. No normalization or grapheme segmentation is implied. */
static size_t utf8_prefix(const char *s, size_t bytes, size_t limit, size_t *count) {
    size_t off = 0, n = 0;
    while (off < bytes && n < limit) {
        size_t width = tf_utf8_scalar_bytes((const uint8_t *)s + off, bytes - off);
        if (!width) return SIZE_MAX;
        off += width;
        n++;
    }
    if (count) *count = n;
    return off;
}

static eval_val eval_func(eval_context *ctx, const char *name, eval_val *args, int n_args) {
    if ((!strcmp(name, "upper") || !strcmp(name, "lower") || !strcmp(name, "initcap")) &&
        n_args == 1) {
        if (args[0].tag == VAL_NULL) return val_null();
        char tmp[64];
        const char *s = val_to_str(args[0], tmp, sizeof(tmp));
        size_t len = strlen(s);
        char *out = string_alloc(ctx, len);
        if (!out) return val_null();
        int upper = !strcmp(name, "upper"), title = !strcmp(name, "initcap");
        int start = 1;
        for (size_t i = 0; i < len; i++) {
            unsigned char ch = (unsigned char)s[i];
            out[i] = ch >= 128 ? s[i] : (char)(upper || (title && start) ? toupper(ch) : tolower(ch));
            start = isspace(ch) || ch == '_' || ch == '-';
        }
        out[len] = '\0';
        return val_str(out);
    }
    if (!strcmp(name, "len") && n_args == 1) {
        if (args[0].tag != VAL_STR) return val_null();
        size_t count;
        const char *s = args[0].s;
        if (utf8_prefix(s, strlen(s), SIZE_MAX, &count) == SIZE_MAX) return val_null();
        return val_int((int64_t)count);
    }

    /* trim(s) */
    if (strcmp(name, "trim") == 0 && n_args == 1) {
        if (args[0].tag == VAL_NULL) return val_null();
        if (args[0].tag != VAL_STR) return val_null();
        const char *s = args[0].s;
        while (*s && isspace((unsigned char)*s)) s++;
        size_t len = strlen(s);
        while (len > 0 && isspace((unsigned char)s[len - 1])) len--;
        char *out = string_alloc(ctx, len);
        if (!out) return val_null();
        memcpy(out, s, len);
        out[len] = '\0';
        return val_str(out);
    }

    /* starts_with(s, prefix) */
    if (strcmp(name, "starts_with") == 0 && n_args == 2) {
        if (args[0].tag == VAL_NULL || args[1].tag == VAL_NULL) return val_null();
        if (args[0].tag != VAL_STR || args[1].tag != VAL_STR) return val_bool(0);
        size_t plen = strlen(args[1].s);
        return val_bool(strncmp(args[0].s, args[1].s, plen) == 0);
    }

    /* ends_with(s, suffix) */
    if (strcmp(name, "ends_with") == 0 && n_args == 2) {
        if (args[0].tag == VAL_NULL || args[1].tag == VAL_NULL) return val_null();
        if (args[0].tag != VAL_STR || args[1].tag != VAL_STR) return val_bool(0);
        size_t slen = strlen(args[0].s);
        size_t xlen = strlen(args[1].s);
        if (xlen > slen) return val_bool(0);
        return val_bool(strcmp(args[0].s + slen - xlen, args[1].s) == 0);
    }

    /* contains(s, substr) */
    if (strcmp(name, "contains") == 0 && n_args == 2) {
        if (args[0].tag == VAL_NULL || args[1].tag == VAL_NULL) return val_null();
        if (args[0].tag != VAL_STR || args[1].tag != VAL_STR) return val_bool(0);
        return val_bool(strstr(args[0].s, args[1].s) != NULL);
    }

    if (!strcmp(name, "slice") || !strcmp(name, "left") || !strcmp(name, "right")) {
        int64_t start = 0, take = -1;
        if (args[0].tag != VAL_STR) return val_null();
        const char *s = args[0].s;
        size_t bytes = strlen(s);
        if (!strcmp(name, "slice")) {
            if (!index_value(args[1], &start) || (n_args == 3 && !index_value(args[2], &take)))
                return val_null();
        } else {
            if (!index_value(args[1], &take)) return val_null();
            if (take <= 0) return val_str("");
            if (!strcmp(name, "right")) start = -take;
        }
        if (start < 0) {
            size_t count;
            if (utf8_prefix(s, bytes, SIZE_MAX, &count) == SIZE_MAX) return val_null();
            start += (int64_t)count;
            if (start < 0) start = 0;
        }
        if ((uint64_t)start >= bytes) return val_str("");
        size_t offset = utf8_prefix(s, bytes, (size_t)start, NULL);
        if (offset == SIZE_MAX) return val_null();
        if (take < 0 || (uint64_t)take >= bytes - offset) return val_str(s + offset);
        size_t len = utf8_prefix(s + offset, bytes - offset, (size_t)take, NULL);
        if (len == SIZE_MAX) return val_null();
        char *out = string_alloc(ctx, len);
        if (!out) return val_null();
        memcpy(out, s + offset, len);
        out[len] = '\0';
        return val_str(out);
    }

    if (!strcmp(name, "concat")) {
        size_t len = 0;
        char tmp[64];
        for (int i = 0; i < n_args; i++) {
            if (args[i].tag == VAL_NULL) continue;
            const char *s = val_to_str(args[i], tmp, sizeof(tmp));
            if (tf_size_add(len, strlen(s), &len) != TF_OK) { ctx->failed = 1; return val_null(); }
        }
        char *out = string_alloc(ctx, len);
        if (!out) return val_null();
        size_t pos = 0;
        for (int i = 0; i < n_args; i++) {
            if (args[i].tag == VAL_NULL) continue;
            const char *s = val_to_str(args[i], tmp, sizeof(tmp));
            size_t n = strlen(s);
            memcpy(out + pos, s, n);
            pos += n;
        }
        out[pos] = '\0';
        return val_str(out);
    }

    if (!strcmp(name, "pad_left") || !strcmp(name, "pad_right")) {
        int64_t width;
        if (args[0].tag == VAL_NULL || !index_value(args[1], &width)) return val_null();
        char tmp[64];
        const char *s = val_to_str(args[0], tmp, sizeof(tmp));
        const char *pad = n_args == 3 && args[2].tag == VAL_STR && *args[2].s ? args[2].s : " ";
        size_t unit = tf_utf8_scalar_bytes((const uint8_t *)pad, strlen(pad));
        size_t bytes = strlen(s), count;
        if (!unit || utf8_prefix(s, bytes, SIZE_MAX, &count) == SIZE_MAX) return val_null();
        if (width <= (int64_t)count) {
            if (args[0].tag == VAL_STR) return args[0];
            width = (int64_t)count;
        }
        if (width > (int64_t)TF_MAX_CELL_BYTES) {
            tf_set_last_error("expression: padding exceeds maximum cell bytes");
            ctx->failed = 1;
            return val_null();
        }
        size_t extra = ((size_t)width - count) * unit;
        char *out = string_alloc(ctx, bytes + extra);
        if (!out) return val_null();
        int left = !strcmp(name, "pad_left");
        memcpy(out + (left ? extra : 0), s, bytes);
        char *dest = out + (left ? 0 : bytes);
        for (size_t i = 0; i < extra; i += unit) memcpy(dest + i, pad, unit);
        out[bytes + extra] = '\0';
        return val_str(out);
    }

    if (strcmp(name, "if") == 0 && n_args == 3) {
        return eval_truthy(args[0]) ? args[1] : args[2];
    }

    /* case_when(cond, value, ..., default) — first matching condition */
    if (strcmp(name, "case_when") == 0 && n_args >= 2) {
        int pair_count = n_args / 2;
        int default_idx = (n_args % 2 == 1) ? n_args - 1 : -1;
        for (int i = 0; i < pair_count; i++) {
            if (eval_truthy(args[i * 2])) return args[i * 2 + 1];
        }
        return default_idx >= 0 ? args[default_idx] : val_null();
    }

    /* case_match(value, key, result, ..., default) — first equal key */
    if (strcmp(name, "case_match") == 0 && n_args >= 3) {
        int remaining = n_args - 1;
        int pair_count = remaining / 2;
        int default_idx = (remaining % 2 == 1) ? n_args - 1 : -1;
        for (int i = 0; i < pair_count; i++) {
            eval_val eq = eval_cmp(args[0], args[1 + i * 2], CMP_EQ);
            if (eq.tag == VAL_BOOL && eq.b) return args[2 + i * 2];
        }
        return default_idx >= 0 ? args[default_idx] : val_null();
    }

    /* if_any(pred, ...) / if_all(pred, ...) — row-local boolean reduction */
    if (strcmp(name, "if_any") == 0) {
        for (int i = 0; i < n_args; i++) {
            if (eval_truthy(args[i])) return val_bool(1);
        }
        return val_bool(0);
    }
    if (strcmp(name, "if_all") == 0) {
        for (int i = 0; i < n_args; i++) {
            if (!eval_truthy(args[i])) return val_bool(0);
        }
        return val_bool(1);
    }

    /* coalesce(a, b, ...) — first non-null */
    if (strcmp(name, "coalesce") == 0) {
        for (int i = 0; i < n_args; i++) {
            if (args[i].tag != VAL_NULL) return args[i];
        }
        return val_null();
    }

    /* between(x, lower, upper) / inrange(x, lower, upper) — inclusive range predicate */
    if ((strcmp(name, "between") == 0 || strcmp(name, "inrange") == 0) && n_args == 3) {
        if (args[0].tag == VAL_NULL || args[1].tag == VAL_NULL || args[2].tag == VAL_NULL)
            return val_null();
        eval_val ge = eval_cmp(args[0], args[1], CMP_GE);
        eval_val le = eval_cmp(args[0], args[2], CMP_LE);
        if (ge.tag != VAL_BOOL || le.tag != VAL_BOOL) return val_null();
        return val_bool(ge.b && le.b);
    }

    /* ---- Date/time functions ---- */

    if ((strcmp(name, "year") == 0 || strcmp(name, "month") == 0 ||
         strcmp(name, "day") == 0 || strcmp(name, "hour") == 0 ||
         strcmp(name, "minute") == 0 || strcmp(name, "second") == 0 ||
         strcmp(name, "weekday") == 0 || strcmp(name, "epoch") == 0) && n_args == 1) {
        if (args[0].tag == VAL_NULL) return val_null();
        int y, mo, d, h, mi, se, frac, is_ts, is_str;
        int32_t days;
        int64_t us;
        if (!eval_temporal_parts(args[0], &y, &mo, &d, &h, &mi, &se, &frac,
                                 &days, &us, &is_ts, &is_str)) return val_null();
        (void)frac; (void)is_str;
        if (strcmp(name, "year") == 0) return val_int(y);
        if (strcmp(name, "month") == 0) return val_int(mo);
        if (strcmp(name, "day") == 0) return val_int(d);
        if (strcmp(name, "hour") == 0) return val_int(h);
        if (strcmp(name, "minute") == 0) return val_int(mi);
        if (strcmp(name, "second") == 0) return val_int(se);
        if (strcmp(name, "weekday") == 0) return val_int(tf_date_weekday(days));
        if (strcmp(name, "epoch") == 0) {
            if (is_ts) return val_int(timestamp_epoch_seconds(us));
            return val_int((int64_t)days * 86400LL);
        }
    }

    if (strcmp(name, "date_trunc") == 0 && n_args == 2) {
        if (args[0].tag == VAL_NULL || args[1].tag != VAL_STR) return val_null();
        tf_trunc_level level;
        if (!expr_parse_trunc_level(args[1].s, &level)) return val_null();
        int y, mo, d, h, mi, se, frac, is_ts, is_str;
        int32_t days;
        int64_t us;
        if (!eval_temporal_parts(args[0], &y, &mo, &d, &h, &mi, &se, &frac,
                                 &days, &us, &is_ts, &is_str)) return val_null();
        (void)y; (void)mo; (void)d; (void)h; (void)mi; (void)se; (void)frac;
        if (args[0].tag == VAL_DATE) return val_date(tf_trunc_date(days, level));
        if (is_ts && !tf_trunc_timestamp(us, level, &us)) return val_null();
        if (args[0].tag == VAL_TIMESTAMP) return val_timestamp(us);
        if (is_str) {
            char *out = string_alloc(ctx, 63);
            if (!out) return val_null();
            if (is_ts) {
                tf_timestamp_format(us, out, 64);
            } else {
                tf_date_format(tf_trunc_date(days, level), out, 64);
            }
            return val_str(out);
        }
    }

    /* ---- Math functions ---- */

    /* abs(x) */
    if (strcmp(name, "abs") == 0 && n_args == 1) {
        if (args[0].tag == VAL_INT)
            return args[0].i < 0 ? integer_arith(0, args[0].i, EXPR_SUB) : args[0];
        if (args[0].tag == VAL_FLOAT) return val_float(fabs(args[0].f));
        return val_null();
    }

    if ((!strcmp(name, "round") || !strcmp(name, "floor") || !strcmp(name, "ceil")) && n_args == 1) {
        if (args[0].tag == VAL_INT) return args[0];
        if (args[0].tag != VAL_FLOAT) return val_null();
        double v = !strcmp(name, "round") ? round(args[0].f) :
                   !strcmp(name, "floor") ? floor(args[0].f) : ceil(args[0].f);
        return tf_float64_is_int64(v) ? val_int((int64_t)v) : val_null();
    }

    if ((!strcmp(name, "min") || !strcmp(name, "least") ||
         !strcmp(name, "max") || !strcmp(name, "greatest")) && n_args >= 2) {
        cmp_op op = !strcmp(name, "min") || !strcmp(name, "least") ? CMP_LT : CMP_GT;
        eval_val best = args[0];
        for (int i = 0; i < n_args; i++) {
            if (!is_numeric(args[i])) return val_null();
            if (eval_cmp(args[i], best, op).b) best = args[i];
        }
        return best;
    }

    /* sign(x) — returns -1, 0, or 1 */
    if (strcmp(name, "sign") == 0 && n_args == 1) {
        if (args[0].tag == VAL_INT)
            return val_int(args[0].i > 0 ? 1 : (args[0].i < 0 ? -1 : 0));
        if (args[0].tag == VAL_FLOAT)
            return val_int(args[0].f > 0 ? 1 : (args[0].f < 0 ? -1 : 0));
        return val_null();
    }

    /* nullif(a, b) — returns NULL if a == b, else a */
    if (strcmp(name, "nullif") == 0 && n_args == 2) {
        return eval_cmp(args[0], args[1], CMP_EQ).b ? val_null() : args[0];
    }

    /* replace(s, old, new) — string replace */
    if (strcmp(name, "replace") == 0 && n_args == 3) {
        if (args[0].tag == VAL_NULL) return val_null();
        if (args[0].tag != VAL_STR || args[1].tag != VAL_STR || args[2].tag != VAL_STR)
            return val_null();
        const char *s = args[0].s;
        const char *old_s = args[1].s;
        const char *new_s = args[2].s;
        size_t old_len = strlen(old_s);
        size_t new_len = strlen(new_s);
        if (old_len == 0) return args[0];
        size_t len = strlen(s);
        const char *hit;
        for (const char *p = s; (hit = strstr(p, old_s)); p = hit + old_len) {
            if (tf_size_add(len - old_len, new_len, &len) != TF_OK) { ctx->failed = 1; return val_null(); }
        }
        char *out = string_alloc(ctx, len);
        if (!out) return val_null();
        char *dst = out;
        while ((hit = strstr(s, old_s))) {
            size_t before = (size_t)(hit - s);
            memcpy(dst, s, before);
            memcpy(dst + before, new_s, new_len);
            dst += before + new_len;
            s = hit + old_len;
        }
        memcpy(dst, s, strlen(s) + 1);
        return val_str(out);
    }

    /* pow(x, y) */
    if (strcmp(name, "pow") == 0 && n_args == 2) {
        if (!is_numeric(args[0]) || !is_numeric(args[1])) return val_null();
        return val_float(pow(to_double(args[0]), to_double(args[1])));
    }

    /* sqrt(x) */
    if (strcmp(name, "sqrt") == 0 && n_args == 1) {
        if (!is_numeric(args[0])) return val_null();
        double v = to_double(args[0]);
        if (v < 0) return val_null();
        return val_float(sqrt(v));
    }

    /* log(x) — natural log */
    if (strcmp(name, "log") == 0 && n_args == 1) {
        if (!is_numeric(args[0])) return val_null();
        double v = to_double(args[0]);
        if (v <= 0) return val_null();
        return val_float(log(v));
    }

    /* exp(x) */
    if (strcmp(name, "exp") == 0 && n_args == 1) {
        if (!is_numeric(args[0])) return val_null();
        return val_float(exp(to_double(args[0])));
    }

    /* mod(a, b) — modulo */
    if (strcmp(name, "mod") == 0 && n_args == 2) {
        if (!is_numeric(args[0]) || !is_numeric(args[1])) return val_null();
        if (args[0].tag == VAL_INT && args[1].tag == VAL_INT) {
            if (args[1].i == 0) return val_null();
            if (args[1].i == -1) return val_int(0);
            return val_int(args[0].i % args[1].i);
        }
        double b = to_double(args[1]);
        if (b == 0.0) return val_null();
        return val_float(fmod(to_double(args[0]), b));
    }

    /* ---- Aliases ---- */

    /* substr → slice */
    if (strcmp(name, "substr") == 0 && n_args >= 2)
        return eval_func(ctx, "slice", args, n_args);

    /* length → len */
    if (strcmp(name, "length") == 0 && n_args == 1)
        return eval_func(ctx, "len", args, n_args);

    /* lpad → pad_left */
    if (strcmp(name, "lpad") == 0 && n_args >= 2)
        return eval_func(ctx, "pad_left", args, n_args);

    /* rpad → pad_right */
    if (strcmp(name, "rpad") == 0 && n_args >= 2)
        return eval_func(ctx, "pad_right", args, n_args);

    return val_null(); /* unknown function */
}

static eval_val eval_node(eval_context *ctx, const tf_expr *e, const tf_batch *batch, size_t row) {
    if (ctx->failed) return val_null();
    switch (e->kind) {
        case EXPR_LIT_INT:
            return val_int(e->lit_int);
        case EXPR_LIT_FLOAT:
            return val_float(e->lit_float);
        case EXPR_LIT_STR:
            return val_str(e->lit_str);
        case EXPR_LIT_BOOL:
            return val_bool(e->lit_bool);
        case EXPR_COL_REF: {
            int ci = tf_batch_col_index(batch, e->col_name);
            if (ci < 0) return val_null();
            if (tf_batch_is_null(batch, row, ci)) return val_null();
            switch (batch->col_types[ci]) {
                case TF_TYPE_BOOL:      return val_bool(tf_batch_get_bool(batch, row, ci));
                case TF_TYPE_INT64:     return val_int(tf_batch_get_int64(batch, row, ci));
                case TF_TYPE_FLOAT64:   return val_float(tf_batch_get_float64(batch, row, ci));
                case TF_TYPE_STRING:    return val_str(tf_batch_get_string(batch, row, ci));
                case TF_TYPE_DATE:      return val_date(tf_batch_get_date(batch, row, ci));
                case TF_TYPE_TIMESTAMP: return val_timestamp(tf_batch_get_timestamp(batch, row, ci));
                default:                return val_null();
            }
        }
        case EXPR_CMP: {
            eval_val lv = eval_node(ctx, e->cmp.left, batch, row);
            eval_val rv = eval_node(ctx, e->cmp.right, batch, row);
            return eval_cmp(lv, rv, e->cmp.op);
        }
        case EXPR_AND:
        case EXPR_OR: {
            int left = eval_truthy(eval_node(ctx, e->binary.left, batch, row));
            if (left == (e->kind == EXPR_OR)) return val_bool(left);
            return val_bool(eval_truthy(eval_node(ctx, e->binary.right, batch, row)));
        }
        case EXPR_NOT:
            return val_bool(!eval_truthy(eval_node(ctx, e->child, batch, row)));
        case EXPR_NEG: {
            eval_val cv = eval_node(ctx, e->child, batch, row);
            if (cv.tag == VAL_INT) return integer_arith(0, cv.i, EXPR_SUB);
            if (cv.tag == VAL_FLOAT) return val_float(-cv.f);
            return val_null();
        }
        case EXPR_ADD: case EXPR_SUB: case EXPR_MUL: case EXPR_DIV: {
            eval_val lv = eval_node(ctx, e->binary.left, batch, row);
            eval_val rv = eval_node(ctx, e->binary.right, batch, row);
            return eval_arith(lv, rv, e->kind);
        }
        case EXPR_FUNC_CALL: {
            eval_val local[4];
            int n = e->func.n_args;
            eval_val *argv = local;
            if (n > 4) {
                size_t bytes;
                if (tf_size_mul((size_t)n, sizeof(*argv), &bytes) != TF_OK) {
                    ctx->failed = 1;
                    return val_null();
                }
                argv = eval_alloc(ctx, bytes);
                if (!argv) return val_null();
            }
            for (int i = 0; i < n; i++)
                argv[i] = eval_node(ctx, e->func.args[i], batch, row);
            if (ctx->failed) return val_null();
            return eval_func(ctx, e->func.name, argv, n);
        }
    }
    return val_null();
}

int tf_expr_eval(tf_expr *e, const tf_batch *batch, size_t row, bool *result) {
    eval_context ctx = { .root = e };
    tf_arena_reset(e->scratch);
    eval_val v = eval_node(&ctx, e, batch, row);
    if (ctx.failed) return TF_ERROR;
    *result = eval_truthy(v);
    return TF_OK;
}

int tf_expr_eval_val(tf_expr *e, const tf_batch *batch, size_t row,
                     tf_eval_result *result) {
    eval_context ctx = { .root = e };
    tf_arena_reset(e->scratch);
    eval_val v = eval_node(&ctx, e, batch, row);
    if (ctx.failed) return TF_ERROR;
    switch (v.tag) {
        case VAL_NULL:
            result->type = TF_TYPE_NULL;
            break;
        case VAL_INT:
            result->type = TF_TYPE_INT64;
            result->i = v.i;
            break;
        case VAL_FLOAT:
            result->type = TF_TYPE_FLOAT64;
            result->f = v.f;
            break;
        case VAL_STR:
            result->type = TF_TYPE_STRING;
            result->s = v.s;
            break;
        case VAL_BOOL:
            result->type = TF_TYPE_BOOL;
            result->b = v.b != 0;
            break;
        case VAL_DATE:
            result->type = TF_TYPE_DATE;
            result->date = v.date;
            break;
        case VAL_TIMESTAMP:
            result->type = TF_TYPE_TIMESTAMP;
            result->i = v.ts;
            break;
    }
    return TF_OK;
}
