/* Compile the pinned upstream source once. Namespace and hide its entrypoints
 * so embedding Tranfi cannot collide with another library's Ryu symbols. */
#include <inttypes.h>

#define d2s_buffered_n tf_ryu_format
#define d2s_buffered tf_ryu_buffered
#define d2s tf_ryu_allocated
#if defined(__GNUC__)
#pragma GCC visibility push(hidden)
#endif
#include "ryu/ryu.h"
#if defined(__GNUC__)
#pragma GCC visibility pop
#endif

/* Definitions inherit hidden declarations; libc includes retain default visibility. */
#include "ryu/d2s.c"
