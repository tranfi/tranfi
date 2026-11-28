#ifndef TF_RYU_BRIDGE_H
#define TF_RYU_BRIDGE_H

/* Internal, allocation-free conversion. The caller supplies at least 25 bytes;
 * the returned length excludes the terminator (which Ryu does not write). */
#if defined(__GNUC__)
__attribute__((visibility("hidden")))
#endif
int tf_ryu_format(double value, char *buffer);

#endif
