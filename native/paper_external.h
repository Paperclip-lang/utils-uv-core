#ifndef PAPER_EXTERNAL_H
#define PAPER_EXTERNAL_H

#include <stdint.h>

/* A driver is shared by pending operations on the executor thread.
 * A timeout of zero makes drive nonblocking; UINT64_MAX has no deadline.
 * wake may be called by another thread while the executor is in drive. */
typedef struct {
    void *state;
    void (*drive)(void *state, uint64_t timeout_ns);
    void (*wake)(void *state);
} PaperExternalDriver;

typedef struct PaperExternalOperation PaperExternalOperation;
struct PaperExternalOperation {
    PaperExternalDriver *driver;
    /* Return zero while pending, or one after writing the result and releasing
     * the operation. On cancellation, release it without publishing a result. */
    int (*step)(PaperExternalOperation *operation, int cancel, uintptr_t *result);
    /* Receives the address of an unclaimed uintptr_t result. */
    void (*drop_result)(void *result);
};

#endif
