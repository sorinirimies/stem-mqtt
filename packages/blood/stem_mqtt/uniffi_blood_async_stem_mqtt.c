/* UniFFI 0.33: one continuation per poll. Never invoke Blood on a Rust thread. */
#if defined(UNIFFI_BLOOD_ASYNC_TIMEOUTS)
#if !defined(_POSIX_C_SOURCE)
#define _POSIX_C_SOURCE 200809L
#elif _POSIX_C_SOURCE < 200112L
#error "timed waiter requires _POSIX_C_SOURCE >= 200112L"
#endif
#endif
#if !defined(__linux__)
#error "Blood async waiter is currently supported only on Linux"
#endif
#include <errno.h>
#include <pthread.h>
#include <sched.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdlib.h>
#include <time.h>

typedef void (*uniffi_blood_continuation)(uint64_t, int8_t);
typedef void (*uniffi_blood_poll)(uint64_t, uniffi_blood_continuation, uint64_t);
typedef void (*uniffi_blood_cancel)(uint64_t);

struct uniffi_blood_waiter {
    pthread_mutex_t mutex;
    pthread_cond_t ready;
    int notified;
    int8_t result;
    _Atomic int callback_done;
};

static void uniffi_blood_wake(uint64_t data, int8_t result) {
    struct uniffi_blood_waiter *waiter = (struct uniffi_blood_waiter *)(uintptr_t)data;
    pthread_mutex_lock(&waiter->mutex);
    waiter->result = result;
    waiter->notified = 1;
    pthread_cond_signal(&waiter->ready);
    pthread_mutex_unlock(&waiter->mutex);
    /* Do not let the waiter destroy or reuse the mutex while unlock is still
       executing on a worker. This is the callback's last access to waiter. */
    atomic_store_explicit(&waiter->callback_done, 1, memory_order_release);
}

static int8_t uniffi_blood_wait(uint64_t future, uniffi_blood_poll poll) {
    /* A cancelled wait must not leave a Rust continuation pointing at this
       stack frame. Cancellation is not otherwise supported by the wrapper. */
    int previous_cancel_state;
    if (pthread_setcancelstate(PTHREAD_CANCEL_DISABLE, &previous_cancel_state) != 0) return -1;
    struct uniffi_blood_waiter waiter;
    if (pthread_mutex_init(&waiter.mutex, 0) != 0) {
        pthread_setcancelstate(previous_cancel_state, 0);
        return -1;
    }
    if (pthread_cond_init(&waiter.ready, 0) != 0) {
        pthread_mutex_destroy(&waiter.mutex);
        pthread_setcancelstate(previous_cancel_state, 0);
        return -1;
    }
    atomic_init(&waiter.callback_done, 0);
    int8_t result;
    do {
        waiter.notified = 0;
        atomic_store_explicit(&waiter.callback_done, 0, memory_order_relaxed);
        /* Poll can invoke the callback synchronously: never hold the lock here. */
        poll(future, uniffi_blood_wake, (uint64_t)(uintptr_t)&waiter);
        pthread_mutex_lock(&waiter.mutex);
        while (!waiter.notified) pthread_cond_wait(&waiter.ready, &waiter.mutex);
        result = waiter.result;
        pthread_mutex_unlock(&waiter.mutex);
        while (!atomic_load_explicit(&waiter.callback_done, memory_order_acquire)) sched_yield();
    } while (result == 1); /* Wake: poll again; Ready is 0. */
    pthread_cond_destroy(&waiter.ready);
    pthread_mutex_destroy(&waiter.mutex);
    pthread_setcancelstate(previous_cancel_state, 0);
#ifdef UNIFFI_BLOOD_ASYNC_DETAILED
    /* Setup failures return -1 before poll; invalid callbacks return -2 after
       poll, so the owner can cancel and complete before freeing. */
    return result == 0 ? 0 : -2;
#else
    return result == 0 ? 0 : -1;
#endif
}

#ifdef UNIFFI_BLOOD_ASYNC_TIMEOUTS
/* 0 = ready, 1 = deadline expired, -1 = setup failure before polling,
   -2 = continuation/wait failure after polling and cancellation. A caller
   receiving 1 MUST complete and discard the result before freeing the future:
   it may already have been lowered when the deadline won. Milliseconds start
   here, after the future constructor; they cannot preempt synchronous poll,
   cancellation, future drop, or the final callback handoff. */
static int8_t uniffi_blood_wait_timed(uint64_t future, uniffi_blood_poll poll,
                                      uniffi_blood_cancel cancel, uint32_t millis) {
    int previous_cancel_state;
    if (pthread_setcancelstate(PTHREAD_CANCEL_DISABLE, &previous_cancel_state) != 0) return -1;
    struct timespec deadline;
    if (clock_gettime(CLOCK_MONOTONIC, &deadline) != 0) {
        pthread_setcancelstate(previous_cancel_state, 0);
        return -1;
    }
    deadline.tv_sec += millis / 1000;
    deadline.tv_nsec += (long)(millis % 1000) * 1000000L;
    if (deadline.tv_nsec >= 1000000000L) { deadline.tv_sec++; deadline.tv_nsec -= 1000000000L; }
    struct uniffi_blood_waiter waiter;
    pthread_condattr_t attr;
    if (pthread_mutex_init(&waiter.mutex, 0) != 0) {
        pthread_setcancelstate(previous_cancel_state, 0); return -1;
    }
    if (pthread_condattr_init(&attr) != 0) {
        pthread_mutex_destroy(&waiter.mutex); pthread_setcancelstate(previous_cancel_state, 0); return -1;
    }
    if (pthread_condattr_setclock(&attr, CLOCK_MONOTONIC) != 0 ||
        pthread_cond_init(&waiter.ready, &attr) != 0) {
        pthread_condattr_destroy(&attr); pthread_mutex_destroy(&waiter.mutex);
        pthread_setcancelstate(previous_cancel_state, 0); return -1;
    }
    pthread_condattr_destroy(&attr);
    atomic_init(&waiter.callback_done, 0);
    int8_t result = -1;
    for (;;) {
        waiter.notified = 0;
        atomic_store_explicit(&waiter.callback_done, 0, memory_order_relaxed);
        poll(future, uniffi_blood_wake, (uint64_t)(uintptr_t)&waiter);
        if (pthread_mutex_lock(&waiter.mutex) != 0) abort();
        int rc = 0;
        while (!waiter.notified && rc == 0)
            rc = pthread_cond_timedwait(&waiter.ready, &waiter.mutex, &deadline);
        struct timespec now;
        if (clock_gettime(CLOCK_MONOTONIC, &now) != 0) abort();
        int expired = rc == ETIMEDOUT || now.tv_sec > deadline.tv_sec ||
            (now.tv_sec == deadline.tv_sec && now.tv_nsec >= deadline.tv_nsec);
        if (pthread_mutex_unlock(&waiter.mutex) != 0) abort();
        /* Even a callback racing with cancellation may still touch the stack. */
        if (expired || (rc != 0 && rc != ETIMEDOUT)) cancel(future);
        if (pthread_mutex_lock(&waiter.mutex) != 0) abort();
        while (!waiter.notified)
            if (pthread_cond_wait(&waiter.ready, &waiter.mutex) != 0) abort();
        int8_t code = waiter.result;
        if (pthread_mutex_unlock(&waiter.mutex) != 0) abort();
        while (!atomic_load_explicit(&waiter.callback_done, memory_order_acquire)) sched_yield();
        if (expired) { result = 1; break; }
        if (rc != 0 && rc != ETIMEDOUT) { result = -2; break; }
        if (code == 0) { result = 0; break; }
        if (code != 1) { cancel(future); result = -2; break; }
        /* The callback may have crossed the deadline while finishing its
           final handoff; do not start a new poll after that deadline. */
        if (clock_gettime(CLOCK_MONOTONIC, &now) != 0) abort();
        if (now.tv_sec > deadline.tv_sec ||
            (now.tv_sec == deadline.tv_sec && now.tv_nsec >= deadline.tv_nsec)) {
            cancel(future); result = 1; break;
        }
    }
    pthread_cond_destroy(&waiter.ready);
    pthread_mutex_destroy(&waiter.mutex);
    pthread_setcancelstate(previous_cancel_state, 0);
    return result;
}
#endif

extern void ffi_mqtt_blood_facade_rust_future_poll_rust_buffer(uint64_t, uniffi_blood_continuation, uint64_t);
int8_t uniffi_blood_wait_stem_mqtt_29(uint64_t future) { return uniffi_blood_wait(future, ffi_mqtt_blood_facade_rust_future_poll_rust_buffer); }

extern void ffi_mqtt_blood_facade_rust_future_poll_rust_buffer(uint64_t, uniffi_blood_continuation, uint64_t);
int8_t uniffi_blood_wait_stem_mqtt_30(uint64_t future) { return uniffi_blood_wait(future, ffi_mqtt_blood_facade_rust_future_poll_rust_buffer); }

extern void ffi_mqtt_blood_facade_rust_future_poll_rust_buffer(uint64_t, uniffi_blood_continuation, uint64_t);
int8_t uniffi_blood_wait_stem_mqtt_31(uint64_t future) { return uniffi_blood_wait(future, ffi_mqtt_blood_facade_rust_future_poll_rust_buffer); }

extern void ffi_mqtt_blood_facade_rust_future_poll_rust_buffer(uint64_t, uniffi_blood_continuation, uint64_t);
int8_t uniffi_blood_wait_stem_mqtt_32(uint64_t future) { return uniffi_blood_wait(future, ffi_mqtt_blood_facade_rust_future_poll_rust_buffer); }

extern void ffi_mqtt_blood_facade_rust_future_poll_rust_buffer(uint64_t, uniffi_blood_continuation, uint64_t);
int8_t uniffi_blood_wait_stem_mqtt_33(uint64_t future) { return uniffi_blood_wait(future, ffi_mqtt_blood_facade_rust_future_poll_rust_buffer); }

extern void ffi_mqtt_blood_facade_rust_future_poll_void(uint64_t, uniffi_blood_continuation, uint64_t);
int8_t uniffi_blood_wait_stem_mqtt_38(uint64_t future) { return uniffi_blood_wait(future, ffi_mqtt_blood_facade_rust_future_poll_void); }

extern void ffi_mqtt_blood_facade_rust_future_poll_void(uint64_t, uniffi_blood_continuation, uint64_t);
int8_t uniffi_blood_wait_stem_mqtt_39(uint64_t future) { return uniffi_blood_wait(future, ffi_mqtt_blood_facade_rust_future_poll_void); }

extern void ffi_mqtt_blood_facade_rust_future_poll_rust_buffer(uint64_t, uniffi_blood_continuation, uint64_t);
int8_t uniffi_blood_wait_stem_mqtt_44(uint64_t future) { return uniffi_blood_wait(future, ffi_mqtt_blood_facade_rust_future_poll_rust_buffer); }

extern void ffi_mqtt_blood_facade_rust_future_poll_void(uint64_t, uniffi_blood_continuation, uint64_t);
int8_t uniffi_blood_wait_stem_mqtt_45(uint64_t future) { return uniffi_blood_wait(future, ffi_mqtt_blood_facade_rust_future_poll_void); }

extern void ffi_mqtt_blood_facade_rust_future_poll_rust_buffer(uint64_t, uniffi_blood_continuation, uint64_t);
int8_t uniffi_blood_wait_stem_mqtt_50(uint64_t future) { return uniffi_blood_wait(future, ffi_mqtt_blood_facade_rust_future_poll_rust_buffer); }

extern void ffi_mqtt_blood_facade_rust_future_poll_rust_buffer(uint64_t, uniffi_blood_continuation, uint64_t);
int8_t uniffi_blood_wait_stem_mqtt_51(uint64_t future) { return uniffi_blood_wait(future, ffi_mqtt_blood_facade_rust_future_poll_rust_buffer); }

extern void ffi_mqtt_blood_facade_rust_future_poll_void(uint64_t, uniffi_blood_continuation, uint64_t);
int8_t uniffi_blood_wait_stem_mqtt_52(uint64_t future) { return uniffi_blood_wait(future, ffi_mqtt_blood_facade_rust_future_poll_void); }

extern void ffi_mqtt_blood_facade_rust_future_poll_u64(uint64_t, uniffi_blood_continuation, uint64_t);
int8_t uniffi_blood_wait_stem_mqtt_55(uint64_t future) { return uniffi_blood_wait(future, ffi_mqtt_blood_facade_rust_future_poll_u64); }

extern void ffi_mqtt_blood_facade_rust_future_poll_u64(uint64_t, uniffi_blood_continuation, uint64_t);
int8_t uniffi_blood_wait_stem_mqtt_56(uint64_t future) { return uniffi_blood_wait(future, ffi_mqtt_blood_facade_rust_future_poll_u64); }

extern void ffi_mqtt_blood_facade_rust_future_poll_u64(uint64_t, uniffi_blood_continuation, uint64_t);
int8_t uniffi_blood_wait_stem_mqtt_57(uint64_t future) { return uniffi_blood_wait(future, ffi_mqtt_blood_facade_rust_future_poll_u64); }

extern void ffi_mqtt_blood_facade_rust_future_poll_u64(uint64_t, uniffi_blood_continuation, uint64_t);
int8_t uniffi_blood_wait_stem_mqtt_58(uint64_t future) { return uniffi_blood_wait(future, ffi_mqtt_blood_facade_rust_future_poll_u64); }

extern void ffi_mqtt_blood_facade_rust_future_poll_u8(uint64_t, uniffi_blood_continuation, uint64_t);
int8_t uniffi_blood_wait_stem_mqtt_59(uint64_t future) { return uniffi_blood_wait(future, ffi_mqtt_blood_facade_rust_future_poll_u8); }

extern void ffi_mqtt_blood_facade_rust_future_poll_void(uint64_t, uniffi_blood_continuation, uint64_t);
int8_t uniffi_blood_wait_stem_mqtt_61(uint64_t future) { return uniffi_blood_wait(future, ffi_mqtt_blood_facade_rust_future_poll_void); }

extern void ffi_mqtt_blood_facade_rust_future_poll_rust_buffer(uint64_t, uniffi_blood_continuation, uint64_t);
int8_t uniffi_blood_wait_stem_mqtt_118(uint64_t future) { return uniffi_blood_wait(future, ffi_mqtt_blood_facade_rust_future_poll_rust_buffer); }
