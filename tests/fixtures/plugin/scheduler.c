#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#if defined(_WIN32)
#ifndef _WIN32_WINNT
#define _WIN32_WINNT 0x0600
#endif
#include <windows.h>
#define EXPORT __declspec(dllexport)
#else
#include <pthread.h>
#define EXPORT
#endif

typedef struct { void *ptr; size_t len; } buffer;
typedef struct {
    uint32_t abi_version; void *host_ctx;
    int (*call)(void *, const char *, const uint8_t *, size_t, buffer *);
    void (*free_buffer)(void *, size_t);
} host_api;
typedef struct {
    uint32_t abi_version;
    int (*call)(const char *, const uint8_t *, size_t, buffer *);
    void (*free_buffer)(void *, size_t);
    void (*shutdown)(void);
} plugin_api;
static const host_api *host;
static char *registration, *pick_response, *continuity_response, *continuity_next;
static int wait_for_cancel, canceled;
#if defined(_WIN32)
static SRWLOCK mutex = SRWLOCK_INIT;
static CONDITION_VARIABLE changed = CONDITION_VARIABLE_INIT;
#else
static pthread_mutex_t mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t changed = PTHREAD_COND_INITIALIZER;
#endif
static int reply(buffer *out, const char *text) {
    out->len = strlen(text); out->ptr = malloc(out->len);
    if (!out->ptr && out->len) return 1;
    memcpy(out->ptr, text, out->len); return 0;
}
static int configure(char **target, const uint8_t *input, size_t len, buffer *out) {
    char *copy = malloc(len + 1); if (!copy) return 1;
    memcpy(copy, input, len); copy[len] = 0;
    free(*target); *target = copy;
    return reply(out, "{\"ok\":true,\"result\":null}");
}
static void release(void *ptr, size_t len) { (void)len; free(ptr); }
static int observe(const uint8_t *input, size_t len) {
    buffer output = {0};
    int rc = host->call(host->host_ctx, "host.log", input, len, &output);
    if (output.ptr) host->free_buffer(output.ptr, output.len);
    return rc;
}
static int call(const char *method, const uint8_t *input, size_t len, buffer *out) {
    if (!strcmp(method, "fixture.registration")) return configure(&registration,input,len,out);
    if (!strcmp(method, "fixture.pick")) return configure(&pick_response,input,len,out);
    if (!strcmp(method, "fixture.continuity")) return configure(&continuity_response,input,len,out);
    if (!strcmp(method, "fixture.continuity_next")) return configure(&continuity_next,input,len,out);
    if (!strcmp(method, "fixture.wait_for_cancel")) {
        wait_for_cancel = 1; return reply(out,"{\"ok\":true,\"result\":null}");
    }
    if (!strcmp(method, "plugin.register")) return reply(out,registration);
    if (!strcmp(method, "scheduler.pick.cancel")) {
        int rc = observe(input,len);
#if defined(_WIN32)
        AcquireSRWLockExclusive(&mutex); canceled = 1;
        WakeConditionVariable(&changed); ReleaseSRWLockExclusive(&mutex);
#else
        pthread_mutex_lock(&mutex); canceled = 1;
        pthread_cond_signal(&changed); pthread_mutex_unlock(&mutex);
#endif
        if (rc) return rc;
        return reply(out,"{\"ok\":true,\"result\":null}");
    }
    if (!strcmp(method, "scheduler.pick")) {
        if (observe(input,len)) return 1;
        if (wait_for_cancel) {
#if defined(_WIN32)
            AcquireSRWLockExclusive(&mutex);
            while (!canceled) {
                if (!SleepConditionVariableSRW(&changed, &mutex, INFINITE, 0)) {
                    ReleaseSRWLockExclusive(&mutex); return 1;
                }
            }
            ReleaseSRWLockExclusive(&mutex);
#else
            pthread_mutex_lock(&mutex);
            while (!canceled) pthread_cond_wait(&changed,&mutex);
            pthread_mutex_unlock(&mutex);
#endif
        }
        return reply(out,pick_response ? pick_response : "{\"ok\":true,\"result\":{}}");
    }
    if (!strcmp(method, "websocket.response_event")) {
        if (observe(input,len)) return 1;
        return reply(out,"{\"ok\":true,\"result\":{}}");
    }
    if (!strcmp(method, "scheduler.continuity")) {
        if (observe(input,len)) return 1;
        int rc = reply(out,continuity_response ? continuity_response : "{\"ok\":true,\"result\":{}}");
        if (continuity_next) {
            free(continuity_response); continuity_response = continuity_next; continuity_next = NULL;
        }
        return rc;
    }
    return reply(out,"{\"ok\":false,\"error\":{\"code\":\"fixture\",\"message\":\"unknown method\"}}");
}
static void shutdown_plugin(void) {}
EXPORT int cliproxy_plugin_init(const host_api *api, plugin_api *out) {
    if (!api || api->abi_version != 1) return 1;
    host = api; out->abi_version = 1; out->call = call;
    out->free_buffer = release; out->shutdown = shutdown_plugin; return 0;
}
