#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <stdatomic.h>
#include <pthread.h>
#include <unistd.h>

typedef struct { void *ptr; size_t len; } buffer;
typedef struct {
    uint32_t abi_version;
    void *host_ctx;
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
static int gate = -1;
static atomic_uint entered, canceled, completed, lifecycle_calls, shutdowns;
static pthread_mutex_t mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t changed = PTHREAD_COND_INITIALIZER;

static void state(uint32_t *out) {
    out[0] = atomic_load(&entered);
    out[1] = atomic_load(&canceled);
    out[2] = atomic_load(&completed);
    out[3] = atomic_load(&lifecycle_calls);
    out[4] = atomic_load(&shutdowns);
}
static int reply(buffer *out, const void *bytes, size_t len) {
    out->ptr = malloc(len);
    if (!out->ptr && len) return 1;
    memcpy(out->ptr, bytes, len);
    out->len = len;
    return 0;
}
static int call(const char *method, const uint8_t *request, size_t len, buffer *out) {
    const char *json = "{\"ok\":true,\"result\":{}}";
    if (!strcmp(method, "plugin.register")) {
        json = "{\"ok\":true,\"result\":{\"schema_version\":11,\"metadata\":{\"Name\":\"disable-callback\",\"Version\":\"fixture\",\"Author\":\"fixture\",\"GitHubRepository\":\"https://example.invalid/fixture\"},\"capabilities\":{\"quota_provider\":true}}}";
    } else if (!strcmp(method, "fixture.gate")) {
        int fd;
        if (len != sizeof(fd)) return 1;
        memcpy(&fd, request, sizeof(fd));
        gate = dup(fd);
        if (gate < 0) return 1;
    } else if (!strcmp(method, "fixture.state")) {
        uintptr_t probe = (uintptr_t)&state;
        return reply(out, &probe, sizeof(probe));
    } else if (!strcmp(method, "quota.fetch")) {
        atomic_fetch_add(&entered, 1);
        buffer response = {0};
        int rc = host->call(host->host_ctx, "host.http.do", request, len, &response);
        char *body = calloc(response.len + 1, 1);
        if (!body) return 1;
        if (response.len) memcpy(body, response.ptr, response.len);
        int was_canceled = !rc && strstr(body, "\"http_status\":499") != NULL;
        free(body);
        if (response.ptr) host->free_buffer(response.ptr, response.len);
        atomic_store(&canceled, was_canceled);
        char release;
        if (write(gate, "C", 1) != 1 || read(gate, &release, 1) != 1 || release != 'R') return 1;
        response = (buffer){0};
        rc = host->call(host->host_ctx, "host.log", request, len, &response);
        if (response.ptr) host->free_buffer(response.ptr, response.len);
        pthread_mutex_lock(&mutex);
        atomic_fetch_add(&completed, 1);
        pthread_cond_broadcast(&changed);
        pthread_mutex_unlock(&mutex);
        json = was_canceled && rc ? "{\"ok\":true,\"result\":{\"canceled\":true,\"late_callback_rejected\":true}}" : "{\"ok\":false,\"error\":{\"code\":\"callback_not_closed\"}}";
    } else if (!strcmp(method, "plugin.quiesce") || !strcmp(method, "plugin.shutdown")) {
        atomic_fetch_add(&lifecycle_calls, 1);
        if (gate >= 0) {
            if (write(gate, "Q", 1) != 1) return 1;
            pthread_mutex_lock(&mutex);
            while (!atomic_load(&completed)) pthread_cond_wait(&changed, &mutex);
            pthread_mutex_unlock(&mutex);
        }
    } else {
        return 1;
    }
    return reply(out, json, strlen(json));
}
static void release(void *ptr, size_t len) { (void)len; free(ptr); }
static void shutdown_plugin(void) {
    atomic_fetch_add(&shutdowns, 1);
    if (gate >= 0) {
        (void)write(gate, "S", 1);
        close(gate);
        gate = -1;
    }
}
int cliproxy_plugin_init(const host_api *api, plugin_api *out) {
    if (api->abi_version != 1) return 1;
    host = api;
    out->abi_version = 1;
    out->call = call;
    out->free_buffer = release;
    out->shutdown = shutdown_plugin;
    return 0;
}
