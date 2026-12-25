#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>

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
static pthread_mutex_t mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t changed = PTHREAD_COND_INITIALIZER;
static unsigned shutdowns;
static int late_callback_status = -1;

static unsigned shutdown_count(void) {
    pthread_mutex_lock(&mutex);
    unsigned count = shutdowns;
    pthread_mutex_unlock(&mutex);
    return count;
}
static int wait_shutdown(void) {
    pthread_mutex_lock(&mutex);
    while (!shutdowns) pthread_cond_wait(&changed, &mutex);
    int status = late_callback_status;
    pthread_mutex_unlock(&mutex);
    return status;
}
static int reply(buffer *out, const void *bytes, size_t len) {
    out->ptr = malloc(len);
    if (!out->ptr && len) return 1;
    memcpy(out->ptr, bytes, len);
    out->len = len;
    return 0;
}
static int call(const char *method, const uint8_t *request, size_t len, buffer *out) {
    if (!strcmp(method, "plugin.register")) {
        const char *json = "{\"ok\":true,\"result\":{\"schema_version\":11,\"metadata\":{\"Name\":\"native-shutdown\",\"Version\":\"fixture\",\"Author\":\"fixture\",\"GitHubRepository\":\"https://example.invalid/fixture\"},\"capabilities\":{\"quota_provider\":true}}}";
        return reply(out, json, strlen(json));
    }
    if (!strcmp(method, "fixture.probes")) {
        uintptr_t probes[] = {(uintptr_t)&shutdown_count, (uintptr_t)&wait_shutdown};
        return reply(out, probes, sizeof(probes));
    }
    if (!strcmp(method, "quota.fetch")) {
        buffer response = {0};
        int rc = host->call(host->host_ctx, "host.log", request, len, &response);
        if (response.ptr) host->free_buffer(response.ptr, response.len);
        if (rc) return rc;
        response = (buffer){0};
        late_callback_status = host->call(host->host_ctx, "host.log", request, len, &response);
        if (response.ptr) host->free_buffer(response.ptr, response.len);
        const char *json = "{\"ok\":true,\"result\":{}}";
        return reply(out, json, strlen(json));
    }
    return 1;
}
static void release(void *ptr, size_t len) { (void)len; free(ptr); }
static void shutdown_plugin(void) {
    pthread_mutex_lock(&mutex);
    shutdowns++;
    pthread_cond_broadcast(&changed);
    pthread_mutex_unlock(&mutex);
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
