#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <stdatomic.h>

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
static atomic_int quiesced, fail_next;
static int reply(buffer *out, const char *json) {
    out->len = strlen(json);
    out->ptr = malloc(out->len);
    if (!out->ptr) return 1;
    memcpy(out->ptr, json, out->len);
    return 0;
}
static int call(const char *method, const uint8_t *bytes, size_t len, buffer *out) {
    if (!strcmp(method, "plugin.register") || !strcmp(method, "plugin.reconfigure")) {
        atomic_store(&quiesced, 0);
        return reply(out, "{\"ok\":true,\"result\":{\"schema_version\":11,\"metadata\":{\"name\":\"usage\",\"version\":\"fixture\",\"author\":\"fixture\",\"githubrepository\":\"https://example.invalid/fixture\"},\"capabilities\":{\"usage_plugin\":true}}}");
    }
    if (!strcmp(method, "plugin.quiesce")) {
        atomic_store(&quiesced, 1);
    } else if (!strcmp(method, "fixture.fail_next")) {
        atomic_store(&fail_next, 1);
    } else if (!strcmp(method, "usage.handle")) {
        if (atomic_load(&quiesced)) {
            return reply(out, "{\"ok\":false,\"error\":{\"code\":\"quiesced\"}}");
        }
        if (atomic_exchange(&fail_next, 0)) {
            return reply(out, "{\"ok\":false,\"error\":{\"code\":\"temporary_failure\"}}");
        }
        buffer response = {0};
        int rc = host->call(host->host_ctx, "fixture.usage", bytes, len, &response);
        if (response.ptr) host->free_buffer(response.ptr, response.len);
        if (rc) return rc;
    } else {
        return reply(out, "{\"ok\":false,\"error\":{\"code\":\"unknown_method\"}}");
    }
    return reply(out, "{\"ok\":true,\"result\":null}");
}
static void release(void *ptr, size_t len) { (void)len; free(ptr); }
static void shutdown_plugin(void) {}
int cliproxy_plugin_init(const host_api *api, plugin_api *out) {
    if (api->abi_version != 1) return 1;
    host = api;
    out->abi_version = 1;
    out->call = call;
    out->free_buffer = release;
    out->shutdown = shutdown_plugin;
    return 0;
}
