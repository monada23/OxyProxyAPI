#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <stdatomic.h>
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

static int gate = -1;
static atomic_uint entered, completed, rpc_shutdowns, abi_shutdowns;

static void state(uint32_t *out) {
    out[0] = atomic_load(&entered);
    out[1] = atomic_load(&completed);
    out[2] = atomic_load(&rpc_shutdowns);
    out[3] = atomic_load(&abi_shutdowns);
}
static int reply(buffer *out, const void *bytes, size_t len) {
    out->ptr = malloc(len);
    if (!out->ptr && len) return 1;
    memcpy(out->ptr, bytes, len);
    out->len = len;
    return 0;
}
static int call(const char *method, const uint8_t *request, size_t len, buffer *out) {
    const char *json = "{\"ok\":true,\"result\":null}";
    if (!strcmp(method, "plugin.register")) {
        json = "{\"ok\":true,\"result\":{\"schema_version\":11,\"metadata\":{\"name\":\"admitted-usage\",\"version\":\"fixture\",\"author\":\"fixture\",\"githubrepository\":\"https://example.invalid/fixture\"},\"capabilities\":{\"usage_plugin\":true}}}";
    } else if (!strcmp(method, "fixture.gate")) {
        int fd;
        if (len != sizeof(fd)) return 1;
        memcpy(&fd, request, sizeof(fd));
        gate = dup(fd);
        if (gate < 0) return 1;
    } else if (!strcmp(method, "fixture.state")) {
        uintptr_t probe = (uintptr_t)&state;
        return reply(out, &probe, sizeof(probe));
    } else if (!strcmp(method, "usage.handle")) {
        atomic_fetch_add(&entered, 1);
        char release;
        if (write(gate, "E", 1) != 1 || read(gate, &release, 1) != 1 || release != 'R') return 1;
        atomic_fetch_add(&completed, 1);
    } else if (!strcmp(method, "plugin.quiesce") || !strcmp(method, "plugin.shutdown")) {
        atomic_fetch_add(&rpc_shutdowns, 1);
        json = "{\"ok\":false,\"error\":{\"code\":\"unknown_method\"}}";
    } else {
        return 1;
    }
    return reply(out, json, strlen(json));
}
static void release(void *ptr, size_t len) { (void)len; free(ptr); }
static void shutdown_plugin(void) {
    atomic_fetch_add(&abi_shutdowns, 1);
    if (gate >= 0) { close(gate); gate = -1; }
}
int cliproxy_plugin_init(const host_api *api, plugin_api *out) {
    if (api->abi_version != 1) return 1;
    out->abi_version = 1;
    out->call = call;
    out->free_buffer = release;
    out->shutdown = shutdown_plugin;
    return 0;
}
