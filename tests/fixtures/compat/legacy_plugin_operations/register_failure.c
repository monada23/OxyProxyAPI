#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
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

#ifdef REGISTER_GATE
static const host_api *host;
static int gate = -1;
static atomic_uchar registrations, frees, shutdowns, active, late_rejected;
#endif

static int reply(buffer *out, const char *json) {
    out->len = strlen(json);
    out->ptr = malloc(out->len);
    if (!out->ptr) return 1;
    memcpy(out->ptr, json, out->len);
    return 0;
}
static int call(const char *method, const uint8_t *request, size_t len, buffer *out) {
    (void)request;
    (void)len;
    if (!strcmp(method, "plugin.register")) {
#ifdef REGISTER_GATE
        atomic_fetch_add(&registrations, 1);
        atomic_fetch_add(&active, 1);
        gate = dup(REGISTER_GATE);
        char release;
        if (gate < 0 || write(gate, "B", 1) != 1 || read(gate, &release, 1) != 1) return 1;
        if (release != 'R') return 1;
        buffer late = {0};
        atomic_store(&late_rejected, host->call(host->host_ctx, "config.get", (const uint8_t *)"{}", 2, &late) != 0);
        if (late.ptr) host->free_buffer(late.ptr, late.len);
        atomic_fetch_sub(&active, 1);
#endif
        return reply(out, "{\"ok\":false,\"error\":{\"code\":\"registration_rejected\",\"message\":\"synthetic registration failure\"}}");
    }
    return 1;
}
static void release(void *ptr, size_t len) {
    (void)len;
    free(ptr);
#ifdef REGISTER_GATE
    atomic_fetch_add(&frees, 1);
#endif
}
static void shutdown_plugin(void) {
#ifdef REGISTER_GATE
    unsigned char counts[] = {'S', atomic_load(&registrations), atomic_load(&frees), atomic_fetch_add(&shutdowns, 1) + 1, atomic_load(&active), atomic_load(&late_rejected)};
    if (gate >= 0) {
        (void)write(gate, counts, sizeof(counts));
        close(gate);
        gate = -1;
    }
#endif
}
int cliproxy_plugin_init(const host_api *api, plugin_api *out) {
    if (api->abi_version != 1) return 1;
#ifdef REGISTER_GATE
    host = api;
#endif
    out->abi_version = 1;
    out->call = call;
    out->free_buffer = release;
    out->shutdown = shutdown_plugin;
    return 0;
}
