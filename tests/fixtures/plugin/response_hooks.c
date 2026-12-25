#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>

typedef struct { void *ptr; size_t len; } buffer;
typedef struct { uint32_t abi_version; void *host_ctx; int (*call)(void *,const char *,const uint8_t *,size_t,buffer *); void (*free_buffer)(void *,size_t); } host_api;
typedef struct { uint32_t abi_version; int (*call)(const char *,const uint8_t *,size_t,buffer *); void (*free_buffer)(void *,size_t); void (*shutdown)(void); } plugin_api;
static const host_api *host;
static int reply(buffer *out, const char *text) {
    out->len = strlen(text); out->ptr = malloc(out->len);
    if (!out->ptr) return 1;
    memcpy(out->ptr, text, out->len); return 0;
}
static int call(const char *method, const uint8_t *bytes, size_t len, buffer *out) {
    if (!strcmp(method, "plugin.register"))
        return reply(out, "{\"ok\":true,\"result\":{\"schema_version\":11,\"metadata\":{\"name\":\"response-hooks\",\"version\":\"fixture\",\"author\":\"fixture\",\"githubrepository\":\"https://example.invalid/fixture\"},\"capabilities\":{\"response_before_translator\":true,\"response_translator\":true,\"response_after_translator\":true}}}");
    if (strcmp(method, "response.normalize_before") && strcmp(method, "response.translate") && strcmp(method, "response.normalize_after")) return 1;
    size_t size = len + strlen(method) + 64;
    char *event = malloc(size); if (!event) return 1;
    snprintf(event, size, "{\"method\":\"%s\",\"request\":%.*s}", method, (int)len, (const char *)bytes);
    buffer result = {0};
    int rc = host->call(host->host_ctx, "host.log", (const uint8_t *)event, strlen(event), &result);
    if (result.ptr) host->free_buffer(result.ptr, result.len);
    free(event); if (rc) return rc;
    if (!strcmp(method, "response.translate")) {
        char *input = malloc(len + 1); if (!input) return 1;
        memcpy(input, bytes, len); input[len] = 0;
        int decline = strstr(input, "ZGVjbGluZQ==") != NULL;
        free(input);
        return reply(out, decline ? "{\"ok\":true,\"result\":{}}" : "{\"ok\":true,\"result\":{\"Body\":\"dHJhbnNsYXRlZC1ieS1wbHVnaW4=\"}}");
    }
    return reply(out, "{\"ok\":true,\"result\":{}}");
}
static void release(void *ptr, size_t len) { (void)len; free(ptr); }
static void shutdown_plugin(void) {}
int cliproxy_plugin_init(const host_api *api, plugin_api *out) {
    host = api; out->abi_version = 1; out->call = call; out->free_buffer = release; out->shutdown = shutdown_plugin; return 0;
}
