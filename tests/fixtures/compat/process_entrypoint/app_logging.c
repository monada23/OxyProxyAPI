#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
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
static void release(void *ptr, size_t len) { (void)len; free(ptr); }
static void shutdown_plugin(void) {}
static int reply(buffer *out, const char *text) {
    out->len = strlen(text); out->ptr = malloc(out->len);
    if (!out->ptr) return 1;
    memcpy(out->ptr, text, out->len); return 0;
}
static int log_event(const char *level, const char *message, const char *scope) {
    char text[2048];
    snprintf(text, sizeof(text), "{\"level\":\"%s\",\"message\":\"%s\",\"host_callback_id\":\"%s\",\"fields\":{\"provider\":\"native-fixture\",\"model\":\"logging-model\",\"budget\":17,\"reused\":true,\"plugin_id\":\"spoof\",\" request_id \":\"spoof\",\"access_token\":\"do-not-log-token\",\"headers\":{\"Authorization\":\"do-not-log-header\"},\"context\":{\"secret\":\"do-not-log-context\"}}}", level, message, scope);
    buffer out = {0};
    int result = host->call(host->host_ctx, "host.log", (const uint8_t *)text, strlen(text), &out);
    if (out.ptr) host->free_buffer(out.ptr, out.len);
    return result;
}
static int call(const char *method, const uint8_t *request, size_t len, buffer *out) {
    if (!strcmp(method, "plugin.register")) {
        if (log_event("info", "native bootstrap log", "")) return 1;
        return reply(out, "{\"ok\":true,\"result\":{\"schema_version\":11,\"metadata\":{\"Name\":\"app-logging\",\"Version\":\"fixture\",\"Author\":\"fixture\",\"GitHubRepository\":\"https://example.invalid/fixture\"},\"capabilities\":{\"request_interceptor\":true}}}");
    }
    if (!strcmp(method, "request.intercept_before")) {
        char *input = malloc(len + 1); if (!input) return 1;
        memcpy(input, request, len); input[len] = 0;
        const char *key = "\"host_callback_id\":\"";
        char *scope = strstr(input, key);
        if (!scope) { free(input); return 1; }
        scope += strlen(key); char *end = strchr(scope, '"');
        if (!end) { free(input); return 1; } *end = 0;
        int result = log_event("info", "native app info", scope)
            || log_event("debug", "native app debug", scope)
            || log_event("trace", "native app trace", scope)
            || log_event("unknown", "native app default debug", scope);
        free(input); if (result) return result;
    }
    return reply(out, "{\"ok\":true,\"result\":{}}");
}
int cliproxy_plugin_init(const host_api *api, plugin_api *out) {
    if (api->abi_version != 1) return 1;
    host = api; out->abi_version = 1; out->call = call;
    out->free_buffer = release; out->shutdown = shutdown_plugin; return 0;
}
