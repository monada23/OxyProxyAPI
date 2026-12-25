#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#if AUTH_GATE >= 0 || AUTH_PARSE_GATE >= 0
#include <unistd.h>
#endif

typedef struct { void *ptr; size_t len; } buffer;
typedef struct { uint32_t abi_version; void *host_ctx; int (*call)(void *, const char *, const uint8_t *, size_t, buffer *); void (*free_buffer)(void *, size_t); } host_api;
typedef struct { uint32_t abi_version; int (*call)(const char *, const uint8_t *, size_t, buffer *); void (*free_buffer)(void *, size_t); void (*shutdown)(void); } plugin_api;
static const host_api *host;
static unsigned execution_calls;
static unsigned auth_calls;
static unsigned auth_parse_calls;
static void release(void *ptr, size_t len) { (void)len; free(ptr); }
static void shutdown_plugin(void) {}
static int reply(buffer *out, const char *text) {
    out->len = strlen(text);
    out->ptr = malloc(out->len);
    if (!out->ptr) return 1;
    memcpy(out->ptr, text, out->len);
    return 0;
}
static char *encode(const uint8_t *source, size_t n) {
    static const char table[] = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    char *out = malloc(4 * ((n + 2) / 3) + 1);
    if (!out) return NULL;
    size_t j = 0;
    for (size_t i = 0; i < n; i += 3) {
        uint32_t value = (uint32_t)source[i] << 16;
        if (i + 1 < n) value |= (uint32_t)source[i + 1] << 8;
        if (i + 2 < n) value |= source[i + 2];
        out[j++] = table[value >> 18]; out[j++] = table[(value >> 12) & 63];
        out[j++] = i + 1 < n ? table[(value >> 6) & 63] : '=';
        out[j++] = i + 2 < n ? table[value & 63] : '=';
    }
    out[j] = 0;
    return out;
}
static int contains(const uint8_t *data, size_t len, const char *needle) {
    size_t n = strlen(needle);
    for (size_t i = 0; i + n <= len; i++) if (!memcmp(data + i, needle, n)) return 1;
    return 0;
}
static int callback(const char *method, const char *text) {
    buffer response = {0};
    int rc = host->call(host->host_ctx, method, (const uint8_t *)text, strlen(text), &response);
    if (response.ptr) host->free_buffer(response.ptr, response.len);
    return rc;
}
static int call(const char *method, const uint8_t *request, size_t len, buffer *out) {
    if (!strcmp(method, "model.route")) return reply(out, ROUTE);
    if (!strcmp(method, "plugin.register")) return reply(out, REGISTRATION);
    if (!strcmp(method, "executor.identifier")) return reply(out, IDENTIFIER);
    if (!strcmp(method, "auth.identifier")) return reply(out, AUTH_IDENTIFIERS);
    if (!strcmp(method, "auth.parse")) {
        unsigned count = auth_parse_calls++;
#if AUTH_PARSE_GATE >= 0
        if (count == 0) {
            char release;
            if (write(AUTH_PARSE_GATE, "B", 1) != 1 || read(AUTH_PARSE_GATE, &release, 1) != 1) return 1;
        }
#endif
        const char *response = count == 0 ? AUTH_PARSE : count == 1 ? AUTH_PARSE_SECOND : AUTH_PARSE_THIRD;
        return reply(out, response);
    }
    int is_static = !strcmp(method, "model.static");
    if (is_static || !strcmp(method, "model.register")) {
        return contains(request, len, "\"Host\":") == is_static ? reply(out, CATALOG) : 1;
    }
    if (!strcmp(method, "model.for_auth")) {
        unsigned count = auth_calls++;
#if AUTH_GATE >= 0
        if (count == 1) {
            char release;
            if (write(AUTH_GATE, "B", 1) != 1 || read(AUTH_GATE, &release, 1) != 1) return 1;
        }
#endif
        return reply(out, count >= 2 ? AUTH_MODELS_RETRY : AUTH_MODELS);
    }
    if (!strcmp(method, "executor.execute") || !strcmp(method, "executor.count_tokens") || !strcmp(method, "executor.execute_stream")) {
        if (FAIL_FIRST && execution_calls++ == 0) return reply(out, "{\"ok\":false,\"error\":{\"code\":\"server_error\",\"message\":\"direct failure\",\"http_status\":502}}");
        char *captured = encode(request, len);
        if (!captured) return 1;
        size_t capacity = strlen(captured) + strlen(EXECUTION_PAYLOAD) + 512;
        char *result = malloc(capacity);
        if (!result) { free(captured); return 1; }
        int streaming = !strcmp(method, "executor.execute_stream");
        int rc = 0;
        if (streaming) {
            char *input = malloc(len + 1);
            if (!input) { free(captured); free(result); return 1; }
            memcpy(input, request, len); input[len] = 0;
            char *start = strstr(input, "\"stream_id\"");
            if (!start || !(start = strchr(start, ':')) || !(start = strchr(start, '"'))) { free(input); free(captured); free(result); return 1; }
            ++start;
            char *end = strchr(start, '"');
            if (!end) { free(input); free(captured); free(result); return 1; }
            *end = 0;
            size_t event_capacity = strlen(start) + strlen(STREAM_PAYLOAD) + 64;
            char *event = malloc(event_capacity);
            if (!event) { free(input); free(captured); free(result); return 1; }
            snprintf(event, event_capacity, "{\"stream_id\":\"%s\",\"payload\":\"%s\"}", start, STREAM_PAYLOAD);
            rc = callback("host.stream.emit", event);
            snprintf(event, event_capacity, "{\"stream_id\":\"%s\"}", start);
            if (!rc) rc = callback("host.stream.close", event);
            free(event); free(input);
        }
        snprintf(result, capacity, "{\"ok\":true,\"result\":{\"Payload\":\"%s\",\"%s\":{\"X-Fixture-Request\":[\"%s\"]}}}",
            !strcmp(method, "executor.count_tokens") ? "eyJpbnB1dF90b2tlbnMiOjd9" : EXECUTION_PAYLOAD, streaming ? "headers" : "Headers", captured);
        if (!rc) rc = reply(out, result);
        free(captured); free(result);
        return rc;
    }
    if (!strcmp(method, "plugin.shutdown") || !strcmp(method, "plugin.quiesce")) return reply(out, "{\"ok\":true,\"result\":{}}");
    return 1;
}
int cliproxy_plugin_init(const host_api *api, plugin_api *out) {
    if (api->abi_version != 1) return 1;
    host = api;
    out->abi_version = 1; out->call = call; out->free_buffer = release; out->shutdown = shutdown_plugin;
    return 0;
}
