#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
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
static atomic_uint executions, completed, freed;

static int reply(buffer *out, const char *text) {
    out->len = strlen(text);
    out->ptr = malloc(out->len);
    if (!out->ptr) return 1;
    memcpy(out->ptr, text, out->len);
    return 0;
}

/* Fixture inputs contain only base64 strings and UUIDs, with no JSON escapes. */
static char *field(const char *input, const char *name) {
    char key[80];
    snprintf(key, sizeof(key), "\"%s\":\"", name);
    const char *start = strstr(input, key);
    if (!start) return NULL;
    start += strlen(key);
    const char *end = strchr(start, '"');
    if (!end) return NULL;
    size_t len = (size_t)(end - start);
    char *value = malloc(len + 1);
    if (!value) return NULL;
    memcpy(value, start, len);
    value[len] = 0;
    return value;
}

static int call(const char *method, const uint8_t *request, size_t len, buffer *out) {
    if (!strcmp(method, "plugin.register"))
        return reply(out, "{\"ok\":true,\"result\":{\"schema_version\":11,\"metadata\":{\"name\":\"nested-scope\",\"version\":\"fixture\",\"author\":\"fixture\",\"githubrepository\":\"https://example.invalid/fixture\"},\"capabilities\":{\"executor\":true,\"executor_input_formats\":[\"codex\",\"openai\"],\"executor_output_formats\":[\"codex\",\"openai\"],\"request_lifecycle_plugin\":true}}}");
    if (!strcmp(method, "request.complete")) {
        atomic_fetch_add(&completed, 1);
        return reply(out, "{\"ok\":true,\"result\":null}");
    }
    if (!strcmp(method, "fixture.inspect")) {
        char json[192];
        snprintf(json, sizeof(json), "{\"ok\":true,\"result\":{\"executions\":%u,\"completed\":%u,\"freed\":%u}}",
                 atomic_load(&executions), atomic_load(&completed), atomic_load(&freed));
        return reply(out, json);
    }
    if (!strcmp(method, "fixture.host_call")) {
        char *input = malloc(len + 1); if (!input) return 1;
        memcpy(input, request, len); input[len] = 0;
        char *method = field(input, "host_method");
        buffer result = {0};
        int rc = method ? host->call(host->host_ctx, method, request, len, &result) : 1;
        if (!rc && result.ptr) {
            out->ptr = malloc(result.len); out->len = result.len;
            if (!out->ptr) rc = 1; else memcpy(out->ptr, result.ptr, result.len);
        }
        if (result.ptr) host->free_buffer(result.ptr, result.len);
        free(method); free(input); return rc;
    }
    if (!strcmp(method, "executor.execute_stream")) {
        char *input = malloc(len + 1); if (!input) return 1;
        memcpy(input, request, len); input[len] = 0;
        char *id = field(input, "stream_id"); free(input);
        if (!id) return 1;
        const char *chunks[] = {"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"nested-stream\"}}]}\n\n", "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n"};
        static const char alphabet[] = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        for (size_t n = 0; n < 2; n++) {
            char encoded[512], event[768]; size_t length = strlen(chunks[n]), j = 0;
            for (size_t i = 0; i < length; i += 3) {
                uint32_t value = (uint8_t)chunks[n][i] << 16;
                if (i + 1 < length) value |= (uint8_t)chunks[n][i + 1] << 8;
                if (i + 2 < length) value |= (uint8_t)chunks[n][i + 2];
                encoded[j++] = alphabet[value >> 18]; encoded[j++] = alphabet[(value >> 12) & 63];
                encoded[j++] = i + 1 < length ? alphabet[(value >> 6) & 63] : '=';
                encoded[j++] = i + 2 < length ? alphabet[value & 63] : '=';
            }
            encoded[j] = 0;
            snprintf(event, sizeof(event), "{\"stream_id\":\"%s\",\"payload\":\"%s\"}", id, encoded);
            buffer result = {0}; int rc = host->call(host->host_ctx, "host.stream.emit", (const uint8_t *)event, strlen(event), &result);
            if (result.ptr) host->free_buffer(result.ptr, result.len);
            if (rc) { free(id); return rc; }
        }
        char event[128]; snprintf(event, sizeof(event), "{\"stream_id\":\"%s\"}", id); free(id);
        buffer result = {0}; int rc = host->call(host->host_ctx, "host.stream.close", (const uint8_t *)event, strlen(event), &result);
        if (result.ptr) host->free_buffer(result.ptr, result.len);
        return rc ? rc : reply(out, "{\"ok\":true,\"result\":{}}");
    }
    if (strcmp(method, "executor.execute")) return 1;

    char *input = malloc(len + 1);
    if (!input) return 1;
    memcpy(input, request, len);
    input[len] = 0;
    char *callback = field(input, "host_callback_id");
    char *caller = field(input, "caller_handle");
    char *child = field(input, "child_payload");
    char *parent = field(input, "parent_payload");
    if (!callback || !caller || !child || !parent) {
        free(callback); free(caller); free(child); free(parent); free(input);
        return 1;
    }
    size_t size = strlen(child) + strlen(callback) + strlen(caller) + 512;
    char *nested = malloc(size);
    if (!nested) {
        free(callback); free(caller); free(child); free(parent); free(input);
        return 1;
    }
    snprintf(nested, size,
             "{\"host_callback_id\":\"%s\",\"caller_scope\":\"%s\",\"model\":\"public\",\"entry_protocol\":\"openai\",\"exit_protocol\":\"openai\",\"forced_provider\":\"compatible\",\"path\":\"/v1/chat/completions\",\"body\":\"%s\"}",
             callback, caller, child);
    buffer response = {0};
    int rc = host->call(host->host_ctx, "host.model.execute", (const uint8_t *)nested, strlen(nested), &response);
    char *result = NULL;
    char *body = NULL;
    if (!rc && response.ptr) {
        result = malloc(response.len + 1);
        if (result) {
            memcpy(result, response.ptr, response.len);
            result[response.len] = 0;
            if (strstr(result, "\"ok\":true") && strstr(result, "\"status_code\":200"))
                body = field(result, "body");
        }
    }
    if (response.ptr) host->free_buffer(response.ptr, response.len);
    int unchanged = !memcmp(request, input, len);
    if (!body || !unchanged) rc = 1;
    else {
        size_t reply_size = strlen(parent) + strlen(body) + strlen(caller) + 256;
        char *json = malloc(reply_size);
        if (!json) rc = 1;
        else {
            snprintf(json, reply_size,
                     "{\"ok\":true,\"result\":{\"Payload\":\"%s\",\"Metadata\":{\"child_body\":\"%s\",\"caller_handle\":\"%s\",\"input_unchanged\":true}}}",
                     parent, body, caller);
            rc = reply(out, json);
            free(json);
            if (!rc) atomic_fetch_add(&executions, 1);
        }
    }
    free(body); free(result); free(nested);
    free(callback); free(caller); free(child); free(parent); free(input);
    return rc;
}

static void release(void *ptr, size_t len) {
    (void)len;
    atomic_fetch_add(&freed, 1);
    free(ptr);
}
static void shutdown_plugin(void) {}

#if defined(_WIN32)
__declspec(dllexport)
#endif
int cliproxy_plugin_init(const host_api *api, plugin_api *out) {
    if (api->abi_version != 1) return 1;
    host = api;
    out->abi_version = 1;
    out->call = call;
    out->free_buffer = release;
    out->shutdown = shutdown_plugin;
    return 0;
}
