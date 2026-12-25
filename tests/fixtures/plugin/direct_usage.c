#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <pthread.h>

typedef struct { void *ptr; size_t len; } buffer;
typedef struct { uint32_t abi_version; void *host_ctx; int (*call)(void *, const char *, const uint8_t *, size_t, buffer *); void (*free_buffer)(void *, size_t); } host_api;
typedef struct { uint32_t abi_version; int (*call)(const char *, const uint8_t *, size_t, buffer *); void (*free_buffer)(void *, size_t); void (*shutdown)(void); } plugin_api;
static const host_api *host;
static char mode[64] = "direct";
static char *pending_callback, *pending_stream, *records[64];
static unsigned count, completed;
static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;
static const char *failure = "{\"ok\":false,\"error\":{\"code\":\"request_scoped\",\"message\":\"fixture failure\",\"http_status\":400}}";
static const char *attribution = "\"attribution\":{\"auth_index\":\" idx-1 \",\"auth_type\":\" oauth \",\"source\":\" acct@example.com \"}";
static int reply(buffer *out, const char *text) {
    out->len = strlen(text); out->ptr = malloc(out->len);
    if (!out->ptr) return 1;
    memcpy(out->ptr, text, out->len); return 0;
}
/* Controlled fixture values are base64 or unescaped identifiers. */
static char *field(const char *input, const char *name) {
    char key[80]; snprintf(key, sizeof(key), "\"%s\":\"", name);
    const char *start = strstr(input, key);
    if (!start) return NULL;
    start += strlen(key); const char *end = strchr(start, '"');
    if (!end) return NULL;
    size_t len = end - start; char *value = malloc(len + 1);
    if (value) { memcpy(value, start, len); value[len] = 0; }
    return value;
}
static char *callback(const char *method, const char *text) {
    buffer out = {0};
    int rc = host->call(host->host_ctx, method, (const uint8_t *)text, strlen(text), &out);
    char *result = NULL;
    if (!rc && out.ptr) {
        result = malloc(out.len + 1);
        if (result) { memcpy(result, out.ptr, out.len); result[out.len] = 0; }
    }
    if (out.ptr) host->free_buffer(out.ptr, out.len);
    return result;
}
static int event(const char *method, const char *id, const char *callback_id, const char *suffix) {
    char text[4096];
    snprintf(text, sizeof(text), "{\"stream_id\":\"%s\",\"host_callback_id\":\"%s\"%s}", id, callback_id, suffix);
    char *result = callback(method, text);
    int ok = result && strstr(result, "\"ok\":true"); free(result); return ok ? 0 : 1;
}
static int nested(const char *callback_id, int streaming) {
    char text[4096];
    const char *body = streaming
        ? (!strcmp(mode, "nested-child-failure") ? CHILD_STREAM_FAILURE_PAYLOAD : CHILD_STREAM_PAYLOAD)
        : (!strcmp(mode, "nested-child-failure") ? CHILD_FAILURE_PAYLOAD : CHILD_PAYLOAD);
    snprintf(text, sizeof(text), "{\"host_callback_id\":\"%s\",\"model\":\"inner\",\"entry_protocol\":\"openai\",\"exit_protocol\":\"openai\",\"forced_provider\":\"compatible\",\"path\":\"/v1/chat/completions\",\"stream\":%s,\"body\":\"%s\"}", callback_id, streaming ? "true" : "false", body);
    char *result = callback(streaming ? "host.model.execute_stream" : "host.model.execute", text);
    int ok = result && strstr(result, "\"ok\":true");
    char *id = ok && streaming ? field(result, "stream_id") : NULL;
    free(result);
    if (streaming && ok && !id) return 1;
    if (id) {
        for (;;) {
            snprintf(text, sizeof(text), "{\"host_callback_id\":\"%s\",\"stream_id\":\"%s\"}", callback_id, id);
            result = callback("host.model.stream_read", text);
            if (!result || !strstr(result, "\"ok\":true")) { ok = 0; free(result); break; }
            int done = strstr(result, "\"done\":true") != NULL; free(result);
            if (done) break;
        }
        free(id);
    }
    return ok ? 0 : 1;
}
static int call(const char *method, const uint8_t *request, size_t len, buffer *out) {
    if (!strcmp(method, "plugin.register")) return reply(out, REGISTRATION);
    if (!strcmp(method, "executor.identifier")) return reply(out, "{\"ok\":true,\"result\":{\"identifier\":\"b\"}}");
    if (!strcmp(method, "model.static")) return reply(out, "{\"ok\":true,\"result\":{\"provider\":\"b\",\"models\":[{\"id\":\"outer\",\"thinking\":{\"levels\":[\"low\",\"medium\",\"high\"]}}]}}");
    char *input = malloc(len + 1); if (!input) return 1;
    memcpy(input, request, len); input[len] = 0;
    int rc = 0;
    if (!strcmp(method, "model.route")) {
        char *model = field(input, "RequestedModel");
        rc = reply(out, model && !strcmp(model, "outer") ? "{\"ok\":true,\"result\":{\"Handled\":true,\"TargetKind\":\"executor\",\"Target\":\"low\"}}" : "{\"ok\":true,\"result\":{\"Handled\":false}}");
        free(model);
    } else if (!strcmp(method, "fixture.configure")) {
        free(pending_callback); free(pending_stream); pending_callback = pending_stream = NULL;
        char *value = field(input, "mode");
        if (!value || strlen(value) >= sizeof(mode)) rc = 1;
        else { strcpy(mode, value); rc = reply(out, "{\"ok\":true,\"result\":{}}"); }
        free(value);
    } else if (!strcmp(method, "usage.handle")) {
        pthread_mutex_lock(&lock);
        if (count == 64) rc = 1; else { records[count++] = input; input = NULL; }
        pthread_mutex_unlock(&lock);
        if (!rc) rc = reply(out, "{\"ok\":true,\"result\":{}}");
    } else if (!strcmp(method, "fixture.records")) {
        pthread_mutex_lock(&lock);
        size_t size = 128; for (unsigned i = 0; i < count; ++i) size += strlen(records[i]) + 1;
        char *json = malloc(size);
        if (!json) rc = 1;
        else {
            strcpy(json, "{\"ok\":true,\"result\":[");
            for (unsigned i = 0; i < count; ++i) { if (i) strcat(json, ","); strcat(json, records[i]); free(records[i]); }
            strcat(json, "]}"); count = 0; rc = reply(out, json); free(json);
        }
        pthread_mutex_unlock(&lock);
    } else if (!strcmp(method, "request.complete")) {
        ++completed; rc = reply(out, "{\"ok\":true,\"result\":{}}");
    } else if (!strcmp(method, "fixture.completed")) {
        char json[128]; snprintf(json, sizeof(json), "{\"ok\":true,\"result\":%u}", completed); rc = reply(out, json);
    } else if (!strcmp(method, "executor.execute")) {
        char *callback_id = field(input, "host_callback_id");
        int failed = !strcmp(mode, "direct-failure");
        if (!strncmp(mode, "nested", 6)) failed = nested(callback_id, 0) || !strcmp(mode, "nested-outer-failure");
        char json[4096]; snprintf(json, sizeof(json), "{\"ok\":true,\"result\":{\"Payload\":\"%s\",%s}}", EXECUTION_PAYLOAD, attribution);
        rc = reply(out, failed ? failure : json); free(callback_id);
    } else if (!strcmp(method, "executor.execute_stream")) {
        pending_callback = field(input, "host_callback_id"); pending_stream = field(input, "stream_id");
        rc = !pending_callback || !pending_stream ? 1 : event("host.stream.emit", pending_stream, pending_callback, ",\"payload\":\"" FIRST_PAYLOAD "\"");
        char json[512]; snprintf(json, sizeof(json), "{\"ok\":true,\"result\":{%s}}", attribution);
        if (!rc) rc = reply(out, json);
    } else if (!strcmp(method, "fixture.delegate")) {
        rc = nested(pending_callback, 1);
        if (!rc) rc = reply(out, "{\"ok\":true,\"result\":{}}");
    } else if (!strcmp(method, "fixture.finish")) {
        int failed = !strcmp(mode, "direct-failure");
        if (!strncmp(mode, "nested", 6)) failed = nested(pending_callback, 1) || !strcmp(mode, "nested-outer-failure");
        rc = event("host.stream.emit", pending_stream, pending_callback, ",\"payload\":\"" STREAM_PAYLOAD "\"");
        if (!rc) rc = event("host.stream.close", pending_stream, pending_callback, failed ? ",\"error_detail\":{\"code\":\"request_scoped\",\"message\":\"fixture failure\",\"http_status\":400}" : "");
        free(pending_stream); free(pending_callback); pending_stream = pending_callback = NULL;
        if (!rc) rc = reply(out, "{\"ok\":true,\"result\":{}}");
    } else if (!strcmp(method, "plugin.shutdown") || !strcmp(method, "plugin.quiesce")) {
        rc = reply(out, "{\"ok\":true,\"result\":{}}");
    } else rc = 1;
    free(input); return rc;
}
static void release(void *ptr, size_t len) { (void)len; free(ptr); }
static void shutdown_plugin(void) { free(pending_stream); free(pending_callback); pending_stream = pending_callback = NULL; }
int cliproxy_plugin_init(const host_api *api, plugin_api *out) {
    if (api->abi_version != 1) return 1;
    host = api; out->abi_version = 1; out->call = call; out->free_buffer = release; out->shutdown = shutdown_plugin; return 0;
}
