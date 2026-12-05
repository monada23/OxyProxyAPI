#include <stdint.h>
#include <stdlib.h>
#include <string.h>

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
static void release(void *ptr, size_t len) { (void)len; free(ptr); }
static void shutdown_plugin(void) {}
static int reply(buffer *out, const char *json) {
    out->len = strlen(json);
    out->ptr = malloc(out->len);
    if (!out->ptr) return 1;
    memcpy(out->ptr, json, out->len);
    return 0;
}
static int record(const char *method, const uint8_t *request, size_t len) {
    buffer response = {0};
    int result = host->call(host->host_ctx, method, request, len, &response);
    if (response.ptr) host->free_buffer(response.ptr, response.len);
    return result;
}
static int call(const char *method, const uint8_t *request, size_t len, buffer *out) {
    if (!strcmp(method, "plugin.register")) {
#if ROLE == 0
        return reply(out, "{\"ok\":true,\"result\":{\"schema_version\":11,\"metadata\":{\"Name\":\"ineligible\"},\"capabilities\":{}}}");
#else
        return reply(out, "{\"ok\":true,\"result\":{\"schema_version\":11,\"metadata\":{\"Name\":\"cli-fixture\"},\"capabilities\":{\"command_line_plugin\":true}}}");
#endif
    }
    if (!strcmp(method, "command_line.register")) {
        if (record(method, request, len)) return 1;
#if ROLE == 1
        return reply(out, "{\"ok\":true,\"result\":{\"Flags\":["
            "{\"Name\":\"shared\",\"DefaultValue\":\"false\",\"Usage\":\"High priority `mode` command\"},"
            "{\"Name\":\"config\",\"Type\":\"int64\",\"DefaultValue\":\"42\"},"
            "{\"Name\":\"integer\",\"Type\":\"int\",\"DefaultValue\":\"+003\"},"
            "{\"Name\":\"large\",\"Type\":\"int64\",\"DefaultValue\":\"9223372036854775807\"},"
            "{\"Name\":\"ratio\",\"Type\":\"float64\",\"DefaultValue\":\"1.25\"},"
            "{\"Name\":\"elapsed\",\"Type\":\"duration\",\"DefaultValue\":\"90s\"},"
            "{\"Name\":\"description\",\"Type\":\"string\",\"DefaultValue\":\"unchanged\",\"Usage\":\"Describe `text` using `style`\"},"
            "{\"Name\":\"x\",\"Type\":\"bool\",\"DefaultValue\":\"true\",\"Usage\":\"Short command\"},"
            "{\"Name\":\"h\"},{\"Name\":\"help\"},{\"Name\":\"-bad\"},{\"Name\":\"bad name\"},{\"Name\":\"bad=name\"}"
            "]}}");
#elif ROLE == 2
        return reply(out, "{\"ok\":true,\"result\":{\"Flags\":[{\"Name\":\"shared\",\"Type\":\"string\",\"DefaultValue\":\"low\"},{\"Name\":\"low-command\",\"Type\":\"bool\"}]}}");
#elif ROLE == 3
        return reply(out, "{\"ok\":true,\"result\":{\"Flags\":[{\"Name\":\"last-command\",\"Type\":\"bool\"}]}}");
#else
        return reply(out, "{\"ok\":false,\"error\":{\"code\":\"register\",\"message\":\"registrar unavailable\"}}");
#endif
    }
    if (!strcmp(method, "command_line.execute")) {
        if (record(method, request, len)) return 1;
#if ROLE == 1
        return reply(out, "{\"ok\":true,\"result\":{\"Stdout\":\"aGlnaABvdXQ=\",\"Stderr\":\"aGlnaC1lcnIK\",\"Auths\":[{\"Provider\":\" CLAUDE \",\"ID\":\"saved.json\",\"FileName\":\"saved.json\",\"StorageJSON\":\"eyJhY2Nlc3NfdG9rZW4iOiJwbHVnaW4tdG9rZW4iLCJ1bmtub3duIjp7ImtlZXAiOnRydWV9LCJlbWFpbCI6InN0b3JhZ2VAZXhhbXBsZS50ZXN0In0=\",\"Metadata\":{\"email\":\"metadata@example.test\",\"base-url\":\"https://example.test\"},\"Attributes\":{\"oauth_provider\":\"Portal\"}}]}}");
#elif ROLE == 2
        return reply(out, "{\"ok\":true,\"result\":{\"Stdout\":\"bG93LW91dAo=\",\"Stderr\":\"bG93LWVycgo=\",\"ExitCode\":7}}");
#else
        return reply(out, "{\"ok\":true,\"result\":{\"Stdout\":\"bGFzdC1vdXQK\",\"Stderr\":\"bGFzdC1lcnIK\",\"ExitCode\":9}}");
#endif
    }
    return 1;
}
int cliproxy_plugin_init(const host_api *input, plugin_api *output) {
    if (input->abi_version != 1) return 1;
    host = input;
    output->abi_version = 1;
    output->call = call;
    output->free_buffer = release;
    output->shutdown = shutdown_plugin;
    return 0;
}
