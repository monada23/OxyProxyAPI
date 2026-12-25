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
#ifdef LIFECYCLE
static int flags_registered;
static int config_contains(const uint8_t *request, size_t len, const char *needle) {
    char json[4096] = {0}, decoded[3072] = {0};
    if (len >= sizeof(json)) return 0;
    memcpy(json, request, len);
    char *encoded = strstr(json, "\"config_yaml\"");
    if (!encoded || !(encoded = strchr(encoded, ':')) || !(encoded = strchr(encoded + 1, '"'))) return 0;
    unsigned value = 0, bits = 0; size_t n = 0;
    const char *alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    for (encoded++; *encoded && *encoded != '"' && n + 1 < sizeof(decoded); encoded++) {
        const char *p = strchr(alphabet, *encoded); if (!p) break;
        value = (value << 6) | (unsigned)(p - alphabet); bits += 6;
        if (bits >= 8) { bits -= 8; decoded[n++] = (char)(value >> bits); }
    }
    return strstr(decoded, needle) != NULL;
}
#endif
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
#ifdef LIFECYCLE
    (void)method; (void)request; (void)len;
    return 0;
#else
    buffer response = {0};
    int result = host->call(host->host_ctx, method, request, len, &response);
    if (response.ptr) host->free_buffer(response.ptr, response.len);
    return result;
#endif
}
static int call(const char *method, const uint8_t *request, size_t len, buffer *out) {
    if (!strcmp(method, "plugin.register")) {
#ifdef LIFECYCLE
        return reply(out, "{\"ok\":true,\"result\":{\"schema_version\":11,\"metadata\":{\"Name\":\"cli-fixture\",\"Version\":\"1\",\"Author\":\"fixture\",\"GitHubRepository\":\"https://example.test\"},\"capabilities\":{\"command_line_plugin\":true}}}");
#endif
#if ROLE == 0
        return reply(out, "{\"ok\":true,\"result\":{\"schema_version\":11,\"metadata\":{\"Name\":\"ineligible\",\"Version\":\"1\",\"Author\":\"fixture\",\"GitHubRepository\":\"https://example.invalid/fixture\"},\"capabilities\":{\"executor\":true}}}");
#else
        return reply(out, "{\"ok\":true,\"result\":{\"schema_version\":11,\"metadata\":{\"Name\":\"cli-fixture\",\"Version\":\"1\",\"Author\":\"fixture\",\"GitHubRepository\":\"https://example.invalid/fixture\"},\"capabilities\":{\"command_line_plugin\":true}}}");
#endif
    }
#ifdef LIFECYCLE
    if (!strcmp(method, "plugin.reconfigure")) {
        if (config_contains(request, len, "\"mode\":\"reject\"")) return reply(out, "{\"ok\":false,\"error\":{\"code\":\"rejected\",\"message\":\"keep accepted configuration\"}}");
        if (config_contains(request, len, "\"mode\":\"recover\"")) return reply(out, "{\"ok\":true,\"result\":{\"schema_version\":11,\"metadata\":{},\"capabilities\":{\"command_line_plugin\":true}}}");
        if (config_contains(request, len, "\"mode\":\"accepted\"")) return reply(out, "{\"ok\":true,\"result\":{\"schema_version\":11,\"metadata\":{\"Name\":\"cli-updated\",\"Version\":\"1\",\"Author\":\"fixture\",\"GitHubRepository\":\"https://example.test\"},\"capabilities\":{\"command_line_plugin\":true}}}");
        return reply(out, "{\"ok\":true,\"result\":{\"schema_version\":11,\"metadata\":{\"Name\":\"cli-fixture\",\"Version\":\"1\",\"Author\":\"fixture\",\"GitHubRepository\":\"https://example.test\"},\"capabilities\":{\"command_line_plugin\":true}}}");
    }
    if (!strcmp(method, "plugin.quiesce") || !strcmp(method, "plugin.shutdown")) return reply(out, "{\"ok\":false,\"error\":{\"code\":\"unknown_method\",\"message\":\"unknown method\"}}");
#endif
    if (!strcmp(method, "command_line.register")) {
#ifdef LIFECYCLE
        flags_registered = 1;
#endif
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
#ifdef LIFECYCLE
        if (!flags_registered) return reply(out, "{\"ok\":false,\"error\":{\"code\":\"unregistered\",\"message\":\"flag registration state lost\"}}");
#endif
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
