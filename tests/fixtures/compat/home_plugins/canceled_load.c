#define cliproxy_plugin_init retained_plugin_init
#include "retained_lifecycle.c"
#undef cliproxy_plugin_init

static int register_gate = -1, shutdown_gate = -1;

static int gated_call(const char *method, const uint8_t *request, size_t len, buffer *out) {
    int result = call(method, request, len, out);
    if (!strcmp(method, "plugin.register")) {
        char release;
        if (write(register_gate, "B", 1) != 1 || read(register_gate, &release, 1) != 1)
            return 1;
    }
    return result;
}

static void gated_stop(void) {
    int trace = open(SHUTDOWN_TRACE, O_WRONLY | O_CREAT | O_APPEND, 0600);
    if (trace >= 0) {
        write(trace, "S", 1);
        close(trace);
    }
    char release;
    write(shutdown_gate, "S", 1);
    read(shutdown_gate, &release, 1);
    stop();
    close(register_gate);
    close(shutdown_gate);
}

int cliproxy_plugin_init(const host_api *host, plugin_api *out) {
    if (host->abi_version != 1) return 1;
    register_gate = dup(REGISTER_GATE);
    shutdown_gate = dup(SHUTDOWN_GATE);
    if (register_gate < 0 || shutdown_gate < 0) return 1;
    *out = (plugin_api){1, gated_call, release, gated_stop};
    return 0;
}
