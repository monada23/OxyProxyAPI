#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <stdatomic.h>
int fixture_late_callback(void);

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
static atomic_uint freed;
static int stopped;
static int reply(buffer *out, const void *bytes, size_t len) {
 out->ptr = malloc(len); if (!out->ptr && len) return 1;
 memcpy(out->ptr, bytes, len); out->len = len; return 0;
}
static int text(buffer *out, const char *json) { return reply(out, json, strlen(json)); }
static void release(void *ptr, size_t len) { (void)len; atomic_fetch_add(&freed,1); free(ptr); }
static void shutdown_plugin(void) { stopped = 1; }
static int call(const char *method, const uint8_t *request, size_t len, buffer *out) {
 if (!strcmp(method,"plugin.register")) return text(out,"{\"ok\":true,\"result\":{\"schema_version\":11,\"metadata\":{\"name\":\"native-fixture\"},\"capabilities\":{\"executor\":true}}}");
 if (!strcmp(method,"executor.execute")) return reply(out,request,len);
 if (!strcmp(method,"fixture.frees")) { char json[128]; snprintf(json,sizeof(json),"{\"ok\":true,\"result\":%u}",atomic_load(&freed)); return text(out,json); }
 if (!strcmp(method,"fixture.late_address")) { uintptr_t address = (uintptr_t)&fixture_late_callback; return reply(out,&address,sizeof(address)); }
 if (!strcmp(method,"fixture.scoped_wait")) {
  buffer ready = {0};
  int rc = host->call(host->host_ctx,"host.log",request,len,&ready);
  if (ready.ptr) host->free_buffer(ready.ptr,ready.len);
  if (rc) return rc;
  buffer response = {0};
  rc = host->call(host->host_ctx,"host.context.wait",request,len,&response);
  if (rc) return rc;
  int result = reply(out,response.ptr,response.len);
  host->free_buffer(response.ptr,response.len); return result;
 }
 if (!strcmp(method,"fixture.callback")) {
  buffer response = {0};
  int rc = host->call(host->host_ctx,"host.log",request,len,&response);
  if (rc) return rc;
  int result = reply(out,response.ptr,response.len);
  host->free_buffer(response.ptr,response.len); return result;
 }
 if (!strcmp(method,"fixture.wait")) {
  buffer response = {0};
  int rc = host->call(host->host_ctx,"host.context.wait",(const uint8_t *)"{}",2,&response);
  if (rc) return rc;
  int result = reply(out,response.ptr,response.len);
  host->free_buffer(response.ptr,response.len); return result;
 }
 if (!strcmp(method,"fixture.structured_error")) return text(out,"{\"ok\":false,\"error\":{\"code\":\"credential_quota\",\"message\":\"limited\",\"http_status\":429,\"retry_after_seconds\":0,\"credential_scoped\":true}}");
 return text(out,"{\"ok\":false,\"error\":{\"code\":\"not_implemented\",\"message\":\"unknown fixture method\",\"http_status\":501}}");
}
#if defined(_WIN32)
__declspec(dllexport)
#endif
int cliproxy_plugin_init(const host_api *api, plugin_api *out) {
 if (api->abi_version != 1) return 1;
 host = api; out->abi_version = 1; out->call = call; out->free_buffer = release; out->shutdown = shutdown_plugin; return 0;
}
#if defined(_WIN32)
__declspec(dllexport)
#endif
int fixture_late_callback(void) {
 if (!stopped) return -1;
 buffer response = {0};
 int rc = host->call(host->host_ctx,"host.log",(const uint8_t *)"{}",2,&response);
 if (response.ptr) host->free_buffer(response.ptr,response.len);
 return rc;
}
