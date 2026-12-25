#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <stdatomic.h>

typedef struct { void *ptr; size_t len; } buffer;
typedef struct { uint32_t abi_version; void *host_ctx; int (*call)(void *,const char *,const uint8_t *,size_t,buffer *); void (*free_buffer)(void *,size_t); } host_api;
typedef struct { uint32_t abi_version; int (*call)(const char *,const uint8_t *,size_t,buffer *); void (*free_buffer)(void *,size_t); void (*shutdown)(void); } plugin_api;
static const host_api *host;
static atomic_uint usages, executions;
static int reply(buffer *out,const char *json) {
 out->len=strlen(json); out->ptr=malloc(out->len); if(!out->ptr && out->len) return 1;
 memcpy(out->ptr,json,out->len); return 0;
}
static void release(void *ptr,size_t len) { (void)len; free(ptr); }
static void shutdown_plugin(void) {}
static int call(const char *method,const uint8_t *bytes,size_t len,buffer *out) {
 if(!strcmp(method,"plugin.register")) return reply(out,"{\"ok\":true,\"result\":{\"schema_version\":11,\"metadata\":{\"name\":\"usage-publication\",\"version\":\"fixture\",\"author\":\"fixture\",\"githubrepository\":\"https://example.invalid/fixture\"},\"capabilities\":{\"executor\":true,\"executor_input_formats\":[\"openai\"],\"executor_output_formats\":[\"EXECUTOR_FORMAT\"],\"response_after_translator\":true,\"usage_plugin\":true}}}");
 if(!strcmp(method,"usage.handle")) {
  atomic_fetch_add(&usages,1);
  buffer response={0}; int rc=host->call(host->host_ctx,"host.log",bytes,len,&response);
  if(response.ptr) host->free_buffer(response.ptr,response.len);
  return rc ? rc : reply(out,"{\"ok\":true,\"result\":null}");
 }
 if(!strcmp(method,"response.normalize_after")) return reply(out,"{\"ok\":true,\"result\":{\"Body\":\"VISIBLE_USAGE\"}}");
 if(!strcmp(method,"executor.execute")) {
  atomic_fetch_add(&executions,1);
  return reply(out,"{\"ok\":true,\"result\":{\"Payload\":\"USAGE_PAYLOAD\"}}");
 }
 if(!strcmp(method,"executor.count_tokens")) return reply(out,"{\"ok\":true,\"result\":{\"Payload\":\"eyJpbnB1dF90b2tlbnMiOjN9\"}}");
 if(!strcmp(method,"fixture.state")) {
  char json[128]; snprintf(json,sizeof(json),"{\"ok\":true,\"result\":{\"usage\":%u,\"execute\":%u}}",atomic_load(&usages),atomic_load(&executions));
  return reply(out,json);
 }
 return reply(out,"{\"ok\":false,\"error\":{\"code\":\"unknown_method\",\"message\":\"unknown method\"}}");
}
#if defined(_WIN32)
__declspec(dllexport)
#endif
int cliproxy_plugin_init(const host_api *api,plugin_api *out) {
 if(api->abi_version!=1) return 1; host=api; out->abi_version=1; out->call=call; out->free_buffer=release; out->shutdown=shutdown_plugin; return 0;
}
