#include <stdint.h>
#include <stdlib.h>
#include <string.h>
typedef struct { void *ptr; size_t len; } buffer;
typedef struct { uint32_t abi_version; void *host_ctx; int (*call)(void *,const char *,const uint8_t *,size_t,buffer *); void (*free_buffer)(void *,size_t); } host_api;
typedef struct { uint32_t abi_version; int (*call)(const char *,const uint8_t *,size_t,buffer *); void (*free_buffer)(void *,size_t); void (*shutdown)(void); } plugin_api;
static const host_api *host;
static int reply(buffer *out,const char *json) {out->len=strlen(json);out->ptr=malloc(out->len);memcpy(out->ptr,json,out->len);return 0;}
static void release(void *ptr,size_t len){(void)len;free(ptr);}
static void stop(void){}
static int call(const char *method,const uint8_t *request,size_t len,buffer *out){
 if(!strcmp(method,"plugin.register")) {
  buffer response={0};int rc=host->call(host->host_ctx,"host.auth.list",request,len,&response);
  if(rc || !response.ptr)return 1;
  host->free_buffer(response.ptr,response.len);
  return reply(out,"{\"ok\":true,\"result\":{\"schema_version\":11,\"metadata\":{\"name\":\"home-package\",\"version\":\"fixture\",\"author\":\"fixture\",\"GitHubRepository\":\"https://example.invalid/fixture\"},\"capabilities\":{\"management_api\":true}}}");
 }
 if(!strcmp(method,"plugin.quiesce") || !strcmp(method,"plugin.shutdown")) return reply(out,"{\"ok\":false,\"error\":{\"code\":\"unknown_method\"}}");
 return reply(out,"{\"ok\":true,\"result\":{}}");
}
int cliproxy_plugin_init(const host_api *input,plugin_api *out){if(input->abi_version!=1)return 1;host=input;*out=(plugin_api){1,call,release,stop};return 0;}
