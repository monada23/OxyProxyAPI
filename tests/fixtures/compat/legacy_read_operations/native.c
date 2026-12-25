#include <stdint.h>
#include <stdlib.h>
#include <string.h>
typedef struct { void *ptr; size_t len; } buffer;
typedef struct { uint32_t abi_version; void *host_ctx; int (*call)(void*,const char*,const uint8_t*,size_t,buffer*);void (*free_buffer)(void*,size_t); } host_api;
typedef struct { uint32_t abi_version; int (*call)(const char*,const uint8_t*,size_t,buffer*);void (*free_buffer)(void*,size_t);void (*shutdown)(void); } plugin_api;
static void release(void *ptr,size_t len){(void)len;free(ptr);}
static void shutdown_plugin(void){}
static int reply(buffer*out,const char*text){out->len=strlen(text);out->ptr=malloc(out->len);if(!out->ptr)return 1;memcpy(out->ptr,text,out->len);return 0;}
static int call(const char*method,const uint8_t*request,size_t len,buffer*out){(void)request;(void)len;
 if(!strcmp(method,"plugin.register"))return reply(out,"{\"ok\":true,\"result\":{\"schema_version\":11,\"metadata\":{\"Name\":\"fixture\",\"Version\":\"fixture\",\"Author\":\"fixture\",\"GitHubRepository\":\"https://example.invalid/fixture\"},\"capabilities\":{\"model_provider\":true}}}");
 if(!strcmp(method,"model.static"))return reply(out,"{\"ok\":true,\"result\":{\"registrations\":[{\"provider\":\"WorkBuddy\",\"models\":[{\"id\":\"plugin-static-model\",\"object\":\"model\",\"owned_by\":\"fixture\"}]}]}}");
 if(!strcmp(method,"plugin.shutdown")||!strcmp(method,"plugin.quiesce"))return reply(out,"{\"ok\":true,\"result\":{}}");
 return 1;
}
int cliproxy_plugin_init(const host_api*host,plugin_api*out){if(host->abi_version!=1)return 1;out->abi_version=1;out->call=call;out->free_buffer=release;out->shutdown=shutdown_plugin;return 0;}
