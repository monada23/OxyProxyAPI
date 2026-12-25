#include <stdint.h>
#include <stdlib.h>
#include <string.h>
typedef struct { void *ptr; size_t len; } buffer;
typedef struct { uint32_t abi_version; void *host_ctx; int (*call)(void*,const char*,const uint8_t*,size_t,buffer*);void (*free_buffer)(void*,size_t); } host_api;
typedef struct { uint32_t abi_version; int (*call)(const char*,const uint8_t*,size_t,buffer*);void (*free_buffer)(void*,size_t);void (*shutdown)(void); } plugin_api;
static void release(void *ptr,size_t len){(void)len;free(ptr);}
static void shutdown_plugin(void){}
static int reply(buffer*out,const char*text){out->len=strlen(text);out->ptr=malloc(out->len);if(!out->ptr)return 1;memcpy(out->ptr,text,out->len);return 0;}
static int contains(const uint8_t*input,size_t len,const char*text){size_t size=strlen(text);for(size_t i=0;i+size<=len;i++)if(!memcmp(input+i,text,size))return 1;return 0;}
static int call(const char*method,const uint8_t*request,size_t len,buffer*out){(void)request;(void)len;
 if(!strcmp(method,"plugin.register"))return reply(out,"{\"ok\":true,\"result\":{\"schema_version\":11,\"metadata\":{\"Name\":\"fixture\",\"Version\":\"fixture\",\"Author\":\"fixture\",\"GitHubRepository\":\"https://example.invalid/fixture\"},\"capabilities\":{\"auth_provider\":true}}}");
 if(!strcmp(method,"auth.identifier"))return reply(out,"{\"ok\":true,\"result\":{\"identifier\":\"fixture\"}}");
 if(!strcmp(method,"auth.parse")){
  if(contains(request,len,"login-a.json"))return reply(out,"{\"ok\":true,\"result\":{\"Handled\":true,\"Auth\":{\"ID\":\"login-a\",\"Provider\":\"fixture\",\"Metadata\":{\"email\":\"a@example.invalid\",\"access_token\":\"private-a\"}}}}");
  if(contains(request,len,"login-b.json"))return reply(out,"{\"ok\":true,\"result\":{\"Handled\":true,\"Auth\":{\"ID\":\"login-b\",\"Provider\":\"fixture\",\"Metadata\":{\"email\":\"b@example.invalid\",\"access_token\":\"private-b\"}}}}");
  return reply(out,"{\"ok\":true,\"result\":{\"Handled\":true,\"Auths\":[{\"ID\":\"child-a\",\"Provider\":\"fixture\",\"Metadata\":{\"email\":\"a@example.invalid\",\"access_token\":\"private-a\"}},{\"ID\":\"child-b\",\"Provider\":\"fixture\",\"Metadata\":{\"email\":\"b@example.invalid\",\"access_token\":\"private-b\"}}]}}");
 }
 if(!strcmp(method,"auth.login.start"))return reply(out,"{\"ok\":true,\"result\":{\"Provider\":\"fixture\",\"URL\":\"https://fixture.invalid/login\",\"State\":\"plugin-state\",\"Metadata\":{}}}");
 if(!strcmp(method,"auth.login.poll"))return reply(out,"{\"ok\":true,\"result\":{\"Status\":\"success\",\"Auths\":[{\"FileName\":\"login-a.json\",\"Provider\":\"fixture\",\"Metadata\":{\"email\":\"a@example.invalid\",\"access_token\":\"private-a\"}},{\"FileName\":\"login-b.json\",\"Provider\":\"fixture\",\"Metadata\":{\"email\":\"b@example.invalid\",\"access_token\":\"private-b\"}}]}}");
 if(!strcmp(method,"auth.refresh"))return reply(out,"{\"ok\":true,\"result\":{\"Auth\":{\"StorageJSON\":\"eyJ0eXBlIjoiZml4dHVyZSIsImFjY2Vzc190b2tlbiI6InJlZnJlc2hlZCJ9\"}}}");
 if(!strcmp(method,"plugin.shutdown")||!strcmp(method,"plugin.quiesce"))return reply(out,"{\"ok\":true,\"result\":{}}");
 return 1;
}
int cliproxy_plugin_init(const host_api*host,plugin_api*out){if(host->abi_version!=1)return 1;out->abi_version=1;out->call=call;out->free_buffer=release;out->shutdown=shutdown_plugin;return 0;}
