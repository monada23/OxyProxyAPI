#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
typedef struct {void *ptr;size_t len;} buffer;
typedef struct {uint32_t abi;void *ctx;int(*call)(void*,const char*,const uint8_t*,size_t,buffer*);void(*free_buffer)(void*,size_t);} host_api;
typedef struct {uint32_t abi;int(*call)(const char*,const uint8_t*,size_t,buffer*);void(*free_buffer)(void*,size_t);void(*shutdown)(void);} plugin_api;
static const host_api *host;
static int reply(buffer*out,const char*s){out->len=strlen(s);out->ptr=malloc(out->len);memcpy(out->ptr,s,out->len);return 0;}
static void release(void*p,size_t n){(void)n;free(p);}
static void stop(void){}
static int call(const char*method,const uint8_t*request,size_t len,buffer*out){
 if(!strcmp(method,"plugin.register"))return reply(out,"{\"ok\":true,\"result\":{\"schema_version\":11,\"metadata\":{\"name\":\"openai-native-hooks\",\"version\":\"fixture\",\"author\":\"fixture\",\"githubrepository\":\"https://example.invalid/fixture\"},\"capabilities\":{\"request_normalizer\":true,\"request_translator\":true,\"response_before_translator\":true,\"response_translator\":true,\"response_after_translator\":true}}}");
 buffer observed={0};host->call(host->ctx,method,request,len,&observed);if(observed.ptr)host->free_buffer(observed.ptr,observed.len);
 if(!strcmp(method,"request.translate"))return reply(out,"{\"ok\":true,\"result\":{\"Body\":\"eyJtb2RlbCI6Im0iLCJtZXNzYWdlcyI6W3sicm9sZSI6InVzZXIiLCJjb250ZW50IjoicGx1Z2luIn1dfQ==\"}}");
 if(!strcmp(method,"response.translate"))return reply(out,"{\"ok\":true,\"result\":{\"Body\":\"eyJwbHVnaW4iOnRydWV9\"}}");
 char*input=malloc(len+1);memcpy(input,request,len);input[len]=0;char*start=strstr(input,"\"Body\":\"");if(!start){free(input);return reply(out,"{\"ok\":true,\"result\":{}}");}start+=8;char*end=strchr(start,'"');if(!end){free(input);return 1;}*end=0;
 size_t size=strlen(start)+64;char*json=malloc(size);snprintf(json,size,"{\"ok\":true,\"result\":{\"Body\":\"%s\"}}",start);int result=reply(out,json);free(json);free(input);return result;
}
#if defined(_WIN32)
__declspec(dllexport)
#endif
int cliproxy_plugin_init(const host_api*api,plugin_api*out){host=api;out->abi=1;out->call=call;out->free_buffer=release;out->shutdown=stop;return 0;}
