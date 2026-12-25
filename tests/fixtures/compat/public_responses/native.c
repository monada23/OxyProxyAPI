#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
typedef struct {void *ptr; size_t len;} buffer;
typedef struct {uint32_t abi_version;void *host_ctx;int (*call)(void *,const char *,const uint8_t *,size_t,buffer *);void (*free_buffer)(void *,size_t);} host_api;
typedef struct {uint32_t abi_version;int (*call)(const char *,const uint8_t *,size_t,buffer *);void (*free_buffer)(void *,size_t);void (*shutdown)(void);} plugin_api;
#ifndef OUTPUT_FORMAT
#define OUTPUT_FORMAT "openai-response"
#endif
static const host_api *host;
static int reply(buffer *out,const char *text){out->len=strlen(text);out->ptr=malloc(out->len);memcpy(out->ptr,text,out->len);return 0;}
static int callback(const char *method,const char *text){
 buffer response={0};
 int rc=host->call(host->host_ctx,method,(const uint8_t *)text,strlen(text),&response);
 static const char failed[]="{\"ok\":false";
 if(response.ptr){
  if(response.len>=sizeof(failed)-1 && !memcmp(response.ptr,failed,sizeof(failed)-1))rc=1;
  host->free_buffer(response.ptr,response.len);
 }
 return rc;
}
static void encode(const char *source,char *out){static const char table[]="ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";size_t n=strlen(source),j=0;for(size_t i=0;i<n;i+=3){uint32_t value=(uint8_t)source[i]<<16;if(i+1<n)value|=(uint8_t)source[i+1]<<8;if(i+2<n)value|=(uint8_t)source[i+2];out[j++]=table[value>>18];out[j++]=table[(value>>12)&63];out[j++]=i+1<n?table[(value>>6)&63]:'=';out[j++]=i+2<n?table[value&63]:'=';}out[j]=0;}
static const char *events[]={"event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"r1\"}}\n\n","event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"hello\"}\n\n","event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"r1\",\"output\":[],\"usage\":{\"input_tokens\":120,\"output_tokens\":40,\"total_tokens\":160,\"input_tokens_details\":{\"cached_tokens\":20}}}}\n\n"};
static int call(const char *method,const uint8_t *bytes,size_t len,buffer *out){
 if(!strcmp(method,"plugin.register"))return reply(out,"{\"ok\":true,\"result\":{\"schema_version\":11,\"metadata\":{\"name\":\"responses-fixture\",\"version\":\"fixture\",\"author\":\"fixture\",\"githubrepository\":\"https://example.invalid/fixture\"},\"capabilities\":{\"executor\":true,\"executor_input_formats\":[\"openai-response\"],\"executor_output_formats\":[\"" OUTPUT_FORMAT "\"],\"request_lifecycle_plugin\":true}}}");
 if(!strcmp(method,"request.complete"))return reply(out,"{\"ok\":true,\"result\":null}");
 char *input=malloc(len+1);memcpy(input,bytes,len);input[len]=0;
 if(!strcmp(method,"executor.execute_stream")){
  if(callback("host.log",input)){free(input);return 1;}
  char *start=strstr(input,"\"stream_id\"");if(!start){free(input);return 1;}start=strchr(start,':');start=strchr(start,'\"')+1;char *end=strchr(start,'\"');if(!end){free(input);return 1;}*end=0;
  const char *chat_events[]={"data: {\"id\":\"chat-translated\",\"model\":\"public\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"hello\"}}]}\n\n","data: {\"id\":\"chat-translated\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":7,\"completion_tokens\":2,\"total_tokens\":9}}\n\n","data: [DONE]\n\n"};
  char encoded[2048],event[2300];for(size_t i=0;i<3;i++){encode(!strcmp(OUTPUT_FORMAT,"openai")?chat_events[i]:events[i],encoded);snprintf(event,sizeof(event),"{\"stream_id\":\"%s\",\"payload\":\"%s\"}",start,encoded);if(callback("host.stream.emit",event)){free(input);return 1;}}
  snprintf(event,sizeof(event),"{\"stream_id\":\"%s\"}",start);callback("host.stream.close",event);free(input);return reply(out,"{\"ok\":true,\"result\":{\"headers\":{\"X-Request-Id\":[\"plugin-request\"]}}}");
 }
 if(!strcmp(method,"executor.execute")){
  if(callback("host.log",input)){free(input);return 1;}free(input);char encoded[2048],result[2300];encode("{\"object\":\"response.compaction\",\"output\":[]}",encoded);snprintf(result,sizeof(result),"{\"ok\":true,\"result\":{\"Payload\":\"%s\"}}",encoded);return reply(out,result);
 }
 free(input);return 1;
}
static void release(void *ptr,size_t len){(void)len;free(ptr);}
static void shutdown_plugin(void){}
int cliproxy_plugin_init(const host_api *api,plugin_api *out){host=api;out->abi_version=1;out->call=call;out->free_buffer=release;out->shutdown=shutdown_plugin;return 0;}
