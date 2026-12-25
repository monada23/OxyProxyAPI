#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>

typedef struct { void *ptr; size_t len; } buffer;
typedef struct {
 uint32_t abi_version; void *host_ctx;
 int (*call)(void *,const char *,const uint8_t *,size_t,buffer *);
 void (*free_buffer)(void *,size_t);
} host_api;
typedef struct {
 uint32_t abi_version;
 int (*call)(const char *,const uint8_t *,size_t,buffer *);
 void (*free_buffer)(void *,size_t);
 void (*shutdown)(void);
} plugin_api;
static const host_api *host;
static int enabled;
static int drop_first;
static char replacement[4096];
static char next_body[4096];

static int reply(buffer *out,const char *text) {
 out->len=strlen(text); out->ptr=malloc(out->len);
 if(!out->ptr&&out->len)return 1;
 memcpy(out->ptr,text,out->len); return 0;
}
static int observe(const uint8_t *request,size_t len) {
 size_t capacity=len+64; char *json=malloc(capacity); if(!json)return 1;
 int size=snprintf(json,capacity,"{\"event\":\"stream_intercept\",\"request\":%.*s}",(int)len,(const char *)request);
 buffer out={0}; int result=host->call(host->host_ctx,"host.log",(const uint8_t *)json,(size_t)size,&out);
 if(out.ptr)host->free_buffer(out.ptr,out.len); free(json); return result;
}
static int call(const char *method,const uint8_t *request,size_t len,buffer *out) {
 if(!strcmp(method,"plugin.register"))
  return reply(out,"{\"ok\":true,\"result\":{\"schema_version\":2,\"metadata\":{\"name\":\"stream-interceptor\",\"version\":\"fixture\",\"author\":\"fixture\",\"githubrepository\":\"https://example.invalid/fixture\"},\"capabilities\":{\"response_stream_interceptor\":true}}}");
 if(!strcmp(method,"fixture.configure_stream")) {
  char *input=malloc(len+1); if(!input)return 1;
  memcpy(input,request,len); input[len]=0; enabled=strstr(input,"\"enabled\":true")!=NULL;
  drop_first=strstr(input,"\"drop_first\":true")!=NULL;
  const char *body=strstr(input,"\"body\":\"");
  if(body){body+=8;const char *end=strchr(body,'\"');if(!end||(size_t)(end-body)>=sizeof(replacement)){free(input);return 1;}memcpy(replacement,body,(size_t)(end-body));replacement[end-body]=0;}
  next_body[0]=0;
  const char *next=strstr(input,"\"next_body\":\"");
  if(next){next+=13;const char *end=strchr(next,'\"');if(!end||(size_t)(end-next)>=sizeof(next_body)){free(input);return 1;}memcpy(next_body,next,(size_t)(end-next));next_body[end-next]=0;}
  free(input);
  return reply(out,"{\"ok\":true,\"result\":null}");
 }
 if(!strcmp(method,"response.intercept_stream_chunk")) {
  char *input=malloc(len+1); if(!input)return 1;
  memcpy(input,request,len); input[len]=0;
  if(!enabled) { free(input); return reply(out,"{\"ok\":true,\"result\":{\"Body\":\"\"}}"); }
  const char *index_field=strstr(input,"\"ChunkIndex\":");long index=index_field?strtol(index_field+13,NULL,10):-2;
  if(observe(request,len)) { free(input); return 1; }
  if(index==-1) {
   free(input); return reply(out,"{\"ok\":true,\"result\":{\"headers\":{\"X-Stream-Init\":[\"init\"],\"X-Stream-Stage\":[\"init\"],\"X-Stream-Values\":[\"one\",\"two\"],\"Connection\":[\"x-hidden\"],\"X-Hidden\":[\"secret\"],\"Set-Cookie\":[\"secret=value\"],\"Content-Length\":[\"123\"]},\"clearHeaders\":[\"Connection\"],\"Body\":\"aWdub3JlZC1pbml0\",\"dropChunk\":true}}");
  }
  if(drop_first&&index==0) {
   free(input); return reply(out,"{\"ok\":true,\"result\":{\"dropChunk\":true}}");
  }
  if(index==(drop_first?1:0)) {
   char json[4608];snprintf(json,sizeof(json),"{\"ok\":true,\"result\":{\"Headers\":{\"X-Stream-First\":[\"first\"],\"X-Stream-Stage\":[\"payload\"]},\"body\":\"%s\\r\\n\",\"DropChunk\":null}}",replacement);
   free(input);return reply(out,json);
  }
  if(index==1&&next_body[0]) {
   char json[4608];snprintf(json,sizeof(json),"{\"ok\":true,\"result\":{\"Body\":\"%s\"}}",next_body);
   free(input);return reply(out,json);
  }
  free(input); return reply(out,"{\"ok\":true,\"result\":{\"Headers\":{\"X-Stream-Later\":[\"later\"]},\"Body\":\"\"}}");
 }
 return reply(out,"{\"ok\":false,\"error\":{\"code\":\"not_implemented\",\"message\":\"unknown method\"}}");
}
static void release(void *ptr,size_t len) {(void)len;free(ptr);}
static void shutdown_plugin(void) {}
#if defined(_WIN32)
__declspec(dllexport)
#endif
int cliproxy_plugin_init(const host_api *api,plugin_api *out) {
 if(api->abi_version!=1)return 1;
 host=api; out->abi_version=1; out->call=call; out->free_buffer=release; out->shutdown=shutdown_plugin; return 0;
}
