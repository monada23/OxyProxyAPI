#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <stdatomic.h>

typedef struct { void *ptr; size_t len; } buffer;
typedef struct { uint32_t version; void *ctx; int (*call)(void *,const char *,const uint8_t *,size_t,buffer *); void (*free_buffer)(void *,size_t); } host_api;
typedef struct { uint32_t version; int (*call)(const char *,const uint8_t *,size_t,buffer *); void (*free_buffer)(void *,size_t); void (*shutdown)(void); } plugin_api;
static atomic_uint before, after, requests;
static char *normalized_request;
static const char alphabet[]="ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
static int reply(buffer *out,const char *text) {
 out->len=strlen(text);out->ptr=malloc(out->len);if(!out->ptr)return 1;memcpy(out->ptr,text,out->len);return 0;
}
static void release(void *p,size_t len) {(void)len;free(p);}
static void shutdown_plugin(void) {free(normalized_request);normalized_request=NULL;}
static int call(const char *method,const uint8_t *request,size_t len,buffer *out) {
 if(!strcmp(method,"plugin.register"))return reply(out,"{\"ok\":true,\"result\":{\"schema_version\":11,\"metadata\":{\"name\":\"copilot-hooks\",\"version\":\"fixture\",\"author\":\"fixture\",\"githubrepository\":\"https://example.invalid/fixture\"},\"capabilities\":{\"request_normalizer\":true,\"response_before_translator\":true,\"response_after_translator\":true}}}");
 if(!strcmp(method,"fixture.counts")) {char text[160];snprintf(text,sizeof(text),"{\"ok\":true,\"result\":{\"before\":%u,\"after\":%u,\"requests\":%u}}",atomic_load(&before),atomic_load(&after),atomic_load(&requests));return reply(out,text);}
 if(!strcmp(method,"fixture.normalized_request"))return reply(out,normalized_request?normalized_request:"{\"ok\":true,\"result\":null}");
 const char *from=NULL,*to=NULL;
 if(!strcmp(method,"response.normalize_before")){atomic_fetch_add(&before,1);from="original";to="normalized";}
 else if(!strcmp(method,"response.normalize_after")){atomic_fetch_add(&after,1);from="normalized";to="delivered";}
 else if(!strcmp(method,"request.normalize")){atomic_fetch_add(&requests,1);}
 else return reply(out,"{\"ok\":true,\"result\":{}}");
 char *input=malloc(len+1);if(!input)return 1;memcpy(input,request,len);input[len]=0;
 char *encoded=strstr(input,"\"Body\":");if(!encoded){free(input);return 1;}encoded+=7;while(*encoded==' ')encoded++;if(*encoded++!='\"'){free(input);return 1;}
 char *end=strchr(encoded,'\"');if(!end){free(input);return 1;}
 size_t n=(size_t)(end-encoded);unsigned char *body=malloc(n+1);if(!body){free(input);return 1;}
 size_t size=0;unsigned accum=0,bits=0;
 for(size_t i=0;i<n&&encoded[i]!='=';i++){const char *v=strchr(alphabet,encoded[i]);if(!v){free(body);free(input);return 1;}accum=(accum<<6)|(unsigned)(v-alphabet);bits+=6;if(bits>=8){bits-=8;body[size++]=(unsigned char)(accum>>bits);}}
 body[size]=0;
 if(!strcmp(method,"request.normalize")){
  char *captured=malloc(size+32);if(!captured){free(body);free(input);return 1;}
  snprintf(captured,size+32,"{\"ok\":true,\"result\":%s}",body);
  free(normalized_request);normalized_request=captured;
 }
 char *changed=malloc(size*2+32);if(!changed){free(body);free(input);return 1;}
 size_t pos=0;for(size_t i=0;i<size;){if(from&&i+strlen(from)<=size&&!memcmp(body+i,from,strlen(from))){memcpy(changed+pos,to,strlen(to));pos+=strlen(to);i+=strlen(from);}else changed[pos++]=(char)body[i++];}
 size_t cap=4*((pos+2)/3)+64;char *json=malloc(cap);if(!json){free(changed);free(body);free(input);return 1;}
 const char prefix[]="{\"ok\":true,\"result\":{\"Body\":\"";memcpy(json,prefix,sizeof(prefix)-1);size_t at=sizeof(prefix)-1;
 for(size_t i=0;i<pos;i+=3){unsigned v=(unsigned char)changed[i]<<16;if(i+1<pos)v|=(unsigned char)changed[i+1]<<8;if(i+2<pos)v|=(unsigned char)changed[i+2];json[at++]=alphabet[(v>>18)&63];json[at++]=alphabet[(v>>12)&63];json[at++]=i+1<pos?alphabet[(v>>6)&63]:'=';json[at++]=i+2<pos?alphabet[v&63]:'=';}
 memcpy(json+at,"\"}}",4);int result=reply(out,json);free(json);free(changed);free(body);free(input);return result;
}
#if defined(_WIN32)
__declspec(dllexport)
#endif
int cliproxy_plugin_init(const host_api *host,plugin_api *out) {if(host->version!=1)return 1;out->version=1;out->call=call;out->free_buffer=release;out->shutdown=shutdown_plugin;return 0;}
