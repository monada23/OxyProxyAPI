#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#ifndef ID
#define ID "oauth-only"
#endif
typedef struct { void *ptr; size_t len; } buffer;
typedef struct { uint32_t abi_version; void *host_ctx; int (*call)(void*,const char*,const uint8_t*,size_t,buffer*); void (*free_buffer)(void*,size_t); } host_api;
typedef struct { uint32_t abi_version; int (*call)(const char*,const uint8_t*,size_t,buffer*); void (*free_buffer)(void*,size_t); void (*shutdown)(void); } plugin_api;
static host_api host;
static unsigned sequence;
static void release(void *p,size_t n){(void)n;free(p);}
static void shutdown_plugin(void){}
static int reply(buffer *out,const char *s){out->len=strlen(s);out->ptr=malloc(out->len);if(!out->ptr)return 1;memcpy(out->ptr,s,out->len);return 0;}
static char *encode(const uint8_t *s,size_t n){
    const char *alphabet="ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    char *out=malloc((n+2)/3*4+1);if(!out)return NULL;size_t j=0;
    for(size_t i=0;i<n;i+=3){unsigned v=(unsigned)s[i]<<16;if(i+1<n)v|=(unsigned)s[i+1]<<8;if(i+2<n)v|=s[i+2];out[j++]=alphabet[v>>18];out[j++]=alphabet[(v>>12)&63];out[j++]=i+1<n?alphabet[(v>>6)&63]:'=';out[j++]=i+2<n?alphabet[v&63]:'=';}
    out[j]=0;return out;
}
static int call(const char *method,const uint8_t *raw,size_t n,buffer *out){
    if(!strcmp(method,"plugin.register"))return reply(out,"{\"ok\":true,\"result\":{\"schema_version\":11,\"metadata\":{\"Name\":\"" ID "\",\"Version\":\"fixture\",\"Author\":\"fixture\",\"GitHubRepository\":\"https://example.invalid/fixture\"},\"capabilities\":{\"auth_provider\":true}}}");
    if(!strcmp(method,"auth.identifier"))return reply(out,"{\"ok\":true,\"result\":{\"identifiers\":[\"fixture-oauth\",\"openai\",\"codex\"]}}");
#ifdef COMPLETE_LOGIN
    if(!strcmp(method,"auth.login.start")||!strcmp(method,"auth.login.poll")||!strcmp(method,"auth.parse")){
        char *request=malloc(n+1);if(!request)return 1;
        memcpy(request,raw,n);request[n]=0;
        const char *scenario=strstr(request,"\"wrong-account\"")?"wrong-account":strstr(request,"\"poll-error\"")?"poll-error":strstr(request,"\"recover\"")?"recover":strstr(request,"\"rollback\"")?"rollback":"new";
        char response[1024];
        int count;
        if(!strcmp(method,"auth.login.start")){
            count=snprintf(response,sizeof(response),"{\"ok\":true,\"result\":{\"URL\":\"https://fixture.invalid/" ID "\",\"State\":\"completed-fixture-%u\",\"Metadata\":{\"scenario\":\"%s\"}}}",++sequence,scenario);
        }else if(!strcmp(method,"auth.login.poll")){
            if(!strcmp(scenario,"poll-error")){
                count=snprintf(response,sizeof(response),"{\"ok\":true,\"result\":{\"Status\":\"error\",\"Message\":\"Could not reach http://proxy-user:proxy-password@127.0.0.1:9999\"}}");
            }else{
                count=snprintf(response,sizeof(response),"{\"ok\":true,\"result\":{\"Status\":\"success\",\"Auth\":{\"FileName\":\"%s.json\",\"Provider\":\"fixture-oauth\",\"Metadata\":{\"access_token\":\"" ID "-%s\",\"email\":\"user@example.invalid\",\"user_id\":\"%s\"}}}}",!strcmp(scenario,"new")?"priority-login":"new-login",!strcmp(scenario,"new")?"login":scenario,!strcmp(scenario,"wrong-account")?"other":"owner");
            }
        }else{
            char *storage=strstr(request,"\"RawJSON\"");
            if(!storage||(storage=strchr(storage,':'))==NULL||(storage=strchr(storage,'"'))==NULL){free(request);return 1;}
            ++storage;
            char *end=strchr(storage,'"');if(!end){free(request);return 1;}*end=0;
            count=snprintf(response,sizeof(response),"{\"ok\":true,\"result\":{\"Handled\":true,\"Auth\":{\"Provider\":\"fixture-oauth\",\"Attributes\":{\"parsed_by\":\"" ID "\"},\"StorageJSON\":\"%s\"}}}",storage);
        }
        free(request);
        return count<0||(size_t)count>=sizeof(response)?1:reply(out,response);
    }
    if(!strcmp(method,"auth.refresh")){
        char *request=malloc(n+1);if(!request)return 1;
        memcpy(request,raw,n);request[n]=0;
        int host_summary=strstr(request,"\"Host\"") && strstr(request,"\"AuthDir\"") && strstr(request,"\"ForceModelPrefix\":true");
        free(request);
        if(!host_summary)return 1;
        return reply(out,"{\"ok\":true,\"result\":{\"Auth\":{\"Metadata\":{\"access_token\":\"" ID "-refreshed\"}},\"NextRefreshAfter\":\"2099-01-01T00:00:00Z\"}}");
    }
#endif
    if(!strcmp(method,"auth.parse"))return reply(out,"{\"ok\":true,\"result\":{\"Handled\":false}}");
    if(!strcmp(method,"auth.login.start")||!strcmp(method,"auth.login.poll")){
        char *encoded=encode(raw,n);char *request=malloc(n+1);if(!encoded||!request){free(encoded);free(request);return 1;}memcpy(request,raw,n);request[n]=0;
        /* The host owns proxy routing: the fixture deliberately supplies no proxy URL. */
        if(strstr(request,"oauth.fixture.invalid")){
            char callback[128]={0};char *key=strstr(request,"\"host_callback_id\"");if(!key){free(encoded);free(request);return 1;}
            key=strchr(key,':')+1;while(*key==' ')key++;if(*key++!='\"'){free(encoded);free(request);return 1;}
            char *end=strchr(key,'\"');if(!end||(size_t)(end-key)>=sizeof(callback)){free(encoded);free(request);return 1;}memcpy(callback,key,(size_t)(end-key));
            size_t size=strlen(encoded)+512;char *http=malloc(size);if(!http){free(encoded);free(request);return 1;}
            snprintf(http,size,"{\"host_callback_id\":\"%s\",\"method\":\"POST\",\"url\":\"http://oauth.fixture.invalid/%s\",\"body\":\"%s\"}",callback,!strcmp(method,"auth.login.start")?"start":"poll",encoded);
            buffer response={0};int rc=host.call(host.host_ctx,"host.http.do",(const uint8_t*)http,strlen(http),&response);free(http);
            if(rc||!response.ptr){if(response.ptr)host.free_buffer(response.ptr,response.len);free(encoded);free(request);return 1;}
            char *result=malloc(response.len+1);if(!result){host.free_buffer(response.ptr,response.len);free(encoded);free(request);return 1;}memcpy(result,response.ptr,response.len);result[response.len]=0;host.free_buffer(response.ptr,response.len);
            int ok=strstr(result,"200")!=NULL;free(result);if(!ok){free(encoded);free(request);return 1;}
        }
        int rc;
        if(!strcmp(method,"auth.login.poll"))rc=reply(out,"{\"ok\":true,\"result\":{\"Status\":\"pending\"}}");
        else {size_t size=strlen(encoded)+256;char *response=malloc(size);if(!response){free(encoded);free(request);return 1;}snprintf(response,size,"{\"ok\":true,\"result\":{\"URL\":\"https://fixture.invalid/%s\",\"State\":\"fixture-state-%u\",\"Metadata\":{\"probe\":\"oauth.fixture.invalid\"}}}",encoded,++sequence);rc=reply(out,response);free(response);}
        free(encoded);free(request);return rc;
    }
    if(!strcmp(method,"plugin.quiesce")||!strcmp(method,"plugin.shutdown"))return reply(out,"{\"ok\":true,\"result\":{}}");
    return 1;
}
int cliproxy_plugin_init(const host_api *api,plugin_api *out){if(api->abi_version!=1)return 1;host=*api;out->abi_version=1;out->call=call;out->free_buffer=release;out->shutdown=shutdown_plugin;return 0;}
