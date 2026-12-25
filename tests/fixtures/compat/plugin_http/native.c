#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#ifndef ID
#define ID "fixture"
#endif
#ifndef SCHEMA
#define SCHEMA 11
#endif
#define STR1(x) #x
#define STR(x) STR1(x)
typedef struct { void *ptr; size_t len; } buffer;
typedef struct { uint32_t abi_version; void *host_ctx; int (*call)(void*,const char*,const uint8_t*,size_t,buffer*); void (*free_buffer)(void*,size_t); } host_api;
typedef struct { uint32_t abi_version; int (*call)(const char*,const uint8_t*,size_t,buffer*); void (*free_buffer)(void*,size_t); void (*shutdown)(void); } plugin_api;
static unsigned registers;
static int reconfigured;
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
    if(!strcmp(method,"fixture.registrations")){
        char response[64];
        snprintf(response,sizeof(response),"{\"ok\":true,\"result\":{\"registrations\":%u}}",registers);
        return reply(out,response);
    }
    if(!strcmp(method,"plugin.reconfigure"))reconfigured=1;
    if(!strcmp(method,"plugin.register")||!strcmp(method,"plugin.reconfigure"))return reply(out,"{\"ok\":true,\"result\":{\"schema_version\":" STR(SCHEMA) ",\"metadata\":{\"Name\":\"" ID "\",\"Version\":\"1.0.0\",\"Author\":\"fixture\",\"GitHubRepository\":\"https://github.com/example/fixture\"},\"capabilities\":{\"management_api\":true}}}");
    if(!strcmp(method,"management.register")){
        registers++;
        if(reconfigured)return reply(out,"{\"ok\":true,\"result\":{\"routes\":[{\"Path\":\"reconfigured\"}],\"resources\":[{\"Path\":\"updated-dashboard\",\"Menu\":\"Updated dashboard\"}]}}");
        return reply(out,"{\"ok\":true,\"result\":{\"routes\":[{\"Method\":\" post \",\"Path\":\"/v0/management/plugins/shared/run/\"},{\"Path\":\"fixture-oauth-auth-url\"},{\"Path\":\"status\"},{\"Path\":\"config\"},{\"Path\":\"plugins/fixture/config\"},{\"Path\":\"plugins/shared/details/config\"},{\"Path\":\"plugins/shared/:invalid\"},{\"Path\":\"legacy\",\"Menu\":\" Legacy <page> \",\"Description\":\" old menu \"},{\"Path\":\"error\"}],\"resources\":[{\"Path\":\"dashboard\",\"Menu\":\"Dashboard\"},{\"Path\":\"binary\"},{\"Path\":\"/plugins/" ID "/legacy-prefix/\"},{\"Path\":\"../escape\"}]}}");
    }
    if(!strcmp(method,"management.handle")){
        char *req=malloc(n+1);if(!req)return 1;memcpy(req,raw,n);req[n]=0;
        if(strstr(req,"/error\"")){free(req);return reply(out,"{\"ok\":false,\"error\":{\"code\":\"fixture_error\",\"message\":\"secret must not escape\"}}");}
        const char *body="eyJ0ZXh0IjoiPHRhZz4mIn0=";
        const char *type="application/json";int status=0;
        char *encoded=NULL;
        if(strstr(req,"/run\"")){encoded=encode(raw,n);body=encoded;status=201;}
        else if(strstr(req,"/binary\"")){body="AAEC/w==";type="application/octet-stream";}
        else if(strstr(req,"/v0/resource/plugins/")){body="PGgxPlJlc291cmNlPC9oMT4=";type="text/html";}
        if(!body){free(req);return 1;}
        size_t size=strlen(body)+512;char *response=malloc(size);if(!response){free(encoded);free(req);return 1;}
        snprintf(response,size,"{\"ok\":true,\"result\":{\"StatusCode\":%d,\"Headers\":{\"Content-Type\":[\"%s\"],\"X-Plugin\":[\"%s\"],\"X-Registers\":[\"%u\"],\"X-Unset\":null,\"Set-Cookie\":[\"first=1\",\"second=2\"]},\"Body\":\"%s\"}}",status,type,ID,registers,body);
        int result=reply(out,response);free(response);free(encoded);free(req);return result;
    }
    if(!strcmp(method,"plugin.quiesce")||!strcmp(method,"plugin.shutdown"))return reply(out,"{\"ok\":true,\"result\":{}}");
    return 1;
}
int cliproxy_plugin_init(const host_api *host,plugin_api *out){if(host->abi_version!=1)return 1;out->abi_version=1;out->call=call;out->free_buffer=release;out->shutdown=shutdown_plugin;return 0;}
