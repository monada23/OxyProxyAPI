#include <stdint.h>
#include <stdlib.h>
#include <stdio.h>
#include <string.h>
typedef struct { void *ptr; size_t len; } buffer;
typedef struct {uint32_t abi_version;void *host_ctx;int (*call)(void*,const char*,const uint8_t*,size_t,buffer*);void (*free_buffer)(void*,size_t);} host_api;
typedef struct {uint32_t abi_version;int (*call)(const char*,const uint8_t*,size_t,buffer*);void (*free_buffer)(void*,size_t);void (*shutdown)(void);} plugin_api;
static const host_api *host_api_pointer;
static unsigned registrations, reconfigurations, counter, rollback_failures;
static char mode[16]="safe";
static void config_mode(const uint8_t *request,size_t len,char *out){
    char encoded[8192]={0},decoded[6144]={0};const char key[]="\"config_yaml\"";
    for(size_t i=0;i+sizeof(key)-1<len;i++)if(!memcmp(request+i,key,sizeof(key)-1)){
        size_t p=i+sizeof(key)-1;while(p<len&&request[p]!=':')p++;p++;while(p<len&&request[p]!='\"')p++;p++;
        size_t n=0;while(p<len&&request[p]!='\"'&&n+1<sizeof(encoded))encoded[n++]=(char)request[p++];break;
    }
    unsigned value=0,bits=0;size_t n=0;const char *alphabet="ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    for(size_t i=0;encoded[i];i++){const char *p=strchr(alphabet,encoded[i]);if(!p)break;value=(value<<6)|(unsigned)(p-alphabet);bits+=6;if(bits>=8){bits-=8;decoded[n++]=(char)(value>>bits);}}
    strcpy(out,strstr(decoded,"reject")?"reject":strstr(decoded,"bad-metadata")?"bad-metadata":strstr(decoded,"invalid")?"invalid":strstr(decoded,"rollback-fail")?"rollback-fail":strstr(decoded,"quota-only")?"quota-only":strstr(decoded,"fast")?"fast":"safe");
}
static void release(void *ptr,size_t len){(void)len;free(ptr);}
static void shutdown_plugin(void){}
static int reply(buffer *out,const char *json){out->len=strlen(json);out->ptr=malloc(out->len);if(!out->ptr)return 1;memcpy(out->ptr,json,out->len);return 0;}
static void string_field(const uint8_t *request,size_t len,const char *needle,char *out,size_t capacity){
    size_t key_len=strlen(needle);
    for(size_t i=0;i+key_len<len;i++)if(!memcmp(request+i,needle,key_len)){
        size_t p=i+key_len;while(p<len&&request[p]!=':')p++;p++;while(p<len&&request[p]==' ')p++;
        if(p>=len||request[p++]!='\"')return;
        size_t n=0;while(p<len&&request[p]!='\"'&&n+1<capacity)out[n++]=(char)request[p++];return;
    }
}
static char *encode(const uint8_t *s,size_t n){
    const char *alphabet="ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    char *out=malloc((n+2)/3*4+1);if(!out)return NULL;size_t j=0;
    for(size_t i=0;i<n;i+=3){unsigned v=(unsigned)s[i]<<16;if(i+1<n)v|=(unsigned)s[i+1]<<8;if(i+2<n)v|=s[i+2];out[j++]=alphabet[v>>18];out[j++]=alphabet[(v>>12)&63];out[j++]=i+1<n?alphabet[(v>>6)&63]:'=';out[j++]=i+2<n?alphabet[v&63]:'=';}
    out[j]=0;return out;
}
static int host_log(const uint8_t *request,size_t len){
    char id[128]={0},url[256]={0};
    string_field(request,len,"\"host_callback_id\"",id,sizeof(id));
    string_field(request,len,"\"quota_callback_url\"",url,sizeof(url));
    if(url[0]){
        char http[512];int n=snprintf(http,sizeof(http),"{\"url\":\"%s\",\"host_callback_id\":\"%s\"}",url,id);
        buffer response={0};int rc=host_api_pointer->call(host_api_pointer->host_ctx,"host.http.do",(const uint8_t*)http,(size_t)n,&response);
        if(response.ptr)host_api_pointer->free_buffer(response.ptr,response.len);
        if(rc)return rc;
    }
    char body[512];int n=snprintf(body,sizeof(body),"{\"level\":\"info\",\"message\":\"native quota callback\",\"host_callback_id\":\"%s\"}",id);
    buffer response={0};int result=host_api_pointer->call(host_api_pointer->host_ctx,"host.log",(const uint8_t*)body,(size_t)n,&response);
    if(response.ptr)host_api_pointer->free_buffer(response.ptr,response.len);
#ifdef LOG_PATH
    FILE *log=fopen(LOG_PATH,"a");if(log){fprintf(log,"host.log %d\n",result);fclose(log);}
#endif
    return result;
}
static int call(const char *method,const uint8_t *request,size_t len,buffer *out){
#ifdef LOG_PATH
    FILE *log=fopen(LOG_PATH,"a");if(log){fprintf(log,"%s ",method);fwrite(request,1,len,log);fputc('\n',log);fclose(log);}
#endif
    if(!strcmp(method,"fixture.state")){char body[256];snprintf(body,sizeof(body),"{\"ok\":true,\"result\":{\"registers\":%u,\"reconfigures\":%u,\"counter\":%u,\"mode\":\"%s\"}}",registrations,reconfigurations,++counter,mode);return reply(out,body);}
    if(!strcmp(method,"fixture.host_call")){
        char *json=malloc(len+1);if(!json)return 1;memcpy(json,request,len);json[len]=0;
        char *p=strstr(json,"\"host_method\"");if(!p){free(json);return 1;}p=strchr(p,':')+1;while(*p&&*p!='\"')p++;p++;char *end=strchr(p,'\"');if(!end){free(json);return 1;}*end=0;
        buffer response={0};int rc=host_api_pointer->call(host_api_pointer->host_ctx,p,request,len,&response);free(json);
        if(response.ptr){out->len=response.len;out->ptr=malloc(response.len);if(out->ptr)memcpy(out->ptr,response.ptr,response.len);host_api_pointer->free_buffer(response.ptr,response.len);if(!out->ptr)return 1;}return rc;
    }
    if(!strcmp(method,"plugin.register")){registrations++;config_mode(request,len,mode);}
    if(!strcmp(method,"plugin.reconfigure")){
        char next[16];reconfigurations++;config_mode(request,len,next);
        if(!strcmp(next,"reject"))return reply(out,"{\"ok\":false,\"error\":{\"code\":\"rejected\",\"message\":\"config rejected\"}}");
        if(rollback_failures){rollback_failures--;return reply(out,"{\"ok\":false,\"error\":{\"code\":\"rollback_failed\",\"message\":\"rollback rejected\"}}");}
        strcpy(mode,next);
        if(!strcmp(mode,"rollback-fail"))rollback_failures=1;
        if(!strcmp(mode,"invalid")||!strcmp(mode,"rollback-fail"))return reply(out,"{\"ok\":true,\"result\":{\"schema_version\":999}}");
        if(!strcmp(mode,"bad-metadata"))return reply(out,"{\"ok\":true,\"result\":{\"schema_version\":11,\"metadata\":{\"Name\":\"invalid\"},\"capabilities\":{\"management_api\":true}}}");
    }
    if((!strcmp(method,"plugin.register")||!strcmp(method,"plugin.reconfigure"))&&!strcmp(mode,"quota-only"))return reply(out,"{\"ok\":true,\"result\":{\"schema_version\":11,\"metadata\":{\"Name\":\"Quota Fixture\",\"Version\":\"1.2.0\",\"Author\":\"fixture\",\"GitHubRepository\":\"https://github.com/example/fixture\"},\"capabilities\":{\"quota_provider\":true}}}");
    if(!strcmp(method,"plugin.reconfigure")&&!strcmp(mode,"fast"))return reply(out,"{\"ok\":true,\"result\":{\"schema_version\":11,\"metadata\":{\"Name\":\"Reconfigured Fixture\",\"Version\":\"1.2.0\",\"Author\":\"fixture\",\"GitHubRepository\":\"https://github.com/example/fixture\"},\"capabilities\":{\"quota_provider\":true,\"management_api\":true}}}");
    if(!strcmp(method,"plugin.register")||!strcmp(method,"plugin.reconfigure"))return reply(out,"{\"ok\":true,\"result\":{\"schema_version\":11,\"metadata\":{\"Name\":\"Plugin <Fixture>\",\"Version\":\"1.2.0\",\"Author\":\"fixture\",\"GitHubRepository\":\"https://github.com/example/fixture\",\"Logo\":\"logo.svg\",\"ConfigFields\":[{\"Name\":\"mode\",\"Type\":\"enum\",\"Default\":\"<safe>\",\"EnumValues\":[\"safe\",\"fast\"],\"Description\":\"Run mode\"}]},\"capabilities\":{\"quota_provider\":true,\"management_api\":true}}}");
    if(!strcmp(method,"quota.identifier"))return reply(out,!strcmp(mode,"quota-only")?"{\"ok\":true,\"result\":{\"identifier\":\"  FiXtUrE-QuOtA  \"}}":"{\"ok\":true,\"result\":{\"identifier\":\"fixture-quota\"}}");
    if(!strcmp(method,"quota.describe")){char *json=malloc(len+1);if(!json)return 1;memcpy(json,request,len);json[len]=0;int metadata=strstr(json,"\"plugin\"")&&strstr(json,"\"Name\"");free(json);if(!metadata)return reply(out,"{\"ok\":false,\"error\":{\"code\":\"missing_metadata\",\"message\":\"quota description requires plugin metadata\"}}");return reply(out,!strcmp(mode,"quota-only")?"{\"ok\":true,\"result\":{\"supported_providers\":[\"  CoDeX  \"],\"display_name\":\"Native quota\",\"supports_reset\":true}}":"{\"ok\":true,\"result\":{\"supported_providers\":[\"codex\"],\"display_name\":\"Native quota\",\"supports_reset\":true}}");}
    if((!strcmp(method,"quota.fetch")||!strcmp(method,"quota.reset"))&&host_log(request,len))return 1;
    if(!strcmp(method,"quota.fetch"))return reply(out,"{\"ok\":true,\"result\":{\"subscription\":{\"plan\":\"Pro\",\"tier_name\":\"Team\"},\"server_time_offset_ms\":42,\"summary\":[{\"key\":\"balance\",\"label\":\"Balance\",\"value\":12.5,\"format\":\"currency\",\"currency\":\"USD\"}],\"groups\":[{\"display_name\":\"Requests\",\"buckets\":[{\"window\":\"day\",\"remaining_fraction\":0,\"description\":\"exhausted\"},{\"window\":\"week\",\"remaining_fraction\":0.75}]}]}}");
    if(!strcmp(method,"quota.reset"))return reply(out,"{\"ok\":true,\"result\":{\"success\":true,\"message\":\"reset by native\"}}");
    if(!strcmp(method,"management.register"))return reply(out,"{\"ok\":true,\"result\":{\"routes\":[{\"Method\":\" post \",\"Path\":\"/v0/management/plugins/fixture/echo/\"}],\"resources\":[{\"Path\":\"dashboard\",\"Menu\":\"Plugin <Dashboard>\",\"Description\":\"Quota page\"}]}}");
    if(!strcmp(method,"management.handle")){
        char method_name[16]={0};string_field(request,len,"\"Method\"",method_name,sizeof(method_name));
        char *body=encode(request,len);if(!body)return 1;
        size_t size=strlen(body)+256;char *response=malloc(size);if(!response){free(body);return 1;}
        snprintf(response,size,"{\"ok\":true,\"result\":{\"StatusCode\":%d,\"Headers\":{\"Content-Type\":[\"application/json\"],\"X-Plugin\":[\"fixture\"],\"Set-Cookie\":[\"first=1\",\"second=2\"]},\"Body\":\"%s\"}}",!strcmp(method_name,"POST")?201:0,body);
        int result=reply(out,response);free(response);free(body);return result;
    }
    if(!strcmp(method,"plugin.quiesce")||!strcmp(method,"plugin.shutdown"))return reply(out,"{\"ok\":true,\"result\":{}}");
    return 1;
}
int cliproxy_plugin_init(const host_api *host,plugin_api *out){if(host->abi_version!=1)return 1;host_api_pointer=host;out->abi_version=1;out->call=call;out->free_buffer=release;out->shutdown=shutdown_plugin;return 0;}
