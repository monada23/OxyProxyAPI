#include <stdint.h>
#include <stdlib.h>
#include <stdio.h>
#include <string.h>
typedef struct { void *ptr; size_t len; } buffer;
typedef struct {uint32_t abi_version;void *host_ctx;int (*call)(void*,const char*,const uint8_t*,size_t,buffer*);void (*free_buffer)(void*,size_t);} host_api;
typedef struct {uint32_t abi_version;int (*call)(const char*,const uint8_t*,size_t,buffer*);void (*free_buffer)(void*,size_t);void (*shutdown)(void);} plugin_api;
static const host_api *host_api_pointer;
static void release(void *ptr,size_t len){(void)len;free(ptr);}
static void shutdown_plugin(void){}
static int reply(buffer *out,const char *json){out->len=strlen(json);out->ptr=malloc(out->len);if(!out->ptr)return 1;memcpy(out->ptr,json,out->len);return 0;}
static int host_log(const uint8_t *request,size_t len){
    const char needle[]="\"host_callback_id\"";char id[128]={0};
    for(size_t i=0;i+sizeof(needle)-1<len;i++)if(!memcmp(request+i,needle,sizeof(needle)-1)){
        size_t p=i+sizeof(needle)-1;while(p<len&&request[p]!=':')p++;p++;while(p<len&&request[p]!='\"')p++;p++;
        size_t n=0;while(p<len&&request[p]!='\"'&&n+1<sizeof(id))id[n++]=(char)request[p++];break;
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
    if(!strcmp(method,"plugin.register"))return reply(out,"{\"ok\":true,\"result\":{\"schema_version\":11,\"metadata\":{\"Name\":\"Plugin <Fixture>\",\"Version\":\"1.2.0\",\"Author\":\"fixture\",\"GitHubRepository\":\"https://github.com/example/fixture\",\"Logo\":\"logo.svg\",\"ConfigFields\":[{\"Name\":\"mode\",\"Type\":\"enum\",\"Default\":\"<safe>\",\"EnumValues\":[\"safe\",\"fast\"],\"Description\":\"Run mode\"}]},\"capabilities\":{\"quota_provider\":true,\"management_api\":true}}}");
    if(!strcmp(method,"quota.identifier"))return reply(out,"{\"ok\":true,\"result\":{\"identifier\":\"fixture-quota\"}}");
    if(!strcmp(method,"quota.describe"))return reply(out,"{\"ok\":true,\"result\":{\"supported_providers\":[\"codex\"],\"display_name\":\"Native quota\",\"supports_reset\":true}}");
    if((!strcmp(method,"quota.fetch")||!strcmp(method,"quota.reset"))&&host_log(request,len))return 1;
    if(!strcmp(method,"quota.fetch"))return reply(out,"{\"ok\":true,\"result\":{\"subscription\":{\"plan\":\"Pro\",\"tier_name\":\"Team\"},\"server_time_offset_ms\":42,\"summary\":[{\"key\":\"balance\",\"label\":\"Balance\",\"value\":12.5,\"format\":\"currency\",\"currency\":\"USD\"}],\"groups\":[{\"display_name\":\"Requests\",\"buckets\":[{\"window\":\"day\",\"remaining_fraction\":0,\"description\":\"exhausted\"},{\"window\":\"week\",\"remaining_fraction\":0.75}]}]}}");
    if(!strcmp(method,"quota.reset"))return reply(out,"{\"ok\":true,\"result\":{\"success\":true,\"message\":\"reset by native\"}}");
    if(!strcmp(method,"management.register"))return reply(out,"{\"ok\":true,\"result\":{\"resources\":[{\"Path\":\"dashboard\",\"Menu\":\"Plugin <Dashboard>\",\"Description\":\"Quota page\"}]}}");
    if(!strcmp(method,"plugin.quiesce")||!strcmp(method,"plugin.shutdown"))return reply(out,"{\"ok\":true,\"result\":{}}");
    return 1;
}
int cliproxy_plugin_init(const host_api *host,plugin_api *out){if(host->abi_version!=1)return 1;host_api_pointer=host;out->abi_version=1;out->call=call;out->free_buffer=release;out->shutdown=shutdown_plugin;return 0;}
