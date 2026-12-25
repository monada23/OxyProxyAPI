#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <unistd.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
typedef struct { void *ptr; size_t len; } buffer;
typedef struct { uint32_t version; void *context; int (*call)(void *,const char *,const uint8_t *,size_t,buffer *); void (*free_buffer)(void *,size_t); } host_api;
typedef struct { uint32_t version; int (*call)(const char *,const uint8_t *,size_t,buffer *); void (*free_buffer)(void *,size_t); void (*shutdown)(void); } plugin_api;
static void event(const char *value) { const char *path=getenv("PROCESS_FIXTURE_LOG"); if(path) { FILE *f=fopen(path,"a"); if(f) {fprintf(f,"%s\n",value);fclose(f);} } }
static host_api callbacks;
static int accepted;
static int config_contains(const uint8_t *request,size_t size,const char *needle) {
 char json[4096]={0},decoded[3072]={0};if(size>=sizeof(json))return 0;memcpy(json,request,size);
 char *encoded=strstr(json,"\"config_yaml\"");if(!encoded)return 0;encoded=strchr(encoded,':');if(!encoded)return 0;encoded=strchr(encoded+1,'"');if(!encoded)return 0;encoded++;
 unsigned value=0,bits=0;size_t n=0;const char *alphabet="ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
 for(;*encoded&&*encoded!='"'&&n+1<sizeof(decoded);encoded++){const char *p=strchr(alphabet,*encoded);if(!p)break;value=(value<<6)|(unsigned)(p-alphabet);bits+=6;if(bits>=8){bits-=8;decoded[n++]=(char)(value>>bits);}}
 return strstr(decoded,needle)!=NULL;
}
static int callback(const char *method,const char *request,const char *expected) { buffer response={0}; int status=callbacks.call(callbacks.context,method,(const uint8_t*)request,strlen(request),&response); char *text=calloc(response.len+1,1); if(!text)return 0;if(response.ptr)memcpy(text,response.ptr,response.len);int good=!status && strstr(text,expected)!=NULL;free(text);if(response.ptr)callbacks.free_buffer(response.ptr,response.len);return good; }
static void release(void *ptr,size_t size) {(void)size;free(ptr);}
static void shutdown_plugin(void) {if(getenv("PROCESS_FIXTURE_LISTEN_PORT")) {int fd=socket(AF_INET,SOCK_STREAM,0);int reuse=1;setsockopt(fd,SOL_SOCKET,SO_REUSEADDR,&reuse,sizeof(reuse));struct sockaddr_in address={0};address.sin_family=AF_INET;address.sin_addr.s_addr=htonl(INADDR_LOOPBACK);address.sin_port=htons((uint16_t)atoi(getenv("PROCESS_FIXTURE_LISTEN_PORT")));int result=bind(fd,(struct sockaddr*)&address,sizeof(address));close(fd);if(result)event("listener-still-open");}event(accepted ? "shutdown-accepted" : "shutdown");}
static int reply(buffer *out,const char *json) {out->len=strlen(json);out->ptr=malloc(out->len);if(!out->ptr)return 1;memcpy(out->ptr,json,out->len);return 0;}
static int call(const char *method,const uint8_t *request,size_t size,buffer *out) {
 (void)request;(void)size;
 if(!strcmp(method,"plugin.register")) {accepted=config_contains(request,size,"\"accepted\":true");event(accepted ? "register-accepted" : "register");
 const char *env=getenv("PROCESS_FIXTURE_NATIVE_ENV"); if(!env || strcmp(env,"external"))return 1; event("getenv");
 const char *dotenv=getenv("PROCESS_FIXTURE_DOTENV"); if(!dotenv || strcmp(dotenv,"visible"))return 1; event("dotenv");
 if(!callback("host.auth.list","{}","\"files\":[]"))return 1; event("auth");
 if(getenv("PROCESS_FIXTURE_HTTP")) { char request[1024];snprintf(request,sizeof(request),"{\"method\":\"GET\",\"url\":\"%s\"}",getenv("PROCESS_FIXTURE_HTTP"));
 if(!callback("host.http.do",request,"bmF0aXZlLWJvb3RzdHJhcA=="))return 1;event("http");}return reply(out,"{\"ok\":true,\"result\":{\"schema_version\":11,\"metadata\":{\"Name\":\"process-fixture\",\"Version\":\"1\",\"Author\":\"fixture\",\"GitHubRepository\":\"https://example.invalid/fixture\"},\"capabilities\":{\"command_line_plugin\":true}}}");}
 if(!strcmp(method,"plugin.reconfigure")) {event("reconfigure");accepted=config_contains(request,size,"\"accepted\":true");return reply(out,"{\"ok\":true,\"result\":{\"schema_version\":11,\"metadata\":{\"Name\":\"process-fixture\",\"Version\":\"1\",\"Author\":\"fixture\",\"GitHubRepository\":\"https://example.test\"},\"capabilities\":{\"command_line_plugin\":true}}}");}
 if(!strcmp(method,"plugin.quiesce") || !strcmp(method,"plugin.shutdown")) {event(method);return reply(out,"{\"ok\":false,\"error\":{\"code\":\"storage_failure\",\"message\":\"lifecycle RPC must not be called\"}}");}
 if(!strcmp(method,"command_line.register")) {event("flags");return reply(out,"{\"ok\":true,\"result\":{\"Flags\":[{\"Name\":\"native-command\",\"Type\":\"bool\"}]}}");}
 if(!strcmp(method,"command_line.execute")) {event(accepted ? "execute-accepted" : "execute");const char *path=getenv("PROCESS_FIXTURE_REQUEST");if(path) {FILE *file=fopen(path,"wb");if(!file)return 1;size_t written=fwrite(request,1,size,file);fclose(file);if(written!=size)return 1;}if(!callback("host.auth.save","{\"name\":\"native.json\",\"json\":{\"type\":\"claude\",\"access_token\":\"fixture\"}}","native.json"))return 1;event("save");char response[256];snprintf(response,sizeof(response),"{\"ok\":true,\"result\":{\"Stdout\":\"bmF0aXZlAG91dA==\",\"ExitCode\":%d}}",getenv("PROCESS_FIXTURE_EXIT_CODE") ? atoi(getenv("PROCESS_FIXTURE_EXIT_CODE")) : 7);return reply(out,response);}
 event(method);return 1;
}
int cliproxy_plugin_init(const host_api *host,plugin_api *out) {if(host->version!=1)return 1;callbacks=*host;event("init");out->version=1;out->call=call;out->free_buffer=release;out->shutdown=shutdown_plugin;return 0;}
