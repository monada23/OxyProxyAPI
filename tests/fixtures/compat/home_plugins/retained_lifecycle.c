#include <stdint.h>
#include <stdatomic.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#ifndef RESOURCE_PATH
#error RESOURCE_PATH is required
#endif
typedef struct { void *ptr; size_t len; } buffer;
typedef struct { uint32_t abi_version; void *host_ctx; int (*call)(void *,const char *,const uint8_t *,size_t,buffer *); void (*free_buffer)(void *,size_t); } host_api;
typedef struct { uint32_t abi_version; int (*call)(const char *,const uint8_t *,size_t,buffer *); void (*free_buffer)(void *,size_t); void (*shutdown)(void); } plugin_api;
static int gate=-1,resource=-1;
static atomic_uint reconfigures,quiesces,shutdowns,active,overlap;
static unsigned behavior;
static uint8_t *lifecycle_request;
static size_t lifecycle_request_len;
static int reply(buffer *out,const char *json){out->len=strlen(json);out->ptr=malloc(out->len);if(!out->ptr)return 1;memcpy(out->ptr,json,out->len);return 0;}
static void release(void *ptr,size_t len){(void)len;free(ptr);}
static int open_resource(void){
#ifdef NO_RESOURCE
return 0;
#else
if(resource>=0)return 0;resource=open(RESOURCE_PATH,O_WRONLY|O_CREAT|O_EXCL,0600);if(resource<0){atomic_fetch_add(&overlap,1);return 1;}return 0;
#endif
}
static void close_resource(void){if(resource>=0){close(resource);resource=-1;unlink(RESOURCE_PATH);}}
static void stop(void){atomic_fetch_add(&shutdowns,1);close_resource();if(gate>=0){close(gate);gate=-1;}free(lifecycle_request);lifecycle_request=NULL;lifecycle_request_len=0;}
static int registration(buffer *out){return reply(out,"{\"ok\":true,\"result\":{\"schema_version\":11,\"metadata\":{\"Name\":\"Retained lifecycle\",\"Version\":\"1.0.0\",\"Author\":\"fixture\",\"GitHubRepository\":\"https://example.test/retained\"},\"capabilities\":{\"management_api\":true"
#ifdef FAIL_INITIALIZE
",\"executor\":true"
#endif
#ifdef USAGE_PLUGIN
",\"usage_plugin\":true"
#endif
"}}}");}
static int call(const char *method,const uint8_t *request,size_t len,buffer *out){
 if(!strcmp(method,"fixture.lifecycle_request")){out->len=lifecycle_request_len;out->ptr=malloc(out->len);if(!out->ptr)return 1;memcpy(out->ptr,lifecycle_request,out->len);return 0;}
 if(!strcmp(method,"plugin.register")||!strcmp(method,"plugin.reconfigure")){uint8_t *copy=malloc(len);if(!copy)return 1;memcpy(copy,request,len);free(lifecycle_request);lifecycle_request=copy;lifecycle_request_len=len;}
 if(!strcmp(method,"fixture.gate")){int fd;if(len!=sizeof(fd))return 1;memcpy(&fd,request,sizeof(fd));gate=dup(fd);return gate<0;}
 if(!strcmp(method,"fixture.counts")){unsigned counts[]={atomic_load(&reconfigures),atomic_load(&quiesces),atomic_load(&shutdowns),atomic_load(&active),atomic_load(&overlap)};out->len=sizeof(counts);out->ptr=malloc(out->len);if(!out->ptr)return 1;memcpy(out->ptr,counts,out->len);return 0;}
 if(!strcmp(method,"fixture.behavior")){if(len!=sizeof(behavior))return 1;memcpy(&behavior,request,len);return 0;}
 if(!strcmp(method,"plugin.register")){if(open_resource())return reply(out,"{\"ok\":false,\"error\":{\"code\":\"resource_overlap\",\"message\":\"old instance is still open\"}}");
#ifdef FAIL_REGISTER
return reply(out,"{\"ok\":false,\"error\":{\"code\":\"register_failed\",\"message\":\"registration rejected\"}}");
#else
return registration(out);
#endif
}
#ifdef FAIL_INITIALIZE
 if(!strcmp(method,"executor.identifier"))return reply(out,"{\"ok\":false,\"error\":{\"code\":\"initialize_failed\",\"message\":\"executor unavailable\"}}");
#endif
 if(!strcmp(method,"plugin.reconfigure")){unsigned count=atomic_fetch_add(&reconfigures,1)+1;if(atomic_fetch_add(&active,1))atomic_fetch_add(&overlap,1);if(open_resource()){atomic_fetch_sub(&active,1);return 1;}if(gate>=0){char signal='B',release;write(gate,&signal,1);read(gate,&release,1);}atomic_fetch_sub(&active,1);if(behavior&2)return reply(out,"{\"ok\":false,\"error\":{\"code\":\"rollback_failed\",\"message\":\"recovery rejected\"}}");if(behavior&4)return registration(out);if(count==1)return reply(out,"{\"ok\":true,\"result\":{\"schema_version\":999}}");if(count==2)return reply(out,"{\"ok\":false,\"error\":{\"code\":\"rollback_failed\",\"message\":\"resource reopened\"}}");return registration(out);}
 if(!strcmp(method,"plugin.quiesce")){if(atomic_load(&active))atomic_fetch_add(&overlap,1);atomic_fetch_add(&quiesces,1);if(behavior&8)return reply(out,"{\"ok\":false,\"error\":{\"code\":\"unknown_method\"}}");close_resource();if(behavior&1)return reply(out,"{\"ok\":false,\"error\":{\"code\":\"quiesce_failed\",\"message\":\"resource may be stopped\"}}");return reply(out,"{\"ok\":true,\"result\":{}}");}
 if(!strcmp(method,"management.register"))return reply(out,"{\"ok\":true,\"result\":{\"routes\":[{\"Path\":\"retained-state\"}]}}");
 return reply(out,"{\"ok\":true,\"result\":{}}");
}
int cliproxy_plugin_init(const host_api *host,plugin_api *out){if(host->abi_version!=1)return 1;*out=(plugin_api){1,call,release,stop};return 0;}
