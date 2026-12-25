#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <stdatomic.h>

typedef struct { void *ptr; size_t len; } buffer;
typedef struct { uint32_t abi_version; void *host_ctx; int (*call)(void *,const char *,const uint8_t *,size_t,buffer *); void (*free_buffer)(void *,size_t); } host_api;
typedef struct { uint32_t abi_version; int (*call)(const char *,const uint8_t *,size_t,buffer *); void (*free_buffer)(void *,size_t); void (*shutdown)(void); } plugin_api;
static const host_api *host;
static atomic_uint before_count, after_count, complete_count, c1_count, c2_count, changed;
static atomic_uint succeeded, rejected, failed, canceled;
static int reply(buffer *out,const char *json) {
 out->len=strlen(json); out->ptr=malloc(out->len); if(!out->ptr && out->len) return 1;
 memcpy(out->ptr,json,out->len); return 0;
}
static int callback(const char *json) {
 buffer out={0}; int rc=host->call(host->host_ctx,"host.log",(const uint8_t *)json,strlen(json),&out);
 if(out.ptr) host->free_buffer(out.ptr,out.len); return rc;
}
static void release(void *ptr,size_t len) { (void)len; free(ptr); }
static void shutdown_plugin(void) {}
static int call(const char *method,const uint8_t *bytes,size_t len,buffer *out) {
 char *input=malloc(len+1); if(!input) return 1; memcpy(input,bytes,len); input[len]=0;
 int first=strstr(input,"\"selected_auth_id\":\"c1\"") || strstr(input,"\"AuthID\":\"c1\"");
 int rc=0;
 if(!strcmp(method,"plugin.register")) rc=reply(out,"{\"ok\":true,\"result\":{\"schema_version\":11,\"metadata\":{\"name\":\"coordinator-contract\",\"version\":\"fixture\",\"author\":\"fixture\",\"githubrepository\":\"https://example.invalid/fixture\"},\"capabilities\":{\"executor\":true,\"executor_input_formats\":[\"openai\",\"codex\"],\"executor_output_formats\":[\"openai\",\"codex\"],\"request_interceptor\":true,\"request_lifecycle_plugin\":true}}}");
 else if(!strcmp(method,"request.intercept_before")) { atomic_fetch_add(&before_count,1); rc=reply(out,"{\"ok\":true,\"result\":{}}"); }
 else if(!strcmp(method,"request.intercept_after")) {
  atomic_fetch_add(&after_count,1);
  if(strstr(input,"policy-change") && atomic_exchange(&changed,1)==0) rc=callback("{\"event\":\"policy\"}");
  if(!rc) {
   if(strstr(input,"reject-request")) rc=reply(out,"{\"ok\":true,\"result\":{\"Terminate\":true,\"TerminateScope\":\"unknown\",\"ResponseBody\":\"cmVqZWN0ZWQ=\"}}");
   else if(strstr(input,"reject-all") || (strstr(input,"reject-first") && first)) rc=reply(out,first ? "{\"ok\":true,\"result\":{\"Terminate\":true,\"TerminateScope\":\"credential\",\"ResponseBody\":\"YzEgcmVmdXNlZA==\"}}" : "{\"ok\":true,\"result\":{\"Terminate\":true,\"TerminateScope\":\"credential\",\"ResponseBody\":\"YzIgcmVmdXNlZA==\"}}");
   else if (strstr(input, "selected-after-auth") && first) {
     rc = callback("{\"event\":\"selected-after\"}");
     if (!rc)
       rc =
           reply(out, strstr(input, "selected-clear")
                          ? "{\"ok\":true,\"result\":{\"Body\":\"e30=\"}}"
                      : strstr(input, "selected-header")
                          ? "{\"ok\":true,\"result\":{\"Headers\":{\"x-session-"
                            "id\":[\"after-auth\"],\"x-parent-session-id\":["
                            "\"after-auth-parent\"]}}}"
                          : "{\"ok\":true,\"result\":{\"Body\":"
                            "\"eyJzZXNzaW9uX2lkIjoiYWZ0ZXItYXV0aCIsInBhcmVudF9z"
                            "ZXNzaW9uX2lkIjoiYWZ0ZXItYXV0aC1wYXJlbnQifQ==\"}}");
   } else if (strstr(input, "selected-metadata")) {
     if (!strstr(input, "canonical_session_id"))
       rc = 1;
     else {
       rc = callback("{\"event\":\"selected-after\"}");
       if (!rc)
         rc = reply(out, "{\"ok\":true,\"result\":{\"Headers\":{\"x-selected-"
                         "mutated\":[\"true\"]}}}");
     }
   } else
     rc = reply(out, "{\"ok\":true,\"result\":{}}");
  }
 }
 else if(!strcmp(method,"request.complete")) {
  atomic_fetch_add(&complete_count,1);
  if(strstr(input,"\"Outcome\":\"succeeded\"")) atomic_fetch_add(&succeeded,1);
  if(strstr(input,"\"Outcome\":\"rejected\"")) atomic_fetch_add(&rejected,1);
  if(strstr(input,"\"Outcome\":\"failed\"")) atomic_fetch_add(&failed,1);
  if(strstr(input,"\"Outcome\":\"canceled\"")) atomic_fetch_add(&canceled,1);
  rc=callback("{\"event\":\"complete\"}"); if(!rc) rc=reply(out,"{\"ok\":true,\"result\":null}");
 }
 else if(!strcmp(method,"executor.execute") || !strcmp(method,"executor.count_tokens")) {
  atomic_fetch_add(first ? &c1_count : &c2_count,1);
  if(first && !strcmp(method,"executor.count_tokens") && strstr(input,"count-capability")) {
   const char *error="{\"code\":\"not_implemented\",\"message\":\"optional endpoint\",\"http_status\":501}";
   if(strstr(input,"implicit")) error="{\"code\":\" COUNT-TOKENS UNSUPPORTED \",\"message\":\"optional endpoint\"}";
   else if(strstr(input,"endpoint-404")) error="{\"code\":\"not_found\",\"message\":\"Cannot POST /v1/messages/count_tokens\",\"http_status\":404}";
   else if(strstr(input,"model-404")) error="{\"code\":\"model_not_found\",\"message\":\"model unavailable\",\"http_status\":404}";
   else if(strstr(input,"credential-501")) error="{\"code\":\"not_implemented\",\"credential_scoped\":true,\"message\":\"credential unavailable\",\"http_status\":501}";
   char envelope[512];snprintf(envelope,sizeof(envelope),"{\"ok\":false,\"error\":%s}",error);rc=reply(out,envelope);
  }
  else if(first && strstr(input,"error-first")) rc=reply(out,"{\"ok\":false,\"error\":{\"code\":\"credential_scoped\",\"message\":\"upstream 503\",\"http_status\":503}}");
  else if(first && strstr(input,"model-not-found-first")) rc=reply(out,"{\"ok\":false,\"error\":{\"code\":\"model_not_found\",\"message\":\"model unavailable for c1\",\"http_status\":404}}");
  else if(first && strstr(input,"accepted-error")) rc=reply(out,"{\"ok\":false,\"error\":{\"code\":\"stream_truncated\",\"message\":\"accepted stream ended\",\"http_status\":502}}");
  else { rc=callback("{\"event\":\"execute\"}"); if(!rc) rc=reply(out,first ? "{\"ok\":true,\"result\":{\"Payload\":\"b2s6YzE=\"}}" : "{\"ok\":true,\"result\":{\"Payload\":\"b2s6YzI=\"}}"); }
 }
 else if(!strcmp(method,"executor.http_request")) rc=reply(out, first ? "{\"ok\":true,\"result\":{\"StatusCode\":0,\"Body\":\"aHR0cDpjMQ==\"}}" : "{\"ok\":true,\"result\":{\"Body\":\"aHR0cDpjMg==\"}}");
 else if(!strcmp(method,"fixture.state")) {
  char state[512]; snprintf(state,sizeof(state),"{\"ok\":true,\"result\":{\"before\":%u,\"after\":%u,\"complete\":%u,\"c1\":%u,\"c2\":%u,\"succeeded\":%u,\"rejected\":%u,\"failed\":%u,\"canceled\":%u}}",atomic_load(&before_count),atomic_load(&after_count),atomic_load(&complete_count),atomic_load(&c1_count),atomic_load(&c2_count),atomic_load(&succeeded),atomic_load(&rejected),atomic_load(&failed),atomic_load(&canceled)); rc=reply(out,state);
 }
 else rc=reply(out,"{\"ok\":false,\"error\":{\"code\":\"unknown_method\",\"message\":\"unknown fixture method\"}}");
 free(input); return rc;
}
#if defined(_WIN32)
__declspec(dllexport)
#endif
int cliproxy_plugin_init(const host_api *api,plugin_api *out) {
 if(api->abi_version!=1) return 1; host=api; out->abi_version=1; out->call=call; out->free_buffer=release; out->shutdown=shutdown_plugin; return 0;
}
