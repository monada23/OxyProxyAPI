#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <pthread.h>
#include <time.h>
#ifndef AUTH_FLAGS
#define AUTH_FLAGS ""
#endif

typedef struct { void *ptr; size_t len; } buffer;
typedef struct { uint32_t abi_version; void *host_ctx; int (*call)(void *,const char *,const uint8_t *,size_t,buffer *); void (*free_buffer)(void *,size_t); } host_api;
typedef struct { uint32_t abi_version; int (*call)(const char *,const uint8_t *,size_t,buffer *); void (*free_buffer)(void *,size_t); void (*shutdown)(void); } plugin_api;
static const host_api *host;
static pthread_mutex_t gate=PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t ready=PTHREAD_COND_INITIALIZER;
static pthread_t thread;
static int running, released, protocol;
static int hold_execution, fail_execution;
static int intercept_enabled, hold_first, first_released;
static int fragment_stream, omit_done;
static int identifier_failure;
static char intercept_body[4096];
static char stream_id[64];
static const char *alphabet="ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
static char *encode(const char *text) {
 size_t len=strlen(text), n=4*((len+2)/3); char *out=malloc(n+1); if(!out) return NULL;
 for(size_t i=0,j=0;i<len;i+=3) {unsigned v=(unsigned char)text[i]<<16; if(i+1<len)v|=(unsigned char)text[i+1]<<8;if(i+2<len)v|=(unsigned char)text[i+2];out[j++]=alphabet[(v>>18)&63];out[j++]=alphabet[(v>>12)&63];out[j++]=i+1<len?alphabet[(v>>6)&63]:'=';out[j++]=i+2<len?alphabet[v&63]:'=';}out[n]=0;return out;
}
static int reply(buffer *out,const char *json) {out->len=strlen(json);out->ptr=malloc(out->len);if(!out->ptr&&out->len)return 1;memcpy(out->ptr,json,out->len);return 0;}
static int emit(const char *method,const char *json) {buffer out={0};int rc=host->call(host->host_ctx,method,(const uint8_t *)json,strlen(json),&out);if(out.ptr)host->free_buffer(out.ptr,out.len);return rc;}
static int log_request(const char *event,const char *request) {size_t n=strlen(request)+strlen(event)+40;char *out=malloc(n);if(!out)return 1;snprintf(out,n,"{\"event\":\"%s\",\"request\":%s}",event,request);int rc=emit("host.log",out);free(out);return rc;}
static int payload(buffer *out,const char *body) {char *encoded=encode(body);if(!encoded)return 1;size_t n=strlen(encoded)+160;char *json=malloc(n);if(!json){free(encoded);return 1;}snprintf(json,n,"{\"ok\":true,\"result\":{\"Payload\":\"%s\",\"Headers\":{\"Content-Type\":[\"application/json\"],\"X-Fixture\":[\"one\",\"two\"]}}}",encoded);int rc=reply(out,json);free(json);free(encoded);return rc;}
static int chunk(const char *body) {char *encoded=encode(body);if(!encoded)return 1;size_t n=strlen(encoded)+128;char *json=malloc(n);if(!json){free(encoded);return 1;}snprintf(json,n,"{\"stream_id\":\"%s\",\"payload\":\"%s\"}",stream_id,encoded);int rc=emit("host.stream.emit",json);free(json);free(encoded);return rc;}
static const char *await_execution(const char *input) {
 pthread_mutex_lock(&gate);int held=hold_execution;pthread_mutex_unlock(&gate);
 if(held) {
  const char *gate_error="{\"ok\":false,\"error\":{\"code\":\"request_scoped\",\"http_status\":500,\"message\":\"fixture execution gate failed or timed out\"}}";
  size_t len=strlen(input);char *wait=malloc(len+32);if(!wait)return gate_error;
  snprintf(wait,len+32,"%.*s,\"timeout_ms\":10}",(int)len-1,input);
  struct timespec deadline;clock_gettime(CLOCK_MONOTONIC,&deadline);deadline.tv_sec+=3;
  if(log_request("gated",input)){free(wait);return gate_error;}
  while(held) {
   buffer out={0};int rc=host->call(host->host_ctx,"host.context.wait",(const uint8_t *)wait,strlen(wait),&out);int canceled=0;
   for(size_t i=0;out.ptr&&i+11<=out.len;i++)if(!memcmp((char *)out.ptr+i,"\"done\":true",11)){canceled=1;break;}
   if(out.ptr)host->free_buffer(out.ptr,out.len);
   if(rc){free(wait);return gate_error;}
   if(canceled){free(wait);log_request("canceled",input);return "{\"ok\":false,\"error\":{\"code\":\"request_scoped\",\"http_status\":499,\"message\":\"native execution canceled before acceptance\"}}";}
   struct timespec now;clock_gettime(CLOCK_MONOTONIC,&now);
   if(now.tv_sec>deadline.tv_sec||(now.tv_sec==deadline.tv_sec&&now.tv_nsec>=deadline.tv_nsec)){free(wait);return gate_error;}
   pthread_mutex_lock(&gate);held=hold_execution;pthread_mutex_unlock(&gate);
  }
  free(wait);
 }
 pthread_mutex_lock(&gate);int failed=fail_execution;pthread_mutex_unlock(&gate);
 return failed?"{\"ok\":false,\"error\":{\"code\":\"stream_truncated\",\"http_status\":502,\"message\":\"gated upstream failed\"}}":NULL;
}
static void *worker(void *unused) {
 (void)unused;
 if(chunk(""))return NULL;
 pthread_mutex_lock(&gate);while(hold_first&&!first_released)pthread_cond_wait(&ready,&gate);pthread_mutex_unlock(&gate);
 const char *first=protocol==1?"{\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"first\"}]}}]}":protocol==2?"event: content.delta\ndata: {\"event_type\":\"content.delta\",\"delta\":\"first\"}\n\n":protocol==3?"event: message_start\ndata: {\"type\":\"message_start\"}\n\n":"data: {\"id\":\"chat-fixed\",\"created\":123,\"model\":\"public\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"first\"},\"finish_reason\":null}]}\n\n";
 if(fragment_stream && protocol==0) {
  if(chunk("da") || chunk("ta: {\"id\":\"chat-fragmented\",\"choices\":[{\"index\":0,\"delta\":{\"content\":") || chunk("\"first\"}}]}\r\n\r") || chunk("\n: keepalive\n\n"))return NULL;
 } else if(chunk(first))return NULL;
 pthread_mutex_lock(&gate);while(!released)pthread_cond_wait(&ready,&gate);pthread_mutex_unlock(&gate);
 const char *last=protocol==1?"{\"candidates\":[{\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"promptTokenCount\":1,\"candidatesTokenCount\":1,\"totalTokenCount\":2}}":protocol==2?"event: interaction.complete\ndata: {\"event_type\":\"interaction.complete\",\"status\":\"completed\"}\n\n":protocol==3?"event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n":"data: {\"id\":\"chat-fixed\",\"created\":123,\"model\":\"public\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":1,\"total_tokens\":2}}\n\ndata: [DONE]\n\n";
 if(fragment_stream && protocol==0 && omit_done) {
  char tail[1024];snprintf(tail,sizeof(tail),"%s",last);char *done=strstr(tail,"data: [DONE]");if(done)*done=0;chunk(tail);
 } else {
  chunk(last);
  if(fragment_stream && protocol==0)chunk("data: {\"choices\":[{\"delta\":{\"content\":\"post-done\"}}]}\n\n");
 }
 char json[128];snprintf(json,sizeof(json),"{\"stream_id\":\"%s\"}",stream_id);emit("host.stream.close",json);return NULL;
}
static void finish(void) {pthread_mutex_lock(&gate);released=1;first_released=1;pthread_cond_broadcast(&ready);pthread_mutex_unlock(&gate);if(running){pthread_join(thread,NULL);running=0;}}
static int call(const char *method,const uint8_t *bytes,size_t len,buffer *out) {
 char *input=malloc(len+1);if(!input)return 1;memcpy(input,bytes,len);input[len]=0;int rc=0;
 if(!strcmp(method,"plugin.register"))rc=reply(out,"{\"ok\":true,\"result\":{\"schema_version\":11,\"metadata\":{\"name\":\"public-text\",\"version\":\"fixture\",\"author\":\"fixture\",\"GitHubRepository\":\"https://example.invalid/fixture\"},\"capabilities\":{\"executor\":true,\"executor_input_formats\":[\"openai\",\"claude\",\"gemini\",\"interactions\",\"openai-decisions\"],\"executor_output_formats\":[\"openai\",\"claude\",\"gemini\",\"interactions\",\"openai-decisions\"],\"frontend_auth_provider\":true," AUTH_FLAGS "\"request_interceptor\":true,\"response_interceptor\":true,\"request_lifecycle_plugin\":true,\"response_stream_interceptor\":true}}}");
 else if(!strcmp(method,"plugin.reconfigure"))rc=reply(out,"{\"ok\":false,\"error\":{\"code\":\"rejected\",\"message\":\"config rejected\"}}");
 else if(!strcmp(method,"plugin.shutdown")){finish();rc=reply(out,"{\"ok\":true,\"result\":null}");}
 else if(!strcmp(method,"executor.identifier"))rc=reply(out,"{\"ok\":true,\"result\":{\"identifier\":\"fixture\"}}");
 else if(!strcmp(method,"frontend_auth.identifier"))rc=reply(out,identifier_failure==1?"{\"ok\":true,\"result\":{\"identifier\":\"\"}}":identifier_failure==2?"{\"ok\":false,\"error\":{\"code\":\"failed\",\"message\":\"identifier unavailable\"}}":identifier_failure==3?"{\"ok\":true,\"result\":{\"identifier\":\"current\"}}":"{\"ok\":true,\"result\":{\"identifier\":\"public-text\"}}");
 else if(!strcmp(method,"fixture.identifier_failure")){identifier_failure=strstr(input,"empty")?1:strstr(input,"current")?3:2;rc=reply(out,"{\"ok\":true,\"result\":null}");}
 else if(!strcmp(method,"frontend_auth.authenticate")){rc=log_request("frontend",input);if(!rc)rc=reply(out,strstr(input,"front-secret")?"{\"ok\":true,\"result\":{\"Authenticated\":true,\"Principal\":\"frontend-user\",\"Metadata\":{\"tenant\":\"fixture-tenant\"}}}":"{\"ok\":true,\"result\":{\"Authenticated\":false}}");}
 else if(!strcmp(method,"request.intercept_before")){rc=log_request("before",input);if(!rc)rc=reply(out,strstr(input,"x-rewrite")?"{\"ok\":true,\"result\":{\"Body\":\"eyJtb2RlbCI6InB1YmxpYyIsIm1lc3NhZ2VzIjpbeyJyb2xlIjoidXNlciIsImNvbnRlbnQiOiJtb2RpZmllZCJ9XX0=\"}}":"{\"ok\":true,\"result\":{}}");}
 else if(!strcmp(method,"request.intercept_after")){rc=log_request("after",input);if(!rc)rc=reply(out,"{\"ok\":true,\"result\":{}}");}
 else if(!strcmp(method,"response.intercept_after")){
  if(strstr(input,"\"Kind\":\"execution\"") && strstr(input,"\"RequestedModel\":\"wire-model\"")){
   rc=log_request("wire_after",input);
   if(!rc)rc=reply(out,"{\"ok\":true,\"result\":{\"Body\":\"eyJpZCI6IndpcmUiLCJtb2RlbCI6IndpcmUtbW9kZWwiLCJjaG9pY2VzIjpbeyJpbmRleCI6MCwibWVzc2FnZSI6eyJjb250ZW50Ijoid2lyZS1pbnRlcmNlcHRlZCJ9LCJmaW5pc2hfcmVhc29uIjoic3RvcCJ9XSwidXNhZ2UiOnsicHJvbXB0X3Rva2VucyI6MSwiY29tcGxldGlvbl90b2tlbnMiOjEsInRvdGFsX3Rva2VucyI6Mn19\",\"Headers\":{\"X-Plugin-Result\":[\"first\",\"second\"]}}}");
  }
  else{if(strstr(input,"\"Kind\":\"model_list\""))rc=log_request("models",input);if(!rc)rc=reply(out,"{\"ok\":true,\"result\":{}}");}
 }
 else if(!strcmp(method,"request.complete")){rc=log_request("complete",input);if(!rc)rc=reply(out,"{\"ok\":true,\"result\":null}");}
 else if(!strcmp(method,"fixture.release")){finish();rc=reply(out,"{\"ok\":true,\"result\":{}}");}
 else if(!strcmp(method,"fixture.fragment")){fragment_stream=1;omit_done=strstr(input,"true")!=NULL;rc=reply(out,"{\"ok\":true,\"result\":{}}");}
 else if(!strcmp(method,"fixture.hold")){pthread_mutex_lock(&gate);hold_execution=1;fail_execution=strstr(input,"true")!=NULL;pthread_mutex_unlock(&gate);rc=reply(out,"{\"ok\":true,\"result\":{}}");}
 else if(!strcmp(method,"fixture.unblock")){pthread_mutex_lock(&gate);hold_execution=0;pthread_cond_broadcast(&ready);pthread_mutex_unlock(&gate);rc=reply(out,"{\"ok\":true,\"result\":{}}");}
 else if(!strcmp(method,"fixture.configure_interception")){
  intercept_enabled=1;hold_first=strstr(input,"\"hold_first\":true")!=NULL;
  const char *body=strstr(input,"\"body\":\"");
  if(body){body+=8;const char *end=strchr(body,'\"');if(!end||(size_t)(end-body)>=sizeof(intercept_body)){free(input);return 1;}memcpy(intercept_body,body,(size_t)(end-body));intercept_body[end-body]=0;}
  rc=reply(out,"{\"ok\":true,\"result\":null}");
 }
 else if(!strcmp(method,"fixture.first")){pthread_mutex_lock(&gate);first_released=1;pthread_cond_broadcast(&ready);pthread_mutex_unlock(&gate);rc=reply(out,"{\"ok\":true,\"result\":null}");}
 else if(!strcmp(method,"response.intercept_stream_chunk")){
  const char *index_field=strstr(input,"\"ChunkIndex\":");long index=index_field?strtol(index_field+13,NULL,10):-2;
  if(index==0 && strstr(input,"\"RequestedModel\":\"wire-model\""))rc=log_request("wire_stream_after",input);
  if(!rc&&intercept_enabled&&index==-1){
   rc=reply(out,"{\"ok\":true,\"result\":{\"Headers\":{\"X-Executor-Hook\":[\"init\"]}}}");
  }else if(!rc&&intercept_enabled&&index==1){
   char json[4608];snprintf(json,sizeof(json),"{\"ok\":true,\"result\":{\"Body\":\"%s\",\"Headers\":{\"X-Chain-Step\":[\"middle\"]}}}",intercept_body);rc=reply(out,json);
  }else if(!rc)rc=reply(out,"{\"ok\":true,\"result\":{}}");
 }
 else if(!strcmp(method,"executor.count_tokens")){rc=log_request("count",input);if(!rc)rc=payload(out,strstr(input,"\"SourceFormat\":\"claude\"")?"{\"input_tokens\":7}":"{\"totalTokens\":7}");}
 else if(!strcmp(method,"executor.execute")) {
  rc=log_request("execute",input);const char *error=rc?NULL:await_execution(input);
  if(!rc && error)rc=reply(out,error);
  else if(!rc) {
   if(strstr(input,"\"SourceFormat\":\"openai-decisions\""))rc=payload(out,"{\"model\":\"public\",\"answers\":[{\"name\":\"urgent\",\"probability\":0.96}]}");
   else if(strstr(input,"\"SourceFormat\":\"gemini\""))rc=payload(out,"{\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"ok\"}]},\"finishReason\":\"STOP\"}]}");
   else if(strstr(input,"\"SourceFormat\":\"interactions\""))rc=payload(out,"{\"id\":\"interaction-fixed\",\"status\":\"completed\"}");
   else if(strstr(input,"\"SourceFormat\":\"claude\""))rc=payload(out,"{\"id\":\"msg-fixed\",\"type\":\"message\",\"role\":\"assistant\",\"content\":[{\"type\":\"text\",\"text\":\"ok\"}],\"stop_reason\":\"end_turn\"}");
   else rc=payload(out,"{\"id\":\"chat-fixed\",\"object\":\"chat.completion\",\"created\":123,\"model\":\"public\",\"choices\":[{\"index\":0,\"message\":{\"role\":\"assistant\",\"content\":\"ok\"},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":1,\"total_tokens\":2}}");
  }
 }
 else if(!strcmp(method,"executor.execute_stream")) {
  const char *error=await_execution(input);if(error){rc=reply(out,error);free(input);return rc;}
  finish();const char *field=strstr(input,"\"stream_id\"");const char *start=field?strchr(field,':'):NULL;start=start?strchr(start,'\"'):NULL;const char *end=start?strchr(start+1,'\"'):NULL;
  if(!start||!end||end-start>=(int)sizeof(stream_id))rc=1;
  else {memcpy(stream_id,start+1,end-start-1);stream_id[end-start-1]=0;protocol=strstr(input,"\"SourceFormat\":\"gemini\"")?1:strstr(input,"\"SourceFormat\":\"interactions\"")?2:strstr(input,"\"SourceFormat\":\"claude\"")?3:0;released=0;first_released=0;rc=log_request("stream",input);if(!rc){running=pthread_create(&thread,NULL,worker,NULL)==0;if(!running)rc=1;else rc=reply(out,"{\"ok\":true,\"result\":{\"headers\":{\"Content-Type\":[\"text/event-stream\"]}}}");}}
 }
 else rc=reply(out,"{\"ok\":false,\"error\":{\"code\":\"unknown_method\",\"message\":\"unknown fixture method\"}}");
 free(input);return rc;
}
static void release(void *ptr,size_t len){(void)len;free(ptr);}
int cliproxy_plugin_init(const host_api *api,plugin_api *out){if(api->abi_version!=1)return 1;host=api;out->abi_version=1;out->call=call;out->free_buffer=release;out->shutdown=finish;return 0;}
