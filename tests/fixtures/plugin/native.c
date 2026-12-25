#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <stdatomic.h>
int fixture_late_callback(void);

typedef struct { void *ptr; size_t len; } buffer;
typedef struct {
 uint32_t abi_version; void *host_ctx;
 int (*call)(void *, const char *, const uint8_t *, size_t, buffer *);
 void (*free_buffer)(void *, size_t);
} host_api;
typedef struct {
 uint32_t abi_version;
 int (*call)(const char *, const uint8_t *, size_t, buffer *);
 void (*free_buffer)(void *, size_t);
 void (*shutdown)(void);
} plugin_api;
static const host_api *host;
static atomic_uint freed;
static int stopped;
static atomic_uint completed;
static unsigned stream_schema = 11;
static int stream_role;
static int capture_mode;
static atomic_uint thinking_identifiers;
static int reply(buffer *out, const void *bytes, size_t len) {
 out->ptr = malloc(len); if (!out->ptr && len) return 1;
 memcpy(out->ptr, bytes, len); out->len = len; return 0;
}
static int text(buffer *out, const char *json) { return reply(out, json, strlen(json)); }
static int has_text(const uint8_t *request, size_t len, const char *needle) {
 char *input = malloc(len + 1); if (!input) return 0;
 memcpy(input, request, len); input[len] = 0;
 int found = strstr(input, needle) != NULL; free(input); return found;
}
static int valid_transform(const uint8_t *request, size_t len, int response, const char *from, const char *to) {
 if (has_text(request,len,"\"host_callback_id\"") ||
     !has_text(request,len,from) || !has_text(request,len,to) ||
     !has_text(request,len,"\"Model\":\"model\"") ||
     !has_text(request,len,"\"Stream\":true") ||
     !has_text(request,len,"\"Body\":\"aW5wdXQ=\"")) return 0;
 return !response || (has_text(request,len,"\"OriginalRequest\":\"b3JpZ2luYWw=\"") &&
     has_text(request,len,"\"TranslatedRequest\":\"dHJhbnNsYXRlZA==\""));
}
static void release(void *ptr, size_t len) { (void)len; atomic_fetch_add(&freed,1); free(ptr); }
static void shutdown_plugin(void) { stopped = 1; }
static int observe(const uint8_t *request, size_t len) {
 buffer response = {0};
 int rc = host->call(host->host_ctx,"host.log",request,len,&response);
 if (response.ptr) host->free_buffer(response.ptr,response.len);
 return rc;
}
static int call(const char *method, const uint8_t *request, size_t len, buffer *out) {
 if (!strcmp(method,"fixture.configure_stream")) {
  char *input = malloc(len+1); if (!input) return 1;
  memcpy(input,request,len); input[len]=0;
  char *schema = strstr(input,"\"schema\":");
  char *role = strstr(input,"\"role\":");
  char *capture = strstr(input,"\"capture\":");
  if (schema) stream_schema = (unsigned)strtoul(schema+9,NULL,10);
  if (role) stream_role = (int)strtol(role+7,NULL,10);
  if (capture) capture_mode = (int)strtol(capture+10,NULL,10);
  free(input); return text(out,"{\"ok\":true,\"result\":null}");
 }
 if (!strcmp(method,"plugin.register")) {
  if (capture_mode == 11) return text(out,"{\"ok\":true,\"result\":{\"schema_version\":11,\"metadata\":{\"name\":\"native-fixture\",\"version\":\"fixture\",\"author\":\"fixture\",\"githubrepository\":\"https://example.invalid/fixture\"},\"capabilities\":{\"frontend_auth_provider\":true,\"response_interceptor\":true,\"request_lifecycle_plugin\":true}}}");
  if (capture_mode == 10) return text(out,"{\"ok\":true,\"result\":{\"schema_version\":11,\"metadata\":{\"name\":\"native-fixture\",\"version\":\"fixture\",\"author\":\"fixture\",\"githubrepository\":\"https://example.invalid/fixture\"},\"capabilities\":{\"request_interceptor\":true,\"response_stream_interceptor\":true}}}");
  char json[1024];
  snprintf(json,sizeof(json),"{\"ok\":true,\"result\":{\"schema_version\":%u,\"metadata\":{\"name\":\"native-fixture\",\"version\":\"fixture\",\"author\":\"fixture\",\"githubrepository\":\"https://example.invalid/fixture\"},\"capabilities\":{\"executor\":true,\"executor_input_formats\":[\"openai\"],\"executor_output_formats\":[\"openai\"],\"request_interceptor\":true,\"request_body_patcher_before\":true,\"request_body_patcher_after\":%s,\"request_interceptor_omit_body_before\":true,\"request_lifecycle_plugin\":true,\"request_normalizer\":true,\"request_translator\":true,\"response_before_translator\":true,\"response_translator\":true,\"response_after_translator\":true,\"response_stream_interceptor\":true,\"thinking_applier\":%s}}}",stream_schema,(capture_mode == 8 || capture_mode == 9) ? "true" : "false",capture_mode == 12 ? "true" : "false");
  return text(out,json);
 }
 if (!strcmp(method,"frontend_auth.identifier")) return text(out,"{\"ok\":true,\"result\":{\"identifier\":\"catalog-auth\"}}");
 if (!strcmp(method,"frontend_auth.authenticate")) return text(out,"{\"ok\":true,\"result\":{\"Authenticated\":true,\"Principal\":\"catalog-principal\",\"Metadata\":{\"source\":\"query-key\",\"team\":\"alpha\"}}}");
 if (!strcmp(method,"response.intercept_after")) {
  if (observe(request,len)) return 1;
  return text(out,"{\"ok\":true,\"result\":{}}");
 }
 if (!strcmp(method,"response.intercept_stream_chunk")) {
  if (observe(request,len)) return 1;
  if (stream_role == 5) {
   if (has_text(request,len,"\"ChunkIndex\":-1")) return text(out,"{\"ok\":true,\"result\":{\"Headers\":{\"X-Recovered\":[\"plugin\"]}}}");
   return text(out,"{\"ok\":true,\"result\":{\"Body\":\"ZGF0YTogcGx1Z2luLXJlY292ZXJlZAoK\"}}");
  }
  if (stream_role == 3) return text(out,"{\"ok\":false,\"error\":{\"code\":\"fixture\",\"message\":\"fail open\"}}");
  if (stream_role == 4) return text(out,"{\"ok\":true,\"result\":{\"Body\":\"invalid-base64!\",\"DropChunk\":true}}");
  if (stream_role == 1) {
   if (has_text(request,len,"\"ChunkIndex\":-1")) return text(out,"{\"ok\":true,\"result\":{\"ClearHeaders\":[\"X-Remove\",\"X-List\"],\"Headers\":{\"X-Empty\":[],\"X-Null\":null,\"X-List\":[\"one\",\"two\"]},\"Body\":\"aWdub3JlZA==\",\"DropChunk\":true}}");
   if (has_text(request,len,"\"Body\":\"ZHJvcA==\"")) return text(out,"{\"ok\":true,\"result\":{\"Headers\":{\"X-Dropped\":[\"yes\"]},\"DropChunk\":true}}");
   if (has_text(request,len,"\"Body\":\"Zmlyc3Q=\"")) return text(out,"{\"ok\":true,\"result\":{\"Headers\":{\"X-Step\":[\"one\"]},\"Body\":\"cmV3cml0dGVu\"}}");
  }
  if (stream_role == 2 && has_text(request,len,"\"Body\":\"cmV3cml0dGVu\"")) return text(out,"{\"ok\":true,\"result\":{\"Headers\":{\"X-Step\":[\"two\"]},\"Body\":\"ZmluYWw=\"}}");
  if (stream_role == 0) return text(out,"{\"ok\":true,\"result\":{\"Headers\":null,\"Body\":null,\"ClearHeaders\":null,\"DropChunk\":false}}");
  return text(out,"{\"ok\":true,\"result\":{\"Body\":\"\"}}");
 }
 if (!strcmp(method,"request.normalize")) return (valid_transform(request,len,0,"\"FromFormat\":\"openai\"","\"ToFormat\":\"claude\"") || valid_transform(request,len,0,"\"FromFormat\":\"openai\"","\"ToFormat\":\"openai\"")) ? text(out,"{\"ok\":true,\"result\":{\"Body\":\"b25l\"}}") : text(out,"{\"ok\":false,\"error\":{\"code\":\"invalid_request\",\"message\":\"bad request transform\"}}");
 if (!strcmp(method,"request.translate")) return valid_transform(request,len,0,"\"FromFormat\":\"openai\"","\"ToFormat\":\"claude\"") ? text(out,"{\"ok\":true,\"result\":{\"Body\":\"dHdv\"}}") : text(out,"{\"ok\":false,\"error\":{\"code\":\"invalid_request\",\"message\":\"bad request transform\"}}");
 if (!strcmp(method,"response.normalize_before")) return valid_transform(request,len,1,"\"FromFormat\":\"openai\"","\"ToFormat\":\"claude\"") ? text(out,"{\"ok\":true,\"result\":{\"Body\":\"dGhyZWU=\"}}") : text(out,"{\"ok\":false,\"error\":{\"code\":\"invalid_request\",\"message\":\"bad response transform\"}}");
 if (!strcmp(method,"response.translate")) return valid_transform(request,len,1,"\"FromFormat\":\"openai\"","\"ToFormat\":\"claude\"") ? text(out,"{\"ok\":true,\"result\":{\"Body\":\"Zm91cg==\"}}") : text(out,"{\"ok\":false,\"error\":{\"code\":\"invalid_request\",\"message\":\"bad response transform\"}}");
 if (!strcmp(method,"response.normalize_after")) return valid_transform(request,len,1,"\"FromFormat\":\"openai\"","\"ToFormat\":\"claude\"") ? text(out,"{\"ok\":true,\"result\":{\"Body\":\"Zml2ZQ==\"}}") : text(out,"{\"ok\":false,\"error\":{\"code\":\"invalid_request\",\"message\":\"bad response transform\"}}");
 if (!strcmp(method,"thinking.identifier")) {
  atomic_fetch_add(&thinking_identifiers,1);
  if (stream_role == 7) return text(out,"{\"ok\":true,\"result\":{\"identifier\":\" OPENAI \"}}");
  if (stream_role == 8) return text(out,"{\"ok\":true,\"result\":{\"identifier\":\"custom-target\"}}");
  return text(out,"{\"ok\":true,\"result\":{\"identifier\":\" Fixture-Thinking \"}}");
 }
 if (!strcmp(method,"fixture.thinking_identifiers")) { char json[128]; snprintf(json,sizeof(json),"{\"ok\":true,\"result\":%u}",atomic_load(&thinking_identifiers)); return text(out,json); }
 if (!strcmp(method,"thinking.apply")) {
  if (observe(request,len)) return 1;
  if (capture_mode == 20) return text(out,"{\"ok\":false,\"error\":{\"code\":\"fixture\",\"message\":\"thinking failed\"}}");
  if (capture_mode == 21) return text(out,"{\"ok\":true,\"result\":{\"Body\":\"\"}}");
  if (capture_mode == 22) return text(out,"{\"ok\":true,\"result\":{\"Body\":\"not-base64\"}}");
  return text(out,"{\"ok\":true,\"result\":{\"Body\":\"eyJwbHVnaW5fYXBwbGllZCI6dHJ1ZX0=\"}}");
 }
 if (!strcmp(method,"fixture.host_call")) {
  char *input = malloc(len + 1); if (!input) return 1;
  memcpy(input, request, len); input[len] = 0;
  const char *key = "\"host_method\":\"";
  char *start = strstr(input, key);
  if (!start) { free(input); return text(out,"{\"ok\":false,\"error\":{\"code\":\"fixture\",\"message\":\"host_method missing\"}}"); }
  start += strlen(key); char *end = strchr(start, '"');
  if (!end) { free(input); return 1; }
  int empty = strstr(input,"\"host_empty\":true") != NULL;
  *end = 0;
  buffer response = {0};
  int rc = host->call(host->host_ctx,start,empty ? NULL : request,empty ? 0 : len,&response);
  free(input);
  if (!response.ptr) return rc;
  int result = rc ? rc : reply(out,response.ptr,response.len);
  host->free_buffer(response.ptr,response.len);
  return result;
 }
 if (!strcmp(method,"request.patch_body_before")) return text(out,"{\"ok\":true,\"result\":{\"edits\":[{\"start\":5,\"end\":6,\"replacement\":\"3\"}]}}");
 if (!strcmp(method,"request.patch_body_after")) {
  if (capture_mode == 8) return text(out,"{\"ok\":true,\"result\":{\"edits\":[{\"start\":5,\"end\":6},{\"start\":6,\"end\":6,\"replacement\":\"1\"}]}}");
  if (capture_mode == 9) return text(out,"{\"ok\":true,\"result\":{\"edits\":[{\"start\":5,\"end\":6,\"replacement\":\"1\"}]}}");
  return text(out,"{\"ok\":true,\"result\":{\"edits\":[]}}");
 }
 if (!strcmp(method,"request.intercept_before")) {
  if (capture_mode == 10) return text(out,"{\"ok\":true,\"result\":{}}");
  char *input = malloc(len+1); if (!input) return 1; memcpy(input,request,len); input[len]=0;
  int omitted = strstr(input,"\"Body\":null") != NULL; free(input);
  if (!omitted) return text(out,"{\"ok\":false,\"error\":{\"code\":\"bad_body\",\"message\":\"expected null omitted body\"}}");
  return text(out,"{\"ok\":true,\"result\":{\"path\":\"/changed\",\"ClearHeaders\":[\"X-Remove\"],\"Headers\":{\"X-Chain\":[\"one\",\"two\"]}}}");
 }
 if (!strcmp(method,"request.intercept_after")) {
  if (capture_mode) {
   if (observe(request,len)) return 1;
   if (capture_mode == 10) return text(out,"{\"ok\":true,\"result\":{\"path\":\"/captured\",\"Headers\":{\"X-Captured\":[\"one\",\"two\"]},\"Body\":\"eyJtb2RlbCI6Im0iLCJpbnB1dCI6InJld3JpdHRlbiIsInN0cmVhbSI6dHJ1ZX0=\"}}");
   if (capture_mode == 1) return text(out,"{\"ok\":true,\"result\":{}}");
   if (capture_mode == 5) return text(out,"{\"ok\":true,\"result\":{\"path\":\"/captured\",\"Headers\":{\"X-Captured\":[\"one\",\"two\"]},\"Body\":\"c2FtZQ==\",\"ClearHeaders\":null,\"Terminate\":false,\"TerminateScope\":\"\",\"StatusCode\":0,\"ResponseHeaders\":null,\"ResponseBody\":null}}");
   if (capture_mode == 6) return text(out,"{\"ok\":true,\"result\":{\"edits\":[{\"start\":5,\"end\":6},{\"start\":6,\"end\":6,\"replacement\":\"1\"}]}}");
   if (capture_mode == 7) return text(out,"{\"ok\":true,\"result\":{\"path\":\"/terminated\",\"Headers\":{\"X-Captured\":[\"one\"]},\"Body\":\"cmVwbGFjZWQ=\",\"ClearHeaders\":null,\"Terminate\":true,\"TerminateScope\":\"credential\",\"StatusCode\":409,\"ResponseHeaders\":{\"X-Terminated\":[\"yes\"]},\"ResponseBody\":\"c3RvcA==\"}}");
   if (capture_mode == 8 || capture_mode == 9) return text(out,"{\"ok\":true,\"result\":{}}");
   if (capture_mode == 2) return text(out,"{\"ok\":true,\"result\":{\"Headers\":{\"X-Captured\":[\"one\",\"two\"]},\"ClearHeaders\":[\"X-Remove\"],\"path\":\"/captured\",\"Body\":\"c2FtZQ==\"}}");
   if (capture_mode == 3) return text(out,"{\"ok\":true,\"result\":{\"Body\":\"cmVwbGFjZWQ=\"}}");
   if (capture_mode == 4) return text(out,"{\"ok\":true,\"result\":{\"edits\":[{\"start\":5,\"end\":6,\"replacement\":\"1\"}]}}");
  }
  return text(out,"{\"ok\":true,\"result\":{\"Terminate\":true,\"TerminateScope\":\"credential\",\"StatusCode\":409,\"ResponseBody\":\"c3RvcA==\"}}");
 }
 if (!strcmp(method,"request.complete")) { if (capture_mode == 11 && observe(request,len)) return 1; atomic_fetch_add(&completed,1); return text(out,"{\"ok\":true,\"result\":null}"); }
 if (!strcmp(method,"fixture.completed")) { char json[128]; snprintf(json,sizeof(json),"{\"ok\":true,\"result\":%u}",atomic_load(&completed)); return text(out,json); }
 if (!strcmp(method,"executor.execute")) return reply(out,request,len);
 if (!strcmp(method,"fixture.frees")) { char json[128]; snprintf(json,sizeof(json),"{\"ok\":true,\"result\":%u}",atomic_load(&freed)); return text(out,json); }
 if (!strcmp(method,"fixture.late_address")) { uintptr_t address = (uintptr_t)&fixture_late_callback; return reply(out,&address,sizeof(address)); }
 if (!strcmp(method,"fixture.scoped_wait")) {
  buffer ready = {0};
  int rc = host->call(host->host_ctx,"host.log",request,len,&ready);
  if (ready.ptr) host->free_buffer(ready.ptr,ready.len);
  if (rc) return rc;
  buffer response = {0};
  rc = host->call(host->host_ctx,"host.context.wait",request,len,&response);
  if (rc) return rc;
  int result = reply(out,response.ptr,response.len);
  host->free_buffer(response.ptr,response.len); return result;
 }
 if (!strcmp(method,"fixture.callback")) {
  buffer response = {0};
  int rc = host->call(host->host_ctx,"host.log",request,len,&response);
  if (rc) return rc;
  int result = reply(out,response.ptr,response.len);
  host->free_buffer(response.ptr,response.len); return result;
 }
 if (!strcmp(method,"fixture.stale_log")) {
  const char *stale = "{\"host_callback_id\":\"closed-callback\"}";
  buffer response = {0};
  int rc = host->call(host->host_ctx,"host.log",(const uint8_t *)stale,strlen(stale),&response);
  if (response.ptr) host->free_buffer(response.ptr,response.len);
  return rc ? rc : text(out,"{\"ok\":true,\"result\":{}}");
 }
 if (!strcmp(method,"fixture.structured_error")) return text(out,"{\"ok\":false,\"error\":{\"code\":\"credential_quota\",\"message\":\"limited\",\"http_status\":429,\"retry_after_seconds\":0,\"credential_scoped\":true}}");
 return text(out,"{\"ok\":false,\"error\":{\"code\":\"not_implemented\",\"message\":\"unknown fixture method\",\"http_status\":501}}");
}
#if defined(_WIN32)
__declspec(dllexport)
#endif
int cliproxy_plugin_init(const host_api *api, plugin_api *out) {
 if (api->abi_version != 1) return 1;
 host = api; out->abi_version = 1; out->call = call; out->free_buffer = release; out->shutdown = shutdown_plugin; return 0;
}
#if defined(_WIN32)
__declspec(dllexport)
#endif
int fixture_late_callback(void) {
 if (!stopped) return -1;
 buffer response = {0};
 int rc = host->call(host->host_ctx,"host.log",(const uint8_t *)"{}",2,&response);
 if (response.ptr) host->free_buffer(response.ptr,response.len);
 return rc;
}
