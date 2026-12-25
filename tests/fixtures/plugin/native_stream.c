#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#if defined(_WIN32)
#include <windows.h>
#define EXPORT __declspec(dllexport)
#else
#include <pthread.h>
#define EXPORT
#endif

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
static char stream_id[64];
static int running;
#if defined(_WIN32)
static HANDLE thread;
#else
static pthread_t thread;
#endif
static int emit(const char *method, const char *json) {
 buffer response = {0};
 int rc = host->call(host->host_ctx, method, (const uint8_t *)json, strlen(json), &response);
 static const char failed[] = "{\"ok\":false";
 if (response.ptr) {
  if (response.len >= sizeof(failed)-1 && !memcmp(response.ptr, failed, sizeof(failed)-1)) rc = 1;
  host->free_buffer(response.ptr, response.len);
 }
 return rc;
}
#if defined(_WIN32)
static DWORD WINAPI worker(void *unused) {
#else
static void *worker(void *unused) {
#endif
 (void)unused;
 char json[256];
 for (unsigned i = 0; i != 128; ++i) {
  snprintf(json,sizeof(json),"{\"stream_id\":\"%s\",\"payload\":\"Y2h1bms=\"}",stream_id);
  if (emit("host.stream.emit", json)) break;
 }
 snprintf(json,sizeof(json),"{\"stream_id\":\"%s\"}",stream_id);
 emit("host.stream.close", json);
 return 0;
}
static void join_worker(void) {
 if (!running) return;
#if defined(_WIN32)
 WaitForSingleObject(thread, INFINITE); CloseHandle(thread);
#else
 pthread_join(thread, NULL);
#endif
 running = 0;
}
static int call(const char *method, const uint8_t *request, size_t len, buffer *out) {
 if (!strcmp(method,"fixture.emit") || !strcmp(method,"fixture.close") || !strcmp(method,"fixture.context")) {
  buffer response = {0};
  const char *host_method = !strcmp(method,"fixture.emit") ? "host.stream.emit" : !strcmp(method,"fixture.close") ? "host.stream.close" : "host.context.done";
  int rc = host->call(host->host_ctx, host_method, request, len, &response);
  if (rc) return rc;
  out->len = response.len; out->ptr = malloc(response.len);
  if (!out->ptr) { host->free_buffer(response.ptr,response.len); return 1; }
  memcpy(out->ptr,response.ptr,response.len);
  host->free_buffer(response.ptr,response.len); return 0;
 }
 if (!strcmp(method,"fixture.join")) {
  join_worker(); out->len=2; out->ptr=malloc(2); if (!out->ptr) return 1;
  memcpy(out->ptr,"{}",2); return 0;
 }
 if (strcmp(method,"executor.execute_stream")) return 1;
 if (running || len > 65536) return 1;
 char *text = malloc(len + 1); if (!text) return 1;
 memcpy(text,request,len); text[len] = 0;
 const char *field = strstr(text,"\"stream_id\"");
 if (!field) { free(text); return 1; }
 const char *value = strchr(field,':');
 if (!value || !(value = strchr(value,'\"'))) { free(text); return 1; }
 ++value; const char *end = strchr(value,'\"');
 if (!end || end - value >= (int)sizeof(stream_id)) { free(text); return 1; }
 memcpy(stream_id,value,end-value); stream_id[end-value]=0;
 char callback_id[64];
 field = strstr(text,"\"host_callback_id\"");
 if (!field || !(value = strchr(field,':')) || !(value = strchr(value,'\"'))) { free(text); return 1; }
 ++value; end = strchr(value,'\"');
 if (!end || end - value >= (int)sizeof(callback_id)) { free(text); return 1; }
 memcpy(callback_id,value,end-value); callback_id[end-value]=0;
 int terminal = strstr(text,"terminal-fixture") != NULL;
 int plain_terminal = strstr(text,"plain-terminal-fixture") != NULL;
 int inline_chunks = strstr(text,"inline-fixture") != NULL;
 int inline_error = strstr(text,"inline-error-fixture") != NULL;
 int inline_invalid = strstr(text,"inline-invalid-fixture") != NULL;
 int inline_null = strstr(text,"inline-null-fixture") != NULL;
 int idle = strstr(text,"idle-fixture") != NULL;
 free(text);
 if (idle) {
  char json[256];
  if (emit("fixture.capture","{}")) return 1;
  snprintf(json,sizeof(json),"{\"ok\":true,\"result\":{\"headers\":{\"stream-id\":[\"%s\"],\"callback-id\":[\"%s\"]},\"chunks\":null}}",stream_id,callback_id);
  out->len = strlen(json); out->ptr = malloc(out->len); if (!out->ptr) return 1;
  memcpy(out->ptr,json,out->len); return 0;
 }
 if (inline_error || inline_invalid || inline_null) {
  const char *json = inline_error
   ? "{\"ok\":true,\"result\":{\"chunks\":[{\"Payload\":\"aW5saW5l\",\"Err\":{}}]}}"
   : inline_invalid
    ? "{\"ok\":true,\"result\":{\"chunks\":[{\"Payload\":\"!\",\"Err\":null}]}}"
    : "{\"ok\":true,\"result\":{\"chunks\":[null,{\"payload\":null,\"err\":null}]}}";
  out->len = strlen(json); out->ptr = malloc(out->len); if (!out->ptr) return 1;
  memcpy(out->ptr,json,out->len); return 0;
 }
 if (terminal || plain_terminal || inline_chunks) {
  char callback[256];
  for (unsigned i = 0; i != (terminal || plain_terminal ? 16u : 1u); ++i) {
   snprintf(callback,sizeof(callback),"{\"stream_id\":\"%s\",\"payload\":\"Y2h1bms=\"}",stream_id);
   if (emit("host.stream.emit",callback)) return 1;
  }
  if (plain_terminal) snprintf(callback,sizeof(callback),"{\"stream_id\":\"%s\",\"error\":\" plain failure \"}",stream_id);
  else snprintf(callback,sizeof(callback),"{\"stream_id\":\"%s\",\"error\":\" retry later \",\"error_detail\":{\"code\":\" transient_rate_limit \",\"http_status\":429,\"retry_after_seconds\":3}}",stream_id);
  if (emit("host.stream.close",callback)) return 1;
  const char *json = inline_chunks
   ? "{\"ok\":true,\"result\":{\"chunks\":[{\"Payload\":\"aW5saW5l\",\"Err\":null}]}}"
   : "{\"ok\":true,\"result\":{}}";
  out->len = strlen(json); out->ptr = malloc(out->len); if (!out->ptr) return 1;
  memcpy(out->ptr,json,out->len); return 0;
 }
 running = 1;
#if defined(_WIN32)
 thread = CreateThread(NULL, 0, worker, NULL, 0, NULL);
 if (!thread) { running = 0; return 1; }
#else
 if (pthread_create(&thread,NULL,worker,NULL)) { running = 0; return 1; }
#endif
 char json[256];
 snprintf(json,sizeof(json),"{\"ok\":true,\"result\":{\"headers\":{\"Content-Type\":[\"text/event-stream\"],\"callback-id\":[\"%s\"]}}}",callback_id);
 out->len = strlen(json); out->ptr = malloc(out->len); if (!out->ptr) return 1;
 memcpy(out->ptr,json,out->len); return 0;
}
static void release(void *ptr, size_t len) { (void)len; free(ptr); }
EXPORT int cliproxy_plugin_init(const host_api *api, plugin_api *out) {
 host = api; out->abi_version = 1; out->call = call; out->free_buffer = release; out->shutdown = join_worker; return 0;
}
EXPORT void fixture_join(void) { join_worker(); }
