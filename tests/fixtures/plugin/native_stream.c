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
 if (response.ptr) host->free_buffer(response.ptr, response.len);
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
 if (!value || !(value = strchr(value,'"'))) { free(text); return 1; }
 ++value; const char *end = strchr(value,'"');
 if (!end || end - value >= (int)sizeof(stream_id)) { free(text); return 1; }
 memcpy(stream_id,value,end-value); stream_id[end-value]=0; free(text);
 running = 1;
#if defined(_WIN32)
 thread = CreateThread(NULL, 0, worker, NULL, 0, NULL);
 if (!thread) { running = 0; return 1; }
#else
 if (pthread_create(&thread,NULL,worker,NULL)) { running = 0; return 1; }
#endif
 const char *json = "{\"ok\":true,\"result\":{\"headers\":{\"Content-Type\":[\"text/event-stream\"]}}}";
 out->len = strlen(json); out->ptr = malloc(out->len); if (!out->ptr) return 1;
 memcpy(out->ptr,json,out->len); return 0;
}
static void release(void *ptr, size_t len) { (void)len; free(ptr); }
EXPORT int cliproxy_plugin_init(const host_api *api, plugin_api *out) {
 host = api; out->abi_version = 1; out->call = call; out->free_buffer = release; out->shutdown = join_worker; return 0;
}
EXPORT void fixture_join(void) { join_worker(); }
