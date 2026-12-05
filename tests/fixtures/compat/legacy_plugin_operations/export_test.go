package management

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"github.com/MoeForge/moego/json"
	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/pluginhost"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/pluginstore"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	"gopkg.in/yaml.v3"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestOxyPluginOperationsExport(t *testing.T) {
	out := os.Getenv("OXY_PLUGIN_FIXTURE_DIR")
	root := t.TempDir()
	plugins := filepath.Join(root, "plugins")
	os.MkdirAll(plugins, 0700)
	ext := pluginhost.PluginExtension(runtime.GOOS)
	binary := filepath.Join(plugins, "fixture-v1.2.0"+ext)
	args := []string{"-shared", "-fPIC"}
	if runtime.GOOS == "darwin" {
		args = []string{"-dynamiclib", "-fPIC"}
	}
	args = append(args, filepath.Join(out, "native.c"), "-o", binary)
	if b, e := exec.Command("cc", args...).CombinedOutput(); e != nil {
		t.Fatalf("%s: %v", b, e)
	}
	configPath := filepath.Join(root, "config.yaml")
	source := fmt.Sprintf("port: 8317\nauth-dir: %q\nplugins:\n  enabled: true\n  dir: %q\n  configs:\n    fixture:\n      enabled: true\n      priority: 7\n      mode: safe\n      unknown:\n        retained: true\n", filepath.Join(root, "auth"), plugins)
	os.WriteFile(configPath, []byte(source), 0600)
	var cfg config.Config
	if e := yaml.Unmarshal([]byte(source), &cfg); e != nil {
		t.Fatal(e)
	}
	manager := coreauth.NewManager(nil, nil, nil)
	auth := &coreauth.Auth{ID: "saved.json", FileName: "saved.json", Provider: "codex", Metadata: map[string]any{"access_token": "native-token", "type": "codex"}}
	manager.Register(context.Background(), auth)
	index := auth.EnsureIndex()
	host := pluginhost.New()
	host.ApplyConfig(context.Background(), &cfg)
	if !host.PluginRegistered("fixture") {
		t.Fatal("native fixture did not register")
	}
	host.RegisterManagementRoutes(context.Background(), nil)
	h := NewHandler(&cfg, configPath, manager)
	h.SetPluginHost(host)
	responses := map[string]any{}
	invoke := func(name, method, path, body string, handler func(*gin.Context)) {
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		c.Request = httptest.NewRequest(method, path, strings.NewReader(body))
		c.Params = gin.Params{{Key: "id", Value: "fixture"}}
		handler(c)
		var value any
		if e := json.Unmarshal(rec.Body.Bytes(), &value); e != nil {
			t.Fatalf("%s %d %s", name, rec.Code, rec.Body.String())
		}
		encoded, _ := json.Marshal(value)
		normalized := strings.ReplaceAll(string(encoded), plugins, "$PLUGINS")
		normalized = strings.ReplaceAll(normalized, index, "$AUTH_INDEX")
		json.Unmarshal([]byte(normalized), &value)
		responses[name] = map[string]any{"status": rec.Code, "body": value}
	}
	invoke("list_v8", "GET", "/v8/management/plugins", "", h.ListPlugins)
	invoke("list_v0", "GET", "/v0/management/plugins", "", h.ListPlugins)
	invoke("config", "GET", "/v8/management/plugins/fixture/config", "", h.GetPluginConfig)
	invoke("providers", "GET", "/v0/management/quota/providers", "", h.GetQuotaProviders)
	body := fmt.Sprintf(`{"auth_index":%q}`, index)
	invoke("quota_get", "GET", "/v0/management/plugins/fixture/quota?auth_index="+index, "", h.GetPluginQuota)
	invoke("quota_fetch", "POST", "/v0/management/plugins/fixture/quota", body, h.FetchPluginQuota)
	invoke("quota_credential", "POST", "/v0/management/quota/fetch", body, h.FetchCredentialQuota)
	invoke("quota_reset", "POST", "/v0/management/plugins/fixture/quota/reset", body, h.ResetPluginQuota)
	invoke("quota_credential_reset", "POST", "/v0/management/quota/reset", body, h.ResetCredentialQuota)
	invoke("patch", "PATCH", "/v0/management/plugins/fixture/config", `{"mode":"fast","unknown":null,"extra":{"x":1}}`, h.PatchPluginConfig)
	invoke("patched_config", "GET", "/v0/management/plugins/fixture/config", "", h.GetPluginConfig)
	invoke("put", "PUT", "/v0/management/plugins/fixture/config", `{"enabled":true,"priority":7,"mode":"safe"}`, h.PutPluginConfig)
	invoke("enabled", "PATCH", "/v0/management/plugins/fixture/enabled", `{"enabled":false}`, h.PatchPluginEnabled)
	data, _ := os.ReadFile(binary)
	var zipBytes bytes.Buffer
	zw := zip.NewWriter(&zipBytes)
	file, _ := zw.Create("fixture" + ext)
	file.Write(data)
	zw.Close()
	hash := fmt.Sprintf("%x", sha256.Sum256(zipBytes.Bytes()))
	var server *httptest.Server
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/artifact.zip" {
			w.Write(zipBytes.Bytes())
			return
		}
		fmt.Fprintf(w, `{"schema_version":2,"plugins":[{"id":"fixture","name":"Fixture","description":"Native fixture","author":"fixture","version":"1.2.0","install":{"type":"direct","artifacts":[{"goos":%q,"goarch":%q,"url":%q,"sha256":%q,"size":%d}]}}]}`, runtime.GOOS, runtime.GOARCH, server.URL+"/artifact.zip", hash, len(zipBytes.Bytes()))
	}))
	defer server.Close()
	h.pluginStoreRegistryURL = server.URL + "/registry.json"
	h.pluginStoreHTTPClient = server.Client()
	h.cfg.Plugins.StoreAuth = []pluginstore.AuthConfig{{Match: server.URL, Type: "none", AllowInsecure: true}}
	invoke("reenabled", "PATCH", "/v0/management/plugins/fixture/enabled", `{"enabled":true}`, h.PatchPluginEnabled)
	host.ApplyConfig(context.Background(), h.cfg)
	invoke("store", "GET", "/v0/management/plugins/store", "", h.ListPluginStore)
	invoke("install", "POST", "/v0/management/plugins/fixture/install?version=v1.2.0", `{"version":"1.2.0"}`, h.InstallPluginFromStore)
	host.ApplyConfig(context.Background(), h.cfg)
	invoke("delete", "DELETE", "/v0/management/plugins/fixture", "", h.DeletePlugin)
	invoke("delete_discovered", "DELETE", "/v0/management/plugins/fixture", "", h.DeletePlugin)
	encoded, _ := json.MarshalIndent(map[string]any{"source_revision": "1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd", "responses": responses}, "", "  ")
	encoded = bytes.ReplaceAll(encoded, []byte(server.URL), []byte("$STORE"))
	os.WriteFile(filepath.Join(out, "oracle.json"), append(encoded, '\n'), 0600)
}
