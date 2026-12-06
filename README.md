# OxyProxyAPI

使用 Rust 实现的多供应商 AI API 代理，为 CLI、编辑器及兼容客户端提供统一的 OpenAI、Claude、Gemini 等接口，功能以 CLIProxyAPI 固定版本为基准。

兼容基线固定为 [CLIProxyAPI `1c0d1cd`](https://github.com/router-for-me/CLIProxyAPI/tree/1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd)。兼容范围包括 HTTP 协议、配置与凭证格式、CLI 及原生插件 ABI；**不是原 Go SDK 的源码级替代品**，运行时不依赖 Go sidecar。

| Provider | 接入方式与范围 |
| --- | --- |
| OpenAI / Codex | Codex OAuth、HTTP / WebSocket、Responses |
| Anthropic / Claude | Claude OAuth、API Key、Messages 与工具调用 |
| Gemini / Vertex AI / AI Studio | Gemini、Interactions、Vertex 服务账号及 AI Studio 接入 |
| Antigravity | 账号认证、模型路由与协议转换 |
| Kimi | Kimi / Kimi.ai 账号及兼容接入 |
| xAI | Grok 账号、HTTP / WebSocket 与媒体接口 |
| GitHub Copilot | 设备登录、Copilot 与 fusion 路由 |
| Devin | 账号登录与模型接入 |
| Meta | Meta / Muse Code 账号及 API Key |
| OpenAI-compatible | 自定义上游地址、API Key 与模型别名 |
| Plugins | 原生插件动态注册的供应商与扩展能力 |

具体模型、媒体能力和权限取决于供应商、账号及配置；表中接入能力不表示每个账号都支持所有模型或协议。

## Overview

- 提供 OpenAI Chat / Responses、Claude Messages、Gemini / Interactions 等接口；支持相应供应商的流式输出、WebSocket、工具调用及多模态请求。
- 保留图片、音频、视频、realtime / live、tunnel 等接口；不同协议的媒体能力按原有路由处理。
- 多凭证调度支持 round-robin、weighted、fill-first，以及优先级、会话亲和、重试与 cooldown。
- 兼容 legacy / v8 YAML、现有凭证文件、`/v0/management` 与 `/v8/management`；管理界面使用 CPA 官方 Management Center。
- 支持原生插件 **ABI 1 / RPC schema 11**、CLI 登录、TUI 与局域网发现。
- 保留本地、Git、S3、PostgreSQL 配置与凭证后端，以及 Home 控制平面模式。
- 保留供应商配置分组、上游凭证 quota / usage 与 cooldown、插件 quota API 和用量发布；接入 Home 时，由 Home Server 按 CPA 协议协调配额、调度及并发释放。

## Getting Started

### 1. 从源码构建

需要 Rust **1.98.0**（由 [rust-toolchain.toml](rust-toolchain.toml) 固定）、C/C++ 编译器、CMake、Perl、libclang 及对应平台 SDK。构建包含 vendored BoringSSL 等原生依赖，首次编译需要较长时间及足够磁盘空间。

```sh
git clone https://github.com/monada23/OxyProxyAPI.git
cd OxyProxyAPI
cargo build --locked --release
```

稳定 tag（`vMAJOR.MINOR.PATCH`）会触发 GitHub Actions 发布 Linux x86_64 与 macOS arm64 归档及校验和；其他平台请从源码构建。发行包可从 [GitHub Releases](https://github.com/monada23/OxyProxyAPI/releases) 获取。

### 2. 创建本地配置

在项目目录创建 `config.yaml`。**启动前将两处 `REPLACE_WITH_…` 替换为不同的高强度随机密钥**；示例不包含真实凭证。

```yaml
host: "127.0.0.1"
port: 8317
auth-dir: "./.oxyproxy-auth"
api-keys:
  - "REPLACE_WITH_RANDOM_CLIENT_KEY"
remote-management:
  allow-remote: false
  secret-key: "REPLACE_WITH_RANDOM_MANAGEMENT_PASSWORD"
  disable-control-panel: false
  disable-auto-update-panel: false
```

限制配置文件和凭证目录权限，然后启动：

```sh
mkdir -p .oxyproxy-auth
chmod 700 .oxyproxy-auth
chmod 600 config.yaml
./target/release/oxyproxy-api -config config.yaml -local-model
```

`-local-model` 选择内置模型目录（显式配置的目录源仍有优先权），不是启动本地推理模型。请使用专用工作目录；已有 `HOME_JWT`、远端存储等环境变量会影响运行模式，不应混用其他实例的环境。

另开终端，将下面的 Key 改为配置中的下游 Key：

```sh
curl http://127.0.0.1:8317/healthz
curl http://127.0.0.1:8317/v1/models \
  -H 'Authorization: Bearer REPLACE_WITH_RANDOM_CLIENT_KEY'
```

健康检查成功不代表已有可用上游。空配置没有供应商凭证，模型列表与调用能力取决于下一步的接入配置。

### 3. 添加上游凭证

打开 **http://127.0.0.1:8317/management.html**，使用配置中的管理密码登录，通过 CPA 官方管理界面上传凭证、配置供应商或完成 OAuth 登录，并查看凭证、模型与用量信息。

管理 HTML 默认从 [CPA 官方 Management Center](https://github.com/router-for-me/Cli-Proxy-API-Management-Center/releases/latest) 的发布下载，并未嵌入二进制。显式配置的 `management.panel-github-repository`（兼容旧版 `remote-management.panel-github-repository`）继续优先，留空则使用官方源。发布查询或下载失败时保留已有本地页面；仅在本地页面缺失时尝试 [官方托管页面](https://cpamc.router-for.me/)。发布提供的 SHA-256 digest 会被校验，不匹配时停止更新且不使用 fallback。离线部署可预先放置 `static/management.html`，并将 `disable-auto-update-panel` 设为 `true`。管理密码与下游 Key 用途不同，请勿互换。

也可以先停止服务，再使用相同配置执行登录命令，完成后重新启动：

```sh
./target/release/oxyproxy-api -config config.yaml -codex-login
# 或使用设备码登录
./target/release/oxyproxy-api -config config.yaml -codex-device-login
./target/release/oxyproxy-api -help
```

对于 OpenAI-compatible 上游，可将以下内容追加到配置。把地址、上游密钥与模型名称替换为供应商实际值；`example.invalid` 仅为不可用的示例地址。

```yaml
openai-compatibility:
  - name: "my-upstream"
    base-url: "https://example.invalid/v1"
    api-key-entries:
      - api-key: "REPLACE_WITH_UPSTREAM_API_KEY"
    models:
      - name: "REPLACE_WITH_UPSTREAM_MODEL_ID"
        alias: "my-model"
```

此示例将真实上游模型映射为 `my-model`。配置并确认凭证可用后，才执行请求；OAuth 用户请改用 `/v1/models` 实际返回的模型 ID：

```sh
curl http://127.0.0.1:8317/v1/chat/completions \
  -H 'Authorization: Bearer REPLACE_WITH_RANDOM_CLIENT_KEY' \
  -H 'Content-Type: application/json' \
  -d '{"model":"my-model","messages":[{"role":"user","content":"Hello"}]}'
```

## Management API

管理接口保留 `/v0/management` 和 `/v8/management`，使用管理密码而不是下游 Key。例如读取配置：

```sh
curl http://127.0.0.1:8317/v8/management/config \
  -H 'Authorization: Bearer REPLACE_WITH_RANDOM_MANAGEMENT_PASSWORD'
```

下游访问 Key 使用配置中的 `api-keys`（v8 为 `access.api-keys`），与上游供应商凭证不同。不再提供 Oxy 独有的分组绑定、managed / shadow Key、本地 USD 价格与额度账本、`/v8/management/oxyproxy` 扩展或 `/v1/usage` 自查接口。

## Usage Statistics

保留 CPA 的上游凭证用量、accounting-v2 解析及插件用量发布，包括 token、工具与媒体用量；这些统计不作为本地下游 USD 扣费账本。

### Home 与部署边界

standalone 可按 CPA 原有模式运行，无需强制接入 Home。接入 Home 后，配额与权限由 Home Server 按 CPA 协议协调，代理保留用量上报、凭证调度及请求结束后的并发释放；不另设本地 USD 限额，也不在 Home 拒绝时兜底放行。

配置与凭证后端、`auth-dir` 内的凭证、KV 和刷新日志仍是运行状态。备份或迁移时保留这些数据，并在更换状态目录前停止实例。

### 验证范围

当前已在 **macOS arm64** 完成原生构建及本地协议、管理页面、插件与进程交互验证。Linux / Windows 原生产物和 PostgreSQL 18 实例互操作仍待验证，不据此宣称全平台验收完成。

供应商线上可用性取决于真实账号、网络和服务条款；本地确定性 fixture 通过不等于已验证所有付费供应商账户。性能也随凭证池大小、并发与工作负载变化，不作全面快于 Go 实现的承诺。

## Contributing

欢迎提交 Issue 和 Pull Request。请说明供应商、接口、脱敏配置、复现步骤及预期行为，不要上传 API Key、OAuth token、Cookie、凭证目录或真实用量数据。

兼容性修改请以固定上游版本的可观察行为为依据，提供相关模块的定向回归用例。保持默认完整功能，不通过裁剪接口、降低持久化或改变 TLS 契约换取指标。

## License

本项目采用 [MIT License](LICENSE)，保留 CLIProxyAPI 原有版权与归属。上游项目：[router-for-me/CLIProxyAPI](https://github.com/router-for-me/CLIProxyAPI)。

vendored 依赖保留各自许可证。
