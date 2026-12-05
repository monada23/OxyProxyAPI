# OxyProxyAPI

使用 Rust 实现的多供应商 AI API 代理，为 CLI、编辑器及兼容客户端提供统一的 OpenAI、Claude、Gemini 等接口，并增加下游 API Key 分组、USD 额度与持久化用量管理。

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
- 兼容 legacy / v8 YAML、现有凭证文件、`/v0/management` 与 `/v8/management`；继续服务原管理页面资源。
- 支持原生插件 **ABI 1 / RPC schema 11**、CLI 登录、TUI 与局域网发现。
- 保留本地、Git、S3、PostgreSQL 配置与凭证后端，以及 Home 控制平面模式。
- 新增 Provider 分组、Credential 分组、下游 Key 绑定、独立 USD 额度、持久化账本与用量自查；不要求更换现有前端。

### 分组与额度

Provider 分组与 Credential 分组按**交集**限制 Key 可用资源；未绑定的维度不限制，空组不提供资源。重试、pin、sticky 和保留连接的新 turn 都重新检查当前策略，不向组外回退。

额度按 USD 花费计量，支持 lifetime、5h、1d、7d 独立上限，`0` 表示不限额。采用**准入前检查、完成后扣费**，不预留预算：已经放行的并发请求可以越过额度，后续请求按已结算用量检查。

## Getting Started

### 1. 从源码构建

需要 Rust **1.98.0**（由 [rust-toolchain.toml](rust-toolchain.toml) 固定）、C/C++ 编译器、CMake、Perl、libclang 及对应平台 SDK。构建包含 vendored BoringSSL、SQLite 等原生依赖，首次编译需要较长时间及足够磁盘空间。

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

打开 **http://127.0.0.1:8317/management.html**，使用配置中的管理密码登录，通过管理界面上传凭证、配置供应商或完成 OAuth 登录，并管理 OxyProxyAPI 的分组、下游 Key、价格与用量。

管理 HTML 默认从 [OxyProxyAPI-WebUI](https://github.com/monada23/OxyProxyAPI-WebUI/releases/latest) 的稳定发布下载，并未嵌入二进制。显式配置的 `management.panel-github-repository`（兼容旧版 `remote-management.panel-github-repository`）继续优先，留空则使用新默认源。首次获取需要访问资源源；新默认源下载失败时保留已有本地页面，不会静默换成旧版托管界面。离线部署可预先放置 `static/management.html`，并将 `disable-auto-update-panel` 设为 `true`。管理密码与下游 Key 用途不同，请勿互换。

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

原管理接口保留 `/v0/management` 和 `/v8/management`。新增资源位于 **`/v8/management/oxyproxy`**，复用管理鉴权；管理请求使用管理密码，而不是下游 Key：

```sh
curl http://127.0.0.1:8317/v8/management/oxyproxy/client-keys \
  -H 'Authorization: Bearer REPLACE_WITH_RANDOM_MANAGEMENT_PASSWORD'
```

| 资源路径（相对扩展前缀） | 用途 |
| --- | --- |
| `/providers`、`/credentials` | 列出运行时 Provider 与稳定 Credential ID，不返回 token |
| `/provider-groups`、`/credential-groups` | 创建、查询和修改资源分组及成员 |
| `/client-keys`、`/client-keys/{id}` | 管理下游 Key、分组绑定、状态、到期与额度 |
| `/client-keys/{id}/reset` | 重置选定额度计数器，不删除历史 |
| `/client-keys/{id}/usage`、`/client-keys/{id}/usage/records` | 汇总用量与分页明细 |
| `/client-keys/{id}/usage/records/{execution_id}/reconcile` | 对未知费用进行人工对账或有理由的豁免 |
| `/prices`、`/prices/{id}` | 管理按供应商、实际上游模型、tier 与 operation 匹配的版本化价格 |

资源列表采用 `{"items":[],"next_cursor":null}` 分页格式。金额使用最多 8 位小数的非负十进制字符串，而不是浮点金额。

现有配置中的下游 Key 会关联持久化 shadow 身份，可直接设置分组与限额；管理 API 新生成的 Key 只在创建响应中返回明文。v8 的上游凭证配置与下游访问 Key 是不同资源，不应混淆。

## Usage Statistics

下游账本记录请求、attempt、token / 媒体用量、定价版本与 USD 费用，与原上游 credential usage 和消费式队列分开。

- **定价**：支持本地精确计价或上游明确报告的费用；有限额 Key 在发起调用前必须有匹配价格，缺失返回 `pricing_unavailable`。
- **未知费用**：缺少可信最终用量、已受理流中断等情况进入 `pending_reconciliation`；有限额 Key 后续调用暂停，完成对账后恢复。不限额 Key 不因缺价格停止服务，但费用会标记为未定价。
- **重置**：只重置选定计数器，不删除历史、不豁免在途消耗，也不解除待对账责任。
- **自查**：客户端可使用自己的 Key 访问 `GET /v1/usage`，无需管理密码；撤销身份不能自查。

### 存储与部署边界

新增分组与额度面向 **standalone 单实例**，账本位于 `<resolved-auth-dir>/oxyproxy.sqlite3`。多个独立实例不会共享额度，即使它们使用同一个远端配置后端。

请停止实例后离线备份、迁移整个状态目录，包括 SQLite 数据库及其 WAL / SHM 等相关文件。更换 `auth-dir` 应在停机迁移后重启；仅指向空目录不会保留原额度和历史。Git / S3 / PostgreSQL 配置与凭证后端不负责上传这份本地账本。

Home 模式继续由原控制平面管理权限与调度，不启用这套 standalone 扩展管理和本地额度账本。

### 验证范围

当前已在 **macOS arm64** 完成原生构建及本地协议、管理页面、插件与进程交互验证。Linux / Windows 原生产物和 PostgreSQL 18 实例互操作仍待验证，不据此宣称全平台验收完成。

供应商线上可用性取决于真实账号、网络和服务条款；本地确定性 fixture 通过不等于已验证所有付费供应商账户。性能也随凭证池大小、并发与工作负载变化，不作全面快于 Go 实现的承诺。

## Contributing

欢迎提交 Issue 和 Pull Request。请说明供应商、接口、脱敏配置、复现步骤及预期行为，不要上传 API Key、OAuth token、Cookie、凭证目录或真实账本。

兼容性修改请以固定上游版本的可观察行为为依据，提供相关模块的定向回归用例；新增分组和额度行为则以扩展 API 契约为依据。保持默认完整功能，不通过裁剪接口、降低持久化或改变 TLS 契约换取指标。

## License

本项目采用 [MIT License](LICENSE)，保留 CLIProxyAPI 原有版权与归属。上游项目：[router-for-me/CLIProxyAPI](https://github.com/router-for-me/CLIProxyAPI)。

下游额度的产品行为参考 [sub2api](https://github.com/Wei-Shaw/sub2api/tree/524e8df85021d4af3c0d666c9c54f67401d0375d)，以独立实现提供，未复制其 LGPL 代码；vendored 依赖保留各自许可证。
