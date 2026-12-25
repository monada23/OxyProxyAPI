// Display strings from CLIProxyAPI 1c0d1cd, internal/tui/i18n.go.
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub(super) enum Locale {
    #[default]
    English,
    Chinese,
}

impl Locale {
    pub fn toggle(&mut self) {
        *self = match self {
            Self::English => Self::Chinese,
            Self::Chinese => Self::English,
        };
    }

    pub fn tabs(self) -> [&'static str; 6] {
        match self {
            Self::English => [
                "Dashboard",
                "Config",
                "Auth Files",
                "API Keys",
                "OAuth",
                "Logs",
            ],
            Self::Chinese => ["仪表盘", "配置", "认证文件", "API 密钥", "OAuth", "日志"],
        }
    }

    pub fn text(self, key: &str) -> &str {
        let (english, chinese) = match key {
            "loading" => ("Loading...", "加载中..."),
            "enter_save" => ("Enter: Save", "Enter: 保存"),
            "esc_cancel" => ("Esc: Cancel", "Esc: 取消"),
            "enter_submit" => ("Enter: Submit", "Enter: 提交"),
            "not_set" => ("(not set)", "(未设置)"),
            "error_prefix" => ("⚠ Error: ", "⚠ 错误: "),
            "status_left" => (" CLIProxyAPI Management TUI", " CLIProxyAPI 管理终端"),
            "status_right" => (
                "Tab/Shift+Tab: switch • L: lang • q/Ctrl+C: quit ",
                "Tab/Shift+Tab: 切换 • L: 语言 • q/Ctrl+C: 退出 ",
            ),
            "auth_gate_title" => ("🔐 Connect Management API", "🔐 连接管理 API"),
            "auth_gate_help" => (
                " Enter management password and press Enter to connect",
                " 请输入管理密码并按 Enter 连接",
            ),
            "auth_gate_password" => ("Password", "密码"),
            "auth_gate_enter" => (
                " Enter: connect • q/Ctrl+C: quit • L: lang",
                " Enter: 连接 • q/Ctrl+C: 退出 • L: 语言",
            ),
            "auth_gate_connecting" => ("Connecting...", "正在连接..."),
            "auth_gate_connect_fail" => ("Connection failed: %s", "连接失败：%s"),
            "auth_gate_password_required" => ("password is required", "请输入密码"),
            "dashboard_title" => ("📊 Dashboard", "📊 仪表盘"),
            "dashboard_help" => (" [r] Refresh • [↑↓] Scroll", " [r] 刷新 • [↑↓] 滚动"),
            "connected" => ("● Connected", "● 已连接"),
            "mgmt_keys" => ("Mgmt Keys", "管理密钥"),
            "auth_files_label" => ("Auth Files", "认证文件"),
            "active_suffix" => ("active", "活跃"),
            "current_config" => ("Current Config", "当前配置"),
            "debug_mode" => ("Debug Mode", "启用调试模式"),
            "usage_stats" => ("Usage Statistics", "启用使用统计"),
            "log_to_file" => ("Log to File", "启用日志记录到文件"),
            "retry_count" => ("Retry Count", "重试次数"),
            "proxy_url" => ("Proxy URL", "代理 URL"),
            "routing_strategy" => ("Routing Strategy", "路由策略"),
            "bool_yes" => ("Yes ✓", "是 ✓"),
            "bool_no" => ("No", "否"),
            "config_title" => ("⚙ Configuration", "⚙ 配置"),
            "config_help1" => (
                "  [↑↓/jk] Navigate • [Enter/Space] Edit • [r] Refresh",
                "  [↑↓/jk] 导航 • [Enter/Space] 编辑 • [r] 刷新",
            ),
            "config_help2" => (
                "  Bool: Enter to toggle • String/Int: Enter to type, Enter to confirm, Esc to cancel",
                "  布尔: Enter 切换 • 文本/数字: Enter 输入, Enter 确认, Esc 取消",
            ),
            "updated_ok" => ("✓ Updated successfully", "✓ 更新成功"),
            "no_config" => ("  No configuration loaded", "  未加载配置"),
            "invalid_int" => ("invalid integer", "无效整数"),
            "section_server" => ("Server", "服务器"),
            "section_logging" => ("Logging & Stats", "日志与统计"),
            "section_quota" => ("Quota Exceeded Handling", "配额超限处理"),
            "section_routing" => ("Routing", "路由"),
            "section_websocket" => ("WebSocket", "WebSocket"),
            "auth_title" => ("🔑 Auth Files", "🔑 认证文件"),
            "auth_help1" => (
                " [↑↓/jk] Navigate • [Enter] Expand • [e] Enable/Disable • [d] Delete • [r] Refresh • [R] Refresh Token",
                " [↑↓/jk] 导航 • [Enter] 展开 • [e] 启用/停用 • [d] 删除 • [r] 刷新 • [R] 刷新凭证",
            ),
            "auth_help2" => (
                " [1] Edit prefix • [2] Edit proxy_url • [3] Edit priority",
                " [1] 编辑 prefix • [2] 编辑 proxy_url • [3] 编辑 priority",
            ),
            "no_auth_files" => ("  No auth files found", "  无认证文件"),
            "confirm_delete" => ("⚠ Delete %s? [y/n]", "⚠ 删除 %s? [y/n]"),
            "status_active" => ("active", "活跃"),
            "status_disabled" => ("disabled", "已停用"),
            "keys_title" => ("🔐 API Keys", "🔐 API 密钥"),
            "keys_help" => (
                " [↑↓/jk] Navigate • [a] Add • [e] Edit • [d] Delete • [c] Copy • [r] Refresh",
                " [↑↓/jk] 导航 • [a] 添加 • [e] 编辑 • [d] 删除 • [c] 复制 • [r] 刷新",
            ),
            "no_keys" => (
                "  No API Keys. Press [a] to add",
                "  无 API Key，按 [a] 添加",
            ),
            "access_keys" => ("Access API Keys", "Access API Keys"),
            "confirm_delete_key" => ("⚠ Delete %s? [y/n]", "⚠ 确认删除 %s? [y/n]"),
            "copied" => ("✓ Copied to clipboard", "✓ 已复制到剪贴板"),
            "copy_failed" => ("✗ Copy failed", "✗ 复制失败"),
            "new_key_prompt" => ("  New Key: ", "  New Key: "),
            "edit_key_prompt" => ("  Edit Key: ", "  Edit Key: "),
            "enter_add" => (
                "    Enter: Add • Esc: Cancel",
                "    Enter: 添加 • Esc: 取消",
            ),
            "enter_save_esc" => (
                "    Enter: Save • Esc: Cancel",
                "    Enter: 保存 • Esc: 取消",
            ),
            "oauth_title" => ("🔐 OAuth Login", "🔐 OAuth 登录"),
            "oauth_select" => (
                "  Select a provider and press [Enter] to start OAuth login:",
                "  选择提供商并按 [Enter] 开始 OAuth 登录:",
            ),
            "oauth_help" => (
                "  [↑↓/jk] Navigate • [Enter] Login • [Esc] Clear status",
                "  [↑↓/jk] 导航 • [Enter] 登录 • [Esc] 清除状态",
            ),
            "oauth_initiating" => ("⏳ Initiating %s login...", "⏳ 正在初始化 %s 登录..."),
            "oauth_success" => (
                "Authentication successful! Refresh Auth Files tab to see the new credential.",
                "认证成功! 请刷新 Auth Files 标签查看新凭证。",
            ),
            "oauth_completed" => ("Authentication flow completed.", "认证流程已完成。"),
            "oauth_failed" => ("Authentication failed", "认证失败"),
            "oauth_timeout" => ("OAuth flow timed out", "OAuth 流程超时"),
            "oauth_status_error" => ("Failed to query OAuth status", "无法查询 OAuth 状态"),
            "oauth_press_esc" => ("  Press [Esc] to cancel", "  按 [Esc] 取消"),
            "oauth_auth_url" => ("  Authorization URL:", "  授权链接:"),
            "oauth_remote_hint" => (
                "  Remote browser mode: Open the URL above in browser, paste the callback URL below after authorization.",
                "  远程浏览器模式：在浏览器中打开上述链接完成授权后，将回调 URL 粘贴到下方。",
            ),
            "oauth_callback_url" => ("  Callback URL:", "  回调 URL:"),
            "oauth_press_c" => (
                "  Press [c] to enter callback URL • [Esc] to go back",
                "  按 [c] 输入回调 URL • [Esc] 返回",
            ),
            "oauth_submitting" => ("⏳ Submitting callback...", "⏳ 提交回调中..."),
            "oauth_submit_ok" => (
                "✓ Callback submitted, waiting...",
                "✓ 回调已提交，等待处理...",
            ),
            "oauth_submit_fail" => ("✗ Callback submission failed", "✗ 提交回调失败"),
            "oauth_waiting" => ("  Waiting for authentication...", "  等待认证中..."),
            "oauth_user_code" => ("  User code:", "  用户码:"),
            "oauth_device_hint" => (
                "  Device-code login: open the URL above and approve access. No callback URL paste is required.",
                "  设备码登录：在浏览器打开上述链接并确认授权，无需粘贴回调 URL。",
            ),
            "oauth_device_expires" => (
                "  Device code expires in %d seconds.",
                "  设备码将在 %d 秒后过期。",
            ),
            "logs_title" => ("📋 Logs", "📋 日志"),
            "logs_auto_scroll" => ("● AUTO-SCROLL", "● 自动滚动"),
            "logs_paused" => ("○ PAUSED", "○ 已暂停"),
            "logs_filter" => ("Filter", "过滤"),
            "logs_lines" => ("Lines", "行数"),
            "logs_help" => (
                " [a] Auto-scroll • [c] Clear • [1] All [2] info+ [3] warn+ [4] error • [↑↓] Scroll",
                " [a] 自动滚动 • [c] 清除 • [1] 全部 [2] info+ [3] warn+ [4] error • [↑↓] 滚动",
            ),
            "logs_waiting" => ("  Waiting for log output...", "  等待日志输出..."),
            _ => return key,
        };
        match self {
            Self::English => english,
            Self::Chinese => chinese,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn english_is_default_and_unknown_keys_are_preserved() {
        let mut locale = Locale::default();
        assert_eq!(locale.tabs()[1], "Config");
        assert_eq!(locale.text("config_title"), "⚙ Configuration");
        locale.toggle();
        assert_eq!(locale.tabs()[1], "配置");
        assert_eq!(locale.text("config_title"), "⚙ 配置");
        assert_eq!(locale.text("unknown_key"), "unknown_key");
        locale.toggle();
        assert_eq!(locale, Locale::English);
    }
}
