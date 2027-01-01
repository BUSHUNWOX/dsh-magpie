# dsh-magpie

把 [yetone/magpie](https://github.com/yetone/magpie) 做成 DeepSeek Harness（dsh）插件：插件在 dsh 所在主机上托管 magpie 网关进程，并把 magpie 的模型池注册为 dsh 的 **Magpie** provider。订阅账号、API Key 供应商、路由组（额度用完自动切换）都在 magpie 管理页里配，dsh 模型选择器里直接选 `provider/model` 或 `group/xxx`。

零依赖、无构建步骤。适合云端/桌面 dsh（Linux、macOS、Windows）；手机端请用 magpie 客户端，或把 `gatewayUrl` 指向云端 magpie 走连接器模式。

## 安装

在 dsh 插件页「添加插件」里输入 GitHub 仓库地址 `BUSHUNWOX/dsh-magpie`，安装并启用。命令行等价：

```sh
dsh plugin --profile web add github:BUSHUNWOX/dsh-magpie
```

注意：不要用裸包名 `dsh-magpie` 安装——npm 上的同名包是其他作者占名的占位包，与本插件无关；本插件尚未发布到 npm。

首次启用时插件会：

1. 若本机没有 magpie 二进制，从官方 `yetone/magpie-releases` 下载对应平台的终端版（约 135 MB，首次启用要等下载完成），优先用 GitHub release 的 SHA-256 digest 校验后才安装；GitHub API 限流时回退直连下载并在日志里明示未校验；
2. 以隔离的 home/配置目录（`~/.dsh/magpie-plugin/`）启动 `magpie serve`，默认关闭匿名统计（`DO_NOT_TRACK=1`）；订阅账号登录默认开启（WorkBuddy 等可直接登录添加），不想让 magpie 读取本机 Agent 登录状态时设 `noAccounts: true`；
3. 注册 provider 路由 `magpie`，模型列表从网关 `/v1/models` 动态读取。

若 `gatewayUrl` 处已有 magpie 在跑，插件直接用它，不再启动新进程。

## 配置供应商

打开 magpie 管理页，在 Providers 里添加供应商/订阅、建路由组。回到 dsh，新会话的模型选择器里选 Magpie 下的模型即可。

管理页有三种打开方式：

- **dsh 界面里（推荐）**：插件在 dsh「设置」里加了一个 **Magpie** 页，侧栏也有 Magpie 入口（整页内嵌管理面板）。登录由插件代理在服务端代持（`webEmbedKey` 默认开）：key 和会话 Cookie 都不进浏览器，所以 WebView/中继丢 Cookie 时也不会卡在 Sign in 页。云端 dsh 只监听本机、靠 App 远程连接用的，也能这样在手机上加渠道。
- **DSH Go 原生面板**：App 里「全部功能 › 插件 › Magpie」是原生管理面板（dshGo 协议，不走网页岛）：看网关状态、供应商、模型、路由组和今日用量；可直接添加渠道（16 个预设或自定义名称+接口地址）、启用/停用/删除渠道（删除需二次填 id 确认）、建路由组，宿主侧调 magpie CLI 写入隔离配置。注意协议没有密码输入组件，API Key 输入时屏幕上可见，提交后自动清空；完整管理页（订阅账号、路由组细调、请求重放）仍在 DSH 网页版。订阅账号登录默认开启（WorkBuddy 等可直接登录添加）；不想让 magpie 读取本机 Agent 登录状态时在插件配置里设 `noAccounts: true` 并重启。面板里有「检查并更新插件」按钮：从 GitHub Release 查新版、备份旧版后覆盖更新，重启 dsh 生效（tgz/Git 安装官方管理器不给更新，用这个代替卸载重装）。
- dsh 域名下：插件把管理页反向代理到 dsh 自己的地址下，直接打开 `https://<你的 dsh 地址>/magpie/`（服务端代持登录，不用带 key）。
- 本机直连：`http://127.0.0.1:3430/?k=<key>`，key 在 `~/.dsh/magpie-plugin/web-key` 文件里。

注意信任边界：服务端代持登录意味着**能打开这个 dsh 路由的人就能打开 magpie 管理页**，它依赖 dsh 路由自身的鉴权。如果你的 dsh 网页是无鉴权暴露的，把 `webEmbedKey` 设为 `false`，管理页会回到 magpie 自己的 Sign in 表单，手动粘贴 `web-key` 文件里的 key 登录。

magpie 本体始终只绑 `127.0.0.1`；不要把 3430 端口直接暴露公网。

## 配置项

在 profile 的 `cordis.patch.yml` 里按 id `magpie` 覆盖（patch 是整份替换 config，保留的字段要重述）：

| 字段 | 默认 | 说明 |
|---|---|---|
| `gatewayUrl` | `http://127.0.0.1:3425` | 网关地址；远程 URL = 连接器模式，不启动本地进程 |
| `apiKey` | `magpie`（magpie 本机 loopback 本地 token）或 `MAGPIE_GATEWAY_KEY` 环境变量 | 网关 key；远程模式必须填 magpie 后台生成的 gateway key，本地 token 只对本机回环有效 |
| `registerProvider` | `true` | 设为 `false` 时不注册自动的 Magpie provider（已手动配渠道、嫌重复时用）；面板和网关托管照常 |
| `autostart` | `true` | 网关没在跑时启动 `magpie serve` |
| `autoDownload` | `true` | 缺二进制时自动下载官方终端版（校验 SHA-256） |
| `magpieVersion` | `latest` | 或锁定 tag，如 `v0.1.8100` |
| `binaryPath` | 空 | 指定已有 magpie 二进制路径 |
| `web` / `webPort` | `true` / `3430` | 是否同时提供 magpie 管理页（只绑 127.0.0.1） |
| `webProxy` / `webProxyPath` | `true` / `/magpie` | 把管理页代理到 dsh 域名下，手机浏览器可开 |
| `webEmbedKey` | `true` | 代理服务端代持 magpie 登录，key 不进浏览器；`false` 时手动 Sign in（配置名沿用旧版） |
| `isolateConfig` | `true` | magpie 的 home/配置隔离在插件状态目录，不碰各 Agent 配置 |
| `noAccounts` | `false` | 设为 `true` 时不读取本机 Agent 的订阅登录状态 |
| `doNotTrack` | `true` | 关闭 magpie 匿名使用统计 |
| `stateDir` | `~/.dsh/magpie-plugin` | 二进制、配置、web key 的存放目录 |

## 说明与边界

- 本插件是托管层：magpie 本体是 Go 单二进制，不做 JS 重写；协议翻译、账号池、路由组、隐私遮罩都是 magpie 自己的能力。
- 已用 magpie 官方接线把 dsh 接到 magpie 的（路由名同为 `magpie`），二选一，不要同时启用。
- 模型上下文窗口等元数据以网关 `/v1/models` 返回为准；网关没给的按 262144 兜底。
- magpie 迭代很快，建议把 `magpieVersion` 锁定到验证过的 tag 再升级。

## 许可证

MIT。magpie 本体 © yetone，MIT 协议，本插件不包含 magpie 代码，运行时从官方 release 下载。
