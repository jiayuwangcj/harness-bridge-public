# 容器部署

使用同一镜像启动独立执行节点与飞书入口两个容器；调用模式为 direct，不依赖 Hub/PostgreSQL。DSH 原生 worker 在节点容器内运行。真实身份、授权范围、模型 Key 与应用 Secret 放在受限私有目录。

## 构建

为目标架构构建 Go 程序，再构建含锁定 Node/DSH 依赖的镜像。以下命令以 Linux amd64 为例：

```sh
python3 scripts/build-runtime.py --arch amd64
# 使用输出的版本名和 context 路径
docker build --platform linux/amd64 --pull=false \
  -t harness-bridge:dev-VERSION .runtime/runtime-context-VERSION
```

镜像使用 Node `24.14.1-bookworm-slim`，安装系统 CA 供 Go HTTPS/WebSocket 校验证书，执行 `npm ci --ignore-scripts`、TypeScript 构建及移除开发依赖。构建脚本只复制 `hb`、`hb-lark`、package manifests、tsconfig、`src/` 和锁定 CLI 的公开 skills/affordance/LICENSE，不能包含私有配置。运行用户为 UID/GID `1000:1000`，根文件系统只读，临时目录及持久目录分别挂载。

## 私有目录

推荐部署目录为 `~/service/harness-bridge/app`，目录归部署用户（UID/GID 1000），无需 sudo 即可管理；容器所需子目录及文件也归 UID/GID 1000。目录 0700、配置及凭据文件 0600：

```text
compose.yaml
.env                         # HB_IMAGE=已构建的版本化镜像
config/node.json             # direct 节点、工作区、资源及精确 grants
config/feishu.json           # frontend 入口及精确 routes
config/feishu-cli-account.json # 0600，绑定 bot/user 身份
secrets/deepseek-api-key
secrets/feishu-app-secret
secrets/frontend-token
state/node/                  # control.sqlite 和 node.sqlite
state/frontend/              # 收件/回执/投递库、connection.json
state/dsh/                   # 原生 JSONL 会话
state/feishu-cli/            # 按完整来源隔离的 CLI home 与元数据审计
workspaces/assistant/        # 本次接入专用工作区
probes/                      # 隔离运行探针，独立于业务会话
deployment.json              # 私有部署及验收状态
```

根据 [DSH 节点示例](../../config/go-dsh-direct.example.json)和[飞书示例](../../config/go-feishu.example.json)准备私有配置。模板中的容器路径固定为 `/state/node`、`/state/frontend`、`/state/dsh`、`/secrets/...`、`/workspaces/assistant`；飞书连接地址为 `http://node:8080`，节点监听 `0.0.0.0:8080`。Compose 未向宿主机发布端口，两个容器通过专用 Docker 网络访问。

只授权已确认的应用、租户、私聊、用户及目标/工作区/session，群聊另行配置。前端 token 必须与节点 credentials 一致。模型默认为 `deepseek-official/deepseek-flash`；本次官方映射为 V4.1-Flash-1017。

## 启动与核对

若同一应用启动了身份接收器，先停止它，再启动业务入口。

```sh
systemctl --user disable --now harness-bridge-feishu-setup.service
docker compose --project-directory "$HOME/service/harness-bridge/app" \
  -f "$HOME/service/harness-bridge/app/compose.yaml" config --quiet
docker compose --project-directory "$HOME/service/harness-bridge/app" \
  -f "$HOME/service/harness-bridge/app/compose.yaml" up -d --wait --wait-timeout 90 --pull never
docker compose --project-directory "$HOME/service/harness-bridge/app" \
  -f "$HOME/service/harness-bridge/app/compose.yaml" ps
```

`systemctl --user`、Docker/Compose、构建和备份均由部署用户直接执行。业务容器固定 UID 1000；本项目不设置 root 服务。系统 Docker daemon 沿用 linux-node 现有配置，不迁移或重启共享 daemon。节点 healthcheck 验证进程 HTTP `/healthz`；飞书 healthcheck 读取 SDK 生命周期回调写入的 `connection.json`，确认真实 WebSocket 已连接。两者都不代表消息已完成执行或送达，仍须以真实私聊事件、任务终态和投递回执分别验收。

当前 DSH 支持文本与精确授权的官方 Feishu CLI 读取工具、按需官方 skills；配置见 [扩展说明](../../docs/FEISHU_EXTENSIONS.md)。仍无文件/Shell 工具，用户 OAuth 和写操作审批未实现。辅助探针只使用独立会话和测试文本，不把身份采集时的旧消息重新投递给模型。

远程 MCP 为可选工具工厂，默认不要求凭据文件或挂载。需要时按 [MCP 说明](../../docs/MCP.md) 配置，并使用 `compose.mcp.yaml` override 单独挂载授权连接文件。生产授权/真实 MCP 业务尚未验收。

BotFather 为可选管理服务，使用 [compose.botfather.yaml](compose.botfather.yaml) 与[专用配置](../../docs/BOTFATHER.md)。启用时还需使用该 override 启停及更新，确保节点能够读取动态授权投影；新应用凭据保存在独立管理状态卷，节点不挂载它们。管理服务只在容器网络监听，不挂载 Docker socket，不需要 root。

## 保存与迁移

所有数据库、JSONL、工作区、配置和凭据均绑定宿主机目录，容器重建保留数据。迁移前确认任务排空及 unknown 状态，停止本项目容器，再完整备份/复制部署根目录并保留所有者和权限；目标保持相同容器内工作区路径。不能让同一份状态同时在两台机器运行，不能只复制 PostgreSQL 或原生 JSONL 来替代完整状态。模式交接和原生 unknown 自动恢复尚未实现。

启动失败时先停止业务 frontend，再恢复身份接收器；原有业务状态保留，不通过重跑模型解决投递失败。不要删除状态目录或对共享 Docker 执行全局清理。

可选群内 Agent 委派使用 [collaboration override](compose.collaboration.yaml) 和独立委派 token；默认部署不创建网关、不挂载此文件、不开放群消息来源。完整来源/对端配置、权限和未验收边界见[协作接入说明](../../docs/FEISHU_AGENT_COLLABORATION.md#配置与手动联调)。
