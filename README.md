# Harness Bridge

Harness Bridge 将飞书接入自托管的编程 Agent。工作节点按显式授权的工作区运行任务，聊天入口提供进度、结果和任务控制。

- 支持 **Codex、DeepSeek Harness、Claude Code 和 Antigravity**。会话、权限、模型目录和用量遵循各后端原生语义。见[功能状态](docs/PARITY.md)。
- 支持 **单机 SQLite** 与 **可选 PostgreSQL Hub** 两种部署。多机模式下工作节点主动建立 WebSocket 链路。见[部署模式](docs/DEPLOYMENT_MODES.md)。
- 分别记录任务执行与消息投递。状态未知时先查原尝试，已生成的结果可依据投递记录恢复。见[恢复机制](docs/RECOVERY.md)及[跨 Agent 交接](docs/AGENT_HANDOFF.md)。
- 飞书提供[流式正文](docs/FEISHU_STREAMING.md)、[任务产物](docs/ARTIFACTS.md)和[管理工具](docs/BOTFATHER.md)。可为工作节点配置[受控 SSH 授权](docs/AUTHORIZATION_SSH.md)。

## 构建与运行

Go 版本为 1.26.2。DSH worker 需要 Node.js 24.9.0 或更新的兼容版本。CI 使用 Node.js 24.14.1。

~~~sh
go build -o hb ./cmd/hb
npm ci --ignore-scripts
npm run build
~~~

复制[独立节点示例](config/go-direct.example.json)到私有目录，填写状态路径、允许的工作区和凭据。示例使用本地 Echo 后端，适合验证运行框架。

~~~sh
./hb -config /absolute/private/config.json
~~~

接入真实聊天时，按[飞书与 DSH 配置](docs/FEISHU_DSH.md)创建自己的飞书应用并登记授权范围。其他部署见 [Codex 接入](docs/CODEX.md)、[容器部署](deploy/runtime/README.md)及 [Hub 与节点协议](docs/GO_FRAMEWORK.md)。当前聊天适配器为飞书，Discord 处于设计阶段。

执行程序继承部署账号的本机权限。以专用普通用户部署，按需授权飞书应用和执行后端。Codex 示例中的 danger-full-access 允许原生工具访问该账号可访问的路径。工作区绑定用于任务路由和身份校验。凭据、实际身份、运行状态及部署配置应存于私有目录。

## 验证

~~~sh
go vet ./...
go test -race ./...
npm run check
npm test
~~~

PostgreSQL 集成测试通过 HB_TEST_POSTGRES_DSN_FILE 指定独立的测试实例，CI 会启用该实例。接口说明见 [API](api/)，第三方接口和锁定版本见[来源](docs/SOURCES.md)。

## 许可证

[MIT](LICENSE)。第三方依赖和分发素材适用各自的许可证。
