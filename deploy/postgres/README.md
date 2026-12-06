# PostgreSQL 部署

可选 Hub 使用独立 PostgreSQL。单机直连使用 SQLite。部署及迁移见[部署模式](../../docs/DEPLOYMENT_MODES.md)。

- Linux 上以普通部署用户运行 prepare.sh linux，并通过 HB_PG_BIND_ADDRESS 指定本机用于服务的 IPv4 地址。脚本创建私有服务目录、独立随机凭据和 Compose 配置。
- Synology DSM 上可由管理员运行 prepare.sh dsm。模板使用 /volume1/docker 下的项目目录和回环监听。先核对存储卷和访问控制，再将生成的项目导入 Container Manager。
- 使用生成的 Compose 配置启动数据库，只允许已授权 Hub 访问。Hub 的连接凭据保存在私有配置目录。
- 核对监听地址、版本、业务角色权限、重启持久性和备份恢复。容器以 UID 999 运行。跨 PostgreSQL 主版本升级需要迁移数据。

参考[官方容器](https://hub.docker.com/_/postgres)及[版本支持](https://www.postgresql.org/support/versioning/)。
