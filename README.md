# tftpclient_go

Go 语言实现的无头 TFTP 客户端，用于监控 COMTRADE 目录并自动将新文件传输到远程 TFTP 服务器，同时支持接收其他客户端的入站 WRQ 请求。专为电力系统扰动数据（COMTRADE 文件）设计。

## 功能特性

- **目录监控**：定时扫描 COMTRADE 目录，自动检测新增文件
- **文件稳定性检测**：文件大小 5 秒不变才视为稳定，避免传输不完整文件
- **多服务器支持**：可配置多个远程 TFTP 服务器，支持三种调度策略：
  - `broadcast` — 广播，同时发送到所有启用服务器
  - `priority_first` — 按优先级顺序发送
  - `round_robin` — 轮询发送
- **并发传输控制**：独立的收发会话数限制（`max_send_sessions` / `max_receive_sessions`）
- **断点续传**：发送状态持久化，重启后自动跳过已发送文件
- **失败重试**：部分失败自动重试（60s），全部失败重试（30s）
- **入站接收**：支持接收其他 TFTP 客户端的 WRQ 请求，自动进入发送队列
- **Web 管理界面**：内置 HTTP 服务，支持在线查看状态和管理
- **SQLite 持久化**：配置和事件记录存入 SQLite 数据库
- **路径安全**：入站 WRQ 拒绝含 `..`、`/`、`\` 的文件名，防止路径遍历
- **日志轮转**：基于 lumberjack 的日志文件自动轮转

## 项目结构

```
tftpclient_go/
├── cmd/tftpclient/          # 程序入口
│   └── main.go
├── internal/
│   ├── app/                 # 主控制器：集成所有组件
│   │   ├── app.go
│   │   └── sendstate.go     # 发送状态持久化
│   ├── config/              # YAML 配置加载与默认值
│   ├── eventbus/            # IPC 事件总线（Unix Socket）
│   ├── filemanager/         # 文件状态管理与稳定性检测
│   ├── scheduler/           # 发送调度队列
│   ├── serverconfig/        # 多服务器配置与策略
│   ├── store/               # SQLite 存储层
│   └── web/                 # Web 管理界面
│       ├── server.go
│       ├── embed.go
│       └── static/
├── deploy/                  # 部署文件
│   ├── config.yaml          # 生产环境配置
│   ├── install.sh           # 安装脚本
│   ├── tftpclient.service   # systemd 服务
│   └── tftpclient.service.debug
├── Makefile
├── config.yaml              # 开发环境配置
├── go.mod
└── go.sum
```

## 快速开始

### 编译

```bash
# 本地编译
make build

# 交叉编译所有平台
make build-all
```

编译输出位于 `build/` 目录。

### 运行

```bash
./build/tftpclient -config config.yaml
```

启用调试模式：

```bash
./build/tftpclient -config config.yaml -debug
```

### 测试

```bash
make test          # 运行测试
make test-verbose  # 详细输出
make test-coverage # 生成覆盖率报告
```

## 配置说明

配置文件为 YAML 格式，示例：

```yaml
local_port: 6669
scan_interval: 5s
comtrade_path: /int/
is_backup: false
backup_path: ""
log_path: ""
max_receive_sessions: 10
max_send_sessions: 5
log:
    console_level: ""
    file_level: ""
    max_size_mb: 5
    max_backups: 3
servers:
    - name: platform
      address: 192.168.152.1
      port: 69
      enabled: true
    - name: primary
      address: 192.168.1.100
      port: 69
      enabled: true
      priority: 1
schedule_policy: broadcast
web_port: 8080
web_bind: 0.0.0.0
db_path: tftpclient.db
log_output: both
tftp:
    timeout: 2s
    max_retries: 5
    block_size: 512
```

### 主要配置项

| 配置项 | 说明 | 默认值 |
|---|---|---|
| `local_port` | TFTP 监听端口 | 6669 |
| `scan_interval` | 目录扫描间隔 | 5s |
| `comtrade_path` | 监控的 COMTRADE 目录 | — |
| `is_backup` | 发送完成后备份而非删除 | false |
| `backup_path` | 备份目录 | — |
| `max_receive_sessions` | 最大并发接收会话数 | 10 |
| `max_send_sessions` | 最大并发发送会话数 | 5 |
| `schedule_policy` | 调度策略（broadcast/priority_first/round_robin） | broadcast |
| `web_port` | Web 管理界面端口 | 8080 |
| `tftp.timeout` | TFTP 超时时间 | 2s |
| `tftp.max_retries` | TFTP 最大重试次数（-1 为无限） | 5 |
| `tftp.block_size` | TFTP 块大小 | 512 |

## 部署

使用 systemd 部署：

```bash
# 安装服务
sudo bash deploy/install.sh

# 管理服务
sudo systemctl start tftpclient
sudo systemctl status tftpclient
sudo systemctl stop tftpclient
```

## 依赖

- [pin/tftp/v3](https://github.com/pin/tftp) — TFTP 协议实现
- [zap](https://github.com/uber-go/zap) — 结构化日志
- [lumberjack](https://github.com/natefinch/lumberjack) — 日志轮转
- [modernc.org/sqlite](https://gitlab.com/cznic/sqlite) — 纯 Go SQLite 驱动
- [yaml.v3](https://github.com/go-yaml/yaml) — YAML 解析

## 许可证

内部项目
