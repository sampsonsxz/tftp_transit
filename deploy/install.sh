#!/bin/bash
set -e

BINARY=${1:-./tftpclient-linux-amd64}
CONFIG=${2:-./config.yaml}
INSTALL_DIR=/opt/tftpclient
SERVICE_NAME=tftpclient

if [ "$(id -u)" -ne 0 ]; then
    echo "错误: 需要 root 权限运行此脚本"
    exit 1
fi

if [ ! -f "$BINARY" ]; then
    echo "错误: 二进制文件不存在: $BINARY"
    exit 1
fi

mkdir -p "$INSTALL_DIR"

if systemctl is-active --quiet "$SERVICE_NAME" 2>/dev/null; then
    echo "停止已有服务..."
    systemctl stop "$SERVICE_NAME"
fi

cp "$BINARY" "$INSTALL_DIR/tftpclient"
chmod +x "$INSTALL_DIR/tftpclient"

if [ -f "$CONFIG" ]; then
    cp "$CONFIG" "$INSTALL_DIR/config.yaml"
fi

if [ -d /etc/systemd/system ]; then
    SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
    cp "$SCRIPT_DIR/tftpclient.service" /etc/systemd/system/
    systemctl daemon-reload
    systemctl enable "$SERVICE_NAME"
    systemctl start "$SERVICE_NAME"
    echo "服务已安装并启动"
    echo "  查看状态: systemctl status $SERVICE_NAME"
    echo "  查看日志: journalctl -u $SERVICE_NAME -f"
else
    echo "警告: 未检测到 systemd，跳过服务注册"
    echo "手动运行: $INSTALL_DIR/tftpclient -config $INSTALL_DIR/config.yaml"
fi
