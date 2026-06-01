#!/bin/bash
# Stock-Assistant Pro — 一键部署到 Linux 云服务器
# 用法: bash deploy.sh <服务器IP> [用户名]

set -e

SERVER=${1:?请提供服务器IP，例如: bash deploy.sh 123.45.67.89}
USER=${2:-root}
APP_DIR="/opt/stock-pro"

echo "========================================="
echo " Stock-Assistant Pro 云服务器部署"
echo " 目标: ${USER}@${SERVER}"
echo "========================================="

# 1. 上传代码
echo "[1/5] 上传项目文件..."
ssh ${USER}@${SERVER} "mkdir -p ${APP_DIR}"
scp -r ./* .env ${USER}@${SERVER}:${APP_DIR}/

# 2. 安装依赖
echo "[2/5] 安装 Python 依赖..."
ssh ${USER}@${SERVER} << 'ENDSSH'
cd /opt/stock-pro
pip3 install -r requirements.txt -q
ENDSSH

# 3. 创建 systemd 服务（开机自启 + 崩溃重启）
echo "[3/5] 配置 systemd 守护..."
ssh ${USER}@${SERVER} << 'ENDSSH'
cat > /etc/systemd/system/stock-pro.service << EOF
[Unit]
Description=Stock-Assistant Pro
After=network.target

[Service]
Type=simple
User=root
WorkingDirectory=/opt/stock-pro
ExecStart=/usr/bin/python3 /opt/stock-pro/run.py
Restart=always
RestartSec=10
Environment=PORT=8000
Environment=MOCK_MODE=false

[Install]
WantedBy=multi-user.target
EOF

systemctl daemon-reload
systemctl enable stock-pro
systemctl restart stock-pro
ENDSSH

# 4. 开放防火墙
echo "[4/5] 配置防火墙..."
ssh ${USER}@${SERVER} << 'ENDSSH'
# 阿里云/腾讯云通常用 ufw 或 firewalld，云控制台还需放行安全组
if command -v ufw &> /dev/null; then
    ufw allow 8000/tcp
elif command -v firewall-cmd &> /dev/null; then
    firewall-cmd --permanent --add-port=8000/tcp
    firewall-cmd --reload
fi
ENDSSH

# 5. 验证
echo "[5/5] 验证部署..."
sleep 2
HTTP_CODE=$(curl -s -o /dev/null -w "%{http_code}" http://${SERVER}:8000/health || echo "000")
if [ "$HTTP_CODE" = "200" ]; then
    echo ""
    echo "========================================="
    echo " 部署成功!"
    echo " 访问地址: http://${SERVER}:8000"
    echo "========================================="
else
    echo ""
    echo "========================================="
    echo " 服务已启动，但端口可能被云安全组拦截"
    echo " 请在云控制台安全组中放行 TCP 8000 端口"
    echo " 然后访问: http://${SERVER}:8000"
    echo "========================================="
fi
