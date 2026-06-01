#!/usr/bin/env python3
"""
Stock-Assistant Pro — 防休眠保活脚本
每 5 分钟 ping /health 一次，确保服务不被 PaaS 平台休眠。
"""

import time
import logging
import requests
from datetime import datetime

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger("keep-alive")

# 服务地址（可环境变量覆盖）
import os
BASE_URL = os.getenv("KEEP_ALIVE_URL", "http://127.0.0.1:8000")
INTERVAL = int(os.getenv("KEEP_ALIVE_INTERVAL", "300"))  # 秒


def ping():
    """发送健康检查请求。"""
    try:
        resp = requests.get(f"{BASE_URL}/health", timeout=10)
        data = resp.json()
        status = data.get("status", "unknown")
        akshare = data.get("akshare", {}).get("connected", False)
        log.info(f"✅ 心跳 OK | 状态: {status} | AKShare: {'在线' if akshare else '离线'} | 时间: {datetime.now().isoformat()}")
    except requests.ConnectionError:
        log.warning("⚠️ 心跳失败：无法连接到服务")
    except Exception as e:
        log.error(f"❌ 心跳异常: {e}")


def main():
    log.info(f"🫀 保活脚本启动，目标: {BASE_URL}/health，间隔: {INTERVAL}s")
    while True:
        ping()
        time.sleep(INTERVAL)


if __name__ == "__main__":
    main()
