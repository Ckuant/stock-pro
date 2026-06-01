#!/usr/bin/env python3
"""
Stock-Assistant Pro — 启动入口
设置 Claude Code 非必要流量禁用，然后启动 Uvicorn 服务。
"""

import os
import sys

# 禁用 Claude Code 非必要网络流量
os.environ["CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC"] = "1"

import uvicorn


if __name__ == "__main__":
    port = int(os.getenv("PORT", 8000))
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=port,
        reload=False,
        log_level="info",
    )
