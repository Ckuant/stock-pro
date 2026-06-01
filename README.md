# Stock-Assistant Pro

AI 多因子量化选股，全自动运行。

## 启动（2 步）

```bash
# 1. 安装依赖
pip install -r requirements.txt

# 2. 运行
python run.py
```

## 唯一需要修改的配置

编辑 `.env`，把 `your-key-here` 替换为你的企业微信机器人 Key：

```env
WX_WEBHOOK=https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=你的真实Key
```

没有 Webhook？不影响——系统照常运行，只是不推送消息。打开 `http://localhost:8000` 在浏览器里查看结果。

## PM2 守护（生产环境）

```bash
npm install -g pm2
pm2 start ecosystem.config.js
pm2 save
```

## API

| 端点 | 说明 |
|------|------|
| `GET /health` | 健康检查 |
| `GET /api/stocks` | 选股结果（触发两阶段评分） |
| `POST /backtest` | 回测 `{"days":90}` |
| `POST /api/trigger-scan` | 手动选股 + 推送 |

## 评分模型

两阶段筛选：**Phase1** 全市场粗筛 Top 300（0次API）→ **Phase2** 并行深度评分（8线程）。四因子：趋势40% + 主力20% + 题材20% + 动量20%。排雷：净利润同比 < -50% 直接过滤。
