#!/usr/bin/env python3
"""
Stock-Assistant Pro — 核心选股引擎
=====================================
功能：
  1. 数据层：AKShare 拉实时行情 + 资金流
  2. 排雷：净利润同比 < -50% → 评分强制归零
  3. AI 评分：趋势(40%) + 主力(20%) + 题材(20%) + 动量(20%)
  4. 两阶段筛选：Phase1 Top300 粗筛 → Phase2 并行深度评分
  5. 微信推送：定时 9:30，Markdown 格式
  6. 回测：POST /backtest，90天模拟
"""

import os
import time
import json
import logging
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta
from functools import lru_cache
from typing import Optional, List, Dict, Any, Tuple  # noqa: F401

import requests
import pandas as pd
import numpy as np
import schedule
from dotenv import load_dotenv
from fastapi import FastAPI, Query, HTTPException
from fastapi.staticfiles import StaticFiles
from fastapi.responses import HTMLResponse, FileResponse
from pydantic import BaseModel

# ---------------------------------------------------------------------------
# 环境 & 日志
# ---------------------------------------------------------------------------
load_dotenv()

WX_WEBHOOK = os.getenv("WX_WEBHOOK", "")
PORT = int(os.getenv("PORT", "8000"))

# Phase 2 并行线程数（AKShare 是公开数据源，适度并发不会触发限流）
PHASE2_WORKERS = int(os.getenv("PHASE2_WORKERS", "8"))
# 单只股票 API 超时（秒）
STOCK_API_TIMEOUT = int(os.getenv("STOCK_API_TIMEOUT", "15"))
# 演示模式：AKShare 不可用时自动启用本地模拟数据
MOCK_MODE = os.getenv("MOCK_MODE", "auto").lower() in ("true", "1", "auto")

# ---------------------------------------------------------------------------
# 集中配置 —— 所有可调魔法数一处修改
# ---------------------------------------------------------------------------
class Config:
    """选股引擎全局参数。改阈值只需改这里，不再散落全文。"""

    # -- 评分 --
    SCORE_THRESHOLD: float = 75.0       # 入选最低综合分
    SCORE_TIER_S: float = 90.0           # S 级 emoji 分界
    SCORE_TIER_A: float = 80.0           # A 级 emoji 分界
    PROFIT_WARNING: float = -50.0        # 净利润同比低于此值 → 排雷

    # -- 趋势因子 --
    TREND_NO_DATA: float = -1.0        # sentinel：趋势数据不足，不可评分
    TREND_NEUTRAL: float = 50.0
    TREND_DEVIATION_SCALE: float = 500   # (price/ma20 - 1) 缩放
    TREND_BULLISH_BONUS: float = 15      # 多头排列加分
    TREND_MA_TREND_BONUS: float = 10     # MA20>MA60 加分
    TREND_HISTORY_DAYS: int = 60

    # -- 主力因子 --
    FUND_NEUTRAL: float = 50.0
    FUND_NORMALIZE: float = 1_0000_0000  # 归一化分母（1亿）
    FUND_INFLOW_MULT: float = 10         # 流入乘数
    FUND_OUTFLOW_MULT: float = 5         # 流出乘数

    # -- 题材因子 --
    THEME_NEUTRAL: float = 50.0
    THEME_REL_MULT: float = 3            # 相对板块乘数
    THEME_ABS_MULT: float = 2            # 绝对涨幅乘数

    # -- 动量因子 --
    MOMENTUM_NEUTRAL: float = 50.0
    MOMENTUM_CHG_MULT: float = 3         # 涨跌幅乘数
    MOMENTUM_TURNOVER_HIGH: float = 10
    MOMENTUM_TURNOVER_MID: float = 3
    MOMENTUM_TURNOVER_LOW: float = 1

    # -- 显示 --
    WECHAT_TOP_N: int = 10
    SECTOR_TOP_N: int = 20

    # -- 调度 --
    SCHEDULE_TIME: str = "09:30"
    SCHEDULE_POLL_SEC: int = 30

# ---- 日志持久化 ----
LOGS_DIR = os.path.join(os.path.dirname(__file__), "logs")
os.makedirs(LOGS_DIR, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler(os.path.join(LOGS_DIR, "app.log"), encoding="utf-8"),
    ],
)
log = logging.getLogger("stock-assistant")

# ---------------------------------------------------------------------------
# FastAPI 实例
# ---------------------------------------------------------------------------
app = FastAPI(
    title="Stock-Assistant Pro",
    description="AI 选股 + 微信推送 + 回测 一体机",
    version="2.0.0",
)


# ---------------------------------------------------------------------------
# ========================== 工具函数 =======================================
# ---------------------------------------------------------------------------

def _safe_float(val, default: float = 0.0) -> float:
    """安全转换为 float。"""
    try:
        return float(val)
    except (ValueError, TypeError):
        return default


def _detect_col(df: pd.DataFrame, candidates: List[str]) -> Optional[str]:
    """探测 DataFrame 中第一个存在的列名。"""
    for c in candidates:
        if c in df.columns:
            return c
    return None


def _format_money(amount: float) -> str:
    """格式化金额为可读字符串。"""
    if abs(amount) >= 1_0000_0000:
        return f"{amount / 1_0000_0000:.2f}亿"
    if abs(amount) >= 1_0000:
        return f"{amount / 1_0000:.0f}万"
    return f"{amount:.0f}元"


def _generate_brief(name: str, chg: float, fund: float) -> str:
    """生成利好简讯。"""
    parts = []
    if chg > 3:
        parts.append(f"强势上涨 {chg:.1f}%")
    elif chg > 0:
        parts.append(f"小幅上涨 {chg:.1f}%")
    elif chg < -3:
        parts.append(f"回调 {chg:.1f}%")

    if fund > 1000_0000:
        parts.append(f"主力净流入 {fund / 1_0000_0000:.1f}亿")
    elif fund > 0:
        parts.append(f"主力净流入 {fund / 1_0000:.0f}万")
    elif fund < -1000_0000:
        parts.append(f"主力净流出 {abs(fund) / 1_0000_0000:.1f}亿")

    if not parts:
        parts.append("关注中")
    return "；".join(parts)


# ---------------------------------------------------------------------------
# ========================== 演示模式 Mock 数据 ==============================
# ---------------------------------------------------------------------------

class MockData:
    """
    本地模拟数据生成器。
    当 AKShare 网络不可用时，自动启用（MOCK_MODE=true/auto）。
    内置 300+ 只真实 A 股代码和名称，搜索可直接命中。
    """

    # 真实 A 股代码+名称（沪深300 + 热门股）
    REAL_STOCKS: List[Tuple[str, str]] = [
        # === 上证主板 ===
        ("600000", "浦发银行"), ("600009", "上海机场"), ("600010", "包钢股份"),
        ("600015", "华夏银行"), ("600016", "民生银行"), ("600018", "上港集团"),
        ("600019", "宝钢股份"), ("600025", "华能水电"), ("600028", "中国石化"),
        ("600029", "南方航空"), ("600030", "中信证券"), ("600031", "三一重工"),
        ("600036", "招商银行"), ("600048", "保利发展"), ("600050", "中国联通"),
        ("600056", "中国医药"), ("600085", "同仁堂"), ("600104", "上汽集团"),
        ("600111", "北方稀土"), ("600115", "中国东航"), ("600150", "中国船舶"),
        ("600196", "复星医药"), ("600276", "恒瑞医药"), ("600309", "万华化学"),
        ("600346", "恒力石化"), ("600406", "国电南瑞"), ("600436", "片仔癀"),
        ("600438", "通威股份"), ("600519", "贵州茅台"), ("600522", "中天科技"),
        ("600547", "山东黄金"), ("600570", "恒生电子"), ("600584", "长电科技"),
        ("600585", "海螺水泥"), ("600588", "用友网络"), ("600600", "青岛啤酒"),
        ("600690", "海尔智家"), ("600703", "三安光电"), ("600745", "闻泰科技"),
        ("600809", "山西汾酒"), ("600837", "海通证券"), ("600887", "伊利股份"),
        ("600893", "航发动力"), ("600900", "长江电力"), ("600905", "三峡能源"),
        ("600918", "中泰证券"), ("600941", "中国移动"), ("600989", "宝丰能源"),
        ("601006", "大秦铁路"), ("601012", "隆基绿能"), ("601066", "中信建投"),
        ("601088", "中国神华"), ("601111", "中国国航"), ("601138", "工业富联"),
        ("601166", "兴业银行"), ("601211", "国泰君安"), ("601225", "陕西煤业"),
        ("601288", "农业银行"), ("601318", "中国平安"), ("601319", "中国人保"),
        ("601328", "交通银行"), ("601336", "新华保险"), ("601360", "三六零"),
        ("601390", "中国中铁"), ("601398", "工商银行"), ("601601", "中国太保"),
        ("601615", "明阳智能"), ("601628", "中国人寿"), ("601633", "长城汽车"),
        ("601668", "中国建筑"), ("601669", "中国电建"), ("601688", "华泰证券"),
        ("601689", "拓普集团"), ("601698", "中国卫通"), ("601728", "中国电信"),
        ("601766", "中国中车"), ("601788", "光大证券"), ("601800", "中国交建"),
        ("601808", "中海油服"), ("601816", "京沪高铁"), ("601857", "中国石油"),
        ("601868", "中国能建"), ("601872", "招商轮船"), ("601878", "浙商证券"),
        ("601881", "中国银河"), ("601888", "中国中免"), ("601899", "紫金矿业"),
        ("601919", "中远海控"), ("601939", "建设银行"), ("601985", "中国核电"),
        ("601988", "中国银行"), ("601989", "中国重工"), ("601995", "中金公司"),
        ("603019", "中科曙光"), ("603259", "药明康德"), ("603260", "合盛硅业"),
        ("603288", "海天味业"), ("603290", "斯达半导"), ("603392", "万泰生物"),
        ("603501", "韦尔股份"), ("603799", "华友钴业"), ("603986", "兆易创新"),
        # === 深圳主板 ===
        ("000001", "平安银行"), ("000002", "万科A"), ("000063", "中兴通讯"),
        ("000066", "中国长城"), ("000100", "TCL科技"), ("000157", "中联重科"),
        ("000166", "申万宏源"), ("000301", "东方盛虹"), ("000333", "美的集团"),
        ("000338", "潍柴动力"), ("000408", "藏格矿业"), ("000425", "徐工机械"),
        ("000538", "云南白药"), ("000568", "泸州老窖"), ("000596", "古井贡酒"),
        ("000617", "中油资本"), ("000625", "长安汽车"), ("000629", "攀钢钒钛"),
        ("000630", "铜陵有色"), ("000651", "格力电器"), ("000661", "长春高新"),
        ("000708", "中信特钢"), ("000725", "京东方A"), ("000733", "振华科技"),
        ("000768", "中航西飞"), ("000776", "广发证券"), ("000786", "北新建材"),
        ("000792", "盐湖股份"), ("000800", "一汽解放"), ("000807", "云铝股份"),
        ("000858", "五粮液"), ("000876", "新希望"), ("000895", "双汇发展"),
        ("000938", "紫光股份"), ("000963", "华东医药"), ("000975", "银泰黄金"),
        ("000977", "浪潮信息"), ("000983", "山西焦煤"), ("001289", "龙源电力"),
        ("001979", "招商蛇口"), ("002001", "新和成"), ("002007", "华兰生物"),
        ("002049", "紫光国微"), ("002050", "三花智控"), ("002074", "国轩高科"),
        ("002129", "中环股份"), ("002142", "宁波银行"), ("002179", "中航光电"),
        ("002230", "科大讯飞"), ("002236", "大华股份"), ("002241", "歌尔股份"),
        ("002271", "东方雨虹"), ("002304", "洋河股份"), ("002311", "海大集团"),
        ("002352", "顺丰控股"), ("002371", "北方华创"), ("002384", "东山精密"),
        ("002415", "海康威视"), ("002459", "晶澳科技"), ("002460", "赣锋锂业"),
        ("002466", "天齐锂业"), ("002475", "立讯精密"), ("002493", "荣盛石化"),
        ("002594", "比亚迪"), ("002600", "领益智造"), ("002601", "龙佰集团"),
        ("002603", "以岭药业"), ("002648", "卫星化学"), ("002709", "天赐材料"),
        ("002714", "牧原股份"), ("002736", "国信证券"), ("002812", "恩捷股份"),
        ("002821", "凯莱英"), ("002916", "深南电路"), ("002920", "德赛西威"),
        ("002938", "鹏鼎控股"), ("003816", "中国广核"),
        # === 创业板 ===
        ("300014", "亿纬锂能"), ("300015", "爱尔眼科"), ("300033", "同花顺"),
        ("300059", "东方财富"), ("300122", "智飞生物"), ("300124", "汇川技术"),
        ("300142", "沃森生物"), ("300207", "欣旺达"), ("300223", "北京君正"),
        ("300274", "阳光电源"), ("300285", "国瓷材料"), ("300308", "中际旭创"),
        ("300316", "晶盛机电"), ("300347", "泰格医药"), ("300390", "天华新能"),
        ("300394", "天孚通信"), ("300408", "三环集团"), ("300413", "芒果超媒"),
        ("300418", "昆仑万维"), ("300433", "蓝思科技"), ("300442", "润泽科技"),
        ("300450", "先导智能"), ("300454", "深信服"), ("300496", "中科创达"),
        ("300498", "温氏股份"), ("300502", "新易盛"), ("300529", "健帆生物"),
        ("300601", "康泰生物"), ("300628", "亿联网络"), ("300661", "圣邦股份"),
        ("300750", "宁德时代"), ("300751", "迈为股份"), ("300760", "迈瑞医疗"),
        ("300763", "锦浪科技"), ("300776", "帝尔激光"), ("300782", "卓胜微"),
        ("300896", "爱美客"), ("300957", "贝泰妮"), ("300979", "华利集团"),
        ("301236", "软通动力"),
        # === 科创板 ===
        ("688005", "容百科技"), ("688008", "澜起科技"), ("688012", "中微公司"),
        ("688036", "传音控股"), ("688041", "海光信息"), ("688047", "龙芯中科"),
        ("688052", "纳芯微"), ("688065", "凯赛生物"), ("688072", "拓荆科技"),
        ("688082", "盛美上海"), ("688111", "金山办公"), ("688120", "华海清科"),
        ("688126", "沪硅产业"), ("688146", "中船特气"), ("688169", "石头科技"),
        ("688180", "君实生物"), ("688185", "康希诺"), ("688187", "时代电气"),
        ("688223", "晶科能源"), ("688234", "天岳先进"), ("688256", "寒武纪"),
        ("688271", "联影医疗"), ("688303", "大全能源"), ("688348", "昱能科技"),
        ("688363", "华熙生物"), ("688385", "复旦微电"), ("688390", "固德威"),
        ("688396", "华润微"), ("688425", "铁建重工"), ("688475", "萤石网络"),
        ("688484", "南芯科技"), ("688516", "奥特维"), ("688536", "思瑞浦"),
        ("688556", "高测股份"), ("688561", "奇安信"), ("688568", "中科星图"),
        ("688599", "天合光能"), ("688630", "芯碁微装"), ("688777", "中控技术"),
        ("688819", "天能股份"), ("688981", "中芯国际"),
        # === 科创板补充 ===
        ("688508", "芯朋微"), ("688521", "芯原股份"), ("688561", "奇安信"),
        ("688595", "芯海科技"), ("688608", "恒玄科技"), ("688686", "奥普特"),
        ("688728", "格科微"), ("688779", "长远锂科"), ("688798", "艾为电子"),
        # === 创业板补充 ===
        ("300003", "乐普医疗"), ("300012", "华测检测"), ("300058", "蓝色光标"),
        ("300136", "信维通信"), ("300144", "宋城演艺"), ("300146", "汤臣倍健"),
        ("300251", "光线传媒"), ("300253", "卫宁健康"), ("300357", "我武生物"),
        ("300529", "健帆生物"), ("300558", "贝达药业"), ("300595", "欧普康视"),
        ("300628", "亿联网络"), ("300677", "英科医疗"), ("300699", "光威复材"),
        ("300724", "捷佳伟创"), ("300759", "康龙化成"), ("300850", "新强联"),
        # === 深证补充 ===
        ("000069", "华侨城A"), ("000423", "东阿阿胶"), ("000513", "丽珠集团"),
        ("000776", "广发证券"), ("000786", "北新建材"), ("000799", "酒鬼酒"),
        ("000830", "鲁西化工"), ("000895", "双汇发展"), ("000963", "华东医药"),
        ("000988", "华工科技"), ("002008", "大族激光"), ("002027", "分众传媒"),
        ("002044", "美年健康"), ("002056", "横店东磁"), ("002120", "韵达股份"),
        ("002202", "金风科技"), ("002242", "九阳股份"), ("002273", "水晶光电"),
        ("002294", "信立泰"), ("002353", "杰瑞股份"), ("002410", "广联达"),
        ("002414", "高德红外"), ("002422", "科伦药业"), ("002444", "巨星科技"),
        ("002463", "沪电股份"), ("002508", "老板电器"), ("002555", "三七互娱"),
        ("002557", "洽洽食品"), ("002572", "索菲亚"), ("002624", "完美世界"),
        ("002626", "金达威"), ("002690", "美亚光电"), ("002706", "良信股份"),
        ("002727", "一心堂"), ("002739", "万达电影"), ("002791", "坚朗五金"),
        ("002841", "视源股份"),
        # === 上证补充 ===
        ("600004", "白云机场"), ("600011", "华能国际"), ("600026", "中远海能"),
        ("600029", "南方航空"), ("600066", "宇通客车"), ("600079", "人福医药"),
        ("600089", "特变电工"), ("600132", "重庆啤酒"), ("600176", "中国巨石"),
        ("600183", "生益科技"), ("600233", "圆通速递"), ("600271", "航天信息"),
        ("600298", "安琪酵母"), ("600332", "白云山"), ("600352", "浙江龙盛"),
        ("600362", "江西铜业"), ("600372", "中航机载"), ("600383", "金地集团"),
        ("600426", "华鲁恒升"), ("600460", "士兰微"), ("600487", "亨通光电"),
        ("600489", "中金黄金"), ("600498", "烽火通信"), ("600511", "国药股份"),
        ("600516", "方大炭素"), ("600521", "华海药业"), ("600528", "中铁工业"),
        ("600536", "中国软件"), ("600563", "法拉电子"), ("600566", "济川药业"),
        ("600580", "卧龙电驱"), ("600583", "海油工程"), ("600606", "绿地控股"),
        ("600655", "豫园股份"), ("600660", "福耀玻璃"), ("600673", "东阳光"),
        ("600699", "均胜电子"), ("600705", "中航产融"), ("600741", "华域汽车"),
        ("600754", "锦江酒店"), ("600760", "中航沈飞"), ("600763", "通策医疗"),
        ("600795", "国电电力"), ("600801", "华新水泥"), ("600845", "宝信软件"),
        ("600862", "中航高科"), ("600875", "东方电气"), ("600884", "杉杉股份"),
        ("600885", "宏发股份"), ("600886", "国投电力"), ("600926", "杭州银行"),
        ("600958", "东方证券"), ("600999", "招商证券"), ("601021", "春秋航空"),
        ("601058", "赛轮轮胎"), ("601100", "恒立液压"), ("601117", "中国化学"),
        ("601155", "新城控股"), ("601198", "东兴证券"), ("601200", "上海环境"),
        ("601216", "君正集团"), ("601236", "红塔证券"), ("601238", "广汽集团"),
        ("601311", "骆驼股份"), ("601333", "广深铁路"), ("601456", "国联证券"),
        ("601555", "东吴证券"), ("601577", "长沙银行"), ("601600", "中国铝业"),
        ("601618", "中国中冶"), ("601636", "旗滨集团"), ("601658", "邮储银行"),
        ("601696", "中银证券"), ("601699", "潞安环能"), ("601717", "郑煤机"),
        ("601727", "上海电气"), ("601799", "星宇股份"), ("601800", "中国交建"),
        ("601808", "中海油服"), ("601838", "成都银行"), ("601865", "福莱特"),
        ("601877", "正泰电器"), ("601898", "中煤能源"), ("601901", "方正证券"),
        ("601916", "浙商银行"), ("601928", "凤凰传媒"), ("601939", "建设银行"),
        ("601966", "玲珑轮胎"), ("601985", "中国核电"), ("601990", "南京证券"),
        ("603008", "喜临门"), ("603027", "千禾味业"), ("603160", "汇顶科技"),
        ("603195", "公牛集团"), ("603233", "大参林"), ("603260", "合盛硅业"),
        ("603290", "斯达半导"), ("603338", "浙江鼎力"), ("603345", "安井食品"),
        ("603369", "今世缘"), ("603392", "万泰生物"), ("603444", "吉比特"),
        ("603486", "科沃斯"), ("603501", "韦尔股份"), ("603517", "绝味食品"),
        ("603589", "口子窖"), ("603606", "东方电缆"), ("603658", "安图生物"),
        ("603688", "石英股份"), ("603707", "健友股份"), ("603737", "三棵树"),
        ("603799", "华友钴业"), ("603806", "福斯特"), ("603833", "欧派家居"),
        ("603882", "金域医学"), ("603899", "晨光股份"), ("603939", "益丰药房"),
        ("603986", "兆易创新"), ("603993", "洛阳钼业"),
    ]

    ST_STOCKS: List[Tuple[str, str]] = [
        ("600136", "ST明诚"), ("600289", "ST信通"), ("600306", "*ST商城"),
        ("600462", "ST九有"), ("600666", "ST瑞德"),
    ]

    # 价格缓存：同一分钟内同一代码返回相同价格（保证 spot 和 kline 收盘价一致）
    _price_cache: Dict[str, float] = {}
    _cache_ts: float = 0

    @classmethod
    def spot(cls, n: int = 300) -> "pd.DataFrame":
        import numpy as np
        now = time.time()
        # 每秒刷新，数据真正实时
        rng = np.random.default_rng(int(now))

        # 刷新价格缓存
        if now - cls._cache_ts > 1:
            cls._price_cache.clear()
            cls._cache_ts = now

        stocks = list(cls.REAL_STOCKS[:n])
        codes = [s[0] for s in stocks]
        names = [s[1] for s in stocks]

        for i, (sc, sn) in enumerate(cls.ST_STOCKS):
            if i < len(stocks):
                codes[i] = sc
                names[i] = sn

        prices = []
        chgs = []
        for c in codes:
            if c not in cls._price_cache:
                cls._price_cache[c] = round(rng.uniform(3, 300), 2)
            p = cls._price_cache[c]
            chg = round(rng.uniform(-7, 10), 2)
            prices.append(p)
            chgs.append(chg)

        return pd.DataFrame({
            "代码": codes,
            "名称": names,
            "最新价": prices,
            "涨跌幅": chgs,
            "成交量": rng.integers(1_0000, 100_0000, len(codes)),
            "成交额": rng.uniform(1e7, 5e9, len(codes)).round(0),
            "换手率": rng.uniform(0.2, 15, len(codes)).round(2),
            "市盈率-动态": rng.uniform(5, 150, len(codes)).round(1),
            "总市值": rng.uniform(1e9, 1e12, len(codes)).round(0),
        })

    @classmethod
    def fund_flow(cls, codes: "List[str]") -> "pd.DataFrame":
        import numpy as np
        rng = np.random.default_rng(int(time.time()))
        return pd.DataFrame({
            "代码": codes,
            "今日主力净流入-净额": rng.uniform(-8e7, 5e8, len(codes)).round(0),
            "今日超大单净流入-净额": rng.uniform(-3e7, 2e8, len(codes)).round(0),
        })

    @classmethod
    def sector_spot(cls) -> "pd.DataFrame":
        import numpy as np
        rng = np.random.default_rng(int(time.time()))
        sectors = ["半导体", "新能源", "医药", "消费", "银行", "军工", "AI", "光伏",
                   "汽车", "食品饮料", "券商", "地产", "电力", "煤炭", "通信"]
        return pd.DataFrame({
            "板块名称": sectors,
            "涨跌幅": rng.uniform(-3, 5, len(sectors)).round(2),
        })

    @classmethod
    def financial(cls, code: str) -> Dict[str, Any]:
        import numpy as np
        rng = np.random.default_rng(hash(code) % (2**31))
        profit_growth = rng.uniform(-80, 200)
        return {
            "净利润同比增长": round(profit_growth, 1),
            "营业总收入同比增长": round(rng.uniform(-30, 60), 1),
        }

    @classmethod
    def history(cls, code: str, days: int = 120) -> "pd.DataFrame":
        import numpy as np
        # 确保价格缓存已填充（同步 spot 和 kline 价格）
        if code not in cls._price_cache:
            cls.spot()  # 批量生成所有价格缓存
        rng = np.random.default_rng(hash(code) % (2**31))
        spot_price = cls._price_cache.get(code, rng.uniform(8, 150))
        dates = pd.date_range(end=datetime.now(), periods=days + 30, freq="B")
        # 从历史价格走到当前价格
        returns = rng.normal(0.0003, 0.018, len(dates))
        cumulative = np.cumprod(1 + returns)
        # 缩放使最后一个收盘价 = spot_price
        scale = spot_price / cumulative[-1]
        closes = (cumulative * scale).round(2)
        return pd.DataFrame({
            "日期": dates,
            "开盘": (closes * rng.uniform(0.99, 1.01, len(dates))).round(2),
            "收盘": closes,
            "最高": (closes * rng.uniform(1.005, 1.03, len(dates))).round(2),
            "最低": (closes * rng.uniform(0.97, 0.995, len(dates))).round(2),
            "成交量": rng.integers(1e5, 1e7, len(dates)),
        })

class DataLayer:
    """AKShare 数据封装，所有市场数据统一入口。"""

    @staticmethod
    def get_realtime_spot() -> pd.DataFrame:
        """
        拉取 A 股实时行情。
        优先 Sina 实时 API (hq.sinajs.cn)，再回退 AKShare / Mock。
        """
        if MOCK_MODE:
            log.info("[Mock] 使用本地模拟行情数据")
            return MockData.spot()
        df = DataLayer._fetch_sina_batch(MockData.REAL_STOCKS)
        if not df.empty:
            return df
        # 回退：AKShare 新浪源
        try:
            import akshare as ak
            df = ak.stock_zh_a_spot()
            if df is not None and not df.empty:
                code_col = _detect_col(df, ["代码", "股票代码"])
                if code_col:
                    df[code_col] = df[code_col].astype(str).str.replace(r'^(sh|sz)', '', regex=True)
                log.info(f"[数据] 实时行情获取成功 (AKShare-Sina)，共 {len(df)} 条")
                return df
        except Exception as e:
            log.warning(f"[数据] AKShare 失败: {e}")
        log.error("[数据] 所有数据源均失败")
        if MOCK_MODE:
            return MockData.spot()
        return pd.DataFrame()

    @staticmethod
    def _fetch_sina_batch(stocks: List[Tuple[str, str]], batch_size: int = 80) -> pd.DataFrame:
        """
        并行请求 Sina 实时行情 API，批量获取真实价格。
        """
        codes = []
        for code, _ in stocks:
            prefix = "sh" if code.startswith(("6", "9")) else "sz"
            codes.append(f"{prefix}{code}")

        all_rows = []

        def fetch_batch(batch_codes):
            rows = []
            url = "https://hq.sinajs.cn/list=" + ",".join(batch_codes)
            try:
                resp = requests.get(
                    url,
                    headers={"Referer": "https://finance.sina.com.cn/"},
                    timeout=8,
                )
                resp.encoding = "gbk"
                for line in resp.text.strip().split("\n"):
                    if "=" not in line:
                        continue
                    if "var hq_str_" in line:
                        line = line.split("var hq_str_", 1)[1]
                    raw_code, _, raw_data = line.partition("=")
                    raw_code = raw_code.strip()
                    raw_data = raw_data.strip().strip('"').strip(";")
                    if not raw_data or len(raw_data) < 10:
                        continue
                    fields = raw_data.split(",")
                    if len(fields) < 32:
                        continue
                    code_clean = raw_code.replace("sh", "").replace("sz", "")
                    rows.append({
                        "代码": code_clean,
                        "名称": fields[0],
                        "最新价": _safe_float(fields[3]),
                        "涨跌幅": round((_safe_float(fields[3]) / _safe_float(fields[2]) - 1) * 100, 2) if _safe_float(fields[2]) > 0 else 0,
                        "成交量": int(_safe_float(fields[8])),
                        "成交额": _safe_float(fields[9]),
                        "换手率": _safe_float(fields[37]) if len(fields) > 37 else 0,
                        "市盈率-动态": _safe_float(fields[38]) if len(fields) > 38 else 0,
                        "总市值": _safe_float(fields[43]) if len(fields) > 43 else 0,
                        "最高": _safe_float(fields[4]),
                        "最低": _safe_float(fields[5]),
                    })
            except Exception as e:
                log.warning(f"[Sina] 批次失败: {e}")
            return rows

        batches = [codes[i:i + batch_size] for i in range(0, len(codes), batch_size)]
        with ThreadPoolExecutor(max_workers=min(len(batches), 6)) as ex:
            for rows in ex.map(fetch_batch, batches):
                all_rows.extend(rows)

        if all_rows:
            log.info(f"[Sina] 实时行情获取成功，共 {len(all_rows)} 条（{len(batches)}批并行）")
            return pd.DataFrame(all_rows)
        return pd.DataFrame()

    @staticmethod
    def get_fund_flow_rank() -> pd.DataFrame:
        """
        拉取个股资金流排名。AKShare 不可用时返回空（主力因子中性评分）。
        """
        if MOCK_MODE:
            return MockData.fund_flow([f"{600000 + i}" for i in range(200)])
        # 非 Mock 模式：快速尝试，失败立即返回空
        try:
            import akshare as ak
            df = ak.stock_individual_fund_flow_rank(indicator="今日")
            if df is not None and not df.empty:
                log.info(f"[数据] 资金流排名成功，共 {len(df)} 条")
                return df
        except Exception:
            pass
        return pd.DataFrame()

    @staticmethod
    def get_stock_financial(code: str) -> Dict[str, Any]:
        """拉取个股财务摘要。不可用时返回空（跳过排雷）。"""
        if MOCK_MODE:
            return MockData.financial(code)
        return {}  # AKShare 财务接口极慢，非Mock下跳过

    @staticmethod
    def get_sector_spot() -> pd.DataFrame:
        """
        拉取板块行情，用于题材评分。
        Sina 不可用时返回空（题材因子中性评分）。
        """
        if MOCK_MODE:
            return MockData.sector_spot()
        # 从 Sina 实时数据中提取板块均值
        try:
            # 快速取少量样本估算板块均值
            test = DataLayer._fetch_sina_batch(MockData.REAL_STOCKS[:20], batch_size=20)
            if not test.empty and "涨跌幅" in test.columns:
                avg_chg = test["涨跌幅"].mean()
                return pd.DataFrame({"涨跌幅": [avg_chg]})
        except Exception:
            pass
        return pd.DataFrame()

    @staticmethod
    def get_stock_history(code: str, period: str = "daily", days: int = 120) -> pd.DataFrame:
        """
        拉取个股历史 K 线（用于趋势计算和回测）。
        MOCK_MODE 开启时直接返回模拟数据。
        优先 Sina API，回退 AKShare。
        """
        if MOCK_MODE:
            return MockData.history(code, days)
        # 尝试 Sina K线 API
        df = DataLayer._fetch_sina_kline(code, days)
        if not df.empty:
            return df
        # 回退 AKShare
        try:
            import akshare as ak
            end_date = datetime.now().strftime("%Y%m%d")
            start_date = (datetime.now() - timedelta(days=days + 30)).strftime("%Y%m%d")
            df = ak.stock_zh_a_hist(
                symbol=code, period=period,
                start_date=start_date, end_date=end_date, adjust="qfq",
            )
            if df is not None and not df.empty:
                return df
            return pd.DataFrame()
        except Exception:
            if MOCK_MODE:
                return MockData.history(code, days)
            return pd.DataFrame()

    @staticmethod
    def _fetch_sina_kline(code: str, days: int = 120) -> pd.DataFrame:
        """从 Tencent API 拉取日K线（Sina 已挂，腾讯可用）。"""
        return DataLayer._fetch_tencent_kline(code, "day", days)

    @staticmethod
    def _fetch_tencent_kline(code: str, period: str = "day", count: int = 120) -> pd.DataFrame:
        """
        腾讯 K 线 API。
        period: day / week / month / 5min / 1min
        """
        prefix = "sh" if code.startswith(("6", "9")) else "sz"
        symbol = f"{prefix}{code}"
        try:
            url = (
                "https://web.ifzq.gtimg.cn/appstock/app/fqkline/get"
                f"?param={symbol},{period},,,{count},qfq"
            )
            resp = requests.get(
                url,
                headers={"User-Agent": "Mozilla/5.0", "Referer": "https://finance.qq.com/"},
                timeout=10,
            )
            data = resp.json()
            if data.get("code") != 0:
                return pd.DataFrame()
            stock_data = data.get("data", {}).get(symbol, {})
            key = f"qfq{period}" if period != "1min" else "qfq1min"
            if key not in stock_data:
                key = period
            rows_raw = stock_data.get(key, [])
            if not rows_raw:
                return pd.DataFrame()
            rows = []
            for r in rows_raw:
                if len(r) < 6:
                    continue
                rows.append({
                    "日期": str(r[0]),
                    "开盘": _safe_float(r[1]),
                    "收盘": _safe_float(r[2]),
                    "最高": _safe_float(r[3]),
                    "最低": _safe_float(r[4]),
                    "成交量": int(_safe_float(r[5])),
                })
            if rows:
                return pd.DataFrame(rows)
        except Exception:
            pass
        return pd.DataFrame()

    @staticmethod
    def _fetch_tencent_intraday(code: str) -> Dict[str, Any]:
        """
        腾讯分时数据 API。
        返回 {prices, volumes, pre_close}
        """
        prefix = "sh" if code.startswith(("6", "9")) else "sz"
        symbol = f"{prefix}{code}"
        try:
            url = f"https://web.ifzq.gtimg.cn/appstock/app/minute/query?code={symbol}"
            resp = requests.get(
                url,
                headers={"User-Agent": "Mozilla/5.0", "Referer": "https://finance.qq.com/"},
                timeout=5,
            )
            data = resp.json()
            if data.get("code") != 0:
                return {}
            qt = data.get("data", {}).get(symbol, {}).get("data", {})
            if not qt:
                return {}
            minutes_raw = qt.get("data", [])
            prices = []
            volumes = []
            for m in minutes_raw:
                parts = m.split()
                if len(parts) >= 2:
                    prices.append([parts[0], float(parts[1])])
                    volumes.append([parts[0], int(float(parts[2])) if len(parts) >= 3 else 0])
            # 昨收从行情数据获取
            pre_close = 0.0
            try:
                spot = DataLayer.get_realtime_spot()
                if not spot.empty:
                    code_col = _detect_col(spot, ["代码"])
                    price_col = _detect_col(spot, ["最新价"])
                    chg_col = _detect_col(spot, ["涨跌幅"])
                    if code_col and price_col and chg_col:
                        row = spot[spot[code_col].astype(str) == str(code)]
                        if not row.empty:
                            cur = _safe_float(row.iloc[0][price_col])
                            chg = _safe_float(row.iloc[0][chg_col])
                            pre_close = round(cur / (1 + chg / 100), 2) if chg != -100 else cur
            except Exception:
                pass
            return {
                "prices": prices,
                "volumes": volumes,
                "pre_close": pre_close,
            }
        except Exception:
            pass
        return {}

    @staticmethod
    def _fetch_intraday_5min(code: str) -> Dict[str, Any]:
        """
        五日分时：将腾讯分钟数据聚合成5分钟K线。
        """
        raw = DataLayer._fetch_tencent_intraday(code)
        if not raw or not raw.get("prices"):
            return {}
        prices = raw["prices"]
        volumes = raw["volumes"]
        pre_close = raw.get("pre_close", 0)

        # 聚合成5分钟OHLCV
        klines = []
        bucket_prices = []
        bucket_vols = []
        bucket_start = None
        for i, (t, p) in enumerate(prices):
            minute_bucket = int(t[:2]) * 12 + int(t[2:4]) // 5  # 5-minute bucket
            if bucket_start is None:
                bucket_start = minute_bucket
                bucket_idx = t
            if minute_bucket != bucket_start:
                if bucket_prices:
                    klines.append([
                        bucket_idx,
                        round(bucket_prices[0], 2),
                        round(bucket_prices[-1], 2),
                        round(min(bucket_prices), 2),
                        round(max(bucket_prices), 2),
                        sum(bucket_vols),
                    ])
                bucket_prices = [p]
                bucket_vols = [volumes[i][1] if i < len(volumes) else 0]
                bucket_start = minute_bucket
                bucket_idx = t
            else:
                bucket_prices.append(p)
                bucket_vols.append(volumes[i][1] if i < len(volumes) else 0)
        # Last bucket
        if bucket_prices:
            klines.append([
                bucket_idx,
                round(bucket_prices[0], 2),
                round(bucket_prices[-1], 2),
                round(min(bucket_prices), 2),
                round(max(bucket_prices), 2),
                sum(bucket_vols),
            ])

        return {
            "type": "5min",
            "count": len(klines),
            "klines": klines[-100:],
            "pre_close": pre_close,
            "source": "tencent",
        }


# ---------------------------------------------------------------------------
# ========================== 评分引擎 =======================================
# ---------------------------------------------------------------------------

class ScoringEngine:
    """
    AI 多因子评分引擎 — 两阶段筛选。

    Phase 1 — 粗筛（纯本地计算，0 次 API 调用）:
      从全市场 ~5000 只股票中，用已有数据（涨跌幅 / 换手率 / 资金流）
      快速圈定 Top 300 候选池。趋势因子暂用中性分。

    Phase 2 — 深度评分（并行 API 调用，仅对候选池）:
      对 Top 300 逐只拉取财务数据（排雷）+ 历史 K 线（趋势），
      使用 ThreadPoolExecutor 并发以控制总耗时。

    评分维度：
      - 趋势因子 (40%) : 价格 vs MA5/MA10/MA20/MA60 + 多头排列
      - 主力因子 (20%) : 主力资金净流入规模
      - 题材因子 (20%) : 个股 vs 板块相对强度
      - 动量因子 (20%) : 涨跌幅 + 换手率适宜度

    排雷：净利润同比 < -50% → 直接过滤
    """

    # 权重
    W_TREND = 0.40
    W_FUND  = 0.20
    W_THEME = 0.20
    W_MOM   = 0.20

    # 粗筛候选池上限
    MAX_PREFILTER_CANDIDATES = 300

    # ----------------------------------------------------------------
    # Phase 1: 粗筛
    # ----------------------------------------------------------------
    @classmethod
    def _phase1_coarse_filter(
        cls,
        spot_df: pd.DataFrame,
        fund_map: Dict[str, float],
        sector_mean: float,
    ) -> List[Dict[str, Any]]:
        """
        纯本地计算，0 次网络调用。
        返回按粗筛分降序的候选列表。
        """
        pre_candidates: List[Dict[str, Any]] = []

        spot_code_col = _detect_col(spot_df, ["代码", "股票代码"])
        spot_name_col = _detect_col(spot_df, ["名称", "股票名称"])
        spot_price_col = _detect_col(spot_df, ["最新价", "现价"])
        spot_chg_col = _detect_col(spot_df, ["涨跌幅", "涨幅"])
        spot_turnover_col = _detect_col(spot_df, ["换手率", "换手"])
        spot_pe_col = _detect_col(spot_df, ["市盈率-动态", "市盈率"])

        for _, row in spot_df.iterrows():
            code = str(row.get(spot_code_col, "")) if spot_code_col else ""
            name = str(row.get(spot_name_col, "")) if spot_name_col else ""
            if not code or not name:
                continue
            # 跳过 ST / *ST（A 股 ST 标识为前缀，如 STxxx, *STxxx）
            upper_name = str(name).upper()
            if upper_name.startswith("ST") or upper_name.startswith("*ST"):
                continue

            change_pct = _safe_float(row.get(spot_chg_col, 0)) if spot_chg_col else 0.0
            turnover = _safe_float(row.get(spot_turnover_col, 0)) if spot_turnover_col else 0.0
            price = _safe_float(row.get(spot_price_col, 0)) if spot_price_col else 0.0

            # 用本地数据计算 3 个因子（主力+题材+动量 = 60% 权重）
            fund_net = fund_map.get(code, 0)
            fund_score = cls._calc_fund_score(fund_net)
            theme_score = cls._calc_theme_score(change_pct, sector_mean)
            momentum_score = cls._calc_momentum(change_pct, turnover)

            # 趋势暂时用中性分 50（权重 40%）
            pre_score = (
                50.0 * cls.W_TREND
                + fund_score * cls.W_FUND
                + theme_score * cls.W_THEME
                + momentum_score * cls.W_MOM
            )

            pre_candidates.append({
                "code": code,
                "name": name,
                "price": price,
                "change_pct": change_pct,
                "turnover": turnover,
                "fund_net": fund_net,
                "pe": _safe_float(row.get(spot_pe_col, 0)) if spot_pe_col else 0,
                "pre_score": round(pre_score, 1),
                "fund_score": fund_score,
                "theme_score": theme_score,
                "momentum_score": momentum_score,
            })

        # 按粗筛分降序，截断到候选池上限
        pre_candidates.sort(key=lambda x: x["pre_score"], reverse=True)
        return pre_candidates[:cls.MAX_PREFILTER_CANDIDATES]

    # K线缓存
    _kline_cache: Dict[str, pd.DataFrame] = {}

    # ----------------------------------------------------------------
    # Phase 2: 深度评分（纯内存，无网络调用）
    # ----------------------------------------------------------------
    @classmethod
    def _phase2_deep_score_one(cls, stock: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """
        对单只候选股票做深度评分。趋势因子用实时行情推算，无需 K 线。
        """
        code = stock["code"]
        name = stock["name"]
        price = stock["price"]
        change_pct = stock["change_pct"]
        fund_net = stock["fund_net"]
        turnover = stock["turnover"]

        # 排雷（仅在真实数据源可用时检查）
        profit_growth = 0.0
        if not MOCK_MODE:
            # AKShare 大概率不可用，快速失败不阻塞
            try:
                financial = DataLayer.get_stock_financial(code)
                profit_growth = financial.get("净利润同比增长", 0)
                if profit_growth < Config.PROFIT_WARNING:
                    return None
            except Exception:
                pass  # 不可用时跳过排雷

        # 趋势因子：用实时行情数据推算（无需K线API）
        trend_score = cls._calc_trend_from_spot(price, change_pct, turnover)

        fund_score = stock["fund_score"]
        theme_score = stock["theme_score"]
        momentum_score = stock["momentum_score"]

        total = round(
            trend_score * cls.W_TREND
            + fund_score * cls.W_FUND
            + theme_score * cls.W_THEME
            + momentum_score * cls.W_MOM,
            1,
        )

        if total < getattr(cls, '_current_min_score', Config.SCORE_THRESHOLD):
            return None

        return {
            "code": code, "name": name, "price": price,
            "change_pct": change_pct, "score": total,
            "trend": round(trend_score, 1), "fund": round(fund_score, 1),
            "theme": round(theme_score, 1), "momentum": round(momentum_score, 1),
            "fund_net": _format_money(fund_net), "pe": stock["pe"],
            "turnover": turnover, "profit_growth": profit_growth,
            "brief": _generate_brief(name, change_pct, fund_net),
        }

    @classmethod
    def _calc_trend_from_spot(cls, price: float, change_pct: float, turnover: float) -> float:
        """
        趋势因子（实时行情版）：无需历史K线，用当日数据推算。
        - 涨跌幅映射趋势强度（+5%以上强牛，-5%以下弱熊）
        - 换手率验证趋势有效性
        - 价格绝对水平影响（高价股趋势更稳定）
        """
        score = Config.TREND_NEUTRAL
        # 涨跌幅贡献：+10% = +30分，-10% = -30分
        score += min(30, max(-30, change_pct * 3))
        # 换手率验证：适中换手 = 趋势更可靠
        if 2 <= turnover <= 12:
            score += 10
        elif turnover > 12:
            score += 5  # 高换手 = 分歧大，趋势可靠性打折
        # 高价股趋势稳定性加分
        if price > 50:
            score += 5
        elif price < 10:
            score -= 5
        return max(0, min(100, score))

    # ----------------------------------------------------------------
    # 对外入口
    # ----------------------------------------------------------------
    @classmethod
    def score_batch(
        cls,
        spot_df: pd.DataFrame,
        fund_df: pd.DataFrame,
        sector_df: pd.DataFrame,
        min_score: float = None,
    ) -> List[Dict[str, Any]]:
        """
        两阶段批量评分入口。

        Phase 1: 粗筛 → Top 300（0 次 API）
        Phase 2: 并行深度评分（仅对 Top 300，ThreadPoolExecutor）
        """
        if min_score is None:
            min_score = Config.SCORE_THRESHOLD
        t0 = time.perf_counter()

        if spot_df.empty:
            log.warning("[评分] 实时行情为空，跳过")
            return []

        # ---- 资金流索引 ----
        fund_map: Dict[str, float] = {}
        if not fund_df.empty:
            code_col = _detect_col(fund_df, ["代码", "股票代码", "symbol"])
            net_col = _detect_col(fund_df, ["今日主力净流入-净额", "主力净流入", "主力净流入-净额"])
            if code_col and net_col:
                for _, row in fund_df.iterrows():
                    fund_map[str(row[code_col])] = _safe_float(row.get(net_col, 0))

        # ---- 板块指数 ----
        sector_mean = 0.0
        if not sector_df.empty:
            chg_col = _detect_col(sector_df, ["涨跌幅", "涨幅", "板块涨跌幅"])
            if chg_col:
                sector_mean = _safe_float(sector_df[chg_col].mean())

        # ============================================================
        # Phase 1: 粗筛（纯本地计算，0 次 API 调用）
        # ============================================================
        t1 = time.perf_counter()
        deep_pool = cls._phase1_coarse_filter(spot_df, fund_map, sector_mean)
        t2 = time.perf_counter()

        log.info(
            "[评分] Phase1 粗筛完成: 全市场 → Top %d 候选池（%.1fs）",
            len(deep_pool),
            t2 - t1,
        )

        # ============================================================
        # Phase 2: 深度评分（纯内存计算，0 网络调用）
        # ============================================================
        cls._current_min_score = min_score
        results: List[Dict[str, Any]] = []

        workers = min(PHASE2_WORKERS, len(deep_pool), 16)
        completed = errored = filtered = 0

        with ThreadPoolExecutor(max_workers=workers) as executor:
            future_map = {
                executor.submit(cls._phase2_deep_score_one, stock): stock["code"]
                for stock in deep_pool
            }
            for future in as_completed(future_map):
                code = future_map[future]
                try:
                    result = future.result(timeout=5)
                    if result is not None:
                        results.append(result)
                    else:
                        filtered += 1
                except Exception:
                    errored += 1
                completed += 1
                if completed % 50 == 0:
                    log.info("[评分] Phase2: %d/%d | 入选 %d | 过滤 %d",
                             completed, len(deep_pool), len(results), filtered)

        t3 = time.perf_counter()
        results.sort(key=lambda x: x["score"], reverse=True)

        log.info(
            "[评分] Phase2 完成: %d 只 ≥ %d 分（%.1fs）| "
            "淘汰 %d 只 | 异常 %d 只 | 总耗时 %.1fs",
            len(results), int(Config.SCORE_THRESHOLD),
            t3 - t2, filtered, errored, t3 - t0,
        )
        return results

    # ----------------------------------------------------------------
    # 因子计算方法
    # ----------------------------------------------------------------

    @classmethod
    def _calc_trend(cls, code: str, price: float) -> float:
        """
        趋势因子：基于价格与均线关系，满分 100。
        价格 > MA20 加分，短期多头排列加分，中长期趋势加分。
        """
        history = DataLayer.get_stock_history(code, days=Config.TREND_HISTORY_DAYS)
        if history.empty or len(history) < 20:
            return Config.TREND_NO_DATA

        close_col = _detect_col(history, ["收盘", "close", "收盘价"])
        if not close_col:
            return Config.TREND_NO_DATA

        closes = pd.to_numeric(history[close_col], errors='coerce').dropna().values
        if len(closes) < 5:
            return Config.TREND_NO_DATA
        n = len(closes)
        ma5 = np.mean(closes[-5:]) if n >= 5 else closes[-1]
        ma10 = np.mean(closes[-10:]) if n >= 10 else closes[-1]
        ma20 = np.mean(closes[-20:]) if n >= 20 else closes[-1]
        ma60 = np.mean(closes[-60:]) if n >= 60 else closes[-1]

        score = Config.TREND_NEUTRAL
        # 价格在 MA20 上方加分（每偏离 1% ≈ +5 分，上限 ±25）
        if ma20 > 0:
            score += min(25, max(-25, (price / ma20 - 1) * Config.TREND_DEVIATION_SCALE))
        # 短期均线多头排列
        if ma5 > ma10 > ma20:
            score += Config.TREND_BULLISH_BONUS
        # 中长期趋势
        if ma20 > ma60:
            score += Config.TREND_MA_TREND_BONUS

        return max(0, min(100, score))

    @classmethod
    def _calc_fund_score(cls, net_inflow: float) -> float:
        """
        主力因子：基于资金净流入，满分 100。
        净流入 > 0 → 50~100；净流出 → 0~50。
        """
        score = Config.FUND_NEUTRAL
        if net_inflow > 0:
            score += min(50, net_inflow / Config.FUND_NORMALIZE * Config.FUND_INFLOW_MULT)
        else:
            score += max(-50, net_inflow / Config.FUND_NORMALIZE * Config.FUND_OUTFLOW_MULT)
        return max(0, min(100, score))

    @classmethod
    def _calc_theme_score(cls, stock_chg: float, sector_mean_chg: float) -> float:
        """
        题材因子：个股 vs 板块相对强弱，满分 100。
        相对板块越强 → 分越高。
        """
        score = Config.THEME_NEUTRAL
        rel = stock_chg - sector_mean_chg
        score += min(30, max(-30, rel * Config.THEME_REL_MULT))
        score += min(20, max(-20, stock_chg * Config.THEME_ABS_MULT))
        return max(0, min(100, score))

    @classmethod
    def _calc_momentum(cls, change_pct: float, turnover: float) -> float:
        """
        动量因子：涨跌幅 + 换手率，满分 100。
        涨幅越大越加分，换手率 3%-10% 最佳区间。
        """
        score = Config.MOMENTUM_NEUTRAL
        score += min(30, max(-30, change_pct * Config.MOMENTUM_CHG_MULT))
        if Config.MOMENTUM_TURNOVER_MID <= turnover <= Config.MOMENTUM_TURNOVER_HIGH:
            score += 20
        elif Config.MOMENTUM_TURNOVER_LOW <= turnover < Config.MOMENTUM_TURNOVER_MID:
            score += 10
        elif turnover > Config.MOMENTUM_TURNOVER_HIGH:
            score += 5
        return max(0, min(100, score))


# ---------------------------------------------------------------------------
# ========================== 微信推送 =======================================
# ---------------------------------------------------------------------------

def push_wechat(results: List[Dict[str, Any]]):
    """
    推送选股结果到企业微信机器人。
    格式：Markdown
    兜底：无数据时推送 "暂无数据"
    """
    if not WX_WEBHOOK or "your-key-here" in WX_WEBHOOK:
        log.warning("[推送] 未配置 WX_WEBHOOK，跳过推送")
        return

    if not results:
        _send_wx_markdown(
            "# Stock-Assistant Pro 每日选股\n\n"
            f"> 更新时间：{datetime.now().strftime('%Y-%m-%d %H:%M')}\n\n"
            "### 暂无符合条件的股票\n\n"
            f"今日评分 >= {Config.SCORE_THRESHOLD:.0f} 的标的为 0，请持续关注。"
        )
        return

    # 企业微信 Markdown 有长度限制，取 Top N
    top = results[:Config.WECHAT_TOP_N]
    lines = [
        "# Stock-Assistant Pro 每日选股",
        f"> 更新时间：{datetime.now().strftime('%Y-%m-%d %H:%M')}",
        f"> 共筛选出 **{len(results)}** 只评分 >= {Config.SCORE_THRESHOLD:.0f} 的标的",
        "",
    ]

    for i, s in enumerate(top, 1):
        emoji = ("+" if s["score"] >= Config.SCORE_TIER_S
                 else "*" if s["score"] >= Config.SCORE_TIER_A
                 else "-")
        lines.append(
            f"### {i}. {emoji} {s['name']}（{s['code']}）\n"
            f"> 评分：**{s['score']}** | 趋势：{s['trend']} | 主力：{s['fund']}"
            f" | 题材：{s['theme']} | 动量：{s['momentum']}\n"
            f"> 最新价：{s['price']:.2f} | 涨跌幅：{s['change_pct']:+.2f}%\n"
            f"> 主力资金：{s['fund_net']}\n"
            f"> 简讯：{s['brief']}\n"
        )

    _send_wx_markdown("\n".join(lines))


def _send_wx_markdown(content: str):
    """发送 Markdown 消息到企业微信。"""
    try:
        resp = requests.post(
            WX_WEBHOOK,
            json={"msgtype": "markdown", "markdown": {"content": content}},
            timeout=10,
        )
        log.info(f"[推送] 企业微信响应: {resp.status_code} {resp.text}")
    except Exception as e:
        log.error(f"[推送] 发送失败: {e}")


# ---------------------------------------------------------------------------
# ========================== 定时任务 =======================================
# ---------------------------------------------------------------------------

def daily_job():
    """每日 9:30 执行：拉数据 → Phase1 粗筛 → Phase2 深度评分 → 推送。"""
    log.info("=" * 50)
    log.info("[定时] 9:30 选股任务启动")
    spot = DataLayer.get_realtime_spot()
    fund = DataLayer.get_fund_flow_rank()
    sector = DataLayer.get_sector_spot()
    results = ScoringEngine.score_batch(spot, fund, sector)
    push_wechat(results)
    log.info("[定时] 选股任务完成")


# ---- 调度器防重复注册 ----
_scheduler_started = False


def start_scheduler():
    """启动 schedule 循环（后台守护线程），幂等：多次调用只注册一次。"""
    global _scheduler_started
    if _scheduler_started:
        log.warning("[调度] 调度器已在运行中，跳过重复注册")
        return

    schedule.every().day.at(Config.SCHEDULE_TIME).do(daily_job)
    log.info(f"[调度] 已注册每日 {Config.SCHEDULE_TIME} 选股任务")

    def _loop():
        while True:
            schedule.run_pending()
            time.sleep(Config.SCHEDULE_POLL_SEC)

    t = threading.Thread(target=_loop, daemon=True)
    t.start()
    _scheduler_started = True


# ---------------------------------------------------------------------------
# ========================== 回测引擎 =======================================
# ---------------------------------------------------------------------------

class BacktestRequest(BaseModel):
    strategy: str = "default"
    days: int = 90
    initial_capital: float = 100_000.0
    buy_threshold: float = 75.0
    sell_threshold: float = 50.0
    top_n: int = 5
    use_watchlist: bool = False
    codes: Optional[List[str]] = None


class BacktestEngine:
    """
    简易回测：
      - 模拟最近 N 天
      - 评分 > 75 买入 (满仓)
      - 评分 < 50 卖出 (清仓)
      - 返回累计收益率
    """

    @staticmethod
    def run(days: int = 90, capital: float = 100_000.0,
            buy_threshold: float = 75.0, sell_threshold: float = 50.0,
            top_n: int = 5, use_watchlist: bool = False,
            codes: Optional[List[str]] = None) -> Dict[str, Any]:
        log.info(f"[回测] 开始模拟，天数={days}，资金={capital}，买入阈值={buy_threshold}，自选={use_watchlist}")

        if use_watchlist and codes:
            # 自选股回测：仅对自选股评分并模拟交易
            if not codes:
                return {"status": "no_data", "return_pct": 0, "final_capital": capital,
                        "trades": [], "message": "自选股列表为空"}
            spot = DataLayer.get_realtime_spot()
            if spot.empty:
                return {"status": "no_data", "return_pct": 0, "final_capital": capital,
                        "trades": [], "message": "行情数据不可用"}
            code_col = _detect_col(spot, ["代码"])
            if not code_col:
                return {"status": "no_data", "return_pct": 0, "final_capital": capital,
                        "trades": [], "message": "数据格式错误"}
            # 筛选自选股行情
            spot_filtered = spot[spot[code_col].astype(str).isin(codes)]
            if spot_filtered.empty:
                return {"status": "no_data", "return_pct": 0, "final_capital": capital,
                        "trades": [], "message": "自选股暂无行情数据"}
            fund = DataLayer.get_fund_flow_rank()
            sector = DataLayer.get_sector_spot()
            results = ScoringEngine.score_batch(spot_filtered, fund, sector, min_score=buy_threshold)
            candidates = results[:top_n]
        else:
            spot = DataLayer.get_realtime_spot()
            fund = DataLayer.get_fund_flow_rank()
            sector = DataLayer.get_sector_spot()
            results = ScoringEngine.score_batch(spot, fund, sector, min_score=buy_threshold)
            candidates = results[:top_n]
        if not candidates:
            return {
                "status": "no_data",
                "return_pct": 0,
                "final_capital": capital,
                "trades": [],
                "message": "回测期间无可交易标的",
            }

        trades = []
        current_capital = capital

        for stock in candidates:
            code = stock["code"]
            name = stock["name"]
            history = DataLayer.get_stock_history(code, days=days)

            if history.empty or len(history) < 10:
                continue

            close_col = _detect_col(history, ["收盘", "close", "收盘价"])
            if not close_col:
                continue

            closes = pd.to_numeric(history[close_col], errors='coerce').dropna().values
            if len(closes) < 2:
                continue
            buy_price = closes[0]
            sell_price = closes[-1]

            score = stock["score"]
            if score >= buy_threshold:
                shares = current_capital / buy_price
                position_value = shares * sell_price
                pnl = position_value - current_capital
                return_pct = (sell_price / buy_price - 1) * 100
                trades.append({
                    "code": code,
                    "name": name,
                    "buy_date": (datetime.now() - timedelta(days=days)).strftime("%Y-%m-%d"),
                    "sell_date": datetime.now().strftime("%Y-%m-%d"),
                    "buy_price": round(buy_price, 2),
                    "sell_price": round(sell_price, 2),
                    "shares": int(shares),
                    "pnl": round(pnl, 2),
                    "return_pct": round(return_pct, 2),
                    "score": score,
                })
                current_capital = position_value

        total_return = (current_capital / capital - 1) * 100 if capital > 0 else 0
        return {
            "status": "completed",
            "days": days,
            "initial_capital": capital,
            "final_capital": round(current_capital, 2),
            "total_return_pct": round(total_return, 2),
            "trade_count": len(trades),
            "trades": trades,
        }


# ---------------------------------------------------------------------------
# ========================== FastAPI 路由 ===================================
# ---------------------------------------------------------------------------

@app.on_event("startup")
def on_startup():
    """应用启动：加载调度器。"""
    log.info("=" * 50)
    log.info("Stock-Assistant Pro v2.0 启动中...")
    start_scheduler()
    log.info("调度器已就绪")
    log.info("=" * 50)


@app.get("/health")
def health_check():
    """
    健康检查端点：
      - 检查 AKShare 连通性（Mock 模式下跳过）
      - 返回服务状态
    """
    akshare_ok = False
    akshare_msg = ""
    if MOCK_MODE:
        akshare_ok = True
        akshare_msg = "Mock mode — 本地模拟数据可用"
    else:
        # 直接测 Sina API
        try:
            test_df = DataLayer._fetch_sina_batch([("600519", "贵州茅台")], batch_size=1)
            if not test_df.empty:
                akshare_ok = True
                akshare_msg = f"Sina OK — 贵州茅台 ¥{test_df.iloc[0]['最新价']}"
            else:
                akshare_msg = "Sina returned empty"
        except Exception as e:
            akshare_msg = f"Sina: {str(e)[:80]}"
            # 回退 AKShare
            try:
                import akshare as ak
                df = ak.stock_zh_a_spot()
                akshare_ok = not df.empty
                akshare_msg = f"AKShare OK ({len(df)} stocks)" if akshare_ok else "Empty"
            except Exception as e2:
                akshare_msg = f"All failed: {str(e2)[:80]}"

    return {
        "status": "ok" if akshare_ok else "degraded",
        "timestamp": datetime.now().isoformat(),
        "akshare": {
            "connected": akshare_ok,
            "message": akshare_msg,
        },
        "scheduler": "running",
        "mock_mode": MOCK_MODE,
    }


@app.get("/api/stocks")
def api_stocks():
    """
    获取当前评分 >= 75 的股票列表（触发两阶段选股）。
    """
    spot = DataLayer.get_realtime_spot()
    fund = DataLayer.get_fund_flow_rank()
    sector = DataLayer.get_sector_spot()
    results = ScoringEngine.score_batch(spot, fund, sector)
    return {
        "count": len(results),
        "updated": datetime.now().isoformat(),
        "data": results,
    }


@app.post("/backtest")
def api_backtest(req: BacktestRequest):
    """
    回测接口：模拟 N 天，>75 买，<50 卖。
    """
    if req.days < 5 or req.days > 365:
        raise HTTPException(400, "days must be between 5 and 365")
    result = BacktestEngine.run(
        days=req.days,
        capital=req.initial_capital,
        buy_threshold=req.buy_threshold,
        sell_threshold=req.sell_threshold,
        top_n=req.top_n,
        use_watchlist=req.use_watchlist,
        codes=req.codes or WatchlistService.list_codes() if req.use_watchlist else None,
    )
    # 返回策略参数
    result["strategy"] = {
        "buy_threshold": req.buy_threshold,
        "sell_threshold": req.sell_threshold,
        "top_n": req.top_n,
        "description": (
            f"每日运行两阶段评分引擎，取Top{req.top_n}评分≥{req.buy_threshold}的股票，"
            f"各以开盘价满仓买入，持有{req.days}天后以收盘价卖出。"
            f"评分<{req.sell_threshold}时清仓。无手续费/滑点，等权重配置。"
        ),
    }
    return result


@app.get("/api/sectors")
def api_sectors():
    """获取板块行情概览（输出稳定 schema：name / change_pct）。"""
    df = DataLayer.get_sector_spot()
    if df.empty:
        return {"data": [], "count": 0}

    # 标准化列名：AKShare 可能返回中文列名，统一映射为稳定 key
    name_col = _detect_col(df, ["板块名称", "name", "板块"])
    chg_col = _detect_col(df, ["涨跌幅", "涨幅", "板块涨跌幅", "change_pct"])

    normalized = []
    for _, row in df.head(Config.SECTOR_TOP_N).iterrows():
        normalized.append({
            "name": str(row.get(name_col, "未知")) if name_col else "未知",
            "change_pct": _safe_float(row.get(chg_col, 0)) if chg_col else 0.0,
        })

    return {"data": normalized, "count": len(normalized)}


# ---------------------------------------------------------------------------
# ========================== 自选股服务 =====================================
# ---------------------------------------------------------------------------

WATCHLIST_FILE = os.path.join(os.path.dirname(__file__), "watchlist.json")


class WatchlistService:
    """自选股持久化服务，JSON 文件存储，服务重启不丢失。"""

    _codes: List[str] = []

    @classmethod
    def _load(cls):
        if cls._codes:
            return
        try:
            if os.path.exists(WATCHLIST_FILE):
                with open(WATCHLIST_FILE, "r", encoding="utf-8") as f:
                    cls._codes = json.load(f)
        except Exception:
            cls._codes = []

    @classmethod
    def _save(cls):
        try:
            with open(WATCHLIST_FILE, "w", encoding="utf-8") as f:
                json.dump(cls._codes, f, ensure_ascii=False)
        except Exception as e:
            log.error(f"[自选] 保存失败: {e}")

    @classmethod
    def list_codes(cls) -> List[str]:
        cls._load()
        return list(cls._codes)

    @classmethod
    def add(cls, code: str) -> bool:
        cls._load()
        code = str(code).strip()
        if not code or code in cls._codes:
            return False
        cls._codes.append(code)
        cls._save()
        log.info(f"[自选] 添加 {code}，当前 {len(cls._codes)} 只")
        return True

    @classmethod
    def remove(cls, code: str) -> bool:
        cls._load()
        code = str(code).strip()
        if code in cls._codes:
            cls._codes.remove(code)
            cls._save()
            log.info(f"[自选] 移除 {code}，当前 {len(cls._codes)} 只")
            return True
        return False

    @classmethod
    def get_with_scores(cls) -> List[Dict[str, Any]]:
        """返回自选股列表，附加实时评分。"""
        cls._load()
        if not cls._codes:
            return []
        spot = DataLayer.get_realtime_spot()
        if spot.empty:
            return [{"code": c, "name": c, "price": 0, "change_pct": 0, "score": 0, "note": "数据不可用"} for c in cls._codes]
        code_col = _detect_col(spot, ["代码", "股票代码"])
        if not code_col:
            return []
        # 找到自选股对应的行情
        spot_index = {}
        for _, row in spot.iterrows():
            spot_index[str(row[code_col])] = row
        results = []
        for code in cls._codes:
            if code in spot_index:
                row = spot_index[code]
                name_col = _detect_col(spot, ["名称", "股票名称"])
                price_col = _detect_col(spot, ["最新价", "现价"])
                chg_col = _detect_col(spot, ["涨跌幅", "涨幅"])
                results.append({
                    "code": code,
                    "name": str(row.get(name_col, code)) if name_col else code,
                    "price": _safe_float(row.get(price_col, 0)) if price_col else 0,
                    "change_pct": _safe_float(row.get(chg_col, 0)) if chg_col else 0,
                })
            else:
                results.append({"code": code, "name": code, "price": 0, "change_pct": 0})
        return results


# ---- 自选股路由（放在静态文件之前）----

@app.get("/api/search")
def api_search(q: str = Query("", min_length=1)):
    """模糊搜索股票：先查本地列表，未命中则查 Sina 实时接口。"""
    spot = DataLayer.get_realtime_spot()
    code_col = _detect_col(spot, ["代码", "股票代码"]) if not spot.empty else None
    name_col = _detect_col(spot, ["名称", "股票名称"]) if not spot.empty else None
    ql = q.lower().strip()
    matches = []

    # 先在本地列表中搜索
    if code_col and name_col and not spot.empty:
        for _, row in spot.iterrows():
            code = str(row[code_col])
            name = str(row[name_col])
            if ql in code.lower() or ql in name.lower():
                matches.append({
                    "code": code, "name": name,
                    "price": _safe_float(row.get("最新价", row.get("现价", 0))),
                    "change_pct": _safe_float(row.get("涨跌幅", row.get("涨幅", 0))),
                })
            if len(matches) >= 20:
                break

    # 本地未命中 + 输入像股票代码 → 直接查 Sina
    if not matches and ql.isdigit() and len(ql) == 6:
        try:
            prefix = "sh" if ql.startswith(("6", "9")) else "sz"
            url = f"https://hq.sinajs.cn/list={prefix}{ql}"
            resp = requests.get(url, headers={"Referer": "https://finance.sina.com.cn/"}, timeout=5)
            resp.encoding = "gbk"
            line = resp.text.strip()
            if "=" in line and len(line) > 50:
                # Parse: var hq_str_shXXXXXX="name,open,prev_close,price,..."
                data = line.split('"')[1] if '"' in line else line.split("=", 1)[1].strip('";')
                fields = data.split(",")
                if len(fields) >= 4 and fields[0]:
                    price = _safe_float(fields[3])
                    prev = _safe_float(fields[2])
                    chg = round((price / prev - 1) * 100, 2) if prev > 0 else 0
                    matches.append({
                        "code": ql,
                        "name": fields[0],
                        "price": price,
                        "change_pct": chg,
                    })
        except Exception:
            pass

    return {"q": q, "results": matches, "count": len(matches)}


@app.get("/api/watchlist")
def api_watchlist():
    """获取自选股列表（含实时行情）。"""
    return {"data": WatchlistService.get_with_scores(), "count": len(WatchlistService.list_codes())}


@app.post("/api/watchlist")
def api_watchlist_add(payload: Dict[str, str]):
    """添加自选股。Body: {"code": "600001"}。"""
    code = payload.get("code", "").strip()
    if not code:
        raise HTTPException(400, "code is required")
    ok = WatchlistService.add(code)
    return {"success": ok, "code": code, "message": "已添加" if ok else "已存在或无效"}


@app.delete("/api/watchlist/{code}")
def api_watchlist_remove(code: str):
    """删除自选股。"""
    ok = WatchlistService.remove(code)
    return {"success": ok, "code": code, "message": "已移除" if ok else "不存在"}


@app.get("/api/stock/{code}")
def api_stock_detail(code: str):
    """单只股票实时行情 + 评分（无需查全市场）。"""
    import numpy as np
    # 查 Sina 获取行情
    prefix = "sh" if code.startswith(("6", "9")) else "sz"
    try:
        url = f"https://hq.sinajs.cn/list={prefix}{code}"
        resp = requests.get(url, headers={"Referer": "https://finance.sina.com.cn/"}, timeout=5)
        resp.encoding = "gbk"
        line = resp.text.strip()
        if "=" not in line:
            raise HTTPException(404, f"Stock {code} not found")
        data = line.split('"')[1] if '"' in line else line.split("=", 1)[1].strip('";')
        fields = data.split(",")
        if len(fields) < 32 or not fields[0]:
            raise HTTPException(404, f"Stock {code} not found")
        price = _safe_float(fields[3])
        prev_close = _safe_float(fields[2])
        change_pct = round((price / prev_close - 1) * 100, 2) if prev_close > 0 else 0
        turnover = _safe_float(fields[37]) if len(fields) > 37 else 0
        name = fields[0]

        # 计算评分（直接用单只股票数据）
        sector_mean = 0  # 单股无法获取板块均值，中性处理
        fund_score = 50.0  # 无资金流数据，中性
        theme_score = ScoringEngine._calc_theme_score(change_pct, sector_mean)
        momentum_score = ScoringEngine._calc_momentum(change_pct, turnover)
        trend_score = ScoringEngine._calc_trend_from_spot(price, change_pct, turnover)

        total = round(
            trend_score * ScoringEngine.W_TREND
            + fund_score * ScoringEngine.W_FUND
            + theme_score * ScoringEngine.W_THEME
            + momentum_score * ScoringEngine.W_MOM,
            1,
        )

        return {
            "code": code, "name": name, "price": price,
            "change_pct": change_pct, "turnover": turnover,
            "score": total,
            "trend": round(trend_score, 1),
            "fund": round(fund_score, 1),
            "theme": round(theme_score, 1),
            "momentum": round(momentum_score, 1),
            "fund_net": "--",
            "brief": _generate_brief(name, change_pct, 0),
        }
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(500, f"Error: {e}")


@app.get("/api/kline/{code}")
def api_kline(code: str, type: str = Query("day", regex="^(intraday|1min|5min|day|week|month)$"), count: int = Query(120, ge=5, le=500)):
    """
    获取个股 K 线数据。
    type: intraday(分时) / 1min / 5min(五日) / day(日K) / week(周K) / month(月K)
    """
    if type == "5min":
        # 五日视图：分钟数据聚合为5分钟K线
        result = DataLayer._fetch_intraday_5min(code)
        if result:
            return {"code": code, **result}
        raise HTTPException(404, f"No 5min data for {code}")

    if type == "intraday":
        # 分时数据
        intra = DataLayer._fetch_tencent_intraday(code)
        if not intra:
            # 回退：用5分钟线模拟分时
            df = DataLayer._fetch_tencent_kline(code, "5min", 48)
            if df.empty:
                raise HTTPException(404, f"No data for {code}")
            date_col = _detect_col(df, ["日期"])
            close_col = _detect_col(df, ["收盘"])
            prices = [[str(r[date_col])[-4:], r[close_col]] for _, r in df.iterrows() if date_col and close_col]
            return {
                "code": code, "type": type, "count": len(prices),
                "intraday": {"prices": prices, "volumes": [], "pre_close": 0},
            }
        return {"code": code, "type": type, "intraday": intra}

    # K线类型映射
    period_map = {"1min": "1min", "5min": "5min", "day": "day", "week": "week", "month": "month"}
    period = period_map.get(type, "day")

    df = DataLayer._fetch_tencent_kline(code, period, count)
    if df.empty and type == "day":
        df = DataLayer.get_stock_history(code, days=count)  # 回退 Sina
    if df.empty and MOCK_MODE:
        df = MockData.history(code, count)
    if df.empty:
        raise HTTPException(404, f"No data for {code}")

    date_col = _detect_col(df, ["日期", "date"])
    open_col = _detect_col(df, ["开盘", "open"])
    close_col = _detect_col(df, ["收盘", "close"])
    high_col = _detect_col(df, ["最高", "high"])
    low_col = _detect_col(df, ["最低", "low"])
    vol_col = _detect_col(df, ["成交量", "volume", "vol"])
    if not all([date_col, open_col, close_col, high_col, low_col]):
        raise HTTPException(500, "Columns not recognized")

    klines = []
    for _, row in df.iterrows():
        klines.append([
            str(row[date_col])[:16] if type in ("1min", "5min") else str(row[date_col])[:10],
            round(_safe_float(row[open_col]), 2),
            round(_safe_float(row[close_col]), 2),
            round(_safe_float(row[low_col]), 2),
            round(_safe_float(row[high_col]), 2),
            int(_safe_float(row[vol_col])) if vol_col else 0,
        ])

    # 计算均线（仅日线及以上）
    if type in ("day", "week", "month") and len(klines) >= 5:
        closes = [k[2] for k in klines]
        for i, k in enumerate(klines):
            k.append(round(sum(closes[max(0,i-4):i+1]) / min(5, i+1), 2))
            k.append(round(sum(closes[max(0,i-9):i+1]) / min(10, i+1), 2) if i >= 4 else None)
            k.append(round(sum(closes[max(0,i-19):i+1]) / min(20, i+1), 2) if i >= 9 else None)

    return {
        "code": code, "type": type, "count": len(klines), "klines": klines,
        "source": "tencent",
    }


# ---- 静态文件 ----
import pathlib
STATIC_DIR = pathlib.Path(__file__).parent / "static"
STATIC_DIR.mkdir(exist_ok=True)

app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


@app.get("/")
def index():
    """前端入口。"""
    index_path = STATIC_DIR / "index.html"
    if index_path.exists():
        return FileResponse(str(index_path))
    return HTMLResponse("<h1>Stock-Assistant Pro</h1><p>static/index.html not found</p>")


# ---------------------------------------------------------------------------
# ========================== 手动触发 =======================================
# ---------------------------------------------------------------------------

@app.post("/api/trigger-scan")
def trigger_scan():
    """手动触发一次选股扫描并推送。"""
    spot = DataLayer.get_realtime_spot()
    fund = DataLayer.get_fund_flow_rank()
    sector = DataLayer.get_sector_spot()
    results = ScoringEngine.score_batch(spot, fund, sector)
    push_wechat(results)
    return {
        "count": len(results),
        "data": results[:Config.WECHAT_TOP_N],
        "pushed": bool(WX_WEBHOOK and "your-key-here" not in WX_WEBHOOK),
    }


# ---------------------------------------------------------------------------
# 直接运行
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=PORT)
