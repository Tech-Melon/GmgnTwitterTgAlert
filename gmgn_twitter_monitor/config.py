import os
from pathlib import Path

from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent.parent
load_dotenv(BASE_DIR / ".env")


def _int_env(name: str, default: int) -> int:
    raw_value = os.getenv(name, str(default))
    try:
        return int(raw_value)
    except (TypeError, ValueError):
        return default


FIRST_RUN_LOGIN = False
AUTH_URL = "https://gmgn.ai/tglogin?user_id=53b06598-3e2b-4d2f-aec6-f2e5881def90&code=41585435-24af-4131-b275-0aab311da4a3&id=0eae54fb142533ac"

LOG_FILE = str(BASE_DIR / "twitter_monitor.log")
USER_DATA_DIR = str(BASE_DIR / "browser_data")
SCREENSHOT_PATH = str(BASE_DIR / "monitor_running.png")
SUMMARY_DB_PATH = os.getenv("SUMMARY_DB_PATH", str(BASE_DIR / "twitter_monitor.db"))
MONITOR_URL = "https://gmgn.ai/follow?target=xTracker&chain=bsc"
PROXY_SERVER = "socks5://127.0.0.1:40000"
WATCHDOG_TIMEOUT = 120
WATCHDOG_POLL_INTERVAL = 5
# 所有监控标签页都失效、且新开标签页连续失败多少次后，退出进程交给 systemd 整体重启（最后兜底）
RECOVER_MAX_FAILURES = _int_env("RECOVER_MAX_FAILURES", 3)
# 页面卡死探测：GMGN 页面约每 5 秒发一次 WS 心跳，静默这么多秒就探测渲染进程是否还能执行脚本
PAGE_STALL_SECONDS = _int_env("PAGE_STALL_SECONDS", 20)
# 探测脚本的超时秒数；超时即判定渲染进程卡死，立即重启
PAGE_PROBE_TIMEOUT = _int_env("PAGE_PROBE_TIMEOUT", 5)
# 卡死时 CPU 占用达到该百分比的渲染进程才会被 SIGKILL（只结束该标签，不动浏览器主进程）
HUNG_RENDERER_CPU_PERCENT = _int_env("HUNG_RENDERER_CPU_PERCENT", 80)
# 同时订阅推特频道的热备标签页数量；一个卡死时其它标签页继续收推送，重复推送按内容去重
MONITOR_TAB_COUNT = max(1, _int_env("MONITOR_TAB_COUNT", 2))
XVFB_WIDTH = 1920
XVFB_HEIGHT = 1080

# ---------- GMGN 上游 WebSocket 降噪 ----------
# 页面会订阅一些高频行情频道（例如 chain_stat），这些频道与 Twitter 监控无关，
# 但会让 Playwright 的 WS frame 回调非常繁忙。默认拦截这些订阅，并保留帧统计日志。
GMGN_BLOCK_WS_SUBSCRIBE_CHANNELS = [
    ch.strip()
    for ch in os.getenv("GMGN_BLOCK_WS_SUBSCRIBE_CHANNELS", "chain_stat").split(",")
    if ch.strip()
]
GMGN_WS_FRAME_STATS_INTERVAL = _int_env("GMGN_WS_FRAME_STATS_INTERVAL", 600)
GMGN_HEARTBEAT_LOG_INTERVAL = _int_env("GMGN_HEARTBEAT_LOG_INTERVAL", 600)
GMGN_TARGET_CHANNEL = os.getenv("GMGN_TARGET_CHANNEL", "twitter_user_monitor_basic")
# GMGN 2026-12 起默认把推特/钱包推送放进 domain SharedWorker（x-monitor-service / user-service），
# Playwright 的 page.on("websocket") 看不到 Worker 里的连接，只剩心跳。打开 GMGN 自带的
# KEY_PUBLIC_SERVICE_WORKER_DISABLED 开关后，推特推送回到页面主线程 v2/ws，原解析逻辑不变。
GMGN_DISABLE_DOMAIN_WORKERS = os.getenv("GMGN_DISABLE_DOMAIN_WORKERS", "True").lower() in ("true", "1", "yes")
# 页面 WS 上连续多少秒没有推特频道订阅就整页重新导航（心跳正常也触发；连续失败时翻倍退避）
GMGN_SUBSCRIPTION_GRACE_SECONDS = _int_env("GMGN_SUBSCRIPTION_GRACE_SECONDS", 90)
DIAG_HANDLES = {
    h.strip().lower()
    for h in os.getenv("DIAG_HANDLES", "heyibinance,heyi,cz_binance,cz,elonmusk").split(",")
    if h.strip()
}

# ---------- WebSocket 分发配置 ----------
WS_ENABLE = os.getenv("WS_ENABLE", "False").lower() in ("true", "1", "yes")
WS_HOST = os.getenv("WS_HOST", "0.0.0.0")
WS_PORT = _int_env("WS_PORT", 8765)
WS_TOKEN = os.getenv("WS_TOKEN", "change-me-to-a-strong-token")
WS_HEARTBEAT_INTERVAL = _int_env("WS_HEARTBEAT_INTERVAL", 30)

# ---------- Telegram 推送配置 ----------
TG_BOT_TOKEN = os.getenv("TG_BOT_TOKEN", "")
TG_ENABLE_DEFAULT = os.getenv("TG_ENABLE_DEFAULT", "False").lower() in ("true", "1", "yes")
TG_CHANNEL_ID = os.getenv("TG_CHANNEL_ID", "")

# 动态解析路由分组
TG_CHANNEL_MAP: dict[str, list[str]] = {}
# TG 赛道过滤: {handle: {channel_id: [关键词...]}}，空列表表示不过滤
TG_CHANNEL_TRACK_FILTER: dict[str, dict[str, list[str]]] = {}
FEISHU_CHANNEL_MAP: dict[str, list[dict]] = {}
_routing_handles = set()

for k, v in os.environ.items():
    if k.startswith("TG_ROUTING_") and v:
        group_name = k[len("TG_ROUTING_"):]
        handles = [h.strip().lower() for h in v.split(",") if h.strip()]

        # 解析 TG 路由
        tg_enable_str = os.getenv(f"TG_ENABLE_{group_name}", "True").lower()
        if tg_enable_str in ("true", "1", "yes"):
            channel_id = os.getenv(f"TG_CHANNEL_ID_{group_name}")
            # 赛道过滤关键词（逗号分隔，空则不过滤）
            tg_track_raw = os.getenv(f"TG_TRACK_FILTER_{group_name}", "")
            tg_track_filter = [kw.strip() for kw in tg_track_raw.split(",") if kw.strip()]
            if channel_id:
                for h in handles:
                    if h not in TG_CHANNEL_MAP:
                        TG_CHANNEL_MAP[h] = []
                    if channel_id not in TG_CHANNEL_MAP[h]:
                        TG_CHANNEL_MAP[h].append(channel_id)
                    # 记录该 handle+channel 的赛道过滤规则
                    if tg_track_filter:
                        if h not in TG_CHANNEL_TRACK_FILTER:
                            TG_CHANNEL_TRACK_FILTER[h] = {}
                        TG_CHANNEL_TRACK_FILTER[h][channel_id] = tg_track_filter
                    _routing_handles.add(h)
        
        # 解析飞书路由 (共用 TG_ROUTING 的 handle 列表)
        fs_enable_str = os.getenv(f"FEISHU_ENABLE_{group_name}", "True").lower()
        if fs_enable_str in ("true", "1", "yes"):
            fs_webhook = os.getenv(f"FEISHU_WEBHOOK_{group_name}")
            fs_secret = os.getenv(f"FEISHU_SECRET_{group_name}", "")
            # 赛道过滤关键词（逗号分隔，空则不过滤）
            fs_track_raw = os.getenv(f"FEISHU_TRACK_FILTER_{group_name}", "")
            fs_track_filter = [kw.strip() for kw in fs_track_raw.split(",") if kw.strip()]
            if fs_webhook:
                for h in handles:
                    if h not in FEISHU_CHANNEL_MAP:
                        FEISHU_CHANNEL_MAP[h] = []
                    if not any(item['webhook'] == fs_webhook for item in FEISHU_CHANNEL_MAP[h]):
                        entry: dict = {"webhook": fs_webhook, "secret": fs_secret}
                        if fs_track_filter:
                            entry["track_filter"] = fs_track_filter
                        FEISHU_CHANNEL_MAP[h].append(entry)
                _routing_handles.add(h)

TG_FILTER_HANDLES = [
    h.strip().lower()
    for h in os.getenv("TG_FILTER_HANDLES", "").split(",")
    if h.strip()
]
# 自动将启用路由组中的博主并入全局监控白名单
if _routing_handles:
    TG_FILTER_HANDLES = list(set(TG_FILTER_HANDLES) | _routing_handles)

# ---------- Binance Square 配置 ----------
BINANCE_SQUARE_HANDLES = [
    h.strip().lower()
    for h in os.getenv("BINANCE_SQUARE_HANDLES", "cz,heyi,richardteng").split(",")
    if h.strip()
]
BINANCE_SQUARE_WEBHOOK_URL = (
    os.getenv("BINANCE_SQUARE_WEBHOOK_URL")
    or os.getenv("INTERNAL_NEWS_RECEIVER_URL", "")
)
BINANCE_SQUARE_WEBHOOK_KEY = (
    os.getenv("BINANCE_SQUARE_WEBHOOK_KEY")
    or os.getenv("INTERNAL_NEWS_RECEIVER_KEY", "")
)
BINANCE_SQUARE_WEBHOOK_CATEGORY = os.getenv("BINANCE_SQUARE_WEBHOOK_CATEGORY", "币安最新动态")
BINANCE_SQUARE_WEBHOOK_LANG = os.getenv("BINANCE_SQUARE_WEBHOOK_LANG", "zh-CN")
BINANCE_SQUARE_WEBHOOK_NOTES: dict[str, str] = {}
for item in os.getenv(
    "BINANCE_SQUARE_WEBHOOK_NOTES",
    "cz:CZ,heyi:Yi He,richardteng:Richard Teng",
).split(","):
    if ":" not in item:
        continue
    handle, note = item.split(":", 1)
    handle = handle.strip().lower()
    note = note.strip()
    if handle:
        BINANCE_SQUARE_WEBHOOK_NOTES[handle] = note

# ---------- 飞书推送配置 ----------
FEISHU_APP_ID = os.getenv("FEISHU_APP_ID", "")
FEISHU_APP_SECRET = os.getenv("FEISHU_APP_SECRET", "")
FEISHU_WEBHOOK_DEFAULT = os.getenv("FEISHU_WEBHOOK_DEFAULT", "")
FEISHU_SECRET_DEFAULT = os.getenv("FEISHU_SECRET_DEFAULT", "")
FEISHU_ENABLE_DEFAULT = os.getenv("FEISHU_ENABLE_DEFAULT", "False").lower() in ("true", "1", "yes")

# ---------- Webhook 推送配置 ----------
WEBHOOK_URL = os.getenv("WEBHOOK_URL", "")
WEBHOOK_SECRET = os.getenv("WEBHOOK_SECRET", "")

# ---------- Instagram Webhook 推送配置 ----------
INSTAGRAM_WEBHOOK_URL = os.getenv("INSTAGRAM_WEBHOOK_URL", "")
INSTAGRAM_WEBHOOK_WORKER_TOKEN = (
    os.getenv("INSTAGRAM_WEBHOOK_WORKER_TOKEN")
    or os.getenv("INTERNAL_NEWS_RECEIVER_KEY")
    or os.getenv("INSTAGRAM_WEBHOOK_API_KEY", "")
)
INSTAGRAM_WEBHOOK_VERIFY_SSL = (
    os.getenv("INSTAGRAM_WEBHOOK_VERIFY_SSL", "false").lower()
    in ("true", "1", "yes", "on")
)
INSTAGRAM_WEBHOOK_HANDLES = [
    h.strip().lower()
    for h in os.getenv(
        "INSTAGRAM_WEBHOOK_HANDLES",
        "binance,binance.zh,kabosumama,whitehouse,realdonaldtrump,openai,donaldjtrumpjr,chatgpt,erictrump,knowyourmeme,ivankatrump",
    ).split(",")
    if h.strip()
]
INSTAGRAM_WEBHOOK_NOTES: dict[str, str] = {}
for item in os.getenv("INSTAGRAM_WEBHOOK_NOTES", "").split(","):
    if ":" not in item:
        continue
    handle, note = item.split(":", 1)
    handle = handle.strip().lower()
    note = note.strip()
    if handle:
        INSTAGRAM_WEBHOOK_NOTES[handle] = note
INSTAGRAM_TRANSLATION_ENABLE = os.getenv("INSTAGRAM_TRANSLATION_ENABLE", "False").lower() in ("true", "1", "yes")
try:
    INSTAGRAM_MEDIA_MAX_BYTES = int(os.getenv("INSTAGRAM_MEDIA_MAX_BYTES", str(64 * 1024 * 1024)) or 64 * 1024 * 1024)
except ValueError:
    INSTAGRAM_MEDIA_MAX_BYTES = 64 * 1024 * 1024
INSTAGRAM_MEDIA_UPLOAD_URL = os.getenv("INSTAGRAM_MEDIA_UPLOAD_URL", "").rstrip("/")

# ---------- 机器翻译（普通推文直译，无需 API Key）----------
# 与聚合端油管/Ins 相同：Google → Microsoft → 腾讯交互翻译
_TRANSLATE_DEFAULT = "google,microsoft,transmart"
TRANSLATE_PROVIDERS: tuple[str, ...] = tuple(
    p.strip().lower()
    for p in os.getenv("TRANSLATE_PROVIDERS", _TRANSLATE_DEFAULT).split(",")
    if p.strip()
) or ("google", "microsoft", "transmart")

# ---------- DeepSeek（仅 AI 分析账号 + 定时频道总结）----------
DEEPSEEK_API_KEY = os.getenv("DEEPSEEK_API_KEY", "")
DEEPSEEK_BASE_URL = "https://api.deepseek.com"
DEEPSEEK_MODEL = os.getenv("DEEPSEEK_MODEL", "deepseek-v4-flash")

# ---------- AI 分析（赛道分类 + 摘要 + 翻译，如白毛股神 aleabitoreddit）----------
AI_ANALYZE_HANDLES: set[str] = {
    h.strip().lower()
    for h in os.getenv("AI_ANALYZE_HANDLES", "").split(",")
    if h.strip()
}

# ---------- 定时频道总结配置 ----------
SUMMARY_ENABLE = os.getenv("SUMMARY_ENABLE", "False").lower() in ("true", "1", "yes")
SUMMARY_TIMEZONE = os.getenv("SUMMARY_TIMEZONE", "Asia/Shanghai")
SUMMARY_TIMES = [
    t.strip()
    for t in os.getenv("SUMMARY_TIMES", "07:30,20:00").split(",")
    if t.strip()
]
SUMMARY_GROUPS = [
    g.strip().upper()
    for g in os.getenv("SUMMARY_GROUPS", "BINANCE").split(",")
    if g.strip()
]
SUMMARY_MAX_TWEETS = int(os.getenv("SUMMARY_MAX_TWEETS", "120"))
SUMMARY_AI_TIMEOUT_SECONDS = int(os.getenv("SUMMARY_AI_TIMEOUT_SECONDS", "180"))
SUMMARY_TWEET_TEXT_LIMIT = int(os.getenv("SUMMARY_TWEET_TEXT_LIMIT", "500"))

SUMMARY_CHANNELS: list[dict] = []
for group_name in SUMMARY_GROUPS:
    source_channel_id = (
        os.getenv(f"SUMMARY_SOURCE_CHANNEL_ID_{group_name}")
        or os.getenv(f"TG_CHANNEL_ID_{group_name}", "")
    )
    target_tg_channel_id = (
        os.getenv(f"SUMMARY_TG_CHANNEL_ID_{group_name}")
        or source_channel_id
    )
    target_feishu_webhook = (
        os.getenv(f"SUMMARY_FEISHU_WEBHOOK_{group_name}")
        or os.getenv(f"FEISHU_WEBHOOK_{group_name}", "")
    )
    target_feishu_secret = (
        os.getenv(f"SUMMARY_FEISHU_SECRET_{group_name}")
        or os.getenv(f"FEISHU_SECRET_{group_name}", "")
    )

    if source_channel_id:
        SUMMARY_CHANNELS.append({
            "key": group_name,
            "label": os.getenv(f"SUMMARY_LABEL_{group_name}", group_name),
            "source_platform": os.getenv(f"SUMMARY_SOURCE_PLATFORM_{group_name}", "telegram"),
            "source_target_id": source_channel_id,
            "target_tg_channel_id": target_tg_channel_id,
            "target_feishu_webhook": target_feishu_webhook,
            "target_feishu_secret": target_feishu_secret,
        })
