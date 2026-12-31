import asyncio
import base64
import binascii
import hashlib
import json
import os
import signal
import subprocess
import time
from collections import Counter, OrderedDict
from typing import Any
from urllib.parse import parse_qs, unquote, urlsplit, urlunsplit

from loguru import logger
from playwright.async_api import Error as PlaywrightError
from playwright.async_api import async_playwright

try:
    from xvfbwrapper import Xvfb
except ImportError:
    print("Xvfb is missing. Please run `uv pip install xvfbwrapper` first.")
    raise

from . import config
from .browser import BrowserManager
from .distributor import (
    BinanceSquareWebhookDistributor,
    DistributorHub,
    LoggingDistributor,
    TelegramDistributor,
    FeishuDistributor,
    InstagramWebhookDistributor,
    WebhookDistributor,
    WebSocketDistributor,
)
from .logging_setup import setup_logging
from .parser import build_standardized_message, extract_triggers_map, parse_socketio_payload
from .storage import SQLiteStorage
from .summary_scheduler import DailySummaryScheduler
from .tabs import MonitorTab, format_cpu, kill_pids, renderer_cpu_ticks, sample_renderer_cpu


# ---------------------------------------------------------------------------
#  cp 去重缓冲器：防止快照版(cp=0)和完整版(cp=1)重复推送
# ---------------------------------------------------------------------------
class MessageDeduplicator:
    """基于 internal_id 的消息去重器。

    策略：
    - TG 渠道：快照版立即推送，启动 5s 定时器。如果在 5s 内收到完整版，则触发 TG_UPDATE 以更新消息。
    - DEFAULT（如飞书）：维持 0.8s 缓冲防抖逻辑。
    """

    TIMEOUT_FEISHU = 0.8  # 800ms 等待完整版
    TIMEOUT_UPDATE = 5.0  # 5s 等待 TG 的完整版更新

    def __init__(self, publish_callback, reference_resolver=None):
        self._publish = publish_callback
        self._reference_resolver = reference_resolver
        self._pending_feishu: dict[str, tuple[dict, asyncio.TimerHandle]] = {}
        self._pending_update: dict[str, tuple[dict, asyncio.TimerHandle]] = {}
        self._processed_feishu_ids: set[str] = set()
        self._processed_tg_ids: set[str] = set()
        self._history_queue: list[str] = []
        self._instagram_fingerprints_by_key: dict[str, list[str]] = {}
        # 关键：持有 asyncio.Task 引用，防止 GC 回收导致协程中途消失
        self._background_tasks: set[asyncio.Task] = set()

    def _mark_history(self, internal_id: str) -> None:
        if internal_id and internal_id not in self._history_queue:
            self._history_queue.append(internal_id)
            if len(self._history_queue) > 1000:
                old_id = self._history_queue.pop(0)
                self._processed_feishu_ids.discard(old_id)
                self._processed_tg_ids.discard(old_id)
            if len(self._instagram_fingerprints_by_key) > 1000:
                self._instagram_fingerprints_by_key.pop(next(iter(self._instagram_fingerprints_by_key)), None)

    @staticmethod
    def _is_instagram_item(raw_item: dict) -> bool:
        tags = raw_item.get("ut") or []
        return raw_item.get("pf") == 4 and "instagram" in tags

    @staticmethod
    def _instagram_identity_key(raw_item: dict) -> str:
        u_data = raw_item.get("u") or {}
        handle = (u_data.get("s") or "").lower()
        action = raw_item.get("tw") or "unknown"
        source_id = raw_item.get("ti") or raw_item.get("i") or ""
        return f"ins:{handle}:{action}:{source_id}"

    @staticmethod
    def _stable_media_identity(url: str | None, allow_proxy_decode: bool = True) -> str:
        if not url:
            return ""

        try:
            parsed = urlsplit(url)
        except ValueError:
            return url

        query = parse_qs(parsed.query)
        ig_cache_key = query.get("ig_cache_key")
        if ig_cache_key:
            return f"ig_cache_key:{ig_cache_key[0]}"

        path = unquote(parsed.path.rstrip("/"))
        basename = path.rsplit("/", 1)[-1] if path else ""
        if allow_proxy_decode and basename:
            try:
                padded = basename + ("=" * (-len(basename) % 4))
                decoded = base64.urlsafe_b64decode(padded).decode("utf-8")
                if decoded.startswith(("http://", "https://")):
                    return MessageDeduplicator._stable_media_identity(
                        decoded,
                        allow_proxy_decode=False,
                    )
            except (binascii.Error, ValueError, UnicodeDecodeError):
                pass

        if basename:
            return f"path:{basename}"
        return f"host:{parsed.netloc}"

    @staticmethod
    def _instagram_fingerprint(raw_item: dict) -> str:
        content = raw_item.get("c") if isinstance(raw_item.get("c"), dict) else {}
        media = content.get("m") if isinstance(content, dict) else []
        media_parts = []
        if isinstance(media, list):
            media_parts = [
                {
                    "type": item.get("t"),
                    "identity": MessageDeduplicator._stable_media_identity(item.get("u")),
                }
                for item in media
                if isinstance(item, dict)
            ]

        payload = {
            "ts": raw_item.get("ts") or "",
            "text": content.get("t") if isinstance(content, dict) else "",
            "media": media_parts,
        }
        encoded = json.dumps(payload, ensure_ascii=False, sort_keys=True).encode("utf-8")
        return hashlib.sha1(encoded).hexdigest()[:12]

    def _dedup_identity(self, raw_item: dict) -> str:
        internal_id = raw_item.get("i", "")
        if not internal_id:
            return ""
        if not self._is_instagram_item(raw_item):
            return internal_id

        identity_key = self._instagram_identity_key(raw_item)
        if raw_item.get("cp") != 1:
            return identity_key

        fingerprint = self._instagram_fingerprint(raw_item)
        seen = self._instagram_fingerprints_by_key.setdefault(identity_key, [])
        if not seen:
            seen.append(fingerprint)
            return identity_key
        if fingerprint == seen[0]:
            return identity_key
        if fingerprint in seen:
            return f"{identity_key}:{fingerprint}"

        seen.append(fingerprint)
        logger.warning(
            f"📸 Instagram 同一 GMGN ID 出现不同内容，拆分为独立推送: {identity_key}#{fingerprint}"
        )
        return f"{identity_key}:{fingerprint}"

    @staticmethod
    def _diag_handle(raw_item: dict) -> str:
        u_data = raw_item.get("u") or {}
        handle = (u_data.get("s") or "").lower()
        return handle if handle in config.DIAG_HANDLES else ""

    @staticmethod
    def _diag_item_summary(raw_item: dict) -> str:
        content = raw_item.get("c") if isinstance(raw_item.get("c"), dict) else {}
        reference = raw_item.get("sc") if isinstance(raw_item.get("sc"), dict) else {}
        ref_user = raw_item.get("su") if isinstance(raw_item.get("su"), dict) else {}
        return (
            f"action={raw_item.get('tw') or 'unknown'} cp={raw_item.get('cp')} "
            f"pf={raw_item.get('pf')} internal_id={raw_item.get('i') or ''} "
            f"tweet_id={raw_item.get('ti') or ''} ref=@{ref_user.get('s') or ''} "
            f"content_len={len(content.get('t') or '')} ref_len={len(reference.get('t') or '')}"
        )

    def process(self, raw_item: dict) -> None:
        """处理一条原始 gmgn 数据项。"""
        internal_id = self._dedup_identity(raw_item)
        if not internal_id:
            return

        cp = raw_item.get("cp")
        diag_handle = self._diag_handle(raw_item)
        if diag_handle:
            logger.info(f"🔎 诊断原始入站: @{diag_handle} {self._diag_item_summary(raw_item)}")

        # --- 1. TG 实时推送 & 5s 更新逻辑 ---
        if internal_id not in self._processed_tg_ids:
            self._processed_tg_ids.add(internal_id)
            self._mark_history(internal_id)
            if diag_handle:
                logger.info(f"🔎 诊断去重: @{diag_handle} 首次进入 TG_FAST dispatch_id={internal_id}")
            self._dispatch(raw_item, target="TG_FAST")

            if cp != 1:
                loop = asyncio.get_event_loop()
                timer = loop.call_later(
                    self.TIMEOUT_UPDATE,
                    self._timeout_update,
                    internal_id,
                )
                self._pending_update[internal_id] = (raw_item, timer)
                if diag_handle:
                    logger.info(f"🔎 诊断去重: @{diag_handle} 等待 cp=1 TG_UPDATE dispatch_id={internal_id}")
            else:
                # cp=1 直接到达：完整版已在手，立即触发 TG_UPDATE 进行翻译编辑
                if diag_handle:
                    logger.info(f"🔎 诊断去重: @{diag_handle} cp=1 直接进入 TG_UPDATE dispatch_id={internal_id}")
                self._dispatch(raw_item, target="TG_UPDATE")

        elif cp == 1 and internal_id in self._pending_update:
            _, timer = self._pending_update.pop(internal_id)
            timer.cancel()
            if diag_handle:
                logger.info(f"🔎 诊断去重: @{diag_handle} 收到 cp=1，触发 TG_UPDATE dispatch_id={internal_id}")
            self._dispatch(raw_item, target="TG_UPDATE")
        elif diag_handle:
            logger.info(
                f"🔎 诊断去重: @{diag_handle} TG 已处理过且无需更新 "
                f"cp={cp} dispatch_id={internal_id}"
            )

        # --- 2. 其他默认渠道的 0.5s 延迟去重逻辑 ---
        if internal_id not in self._processed_feishu_ids:
            if cp == 1:
                if internal_id in self._pending_feishu:
                    _, timer = self._pending_feishu.pop(internal_id)
                    timer.cancel()
                self._processed_feishu_ids.add(internal_id)
                self._mark_history(internal_id)
                if diag_handle:
                    logger.info(f"🔎 诊断去重: @{diag_handle} 进入 DEFAULT dispatch_id={internal_id}")
                self._dispatch(raw_item, target="DEFAULT")
            else:
                if internal_id not in self._pending_feishu:
                    loop = asyncio.get_event_loop()
                    timer = loop.call_later(
                        self.TIMEOUT_FEISHU,
                        self._timeout_feishu,
                        internal_id,
                    )
                    self._pending_feishu[internal_id] = (raw_item, timer)
                    if diag_handle:
                        logger.info(f"🔎 诊断去重: @{diag_handle} DEFAULT 等待 cp=1 dispatch_id={internal_id}")
        elif diag_handle:
            logger.info(f"🔎 诊断去重: @{diag_handle} DEFAULT 已处理过 dispatch_id={internal_id}")

    def _timeout_feishu(self, internal_id: str) -> None:
        """超时兜底：完整版没来，用快照版推送，保证不丢消息。"""
        if internal_id in self._pending_feishu:
            raw_item, _ = self._pending_feishu.pop(internal_id)
            logger.warning(f"⏱️ 默认渠道等待完整版超时: {internal_id[:20]}... 使用快照兜底推送")
            self._processed_feishu_ids.add(internal_id)
            self._mark_history(internal_id)
            self._schedule_timeout_dispatch(raw_item, target="DEFAULT")

    def _timeout_update(self, internal_id: str) -> None:
        if internal_id in self._pending_update:
            raw_item, _ = self._pending_update.pop(internal_id)
            logger.info(f"⏱️ TG等待完整版更新超时(5s): {internal_id[:20]}... 尝试引用兜底后更新TG")
            self._schedule_timeout_dispatch(raw_item, target="TG_UPDATE")

    def _schedule_timeout_dispatch(self, raw_item: dict, target: str) -> None:
        task = asyncio.create_task(self._dispatch_timeout_item(raw_item, target))
        self._background_tasks.add(task)
        task.add_done_callback(self._background_tasks.discard)

    async def _dispatch_timeout_item(self, raw_item: dict, target: str) -> None:
        enriched_item = await self._enrich_reference_from_page(raw_item, target)
        self._dispatch(enriched_item, target=target)

    async def _enrich_reference_from_page(self, raw_item: dict, target: str) -> dict:
        if not self._reference_resolver:
            return raw_item
        if raw_item.get("su") or raw_item.get("sc"):
            return raw_item
        if raw_item.get("tw") not in {"reply", "quote", "repost"}:
            return raw_item

        try:
            patch = await self._reference_resolver(raw_item)
        except Exception as exc:
            logger.debug(f"DOM 引用兜底异常，使用快照继续: {exc}")
            return raw_item

        if not isinstance(patch, dict):
            return raw_item
        su = patch.get("su") if isinstance(patch.get("su"), dict) else {}
        sc = patch.get("sc") if isinstance(patch.get("sc"), dict) else {}
        if not su.get("s") or not sc.get("t"):
            return raw_item

        enriched = dict(raw_item)
        enriched.setdefault("si", patch.get("si") or "")
        enriched["su"] = su
        enriched["sc"] = sc
        logger.info(
            f"🧩 {target} 使用 DOM 引用兜底: "
            f"@{(raw_item.get('u') or {}).get('s') or '?'} -> @{su.get('s')} "
            f"ref_len={len(sc.get('t') or '')}"
        )
        return enriched

    def _dispatch(self, raw_item: dict, target: str) -> None:
        """标准化并推送消息。"""
        try:
            dispatch_id = self._dedup_identity(raw_item)
            message = build_standardized_message(raw_item)
            standardized_msg = message.to_dict()
            standardized_msg["_internal_id"] = dispatch_id
            standardized_msg["_source_internal_id"] = raw_item.get("i", "")
            standardized_msg["_dispatch_target"] = target
            standardized_msg["platform_flag"] = raw_item.get("pf")
            if self._is_instagram_item(raw_item):
                identity_key = self._instagram_identity_key(raw_item)
                standardized_msg["_instagram_source_id"] = raw_item.get("ti") or raw_item.get("i") or ""
                standardized_msg["_instagram_identity_fingerprint"] = self._instagram_fingerprint(raw_item)
                standardized_msg["_instagram_identity_collided"] = dispatch_id != identity_key

            log_tag = f"[{message.action.upper()}]"
            summary_text = (
                f"{message.author.handle}: {message.content.text[:50]}..."
                if message.content.text
                else f"{message.author.handle} (无正文)"
            )
            if message.reference:
                summary_text += f" (REF: @{message.reference.author_handle})"

            summary_text += _build_delay_string(raw_item.get("ts", 0))

            logger.info(f"✨ 标准化推送 ({target}) {log_tag} | {summary_text}")
            if (message.author.handle or "").lower() in config.DIAG_HANDLES:
                content_text = (standardized_msg.get("content") or {}).get("text") or ""
                ref_text = (standardized_msg.get("reference") or {}).get("text") or ""
                logger.info(
                    f"🔎 诊断标准化: @{message.author.handle} target={target} "
                    f"dispatch_id={dispatch_id} source_id={raw_item.get('i') or ''} "
                    f"action={message.action} tweet_id={message.tweet_id or ''} "
                    f"content_len={len(content_text)} ref_len={len(ref_text)}"
                )
            task = asyncio.create_task(self._publish(standardized_msg))
            self._background_tasks.add(task)

            def _done_callback(done_task: asyncio.Task) -> None:
                self._background_tasks.discard(done_task)
                if (message.author.handle or "").lower() not in config.DIAG_HANDLES:
                    return
                if done_task.cancelled():
                    logger.warning(
                        f"🔎 诊断发布任务被取消: @{message.author.handle} "
                        f"target={target} dispatch_id={dispatch_id}"
                    )
                    return
                exc = done_task.exception()
                if exc:
                    logger.error(
                        f"🔎 诊断发布任务异常: @{message.author.handle} "
                        f"target={target} dispatch_id={dispatch_id}: {exc}"
                    )
                else:
                    logger.info(
                        f"🔎 诊断发布任务完成: @{message.author.handle} "
                        f"target={target} dispatch_id={dispatch_id}"
                    )

            task.add_done_callback(_done_callback)
        except Exception as e:
            logger.error(f"❌ 数据标准化失败: {e}")


def _build_delay_string(raw_ts: Any) -> str:
    if not raw_ts:
        return ""
    try:
        ts_ms = int(raw_ts)
        is_ms_timestamp = ts_ms > 9_999_999_999
        ts_sec = ts_ms / 1000.0 if is_ms_timestamp else float(ts_ms)
        ms_part = ts_ms % 1000 if is_ms_timestamp else 0
        
        # 1. 源端时间
        ts_str = time.strftime('%H:%M:%S', time.localtime(ts_sec))
        if is_ms_timestamp:
            ts_str += f".{ms_part:03d}"
            
        # 2. 本机收到时间
        recv_time = time.time()
        recv_str = time.strftime('%H:%M:%S', time.localtime(recv_time))
        recv_ms_part = int((recv_time - int(recv_time)) * 1000)
        recv_str += f".{recv_ms_part:03d}"
            
        # 3. 延迟计算
        delay_ms = (recv_time - ts_sec) * 1000
        return f" [GMGN抓取发推时间: {ts_str} | 服务器收到时间: {recv_str} | 端到端耗时: {delay_ms:.0f}ms]"
    except (ValueError, TypeError):
        pass
    return ""

def _format_delay_info(parsed: dict) -> str:
    try:
        if "data" in parsed and isinstance(parsed["data"], list) and len(parsed["data"]) > 0:
            return _build_delay_string(parsed["data"][0].get("ts", 0))
    except Exception:
        pass
    return ""


def _is_gmgn_ws_url(url: str) -> bool:
    if "gmgn.ai" not in url:
        return False
    lowered = url.lower()
    return "/ws" in lowered or "socket.io" in lowered or "transport=websocket" in lowered


def _is_gmgn_polling_url(url: str) -> bool:
    lowered = url.lower()
    return "gmgn.ai" in lowered and "transport=polling" in lowered


def _format_ws_url_for_log(url: str) -> str:
    try:
        parsed = urlsplit(url)
    except ValueError:
        return url
    return urlunsplit((parsed.scheme, parsed.netloc, parsed.path, "", ""))


def _decode_ws_frame_text(frame_data: Any) -> str:
    if isinstance(frame_data, bytes):
        try:
            return frame_data.decode("utf-8")
        except UnicodeDecodeError:
            return ""
    return frame_data if isinstance(frame_data, str) else str(frame_data)


_HEARTBEAT_MAX_LEN = 256  # 心跳帧约 70~90 字节；更长的帧不做 JSON 解析，避免行情帧拖慢回调


def _is_heartbeat_text(text: str) -> bool:
    if not text:
        return False
    if text in {"2", "3", "2probe", "3probe"}:
        return True
    if len(text) > _HEARTBEAT_MAX_LEN or "heartbeat" not in text:
        return False
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError:
        return False
    if not isinstance(parsed, dict):
        return False
    return parsed.get("action") == "heartbeat" or parsed.get("channel") == "heartbeat"


def _is_heartbeat_frame(frame_data: Any) -> bool:
    return _is_heartbeat_text(_decode_ws_frame_text(frame_data))


def _extract_channel_hint(text: str) -> str:
    marker = '"channel"'
    idx = text.find(marker)
    if idx == -1:
        return ""
    colon_idx = text.find(":", idx + len(marker))
    if colon_idx == -1:
        return ""
    quote_start = text.find('"', colon_idx + 1)
    if quote_start == -1:
        return ""
    quote_end = text.find('"', quote_start + 1)
    if quote_end == -1:
        return ""
    return text[quote_start + 1:quote_end]


def _format_ws_frame_preview(frame_data: Any, limit: int = 200) -> str:
    if isinstance(frame_data, bytes):
        try:
            text = frame_data.decode("utf-8")
        except UnicodeDecodeError:
            text = frame_data.hex()
            return f"bytes(hex,len={len(frame_data)}): {text[:limit]}"
        return f"bytes(utf8,len={len(frame_data)}): {text[:limit]!r}"
    text = str(frame_data)
    suffix = "..." if len(text) > limit else ""
    return f"{type(frame_data).__name__}(len={len(text)}): {text[:limit]!r}{suffix}"


class WSFrameStats:
    def __init__(self, interval_seconds: int):
        self.interval_seconds = max(1, interval_seconds)
        self.window_start = time.time()
        self.total = 0
        self.sent = 0
        self.received = 0
        self.heartbeats = 0
        self.target = 0
        self.skipped = 0
        self.channels = Counter()

    def record(self, direction: str, text: str, kind: str) -> None:
        self.total += 1
        if direction == "sent":
            self.sent += 1
        else:
            self.received += 1

        if kind == "heartbeat":
            self.heartbeats += 1
        elif kind == "target":
            self.target += 1
        elif kind == "skipped":
            self.skipped += 1

        channel = _extract_channel_hint(text)
        if channel:
            self.channels[channel] += 1

        self.maybe_log()

    def maybe_log(self) -> None:
        now = time.time()
        if now - self.window_start < self.interval_seconds:
            return

        top_channels = ", ".join(
            f"{channel}:{count}" for channel, count in self.channels.most_common(5)
        ) or "none"
        logger.info(
            "📊 GMGN WS帧统计 "
            f"{int(now - self.window_start)}s | total={self.total} "
            f"sent={self.sent} received={self.received} "
            f"target={self.target} skipped={self.skipped} "
            f"heartbeat={self.heartbeats} top_channels=[{top_channels}]"
        )

        self.window_start = now
        self.total = 0
        self.sent = 0
        self.received = 0
        self.heartbeats = 0
        self.target = 0
        self.skipped = 0
        self.channels.clear()


# ---------------------------------------------------------------------------
#  主入口
# ---------------------------------------------------------------------------
def _cleanup_orphan_processes() -> None:
    """清理上次异常退出遗留的孤儿进程（Xvfb / Chromium）。"""
    for target in ("chromium", "Xvfb"):
        result = subprocess.run(
            ["pkill", "-u", os.environ.get("USER", "ubuntu"), "-f", target],
            capture_output=True,
            check=False,
        )
        killed = result.returncode == 0
        logger.info(f"清理孤儿 {target} 进程: {'✅ 已清理' if killed else '⬜ 无残留'}")


class CrossTabFrameFilter:
    """多标签页热备时同一条推送会从每个标签页各收到一次：内容完全相同的只放行最先到达的那份。"""

    def __init__(self, max_size: int = 5000):
        self._seen: OrderedDict[str, None] = OrderedDict()
        self._max_size = max_size

    def claim(self, item: dict) -> bool:
        key = hashlib.sha1(
            json.dumps(item, ensure_ascii=False, sort_keys=True).encode("utf-8")
        ).hexdigest()
        if key in self._seen:
            return False
        self._seen[key] = None
        if len(self._seen) > self._max_size:
            self._seen.popitem(last=False)
        return True


def _build_distributor_hub(storage: SQLiteStorage | None = None) -> DistributorHub:
    """根据 config 组装分发器集线器。"""
    distributors = [
        # 1. 日志分发器（始终启用）
        LoggingDistributor(),
        # 2. Telegram 频道推送
        TelegramDistributor(
            bot_token=config.TG_BOT_TOKEN,
            default_channel_id=config.TG_CHANNEL_ID,
            enable_default=config.TG_ENABLE_DEFAULT,
            channel_map=config.TG_CHANNEL_MAP,
            filter_handles=config.TG_FILTER_HANDLES,
            storage=storage,
        ),
        # 3. 飞书分组推送 (与 TG 分组同源并发)
        FeishuDistributor(
            app_id=config.FEISHU_APP_ID,
            app_secret=config.FEISHU_APP_SECRET,
            default_webhook=config.FEISHU_WEBHOOK_DEFAULT,
            default_secret=config.FEISHU_SECRET_DEFAULT,
            enable_default=config.FEISHU_ENABLE_DEFAULT,
            channel_map=config.FEISHU_CHANNEL_MAP,
            filter_handles=config.TG_FILTER_HANDLES,
            storage=storage,
        ),
        # 4. Webhook HTTP POST
        WebhookDistributor(
            url=config.WEBHOOK_URL,
            secret=config.WEBHOOK_SECRET,
        ),
        # 5. Binance Square 专用 Webhook（币安聚合端 newsflash 格式）
        BinanceSquareWebhookDistributor(
            url=config.BINANCE_SQUARE_WEBHOOK_URL,
            worker_token=config.BINANCE_SQUARE_WEBHOOK_KEY,
            handles=config.BINANCE_SQUARE_HANDLES,
            notes=config.BINANCE_SQUARE_WEBHOOK_NOTES,
            category=config.BINANCE_SQUARE_WEBHOOK_CATEGORY,
            lang=config.BINANCE_SQUARE_WEBHOOK_LANG,
        ),
        # 6. Instagram 专用 Webhook（InsClawer 兼容格式）
        InstagramWebhookDistributor(
            url=config.INSTAGRAM_WEBHOOK_URL,
            worker_token=config.INSTAGRAM_WEBHOOK_WORKER_TOKEN,
            verify_ssl=config.INSTAGRAM_WEBHOOK_VERIFY_SSL,
            handles=config.INSTAGRAM_WEBHOOK_HANDLES,
            notes=config.INSTAGRAM_WEBHOOK_NOTES,
        ),
    ]
    if config.WS_ENABLE:
        distributors.insert(
            1,
            WebSocketDistributor(
                host=config.WS_HOST,
                port=config.WS_PORT,
                token=config.WS_TOKEN,
                heartbeat_interval=config.WS_HEARTBEAT_INTERVAL,
            ),
        )
    return DistributorHub(distributors, storage=storage)


async def main():
    setup_logging()
    _cleanup_orphan_processes()

    # 打印本次启动时间与 systemd 12h 后预计重启时间
    start_ts = time.time()
    next_restart_ts = start_ts + 43200  # 与 RuntimeMaxSec=43200 对应
    logger.info(
        f"🚀 服务启动 | 本次启动: {time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(start_ts))}"
        f" | 预计重启: {time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(next_restart_ts))}"
    )

    vdisplay = Xvfb(width=config.XVFB_WIDTH, height=config.XVFB_HEIGHT)
    vdisplay.start()

    # 注册停止信号处理器（systemd stop / kill 均会触发）
    loop = asyncio.get_event_loop()
    shutdown_event = asyncio.Event()

    def request_shutdown() -> None:
        if not shutdown_event.is_set():
            logger.info("收到停止信号，准备优雅退出...")
            shutdown_event.set()

    loop.add_signal_handler(signal.SIGTERM, request_shutdown)
    loop.add_signal_handler(signal.SIGINT, request_shutdown)

    browser = BrowserManager()
    storage = SQLiteStorage(config.SUMMARY_DB_PATH)
    hub = _build_distributor_hub(storage)
    summary_scheduler = DailySummaryScheduler(storage, hub)
    deduplicator = MessageDeduplicator(hub.publish, browser.resolve_visible_reference)
    frame_filter = CrossTabFrameFilter()
    # 同时订阅推特频道的热备标签页；任何一个收到的推送都会投递，卡死的标签页单独换掉
    tabs: list[MonitorTab] = []
    # 待关闭的旧标签页（关闭失败或暂时是唯一标签页时先留在这里，每轮重试，不让它长期占资源）
    stale_pages: list = []
    tab_seq = 0
    open_fail_count = 0
    next_open_at = 0.0
    restart_required = False
    ignored_ws_log_count = 0
    heartbeat_count = 0
    last_heartbeat_log = 0.0
    raw_heartbeat_log_count = 0
    frame_stats = WSFrameStats(config.GMGN_WS_FRAME_STATS_INTERVAL)

    try:
        await storage.start()
        await hub.start_all()
        await summary_scheduler.start()

        async with async_playwright() as playwright:
            first_page = await browser.launch(playwright)

            def log_heartbeat(text: str, direction: str) -> bool:
                nonlocal heartbeat_count, last_heartbeat_log, raw_heartbeat_log_count
                if not _is_heartbeat_text(text):
                    return False
                heartbeat_count += 1
                frame_stats.record(direction, text, "heartbeat")
                now = time.time()
                if (
                    raw_heartbeat_log_count < 4
                    or now - last_heartbeat_log >= max(1, config.GMGN_HEARTBEAT_LOG_INTERVAL)
                ):
                    raw_heartbeat_log_count += 1
                    last_heartbeat_log = now
                    logger.info(f"💓 GMGN WS 心跳包 #{heartbeat_count} {direction}: {_format_ws_frame_preview(text)}")
                return True

            def dispatch_items(tab: MonitorTab, parsed: dict, source: str) -> None:
                # 热备标签页会各收到一份相同推送：只放行最先到达的那份，后续流程与单标签页完全一致
                fresh = [item for item in parsed["data"] if isinstance(item, dict) and frame_filter.claim(item)]
                if not fresh:
                    return
                for item in fresh:
                    deduplicator.process(item)
                view = {**parsed, "data": fresh}
                logger.info(
                    f"📦 原始解析消息{source}[{tab.name}]: {json.dumps(view, ensure_ascii=False)}"
                    f"{_format_delay_info(view)}"
                )
                triggers_map = extract_triggers_map(fresh)
                if triggers_map:
                    logger.info(f"🎯 动作提取简报{source}: {triggers_map}")

            def handle_ws_sent_frame(tab: MonitorTab, ws, frame_data) -> None:
                text = _decode_ws_frame_text(frame_data)
                tab.feed()
                if config.GMGN_TARGET_CHANNEL in text:
                    # 页面在这条连接上订阅/退订推特频道，供订阅看门狗判断推送是否还在页面 WS 上
                    if '"unsubscribe"' in text.replace(" ", ""):
                        tab.subscribed_ws.discard(ws)
                    elif ws not in tab.subscribed_ws:
                        tab.subscribed_ws.add(ws)
                        logger.success(
                            f"📡 [{tab.name}] 推特频道已在页面 WS 订阅: {_format_ws_url_for_log(ws.url)} "
                            f"(订阅连接数: {len(tab.subscribed_ws)})"
                        )
                    frame_stats.record("sent", text, "target")
                    return
                if not log_heartbeat(text, "sent"):
                    frame_stats.record("sent", text, "skipped")

            def handle_ws_frame(tab: MonitorTab, frame_data) -> None:
                text = _decode_ws_frame_text(frame_data)
                tab.feed()
                # 推特帧优先：只做一次子串判断就进入解析，其它频道帧不影响它
                if config.GMGN_TARGET_CHANNEL in text:
                    try:
                        parsed = parse_socketio_payload(text)
                        if parsed:
                            dispatch_items(tab, parsed, "")
                    except Exception as e:
                        logger.error(f"❌ 处理 WS 数据时发生错误: {e}")
                    frame_stats.record("received", text, "target")
                    return
                if not log_heartbeat(text, "received"):
                    frame_stats.record("received", text, "skipped")

            def handle_ws_close(tab: MonitorTab, ws) -> None:
                tab.connected_ws.discard(ws)
                tab.subscribed_ws.discard(ws)

            def on_web_socket(tab: MonitorTab, ws) -> None:
                nonlocal ignored_ws_log_count
                if _is_gmgn_ws_url(ws.url):
                    tab.connected_ws.add(ws)
                    tab.feed()
                    logger.success(f"[WS 建立连接][{tab.name}] 监听中... {_format_ws_url_for_log(ws.url)}")
                    ws.on("framesent", lambda frame: handle_ws_sent_frame(tab, ws, frame))
                    ws.on("framereceived", lambda frame: handle_ws_frame(tab, frame))
                    ws.on("close", lambda _: handle_ws_close(tab, ws))
                elif "gmgn.ai" in ws.url and ignored_ws_log_count < 5:
                    ignored_ws_log_count += 1
                    logger.debug(f"忽略非监控 WS: {_format_ws_url_for_log(ws.url)}")

            async def handle_http_response(tab: MonitorTab, response) -> None:
                """拦截 Socket.io HTTP 降级轮询响应，防止 WS 重连间隙漏消息。"""
                try:
                    if not _is_gmgn_polling_url(response.url):
                        return
                    if response.status != 200:
                        logger.warning(f"GMGN Polling 响应异常 [{response.status}]: {response.url}")
                        return

                    tab.feed()
                    text = await response.text()
                    if '42["message"' not in text:
                        return

                    # Engine.IO v4 Polling 格式: "长度:消息内容长度:消息内容..."
                    idx = 0
                    while idx < len(text):
                        colon_idx = text.find(':', idx)
                        if colon_idx == -1:
                            break
                        length_str = text[idx:colon_idx]
                        if not length_str.isdigit():
                            break
                        msg_len = int(length_str)
                        msg_start = colon_idx + 1
                        msg_end = msg_start + msg_len
                        if msg_end > len(text):
                            break
                        msg_content = text[msg_start:msg_end]
                        if msg_content.startswith('42'):
                            parsed = parse_socketio_payload(msg_content)
                            if parsed:
                                dispatch_items(tab, parsed, "(Polling)")
                        idx = msg_end
                except Exception as e:
                    logger.debug(f"Polling 响应解析跳过: {e}")

            def handle_request_failed(request) -> None:
                if "gmgn.ai" not in request.url:
                    return
                failure = request.failure or "unknown"
                if _is_gmgn_ws_url(request.url) or _is_gmgn_polling_url(request.url):
                    logger.warning(f"GMGN 上游连接请求失败: {_format_ws_url_for_log(request.url)} | {failure}")

            def attach_page_handlers(tab: MonitorTab) -> None:
                async def on_response(response) -> None:
                    await handle_http_response(tab, response)

                tab.page.on("websocket", lambda ws: on_web_socket(tab, ws))
                tab.page.on("response", on_response)
                tab.page.on("requestfailed", handle_request_failed)
                tab.page.on("crash", lambda _: logger.error(f"💥 [{tab.name}] 标签页渲染进程崩溃"))

            def sync_primary_page() -> None:
                # DOM 引用兜底等单页操作使用第一个健康标签页
                if tabs:
                    browser.page = tabs[0].page

            async def close_or_defer(page) -> None:
                if not await browser.close_page(page):
                    stale_pages.append(page)

            async def open_tab(page=None, before: set[int] | None = None) -> MonitorTab:
                """开一个监控标签页并进入「我的」推特监控；记录它新拉起的渲染进程，预挂调试会话。

                before 为开标签前已存在的渲染进程；浏览器启动时自带的第一个标签页传空集合，
                否则它自己的渲染进程会被当成「已存在」而漏记。
                """
                nonlocal tab_seq
                tab_seq += 1
                before = set(renderer_cpu_ticks()) if before is None else before
                page = page or await browser.open_page()
                tab = MonitorTab(name=f"T{tab_seq}", page=page)
                attach_page_handlers(tab)
                started = time.time()
                try:
                    await browser.goto_monitor_page(page)
                    await browser.handle_popups(page)
                    await browser.switch_to_mine_tab(page)
                except (PlaywrightError, RuntimeError):
                    await close_or_defer(page)
                    raise
                tab.renderer_pids = set(renderer_cpu_ticks()) - before
                await tab.attach_debugger(browser.context)
                tab.feed()
                tabs.append(tab)
                sync_primary_page()
                logger.success(
                    f"🆕 [{tab.name}] 监控标签页就绪，用时 {time.time() - started:.1f}s，"
                    f"渲染进程 {sorted(tab.renderer_pids) or '未识别'}，当前热备 {len(tabs)}/{config.MONITOR_TAB_COUNT}"
                )
                return tab

            async def retire_tab(tab: MonitorTab, reason: str) -> None:
                """把标签页移出热备并关闭；补位由主循环负责。"""
                if tab in tabs:
                    tabs.remove(tab)
                sync_primary_page()
                logger.warning(f"🗑 [{tab.name}] 移出热备并关闭: {reason}（剩余 {len(tabs)} 个）")
                await close_or_defer(tab.page)

            async def handle_hung_tab(tab: MonitorTab, idle: float) -> None:
                """标签页卡死：采样 CPU → 抓 JS 调用栈留证 → 只结束它自己的渲染进程 → 关闭该标签页。

                必须先采样再抓栈：抓栈会让 V8 暂停，之后卡死进程的 CPU 会降到 0，就认不出来了。
                """
                usage = await sample_renderer_cpu()
                stack = await tab.capture_stack()
                hot = {pid for pid in tab.renderer_pids if usage.get(pid, 0) >= config.HUNG_RENDERER_CPU_PERCENT}
                if not hot:
                    # 渲染进程未识别到时，只考虑不属于其它标签页的高占用进程
                    others = set().union(*(t.renderer_pids for t in tabs if t is not tab))
                    hot = {
                        pid for pid, pct in usage.items()
                        if pct >= config.HUNG_RENDERER_CPU_PERCENT and pid not in others
                    }
                killed = kill_pids(hot)
                logger.critical(
                    f"🧊 [{tab.name}] 标签页卡死: {idle:.0f}秒无 WS 帧，且 {config.PAGE_PROBE_TIMEOUT}秒内无法执行脚本"
                    f"（渲染进程 CPU: {format_cpu(usage)}，已结束: {killed or '无'}）"
                )
                if stack:
                    logger.critical(f"🧊 [{tab.name}] 卡死时 JS 调用栈:\n    " + "\n    ".join(stack))
                await retire_tab(tab, "卡死")

            async def recover_tab(tab: MonitorTab, force_goto: bool, label: str) -> None:
                try:
                    await browser.recover_after_timeout(force_goto=force_goto, page=tab.page)
                    tab.touch()
                except (PlaywrightError, RuntimeError) as e:
                    logger.error(f"[{tab.name}] {label}失败: {e}")
                    await retire_tab(tab, f"{label}失败")

            async def check_tab(tab: MonitorTab) -> None:
                now = time.time()
                idle = tab.idle_seconds()
                # 卡死探测：GMGN 页面约每 5s 发一次 WS 心跳，静默超过 PAGE_STALL_SECONDS 就探测能否执行脚本
                if idle >= config.PAGE_STALL_SECONDS and now - tab.last_probe_at >= config.PAGE_STALL_SECONDS:
                    tab.last_probe_at = now
                    if not await browser.is_responsive(config.PAGE_PROBE_TIMEOUT, tab.page):
                        await handle_hung_tab(tab, idle)
                        return
                    logger.warning(f"⏸ [{tab.name}] {idle:.0f}秒无 WS 帧，页面仍可执行脚本，交给看门狗处理")

                # 看门狗：页面能执行脚本但长时间无 WS 活动（连接断了），刷新/重新导航
                if idle > config.WATCHDOG_TIMEOUT:
                    tab.watchdog_timeout_count += 1
                    force_goto = not tab.connected_ws or tab.watchdog_timeout_count >= 3
                    logger.warning(
                        f"⚠️ [{tab.name}] 看门狗警报: {idle:.0f}秒内未收到上游 WS/Polling 活动，"
                        f"当前连接数: {len(tab.connected_ws)}，{'完整导航' if force_goto else '普通刷新'}"
                    )
                    await recover_tab(tab, force_goto, "刷新重连")
                    tab.unsubscribed_since = None
                    return

                # 订阅看门狗：心跳正常但页面 WS 上没有推特订阅时（GMGN 改版/降级到 Worker），
                # 超过宽限期就重新导航；连续失败时宽限期翻倍（上限 32 倍），避免频繁刷页面
                grace = config.GMGN_SUBSCRIPTION_GRACE_SECONDS * (2 ** min(tab.subscription_recover_count, 5))
                if tab.subscribed_ws:
                    tab.unsubscribed_since = None
                    tab.subscription_recover_count = 0
                elif tab.unsubscribed_since is None:
                    tab.unsubscribed_since = now
                elif now - tab.unsubscribed_since >= grace:
                    tab.subscription_recover_count += 1
                    logger.warning(
                        f"⚠️ [{tab.name}] 订阅看门狗警报: {now - tab.unsubscribed_since:.0f}秒内页面 WS 上没有 "
                        f"{config.GMGN_TARGET_CHANNEL} 订阅（第 {tab.subscription_recover_count} 次），执行完整导航"
                    )
                    await recover_tab(tab, True, "订阅看门狗恢复")
                    tab.unsubscribed_since = time.time()

            async def fill_tabs() -> bool:
                """补足热备标签页；全部标签页都开不起来且连续失败达到上限时返回 False（整进程重启）。"""
                nonlocal open_fail_count, next_open_at
                while len(tabs) < config.MONITOR_TAB_COUNT and time.time() >= next_open_at:
                    try:
                        await open_tab()
                        open_fail_count = 0
                    except (PlaywrightError, RuntimeError) as e:
                        open_fail_count += 1
                        next_open_at = time.time() + min(300, 15 * 2 ** (open_fail_count - 1))
                        logger.error(
                            f"新开监控标签页失败（连续第 {open_fail_count} 次，"
                            f"{next_open_at - time.time():.0f}秒后重试）: {e}"
                        )
                        if not tabs and open_fail_count >= config.RECOVER_MAX_FAILURES:
                            return False
                        break
                return True

            await browser.run_first_login_if_needed()
            await open_tab(first_page, before=set())
            await browser.save_screenshot()
            if not await fill_tabs():
                restart_required = True

            logger.success(
                f"进入挂机监听模式... (热备标签页 {len(tabs)}/{config.MONITOR_TAB_COUNT}，"
                f"{config.WATCHDOG_TIMEOUT}s 看门狗，按 Ctrl+C 终止)"
            )

            while not shutdown_event.is_set() and not restart_required:
                try:
                    await asyncio.wait_for(shutdown_event.wait(), timeout=config.WATCHDOG_POLL_INTERVAL)
                    break
                except asyncio.TimeoutError:
                    pass

                for page in stale_pages.copy():
                    if await browser.close_page(page):
                        stale_pages.remove(page)
                        logger.info("已关闭之前未能关闭的旧标签页")

                for tab in tabs.copy():
                    await check_tab(tab)

                if not await fill_tabs():
                    logger.critical("🔁 监控标签页全部失效且新开连续失败，退出进程交给 systemd 重启")
                    restart_required = True
    except Exception as e:
        if shutdown_event.is_set() and "Target page, context or browser has been closed" in str(e):
            logger.info("停止期间浏览器上下文已关闭，忽略 Playwright 关闭信号。")
        else:
            raise
    finally:
        await summary_scheduler.stop()
        await hub.stop_all()
        await storage.close()
        await browser.close()
        vdisplay.stop()

    if restart_required:
        # 非 0 退出，交给 systemd（Restart=always）整进程重启
        raise SystemExit(1)
