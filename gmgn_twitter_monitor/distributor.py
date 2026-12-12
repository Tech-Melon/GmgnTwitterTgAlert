import asyncio
import base64
import hashlib
import hmac
import html
import json
import os
import re
import tempfile
import time
from contextlib import suppress
from datetime import datetime, timezone, timedelta
from typing import Set
from urllib.parse import urlparse

import aiohttp
import websockets
from loguru import logger
from websockets.server import WebSocketServerProtocol

from . import config as cfg


TEXT_ENRICHMENT_ACTIONS = {"tweet", "reply", "quote", "repost"}


def _diag_enabled(message_or_handle) -> bool:
    if isinstance(message_or_handle, dict):
        handle = (message_or_handle.get("author") or {}).get("handle") or ""
    else:
        handle = str(message_or_handle or "")
    return handle.lower() in cfg.DIAG_HANDLES


def _diag_log(message_or_handle, text: str, *, level: str = "info") -> None:
    if not _diag_enabled(message_or_handle):
        return
    handle = (
        ((message_or_handle.get("author") or {}).get("handle") or "")
        if isinstance(message_or_handle, dict)
        else str(message_or_handle or "")
    )
    log = getattr(logger, level)
    log(f"🔎 诊断下游: @{handle} {text}")


def _is_instagram_message(message: dict) -> bool:
    author = message.get("author") or {}
    tags = author.get("tags") or []
    return message.get("platform_flag") == 4 and "instagram" in tags


def _aggregation_origin(webhook_url: str) -> str:
    """https://weibo.tech-melon.top/internal/receive_instagram → origin（视频 PUT 不走中继）。"""
    parsed = urlparse(webhook_url or "")
    if parsed.scheme and parsed.netloc:
        return f"{parsed.scheme}://{parsed.netloc}"
    return ""


def _is_binance_square_message(message: dict) -> bool:
    """GMGN: pf=0 Twitter, pf=2 币安广场, pf=4 Instagram。"""
    author = message.get("author") or {}
    tags = author.get("tags") or []
    if message.get("platform_flag") == 2:
        return True
    return "binance_square" in tags


def _should_run_text_enrichment(message: dict) -> bool:
    if _is_instagram_message(message):
        from . import config as cfg
        if not cfg.INSTAGRAM_TRANSLATION_ENABLE:
            return False
    return message.get("action") in TEXT_ENRICHMENT_ACTIONS


class BaseDistributor:
    """分发器基类，所有通道必须继承并实现 distribute 方法。"""

    async def start(self) -> None:
        """启动分发器（子类可覆盖）。"""

    async def stop(self) -> None:
        """停止分发器（子类可覆盖）。"""

    async def distribute(self, message: dict) -> None:
        raise NotImplementedError


# ---------------------------------------------------------------------------
#  日志分发器
# ---------------------------------------------------------------------------
class LoggingDistributor(BaseDistributor):
    async def distribute(self, message: dict) -> None:
        logger.debug(f"📝 完整标准 JSON: {message}")


# ---------------------------------------------------------------------------
#  WebSocket 实时广播分发器
# ---------------------------------------------------------------------------
class WebSocketDistributor(BaseDistributor):
    def __init__(self, host: str, port: int, token: str, heartbeat_interval: int):
        self.host = host
        self.port = port
        self.token = token
        self.heartbeat_interval = heartbeat_interval
        self.clients: Set[WebSocketServerProtocol] = set()
        self.server = None

    async def start(self):
        """启动 WebSocket server"""
        self.server = await websockets.serve(
            self._handle_client,
            self.host,
            self.port,
            ping_interval=self.heartbeat_interval,
            ping_timeout=self.heartbeat_interval * 2,
        )
        logger.success(f"🌐 WebSocket 分发服务已启动: ws://{self.host}:{self.port}")

    async def stop(self):
        """关闭 WebSocket server"""
        if self.server:
            self.server.close()
            await self.server.wait_closed()
            logger.info("🔌 WebSocket 分发服务已关闭")

    async def _handle_client(self, websocket: WebSocketServerProtocol):
        """处理单个客户端连接"""
        client_addr = f"{websocket.remote_address[0]}:{websocket.remote_address[1]}"

        try:
            # 等待客户端发送 token 鉴权
            auth_msg = await asyncio.wait_for(websocket.recv(), timeout=10.0)
            auth_data = json.loads(auth_msg)

            if auth_data.get("token") != self.token:
                await websocket.send(json.dumps({"error": "Invalid token"}))
                await websocket.close(1008, "Authentication failed")
                logger.warning(f"❌ 客户端 {client_addr} 鉴权失败")
                return

            # 鉴权成功，加入客户端集合
            self.clients.add(websocket)
            logger.success(f"✅ 客户端 {client_addr} 已连接 (当前在线: {len(self.clients)})")

            # 发送欢迎消息
            await websocket.send(json.dumps({"status": "connected", "message": "Authentication successful"}))

            # 保持连接，等待客户端断开
            try:
                async for _ in websocket:
                    pass  # 忽略客户端发来的消息，只做单向广播
            except websockets.exceptions.ConnectionClosed:
                pass

        except asyncio.TimeoutError:
            logger.warning(f"⏱️ 客户端 {client_addr} 鉴权超时")
        except json.JSONDecodeError:
            logger.warning(f"❌ 客户端 {client_addr} 发送的鉴权消息格式错误")
        except Exception as e:
            logger.error(f"❌ 处理客户端 {client_addr} 时发生错误: {e}")
        finally:
            self.clients.discard(websocket)
            logger.info(f"🔌 客户端 {client_addr} 已断开 (当前在线: {len(self.clients)})")

    async def distribute(self, message: dict) -> None:
        """广播消息给所有已连接客户端"""
        if not self.clients:
            return  # 无客户端时直接跳过

        message_json = json.dumps(message, ensure_ascii=False)
        disconnected_clients = set()

        for client in self.clients:
            try:
                await client.send(message_json)
            except websockets.exceptions.ConnectionClosed:
                disconnected_clients.add(client)
            except Exception as e:
                logger.error(f"❌ 向客户端 {client.remote_address} 发送消息失败: {e}")
                disconnected_clients.add(client)

        # 清理断开的客户端
        for client in disconnected_clients:
            self.clients.discard(client)

        if disconnected_clients:
            logger.info(f"🧹 已清理 {len(disconnected_clients)} 个断开的客户端 (当前在线: {len(self.clients)})")


# ---------------------------------------------------------------------------
#  Telegram 频道推送分发器
# ---------------------------------------------------------------------------
class TelegramDistributor(BaseDistributor):
    """通过 Telegram Bot API 将消息推送到指定频道。

    支持按 author.handle 白名单过滤；内置 429 Rate-Limit 自动退避重试。
    """

    _TG_CHAT_MIN_INTERVAL = 1.1
    _TG_GLOBAL_MIN_INTERVAL = 0.05
    _TG_RATE_LIMIT_PADDING = 0.25
    _TG_MAX_ATTEMPTS = 3
    _TG_UPDATE_MERGE_WAIT = 1.5  # TG_UPDATE 等翻译的时间，到了就合并为单次编辑
    _TG_SLOW_API_LOG_SECONDS = 1.5  # 单次 TG API 超过该耗时打日志

    def __init__(self, bot_token: str, default_channel_id: str, enable_default: bool = False, channel_map: dict[str, str] | None = None, filter_handles: list[str] | None = None, storage=None):
        self.bot_token = bot_token
        self.default_channel_id = default_channel_id
        self.enable_default = enable_default
        self.channel_map = channel_map or {}
        self.filter_handles = [h.lower() for h in (filter_handles or [])]
        self.storage = storage
        self.api_base = f"https://api.telegram.org/bot{bot_token}"
        self._session: aiohttp.ClientSession | None = None
        # Future 用于解决 TG_FAST 与 TG_UPDATE 的竞态条件
        self._msg_history: dict[str, asyncio.Future] = {}
        self._filtered_sent_keys: dict[tuple[str, str], None] = {}
        self._tg_chat_locks: dict[str, asyncio.Lock] = {}
        self._tg_chat_next_at: dict[str, float] = {}
        self._tg_global_lock = asyncio.Lock()
        self._tg_global_next_at = 0.0

    async def start(self):
        if not self.bot_token or (not self.default_channel_id and not self.channel_map):
            logger.info("📱 Telegram 分发器未配置 Token/Channel，已跳过启动")
            return
        self._session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=15))
        filter_desc = ", ".join(self.filter_handles) if self.filter_handles else "全部"
        logger.success(f"📱 Telegram 分发器已启动 (默认开启: {self.enable_default}, 分组数: {len(self.channel_map)}, 过滤: {filter_desc})")

    async def stop(self):
        if self._session:
            await self._session.close()
            logger.info("📱 Telegram 分发器已关闭")

    def _should_forward(self, message: dict) -> bool:
        """根据白名单判断是否需要转发该消息。"""
        if not self.filter_handles:
            return True
        handle = message.get("author", {}).get("handle", "")
        return handle.lower() in self.filter_handles

    @staticmethod
    def _track_matches(category: str, keywords: list[str]) -> bool:
        normalized_category = "".join((category or "").casefold().split())
        return any("".join(kw.casefold().split()) in normalized_category for kw in keywords if kw)

    @staticmethod
    def _escape_html(text: str) -> str:
        """转义 HTML 特殊字符。"""
        return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")

    @staticmethod
    def _normalize_summary_html(text: str) -> str:
        """将模型常见的换行标签转换为 Telegram HTML 支持的换行。"""
        text = re.sub(r"<br\b[^>]*?/?>", "\n", text, flags=re.IGNORECASE)
        text = re.sub(r"</?p\b[^>]*>", "\n", text, flags=re.IGNORECASE)
        text = re.sub(r"</?div\b[^>]*>", "\n", text, flags=re.IGNORECASE)
        text = re.sub(r"<strong\b[^>]*>", "<b>", text, flags=re.IGNORECASE)
        text = re.sub(r"</strong\s*>", "</b>", text, flags=re.IGNORECASE)
        text = re.sub(r"<em\b[^>]*>", "<i>", text, flags=re.IGNORECASE)
        text = re.sub(r"</em\s*>", "</i>", text, flags=re.IGNORECASE)
        return text

    @staticmethod
    def _wrap_blockquote(content: str, raw_text_len: int, threshold: int = 128) -> str:
        """根据原始文本长度决定是否使用可折叠 blockquote。

        ≤ threshold: 普通 blockquote，完整展示
        > threshold: expandable blockquote，折叠后默认显示 3 行
        """
        tag = "blockquote expandable" if raw_text_len > threshold else "blockquote"
        return f"<{tag}>{content}</blockquote>"

    def _format_followers(self, count: int | None) -> str:
        """格式化粉丝数为可读字符串。"""
        if not count:
            return ""
        if count >= 1_000_000:
            return f" · {count / 1_000_000:.1f}M 粉丝"
        if count >= 1_000:
            return f" · {count / 1_000:.1f}K 粉丝"
        return f" · {count} 粉丝"

    @staticmethod
    def _build_tweet_url(message: dict, handle: str, action: str) -> str:
        """根据消息类型构建 Twitter 帖子原文链接（x.com 真实链接）。"""
        tweet_id = message.get("tweet_id", "")
        reference = message.get("reference") or {}
        ref_handle = reference.get("author_handle")
        ref_tweet_id = reference.get("tweet_id")

        if action in ("tweet", "reply", "quote", "pin", "unpin"):
            if tweet_id and handle:
                return f"https://x.com/{handle}/status/{tweet_id}"
        elif action == "repost":
            if ref_handle and ref_tweet_id:
                return f"https://x.com/{ref_handle}/status/{ref_tweet_id}"
            elif tweet_id and handle:
                return f"https://x.com/{handle}/status/{tweet_id}"
        elif action == "delete_post":
            if ref_handle and ref_tweet_id:
                return f"https://x.com/{ref_handle}/status/{ref_tweet_id}"
            elif tweet_id and handle:
                return f"https://x.com/{handle}/status/{tweet_id}"
        elif action in ("follow", "unfollow"):
            t_handle = message.get("unfollow_target", {}).get("handle")
            if t_handle:
                return f"https://x.com/{t_handle}"
        elif action in ("photo", "description", "name", "banner"):
            if handle:
                return f"https://x.com/{handle}"
        return ""

    def _compute_link_preview_options(self, message: dict, handle: str, action: str) -> dict:
        """根据消息数据计算 TG link_preview_options（预览链接 + 是否禁用）。

        该方法可在 TG_FAST 和 TG_UPDATE 中复用，确保 cp=1 编辑时
        能用完整 reference 数据重新计算出正确的预览链接。
        """
        content = message.get("content", {}) or {}
        reference = message.get("reference") or {}
        all_media = (content.get("media") or []) + (reference.get("media") or [])

        has_video = any(m.get("type") == "video" for m in all_media)
        first_photo_url = next(
            (m.get("url") for m in all_media
             if m.get("type") in ("photo", "image", "thumbnail") and m.get("url")),
            None,
        )
        photo_count = sum(
            1 for m in all_media
            if m.get("type") in ("photo", "image", "thumbnail") and m.get("url")
        )

        preview_url = None
        disable_preview = False

        from . import config
        if action == "banner":
            banner_change = message.get("banner_change") or {}
            preview_url = banner_change.get("after") or banner_change.get("before")
        elif handle and handle.lower() in config.BINANCE_SQUARE_HANDLES:
            preview_url = first_photo_url or next(
                (m.get("url") for m in all_media if m.get("url")), None
            )
            if not preview_url:
                disable_preview = True
        elif not has_video and photo_count == 1 and first_photo_url:
            preview_url = first_photo_url
        else:
            if action in ("follow", "unfollow"):
                t_handle = message.get("unfollow_target", {}).get("handle")
                if t_handle:
                    preview_url = f"https://vxtwitter.com/{t_handle}"
            elif action == "repost":
                ref_handle = reference.get("author_handle")
                ref_tweet_id = reference.get("tweet_id")
                if ref_handle and ref_tweet_id:
                    preview_url = f"https://fxtwitter.com/{ref_handle}/status/{ref_tweet_id}"
                elif message.get("tweet_id") and handle:
                    preview_url = f"https://fxtwitter.com/{handle}/status/{message.get('tweet_id')}"
            elif action in ("reply", "quote"):
                ref_handle = reference.get("author_handle")
                ref_tweet_id = reference.get("tweet_id")
                has_content_media = len(content.get("media") or []) > 0
                if has_content_media and message.get("tweet_id") and handle:
                    preview_url = f"https://fxtwitter.com/{handle}/status/{message.get('tweet_id')}"
                elif ref_handle and ref_tweet_id:
                    preview_url = f"https://fxtwitter.com/{ref_handle}/status/{ref_tweet_id}"
                else:
                    tweet_id = message.get("tweet_id", "")
                    if tweet_id and handle:
                        preview_url = f"https://fxtwitter.com/{handle}/status/{tweet_id}"
            elif action == "delete_post":
                ref_handle = reference.get("author_handle")
                ref_tweet_id = reference.get("tweet_id")
                if ref_handle and ref_tweet_id:
                    preview_url = f"https://fxtwitter.com/{ref_handle}/status/{ref_tweet_id}"
                else:
                    tweet_id = message.get("tweet_id", "")
                    if tweet_id and handle:
                        preview_url = f"https://fxtwitter.com/{handle}/status/{tweet_id}"
            elif action in ("tweet", "pin", "unpin"):
                tweet_id = message.get("tweet_id", "")
                if tweet_id and handle:
                    preview_url = f"https://fxtwitter.com/{handle}/status/{tweet_id}"
            else:
                if handle:
                    preview_url = f"https://vxtwitter.com/{handle}"

        lpo = {"is_disabled": disable_preview, "prefer_large_media": True}
        if preview_url:
            lpo["url"] = preview_url
        return lpo

    def _format_message(self, msg: dict, include_text: bool = True) -> str:
        """将标准化 JSON 组装为 TG HTML 头部。"""
        action = msg.get("action", "unknown")
        author = msg.get("author", {})
        handle = author.get("handle", "unknown")
        author_name = self._escape_html(author.get("name") or handle)
        author_followers = self._format_followers(author.get("followers"))
        unfollow_target = msg.get("unfollow_target")

        action_map = {
            "tweet": "📝 发布新推文",
            "repost": "🔄 转推",
            "reply": "💬 回复",
            "quote": "📌 引用推文",
            "follow": "✅ 新增关注",
            "unfollow": "❌ 取消关注",
            "delete_post": "🗑️ 删除推文",
            "photo": "🖼️ 更换头像",
            "banner": "🖼️ 更换横幅",
            "description": "⇧ 简介更新",
            "name": "📛 更改昵称",
            "pin": "📌 置顶推文",
            "unpin": "📍 取消置顶",
        }
        action_text = action_map.get(action, f"❓ {action}")

        lines = []
        author_link = f'👤 <a href="https://x.com/{handle}">{author_name} @{handle}</a>{author_followers}'

        # ──── 关注/取关 ────
        if action in ("follow", "unfollow") and unfollow_target:
            lines.append(f"<b>{action_text}</b>")
            lines.append(author_link)
            t_handle = unfollow_target.get("handle", "?")
            t_name = self._escape_html(unfollow_target.get("name") or t_handle)
            t_followers = self._format_followers(unfollow_target.get("followers"))
            t_link = f'<a href="https://x.com/{t_handle}">{t_name} @{t_handle}</a>{t_followers}'
            prefix = "✅ 关注了" if action == "follow" else "❌ 取关了"
            lines.append(f"{prefix} {t_link}")
            return "\n".join(lines)

        # ──── 其他动作 ────
        lines.append(f"<b>{action_text}</b>")
        lines.append(author_link)
        
        if action in ("repost", "reply", "quote", "delete_post"):
            reference = msg.get("reference") or {}
            ref_handle = reference.get("author_handle")
            ref_name = self._escape_html(reference.get("author_name") or ref_handle or "?")
            ref_followers = self._format_followers(reference.get("author_followers"))
            if ref_handle:
                ref_link = f'<a href="https://x.com/{ref_handle}">{ref_name} @{ref_handle}</a>{ref_followers}'
                prefix_map = {"repost": "🔄 转推了", "reply": "💬 回复了", "quote": "📌 引用了"}
                if action == "delete_post":
                    prefix = prefix_map.get(msg.get("original_action", ""), "↳ 原属于")
                else:
                    prefix = prefix_map.get(action, "➡️ 指向")
                lines.append(f"{prefix} {ref_link}")

        # ──── delete_post ────
        if action == "delete_post" and msg.get("original_action"):
            orig_label = action_map.get(msg.get("original_action"), msg.get("original_action"))
            lines.append(f"  ↳ 原类型: {orig_label}")

        # ──── photo ────
        if action == "photo":
            avatar_change = msg.get("avatar_change")
            if avatar_change:
                b = avatar_change.get("before", "")
                a = avatar_change.get("after", "")
                lines.append("")
                if b: lines.append(f'🅰️ <a href="{b}">旧头像</a>')
                if a: lines.append(f'🅱️ <a href="{a}">新头像</a>')

        # ──── description ────
        if action == "description":
            bio_change = msg.get("bio_change")
            if bio_change:
                lines.append("\n<b>旧简介:</b>")
                lines.append(self._escape_html(bio_change.get("before", "")))
                lines.append("\n<b>新简介:</b>")
                lines.append(self._escape_html(bio_change.get("after", "")))
        elif action == "banner":
            banner_change = msg.get("banner_change")
            if banner_change:
                before = banner_change.get("before", "")
                after = banner_change.get("after", "")
                lines.append("")
                if before:
                    lines.append(f'🅰️ <a href="{before}">旧横幅</a>')
                if after:
                    lines.append(f'🅱️ <a href="{after}">新横幅</a>')
        else:
            if include_text:
                content = msg.get("content") or {}
                text = content.get("text")
                if text:
                    if len(text) > 800: text = text[:800] + "...\n[⬇️ 正文过长已截断]"
                    lines.append("")
                    lines.append(self._wrap_blockquote(self._escape_html(text), len(text)))

                # 展示 reference.text（被回复/引用/转推/删帖的原文），用 blockquote 区分
                reference = msg.get("reference") or {}
                ref_text = reference.get("text")
                if ref_text:
                    if len(ref_text) > 500: ref_text = ref_text[:500] + "...\n[⬇️ 原推过长已截断]"
                    lines.append("")
                    lines.append(self._wrap_blockquote(f"💬 原推：\n{self._escape_html(ref_text)}", len(ref_text)))

        return "\n".join(lines)

    def _tg_chat_key(self, payload: dict) -> str:
        chat_id = payload.get("chat_id")
        return str(chat_id) if chat_id is not None else "__global__"

    def _tg_chat_lock(self, chat_key: str) -> asyncio.Lock:
        lock = self._tg_chat_locks.get(chat_key)
        if lock is None:
            lock = asyncio.Lock()
            self._tg_chat_locks[chat_key] = lock
        return lock

    async def _wait_tg_chat_slot(self, chat_key: str) -> None:
        wait_seconds = self._tg_chat_next_at.get(chat_key, 0.0) - time.monotonic()
        if wait_seconds > 0:
            await asyncio.sleep(wait_seconds)

    async def _wait_tg_global_slot(self) -> None:
        async with self._tg_global_lock:
            wait_seconds = self._tg_global_next_at - time.monotonic()
            if wait_seconds > 0:
                await asyncio.sleep(wait_seconds)
            self._tg_global_next_at = time.monotonic() + self._TG_GLOBAL_MIN_INTERVAL

    def _mark_tg_chat_interval(self, chat_key: str) -> None:
        next_at = time.monotonic() + self._TG_CHAT_MIN_INTERVAL
        self._tg_chat_next_at[chat_key] = max(self._tg_chat_next_at.get(chat_key, 0.0), next_at)

    def _mark_tg_chat_cooldown(self, chat_key: str, retry_after: float) -> None:
        next_at = time.monotonic() + retry_after + self._TG_RATE_LIMIT_PADDING
        self._tg_chat_next_at[chat_key] = max(self._tg_chat_next_at.get(chat_key, 0.0), next_at)

    @staticmethod
    def _parse_retry_after(data: dict) -> float:
        try:
            return max(float(data.get("parameters", {}).get("retry_after", 5)), 1.0)
        except (TypeError, ValueError):
            return 5.0

    async def _send_api_once(self, endpoint: str, payload: dict, chat_key: str) -> tuple[int, dict | str | None]:
        t_wait = time.monotonic()
        await self._wait_tg_chat_slot(chat_key)
        await self._wait_tg_global_slot()
        t_req = time.monotonic()
        status = 0
        try:
            async with self._session.post(f"{self.api_base}/{endpoint}", json=payload) as resp:
                status = resp.status
                if resp.status == 200:
                    self._mark_tg_chat_interval(chat_key)
                    return resp.status, await resp.json()
                if resp.status == 429:
                    data = await resp.json()
                    retry_after = self._parse_retry_after(data)
                    self._mark_tg_chat_cooldown(chat_key, retry_after)
                    return resp.status, data
                self._mark_tg_chat_interval(chat_key)
                return resp.status, await resp.text()
        finally:
            t_end = time.monotonic()
            if t_end - t_wait >= self._TG_SLOW_API_LOG_SECONDS:
                logger.info(
                    f"⏱ TG API 慢请求 endpoint={endpoint} chat={chat_key} status={status} "
                    f"排队={t_req - t_wait:.2f}s 请求={t_end - t_req:.2f}s"
                )

    async def _send_api(self, endpoint: str, payload: dict) -> dict | None:
        """统一调用 TG API，按频道串行限速并内置 429 自动退避。返回响应 dict 或 None。"""
        if not self._session:
            logger.warning("📱 TG 分发器未启动，跳过 API 调用")
            return None

        chat_key = self._tg_chat_key(payload)
        lock = self._tg_chat_lock(chat_key)
        try:
            async with lock:
                for attempt in range(1, self._TG_MAX_ATTEMPTS + 1):
                    status, data = await self._send_api_once(endpoint, payload, chat_key)
                    if status == 200:
                        return data if isinstance(data, dict) else None
                    if status == 429:
                        retry_after = self._parse_retry_after(data if isinstance(data, dict) else {})
                        logger.warning(
                            f"📱 TG 被限流 chat={chat_key} endpoint={endpoint}，"
                            f"{retry_after:g}s 后排队重试 ({attempt}/{self._TG_MAX_ATTEMPTS})"
                        )
                        if attempt < self._TG_MAX_ATTEMPTS:
                            continue
                        body = json.dumps(data, ensure_ascii=False) if isinstance(data, dict) else str(data)
                        logger.error(f"📱 TG 重试仍失败 [429]: {body[:200]}")
                        return None
                    logger.error(f"📱 TG 推送失败 [{status}]: {str(data)[:200]}")
                    return None
        except asyncio.TimeoutError:
            self._mark_tg_chat_interval(chat_key)
            logger.error("📱 TG 推送超时 (15s)")
            return None
        except aiohttp.ClientError as e:
            self._mark_tg_chat_interval(chat_key)
            logger.error(f"📱 TG 推送网络异常: {e}")
            return None
        except Exception as e:
            self._mark_tg_chat_interval(chat_key)
            logger.error(f"📱 TG 推送未知异常: {e}")
            return None

    async def send_summary(self, target_channel_id: str, text: str) -> bool:
        """发送频道定时摘要。"""
        if not self._session or not target_channel_id or not text:
            return False

        text_to_send = self._normalize_summary_html(text)
        if len(text_to_send) > 3900:
            text_to_send = text_to_send[:3850] + "\n\n[摘要过长，TG 内容已截断，请查看飞书完整版]"

        payload = {
            "chat_id": target_channel_id,
            "text": text_to_send,
            "parse_mode": "HTML",
            "disable_web_page_preview": True,
        }
        result = await self._send_api("sendMessage", payload)
        ok = bool(result and result.get("ok"))
        if ok:
            logger.info(f"🧾 TG 频道摘要推送成功 -> {target_channel_id}")
            message_id = (result.get("result") or {}).get("message_id")
            if message_id:
                await self._pin_summary(target_channel_id, message_id)
        return ok

    async def _pin_summary(self, target_channel_id: str, message_id: int) -> None:
        """置顶最新频道摘要；权限不足时不影响摘要发送结果。"""
        payload = {
            "chat_id": target_channel_id,
            "message_id": message_id,
            "disable_notification": True,
        }
        result = await self._send_api("pinChatMessage", payload)
        if result and result.get("ok"):
            logger.info(f"📌 TG 频道摘要已置顶 -> {target_channel_id} #{message_id}")
        else:
            logger.warning(f"📌 TG 频道摘要置顶失败 -> {target_channel_id} #{message_id}")

    async def _translate_and_edit(
        self,
        message_id: int,
        header_no_text: str,
        footer: str,
        message: dict,
        translated_dict: dict[str, str],
        target_channel_id: str,
        link_preview_options: dict | None = None,
        current_text: str | None = None,
        current_link_preview_options: dict | None = None,
    ) -> None:
        """使用预翻译结果编辑已发送的 TG 消息，替换英文正文为中文。"""
        content = message.get("content", {}) or {}
        reference = message.get("reference") or {}
        bio_change = message.get("bio_change") or {}
        text_parts = {}
        if _should_run_text_enrichment(message):
            if content.get("text"):
                text_parts["content"] = content["text"]
            if reference.get("text"):
                text_parts["reference"] = reference["text"]
            if bio_change.get("after"):
                text_parts["bio"] = bio_change["after"]

        # 获取翻译后的文本（如果返回 dict 中缺失，则 fallback 到原文）
        main_text = translated_dict.get("content") or text_parts.get("content", "")
        ref_text = translated_dict.get("reference") or text_parts.get("reference", "")
        bio_text = translated_dict.get("bio") or text_parts.get("bio", "")

        # 提取分析字段（analyzer 返回时会包含 category / summary）
        category = translated_dict.get("category", "")
        summary = translated_dict.get("summary", "")

        # 判断内容是否真的有改变（分析结果也算改变）。如果没有翻译差异，
        # 仍然刷新为 cp=1 完整版，避免 TG_FAST 快照缺少 reply/quote 原文。
        has_analysis = bool(category or summary)
        if (not has_analysis and
            main_text == text_parts.get("content", "") and 
            ref_text == text_parts.get("reference", "") and 
            bio_text == text_parts.get("bio", "")):
            base_text = f"{self._format_message(message)}\n\n{footer}"
            if (
                current_text
                and base_text[:4096] == current_text[:4096]
                and (link_preview_options or {}) == (current_link_preview_options or {})
            ):
                logger.info(f"🌐 翻译结果与原文相同，完整版无需刷新: {target_channel_id}")
                return

            payload = {
                "chat_id": target_channel_id,
                "message_id": message_id,
                "text": base_text[:4096],
                "parse_mode": "HTML",
            }
            if link_preview_options:
                payload["link_preview_options"] = link_preview_options

            result = await self._send_api("editMessageText", payload)
            handle = message.get("author", {}).get("handle", "?")
            if result and result.get("ok"):
                logger.info(f"📱 TG 完整版刷新成功: @{handle} -> {target_channel_id}")
            else:
                logger.warning(f"📱 TG 完整版刷新失败: @{handle} -> {target_channel_id}")
            return

        def format_part(translated: str, original: str, is_ref: bool = False) -> str:
            limit = 500 if is_ref else 800
            if len(translated) > limit: 
                translated = translated[:limit] + "...\n[⬇️ 译文过长已截断]"
            escaped = self._escape_html(translated)
            
            # 如果原文较短（<=80字符）且有实际翻译，附加斜体原文做对比
            if original and len(original) <= 80 and original.strip() != translated.strip():
                # 排查纯表情或纯标点：要求必须包含至少一个字母或数字
                if any(c.isalpha() or c.isdigit() for c in original):
                    # 为了美观，去掉末尾的回车并包裹在括号斜体中
                    orig_clean = original.strip().replace('\n', ' ')
                    escaped += f"\n(<i>{self._escape_html(orig_clean)}</i>)"
            return escaped

        # ──── 组装分析区块（置顶） ────
        analysis_block = ""
        if has_analysis:
            analysis_lines = []
            if category:
                analysis_lines.append(f"🏷️ 赛道: <b>{self._escape_html(category)}</b>")
            if summary:
                analysis_lines.append(f"📋 摘要: {self._escape_html(summary)}")
            analysis_content = "\n".join(analysis_lines)
            analysis_block = f"<blockquote>{analysis_content}</blockquote>\n\n"

        translated_html_parts = []
        if main_text or bio_text:
            t_text = main_text if main_text else bio_text
            o_text = text_parts.get("content", "") if main_text else text_parts.get("bio", "")
            translated_html_parts.append(self._wrap_blockquote(format_part(t_text, o_text, is_ref=False), len(t_text)))
        if ref_text:
            o_ref = text_parts.get("reference", "")
            escaped_ref = format_part(ref_text, o_ref, is_ref=True)
            translated_html_parts.append(self._wrap_blockquote(f"💬 原推翻译：\n{escaped_ref}", len(ref_text)))

        translated_html = "\n\n".join(translated_html_parts)
        
        separator = "—— 🌐 中文翻译 ——\n" if not has_analysis else "—— 🧠 AI 分析 + 翻译 ——\n"
        current_header_no_text = self._format_message(message, include_text=False)
        new_text = f"{current_header_no_text}\n\n{separator}{analysis_block}{translated_html}\n\n{footer}"

        handle = message.get("author", {}).get("handle", "?")

        payload = {
            "chat_id": target_channel_id,
            "message_id": message_id,
            "text": new_text[:4096],
            "parse_mode": "HTML",
        }
        # 保持与 sendMessage 一致的预览设置，防止编辑时卡片丢失
        if link_preview_options:
            payload["link_preview_options"] = link_preview_options

        result = await self._send_api("editMessageText", payload)

        if result and result.get("ok"):
            log_tag = "🧠 TG 分析+翻译" if has_analysis else "🌐 TG 翻译"
            logger.info(f"{log_tag}追加成功: @{handle} -> {target_channel_id}")
        else:
            logger.warning(f"🌐 TG 翻译追加失败: @{handle} -> {target_channel_id}")

    def _build_footer(self, message: dict, handle: str, action: str) -> str:
        tz_cst = timezone(timedelta(hours=8))
        ts = message.get("timestamp", 0)
        tweet_time = datetime.fromtimestamp(ts, tz=tz_cst).strftime("%Y-%m-%d %H:%M:%S") if ts else "未知"
        footer = f"🕒 推文时间: {tweet_time}"

        tweet_url = self._build_tweet_url(message, handle, action)
        if tweet_url:
            footer += f"\n🔗 <a href=\"{tweet_url}\">查看原文</a>"
        return footer

    async def _send_media_change_group(
        self,
        message: dict,
        handle: str,
        target_channel_id: str,
        time_log_str: str,
        change_key: str,
        success_label: str,
    ) -> bool:
        change = message.get(change_key) or {}
        before_url = change.get("before", "")
        after_url = change.get("after", "")
        if not before_url or not after_url:
            return False

        caption = self._format_message(message)[:1024]
        media = json.dumps([
            {"type": "photo", "media": before_url, "caption": caption, "parse_mode": "HTML"},
            {"type": "photo", "media": after_url},
        ])
        payload = {"chat_id": target_channel_id, "media": media}
        result = await self._send_api("sendMediaGroup", payload)
        if result and result.get("ok"):
            logger.info(f"📱 TG {success_label}推送成功: @{handle} -> {target_channel_id} | {time_log_str}")
            if self.storage:
                try:
                    resp_result = result.get("result")
                    msg_id = ""
                    if isinstance(resp_result, list) and resp_result:
                        msg_id = resp_result[0].get("message_id", "")
                    self.storage.record_delivery_background(
                        message,
                        platform="telegram",
                        target_id=target_channel_id,
                        target_label=target_channel_id,
                        external_message_id=msg_id,
                    )
                except Exception as e:
                    logger.debug(f"🗄️ TG delivery 记录失败: {e}")
            return True
        return False

    async def _distribute_to_channel(self, message: dict, handle: str, action: str, target_channel_id: str, time_log_str: str) -> dict | None:
        """推送原文到单个频道，返回推送上下文（含 msg_id）供后续翻译编辑使用。"""
        _diag_log(message, f"TG 准备发送 channel={target_channel_id} action={action}")
        # ──── photo 动作：由于 FxTwitter 无法展示换头像前后的两张图，需要保留 sendMediaGroup ────
        if action == "photo":
            if await self._send_media_change_group(
                message, handle, target_channel_id, time_log_str, "avatar_change", "头像变更"
            ):
                _diag_log(message, f"TG media group 已发送 channel={target_channel_id} action=photo")
                return None  # photo 动作不需要后续翻译编辑

        # ──── banner 动作：展示横幅前后对比图 ────
        if action == "banner":
            if await self._send_media_change_group(
                message, handle, target_channel_id, time_log_str, "banner_change", "横幅变更"
            ):
                _diag_log(message, f"TG media group 已发送 channel={target_channel_id} action=banner")
                return None  # banner 动作不需要后续翻译编辑

        # ──── 计算时间尾部 + 帖子链接 ────
        footer = self._build_footer(message, handle, action)

        # ──── 头部与正文 ────
        header = self._format_message(message)
        initial_text = f"{header}\n\n{footer}"
        
        # ──── 动态计算预览链接 (统一由 _compute_link_preview_options 计算) ────
        link_preview_options = self._compute_link_preview_options(message, handle, action)

        payload = {
            "chat_id": target_channel_id,
            "text": initial_text[:4096],
            "parse_mode": "HTML",
            "link_preview_options": link_preview_options
        }
        
        result = await self._send_api("sendMessage", payload)
        
        if result and result.get("ok"):
            logger.info(f"📱 TG 极简推送成功: @{handle} -> {target_channel_id} | {time_log_str}")

            resp_result = result.get("result")
            msg_id = None
            if isinstance(resp_result, dict):
                msg_id = resp_result.get("message_id")
            elif isinstance(resp_result, list) and len(resp_result) > 0:
                msg_id = resp_result[0].get("message_id")

            if msg_id:
                if self.storage:
                    try:
                        self.storage.record_delivery_background(
                            message,
                            platform="telegram",
                            target_id=target_channel_id,
                            target_label=target_channel_id,
                            external_message_id=msg_id,
                        )
                    except Exception as e:
                        logger.debug(f"🗄️ TG delivery 记录失败: {e}")

                header_no_text = self._format_message(message, include_text=False)
                return {
                    "msg_id": msg_id,
                    "header_no_text": header_no_text,
                    "footer": footer,
                    "channel_id": target_channel_id,
                    "link_preview_options": link_preview_options,
                    "initial_text": initial_text[:4096],
                }
            _diag_log(message, f"TG sendMessage 成功但缺少 message_id channel={target_channel_id}", level="warning")
        else:
            _diag_log(message, f"TG sendMessage 失败 channel={target_channel_id}", level="warning")
        return None

    async def _pre_translate(self, message: dict) -> dict[str, str] | None:
        """翻译一次，供所有频道复用。
        
        优先 await Hub 层创建的共享分析 Task（与推送原文并发，不阻塞）；
        若无 Task 则走原 translator 纯翻译链路。
        """
        if not _should_run_text_enrichment(message):
            return None

        # 优先 await Hub 层创建的共享分析 Task
        analysis_task = message.get("_ai_analysis_task")
        if analysis_task is not None:
            return await analysis_task

        content = message.get("content", {}) or {}
        reference = message.get("reference") or {}
        bio_change = message.get("bio_change") or {}
        text_parts = {}
        if _should_run_text_enrichment(message):
            if content.get("text"):
                text_parts["content"] = content["text"]
            if reference.get("text"):
                text_parts["reference"] = reference["text"]
            if bio_change.get("after"):
                text_parts["bio"] = bio_change["after"]

        if not text_parts:
            return None

        from .translator import translate_texts
        return await translate_texts(text_parts)

    async def _send_filtered_track_channels(
        self,
        message: dict,
        handle: str,
        action: str,
        h_lower: str,
        filtered_channels: list[str],
        handle_filter_map: dict[str, list[str]],
        translated_dict: dict[str, str],
        time_log_str: str,
    ) -> None:
        """AI category 命中赛道过滤后，补发对应 TG 频道并立即编辑为分析版。"""
        if not filtered_channels:
            return

        category = translated_dict.get("category", "")
        passed_filtered = []
        for cid in filtered_channels:
            kws = handle_filter_map.get(cid, [])
            sent_key = (message.get("_internal_id") or message.get("tweet_id") or "", cid)
            if sent_key[0] and sent_key in self._filtered_sent_keys:
                _diag_log(message, f"TG赛道过滤跳过: 频道 {cid} 已补发过")
                logger.debug(f"📱 TG赛道过滤: @{h_lower} 已推送过频道 {cid}，跳过重复补发")
                continue
            if not category:
                _diag_log(message, f"TG赛道过滤跳过: 无 AI category channel={cid}")
                logger.debug(f"📱 TG赛道过滤: @{h_lower} 无 AI category，跳过频道 {cid}")
                continue
            if not self._track_matches(category, kws):
                _diag_log(message, f"TG赛道过滤跳过: category='{category}' 不含 {kws} channel={cid}")
                logger.debug(f"📱 TG赛道过滤: @{h_lower} category='{category}' 不含 {kws}，跳过频道 {cid}")
                continue
            if sent_key[0]:
                self._filtered_sent_keys[sent_key] = None
            passed_filtered.append(cid)

        if not passed_filtered:
            _diag_log(message, f"TG赛道过滤: 无命中频道 filtered={filtered_channels}")
            return

        filtered_push_tasks = [
            self._distribute_to_channel(message, handle, action, cid, time_log_str)
            for cid in passed_filtered
        ]
        filtered_results = await asyncio.gather(*filtered_push_tasks, return_exceptions=True)

        filtered_edit_tasks = []
        for cid, r in zip(passed_filtered, filtered_results):
            sent_key = (message.get("_internal_id") or message.get("tweet_id") or "", cid)
            if isinstance(r, dict) and "msg_id" in r:
                filtered_edit_tasks.append(
                    self._translate_and_edit(
                        r["msg_id"], r["header_no_text"], r["footer"],
                        message, translated_dict, r["channel_id"], r["link_preview_options"],
                        r.get("initial_text"), r.get("link_preview_options")
                    )
                )
            elif isinstance(r, Exception):
                if sent_key[0]:
                    self._filtered_sent_keys.pop(sent_key, None)
                logger.warning(f"📱 TG赛道过滤推送异常: @{h_lower} -> {cid}: {r}")
            else:
                if sent_key[0]:
                    self._filtered_sent_keys.pop(sent_key, None)

        if len(self._filtered_sent_keys) > 2000:
            self._filtered_sent_keys = dict(list(self._filtered_sent_keys.items())[-1000:])
        if filtered_edit_tasks:
            await asyncio.gather(*filtered_edit_tasks, return_exceptions=True)

    async def distribute(self, message: dict) -> None:
        if not self._session:
            _diag_log(message, "TG 跳过: session 未启动", level="warning")
            return
        if not self._should_forward(message):
            _diag_log(message, f"TG 跳过: 不在白名单 filter={self.filter_handles}", level="warning")
            return

        handle = message.get("author", {}).get("handle", "?")
        action = message.get("action", "")
        target = message.get("_dispatch_target")
        internal_id = message.get("_internal_id")
        _diag_log(message, f"TG 进入分发 target={target} action={action} internal_id={internal_id or ''}")

        # 核心：动态路由
        h_lower = handle.lower()
        target_channel_ids = self.channel_map.get(h_lower, [])
        if not target_channel_ids:
            if not self.enable_default:
                _diag_log(message, "TG 跳过: 无路由且默认频道未启用", level="warning")
                return
            target_channel_ids = [self.default_channel_id] if self.default_channel_id else []

        if not target_channel_ids:
            _diag_log(message, "TG 跳过: 目标频道列表为空", level="warning")
            return

        # ── 按赛道过滤规则拆分频道 ──
        # normal_channels: 无过滤，走正常 TG_FAST + TG_UPDATE 流程
        # filtered_channels: 有赛道限制，等 TG_UPDATE 拿到 AI category 后发送
        from . import config as _cfg
        _handle_filter_map = _cfg.TG_CHANNEL_TRACK_FILTER.get(h_lower, {})
        normal_channels = [cid for cid in target_channel_ids if cid not in _handle_filter_map]
        filtered_channels = [cid for cid in target_channel_ids if cid in _handle_filter_map]
        _diag_log(
            message,
            f"TG 路由: targets={target_channel_ids} normal={normal_channels} "
            f"filtered={filtered_channels} track_filter={_handle_filter_map}"
        )

        tz_cst = timezone(timedelta(hours=8))
        ts = message.get("timestamp", 0)
        tweet_time = datetime.fromtimestamp(ts, tz=tz_cst).strftime("%Y-%m-%d %H:%M:%S") if ts else "未知"
        push_time = datetime.now(tz=tz_cst).strftime("%Y-%m-%d %H:%M:%S")
        time_log_str = f"| 🕐 推文时间: {tweet_time} 📡 推送时间: {push_time}"

        if target == "TG_UPDATE":
            if not _should_run_text_enrichment(message):
                _diag_log(message, f"TG_UPDATE 跳过: 非文本增强动作 action={action}")
                logger.debug(f"📱 TG_UPDATE 跳过非正文动作: {action}")
                return

            push_contexts = []
            history_future = None
            if internal_id and internal_id in self._msg_history:
                history = self._msg_history[internal_id]
                if isinstance(history, asyncio.Future):
                    history_future = history
                else:
                    push_contexts = history
            elif not filtered_channels:
                _diag_log(message, f"TG_UPDATE 跳过: 找不到 _msg_history internal_id={internal_id}", level="warning")
                logger.warning(f"📱 TG_UPDATE 找不到 _msg_history: {internal_id[:20] if internal_id else 'None'}")
                return

            translate_future = asyncio.create_task(self._pre_translate(message))

            if history_future is not None:
                try:
                    push_contexts = await asyncio.wait_for(asyncio.shield(history_future), timeout=20)
                except asyncio.TimeoutError:
                    _diag_log(message, f"TG_UPDATE 跳过编辑: 等待普通频道推送结果超时 internal_id={internal_id}", level="warning")
                    logger.warning(f"📱 TG_UPDATE 等待普通频道推送结果超时，跳过编辑: {internal_id[:20] if internal_id else 'None'}")
                    push_contexts = []

            if not push_contexts:
                if not filtered_channels:
                    _diag_log(message, "TG_UPDATE 跳过编辑: push_contexts 为空", level="warning")
                    logger.warning("📱 TG_UPDATE push_contexts 为空，跳过编辑")
                    translate_future.cancel()
                    with suppress(asyncio.CancelledError):
                        await translate_future
                    return

            # 使用 cp=1 完整数据重新计算预览链接（TG_FAST cp=0 可能缺少 reference）
            updated_lpo = self._compute_link_preview_options(message, handle, action)
            updated_footer = self._build_footer(message, handle, action)
            updated_base_text = f"{self._format_message(message)}\n\n{updated_footer}"[:4096]

            # 先短暂等翻译：通常 1s 内完成，拿到就直接一次编辑成「完整版 + 翻译」，
            # 省掉「完整版刷新」这次编辑（连续两次编辑同一条消息，第二次常被 TG 拖慢 4~5s）。
            # 超时（如 AI 分析账号）则退回旧流程：先刷新完整版，再等翻译二次编辑。
            await asyncio.wait({translate_future}, timeout=self._TG_UPDATE_MERGE_WAIT)
            merged = False
            if translate_future.done() and not translate_future.cancelled():
                early_exc = translate_future.exception()
                early_result = None if early_exc else translate_future.result()
                merged = isinstance(early_result, dict) and bool(early_result)

            if not merged:
                refresh_tasks = []
                for r in push_contexts:
                    refresh_tasks.append(
                        self._translate_and_edit(
                            r["msg_id"], r["header_no_text"], updated_footer,
                            message, {}, r["channel_id"], updated_lpo,
                            r.get("initial_text"), r.get("link_preview_options")
                        )
                    )
                if refresh_tasks:
                    await asyncio.gather(*refresh_tasks, return_exceptions=True)
            else:
                _diag_log(message, "TG_UPDATE 翻译已就绪，合并为单次编辑")

            try:
                translate_result = await translate_future
            except Exception as e:
                _diag_log(message, f"TG_UPDATE 翻译/分析异常，已刷新完整版: {e}", level="warning")
                logger.warning(f"📱 TG_UPDATE 翻译/分析异常，已刷新完整版: {e}")
                return
            if not isinstance(translate_result, dict) or not translate_result:
                _diag_log(message, "TG_UPDATE 翻译/分析结果为空，已刷新完整版")
                return

            translated_dict = translate_result

            # 过滤频道不依赖 TG_FAST 的普通频道发送结果。拿到 AI category 后按需补发。
            await self._send_filtered_track_channels(
                message,
                handle,
                action,
                h_lower,
                filtered_channels,
                _handle_filter_map,
                translated_dict,
                time_log_str,
            )

            edit_tasks = []
            for r in push_contexts:
                edit_tasks.append(
                    self._translate_and_edit(
                        r["msg_id"], r["header_no_text"], updated_footer,
                        message, translated_dict, r["channel_id"], updated_lpo,
                        # 合并模式下 TG 上仍是 TG_FAST 快照，需按快照比对是否要编辑
                        r.get("initial_text") if merged else updated_base_text,
                        r.get("link_preview_options") if merged else updated_lpo,
                    )
                )
            if edit_tasks:
                await asyncio.gather(*edit_tasks, return_exceptions=True)
            return

        if target == "TG_FAST":
            # 立即创建 Future，让 TG_UPDATE 可以 await 等待推送完成
            if internal_id and internal_id not in self._msg_history:
                self._msg_history[internal_id] = asyncio.get_event_loop().create_future()
                # 滚动清理
                if len(self._msg_history) > 1000:
                    oldest_key = next(iter(self._msg_history))
                    old_future = self._msg_history.pop(oldest_key)
                    if not old_future.done():
                        old_future.set_result([])

            # TG_FAST 只推无过滤频道（过滤频道等 TG_UPDATE 拿到 AI category 再决定）
            push_tasks = [
                self._distribute_to_channel(message, handle, action, cid, time_log_str)
                for cid in normal_channels
            ]
            try:
                all_results = await asyncio.gather(*push_tasks, return_exceptions=True) if push_tasks else []
                valid_push_contexts = [r for r in all_results if isinstance(r, dict) and "msg_id" in r]
                exceptions = [r for r in all_results if isinstance(r, Exception)]
                fail_count = len(all_results) - len(valid_push_contexts) - len(exceptions)
                _diag_log(
                    message,
                    f"TG_FAST 完成: normal_channels={normal_channels} "
                    f"success={len(valid_push_contexts)} fail={fail_count} exceptions={len(exceptions)}"
                )
            except Exception as e:
                _diag_log(message, f"TG_FAST 异常: {e}", level="error")
                valid_push_contexts = []

            # 设置 Future 结果，解除 TG_UPDATE 的 await 阻塞
            if internal_id and internal_id in self._msg_history:
                future = self._msg_history[internal_id]
                if not future.done():
                    future.set_result(valid_push_contexts)
            return

        # ──── 阶段 1：推送原文（normal_channels）+ 翻译 并发执行 ────
        # 推送任务列表（normal_channels 直接推）
        push_tasks = [
            self._distribute_to_channel(message, handle, action, cid, time_log_str)
            for cid in normal_channels
        ]
        # 翻译任务（只调一次 DeepSeek）
        translate_task = self._pre_translate(message)

        # 并发：所有频道推送 + DeepSeek 翻译 同时执行
        all_results = await asyncio.gather(
            *push_tasks, translate_task if translate_task else asyncio.sleep(0), return_exceptions=True
        )

        # 拆分结果：前 N 个是推送结果，最后一个是翻译结果
        push_results = all_results[:-1]
        translate_result = all_results[-1]

        valid_push_contexts = []
        for r in push_results:
            if isinstance(r, dict) and "msg_id" in r:
                valid_push_contexts.append(r)
        push_exceptions = [r for r in push_results if isinstance(r, Exception)]
        _diag_log(
            message,
            f"TG DEFAULT式推送完成: normal_channels={normal_channels} "
            f"success={len(valid_push_contexts)} exceptions={len(push_exceptions)} "
            f"translate_result={'exception' if isinstance(translate_result, Exception) else bool(translate_result)}"
        )

        if internal_id and valid_push_contexts:
            self._msg_history[internal_id] = valid_push_contexts
            if len(self._msg_history) > 1000:
                self._msg_history.pop(next(iter(self._msg_history)))

        # ──── 阶段 2：翻译完成后，批量编辑所有频道 ────
        if isinstance(translate_result, Exception):
            logger.error(f"🌐 翻译异常: {translate_result}")
            return
        if not translate_result:
            return  # 无需翻译或翻译失败

        translated_dict = translate_result
        edit_tasks = []
        for r in valid_push_contexts:
            edit_tasks.append(
                self._translate_and_edit(
                    r["msg_id"], r["header_no_text"], r["footer"],
                    message, translated_dict, r["channel_id"], r["link_preview_options"],
                    r.get("initial_text"), r.get("link_preview_options")
                )
            )

        if edit_tasks:
            await asyncio.gather(*edit_tasks, return_exceptions=True)

        # ──── 阶段 3：赛道过滤频道 — 拿到 AI category 后按需发送 ────
        await self._send_filtered_track_channels(
            message,
            handle,
            action,
            h_lower,
            filtered_channels,
            _handle_filter_map,
            translated_dict,
            time_log_str,
        )


# ---------------------------------------------------------------------------
#  飞书分组推送分发器
# ---------------------------------------------------------------------------
class FeishuDistributor(BaseDistributor):
    """通过飞书自定义机器人 Webhook 推送交互式卡片消息（按组路由），附带自动大图解析。"""

    def __init__(self, app_id: str, app_secret: str, default_webhook: str, default_secret: str, enable_default: bool = False, channel_map: dict[str, list[dict]] | None = None, filter_handles: list[str] | None = None, storage=None):
        self.app_id = app_id
        self.app_secret = app_secret
        self.default_webhook = default_webhook
        self.default_secret = default_secret
        self.enable_default = enable_default
        self.channel_map = channel_map or {}
        self.filter_handles = [h.lower() for h in (filter_handles or [])]
        self.storage = storage
        self._session: aiohttp.ClientSession | None = None
        self._tenant_access_token: str = ""
        self._token_expire_time: float = 0

    @staticmethod
    async def _await_shared_task(task):
        """安全地 await Hub 层的共享 asyncio.Task。"""
        return await task

    async def start(self):
        if not self.default_webhook and not self.channel_map:
            logger.info("📱 飞书分发器未配置 Webhook/Routing，已跳过启动")
            return
        self._session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10))
        filter_desc = ", ".join(self.filter_handles) if self.filter_handles else "全部"
        logger.success(f"📱 飞书分发器已启动 (默认开启: {self.enable_default}, 分组数: {len(self.channel_map)}, 过滤: {filter_desc})")

    async def stop(self):
        if self._session:
            await self._session.close()
            logger.info("📱 飞书分发器已关闭")

    def _should_forward(self, message: dict) -> bool:
        if not self.filter_handles:
            return True
        handle = message.get("author", {}).get("handle", "")
        return handle.lower() in self.filter_handles

    async def _get_tenant_access_token(self) -> str:
        """获取并缓存 tenant_access_token (有效期一般2小时，提前5分钟刷新)"""
        if not self.app_id or not self.app_secret:
            return ""
        now = time.time()
        if self._tenant_access_token and now < self._token_expire_time - 300:
            return self._tenant_access_token

        url = "https://open.feishu.cn/open-apis/auth/v3/tenant_access_token/internal"
        payload = {"app_id": self.app_id, "app_secret": self.app_secret}
        try:
            async with self._session.post(url, json=payload) as resp:
                data = await resp.json()
                if data.get("code") == 0:
                    self._tenant_access_token = data.get("tenant_access_token")
                    self._token_expire_time = now + data.get("expire", 7200)
                    logger.debug("🔑 成功获取/刷新飞书 tenant_access_token")
                    return self._tenant_access_token
                else:
                    logger.warning(f"🔑 获取飞书 token 失败 (如未开通权限可忽略): {data}")
        except Exception as e:
            logger.error(f"🔑 获取飞书 token 异常: {e}")
        return ""

    async def _upload_image(self, img_url: str) -> str:
        """下载外网图片并上传到飞书，返回 image_key"""
        token = await self._get_tenant_access_token()
        if not token:
            return ""
        try:
            # 1. 下载图片 (优先使用环境变量中的代理，如果没有则直连)
            proxy = os.getenv("http_proxy") or os.getenv("https_proxy")
            async with self._session.get(img_url, proxy=proxy, timeout=10) as r:
                if r.status >= 300: return ""
                img_bytes = await r.read()
            
            # 2. 上传至飞书
            form = aiohttp.FormData()
            form.add_field('image_type', 'message')
            form.add_field('image', img_bytes, filename='image.jpg', content_type='image/jpeg')
            
            headers = {"Authorization": f"Bearer {token}"}
            up_url = "https://open.feishu.cn/open-apis/im/v1/images"
            async with self._session.post(up_url, headers=headers, data=form) as r:
                up_data = await r.json()
                if up_data.get("code") == 0:
                    return up_data["data"]["image_key"]
                else:
                    logger.error(f"🖼️ 飞书上传图片报错: {up_data}")
        except Exception as e:
            logger.error(f"🖼️ 飞书图片处理异常: {e}")
        return ""

    def _gen_sign(self, secret: str, timestamp: int) -> str:
        string_to_sign = f'{timestamp}\n{secret}'
        hmac_code = hmac.new(string_to_sign.encode("utf-8"), digestmod=hashlib.sha256).digest()
        return base64.b64encode(hmac_code).decode('utf-8')

    def _format_markdown(self, msg: dict, translated_dict: dict | None = None, has_video: bool = False) -> tuple[str, str, str]:
        """返回 (标题, 标题颜色, Markdown内容)"""
        translated_dict = translated_dict or {}
        action = msg.get("action", "unknown")
        author = msg.get("author", {})
        handle = author.get("handle", "unknown")
        author_name = author.get("name") or handle
        author_followers = author.get("followers") or 0
        
        followers_str = f"{author_followers}"
        if author_followers >= 1_000_000:
            followers_str = f"{author_followers / 1_000_000:.1f}M"
        elif author_followers >= 1_000:
            followers_str = f"{author_followers / 1_000:.1f}K"

        action_map = {
            "tweet": ("📝 发布新推文", "blue"),
            "repost": ("🔄 转推", "green"),
            "reply": ("💬 回复", "purple"),
            "quote": ("📌 引用推文", "purple"),
            "follow": ("✅ 新增关注", "green"),
            "unfollow": ("❌ 取消关注", "red"),
            "delete_post": ("🗑️ 删除推文", "red"),
            "photo": ("🖼️ 更换头像", "yellow"),
            "banner": ("🖼️ 更换横幅", "yellow"),
            "description": ("⇧ 简介更新", "yellow"),
            "name": ("📛 更改昵称", "yellow"),
            "pin": ("📌 置顶推文", "blue"),
            "unpin": ("📍 取消置顶", "grey"),
        }
        action_text, color = action_map.get(action, (f"❓ {action}", "blue"))

        lines = []

        # ──── AI 分析区块（置顶） ────
        category = translated_dict.get("category", "")
        summary = translated_dict.get("summary", "")
        if category or summary:
            lines.append("━━━━━ 📊 AI 智能分析 ━━━━━")
            if category:
                lines.append(f"🏷️ 赛道: **{category}**")
            if summary:
                lines.append(f"📋 摘要: **{summary}**")
            lines.append("━━━━━━━━━━━━━━━━━━━━")
            lines.append("")

        lines.append(f"👤 [{author_name} @{handle}](https://x.com/{handle}) · *{followers_str} 粉丝*")
        lines.append("---")
        
        # Follow / Unfollow
        if action in ("follow", "unfollow"):
            unfollow_target = msg.get("unfollow_target", {})
            t_handle = unfollow_target.get("handle", "?")
            t_name = unfollow_target.get("name") or t_handle
            
            t_followers = unfollow_target.get("followers") or 0
            t_followers_str = f"{t_followers}"
            if t_followers >= 1_000_000:
                t_followers_str = f"{t_followers / 1_000_000:.1f}M"
            elif t_followers >= 1_000:
                t_followers_str = f"{t_followers / 1_000:.1f}K"
                
            t_bio = unfollow_target.get("bio", "")
            
            prefix = "关注了" if action == "follow" else "取关了"
            lines.append(f"**{prefix}** [{t_name} @{t_handle}](https://x.com/{t_handle}) · *{t_followers_str} 粉丝*")
            if t_bio:
                clean_bio = t_bio.replace('\n', '  ')
                if len(clean_bio) > 200: clean_bio = clean_bio[:200] + "..."
                lines.append(f"> 简介：*{clean_bio}*")
        
        # Content
        content = msg.get("content", {}) or {}
        text = content.get("text", "")
        
        if translated_dict.get("content"):
            t_text = translated_dict.get("content")
            if len(t_text) > 800: t_text = t_text[:800] + "...\n[⬇️ 译文过长已截断]"
            lines.append(t_text)
            # 原文做对比
            if text and len(text) <= 80 and any(c.isalpha() or c.isdigit() for c in text):
                clean_orig = text.strip().replace('\n', ' ')
                lines.append(f"*( {clean_orig} )*")
        elif text:
            if len(text) > 800: text = text[:800] + "...\n[⬇️ 正文过长已截断]"
            lines.append(text)
            
        if has_video:
            lines.append("")
            lines.append("▶️ *[本推文包含视频，请点击下方原文链接观看]*")
        
        # Reference (Quote, Reply, Delete)
        reference = msg.get("reference", {}) or {}
        ref_text = reference.get("text", "")
        ref_handle = reference.get("author_handle")
        if ref_handle:
            lines.append("")
            prefix_map = {"repost": "🔄 转推自", "reply": "💬 回复给", "quote": "📌 引用"}
            prefix = prefix_map.get(action, "➡️ 目标：")
            lines.append(f"**{prefix}** [@{ref_handle}](https://x.com/{ref_handle})")
            
        if translated_dict.get("reference"):
            t_ref = translated_dict.get("reference")
            if len(t_ref) > 500: t_ref = t_ref[:500] + "...\n[⬇️ 译文过长已截断]"
            clean_ref = t_ref.replace('\n', '  ')
            lines.append(f"> *{clean_ref}*")
        elif ref_text:
            if len(ref_text) > 500: ref_text = ref_text[:500] + "...\n[⬇️ 原推过长已截断]"
            clean_ref = ref_text.replace('\n', '  ')
            lines.append(f"> *{clean_ref}*")

        # Links — 根据 action 类型构建帖子原文链接
        action = msg.get("action", "")
        tweet_id = msg.get("tweet_id")
        tweet_url = ""
        if action in ("tweet", "reply", "quote", "pin", "unpin"):
            if tweet_id:
                tweet_url = f"https://x.com/{handle}/status/{tweet_id}"
        elif action in ("repost", "delete_post"):
            r = msg.get("reference") or {}
            rh = r.get("author_handle")
            rt = r.get("tweet_id")
            if rh and rt:
                tweet_url = f"https://x.com/{rh}/status/{rt}"
            elif tweet_id:
                tweet_url = f"https://x.com/{handle}/status/{tweet_id}"
        elif action in ("follow", "unfollow"):
            t_h = (msg.get("unfollow_target") or {}).get("handle")
            if t_h:
                tweet_url = f"https://x.com/{t_h}"
        elif action in ("photo", "description", "name", "banner"):
            tweet_url = f"https://x.com/{handle}"
        
        if tweet_url:
            lines.append("---")
            lines.append(f"[🔗 原文链接]({tweet_url})")

        return action_text, color, "\n".join(lines)

    async def _send_to_webhook(self, webhook: str, secret: str, payload: dict, handle: str, time_log_str: str) -> bool:
        try:
            # 注入签名
            timestamp = int(time.time())
            if secret:
                payload["timestamp"] = str(timestamp)
                payload["sign"] = self._gen_sign(secret, timestamp)
            
            async with self._session.post(webhook, json=payload) as resp:
                body = await resp.text()
                if resp.status < 300:
                    # 飞书 webhook 可能 HTTP 200 但业务层返回错误码
                    try:
                        resp_data = json.loads(body)
                        code = resp_data.get("code", resp_data.get("StatusCode", 0))
                        if code != 0:
                            msg = resp_data.get("msg") or resp_data.get("StatusMessage", "")
                            logger.error(f"📱 飞书推送业务失败: @{handle} [code={code}]: {msg} | webhook={webhook[-20:]}")
                            return False
                    except (json.JSONDecodeError, ValueError):
                        pass
                    logger.info(f"📱 飞书推送成功: @{handle} {time_log_str}")
                    return True
                else:
                    logger.error(f"📱 飞书推送失败: @{handle} [{resp.status}]: {body[:200]}")
                    return False
        except Exception as e:
            logger.error(f"📱 飞书推送异常: @{handle} - {e}")
            return False

    async def send_summary(self, webhook: str, secret: str, title: str, text: str) -> bool:
        """发送频道定时摘要到飞书。"""
        if not self._session or not webhook or not text:
            return False

        content = self._telegram_html_to_markdown(text)

        payload = {
            "msg_type": "interactive",
            "card": {
                "config": {"wide_screen_mode": True},
                "header": {
                    "template": "blue",
                    "title": {"content": title[:80], "tag": "plain_text"},
                },
                "elements": [
                    {"tag": "markdown", "content": content[:12000]},
                ],
            },
        }
        ok = await self._send_to_webhook(webhook, secret, dict(payload), "summary", "")
        if ok:
            logger.info(f"🧾 飞书频道摘要推送成功 -> webhook={webhook[-20:]}")
        return ok

    @staticmethod
    def _telegram_html_to_markdown(text: str) -> str:
        """将 TG 摘要 HTML 粗略转为飞书 Markdown，避免卡片显示标签。"""
        text = re.sub(r'<a href="([^"]+)">(.+?)</a>', r'[\2](\1)', text, flags=re.S)
        text = re.sub(r"</?blockquote(?: expandable)?>", "", text)
        text = re.sub(r"</?b>", "**", text)
        text = re.sub(r"</?i>", "*", text)
        text = re.sub(r"<[^>]+>", "", text)
        return html.unescape(text).strip()

    async def distribute(self, message: dict) -> None:
        if not self._session:
            _diag_log(message, "飞书跳过: session 未启动", level="warning")
            return
        if not self._should_forward(message):
            _diag_log(message, f"飞书跳过: 不在白名单 filter={self.filter_handles}", level="warning")
            return

        handle = message.get("author", {}).get("handle", "?").lower()
        action = message.get("action", "")
        target = message.get("_dispatch_target")
        internal_id = message.get("_internal_id")
        _diag_log(message, f"飞书进入分发 target={target} action={action} internal_id={internal_id or ''}")
        
        # 查找目标配置
        target_configs = self.channel_map.get(handle, [])
        if not target_configs:
            if not self.enable_default:
                _diag_log(message, "飞书跳过: 无路由且默认 webhook 未启用", level="warning")
                return
            if self.default_webhook:
                target_configs = [{"webhook": self.default_webhook, "secret": self.default_secret}]
        
        if not target_configs:
            _diag_log(message, "飞书跳过: 目标 webhook 列表为空", level="warning")
            return
        _diag_log(
            message,
            f"飞书路由: targets={[conf.get('webhook', '')[-20:] for conf in target_configs]} "
            f"has_track_filter={any(conf.get('track_filter') for conf in target_configs)}"
        )

        # 时间日志
        tz_cst = timezone(timedelta(hours=8))
        ts = message.get("timestamp", 0)
        tweet_time = datetime.fromtimestamp(ts, tz=tz_cst).strftime("%Y-%m-%d %H:%M:%S") if ts else "未知"
        push_time = datetime.now(tz=tz_cst).strftime("%Y-%m-%d %H:%M:%S")
        time_log_str = f"| 🕐 推文时间: {tweet_time} 📡 推送时间: {push_time}"

        # --- 准备翻译/分析与媒体 ---
        content = message.get("content", {}) or {}
        reference = message.get("reference") or {}
        bio_change = message.get("bio_change") or {}
        text_parts = {}
        if _should_run_text_enrichment(message):
            if content.get("text"):
                text_parts["content"] = content["text"]
            if reference.get("text"):
                text_parts["reference"] = reference["text"]
            if bio_change.get("after"):
                text_parts["bio"] = bio_change["after"]

        # 解析图片与视频封面
        content_media = content.get("media") or []
        if not content_media:
            content_media = reference.get("media") or []
            
        photo_urls = []
        has_video = False
        for m in content_media:
            m_type = m.get("type")
            m_url = m.get("url")
            if not m_url: continue
            
            if m_type in ("photo", "image", "thumbnail"):
                photo_urls.append(m_url)
            elif m_type == "video":
                has_video = True

        translate_task = None
        if text_parts:
            # 优先 await Hub 层创建的共享分析 Task
            analysis_task = message.get("_ai_analysis_task")
            if analysis_task is not None:
                translate_task = asyncio.ensure_future(self._await_shared_task(analysis_task))
            else:
                from .translator import translate_texts
                translate_task = translate_texts(text_parts)

        has_track_filter = any(conf.get("track_filter") for conf in target_configs)

        translated_dict = {}
        img_keys = []

        if has_track_filter:
            # 先拿到 AI category 并筛目标，避免不命中赛道时仍上传图片。
            if translate_task:
                t_res = await asyncio.gather(translate_task, return_exceptions=True)
                t_res = t_res[0]
                if isinstance(t_res, Exception):
                    logger.error(f"🌐 飞书翻译失败: {t_res}")
                elif t_res:
                    translated_dict = t_res

            filtered_configs = []
            for conf in target_configs:
                track_filter = conf.get("track_filter")
                if track_filter:
                    category = translated_dict.get("category", "")
                    if not category:
                        _diag_log(message, f"飞书赛道过滤跳过: 无 AI category webhook={conf['webhook'][-20:]}")
                        logger.debug(f"📱 赛道过滤: @{handle} 无 AI category，跳过 webhook={conf['webhook'][-20:]}")
                        continue
                    if not TelegramDistributor._track_matches(category, track_filter):
                        _diag_log(
                            message,
                            f"飞书赛道过滤跳过: category='{category}' 不含 {track_filter} "
                            f"webhook={conf['webhook'][-20:]}"
                        )
                        logger.debug(f"📱 赛道过滤: @{handle} category='{category}' 不含 {track_filter}，跳过")
                        continue
                filtered_configs.append(conf)

            target_configs = filtered_configs
            if not target_configs:
                _diag_log(message, "飞书赛道过滤: 无命中 webhook", level="warning")
                return

            upload_tasks = [self._upload_image(url) for url in photo_urls]
            upload_results = await asyncio.gather(*upload_tasks, return_exceptions=True) if upload_tasks else []
            for res in upload_results:
                if isinstance(res, str) and res:
                    img_keys.append(res)
        else:
            # 无赛道过滤时维持原有低延迟策略：翻译和图片上传并发。
            upload_tasks = [self._upload_image(url) for url in photo_urls]
            results = await asyncio.gather(
                *upload_tasks, translate_task if translate_task else asyncio.sleep(0), return_exceptions=True
            )

            if translate_task:
                t_res = results[-1]
                if isinstance(t_res, Exception):
                    logger.error(f"🌐 飞书翻译失败: {t_res}")
                elif t_res:
                    translated_dict = t_res

            for res in (results[:-1] if translate_task else results):
                if isinstance(res, str) and res:
                    img_keys.append(res)

        # --- 组装 Markdown 和卡片 ---
        title, color, markdown_text = self._format_markdown(message, translated_dict, has_video=has_video)
        
        elements = [
            {
                "tag": "markdown",
                "content": markdown_text
            }
        ]

        # 将成功上传的图片内嵌到卡片中（多图使用 img_combination 并列排布）
        if len(img_keys) == 1:
            # 单图保持原样，全宽展示
            elements.append({
                "tag": "img",
                "img_key": img_keys[0],
                "alt": {"tag": "plain_text", "content": "Twitter Image"}
            })
        elif len(img_keys) >= 2:
            # 多图使用 img_combination 多图混排组件
            mode_map = {2: "double", 3: "triple", 4: "bisect"}
            mode = mode_map.get(len(img_keys), "bisect")
            elements.append({
                "tag": "img_combination",
                "combination_mode": mode,
                "corner_radius": "8px",
                "img_list": [{"img_key": key} for key in img_keys[:4]]
            })

        payload = {
            "msg_type": "interactive",
            "card": {
                "config": {"wide_screen_mode": True},
                "header": {
                    "template": color,
                    "title": {
                        "content": title,
                        "tag": "plain_text"
                    }
                },
                "elements": elements
            }
        }
        
        tasks = [
            self._send_to_webhook(conf["webhook"], conf["secret"], dict(payload), handle, time_log_str)
            for conf in target_configs
        ]

        if tasks:
            results = await asyncio.gather(*tasks, return_exceptions=True)
            success_count = sum(1 for result in results if result is True)
            exception_count = sum(1 for result in results if isinstance(result, Exception))
            fail_count = len(results) - success_count - exception_count
            _diag_log(
                message,
                f"飞书发送完成: targets={len(target_configs)} success={success_count} "
                f"fail={fail_count} exceptions={exception_count}"
            )
            if self.storage:
                for conf, result in zip(target_configs, results):
                    if result is True:
                        try:
                            target_id = self.storage.anonymize_target(conf["webhook"])
                            self.storage.record_delivery_background(
                                message,
                                platform="feishu",
                                target_id=target_id,
                                target_label=conf["webhook"][-20:],
                            )
                        except Exception as e:
                            logger.debug(f"🗄️ 飞书 delivery 记录失败: {e}")


# ---------------------------------------------------------------------------
#  Webhook HTTP POST 分发器
# ---------------------------------------------------------------------------
class WebhookDistributor(BaseDistributor):
    """通过 HTTP POST 将 JSON 消息推送到 Webhook 端点。

    支持 HMAC-SHA256 签名校验（X-Signature-SHA256 头），方便接收端验证来源。
    """

    def __init__(self, url: str, secret: str = ""):
        self.url = url
        self.secret = secret
        self._session: aiohttp.ClientSession | None = None

    async def start(self):
        if not self.url:
            logger.info("🪝 Webhook 分发器未配置 URL，已跳过启动")
            return
        self._session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10))
        logger.success(f"🪝 Webhook 分发器已启动 (目标: {self.url})")

    async def stop(self):
        if self._session:
            await self._session.close()
            logger.info("🪝 Webhook 分发器已关闭")

    async def distribute(self, message: dict) -> None:
        if not self.url or not self._session:
            return

        body = json.dumps(message, ensure_ascii=False).encode("utf-8")
        headers = {"Content-Type": "application/json"}

        if self.secret:
            signature = hmac.new(
                self.secret.encode(), body, hashlib.sha256
            ).hexdigest()
            headers["X-Signature-SHA256"] = signature

        try:
            async with self._session.post(self.url, data=body, headers=headers) as resp:
                if resp.status < 300:
                    logger.debug(f"🪝 Webhook 推送成功 [{resp.status}]")
                else:
                    resp_body = await resp.text()
                    logger.error(f"🪝 Webhook 推送失败 [{resp.status}]: {resp_body[:200]}")
        except asyncio.TimeoutError:
            logger.error("🪝 Webhook 推送超时 (10s)")
        except aiohttp.ClientError as e:
            logger.error(f"🪝 Webhook 推送网络异常: {e}")
        except Exception as e:
            logger.error(f"🪝 Webhook 推送未知异常: {e}")


# ---------------------------------------------------------------------------
#  Binance Square 聚合端推送分发器
# ---------------------------------------------------------------------------
class BinanceSquareWebhookDistributor(BaseDistributor):
    """将 GMGN Binance Square 信号转换为币安聚合端 newsflash 格式后推送。"""

    VALID_CATEGORIES = {
        "数字货币及交易对上新",
        "币安最新动态",
        "币安最新活动",
        "法币及交易对上新",
        "下架讯息",
        "钱包维护动态",
        "币安API更新",
        "空投",
    }

    def __init__(
        self,
        url: str,
        worker_token: str,
        handles: list[str] | None = None,
        notes: dict[str, str] | None = None,
        category: str = "币安最新动态",
        lang: str = "zh-CN",
    ):
        self.url = url
        self.worker_token = worker_token
        self.handles = {h.lower() for h in (handles or []) if h}
        self.notes = {k.lower(): v for k, v in (notes or {}).items()}
        self.category = category if category in self.VALID_CATEGORIES else "币安最新动态"
        self.lang = lang
        self._session: aiohttp.ClientSession | None = None

    async def start(self):
        if not self.url:
            logger.info("🔶 Binance Square Webhook 未配置 URL，已跳过启动")
            return
        self._session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10))
        handle_desc = ", ".join(sorted(self.handles)) if self.handles else "全部"
        logger.success(
            f"🔶 Binance Square Webhook 已启动 "
            f"(目标: {self.url}, 栏目: {self.category}, 过滤: {handle_desc})"
        )

    async def stop(self):
        if self._session:
            await self._session.close()
            logger.info("🔶 Binance Square Webhook 已关闭")

    @staticmethod
    def _pick_cover_url(message: dict) -> str:
        content = message.get("content") or {}
        reference = message.get("reference") or {}
        media = (content.get("media") or []) + (reference.get("media") or [])
        for preferred_type in ("image", "photo", "thumbnail"):
            for item in media:
                if item.get("type") == preferred_type and item.get("url"):
                    return item["url"]
        return next((item.get("url") for item in media if item.get("url")), "")

    @staticmethod
    def _stable_numeric_id(message: dict, handle: str) -> int:
        raw_id = str(
            message.get("tweet_id")
            or message.get("_source_internal_id")
            or message.get("_internal_id")
            or message.get("internal_id")
            or ""
        )
        digest = hashlib.sha256(f"binance_square:{handle}:{raw_id}".encode()).hexdigest()
        return int(digest[:12], 16)

    @staticmethod
    def _build_square_url(message: dict, handle: str) -> str:
        post_id = str(message.get("tweet_id") or "").strip()
        if post_id:
            return f"https://www.binance.com/en/square/post/{post_id}"
        return f"https://www.binance.com/en/square/profile/{handle}"

    @staticmethod
    def _action_label(action: str) -> str:
        return {
            "tweet": "发布币安广场动态",
            "reply": "回复币安广场动态",
            "quote": "引用币安广场动态",
            "repost": "转发币安广场动态",
            "pin": "置顶币安广场动态",
        }.get(action, action or "币安广场动态")

    def _build_content(self, message: dict, display_name: str, handle: str) -> str:
        action = message.get("action") or ""
        content = message.get("content") or {}
        reference = message.get("reference") or {}
        lines = [
            f"{display_name} (@{handle}) {self._action_label(action)}",
        ]

        text = content.get("text")
        if text:
            lines.extend(["", str(text)])

        ref_text = reference.get("text")
        ref_handle = reference.get("author_handle")
        if ref_text:
            ref_title = f"引用 @{ref_handle}" if ref_handle else "引用内容"
            lines.extend(["", f"{ref_title}:", str(ref_text)])

        return "\n".join(lines).strip()

    def _build_payload(self, message: dict) -> dict | None:
        if not _is_binance_square_message(message):
            return None
        author = message.get("author") or {}
        handle = (author.get("handle") or "").lower()
        if not handle:
            return None
        if self.handles and handle not in self.handles:
            return None

        action = message.get("action")
        if action not in {"tweet", "reply", "quote", "repost", "pin"}:
            return None

        display_name = self.notes.get(handle) or author.get("name") or handle
        content = self._build_content(message, display_name, handle)
        if not content:
            return None

        title_text = (message.get("content") or {}).get("text") or self._action_label(action)
        title_text = " ".join(str(title_text).split())
        if len(title_text) > 90:
            title_text = f"{title_text[:87]}..."
        title = f"{display_name}: {title_text}" if title_text else f"{display_name} 币安广场动态"

        timestamp = message.get("timestamp") or 0
        try:
            pub_time = int(float(timestamp))
        except (TypeError, ValueError):
            pub_time = 0

        category = self.category if self.category in self.VALID_CATEGORIES else "币安最新动态"
        return {
            "id": str(self._stable_numeric_id(message, handle)),
            "source": "binance",
            "type": "binance",
            "title": title,
            "content": content,
            "url": self._build_square_url(message, handle),
            "pub_time": pub_time or int(time.time()),
            "lang": self.lang,
            "tags": ["币安", category, "币安广场", display_name],
            "is_hot": False,
            "is_top": False,
            "pic": self._pick_cover_url(message),
            "translation": "",
            "ai_summary": "",
        }

    async def distribute(self, message: dict) -> None:
        if not self.url or not self._session:
            return
        if message.get("_dispatch_target") != "DEFAULT":
            return

        payload = self._build_payload(message)
        if not payload:
            return

        headers = {
            "Content-Type": "application/json",
            "X-Worker-Token": self.worker_token,
        }

        try:
            async with self._session.post(self.url, json=payload, headers=headers) as resp:
                resp_body = await resp.text()
                if resp.status >= 300:
                    logger.error(
                        f"🔶 Binance Square Webhook 推送失败 "
                        f"[{resp.status}]: {resp_body[:200]}"
                    )
                    return
                try:
                    res_json = json.loads(resp_body) if resp_body else {}
                except json.JSONDecodeError:
                    res_json = {}
                if (
                    not res_json
                    or res_json.get("status") == "success"
                    or res_json.get("code") == 200
                    or res_json.get("msg") == "success"
                    or res_json.get("ok") is True
                ):
                    logger.info(
                        f"🔶 Binance Square Webhook 推送成功: "
                        f"@{(message.get('author') or {}).get('handle')} "
                        f"{payload['id']} [{resp.status}]"
                    )
                    return
                logger.error(f"🔶 Binance Square Webhook 推送失败: {res_json}")
        except asyncio.TimeoutError:
            logger.error("🔶 Binance Square Webhook 推送超时 (10s)")
        except aiohttp.ClientError as e:
            logger.error(f"🔶 Binance Square Webhook 网络异常: {e}")
        except Exception as e:
            logger.error(f"🔶 Binance Square Webhook 未知异常: {e}")


# ---------------------------------------------------------------------------
#  Instagram Webhook HTTP POST 分发器
# ---------------------------------------------------------------------------
class InstagramWebhookDistributor(BaseDistributor):
    """将 GMGN Instagram 信号转换为 InsClawer webhook 格式后推送。"""

    MAX_RETRY_ATTEMPTS = 3
    RETRY_BASE_DELAY_SECONDS = 0.5
    SEND_INTERVAL_SECONDS = 0.2
    QUEUE_WARN_SIZE = 10

    def __init__(
        self,
        url: str,
        worker_token: str,
        verify_ssl: bool = True,
        handles: list[str] | None = None,
        notes: dict[str, str] | None = None,
    ):
        self.url = url
        self.worker_token = worker_token
        self.verify_ssl = verify_ssl
        self.handles = {h.lower() for h in (handles or []) if h}
        self.notes = {k.lower(): v for k, v in (notes or {}).items()}
        self._session: aiohttp.ClientSession | None = None
        self._media_session: aiohttp.ClientSession | None = None
        self._queue: asyncio.Queue[tuple[dict, dict, asyncio.Future]] | None = None
        self._worker_task: asyncio.Task | None = None

    async def start(self):
        if not self.url:
            logger.info("📸 Instagram Webhook 分发器未配置 URL，已跳过启动")
            return
        self._session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10))
        self._media_session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=180)
        )
        self._queue = asyncio.Queue()
        self._worker_task = asyncio.create_task(self._run_worker())
        handle_desc = ", ".join(sorted(self.handles)) if self.handles else "全部"
        logger.success(f"📸 Instagram Webhook 分发器已启动 (目标: {self.url}, 过滤: {handle_desc})")

    async def stop(self):
        if self._queue:
            with suppress(asyncio.TimeoutError):
                await asyncio.wait_for(self._queue.join(), timeout=60)
        if self._worker_task:
            self._worker_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._worker_task
        if self._session:
            await self._session.close()
        if self._media_session:
            await self._media_session.close()
        logger.info("📸 Instagram Webhook 分发器已关闭")

    @staticmethod
    def _is_instagram_message(message: dict) -> bool:
        return _is_instagram_message(message)

    @staticmethod
    def _format_local_time(timestamp: int | float, tz: timezone) -> str:
        if not timestamp:
            return ""
        return datetime.fromtimestamp(timestamp, tz=tz).strftime("%Y-%m-%d %H:%M:%S")

    @staticmethod
    def _pick_cover_url(media: list[dict]) -> str:
        for preferred_type in ("image", "thumbnail"):
            for item in media:
                if item.get("type") == preferred_type and item.get("url"):
                    return item["url"]
        return next((item.get("url") for item in media if item.get("url")), "")

    @staticmethod
    def _pick_video_url(media: list[dict]) -> str:
        return next(
            (
                item.get("url")
                for item in media
                if item.get("type") == "video" and item.get("url")
            ),
            "",
        )

    @staticmethod
    def _pick_images(media: list[dict], *, has_video: bool, limit: int = 4) -> list[str]:
        urls: list[str] = []
        for item in media or []:
            if not isinstance(item, dict):
                continue
            url = str(item.get("url") or "").strip()
            if not url:
                continue
            mtype = str(item.get("type") or "").strip().lower()
            if mtype == "video":
                continue
            if has_video and mtype == "thumbnail":
                continue
            if url not in urls:
                urls.append(url)
            if len(urls) >= limit:
                break
        return urls

    @staticmethod
    def _build_post_identity(username: str, raw_id: str) -> tuple[str, str]:
        if raw_id.isdigit():
            return f"story_{raw_id}", f"https://www.instagram.com/stories/{username}/{raw_id}/"
        return raw_id, f"https://www.instagram.com/p/{raw_id}/"

    @staticmethod
    def _is_retryable_status(status: int) -> bool:
        return status in {408, 429} or status >= 500

    def _build_payload(self, message: dict) -> dict | None:
        if not self._is_instagram_message(message):
            return None

        action = message.get("action")
        if action not in {"tweet", "photo", "description"}:
            return None

        author = message.get("author") or {}
        username = (author.get("handle") or "").lower()
        if not username:
            return None
        if self.handles and username not in self.handles:
            return None

        raw_id = str(
            message.get("tweet_id")
            or message.get("_instagram_source_id")
            or message.get("internal_id")
            or ""
        )
        if not raw_id:
            return None

        content = message.get("content") or {}
        media = content.get("media") or []
        note = self.notes.get(username, "")
        user_display = f"{note} (@{username})" if note else f"@{username}"
        shortcode, post_url = self._build_post_identity(username, raw_id)

        timestamp = message.get("timestamp") or 0
        try:
            timestamp = float(timestamp)
        except (TypeError, ValueError):
            timestamp = 0.0

        now_utc = datetime.now(timezone.utc)
        if timestamp <= 0:
            timestamp = now_utc.timestamp()
        tz_cst = timezone(timedelta(hours=8))
        now_local = now_utc.astimezone(tz_cst)
        published_time = self._format_local_time(timestamp, tz_cst)
        sys_time = now_local.strftime("%Y-%m-%d %H:%M:%S")
        avatar_url = author.get("avatar") or ""
        cover_url = self._pick_cover_url(media)
        video_url = self._pick_video_url(media)
        images = self._pick_images(media, has_video=bool(video_url), limit=4)
        identity_suffix = str(message.get("_instagram_identity_fingerprint") or "")[:8]
        content_text = content.get("text") or ""

        avatar_change = message.get("avatar_change") or {}
        bio_change = message.get("bio_change") or {}
        change_before = ""
        change_after = ""

        if action == "photo":
            change_before = avatar_change.get("before") or ""
            change_after = avatar_change.get("after") or ""
            avatar_url = change_after or avatar_url
            cover_url = change_after or cover_url or avatar_url
            shortcode = f"avatar_{raw_id}"
            post_url = f"https://www.instagram.com/{username}/"
        elif action == "description":
            change_before = bio_change.get("before") or ""
            change_after = bio_change.get("after") or ""
            content_text = content_text or change_after
            cover_url = cover_url or avatar_url
            shortcode = f"bio_{raw_id}"
            post_url = f"https://www.instagram.com/{username}/"
        elif shortcode.startswith("story_") and not content_text.startswith("[Story]"):
            content_text = f"[Story] {content_text}".strip()
        elif video_url and not content_text.startswith("[Reel]"):
            content_text = f"[Reel] {content_text}".strip()

        if message.get("_instagram_identity_collided") and identity_suffix:
            shortcode = f"{shortcode}_{identity_suffix}"

        payload = {
            "username": username,
            "note": note,
            "shortcode": shortcode,
            "content": content_text,
            "cover_url": cover_url,
            "video_url": video_url,
            "images": images,
            "avatar_url": avatar_url,
            "profile_pic_url": avatar_url,
            "taken_at": timestamp,
            "post_url": post_url,
            "detected_at": now_utc.isoformat(),
            "time": published_time,
            "timestamp": timestamp,
            "sys_time": sys_time,
            "avatar": avatar_url,
            "cover": cover_url,
            "link": post_url,
            "user": user_display,
            "type": "instagram",
            "action": action,
            "event": action,
            "change_before": change_before,
            "change_after": change_after,
            "display_name": user_display,
        }
        if action == "description":
            payload.update(
                {
                    "change_type": "biography",
                    "old_biography": change_before,
                    "new_biography": change_after,
                }
            )
        if isinstance(message.get("ai_result"), dict):
            payload["ai_result"] = message["ai_result"]
        return payload

    async def _prepare_media(self, payload: dict) -> None:
        video_url = str(payload.get("video_url") or "").strip()
        shortcode = str(payload.get("shortcode") or "").strip()
        if not video_url or not shortcode:
            return
        if shortcode.startswith(("avatar_", "bio_")):
            return
        play_src = await self._upload_instagram_video(shortcode, video_url)
        if play_src:
            payload["play_src"] = play_src

    async def _upload_instagram_video(self, shortcode: str, video_url: str) -> str:
        if not self._media_session:
            return ""
        origin = _aggregation_origin(self.url)
        put_base = cfg.INSTAGRAM_MEDIA_UPLOAD_URL or (
            f"{origin}/internal/instagram_media" if origin else ""
        )
        if not put_base:
            logger.warning("📸 Instagram 视频上传未配置 origin，跳过转存")
            return ""
        put_url = f"{put_base.rstrip('/')}/{shortcode}"
        max_bytes = int(
            getattr(cfg, "INSTAGRAM_MEDIA_MAX_BYTES", 64 * 1024 * 1024)
            or 64 * 1024 * 1024
        )
        timeout = aiohttp.ClientTimeout(total=180)
        tmp_path = None
        try:
            async with self._media_session.get(
                video_url, timeout=timeout, ssl=self.verify_ssl
            ) as resp:
                if resp.status != 200:
                    logger.warning(
                        f"📸 Instagram 视频下载 HTTP {resp.status}: {shortcode}"
                    )
                    return ""
                written = 0
                head = b""
                fd, tmp_path = tempfile.mkstemp(suffix=".mp4")
                with os.fdopen(fd, "wb") as fh:
                    async for chunk in resp.content.iter_chunked(256 * 1024):
                        written += len(chunk)
                        if written > max_bytes:
                            logger.warning(f"📸 Instagram 视频过大，丢弃: {shortcode}")
                            return ""
                        if len(head) < 16:
                            head += chunk[: 16 - len(head)]
                        fh.write(chunk)
            if written < 1024 or len(head) < 8 or head[4:8] != b"ftyp":
                logger.warning(f"📸 Instagram 视频非 MP4，丢弃: {shortcode}")
                return ""
            headers = {
                "Content-Type": "video/mp4",
                "Content-Length": str(written),
                "X-Worker-Token": self.worker_token,
                "X-API-Key": self.worker_token,
            }
            with open(tmp_path, "rb") as fh:
                async with self._media_session.put(
                    put_url,
                    data=fh,
                    headers=headers,
                    timeout=timeout,
                    ssl=self.verify_ssl,
                ) as put_resp:
                    body_text = await put_resp.text()
                    if put_resp.status == 200:
                        play_src = ""
                        with suppress(Exception):
                            play_src = (json.loads(body_text) or {}).get("play_src") or ""
                        play_src = play_src or f"/media/instagram/{shortcode}.mp4"
                        logger.success(
                            f"📸 Instagram 视频已转存 {shortcode} ({written / 1024 / 1024:.1f}MB)"
                        )
                        return play_src
                    logger.error(
                        f"📸 Instagram 视频上传失败 HTTP {put_resp.status}: {body_text[:200]}"
                    )
        except Exception as e:
            logger.error(f"📸 Instagram 视频转存异常 {shortcode}: {e}")
        finally:
            if tmp_path:
                with suppress(OSError):
                    os.remove(tmp_path)
        return ""

    async def distribute(self, message: dict) -> None:
        if not self.url or not self._session:
            return
        if message.get("_dispatch_target") != "DEFAULT":
            return

        payload = self._build_payload(message)
        if not payload:
            return

        headers = {
            "Content-Type": "application/json",
            "X-Worker-Token": self.worker_token,
        }

        if not self._queue:
            await self._prepare_media(payload)
            await self._post_payload(payload, headers)
            return

        loop = asyncio.get_running_loop()
        future = loop.create_future()
        queue_size = self._queue.qsize()
        await self._queue.put((payload, headers, future))
        if queue_size >= self.QUEUE_WARN_SIZE:
            logger.warning(
                f"📸 Instagram Webhook 队列积压: 前方 {queue_size} 条，"
                f"当前 @{payload['username']} {payload['shortcode']}"
            )
        elif queue_size:
            logger.debug(f"📸 Instagram Webhook 已排队: @{payload['username']} {payload['shortcode']} (前方 {queue_size} 条)")
        await future

    async def _run_worker(self) -> None:
        assert self._queue is not None
        while True:
            payload, headers, future = await self._queue.get()
            try:
                await self._prepare_media(payload)
                await self._post_payload(payload, headers)
                if not future.done():
                    future.set_result(None)
            except Exception as e:
                if not future.done():
                    future.set_exception(e)
            finally:
                self._queue.task_done()
                await asyncio.sleep(self.SEND_INTERVAL_SECONDS)

    async def _post_payload(self, payload: dict, headers: dict) -> None:
        for attempt in range(1, self.MAX_RETRY_ATTEMPTS + 1):
            try:
                async with self._session.post(
                    self.url,
                    json=payload,
                    headers=headers,
                    ssl=self.verify_ssl,
                ) as resp:
                    if resp.status < 300:
                        logger.info(f"📸 Instagram Webhook 推送成功: @{payload['username']} {payload['shortcode']} [{resp.status}]")
                        return

                    resp_body = await resp.text()
                    if not self._is_retryable_status(resp.status):
                        logger.error(f"📸 Instagram Webhook 推送失败 [{resp.status}]: {resp_body[:200]}")
                        return

                    if attempt >= self.MAX_RETRY_ATTEMPTS:
                        logger.error(f"📸 Instagram Webhook 重试后仍失败 [{resp.status}]: {resp_body[:200]}")
                        return

                    retry_after = resp.headers.get("Retry-After")
                    delay = self._compute_retry_delay(attempt, retry_after)
                    logger.warning(
                        f"📸 Instagram Webhook 推送失败 [{resp.status}]，"
                        f"{delay:.1f}s 后重试 ({attempt}/{self.MAX_RETRY_ATTEMPTS}): {resp_body[:120]}"
                    )
                    await asyncio.sleep(delay)
            except asyncio.TimeoutError:
                if attempt >= self.MAX_RETRY_ATTEMPTS:
                    logger.error("📸 Instagram Webhook 重试后仍超时 (10s)")
                    return
                delay = self._compute_retry_delay(attempt)
                logger.warning(f"📸 Instagram Webhook 推送超时，{delay:.1f}s 后重试 ({attempt}/{self.MAX_RETRY_ATTEMPTS})")
                await asyncio.sleep(delay)
            except aiohttp.ClientError as e:
                if attempt >= self.MAX_RETRY_ATTEMPTS:
                    logger.error(f"📸 Instagram Webhook 重试后仍网络异常: {e}")
                    return
                delay = self._compute_retry_delay(attempt)
                logger.warning(f"📸 Instagram Webhook 网络异常，{delay:.1f}s 后重试 ({attempt}/{self.MAX_RETRY_ATTEMPTS}): {e}")
                await asyncio.sleep(delay)
            except Exception as e:
                logger.error(f"📸 Instagram Webhook 推送未知异常: {e}")
                return

    def _compute_retry_delay(self, attempt: int, retry_after: str | None = None) -> float:
        if retry_after:
            try:
                return min(float(retry_after), 5.0)
            except ValueError:
                pass
        return self.RETRY_BASE_DELAY_SECONDS * (2 ** (attempt - 1))


# ---------------------------------------------------------------------------
#  分发器集线器
# ---------------------------------------------------------------------------
class DistributorHub:
    """管理所有分发器的生命周期与消息扇出。"""

    def __init__(self, distributors: list[BaseDistributor] | None = None, storage=None):
        self.distributors = distributors or []
        self.storage = storage
        self._shared_translation_tasks = {}

    async def start_all(self) -> None:
        """依次启动所有分发器。"""
        for d in self.distributors:
            try:
                await d.start()
            except Exception as e:
                logger.error(f"❌ 分发器启动失败: {type(d).__name__} - {e}")

    async def stop_all(self) -> None:
        """依次停止所有分发器。"""
        for d in self.distributors:
            try:
                await d.stop()
            except Exception as e:
                logger.error(f"❌ 分发器停止失败: {type(d).__name__} - {e}")

    async def publish(self, message: dict) -> None:
        """将消息广播到所有分发器（并发执行，单个失败不影响其余）。
        
        对 AI_ANALYZE_HANDLES 中的 handle，创建共享的分析 Task（不阻塞），
        注入 message['_ai_analysis_task']，供 TG/飞书分发器在各自的并发流程中 await。
        这样推送原文不会被分析阻塞，保持“先发后改”的低延迟策略。
        """
        target = message.get("_dispatch_target", "DEFAULT")

        if self.storage:
            try:
                self.storage.record_message_background(message)
            except Exception as e:
                logger.debug(f"🗄️ message 记录失败: {e}")

        # ──── 创建共享分析 Task（不 await，与推送原文并发） ────
        from . import config as cfg
        handle = message.get("author", {}).get("handle", "").lower()
        if (
            handle in cfg.AI_ANALYZE_HANDLES
            and target != "TG_FAST"
            and _should_run_text_enrichment(message)
        ):
            content = message.get("content", {}) or {}
            reference = message.get("reference") or {}
            bio_change = message.get("bio_change") or {}
            text_parts = {}
            if content.get("text"):
                text_parts["content"] = content["text"]
            if reference.get("text"):
                text_parts["reference"] = reference["text"]
            if bio_change.get("after"):
                text_parts["bio"] = bio_change["after"]

            if text_parts:
                content_hash = hash(json.dumps(text_parts, sort_keys=True))
                if content_hash in self._shared_translation_tasks:
                    message["_ai_analysis_task"] = self._shared_translation_tasks[content_hash]
                else:
                    from .analyzer import analyze_tweet
                    logger.info(f"🧠 Hub: 创建 @{handle} 的共享分析 Task ({target})")
                    # 创建 Task 但不 await，多个分发器可以安全地 await 同一个 Task
                    task = asyncio.create_task(analyze_tweet(text_parts, handle=handle))
                    self._shared_translation_tasks[content_hash] = task
                    # 确保执行完成后从共享字典中移除，避免内存泄漏
                    task.add_done_callback(lambda t: self._shared_translation_tasks.pop(content_hash, None))
                    message["_ai_analysis_task"] = task

        tasks = []
        task_distributors = []  # 记录实际参与分发的 distributor，与 tasks 一一对应
        for distributor in self.distributors:
            is_tg = isinstance(distributor, TelegramDistributor)
            if target == "TG_FAST":
                if is_tg:
                    tasks.append(distributor.distribute(message))
                    task_distributors.append(distributor)
            elif target == "TG_UPDATE":
                if is_tg:
                    tasks.append(distributor.distribute(message))
                    task_distributors.append(distributor)
            elif target == "DEFAULT":
                if not is_tg:
                    tasks.append(distributor.distribute(message))
                    task_distributors.append(distributor)

        _diag_log(
            message,
            f"Hub 任务选择: target={target} distributors="
            f"{[type(d).__name__ for d in task_distributors]}"
        )
        if not tasks:
            _diag_log(message, f"Hub 跳过: target={target} 无可执行 distributor", level="warning")
            return
            
        results = await asyncio.gather(*tasks, return_exceptions=True)
        exception_count = sum(1 for result in results if isinstance(result, Exception))
        _diag_log(
            message,
            f"Hub 任务完成: target={target} distributors={len(task_distributors)} "
            f"exceptions={exception_count}"
        )
        for distributor, result in zip(task_distributors, results):
            if isinstance(result, Exception):
                _diag_log(
                    message,
                    f"Hub distributor 异常: {type(distributor).__name__} - {result}",
                    level="error",
                )
                logger.error(f"❌ 分发失败: {type(distributor).__name__} - {result}")
