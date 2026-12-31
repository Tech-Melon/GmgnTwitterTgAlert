"""GMGN 监控标签页：单个标签页的运行状态、卡死抓栈与渲染进程归属。

多个标签页同时订阅推特频道做热备；一个标签页卡死时只处理它自己，其它标签页继续收推送。
"""
import asyncio
import os
import signal
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from loguru import logger
from playwright.async_api import BrowserContext, CDPSession, Page
from playwright.async_api import Error as PlaywrightError

STACK_FRAME_LIMIT = 15


def own_descendant_pids() -> set[int]:
    """本进程的全部后代进程（python → playwright driver → chromium → 渲染进程），不会碰到其它程序的浏览器。"""
    parent: dict[int, int] = {}
    for proc in Path("/proc").iterdir():
        if not proc.name.isdigit():
            continue
        try:
            parent[int(proc.name)] = int((proc / "stat").read_text().rsplit(")", 1)[1].split()[1])
        except (OSError, ValueError, IndexError):
            continue
    root = os.getpid()
    result: set[int] = set()
    for pid in parent:
        cur = pid
        while cur in parent and cur > 1:
            cur = parent[cur]
            if cur == root:
                result.add(pid)
                break
    return result


def renderer_cpu_ticks() -> dict[int, int]:
    """本进程拉起的 Chromium 渲染进程累计 CPU 节拍（utime + stime）。"""
    ticks: dict[int, int] = {}
    for pid in own_descendant_pids():
        try:
            if b"--type=renderer" not in Path(f"/proc/{pid}/cmdline").read_bytes():
                continue
            fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
            ticks[pid] = int(fields[11]) + int(fields[12])
        except (OSError, ValueError, IndexError):
            continue
    return ticks


async def sample_renderer_cpu(interval: float = 1.0) -> dict[int, float]:
    """采样 interval 秒内各渲染进程的 CPU 占用百分比。"""
    before = renderer_cpu_ticks()
    await asyncio.sleep(interval)
    after = renderer_cpu_ticks()
    hz = os.sysconf("SC_CLK_TCK")
    return {pid: (after[pid] - before[pid]) / hz / interval * 100 for pid in after if pid in before}


def format_cpu(usage: dict[int, float]) -> str:
    top = sorted(usage.items(), key=lambda kv: kv[1], reverse=True)[:4]
    return ", ".join(f"pid {pid} {pct:.0f}%" for pid, pct in top) or "未知"


def kill_pids(pids: set[int]) -> list[int]:
    killed: list[int] = []
    for pid in sorted(pids):
        try:
            os.kill(pid, signal.SIGKILL)
            killed.append(pid)
        except ProcessLookupError:
            continue
    return killed


@dataclass(eq=False)
class MonitorTab:
    """一个订阅推特频道的 GMGN 标签页。"""

    name: str
    page: Page
    created_at: float = field(default_factory=time.time)
    last_frame_at: float = field(default_factory=time.time)
    last_probe_at: float = 0.0
    connected_ws: set = field(default_factory=set)
    subscribed_ws: set = field(default_factory=set)
    unsubscribed_since: float | None = None
    subscription_recover_count: int = 0
    watchdog_timeout_count: int = 0
    renderer_pids: set[int] = field(default_factory=set)
    debugger: CDPSession | None = None
    _pause_waiter: asyncio.Future | None = None

    def feed(self) -> None:
        """收到真实的 WS/Polling 活动。"""
        self.last_frame_at = time.time()
        self.watchdog_timeout_count = 0

    def touch(self) -> None:
        """刷新/导航完成后重置计时，但保留看门狗累计次数，以便连续失败时升级为完整导航。"""
        self.last_frame_at = time.time()

    def idle_seconds(self) -> float:
        return time.time() - self.last_frame_at

    async def attach_debugger(self, context: BrowserContext) -> None:
        """预先挂好 CDP 调试会话：卡死后再连调试器抓不到栈，必须卡死前就挂上。

        断点全局停用（页面里的 debugger 语句也随之失效），异常不暂停；只有 capture_stack 主动
        请求的 Debugger.pause 会让页面停下。万一仍出现意外暂停，立即恢复执行。
        """
        try:
            session = await context.new_cdp_session(self.page)
            session.on("Debugger.paused", self._on_paused)
            await session.send("Debugger.enable")
            await session.send("Debugger.setPauseOnExceptions", {"state": "none"})
            await session.send("Debugger.setBreakpointsActive", {"active": False})
        except PlaywrightError as e:
            logger.warning(f"[{self.name}] 预挂调试会话失败，卡死时将无法抓栈: {e}")
            return
        self.debugger = session

    def _on_paused(self, event: dict[str, Any]) -> None:
        waiter = self._pause_waiter
        if waiter and not waiter.done():
            waiter.set_result(event)
            return
        if self.debugger:
            asyncio.ensure_future(self._resume_quietly())

    async def _resume_quietly(self) -> None:
        if self.debugger:
            try:
                await asyncio.wait_for(self.debugger.send("Debugger.resume"), timeout=3)
            except (PlaywrightError, asyncio.TimeoutError):
                pass

    async def capture_stack(self, timeout: float = 3.0) -> list[str]:
        """卡死时让 V8 立即暂停，返回当前 JS 调用栈（函数 @脚本:行:列）。"""
        if not self.debugger:
            return []
        self._pause_waiter = asyncio.get_running_loop().create_future()
        try:
            await asyncio.wait_for(self.debugger.send("Debugger.pause"), timeout)
            event = await asyncio.wait_for(self._pause_waiter, timeout)
        except (PlaywrightError, asyncio.TimeoutError) as e:
            logger.warning(f"[{self.name}] 卡死抓栈失败: {type(e).__name__} {e}")
            return []
        finally:
            self._pause_waiter = None
        frames = []
        for frame in event.get("callFrames", [])[:STACK_FRAME_LIMIT]:
            loc = frame.get("location", {})
            script = str(frame.get("url") or "").split("?")[0].rsplit("/", 1)[-1] or "(inline)"
            frames.append(
                f"{frame.get('functionName') or '(anonymous)'} @{script}:"
                f"{loc.get('lineNumber', 0) + 1}:{loc.get('columnNumber', 0) + 1}"
            )
        return frames
