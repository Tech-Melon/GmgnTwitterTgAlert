# GMGN 授权更新

授权链接形如 `https://gmgn.ai/tglogin?user_id=...&code=...&id=...`。在监控进程的浏览器里打开它并等待 8 秒，GMGN 会自己写入登录态。不需要清 cookie，不需要先打开首页，也不需要改登录请求。

## 硬性规则

1. 这条链接是一次性的。操作者（含 AI）禁止 curl、浏览器打开、预览、抓取或探测。唯一允许的访问者是重启后的 `gmgn-twitter-monitor` 进程，且只打开一次。
2. 不要修改 `gmgn_twitter_monitor/browser.py` 的 `run_first_login_if_needed`。正确实现只有：

```python
await self.page.goto(config.AUTH_URL, wait_until="networkidle")
await self.page.wait_for_timeout(8000)
```

3. 进程打开链接之后，无论成功还是失败，立刻把 `FIRST_RUN_LOGIN` 改回 `False`。不要为了改这个开关再重启。服务每 12 小时会因 `RuntimeMaxSec=43200` 自动拉起；开关若仍为 `True`，会再次打开同一条链接。

## 什么时候算失效

同时满足下面两点就可以更新授权，不必先改代码：

- `monitor_running.png` 上出现 `You are not logged in to GMGN` 或右上角 `Log In`。
- `twitter_monitor.log` 里连续多个 10 分钟统计的 `twitter_user_monitor_basic` 的 `target=0`，只剩行情和心跳。进程本身可以仍是 `active`。

## 服务器

- 主机：`ubuntu@43.163.231.234`（本机别名未写入 WSL 的 `~/.ssh/config` 时，用密钥直连）
- 连接：`ssh -i ~/.ssh/id_rsa -o IdentitiesOnly=yes ubuntu@43.163.231.234`
- 目录：`/home/ubuntu/workspace/GmgnTwitterClaw`
- 服务：`gmgn-twitter-monitor.service`
- 配置：`gmgn_twitter_monitor/config.py` 的 `AUTH_URL`、`FIRST_RUN_LOGIN`
- 日志：`twitter_monitor.log`
- 截图：`monitor_running.png`

## 步骤

1. 向用户要一条刚生成、还没有打开过的 `tglogin` 链接。拿到之后不要访问它。
2. 备份 `gmgn_twitter_monitor/config.py`。
3. 只改两行：`AUTH_URL` 设成这条链接，`FIRST_RUN_LOGIN = True`。
4. 只重启一次：`sudo -n systemctl restart gmgn-twitter-monitor.service`。
5. 看日志里依次出现「正在访问授权登录网页」「授权网页加载完成」「进入挂机监听模式」。不要自己打开链接。
6. 看新的 `monitor_running.png`。登录成功时右上角不是 `Log In`，X Tracker 的 Mine 里有推文。
7. 把 `FIRST_RUN_LOGIN` 改回 `False`，不要再重启。

收到链接后马上做第 3 步和第 4 步。先排查再重启会把短时 token 耗到过期。

## 失败时

页面自己发出的 `POST /account/login/telegram` 若返回 `{"code":-101302,"message":"third token expired"}`，这条链接在打开时已经过期。不要重试同一条，也不要为此去改 `browser.py`。向用户再要一条新链接，收到后立刻写入并重启一次。

不要用别的 GMGN 账号的 refresh token 覆盖。链接里的 `user_id` 就是这次要登录的账号。
