import threading
import time
from collections import deque
from typing import Any, Dict, List, Tuple

import requests

from app.sdk.logging import logger
from app.sdk.plugin import _PluginBase

TAG = "[CD2MovePatch] "


class Cd2MovePatch(_PluginBase):
    """
    CD2目录移动补丁（MoviePilot 插件版）

    CD2 移动目录时只推一条 is_dir=true 的 rename 事件，NanShare 不会递归重建子文件 strm。
    本插件接收 CD2 webhook（仅内存入队，立即返回，绝不阻塞 MP 事件循环），由独立后台线程
    执行去抖、冷却（移入优先）、增量触发与结果确认重试。
    """

    plugin_name = "CD2目录移动补丁"
    plugin_desc = "CloudDrive2目录移动后自动触发NanShare增量重建并校验结果，失败自动重试。"
    plugin_icon = "Cloudrive_A.png"
    plugin_version = "1.0.1"
    plugin_author = "Desire5864"
    auth_level = 1

    _enabled = False

    # ---------------- 生命周期 ----------------

    def init_plugin(self, config: dict = None):
        # 热重载或重复初始化时先停掉旧线程，避免残留多个 worker
        self.stop_service()

        cfg = config or {}
        self._enabled = bool(cfg.get("enabled", False))
        self._ns_base = str(cfg.get("ns_base") or "http://192.168.3.36:8115").rstrip("/")
        self._ns_user = str(cfg.get("ns_user") or "admin")
        self._ns_pass = str(cfg.get("ns_pass") or "")
        self._path_id = str(cfg.get("path_id") or "pan115_mwhn3f6hwujwci").strip()
        self._prefixes = [
            p.strip().rstrip("/")
            for p in str(cfg.get("watch_prefixes") or "/115open/9KG").split(",")
            if p.strip()
        ]
        self._debounce = self._num(cfg.get("debounce"), 20, 0)
        self._cooldown = self._num(cfg.get("cooldown"), 60, 0)
        self._priority_wait = self._num(cfg.get("priority_wait"), 10, 0)
        self._max_attempts = max(1, int(cfg.get("max_attempts") or 6))
        self._retry_gap = self._num(cfg.get("retry_gap"), 45, 5)
        self._busy_gap = self._num(cfg.get("busy_gap"), 15, 5)
        self._task_timeout = self._num(cfg.get("task_timeout"), 900, 60)

        self._cv = threading.Condition()
        self._stop = False
        self._pending = False
        self._prio = False
        self._force = False
        self._busy = False
        self._last_trigger = 0.0
        self._token = ""
        self._fail_streak = 0
        self._last_ok = ""
        self._last_error = ""
        self._history = deque(maxlen=50)
        self._thread = None

        if self._enabled:
            self._thread = threading.Thread(
                target=self._worker, name="cd2movepatch-worker", daemon=True
            )
            self._thread.start()
            logger.info(TAG + f"已启动后台工作线程，watch={self._prefixes} task={self._path_id}")

    def stop_service(self):
        cv = getattr(self, "_cv", None)
        th = getattr(self, "_thread", None)
        if cv is not None:
            with cv:
                self._stop = True
                cv.notify_all()
        if th is not None and th.is_alive() and th is not threading.current_thread():
            th.join(timeout=5)
        self._thread = None

    def get_state(self) -> bool:
        return bool(getattr(self, "_enabled", False))

    # ---------------- 工具 ----------------

    @staticmethod
    def _num(v, default, minimum) -> float:
        try:
            f = float(v)
        except (TypeError, ValueError):
            return float(default)
        return max(float(minimum), f)

    def _now_str(self) -> str:
        return time.strftime("%Y-%m-%d %H:%M:%S", time.localtime())

    def _log_hist(self, kind: str, text: str):
        item = {"time": self._now_str(), "kind": kind, "text": str(text)}
        with self._cv:
            self._history.appendleft(item)

    def _has_prefix(self, path: str) -> bool:
        return any(path == p or path.startswith(p + "/") for p in self._prefixes)

    # ---------------- NanShare API（仅在后台线程调用） ----------------

    def _login(self) -> str:
        r = requests.post(
            self._ns_base + "/api/session/login",
            json={"username": self._ns_user, "password": self._ns_pass},
            timeout=15,
        )
        data = r.json()
        tok = (data.get("data") or {}).get("token")
        if not tok:
            raise RuntimeError(f"登录失败 HTTP {r.status_code}: {str(data)[:150]}")
        self._token = tok
        return tok

    def _request(self, method: str, path: str, body: Any = None) -> requests.Response:
        for attempt in (1, 2):
            if not self._token:
                self._login()
            r = requests.request(
                method,
                self._ns_base + path,
                json=body if body is not None else None,
                headers={"Authorization": "Bearer " + self._token},
                timeout=25,
            )
            if r.status_code == 401 and attempt == 1:
                self._token = ""
                self._log_hist("auth", "token 已失效，重新登录")
                continue
            return r
        return r

    def _wait_task_done(self, task_id: str) -> Tuple[bool, str]:
        deadline = time.time() + self._task_timeout
        not_found_since = None
        while time.time() < deadline:
            with self._cv:
                if self._stop:
                    return False, "插件已停止"
            try:
                r = self._request("GET", "/api/strm/queue/state")
                if r.status_code == 200:
                    d = r.json().get("data") or {}
                    found = False
                    for p in d.get("pending") or []:
                        if p.get("id") == task_id:
                            found = True
                            break
                    cur = d.get("current") or {}
                    if cur.get("id") == task_id:
                        found = True
                    lf = d.get("last_finished") or {}
                    if lf.get("id") == task_id:
                        summary = ((lf.get("progress") or {}).get("summary")) or lf.get("status")
                        return lf.get("status") == "done", f"{lf.get('status')}: {summary}"
                    if not found:
                        if not_found_since is None:
                            not_found_since = time.time()
                        elif time.time() - not_found_since > 90:
                            return False, "任务在队列状态中持续未找到（>90s）"
                    else:
                        not_found_since = None
            except Exception as e:
                self._log_hist("warn", f"查询任务状态异常（继续等）: {e}")
            with self._cv:
                self._cv.wait(5)
        return False, "等待任务完成超时"

    def _do_trigger_once(self) -> Tuple[bool, str, bool]:
        """单次尝试：返回 (是否成功, 说明, 是否属于队列占用)"""
        try:
            r = self._request("POST", "/api/strm/115/generate", {"path_id": self._path_id})
        except Exception as e:
            return False, f"请求异常: {e}", False

        if r.status_code == 409:
            return False, "队列被占用(409)", True
        if r.status_code != 200:
            return False, f"HTTP {r.status_code}: {r.text[:150]}", False

        try:
            data = r.json()
        except Exception as e:
            return False, f"响应解析失败: {e}", False

        if data.get("ok"):
            task = ((data.get("data") or {}).get("task")) or {}
            tid = task.get("id") or ""
            self._log_hist("enqueue", f"已入队 task={tid}，等待执行结果")
            logger.info(TAG + f"已入队 task={tid}，等待执行结果")
            ok, summary = self._wait_task_done(tid)
            return ok, summary, False

        msg = data.get("message") or ""
        if "已在运行" in msg or "队列中" in msg:
            return False, msg, True
        return False, f"{data.get('code')}: {msg}", False

    def _trigger_flow(self, reason: str):
        last_summary = ""
        for attempt in range(1, self._max_attempts + 1):
            with self._cv:
                if self._stop:
                    return
            ok, summary, is_busy = self._do_trigger_once()
            if ok:
                self._log_hist("ok", f"[{reason}] 成功: {summary}")
                logger.info(TAG + f"增量完成（{reason}）: {summary}")
                with self._cv:
                    self._fail_streak = 0
                    self._last_ok = f"{self._now_str()} {summary}"
                return

            last_summary = summary
            if attempt >= self._max_attempts:
                break
            wait = self._busy_gap if is_busy else self._retry_gap
            self._log_hist("retry", f"第 {attempt}/{self._max_attempts} 次失败: {summary}，{wait:.0f}s 后重试")
            logger.warning(TAG + f"第 {attempt}/{self._max_attempts} 次失败: {summary}，{wait:.0f}s 后重试")
            with self._cv:
                self._cv.wait(wait)
                if self._stop:
                    return

        msg = f"[{reason}] 放弃：{self._max_attempts} 次尝试均未成功（{last_summary}）"
        self._log_hist("fail", msg)
        logger.error(TAG + msg)
        with self._cv:
            self._fail_streak += 1
            self._last_error = f"{self._now_str()} {last_summary}"

    # ---------------- 后台工作线程 ----------------

    def _worker(self):
        while True:
            with self._cv:
                while not self._pending and not self._stop:
                    self._cv.wait(1.0)
                if self._stop:
                    return
                reason = "目录移动"

                # 去抖
                end = time.time() + self._debounce
                while not self._stop and time.time() < end:
                    self._cv.wait(min(0.5, max(0.05, end - time.time())))
                if self._stop:
                    return
                self._pending = False
                prio = self._prio
                self._prio = False
                force = self._force
                self._force = False
                if force:
                    self._last_trigger = 0.0
                    reason = "手动触发"

                # 冷却（移入优先；等待期间若新到移入则重新计算）
                if self._last_trigger > 0:
                    deadline = self._last_trigger + self._cooldown
                    if prio:
                        p = time.time() + self._priority_wait
                        if p < deadline:
                            deadline = p
                    while not self._stop:
                        rem = deadline - time.time()
                        if rem <= 0:
                            break
                        self._cv.wait(min(rem, 5.0))
                        if self._stop:
                            return
                        if self._prio:
                            p = time.time() + self._priority_wait
                            if p < deadline:
                                deadline = p
                            self._prio = False
                    if self._stop:
                        return
                    self._pending = False
                    self._prio = False

                self._last_trigger = time.time()
                self._busy = True
            try:
                self._trigger_flow(reason)
            except Exception as e:
                self._log_hist("fail", f"工作线程异常: {e}")
                logger.error(TAG + f"工作线程异常: {e}")
            finally:
                with self._cv:
                    self._busy = False

    # ---------------- 对外 API（均不阻塞、不发网络请求） ----------------

    def get_api(self) -> List[Dict[str, Any]]:
        return [
            {
                "path": "/cd2",
                "endpoint": self.api_cd2,
                "methods": ["POST"],
                "auth": "apikey",
                "summary": "CD2 文件变更回调",
            },
            {
                "path": "/status",
                "endpoint": self.api_status,
                "methods": ["GET"],
                "auth": "bear",
                "summary": "查询插件运行状态",
            },
            {
                "path": "/trigger",
                "endpoint": self.api_trigger,
                "methods": ["POST"],
                "auth": "bear",
                "summary": "手动立即触发一次增量",
            },
        ]

    def api_cd2(self, payload: dict = None) -> Dict[str, Any]:
        if not getattr(self, "_cv", None) or self._stop:
            return {"ok": False, "message": "插件未运行"}
        if not self._enabled:
            return {"ok": True, "enabled": False, "matched": 0, "inbound": 0}

        items = (payload or {}).get("data") or []
        matched = 0
        inbound = 0
        preview = []
        for ch in items:
            if not isinstance(ch, dict):
                continue
            is_dir = str(ch.get("is_dir", "")).strip().lower() in ("true", "1")
            if not is_dir or ch.get("action") != "rename":
                continue
            src = ch.get("source_file") or ""
            dst = ch.get("destination_file") or ""
            into = self._has_prefix(dst)
            out = self._has_prefix(src)
            if into or out:
                matched += 1
                tag = "" if into else "(移出)"
                if len(preview) < 5:
                    preview.append(f"{src} -> {dst}{tag}")
            if into:
                inbound += 1

        if matched:
            with self._cv:
                self._pending = True
                if inbound:
                    self._prio = True
                self._cv.notify_all()
            logger.info(TAG + f"收到目录移动 {matched} 项（移入 {inbound}）: " + " | ".join(preview))

        return {"ok": True, "matched": matched, "inbound": inbound}

    def api_status(self) -> Dict[str, Any]:
        with self._cv:
            now = time.time()
            cooldown_left = max(0, int(self._last_trigger + self._cooldown - now)) if self._last_trigger else 0
            return {
                "ok": True,
                "enabled": self._enabled,
                "busy": self._busy,
                "pending": self._pending,
                "priority_pending": self._prio,
                "cooldown_left_s": cooldown_left,
                "fail_streak": self._fail_streak,
                "last_ok": self._last_ok,
                "last_error": self._last_error,
                "ns_base": self._ns_base,
                "path_id": self._path_id,
                "watch_prefixes": self._prefixes,
                "config": {
                    "debounce": self._debounce,
                    "cooldown": self._cooldown,
                    "priority_wait": self._priority_wait,
                    "max_attempts": self._max_attempts,
                    "retry_gap": self._retry_gap,
                    "busy_gap": self._busy_gap,
                    "task_timeout": self._task_timeout,
                },
                "history": list(self._history)[:30],
            }

    def api_trigger(self) -> Dict[str, Any]:
        if not getattr(self, "_cv", None) or self._stop or not self._enabled:
            return {"ok": False, "message": "插件未启用，无法触发"}
        with self._cv:
            self._force = True
            self._pending = True
            self._cv.notify_all()
        return {"ok": True, "message": "已加入立即执行队列"}

    # ---------------- 配置页与状态页 ----------------

    def get_form(self) -> Tuple[List[dict], Dict[str, Any]]:
        def field(model, label, type_="text", hint=None):
            props = {"model": model, "label": label}
            if type_ != "text":
                props["type"] = type_
            if hint:
                props["hint"] = hint
                props["persistent-hint"] = True
            return {"component": "VTextField", "props": props}

        def sw(model, label):
            return {"component": "VSwitch", "props": {"model": model, "label": label}}

        def row(items, md=3):
            return {
                "component": "VRow",
                "content": [
                    {"component": "VCol", "props": {"cols": 12, "md": md}, "content": [c]}
                    for c in items
                ],
            }

        form = [
            {
                "component": "VForm",
                "content": [
                    row([sw("enabled", "启用插件")], md=4),
                    row([field("ns_base", "NanShare 地址"), field("ns_user", "用户名"), field("ns_pass", "密码", "password")], md=4),
                    row(
                        [
                            field("path_id", "strm 任务 path_id", "text", "NanShare 115 任务配置 ID"),
                            field("watch_prefixes", "监听路径前缀（逗号分隔）", "text", "CD2 事件路径前缀，默认 /115open/9KG"),
                        ],
                        md=6,
                    ),
                    row(
                        [
                            field("debounce", "去抖秒数", "number", "默认 20"),
                            field("cooldown", "冷却秒数", "number", "默认 60"),
                            field("priority_wait", "移入最长等待秒数", "number", "默认 10"),
                        ],
                        md=4,
                    ),
                    row(
                        [
                            field("max_attempts", "最大尝试次数", "number", "默认 6"),
                            field("retry_gap", "一般失败重试间隔秒", "number", "默认 45"),
                            field("busy_gap", "队列占用重试间隔秒", "number", "默认 15"),
                            field("task_timeout", "等待任务超时秒数", "number", "默认 900"),
                        ],
                        md=3,
                    ),
                ],
            }
        ]
        defaults = {
            "enabled": False,
            "ns_base": "http://192.168.3.36:8115",
            "ns_user": "admin",
            "ns_pass": "",
            "path_id": "pan115_mwhn3f6hwujwci",
            "watch_prefixes": "/115open/9KG",
            "debounce": 20,
            "cooldown": 60,
            "priority_wait": 10,
            "max_attempts": 6,
            "retry_gap": 45,
            "busy_gap": 15,
            "task_timeout": 900,
        }
        return form, defaults

    def get_page(self) -> List[dict]:
        st = self.api_status()
        fail_streak = int(st.get("fail_streak") or 0)
        busy = bool(st.get("busy"))
        pending = bool(st.get("pending"))
        cooldown = int(st.get("cooldown_left_s") or 0)

        # 1. 顶部状态横幅
        if not st["enabled"]:
            banner_type, banner_text = "warning", "插件已停用：不会响应 CD2 目录移动事件（可在右下角配置中开启）"
        elif fail_streak >= 3:
            banner_type = "error"
            banner_text = f"连续失败 {fail_streak} 次，请查看下方最近失败原因"
        elif busy:
            banner_type, banner_text = "info", "正在执行增量重建：已入队任务，正在等待执行结果…"
        elif pending:
            banner_type = "info"
            banner_text = "有待处理的目录移动事件，等待去抖/冷却结束后自动触发"
        else:
            banner_type, banner_text = "success", "运行正常：监听目录移动事件，当前空闲"

        # 2. 四个概览指标卡
        if not st["enabled"]:
            state_val, state_color = "已停用", "text-medium-emphasis"
        elif busy:
            state_val, state_color = "执行中", "text-info"
        elif pending:
            state_val, state_color = "待触发", "text-warning"
        else:
            state_val, state_color = "空闲", "text-success"

        cooldown_val = f"{cooldown} 秒" if cooldown > 0 else "无冷却"
        fail_color = "text-error" if fail_streak else ("text-warning" if st.get("last_error") else "text-success")
        cfg = st.get("config") or {}
        cards = [
            ("当前状态", state_val, state_color, f"事件监听 {'开启' if st['enabled'] else '关闭'}"),
            ("冷却剩余", cooldown_val, "", "冷却期移入优先 ≤" + f"{int(cfg.get('priority_wait') or 0)} 秒"),
            ("连续失败", str(fail_streak), fail_color, "状态良好" if not fail_streak else "请留意重试记录"),
            ("去抖 / 冷却", f"{int(cfg.get('debounce') or 0)}s / {int(cfg.get('cooldown') or 0)}s", "", f"最多尝试 {cfg.get('max_attempts') or 0} 次"),
        ]
        card_cols = []
        for title, value, vclass, sub in cards:
            card_cols.append({
                "component": "VCol",
                "props": {"cols": 6, "md": 3},
                "content": [{
                    "component": "VCard",
                    "props": {"variant": "tonal", "class": "mb-2"},
                    "content": [{
                        "component": "VCardText",
                        "content": [
                            {"component": "div", "props": {"class": "text-caption text-medium-emphasis mb-1"}, "text": title},
                            {"component": "div", "props": {"class": ("text-h6 font-weight-bold " + vclass).strip()}, "text": value},
                            {"component": "div", "props": {"class": "text-caption text-medium-emphasis mt-1"}, "text": sub},
                        ],
                    }],
                }],
            })

        # 3. 任务与最近结果信息
        info_pairs = [
            ("监听路径前缀", "、".join(st.get("watch_prefixes") or []) or "-"),
            ("NanShare 任务", f"{st.get('ns_base') or '-'}（path_id: {st.get('path_id') or '-'}）"),
            ("最近成功", st.get("last_ok") or "暂无记录"),
            ("最近失败", st.get("last_error") or "无"),
        ]
        info_rows = []
        for k, v in info_pairs:
            info_rows.append({
                "component": "div",
                "props": {"class": "mb-1", "style": "display:flex;gap:12px;"},
                "content": [
                    {"component": "span", "props": {"class": "text-medium-emphasis", "style": "flex:0 0 84px;"}, "text": k},
                    {"component": "span", "props": {"style": "flex:1;word-break:break-all;"}, "text": str(v)},
                ],
            })

        # 4. 触发历史表格
        kind_map = {
            "ok": ("成功", "success"),
            "fail": ("失败", "error"),
            "retry": ("重试中", "warning"),
            "warn": ("警告", "warning"),
            "enqueue": ("已入队", "info"),
            "auth": ("重新登录", "grey"),
        }
        body_rows = []
        hist = st.get("history") or []
        for h in hist[:20]:
            label, color = kind_map.get(h.get("kind"), (str(h.get("kind") or "-"), "grey"))
            txt = str(h.get("text") or "").replace("done: ", "")
            body_rows.append({
                "component": "tr",
                "content": [
                    {"component": "td", "props": {"style": "white-space:nowrap;width:170px;"}, "text": h.get("time") or "-"},
                    {
                        "component": "td",
                        "props": {"style": "width:84px;"},
                        "content": [{"component": "VChip", "props": {"size": "x-small", "color": color, "variant": "tonal"}, "text": label}],
                    },
                    {"component": "td", "props": {"style": "word-break:break-all;"}, "text": txt},
                ],
            })
        if not body_rows:
            body_rows.append({
                "component": "tr",
                "content": [{"component": "td", "props": {"colspan": 3, "class": "text-medium-emphasis text-center py-4"}, "text": "暂无触发记录"}],
            })

        table_card = {
            "component": "VCard",
            "props": {"variant": "outlined", "class": "mb-1"},
            "content": [
                {"component": "VCardTitle", "props": {"class": "text-subtitle-1"}, "text": f"触发记录（最新 {min(len(hist), 20)} 条 / 内存共 {len(hist)} 条）"},
                {
                    "component": "VCardText",
                    "props": {"class": "pa-0"},
                    "content": [{
                        "component": "VTable",
                        "props": {"density": "compact"},
                        "content": [
                            {"component": "thead", "content": [{"component": "tr", "content": [
                                {"component": "th", "text": "时间"},
                                {"component": "th", "text": "结果"},
                                {"component": "th", "text": "内容"},
                            ]}]},
                            {"component": "tbody", "content": body_rows},
                        ],
                    }],
                },
            ],
        }

        cols = [
            {"component": "VCol", "props": {"cols": 12}, "content": [
                {"component": "VAlert", "props": {"type": banner_type, "variant": "tonal", "density": "comfortable", "text": banner_text}},
            ]},
        ]
        if fail_streak > 0 and st.get("last_error"):
            cols.append({"component": "VCol", "props": {"cols": 12, "class": "pt-0"}, "content": [
                {"component": "VAlert", "props": {"type": "error", "variant": "tonal", "density": "compact", "text": f"最近失败：{st['last_error']}"}},
            ]})
        cols.append({"component": "VCol", "props": {"cols": 12, "class": "pb-0"}, "content": [
            {
                "component": "VBtn",
                "props": {"size": "small", "color": "primary", "variant": "flat", "prepend-icon": "mdi-refresh", "class": "mr-2 mb-1"},
                "text": "立即触发增量",
                "events": {"click": {"api": "plugin/Cd2MovePatch/trigger", "method": "post", "feedback": "all"}},
            },
        ]})
        cols.extend(card_cols)

        return [{
            "component": "VRow",
            "props": {"class": "ma-0"},
            "content": cols + [
                {"component": "VCol", "props": {"cols": 12}, "content": [
                    {
                        "component": "VCard",
                        "props": {"variant": "outlined", "class": "mb-3"},
                        "content": [
                            {"component": "VCardTitle", "props": {"class": "text-subtitle-1"}, "text": "任务信息"},
                            {"component": "VCardText", "content": info_rows},
                        ],
                    },
                ]},
                {"component": "VCol", "props": {"cols": 12}, "content": [table_card]},
            ],
        }]
