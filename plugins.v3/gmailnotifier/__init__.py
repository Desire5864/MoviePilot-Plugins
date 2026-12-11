"""
Gmail 新邮件提醒插件（MoviePilot V3）

做三件事：
1. 定时通过 IMAP 检查 Gmail 收件箱（应用专用密码登录，不需要 OAuth）；
2. 发现新邮件时推送到面板通知渠道（标题＝主题，正文含发件人/时间/正文摘要）；
3. 详情页展示最近收到的邮件列表与正文，支持手动「立即检查」和「清空记录」。

设计要点（实测/规范约束，别凭感觉改）：
* **必须用应用专用密码**：Google 自 2022 年起关闭了「不够安全的应用」，
  账号密码直连 IMAP 会被拒（`AUTHENTICATIONFAILED`）。需先开两步验证，
  再到 https://myaccount.google.com/apppasswords 生成 16 位密码。
* **首次运行不补发历史**：第一次只记录当前最大 UID 作为游标，不发通知，
  否则一启用就会把收件箱几百封历史邮件全推一遍。
* **只取不标记已读**：抓取用 `BODY.PEEK[]`，`select(readonly=True)`（可在配置里
  改成标记已读），避免插件把用户的未读状态改掉。
* **UID 边界要过滤**：`UID x:*` 在 x 超过最大 UID 时，部分实现仍会返回最后一封，
  所以一律再过滤一遍 `uid > cursor`，否则会重复通知同一封邮件。
"""

import email
import html as html_lib
import imaplib
import os
import re
import socket
import ssl
import threading
import time
from datetime import datetime
from email.header import decode_header
from typing import Any, Dict, List, Optional, Tuple

from app.schemas import MessageType
from app.sdk.config import settings
from app.sdk.logging import logger
from app.sdk.plugin import _PluginBase

# ---------------------------------------------------------------- 常量

PLUGIN_ID = "GmailNotifier"
CURSOR_KEY = "cursor"          # {"uid": int, "at": str}
MAILS_KEY = "mails"            # 最近邮件列表（新的在前）
MANUAL_KEY = "last_manual"     # 面板手动检查结果 {"at","msg","ok"}
MAIL_KEEP = 50                 # 本地最多保留多少封
BODY_KEEP = 3000               # 每封正文最多存多少字符
NOTIFY_BODY_CHARS = 300        # 通知里正文摘要长度

# 实时模式（IMAP IDLE）参数
# 实测 Gmail 接受 IDLE（回 `+ idling`），但有两条硬限制，必须自己兜住：
#   · 服务器约 29 分钟会断开 IDLE 会话 —— 这里 25 分钟主动重建一次；
#   · 单次 readline 若永久阻塞，线程会既不干活也不响应停止 —— 每次等待 30 秒就
#     DONE 重进 IDLE，既能及时退出，也顺便把「代理空闲断链」暴露出来。
IDLE_WAIT_SECONDS = 30
IDLE_RECONNECT_SECONDS = 25 * 60
IDLE_BACKOFF_MAX = 300
# 连不上时先等这么久重试一次，两次都失败才发「检查失败」通知。
# 目的：代理节点抖动几十秒（实测 18:18 那次断了 46 秒）是常态，不该惊动用户。
RETRY_DELAY_SECONDS = 5
RETRY_ATTEMPTS = 2
# 实时模式开启时，轮询退化为兜底（IDLE 线程万一挂了还能收到）
FALLBACK_INTERVAL_MINUTES = 30

# AI 翻译（走面板 LLM 配置：OpenAI 兼容 /chat/completions）
TRANSLATE_MAX_CHARS = 1500      # 单封最多翻多少字（控制 token）
TRANSLATE_TIMEOUT = 20          # 秒；超时就不翻译，别拖住检查
TRANSLATE_CJK_RATIO = 0.05      # 中文字符占比低于此值才认为是英文邮件

ICON_NAME = "gmail.png"
ICON_DIR = "/public/plugin_icon"
# 128x128 PNG：Gmail 红圆底 + 白色信封
ICON_B64 = (
    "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"
)


# ---------------------------------------------------------------- 工具函数


def _api_envelope(func):
    """页面按钮接口补 V3 要求的三段式响应：success / message / data。"""
    from functools import wraps

    @wraps(func)
    def wrapper(*args, **kwargs):
        result = func(*args, **kwargs)
        if isinstance(result, dict):
            result.setdefault("success", True)
            result.setdefault("message", "")
            result.setdefault("data", None)
        return result

    return wrapper


def ensure_plugin_icon() -> None:
    """保证 ./plugin_icon/gmail.png 存在（/public 在镜像层，容器重建会丢）。"""
    try:
        target = os.path.join(ICON_DIR, ICON_NAME)
        if os.path.exists(target) and os.path.getsize(target) > 0:
            return
        import base64

        os.makedirs(ICON_DIR, exist_ok=True)
        with open(target, "wb") as fh:
            fh.write(base64.b64decode(ICON_B64))
        logger.info(f"Gmail新邮件提醒：已补写插件图标 {target}")
    except Exception as err:  # noqa: BLE001
        logger.warn(f"Gmail新邮件提醒：补写插件图标失败（不影响运行）：{err}")


def _decode_mime(value: Optional[str]) -> str:
    """解码 MIME 编码的头部（=?UTF-8?B?...?= 这类）。"""
    if not value:
        return ""
    pieces: List[str] = []
    try:
        parts = decode_header(value)
    except Exception:  # noqa: BLE001
        return str(value).strip()
    for raw, charset in parts:
        if isinstance(raw, bytes):
            for enc in (charset, "utf-8", "gb18030", "latin-1"):
                if not enc:
                    continue
                try:
                    pieces.append(raw.decode(enc))
                    break
                except (LookupError, UnicodeDecodeError):
                    continue
            else:
                pieces.append(raw.decode("utf-8", "replace"))
        else:
            pieces.append(str(raw))
    return re.sub(r"\s+", " ", "".join(pieces)).strip()


def _part_text(part) -> str:
    """把一个 MIME 部分解成文本（自动处理 charset）。"""
    try:
        payload = part.get_payload(decode=True)
    except Exception:  # noqa: BLE001
        return ""
    if payload is None:
        raw = part.get_payload()
        return raw if isinstance(raw, str) else ""
    charset = part.get_content_charset() or "utf-8"
    for enc in (charset, "utf-8", "gb18030", "latin-1"):
        try:
            return payload.decode(enc)
        except (LookupError, UnicodeDecodeError):
            continue
    return payload.decode("utf-8", "replace")


def _html_to_text(source: str) -> str:
    """粗转 HTML 为纯文本（够用于通知摘要与详情页阅读）。"""
    if not source:
        return ""
    text = re.sub(r"(?is)<(script|style)[^>]*>.*?</\1>", " ", source)
    text = re.sub(r"(?i)<br\s*/?>", "\n", text)
    text = re.sub(r"(?i)</(p|div|tr|li|h[1-6])>", "\n", text)
    text = re.sub(r"(?s)<[^>]+>", "", text)
    text = html_lib.unescape(text)
    text = re.sub(r"[ \t\u00a0]+", " ", text)
    return re.sub(r"\n{3,}", "\n\n", text).strip()


def _extract_body(msg, limit: int) -> str:
    """取正文：优先 text/plain，退而求其次把 text/html 转文本。"""
    plain, html_part = "", ""
    if msg.is_multipart():
        for part in msg.walk():
            if part.get_content_maintype() == "multipart":
                continue
            disposition = str(part.get("Content-Disposition") or "").lower()
            if "attachment" in disposition:
                continue
            ctype = part.get_content_type()
            if ctype == "text/plain" and not plain:
                plain = _part_text(part)
            elif ctype == "text/html" and not html_part:
                html_part = _part_text(part)
    else:
        text = _part_text(msg)
        if msg.get_content_type() == "text/html":
            html_part = text
        else:
            plain = text

    body = plain.strip() or _html_to_text(html_part)
    body = re.sub(r"[ \t]+", " ", body)
    body = re.sub(r"\n{3,}", "\n\n", body).strip()
    if not body:
        return "（无正文或仅含附件）"
    return body[:limit]


def _fmt_size(num: int) -> str:
    if num >= 1024 * 1024:
        return f"{num / 1024 / 1024:.2f} MB"
    if num >= 1024:
        return f"{num / 1024:.1f} KB"
    return f"{num} B"


def _uid_list(raw) -> List[int]:
    """把 IMAP SEARCH 返回的原始串转成 UID 列表。

    imaplib 给的是 bytes（如 ``b'3 7 42'``），**不能**用 ``str(x).isdigit()`` 判断
    —— ``str(b'3')`` 是 ``"b'3'"``，永远不成立，会导致 UID 解析恒为空。
    """
    if isinstance(raw, bytes):
        raw = raw.decode("latin-1", "replace")
    out: List[int] = []
    for token in (raw or "").split():
        try:
            out.append(int(token))
        except (TypeError, ValueError):
            continue
    return out


# ---------------------------------------------------------------- 代理支持

# 国内直连 imap.gmail.com:993 是 `Network is unreachable`（实测 30s 超时）；
# MP 的代理（Clash 类）支持 CONNECT 任意 host:port，所以用隧道接 IMAP。
# 注意：imaplib 只发 IMAP 协议，不走 HTTP，普通 http_proxy 环境变量对它无效，
# 必须自己建隧道。Python 3.14 的 `IMAP4.file` 是只读 property，
# 不能像老代码那样直接给 self.file 赋值 —— 正解是覆盖 `_create_socket()`。


def _parse_proxy(url: str) -> Optional[Tuple[str, int]]:
    """把 http://host:port 解析成 (host, port)；解析不出就返回 None。"""
    text = (url or "").strip()
    if not text:
        return None
    low = text.lower()
    if low.startswith("socks"):        # 只支持 HTTP CONNECT，socks 需要额外依赖
        return None
    for prefix in ("http://", "https://"):
        if low.startswith(prefix):
            text = text[len(prefix):]
            break
    if "/" in text:
        text = text.split("/", 1)[0]
    if "@" in text:                    # 带账号的代理：认证信息在 CONNECT 里没用，去掉
        text = text.rsplit("@", 1)[1]
    if ":" in text:
        host, _, port_text = text.rpartition(":")
        try:
            return host, int(port_text)
        except ValueError:
            return host, 7890
    return text, 7890


class _ProxyIMAP4SSL(imaplib.IMAP4_SSL):
    """通过 HTTP 代理 CONNECT 隧道连 IMAP（SSL 由本地完成）。"""

    def __init__(self, host: str = "", port: int = 993,
                 timeout: int = 30, proxy: Optional[Tuple[str, int]] = None):
        # _proxy 必须在 super().__init__ 之前就位 —— 父类构造里会立刻建连
        self._proxy = proxy
        super().__init__(host, port, timeout=timeout)

    def _create_socket(self, timeout):
        if not self._proxy:
            return super()._create_socket(timeout)
        proxy_host, proxy_port = self._proxy
        raw = socket.create_connection((proxy_host, proxy_port), timeout=timeout)
        try:
            raw.sendall(
                f"CONNECT {self.host}:{self.port} HTTP/1.1\r\n"
                f"Host: {self.host}:{self.port}\r\n\r\n".encode()
            )
            raw.settimeout(timeout)
            buf = b""
            while b"\r\n\r\n" not in buf:
                chunk = raw.recv(2048)
                if not chunk:
                    raise OSError("代理在 CONNECT 阶段断开连接")
                buf += chunk
            status = buf.split(b"\r\n", 1)[0].decode("latin-1", "replace")
            if " 200 " not in status:
                raise OSError(f"代理拒绝 CONNECT：{status[:80]}")
            return self.ssl_context.wrap_socket(raw, server_hostname=self.host)
        except Exception:
            try:
                raw.close()
            except Exception:  # noqa: BLE001
                pass
            raise


# ---------------------------------------------------------------- 插件主体


class GmailNotifier(_PluginBase):
    """Gmail 新邮件提醒：IMAP 拉信 → 通知推送 → 详情页看正文。"""

    plugin_name = "Gmail新邮件提醒"
    plugin_desc = "定时检查 Gmail 收件箱，新邮件推送到通知渠道，详情页可查看邮件正文。"
    plugin_icon = ICON_NAME
    plugin_version = "1.2.0"
    plugin_author = "Desire5864"
    author_url = "https://github.com/Desire5864"
    plugin_config_prefix = "gmailnotifier_"
    plugin_order = 31
    auth_level = 1

    _enabled: bool = False
    _notify: bool = True
    _user: str = ""
    _password: str = ""
    _host: str = "imap.gmail.com"
    _port: int = 993
    _folder: str = "INBOX"
    _interval: int = 5
    _fetch_limit: int = 10
    _body_chars: int = NOTIFY_BODY_CHARS
    _mark_seen: bool = False
    _keyword: str = ""
    _use_proxy: bool = True
    _proxy: str = ""

    # AI 翻译
    _translate: bool = False
    _translate_max_chars: int = TRANSLATE_MAX_CHARS
    _translate_model: str = ""
    _last_translate_error: str = ""

    _last_check: Optional[str] = None
    _last_error: str = ""
    _last_summary: str = ""
    # 面板「立即检查」的结果（会落盘，重开详情页仍能看到）
    _last_manual_at: str = ""
    _last_manual_msg: str = ""
    _last_manual_ok: bool = True

    # 实时（IDLE）相关
    _realtime: bool = True
    _idle_thread: Optional[threading.Thread] = None
    _idle_stop: Optional[threading.Event] = None
    _idle_sock = None
    _idle_state: str = "未启动"
    _idle_connected_at: Optional[str] = None
    _idle_events: int = 0
    _check_lock: Optional[threading.Lock] = None

    # ------------------------------------------------------------ 生命周期

    def init_plugin(self, config: dict = None) -> None:
        """读取配置并初始化。"""
        self.stop_service()
        ensure_plugin_icon()

        self._enabled = False
        self._notify = True
        self._user = ""
        self._password = ""
        self._host = "imap.gmail.com"
        self._port = 993
        self._folder = "INBOX"
        self._interval = 5
        self._fetch_limit = 10
        self._body_chars = NOTIFY_BODY_CHARS
        self._mark_seen = False
        self._keyword = ""
        self._use_proxy = True
        self._proxy = ""
        self._last_error = ""
        self._realtime = True
        self._idle_state = "未启动"
        self._idle_connected_at = None
        self._idle_events = 0
        if self._check_lock is None:
            self._check_lock = threading.Lock()

        if not config:
            return

        self._enabled = bool(config.get("enabled"))
        self._notify = bool(config.get("notify", True))
        self._user = str(config.get("gmail_user") or "").strip()
        self._password = str(config.get("gmail_app_password") or "").strip().replace(" ", "")
        self._host = str(config.get("imap_host") or "imap.gmail.com").strip()
        try:
            self._port = int(config.get("imap_port") or 993)
        except (TypeError, ValueError):
            self._port = 993
        self._folder = str(config.get("folder") or "INBOX").strip() or "INBOX"
        try:
            self._interval = max(1, int(config.get("interval") or 5))
        except (TypeError, ValueError):
            self._interval = 5
        try:
            self._fetch_limit = min(50, max(1, int(config.get("fetch_limit") or 10)))
        except (TypeError, ValueError):
            self._fetch_limit = 10
        try:
            self._body_chars = min(2000, max(50, int(config.get("body_chars") or NOTIFY_BODY_CHARS)))
        except (TypeError, ValueError):
            self._body_chars = NOTIFY_BODY_CHARS
        self._mark_seen = bool(config.get("mark_seen"))
        self._keyword = str(config.get("keyword") or "").strip()
        self._use_proxy = bool(config.get("use_proxy", True))
        self._proxy = str(config.get("proxy") or "").strip()
        self._translate = bool(config.get("translate"))
        try:
            self._translate_max_chars = min(4000, max(200, int(config.get("translate_max_chars")
                                                               or TRANSLATE_MAX_CHARS)))
        except (TypeError, ValueError):
            self._translate_max_chars = TRANSLATE_MAX_CHARS
        self._translate_model = str(config.get("translate_model") or "").strip()
        self._last_translate_error = ""
        self._realtime = bool(config.get("realtime", True))

        cursor = self.get_data(CURSOR_KEY) or {}
        self._last_check = cursor.get("at") or None

        manual = self.get_data(MANUAL_KEY) or {}
        self._last_manual_at = manual.get("at") or ""
        self._last_manual_msg = manual.get("msg") or ""
        self._last_manual_ok = bool(manual.get("ok", True))

        if config.get("run_once"):
            logger.info("Gmail新邮件提醒：立即执行一次检查")
            self.check_mail(manual=True)
            self.update_config(
                {
                    "enabled": self._enabled,
                    "notify": self._notify,
                    "gmail_user": self._user,
                    "gmail_app_password": self._password,
                    "imap_host": self._host,
                    "imap_port": self._port,
                    "folder": self._folder,
                    "interval": self._interval,
                    "fetch_limit": self._fetch_limit,
                    "body_chars": self._body_chars,
                    "mark_seen": self._mark_seen,
                    "keyword": self._keyword,
                    "use_proxy": self._use_proxy,
                    "proxy": self._proxy,
                    "realtime": self._realtime,
                    "translate": self._translate,
                    "translate_max_chars": self._translate_max_chars,
                    "translate_model": self._translate_model,
                    "run_once": False,
                }
            )

        # 实时模式：起 IDLE 长连接线程（放在最后，失败不影响插件加载）
        if self._enabled and self._user and self._password and self._realtime:
            self.__start_idle()

    def get_state(self) -> bool:
        return self._enabled

    @staticmethod
    def get_command() -> List[Dict[str, Any]]:
        return []

    def get_service(self) -> List[Dict[str, Any]]:
        """注册定时检查。

        实时模式下 IDLE 负责秒级推送，这里的轮询退化成「兜底」：
        间隔不小于 :data:`FALLBACK_INTERVAL_MINUTES`，避免 IDLE 正常时白登录。
        """
        if self._enabled and self._user and self._password:
            minutes = self._interval
            if self._realtime:
                minutes = max(FALLBACK_INTERVAL_MINUTES, self._interval)
            return [
                {
                    "id": PLUGIN_ID,
                    "name": "Gmail新邮件提醒",
                    "trigger": "interval",
                    "func": self.check_mail,
                    "kwargs": {"minutes": minutes},
                }
            ]
        return []

    def stop_service(self) -> None:
        """停止（含停掉 IDLE 长连接线程）。"""
        self.__stop_idle()

    def get_api(self) -> List[Dict[str, Any]]:
        return [
            {
                "path": "/check",
                "endpoint": self.api_check,
                "methods": ["GET"],
                "auth": "bear",
                "summary": "立即检查新邮件",
                "description": "登录 IMAP 拉取一次，有新邮件则推送通知。",
            },
            {
                "path": "/clear",
                "endpoint": self.api_clear,
                "methods": ["GET"],
                "auth": "bear",
                "summary": "清空本地邮件记录",
                "description": "只清插件本地缓存，不动邮箱里的邮件。",
            },
        ]

    # ------------------------------------------------------------ 表单

    def get_form(self) -> Tuple[Optional[List[dict]], Dict[str, Any]]:
        return [
            {
                "component": "VForm",
                "content": [
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12},
                                "content": [
                                    {
                                        "component": "VAlert",
                                        "props": {
                                            "type": "info",
                                            "variant": "tonal",
                                            "class": "mb-2",
                                            "text": "Gmail 已关闭「不够安全的应用」登录，必须使用应用专用密码："
                                                    "先在 Google 账号开启两步验证，再到「应用专用密码」生成 16 位密码填到下面。"
                                                    "国内直连 Gmail 的 993 端口不通（实测 Network is unreachable），"
                                                    "必须开启「走面板代理」，地址留空即用面板的 PROXY_HOST。"
                                                    "首次启用只记录当前进度、不补发历史邮件。",
                                        },
                                    }
                                ],
                            }
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {"component": "VSwitch",
                                     "props": {"model": "enabled", "label": "启用插件"}}
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {"component": "VSwitch",
                                     "props": {"model": "notify", "label": "发送通知"}}
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {"component": "VSwitch",
                                     "props": {"model": "mark_seen", "label": "检查后标记为已读"}}
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {"component": "VTextField",
                                     "props": {"model": "gmail_user",
                                               "label": "Gmail 地址",
                                               "placeholder": "yourname@gmail.com"}}
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {"component": "VTextField",
                                     "props": {"model": "gmail_app_password",
                                               "label": "应用专用密码",
                                               "placeholder": "16 位，空格可忽略",
                                               "type": "password"}}
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {"component": "VTextField",
                                     "props": {"model": "imap_host",
                                               "label": "IMAP 服务器",
                                               "placeholder": "imap.gmail.com"}}
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {"component": "VTextField",
                                     "props": {"model": "imap_port",
                                               "label": "端口",
                                               "type": "number",
                                               "placeholder": "993"}}
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {"component": "VTextField",
                                     "props": {"model": "folder",
                                               "label": "邮箱文件夹",
                                               "placeholder": "INBOX",
                                               "hint": "Gmail 的「所有邮件」是 [Gmail]/All Mail"}}
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {"component": "VTextField",
                                     "props": {"model": "interval",
                                               "label": "检查间隔（分钟）",
                                               "type": "number",
                                               "placeholder": "5"}}
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {"component": "VTextField",
                                     "props": {"model": "fetch_limit",
                                               "label": "每轮最多处理（封）",
                                               "type": "number",
                                               "placeholder": "10",
                                               "hint": "超出部分下轮继续"}}
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {"component": "VTextField",
                                     "props": {"model": "body_chars",
                                               "label": "通知正文摘要长度（字）",
                                               "type": "number",
                                               "placeholder": "300"}}
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {"component": "VSwitch",
                                     "props": {"model": "realtime", "label": "实时模式（IMAP IDLE）"}}
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 8},
                                "content": [
                                    {"component": "VAlert",
                                     "props": {"type": "info", "variant": "tonal", "density": "compact",
                                                "text": "开启后维持长连接，新邮件 1-2 秒内推送；"
                                                        "关闭则退回下面的定时轮询。实时模式下轮询自动降为 30 分钟兜底。"}}
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {"component": "VSwitch",
                                     "props": {"model": "use_proxy", "label": "走面板代理"}}
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 8},
                                "content": [
                                    {"component": "VTextField",
                                     "props": {"model": "proxy",
                                               "label": "代理地址（留空则用面板 PROXY_HOST）",
                                               "placeholder": "http://192.168.3.36:7890",
                                               "hint": "IMAP 走 HTTP CONNECT 隧道；国内直连 Gmail 993 不通，必须开代理"}}
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12},
                                "content": [
                                    {"component": "VTextField",
                                     "props": {"model": "keyword",
                                               "label": "关键词过滤（可选）",
                                               "placeholder": "空＝全部通知；多个用 | 分隔，如 账单|发票",
                                               "hint": "匹配主题或正文，不区分大小写"}}
                                ],
                            }
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12},
                                "content": [
                                    {"component": "VSwitch",
                                     "props": {"model": "translate",
                                               "label": "启用 AI 翻译（英文邮件→中文）",
                                               "hint": "复用面板 LLM 配置；只翻英文邮件，同一封只翻一次"}}
                                ],
                            }
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {"component": "VTextField",
                                     "props": {"model": "translate_max_chars",
                                               "label": "单封最多翻译字数",
                                               "type": "number",
                                               "hint": f"默认 {TRANSLATE_MAX_CHARS}，范围 200~4000"}}
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {"component": "VTextField",
                                     "props": {"model": "translate_model",
                                               "label": "翻译模型（可选）",
                                               "hint": "留空使用面板 LLM_MODEL"}}
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {"component": "VSwitch",
                                     "props": {"model": "run_once", "label": "保存后立即执行一次"}}
                                ],
                            }
                        ],
                    },
                ]
            }
        ], {
            "enabled": False,
            "notify": True,
            "gmail_user": "",
            "gmail_app_password": "",
            "imap_host": "imap.gmail.com",
            "imap_port": 993,
            "folder": "INBOX",
            "interval": 5,
            "fetch_limit": 10,
            "body_chars": NOTIFY_BODY_CHARS,
            "mark_seen": False,
            "keyword": "",
            "use_proxy": True,
            "proxy": "",
            "realtime": True,
            "translate": False,
            "translate_max_chars": TRANSLATE_MAX_CHARS,
            "translate_model": "",
            "run_once": False,
        }

    # ------------------------------------------------------------ 页面

    def get_page(self) -> Optional[List[dict]]:
        if not self._enabled:
            return None

        cursor = self.get_data(CURSOR_KEY) or {}
        mails: List[dict] = self.get_data(MAILS_KEY) or []
        page: List[dict] = []

        # 状态条
        page.append({
            "component": "VRow",
            "content": [{
                "component": "VCol",
                "props": {"cols": 12},
                "content": [{
                    "component": "VAlert",
                    "props": {
                        "type": "info",
                        "variant": "tonal",
                        "class": "mb-2",
                        "text": f"账号：{self._user or '未配置'}；文件夹：{self._folder}；"
                                f"代理：{self.__proxy_text()}；"
                                f"轮询：{self._interval} 分钟"
                                + (f"（实时模式下降为 {max(FALLBACK_INTERVAL_MINUTES, self._interval)} 分钟兜底）"
                                   if self._realtime else "")
                                + f"\n实时：{self.__realtime_text()}；"
                                f"最近检查：{self._last_check or '尚未检查'}；"
                                f"本地记录：{len(mails)} 封",
                    },
                }],
            }],
        })

        if self._last_error:
            page.append({
                "component": "VRow",
                "content": [{
                    "component": "VCol",
                    "props": {"cols": 12},
                    "content": [{
                        "component": "VAlert",
                        "props": {"type": "error", "variant": "tonal",
                                  "text": f"最近一次检查失败：{self._last_error}"},
                    }],
                }],
            })

        # 上一次手动操作的结果（点「立即检查」/「清空记录」后写在这里）
        if self._last_manual_at:
            page.append({
                "component": "VRow",
                "content": [{
                    "component": "VCol",
                    "props": {"cols": 12},
                    "content": [{
                        "component": "VAlert",
                        "props": {
                            "type": "success" if self._last_manual_ok else "warning",
                            "variant": "tonal",
                            "density": "compact",
                            "class": "mb-2",
                            "text": f"上次操作：{self._last_manual_at} · {self._last_manual_msg}",
                        },
                    }],
                }],
            })

        # 按钮
        page.append({
            "component": "VRow",
            "content": [{
                "component": "VCol",
                "props": {"cols": 12},
                "content": [
                    {
                        "component": "VBtn",
                        "props": {"size": "small", "color": "primary", "variant": "flat",
                                  "prepend-icon": "mdi-email-sync", "class": "mr-2"},
                        "text": "立即检查",
                        "events": {"click": {
                            "api": f"plugin/{PLUGIN_ID}/check",
                            "method": "get",
                            "params": {},
                            "feedback": "all",
                        }},
                    },
                    {
                        "component": "VBtn",
                        "props": {"size": "small", "color": "grey", "variant": "tonal",
                                  "prepend-icon": "mdi-delete-sweep"},
                        "text": "清空本地记录",
                        "events": {"click": {
                            "api": f"plugin/{PLUGIN_ID}/clear",
                            "method": "get",
                            "params": {},
                            "feedback": "all",
                        }},
                    },
                ],
            }],
        })

        # 邮件列表
        if not mails:
            page.append({
                "component": "VRow",
                "content": [{
                    "component": "VCol",
                    "props": {"cols": 12},
                    "content": [{
                        "component": "VAlert",
                        "props": {"type": "warning", "variant": "tonal",
                                  "text": "还没有收到过新邮件（首次启用会从当前进度开始记录）。"},
                    }],
                }],
            })
            return page

        for item in mails[:20]:
            subject = item.get("subject") or "（无主题）"
            sender = item.get("from") or "（未知发件人）"
            when = item.get("date") or item.get("received") or ""
            body = item.get("body") or ""
            translated = item.get("translated") or ""
            size = item.get("size") or 0
            page.append({
                "component": "VRow",
                "content": [{
                    "component": "VCol",
                    "props": {"cols": 12},
                    "content": [{
                        "component": "VCard",
                        "props": {"variant": "tonal", "class": "mb-3"},
                        "content": [
                            {
                                "component": "VCardTitle",
                                "props": {"class": "text-body-1"},
                                "text": subject,
                            },
                            {
                                "component": "VCardSubtitle",
                                "props": {"class": "text-caption"},
                                "text": f"{sender} · {when}"
                                       + (f" · {_fmt_size(size)}" if size else ""),
                            },
                            {
                                "component": "VCardText",
                                "props": {"class": "text-body-2",
                                          "style": "white-space:pre-wrap; line-height:1.7;"},
                                "text": body[:1500] + ("\n…" if len(body) > 1500 else ""),
                            },
                        ] + ([
                            {"component": "VDivider", "props": {"class": "my-2"}},
                            {
                                "component": "VCardText",
                                "props": {"class": "text-body-2",
                                          "style": "white-space:pre-wrap; line-height:1.7; opacity:0.85;"},
                                "text": "🤖 AI 译文\n" + translated[:1500]
                                        + ("\n…" if len(translated) > 1500 else ""),
                            },
                        ] if translated else []),
                    }],
                }],
            })

        return page

    # ------------------------------------------------------------ API

    @_api_envelope
    def api_check(self) -> Dict[str, Any]:
        """立即检查一次（手动）：结果写日志 + 落盘，详情页可见。"""
        logger.info("Gmail新邮件提醒：面板触发「立即检查」")
        result = self.check_mail(manual=True)
        ok = bool(result.get("ok"))
        raw = result.get("message") or ""
        new = int(result.get("new") or 0)
        if ok and not result.get("busy"):
            message = f"检查完成：{raw}" if raw else "检查完成"
            if new:
                message += f"（已推送 {new} 条通知）"
        else:
            message = raw or "检查未完成"
        self._last_manual_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        self._last_manual_msg = message
        self._last_manual_ok = ok
        self.save_data(MANUAL_KEY, {"at": self._last_manual_at,
                                    "msg": message, "ok": ok})
        logger.info(f"Gmail新邮件提醒：立即检查结果 → {message}")
        return {"success": ok, "message": message, "data": result}

    @_api_envelope
    def api_clear(self) -> Dict[str, Any]:
        """清空本地记录（不动邮箱）。"""
        self.save_data(MAILS_KEY, [])
        message = "已清空本地邮件记录"
        self._last_manual_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        self._last_manual_msg = message
        self._last_manual_ok = True
        self.save_data(MANUAL_KEY, {"at": self._last_manual_at,
                                    "msg": message, "ok": True})
        logger.info(f"Gmail新邮件提醒：{message}")
        return {"success": True, "message": message, "data": None}

    # ------------------------------------------------------------ 核心逻辑

    def check_mail(self, manual: bool = False) -> Dict[str, Any]:
        """检查一次新邮件（带并发保护：IDLE 线程与定时任务可能同时触发）。

        :param manual: 手动触发时忽略「未启用」
        :return: {"ok": bool, "message": str, ...}
        """
        if not self._enabled and not manual:
            return {"ok": True, "message": "插件未启用", "skipped": True}
        if not self._user or not self._password:
            self._last_error = "未配置 Gmail 地址或应用专用密码"
            return {"ok": False, "message": self._last_error}

        lock = self._check_lock
        if lock is None:
            lock = self._check_lock = threading.Lock()
        if not lock.acquire(blocking=False):
            # 已有一轮在跑：直接返回，避免两路同时登录（Gmail 对并发连接敏感）
            return {"ok": True, "message": "上一轮检查尚未结束", "busy": True}
        try:
            return self.__check_mail_locked(manual)
        finally:
            lock.release()

    def __check_mail_locked(self, manual: bool = False) -> Dict[str, Any]:
        imap = None
        err_text = ""
        for attempt in range(1, RETRY_ATTEMPTS + 1):
            try:
                imap = self.__open_imap()
                imap.login(self._user, self._password)
                break
            except imaplib.IMAP4.error as err:
                err_text = f"登录失败：{err}（确认已开启两步验证并使用应用专用密码）"
            except (socket.timeout, OSError, ssl.SSLError) as err:
                err_text = f"连接 {self._host}:{self._port} 失败：{err}（检查代理是否可用）"
            if imap is not None:
                try:
                    imap.logout()
                except Exception:  # noqa: BLE001
                    pass
                imap = None
            if attempt < RETRY_ATTEMPTS:
                logger.info(
                    f"Gmail新邮件提醒：第 {attempt} 次连接失败（{err_text}），"
                    f"{RETRY_DELAY_SECONDS} 秒后重试"
                )
                time.sleep(RETRY_DELAY_SECONDS)
                continue
            self._last_error = err_text
            logger.warning(f"Gmail新邮件提醒：{self._last_error}（已重试 {RETRY_ATTEMPTS - 1} 次）")
            return self.__fail_notify(self._last_error)

        try:
            mailbox = f'"{self._folder}"' if " " in self._folder else self._folder
            imap.select(mailbox, readonly=not self._mark_seen)

            cursor = self.get_data(CURSOR_KEY) or {}
            last_uid = int(cursor.get("uid") or 0)

            if last_uid <= 0:
                # 首次：只记进度，不补发历史
                max_uid = self.__max_uid(imap)
                self.save_data(CURSOR_KEY, {"uid": max_uid, "at": datetime.now().strftime("%Y-%m-%d %H:%M:%S")})
                self._last_check = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                self._last_error = ""
                msg = f"已初始化：当前最大 UID={max_uid}，从下一封新邮件开始提醒"
                if self._notify:
                    self.post_message(mtype=MessageType.SiteMessage,
                                      title="【Gmail新邮件提醒】",
                                      text=msg)
                return {"ok": True, "message": msg, "new": 0, "initialized": True}

            uids = self.__new_uids(imap, last_uid, self._fetch_limit)
            if not uids:
                self._last_check = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                self._last_error = ""
                self.save_data(CURSOR_KEY, {"uid": last_uid, "at": self._last_check})
                return {"ok": True, "message": "没有新邮件", "new": 0}

            fetched = []
            max_seen = last_uid
            for uid in uids:
                item = self.__fetch_one(imap, uid)
                if not item:
                    max_seen = max(max_seen, uid)
                    continue
                max_seen = max(max_seen, uid)
                if not self.__match_keyword(item):
                    continue
                self.__attach_translation(item)
                fetched.append(item)

            if fetched:
                mails = self.get_data(MAILS_KEY) or []
                mails = fetched + mails
                self.save_data(MAILS_KEY, mails[:MAIL_KEEP])
                for item in fetched:
                    self.__notify_one(item)

            self.save_data(CURSOR_KEY, {"uid": max_seen,
                                        "at": datetime.now().strftime("%Y-%m-%d %H:%M:%S")})
            self._last_check = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            self._last_error = ""
            summary = (f"处理 {len(uids)} 封，通知 {len(fetched)} 封"
                       if fetched else f"处理 {len(uids)} 封，均被关键词过滤")
            self._last_summary = summary
            logger.info(f"Gmail新邮件提醒：{summary}")
            return {"ok": True, "message": summary, "new": len(fetched)}
        except (imaplib.IMAP4.error, socket.timeout, OSError) as err:
            self._last_error = f"检查失败：{err}"
            logger.warning(f"Gmail新邮件提醒：{self._last_error}")
            return self.__fail_notify(self._last_error)
        finally:
            try:
                if imap is not None:
                    imap.logout()
            except Exception:  # noqa: BLE001
                pass

    # ------------------------------------------------------------ 实时（IDLE）

    def __start_idle(self) -> None:
        """启动 IDLE 长连接线程（幂等）。"""
        if self._idle_thread is not None and self._idle_thread.is_alive():
            return
        self._idle_stop = threading.Event()
        self._idle_state = "连接中"
        self._idle_connected_at = None
        thread = threading.Thread(
            target=self.__idle_loop,
            name=f"{PLUGIN_ID}-idle",
            daemon=True,
        )
        self._idle_thread = thread
        thread.start()
        logger.info("Gmail新邮件提醒：实时模式已启动（IMAP IDLE 长连接）")

    def __stop_idle(self) -> None:
        """停掉 IDLE 线程（重载/停用/卸载都会走这里）。

        只设 event 不够：线程可能正卡在 ``readline()`` 上等服务器推事件，
        最长要等一个 IDLE_WAIT 周期。所以这里**直接关掉它的 socket**，
        让阻塞读立刻抛错退出。
        """
        if self._idle_stop is not None:
            self._idle_stop.set()
        sock = self._idle_sock
        if sock is not None:
            try:
                sock.close()
            except Exception:  # noqa: BLE001
                pass
        thread = self._idle_thread
        if thread is not None and thread.is_alive():
            thread.join(timeout=5)
            if thread.is_alive():
                logger.warning("Gmail新邮件提醒：IDLE 线程 5 秒内未退出，随下次重载回收")
        self._idle_thread = None
        self._idle_stop = None
        self._idle_sock = None
        if self._idle_state not in ("未启动", "未启用"):
            self._idle_state = "已停止"

    def __idle_loop(self) -> None:
        """外层循环：断开就指数退避重连，直到被要求停止。"""
        backoff = 5
        while not self._idle_stop.is_set():
            try:
                self.__idle_session()
                backoff = 5
            except Exception as err:  # noqa: BLE001
                if self._idle_stop.is_set():
                    break
                self._idle_state = "重连中"
                logger.warning(
                    f"Gmail新邮件提醒：IDLE 断开，{backoff}s 后重连：{type(err).__name__}: {err}"
                )
                if self._idle_stop.wait(backoff):
                    break
                backoff = min(backoff * 2, IDLE_BACKOFF_MAX)
        self._idle_state = "已停止"

    def __idle_session(self) -> None:
        """一次完整会话：登录 → 反复 IDLE 等待 → 到 25 分钟主动重建。"""
        imap = self.__open_imap()
        self._idle_sock = imap.sock
        try:
            imap.login(self._user, self._password)
            mailbox = f'"{self._folder}"' if " " in self._folder else self._folder
            imap.select(mailbox, readonly=True)
            self._idle_state = "监听中"
            self._idle_connected_at = datetime.now().strftime("%H:%M:%S")
            logger.info(f"Gmail新邮件提醒：IDLE 已连接（{self._folder}），开始监听新邮件")

            started = time.time()
            while not self._idle_stop.is_set():
                if time.time() - started >= IDLE_RECONNECT_SECONDS:
                    logger.info("Gmail新邮件提醒：IDLE 已满 25 分钟，主动重建连接")
                    break
                if self.__idle_wait(imap):
                    self._idle_events += 1
                    logger.info("Gmail新邮件提醒：IDLE 收到新邮件信号，开始拉取")
                    self.check_mail(manual=False)
        finally:
            try:
                imap.logout()
            except Exception:  # noqa: BLE001
                pass
            finally:
                self._idle_sock = None
                self._idle_state = "未连接"

    def __idle_wait(self, imap) -> bool:
        """发一次 IDLE，等 ``EXISTS``；单次最多 :data:`IDLE_WAIT_SECONDS` 秒。

        用「短等待 + DONE + 重进 IDLE」代替一次挂 29 分钟：
        · 线程能在一个等待周期内响应停止；
        · 代理空闲断链会在下一次等待里暴露，不会静默挂死。
        """
        tag = imap._new_tag()
        imap.send(tag + b" IDLE\r\n")
        # 用 5 秒粒度轮询检查停止标志，避免卡到整个 IDLE_WAIT 周期
        imap.sock.settimeout(5)
        first = imap.readline()
        if not first.startswith(b"+"):
            raise OSError(f"IDLE 未被接受：{first[:60]!r}")

        got_mail = False
        deadline = time.time() + IDLE_WAIT_SECONDS
        try:
            while time.time() < deadline and not self._idle_stop.is_set():
                try:
                    line = imap.readline()
                except (socket.timeout, TimeoutError):
                    continue
                if not line:
                    raise OSError("IDLE 连接被对端关闭")
                upper = line.upper()
                if b"EXISTS" in upper or b"RECENT" in upper:
                    got_mail = True
                    break
        finally:
            # 退出 IDLE 必须发 DONE，否则连接无法继续使用
            try:
                imap.send(b"DONE\r\n")
                imap.sock.settimeout(10)
                imap.readline()
            except Exception:  # noqa: BLE001
                pass
        return got_mail

    # ------------------------------------------------------------ 内部实现

    def __realtime_text(self) -> str:
        """页面状态条里的实时模式描述。"""
        if not self._realtime:
            return "关闭（仅定时轮询）"
        state = self._idle_state or "未启动"
        if self._idle_connected_at and state == "监听中":
            return f"{state}（自 {self._idle_connected_at}，已触发 {self._idle_events} 次）"
        return f"{state}（已触发 {self._idle_events} 次）"

    def __proxy_text(self) -> str:
        """状态条里的代理描述。"""
        if not self._use_proxy:
            return "直连"
        proxy = _parse_proxy(self._proxy or getattr(settings, "PROXY_HOST", "") or "")
        if not proxy:
            return "已启用但未配置地址"
        return f"{proxy[0]}:{proxy[1]}"

    def __open_imap(self):
        """按配置建 IMAP 连接（必要时走 HTTP CONNECT 代理）。"""
        proxy = None
        if self._use_proxy:
            proxy = _parse_proxy(self._proxy or getattr(settings, "PROXY_HOST", "") or "")
        if proxy:
            logger.info(f"Gmail新邮件提醒：经代理 {proxy[0]}:{proxy[1]} 连接 {self._host}:{self._port}")
            return _ProxyIMAP4SSL(self._host, self._port, timeout=30, proxy=proxy)
        return imaplib.IMAP4_SSL(self._host, self._port, timeout=30)

    @staticmethod
    def __max_uid(imap) -> int:
        """取当前最大 UID。"""
        typ, data = imap.uid("search", None, "ALL")
        if typ != "OK" or not data:
            return 0
        uids = _uid_list(data[0])
        return max(uids) if uids else 0

    @staticmethod
    def __new_uids(imap, last_uid: int, limit: int) -> List[int]:
        """取比 last_uid 新的 UID（已按「> last_uid」过滤边界怪癖）。"""
        typ, data = imap.uid("search", None, f"UID {last_uid + 1}:*")
        if typ != "OK" or not data:
            return []
        uids = sorted(u for u in _uid_list(data[0]) if u > last_uid)
        # 取最新的 limit 封；更早的留到下一轮（游标只推进到已处理的部分）
        return uids[-limit:]

    @staticmethod
    def __fetch_one(imap, uid: int) -> Optional[dict]:
        """取单封邮件并解析。用 BODY.PEEK 避免标记已读。"""
        try:
            typ, data = imap.uid("fetch", str(uid), "(BODY.PEEK[])")
        except imaplib.IMAP4.error:
            return None
        if typ != "OK" or not data or not isinstance(data[0], tuple) or len(data[0]) < 2:
            return None
        raw = data[0][1] or b""
        try:
            msg = email.message_from_bytes(raw)
        except Exception:  # noqa: BLE001
            return None

        subject = _decode_mime(msg.get("Subject"))
        sender = _decode_mime(msg.get("From"))
        date = _decode_mime(msg.get("Date"))
        body = _extract_body(msg, BODY_KEEP)
        return {
            "uid": uid,
            "subject": subject or "（无主题）",
            "from": sender,
            "date": date,
            "received": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "body": body,
            "size": len(raw),
        }

    def __match_keyword(self, item: dict) -> bool:
        """关键词过滤：空=全部通过。"""
        if not self._keyword:
            return True
        try:
            pattern = re.compile(self._keyword, re.I)
        except re.error:
            # 配置里写了非法正则 → 退回子串匹配，别让整轮检查失败
            words = [w.strip() for w in self._keyword.split("|") if w.strip()]
            hay = f"{item.get('subject', '')}\n{item.get('body', '')}"
            return any(w.lower() in hay.lower() for w in words) if words else True
        hay = f"{item.get('subject', '')}\n{item.get('body', '')}"
        return bool(pattern.search(hay))

    # ------------------------------------------------------------ AI 翻译

    @staticmethod
    def __looks_english(text: str) -> bool:
        """判断是否值得翻译：中文字符占比低于阈值、且拉丁字母足够多。"""
        sample = (text or "").strip()
        if len(sample) < 20:
            return False
        cjk = sum(1 for ch in sample if "\u4e00" <= ch <= "\u9fff")
        letters = sum(1 for ch in sample if ch.isascii() and ch.isalpha())
        if letters < 20:
            return False
        return cjk / len(sample) < TRANSLATE_CJK_RATIO

    def _note_translate_error(self, message: str) -> None:
        """同一条错误只记一次日志，避免每封邮件都刷一遍。"""
        if message != self._last_translate_error:
            self._last_translate_error = message
            logger.warning(f"Gmail新邮件提醒：AI 翻译失败：{message}")

    def __translate_text(self, text: str) -> str:
        """调用面板 LLM（OpenAI 兼容 chat/completions）英译中；失败返回空串。"""
        if not self._translate or not self.__looks_english(text):
            return ""
        base = (getattr(settings, "LLM_BASE_URL", "") or "").strip().rstrip("/")
        model = self._translate_model or (getattr(settings, "LLM_MODEL", "") or "").strip()
        key = (getattr(settings, "LLM_API_KEY", "") or "").strip()
        if not base or not model:
            self._note_translate_error("面板未配置 LLM_BASE_URL / LLM_MODEL，跳过翻译")
            return ""
        payload = {
            "model": model,
            "temperature": 0.2,
            "max_tokens": 1500,
            "messages": [
                {"role": "system",
                 "content": "你是邮件翻译助手。把用户给出的邮件正文翻译成简体中文，只输出译文本身："
                            "不要解释、不要加引号、不要总结，保留原有段落与换行。若内容已是中文，原样返回。"},
                {"role": "user", "content": text[:self._translate_max_chars]},
            ],
        }
        try:
            import requests  # 面板自带；延迟导入，避免影响插件加载
            resp = requests.post(
                f"{base}/chat/completions",
                json=payload,
                headers={"Authorization": f"Bearer {key}",
                         "Content-Type": "application/json"},
                timeout=TRANSLATE_TIMEOUT,
            )
            if resp.status_code != 200:
                self._note_translate_error(f"HTTP {resp.status_code}：{(resp.text or '')[:120]}")
                return ""
            data = resp.json()
            out = ((data.get("choices") or [{}])[0].get("message") or {}).get("content") or ""
            out = out.strip()
            if not out:
                self._note_translate_error("模型返回空译文")
                return ""
            self._last_translate_error = ""
            return out
        except Exception as err:  # noqa: BLE001
            self._note_translate_error(f"{type(err).__name__}: {err}")
            return ""

    def __attach_translation(self, item: dict) -> None:
        """给邮件补 translated 字段；失败就保持原样，绝不影响主流程。"""
        if not self._translate:
            return
        translated = self.__translate_text(item.get("body") or "")
        if translated:
            item["translated"] = translated[:BODY_KEEP]

    def __notify_one(self, item: dict) -> None:
        """推一条通知。"""
        if not self._notify:
            return
        body = item.get("body") or ""
        translated = item.get("translated") or ""
        # 有译文时优先展示译文摘要，原文留在详情页
        source = translated or body
        excerpt = source[:self._body_chars]
        if len(source) > self._body_chars:
            excerpt += "…"
        head = "🤖 AI 译文：" if translated else ""
        tail = "（全文与原文请到插件详情页查看）" if translated else "（全文请到插件详情页查看）"
        text = (
            f"发件人：{item.get('from') or '（未知）'}\n"
            f"时间：{item.get('date') or item.get('received')}\n"
            f"{'─' * 18}\n"
            f"{head}{excerpt}\n\n"
            f"{tail}"
        )
        try:
            self.post_message(
                mtype=MessageType.SiteMessage,
                title=f"📧 {item.get('subject') or '（无主题）'}",
                text=text,
            )
        except Exception as err:  # noqa: BLE001
            logger.warning(f"Gmail新邮件提醒：发送通知失败：{err}")

    def __fail_notify(self, message: str) -> Dict[str, Any]:
        """失败提示：只在错误内容变化时通知一次，避免每 5 分钟刷屏。"""
        if self._notify and message != getattr(self, "_notified_error", ""):
            self._notified_error = message
            try:
                self.post_message(mtype=MessageType.SiteMessage,
                                  title="【Gmail新邮件提醒】检查失败",
                                  text=message)
            except Exception:  # noqa: BLE001
                pass
        return {"ok": False, "message": message}
