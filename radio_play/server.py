"""HTTP API for the streaming radio-play line-claim service.

The API is self-describing: ``GET /`` returns the endpoint catalogue together
with the default session's opening voice/role assignment state.

Primary (default-session) routes (the ``/api`` prefix may be omitted on the
short forms)::

    GET  /healthz
    GET  /                       catalogue + opening state
    GET  /api/state              full session snapshot (aliases:
                                 /api/opening /api/voices /api/roles)
    POST /api/feed               append one raw XML byte chunk
    POST /api/finish             end of stream; validate closure/truncation
    POST /api/script             stream the whole XML body, then finish
    POST /api/assign             {"role": "甲", "voice": "v1"}
    POST /api/revoke             {"role": "甲"}
    GET  /api/claim?wait=0       claim the earliest ready line (one)
    POST /api/claim              same (JSON body optional {"wait": n})
    GET  /api/lines?status=...&after_seq=..&limit=..
    GET  /api/lines/<seq>
    POST /api/reset

Every action is also available under ``/api/sessions/<sid>/<action>`` and
sessions can be created with ``POST /api/sessions`` (optional config).
REST aliases: ``PUT /api/roles/<role>/voice`` and
``DELETE /api/roles/<role>/voice`` (also session-scoped).
"""

from __future__ import annotations

import json
import sys
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Callable, Optional

if __package__ in (None, ""):  # pragma: no cover - direct `python radio_play/server.py`
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    from radio_play.session import SessionError, SessionManager
else:
    from .session import SessionError, SessionManager

__all__ = ["RadioPlayHandler", "RadioServer", "main", "build_manager"]

CATALOG: list[dict[str, str]] = [
    {"method": "GET", "path": "/healthz", "description": "存活检查"},
    {"method": "GET", "path": "/api/state", "description": "开场配置与当前配法状态（角色可选音色、指定、锁定、确定性）"},
    {"method": "POST", "path": "/api/feed", "description": "分块接收 XML 原始字节（body 即一个块，可任意切分）"},
    {"method": "POST", "path": "/api/finish", "description": "声明流结束，检查截断/XML 收尾"},
    {"method": "POST", "path": "/api/script", "description": "一次性流式上传整段 XML（边读边解析，读完自动 finish）"},
    {"method": "POST", "path": "/api/assign", "description": "导演指定音色 {role, voice}；无解则 409 且保持原状"},
    {"method": "POST", "path": "/api/revoke", "description": "撤销指定 {role}；已领稿角色锁定不可撤销"},
    {"method": "GET", "path": "/api/claim", "description": "领取最靠前的可领句，返回 seq/role/voice/text；无则 line=null"},
    {"method": "GET", "path": "/api/lines", "description": "分页查看已闭合台词 ?status=all|pending|delivered"},
    {"method": "POST", "path": "/api/dict/feed", "description": "分块上传 PLS 发音词典（body 即一个 UTF-8 XML 字节块，可任意切分）"},
    {"method": "POST", "path": "/api/dict/finish", "description": "收尾词典上传；成功才整本替换活动词典"},
    {"method": "POST", "path": "/api/dict/cancel", "description": "丢弃本次词典上传（活动词典不变）"},
    {"method": "GET", "path": "/api/dict/state", "description": "词典状态（活动/暂存词条数、上传进度、待补句数）"},
    {"method": "GET", "path": "/api/dict/preview", "description": "分页预览补录清单：读稿有变的已领句（?after_seq=&limit=）"},
    {"method": "POST", "path": "/api/rerecord/claim", "description": "领走序号最小的待补句，返回 seq/原音色/新读稿（别名 /api/rerecord）"},
    {"method": "POST", "path": "/api/reset", "description": "清空默认会话（测试用）"},
    {"method": "POST", "path": "/api/sessions", "description": "创建隔离会话，body 可选 {voices, roles}"},
]

STATE_ACTIONS = {"/state", "/opening", "/voices", "/roles", "/assignments"}


def build_manager(spool_dir: Optional[str] = None) -> SessionManager:
    return SessionManager(spool_dir=spool_dir)


class RadioServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(
        self,
        server_address: tuple[str, int],
        handler: type[BaseHTTPRequestHandler],
        manager: SessionManager,
    ) -> None:
        super().__init__(server_address, handler)
        self.manager = manager


class RadioPlayHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server: RadioServer

    def log_message(self, fmt: str, *args: Any) -> None:
        sys.stderr.write(
            f"[radio-api] {self.address_string()} {self.command} "
            f"{self.path} -> {fmt % args}\n"
        )

    # -- response helpers ---------------------------------------------------

    def _send_json(self, status: int, payload: Any) -> None:
        body = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods",
                         "GET, POST, PUT, DELETE, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type, X-Quiet-Log")
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _send_error_json(self, err: SessionError) -> None:
        self._send_json(err.status, {"error": err.to_dict()})

    # -- request body helpers ----------------------------------------------

    def _expect_continue(self) -> None:
        if self.headers.get("Expect", "").lower().startswith("100-continue"):
            try:
                self.wfile.write(b"HTTP/1.1 100 Continue\r\n\r\n")
                self.wfile.flush()
            except (BrokenPipeError, ConnectionResetError):
                pass

    def _read_json_body(self) -> dict[str, Any]:
        self._expect_continue()
        length = int(self.headers.get("Content-Length") or 0)
        if length <= 0:
            return {}
        if length > 2 * 1024 * 1024:
            raise SessionError("BODY_TOO_LARGE", "JSON 请求体过大", 413)
        raw = self.rfile.read(length)
        if not raw:
            return {}
        try:
            data = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise SessionError("BAD_JSON", f"请求体不是合法 UTF-8 JSON：{exc}", 400) from exc
        if not isinstance(data, dict):
            raise SessionError("BAD_REQUEST", "JSON 请求体必须是对象", 400)
        return data

    def _pump_body_to(self, sink: Callable[[bytes], None]) -> int:
        """Stream the raw request body into ``sink(bytes)`` in bounded reads.

        Supports both Content-Length and chunked transfer encoding.
        """
        self._expect_continue()
        te = (self.headers.get("Transfer-Encoding") or "").lower()
        total = 0
        if "chunked" in te:
            while True:
                size_line = self.rfile.readline(65536)
                if not size_line:
                    raise SessionError("BAD_CHUNKED", "chunked 请求体意外结束", 400)
                size_token = size_line.split(b";", 1)[0].strip()
                try:
                    chunk_size = int(size_token, 16)
                except ValueError as exc:
                    raise SessionError("BAD_CHUNKED", "非法的 chunk 长度行", 400) from exc
                if chunk_size == 0:
                    while True:  # trailing headers
                        line = self.rfile.readline(65536)
                        if line in (b"\r\n", b"\n", b""):
                            break
                    break
                remaining = chunk_size
                while remaining > 0:
                    piece = self.rfile.read(min(65536, remaining))
                    if not piece:
                        raise SessionError("BAD_CHUNKED", "chunk 数据截断", 400)
                    sink(piece)
                    total += len(piece)
                    remaining -= len(piece)
                crlf = self.rfile.read(2)
                if crlf not in (b"\r\n", b"\n"):
                    raise SessionError("BAD_CHUNKED", "chunk 缺少 CRLF 结尾", 400)
            return total

        length = int(self.headers.get("Content-Length") or 0)
        remaining = length
        while remaining > 0:
            piece = self.rfile.read(min(65536, remaining))
            if not piece:
                break
            sink(piece)
            total += len(piece)
            remaining -= len(piece)
        return total

    # -- routing ------------------------------------------------------------

    def do_OPTIONS(self) -> None:  # noqa: N802
        self.send_response(204)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods",
                         "GET, POST, PUT, DELETE, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type, X-Quiet-Log")
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_HEAD(self) -> None:  # noqa: N802
        self._send_json(200, {"ok": True})

    def do_GET(self) -> None:  # noqa: N802
        self._dispatch("GET")

    def do_POST(self) -> None:  # noqa: N802
        self._dispatch("POST")

    def do_PUT(self) -> None:  # noqa: N802
        self._dispatch("PUT")

    def do_DELETE(self) -> None:  # noqa: N802
        self._dispatch("DELETE")

    @staticmethod
    def _parse_route(path: str) -> tuple[Optional[str], str]:
        """Split a request path into ``(session_id_or_None, action)``.

        ``action`` is stripped of the leading ``/api`` prefix and always
        starts with ``/`` (empty string for the session collection root).
        """
        if path.startswith("/api/sessions/"):
            tail = path[len("/api/sessions/"):]
            parts = tail.split("/", 1)
            sid = parts[0]
            action = "/" + parts[1] if len(parts) == 2 else ""
        else:
            sid = None
            action = path
        if action.startswith("/api"):
            action = action[len("/api"):] or "/"
        return sid, action

    def _dispatch(self, method: str) -> None:
        try:
            parsed = urllib.parse.urlsplit(self.path)
            path = urllib.parse.unquote(parsed.path)
            query = urllib.parse.parse_qs(parsed.query)
            manager: SessionManager = self.server.manager

            if path == "/healthz":
                self._send_json(200, {"ok": True, "service": "radio-play-claim"})
                return

            if path in ("/", "/api", "/api/catalog"):
                default = manager.get("default")
                self._send_json(200, {
                    "service": "radio-play-claim",
                    "description": "流式 XML 剧本领稿 API：音色配法确定性驱动的按序领取",
                    "endpoints": CATALOG,
                    "session": default.snapshot(),
                })
                return

            if path == "/api/sessions":
                if method == "GET":
                    self._send_json(200, {"sessions": manager.list_sessions()})
                elif method == "POST":
                    body = self._read_json_body()
                    session = manager.create(body or None)
                    self._send_json(201, {"ok": True, "session": session.snapshot()})
                else:
                    raise SessionError("METHOD_NOT_ALLOWED",
                                       f"{method} /api/sessions 不支持", 405)
                return

            sid, action = self._parse_route(path)
            session = manager.get(sid)

            if action == "":
                if method == "GET":
                    self._send_json(200, {"ok": True, "session": session.snapshot()})
                else:
                    raise SessionError("METHOD_NOT_ALLOWED",
                                       f"{method} 会话根路径不支持", 405)
                return

            # ---- state / opening -----------------------------------------------
            if action in STATE_ACTIONS:
                if method != "GET":
                    raise SessionError("METHOD_NOT_ALLOWED",
                                       f"{method} 不支持该路径", 405)
                self._send_json(200, session.snapshot())
                return

            # ---- ingestion ------------------------------------------------------
            if action == "/feed":
                if method != "POST":
                    raise SessionError("METHOD_NOT_ALLOWED", "feed 仅支持 POST", 405)
                self._pump_body_to(lambda chunk: session.feed(chunk))
                self._send_json(200, {"ok": True, **session.snapshot()})
                return

            if action == "/finish":
                if method != "POST":
                    raise SessionError("METHOD_NOT_ALLOWED", "finish 仅支持 POST", 405)
                self._read_json_body()  # drain optional JSON body for keep-alive
                self._send_json(200, session.finish())
                return

            if action == "/script":
                if method != "POST":
                    raise SessionError("METHOD_NOT_ALLOWED", "script 仅支持 POST", 405)
                self._pump_body_to(lambda chunk: session.feed(chunk))
                result = session.finish()
                self._send_json(200, {"ok": True, **result,
                                      "session": session.snapshot()})
                return

            # ---- director configuration ----------------------------------------
            if action == "/assign":
                if method != "POST":
                    raise SessionError("METHOD_NOT_ALLOWED", "assign 仅支持 POST", 405)
                body = self._read_json_body()
                role = body.get("role") or body.get("role_name") or body.get("name")
                voice = body.get("voice") or body.get("voice_id") or body.get("timbre")
                if not role or not voice:
                    raise SessionError("BAD_REQUEST",
                                        '需要 JSON 字段 {"role": ..., "voice": ...}', 400)
                self._send_json(200, session.assign(str(role), str(voice)))
                return

            if action == "/revoke":
                if method != "POST":
                    raise SessionError("METHOD_NOT_ALLOWED", "revoke 仅支持 POST", 405)
                body = self._read_json_body()
                role = body.get("role") or body.get("role_name") or body.get("name")
                if not role:
                    raise SessionError("BAD_REQUEST", '需要 JSON 字段 {"role": ...}', 400)
                self._send_json(200, session.revoke(str(role)))
                return

            # REST-ish role voice aliases: /roles/<role>/voice
            if action.startswith("/roles/") and action.endswith("/voice"):
                role = action[len("/roles/"):-len("/voice")]
                if method == "PUT":
                    body = self._read_json_body()
                    voice = body.get("voice") or body.get("voice_id")
                    if not voice:
                        raise SessionError("BAD_REQUEST",
                                           '需要 JSON 字段 {"voice": ...}', 400)
                    self._send_json(200, session.assign(role, str(voice)))
                    return
                if method == "DELETE":
                    self._send_json(200, session.revoke(role))
                    return
                raise SessionError("METHOD_NOT_ALLOWED", "仅支持 PUT/DELETE", 405)

            # ---- claim -----------------------------------------------------------
            if action == "/claim":
                if method not in ("GET", "POST"):
                    raise SessionError("METHOD_NOT_ALLOWED", "claim 支持 GET/POST", 405)
                wait = 0.0
                if method == "GET":
                    if "wait" in query:
                        try:
                            wait = float(query["wait"][0])
                        except ValueError as exc:
                            raise SessionError("BAD_REQUEST", "wait 必须是秒数", 400) from exc
                else:
                    body = self._read_json_body()
                    wait = float(body.get("wait", 0) or 0)
                self._send_json(200, session.claim(wait=wait))
                return

            # ---- lines observation ----------------------------------------------
            if action == "/lines":
                if method != "GET":
                    raise SessionError("METHOD_NOT_ALLOWED", "lines 仅支持 GET", 405)
                status_param = query.get("status", ["all"])[0]
                if status_param not in ("all", "pending", "delivered"):
                    raise SessionError("BAD_REQUEST",
                                        "status 只能是 all/pending/delivered", 400)
                after = int(query.get("after_seq", ["0"])[0] or 0)
                limit = int(query.get("limit", ["100"])[0] or 100)
                self._send_json(200, {
                    "lines": session.list_lines(status_param, after, limit),
                    "session": session.snapshot(),
                })
                return

            if action.startswith("/lines/"):
                if method != "GET":
                    raise SessionError("METHOD_NOT_ALLOWED", "line 仅支持 GET", 405)
                seq_token = action[len("/lines/"):].strip("/")
                try:
                    seq = int(seq_token)
                except ValueError as exc:
                    raise SessionError("BAD_REQUEST", "序号必须是整数", 400) from exc
                self._send_json(200, {"line": session.get_line(seq)})
                return

            # ---- pronunciation dictionary -------------------------------------
            if action == "/dict/feed":
                if method != "POST":
                    raise SessionError("METHOD_NOT_ALLOWED", "dict/feed 仅支持 POST", 405)
                self._pump_body_to(lambda chunk: session.dict_feed(chunk))
                self._send_json(200, session.dict_state())
                return

            if action == "/dict/finish":
                if method != "POST":
                    raise SessionError("METHOD_NOT_ALLOWED", "dict/finish 仅支持 POST", 405)
                self._read_json_body()  # drain optional JSON body
                self._send_json(200, session.dict_finish())
                return

            if action == "/dict/cancel":
                if method != "POST":
                    raise SessionError("METHOD_NOT_ALLOWED", "dict/cancel 仅支持 POST", 405)
                self._read_json_body()
                self._send_json(200, session.dict_cancel())
                return

            if action == "/dict/state":
                if method != "GET":
                    raise SessionError("METHOD_NOT_ALLOWED", "dict/state 仅支持 GET", 405)
                self._send_json(200, session.dict_state())
                return

            if action in ("/dict/preview", "/dict/changes", "/rerecord/preview"):
                if method != "GET":
                    raise SessionError("METHOD_NOT_ALLOWED", "预览接口仅支持 GET", 405)
                after = int(query.get("after_seq", ["0"])[0] or 0)
                limit = int(query.get("limit", ["100"])[0] or 100)
                self._send_json(200, session.dict_preview(after, limit))
                return

            if action in ("/rerecord/claim", "/rerecord", "/rerecords/claim",
                          "/dict/rerecord", "/dict/rerecord/claim",
                          "/re-record/claim", "/re_record/claim"):
                if method not in ("GET", "POST"):
                    raise SessionError("METHOD_NOT_ALLOWED",
                                       "补录领取支持 GET/POST", 405)
                wait = 0.0
                if method == "GET":
                    if "wait" in query:
                        try:
                            wait = float(query["wait"][0])
                        except ValueError as exc:
                            raise SessionError("BAD_REQUEST", "wait 必须是秒数", 400) from exc
                else:
                    body = self._read_json_body()
                    wait = float(body.get("wait", 0) or 0)
                self._send_json(200, session.rerecord_claim(wait=wait))
                return

            # ---- reset -----------------------------------------------------------
            if action == "/reset":
                if method != "POST":
                    raise SessionError("METHOD_NOT_ALLOWED", "reset 仅支持 POST", 405)
                self._read_json_body()  # drain optional body
                self._send_json(200, session.reset())
                return

            raise SessionError("NOT_FOUND", f"未知路径：{method} {path}", 404,
                               details={"catalog": [c["path"] for c in CATALOG]})

        except SessionError as exc:
            # A parse failure may have left the request body unread on a
            # keep-alive connection; close so framing can never desync.
            self.close_connection = True
            self._send_error_json(exc)
        except (BrokenPipeError, ConnectionResetError):
            self.close_connection = True
            return
        except Exception as exc:  # pragma: no cover - safety net
            sys.stderr.write(
                f"[radio-api] unhandled error: {type(exc).__name__}: {exc}\n")
            self.close_connection = True
            try:
                self._send_json(500, {"error": {"code": "INTERNAL",
                                                  "message": str(exc)}})
            except Exception:
                pass


def main(argv: Optional[list[str]] = None) -> int:
    import argparse
    import os

    parser = argparse.ArgumentParser(description="Streaming radio-play line claim API")
    parser.add_argument("--host", default=os.environ.get("HOST", "0.0.0.0"))
    parser.add_argument("--port", type=int,
                        default=int(os.environ.get("PORT", "8080")))
    parser.add_argument("--spool-dir",
                        default=os.environ.get("RADIO_SPOOL_DIR") or None)
    args = parser.parse_args(argv)

    manager = build_manager(args.spool_dir)
    server = RadioServer((args.host, args.port), RadioPlayHandler, manager)
    sys.stderr.write(
        f"[radio-api] listening on http://{args.host}:{args.port} "
        f"(spool={manager.spool_dir})\n"
    )
    try:
        server.serve_forever(poll_interval=0.2)
    except KeyboardInterrupt:
        sys.stderr.write("\n[radio-api] shutting down\n")
    finally:
        server.server_close()
        manager.close_all()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
