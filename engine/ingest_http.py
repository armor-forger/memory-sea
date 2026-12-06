# -*- coding: utf-8 -*-
"""APCA 上传 HTTP 壳—— 只做"网络与账本"，落库交 ingest_envelope。

契约：docs/DEPLOY.md §4/§5/§7。
- 绑定 127.0.0.1（不远程服务化，设计 §6.3 KV 铁律收窄口径）
- Bearer 静态 token（令牌由部署方提供，服务端只存校验值）
- 错误码：INVALID_BATCH 400 / UNAUTHORIZED 401 / SEQ_CONFLICT 409 /
  EMPTY_SUMMARY 422 / BACKPRESSURE 429 / STORAGE_BUSY 503
- v2（记忆之海）另挂 /ingest/v2/batch、/ingest/v2/state 与 /ingest/v2/flush；
  错误码 INVALID_BATCH 400、GAP/CONTENT_CONFLICT/STALE_WATERMARK 409、其余 SeaError 400。
- 投影与入库解耦但同请求：batch 成功后在同一把锁内做一次非 flush 投影
  （只落满 4 回合窗口，避免每批都切出碎窗）并回 slices；flush 显式把尾窗落盘。
  投影异常只记 stderr 一行，不影响 200 与水位（L1 已单独提交）。

用法：
    python -m engine.ingest_http --root <实验库root> --port 8080 --token-file <path>
token-file 每行一个 token（可多角色多枚）；文件权限由部署方负责，不入库不入文档。
"""
from __future__ import annotations

import argparse
import json
import sqlite3
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

sys.path.insert(0, str(Path(__file__).resolve().parent))
from ingest_envelope import (EnvelopeError, ensure_schema, get_state,  # noqa: E402
                             ingest_raw, ingest_summary)
import sea_ingest  # noqa: E402
import sea_project  # noqa: E402
import sea_schema  # noqa: E402

MAX_BODY = 4 * 1024 * 1024  # 单请求上限 4MB（批量建议 ≤1MB，留余量）

_HTTP_BY_CODE = {
    "INVALID_BATCH": 400, "UNAUTHORIZED": 401, "SEQ_CONFLICT": 409,
    "EMPTY_SUMMARY": 422, "BACKPRESSURE": 429, "STORAGE_BUSY": 503,
}

# v2 业务错误：只映射稳定码，未列出的 SeaError 一律 400（不泄露细节）。
_SEA_HTTP_BY_CODE = {
    "INVALID_BATCH": 400, "GAP": 409, "CONTENT_CONFLICT": 409,
    "STALE_WATERMARK": 409,
}


class IngestApp:
    """可单测的应用核心：与 HTTP 解耦，handle(method, path, query, body, token)。"""

    def __init__(self, root: str | Path, tokens: set[str]):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.tokens = set(tokens)
        self._lock = threading.Lock()  # SQLite 单写者；跨会话并发≤4由客户端纪律保证
        self.db = sqlite3.connect(str(self.root / "mcv.db"), check_same_thread=False)
        self.db.execute("PRAGMA journal_mode=WAL")
        ensure_schema(self.db)
        sea_schema.ensure(self.db)  # v2 L1 表与旧表同库同连接；幂等

    def close(self):
        self.db.close()

    def _project(self, sid: str, *, flush: bool) -> dict | None:
        """在同一连接/锁内投影切片；失败只打一行 stderr 并返回 None。

        投影失败（磁盘、锁、代码缺陷）不得影响已提交的 L1 归档与水位：
        调用方仍按入库成功返回，只是 slices 记 0。失败时回滚投影半成品事务。
        """
        try:
            return sea_project.project(self.db, sid, flush=flush)
        except Exception as e:  # noqa: BLE001  投影失败不得让入库失败
            try:
                self.db.rollback()  # L1 归档已单独 commit；只丢弃投影写了一半的事务
            except sqlite3.Error:
                pass
            print(f"[ingest_http] project failed sid={sid} flush={flush}: "
                  f"{type(e).__name__}: {e}", file=sys.stderr, flush=True)
            return None

    def handle(self, method: str, path: str, query: dict, body: bytes, token: str | None):
        # 健康探针不读数据、不回任何敏感信息，免令牌（容器/systemd 探活需要）。
        if method == "GET" and path == "/health":
            return 200, {"ok": True}
        if not token or token not in self.tokens:
            return 401, {"ok": False, "error": "UNAUTHORIZED"}
        try:
            if method == "GET" and path == "/ingest/state":
                sid = (query.get("session_id") or [None])[0]
                if not sid:
                    return 400, {"ok": False, "error": "INVALID_BATCH", "message": "session_id required"}
                with self._lock:
                    return 200, {"ok": True, "state": get_state(self.db, sid)}
            if method == "GET" and path == "/ingest/v2/state":
                source_id = (query.get("source_id") or [None])[0]
                sid = (query.get("sid") or [None])[0]
                if not source_id or not sid:
                    return 400, {"ok": False, "error": "INVALID_BATCH",
                                 "message": "source_id and sid required"}
                with self._lock:
                    state = sea_ingest.get_state(self.db, source_id, sid)
                return 200, {"ok": True, **state}
            if method != "POST":
                return 405, {"ok": False, "error": "METHOD_NOT_ALLOWED"}
            # flush 不需要正文；先于 JSON 解析处理（空 body 不是 JSON）。
            if path == "/ingest/v2/flush":
                sid = (query.get("sid") or [None])[0]
                if not sid:
                    return 400, {"ok": False, "error": "INVALID_BATCH",
                                 "message": "sid required"}
                with self._lock:
                    proj = self._project(sid, flush=True)
                if proj is None:  # 显式整理失败：让调用方可感知，而不是静默 200
                    return 500, {"ok": False, "error": "PROJECTION_FAILED"}
                return 200, {"ok": True, "sid": sid,  # 未知 sid 走空投影 → 0
                             "slices": int(proj.get("slices", 0)),
                             "turns_projected": int(proj.get("turns_projected", 0))}
            if len(body) > MAX_BODY:
                return 400, {"ok": False, "error": "INVALID_BATCH", "message": "body too large"}
            try:
                payload = json.loads(body.decode("utf-8"))
            except (json.JSONDecodeError, UnicodeDecodeError) as e:
                return 400, {"ok": False, "error": "INVALID_BATCH", "message": str(e)}
            with self._lock:
                if path == "/ingest/raw":
                    return 200, ingest_raw(self.db, payload)
                if path == "/ingest/summary":
                    return 200, ingest_summary(self.db, payload)
                if path == "/ingest/v2/batch":
                    ack = sea_ingest.archive(self.db, payload)
                    slices = 0  # 重放（accepted=0）不重复投影，回 0 保持形状稳定
                    if ack.get("accepted", 0) > 0:
                        proj = self._project(payload["sid"], flush=False)
                        if proj is not None:
                            slices = int(proj.get("slices", 0))
                    ack["slices"] = slices
                    return 200, ack
            return 404, {"ok": False, "error": "NOT_FOUND"}
        except EnvelopeError as e:
            return _HTTP_BY_CODE.get(e.code, 400), {"ok": False, "error": e.code, "message": str(e)}
        except sea_ingest.SeaError as e:
            # 只回稳定码 + 一行说明：不带 traceback、不带请求正文或原文片段。
            return _SEA_HTTP_BY_CODE.get(e.code, 400), {
                "ok": False, "error": e.code, "message": str(e)}
        except sqlite3.OperationalError as e:
            if "locked" in str(e).lower() or "busy" in str(e).lower():
                return 503, {"ok": False, "error": "STORAGE_BUSY", "message": str(e)}
            raise


def make_server(app: IngestApp, host: str = "127.0.0.1", port: int = 8080) -> ThreadingHTTPServer:
    class Handler(BaseHTTPRequestHandler):
        def _dispatch(self, method: str):
            parsed = urlparse(self.path)
            length = int(self.headers.get("Content-Length") or 0)
            body = self.rfile.read(length) if length else b""
            auth = self.headers.get("Authorization") or ""
            token = auth[7:] if auth.startswith("Bearer ") else None
            status, obj = app.handle(method, parsed.path, parse_qs(parsed.query), body, token)
            data = json.dumps(obj, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            self._dispatch("GET")

        def do_POST(self):
            self._dispatch("POST")

        def log_message(self, fmt, *args):  # 静默：审计走 MCV audit，不打 stderr 噪音
            pass

    return ThreadingHTTPServer((host, port), Handler)


def main(argv=None):
    ap = argparse.ArgumentParser(description="APCA ingest HTTP shell (loopback only)")
    ap.add_argument("--root", required=True, help="实验库 root（含 mcv.db）")
    ap.add_argument("--port", type=int, default=8080)
    ap.add_argument("--token-file", required=True, help="每行一个 Bearer token")
    args = ap.parse_args(argv)
    tokens = {ln.strip() for ln in Path(args.token_file).read_text(encoding="utf-8").splitlines() if ln.strip()}
    if not tokens:
        raise SystemExit("token file empty")
    app = IngestApp(args.root, tokens)
    srv = make_server(app, "127.0.0.1", args.port)
    print(f"APCA ingest listening on 127.0.0.1:{args.port} root={args.root}", flush=True)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        srv.server_close()
        app.close()


if __name__ == "__main__":
    main()
