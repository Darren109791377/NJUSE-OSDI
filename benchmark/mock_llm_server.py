from __future__ import annotations

import argparse
import json
import threading
import time
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

CONFIG = {
    "rpm": 0,          # 0 = unlimited
    "window": 10.0,
    "latency": 0.3,
    "jitter": 0.0,
    "force_429_marker": "",
}

_LOCK = threading.Lock()
_ARRIVALS = deque()      # timestamps of accepted requests inside window
_STATS = {"requests": 0, "ok": 0, "rate_limited": 0, "started_at": time.time()}

def _try_accept() -> bool:
    rpm = CONFIG["rpm"]
    if not rpm:
        return True
    now = time.time()
    with _LOCK:
        cutoff = now - CONFIG["window"]
        while _ARRIVALS and _ARRIVALS[0] <= cutoff:
            _ARRIVALS.popleft()
        if len(_ARRIVALS) >= rpm:
            _STATS["rate_limited"] += 1
            return False
        _ARRIVALS.append(now)
        return True

def _make_completion(req: dict) -> dict:
    messages = req.get("messages") or []
    last_user = ""
    for m in reversed(messages):
        if m.get("role") == "user":
            last_user = str(m.get("content", ""))
            break
    prompt_tokens = sum(len(str(m.get("content", ""))) for m in messages) // 4 + 4
    content = f"[mock] answer to: {last_user[:60]}"
    completion_tokens = max(len(content) // 4, 1)
    return {
        "id": f"chatcmpl-mock-{int(time.time() * 1000)}",
        "object": "chat.completion",
        "created": int(time.time()),
        "model": req.get("model", "mock-model"),
        "choices": [{
            "index": 0,
            "message": {"role": "assistant", "content": content},
            "finish_reason": "stop",
        }],
        "usage": {
            "prompt_tokens": prompt_tokens,
            "completion_tokens": completion_tokens,
            "total_tokens": prompt_tokens + completion_tokens,
        },
    }

class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):  # silence access logs
        pass

    def _send(self, code: int, payload: dict) -> None:
        body = json.dumps(payload).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path.rstrip("/") in ("/stats", "/v1/stats"):
            with _LOCK:
                stats = dict(_STATS)
                stats["window_arrivals"] = len(_ARRIVALS)
                stats["config"] = dict(CONFIG)
            self._send(200, stats)
        else:
            self._send(404, {"error": "not found"})

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0") or 0)
        raw = self.rfile.read(length) if length else b"{}"
        try:
            req = json.loads(raw.decode("utf-8"))
        except Exception:
            self._send(400, {"error": {"message": "invalid json"}})
            return

        with _LOCK:
            _STATS["requests"] += 1

        if self.path.rstrip("/") == "/reset" or self.path.rstrip("/") == "/v1/reset":
            with _LOCK:
                _ARRIVALS.clear()
                _STATS.update(requests=0, ok=0, rate_limited=0, started_at=time.time())
            self._send(200, {"status": "reset"})
            return

        if self.path.rstrip("/") not in ("/v1/chat/completions", "/chat/completions"):
            self._send(404, {"error": {"message": "not found"}})
            return

        marker = CONFIG.get("force_429_marker") or ""
        marked = marker and any(marker in str(m.get("content", "")) for m in req.get("messages", []))
        if marked or not _try_accept():
            self._send(429, {
                "error": {
                    "message": "Rate limit reached for requests (mock)",
                    "type": "rate_limit_error",
                    "code": "rate_limit_exceeded",
                }
            })
            return

        latency = CONFIG["latency"] + CONFIG["jitter"] * (hash(raw) % 1000) / 1000.0
        if latency > 0:
            time.sleep(latency)
        with _LOCK:
            _STATS["ok"] += 1
        self._send(200, _make_completion(req))

def main():
    p = argparse.ArgumentParser()
    p.add_argument("--port", type=int, default=8765)
    p.add_argument("--rpm", type=int, default=0, help="accepted requests per window (0=unlimited)")
    p.add_argument("--window", type=float, default=10.0)
    p.add_argument("--latency", type=float, default=0.3)
    p.add_argument("--jitter", type=float, default=0.0)
    p.add_argument("--force-429-marker", type=str, default="")
    args = p.parse_args()
    CONFIG.update(rpm=args.rpm, window=args.window, latency=args.latency,
                  jitter=args.jitter, force_429_marker=args.force_429_marker)
    server = ThreadingHTTPServer(("127.0.0.1", args.port), Handler)
    print(f"mock LLM server on http://127.0.0.1:{args.port}/v1 "
          f"(rpm={args.rpm}, window={args.window}s, latency={args.latency}s)", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass

if __name__ == "__main__":
    main()
