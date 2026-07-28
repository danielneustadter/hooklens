#!/usr/bin/env python3
"""hooklens — a zero-dependency webhook & HTTP request inspector.

One Python file, standard library only. Point any webhook or HTTP client at
it and watch every request appear live in a local dashboard: method, path,
query, headers, body (pretty-printed JSON), plus one-click copy-as-curl.

    python hooklens.py                 # dashboard on http://127.0.0.1:8787
    curl -X POST localhost:8787/pay/webhook -d '{"event":"ping"}'

Every path is captured except the dashboard (/) and the /_hooklens/* API.
"""
from __future__ import annotations

import argparse
import base64
import json
import queue
import sys
import threading
import time
import webbrowser
from collections import deque
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qsl, urlsplit

__version__ = "0.1.0"

RESERVED_PREFIX = "/_hooklens"
BODY_KEEP_BYTES = 256 * 1024          # stored per request
BODY_HARD_LIMIT = 16 * 1024 * 1024    # read-and-discard ceiling


class CaptureStore:
    """Thread-safe ring buffer of captured requests with SSE fan-out."""

    def __init__(self, keep: int = 200):
        self._lock = threading.Lock()
        self._items: deque = deque(maxlen=keep)
        self._subscribers: list[queue.Queue] = []
        self._next_id = 1

    def add(self, record: dict) -> dict:
        with self._lock:
            record["id"] = self._next_id
            self._next_id += 1
            self._items.append(record)
        self._broadcast({"type": "capture", "request": record})
        return record

    def list(self) -> list[dict]:
        with self._lock:
            return list(self._items)

    def clear(self) -> None:
        with self._lock:
            self._items.clear()
        self._broadcast({"type": "clear"})

    def subscribe(self) -> queue.Queue:
        q: queue.Queue = queue.Queue()
        with self._lock:
            self._subscribers.append(q)
        return q

    def unsubscribe(self, q: queue.Queue) -> None:
        with self._lock:
            if q in self._subscribers:
                self._subscribers.remove(q)

    def _broadcast(self, message: dict) -> None:
        data = json.dumps(message)
        with self._lock:
            targets = list(self._subscribers)
        for q in targets:
            q.put(data)


class HooklensServer(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, address, store: CaptureStore, respond_status=200, quiet=False):
        super().__init__(address, Handler)
        self.store = store
        self.respond_status = respond_status
        self.quiet = quiet

    def handle_error(self, request, client_address):
        exc = sys.exc_info()[1]
        if isinstance(exc, (ConnectionError, TimeoutError)):
            return  # clients hang up mid-stream all the time; not an error
        super().handle_error(request, client_address)


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server: HooklensServer  # narrowed for type checkers

    # ------------------------------------------------------------- routing
    def _route(self):
        path = urlsplit(self.path).path
        if path in ("/", "/index.html") and self.command == "GET":
            return self._serve_dashboard()
        if path.startswith(RESERVED_PREFIX):
            return self._serve_api(path)
        return self._capture()

    do_GET = do_POST = do_PUT = do_PATCH = do_DELETE = do_HEAD = do_OPTIONS = _route

    # ----------------------------------------------------------- dashboard
    def _serve_dashboard(self):
        body = DASHBOARD_HTML.replace("__VERSION__", __version__).encode()
        self._respond(200, body, "text/html; charset=utf-8")

    # ----------------------------------------------------------------- api
    def _serve_api(self, path):
        if path == f"{RESERVED_PREFIX}/api/requests" and self.command == "GET":
            self._respond_json(200, self.server.store.list())
        elif path == f"{RESERVED_PREFIX}/api/clear" and self.command == "POST":
            self.server.store.clear()
            self._respond_json(200, {"ok": True})
        elif path == f"{RESERVED_PREFIX}/api/health" and self.command == "GET":
            self._respond_json(200, {"ok": True, "version": __version__})
        elif path == f"{RESERVED_PREFIX}/api/events" and self.command == "GET":
            self._serve_events()
        elif path == f"{RESERVED_PREFIX}/favicon.svg" and self.command == "GET":
            self._respond(200, FAVICON_SVG, "image/svg+xml")
        else:
            self._respond_json(404, {"error": "unknown hooklens endpoint"})

    def _serve_events(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        q = self.server.store.subscribe()
        try:
            self.wfile.write(b"retry: 2000\n\n")
            self.wfile.flush()
            while True:
                try:
                    data = q.get(timeout=15)
                    self.wfile.write(f"data: {data}\n\n".encode())
                except queue.Empty:
                    self.wfile.write(b": ping\n\n")
                self.wfile.flush()
        except OSError:
            pass  # client went away
        finally:
            self.server.store.unsubscribe(q)

    # -------------------------------------------------------------- capture
    def _capture(self):
        split = urlsplit(self.path)
        record = {
            "time": datetime.now().astimezone().isoformat(timespec="milliseconds"),
            "method": self.command,
            "path": split.path,
            "query": [[k, v] for k, v in parse_qsl(split.query, keep_blank_values=True)],
            "headers": [[k, v] for k, v in self.headers.items()],
            "client": self.client_address[0],
            "content_type": self.headers.get("Content-Type", ""),
        }
        record.update(self._read_body())
        record = self.server.store.add(record)

        if not self.server.quiet:
            size = _human_size(record["body_bytes"])
            stamp = record["time"][11:19]
            print(f"{stamp}  #{record['id']:<4} {record['method']:<7} "
                  f"{record['path']}  {size}  -> {self.server.respond_status}", flush=True)

        payload = json.dumps({"ok": True, "id": record["id"]}).encode()
        self.send_response(self.server.respond_status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.send_header("X-Hooklens-Id", str(record["id"]))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(payload)

    def _read_body(self) -> dict:
        length = int(self.headers.get("Content-Length") or 0)
        length = min(length, BODY_HARD_LIMIT)
        kept = b""
        remaining = length
        while remaining > 0:
            chunk = self.rfile.read(min(remaining, 65536))
            if not chunk:
                break
            if len(kept) < BODY_KEEP_BYTES:
                kept += chunk[: BODY_KEEP_BYTES - len(kept)]
            remaining -= len(chunk)
        info = {"body_bytes": length, "body_truncated": length > BODY_KEEP_BYTES}
        try:
            info["body_text"] = kept.decode("utf-8")
            info["body_is_binary"] = False
        except UnicodeDecodeError:
            info["body_text"] = base64.b64encode(kept[:4096]).decode()
            info["body_is_binary"] = True
        return info

    # -------------------------------------------------------------- helpers
    def _respond(self, status, body: bytes, content_type):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _respond_json(self, status, obj):
        self._respond(status, json.dumps(obj).encode(), "application/json")

    def log_message(self, *args):
        pass  # captures are logged in _capture; dashboard/API stay silent


def _human_size(n: int) -> str:
    if n < 1024:
        return f"{n} B"
    if n < 1024 * 1024:
        return f"{n / 1024:.1f} KB"
    return f"{n / (1024 * 1024):.1f} MB"


FAVICON_SVG = (
    b'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 32 32">'
    b'<circle cx="14" cy="14" r="9" fill="none" stroke="#60a5fa" stroke-width="4"/>'
    b'<line x1="21" y1="21" x2="29" y2="29" stroke="#60a5fa" stroke-width="4" '
    b'stroke-linecap="round"/></svg>'
)

# --------------------------------------------------------------------- html
DASHBOARD_HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>hooklens</title>
<link rel="icon" href="/_hooklens/favicon.svg">
<style>
  :root {
    --bg:#0b1120; --panel:#111a2e; --panel2:#0b0f19; --border:#1e2a44;
    --text:#e2e8f0; --muted:#64748b; --blue:#60a5fa; --green:#34d399;
    --amber:#fbbf24; --red:#f87171; --violet:#a78bfa;
  }
  * { box-sizing:border-box; margin:0; }
  body { background:var(--bg); color:var(--text); font:14px/1.5 "Segoe UI",system-ui,sans-serif; height:100vh; display:flex; flex-direction:column; }
  header { display:flex; align-items:center; gap:12px; padding:14px 20px; border-bottom:1px solid var(--border); }
  header h1 { font-size:17px; letter-spacing:.3px; }
  header h1 span { color:var(--blue); }
  .pill { font-size:12px; padding:2px 10px; border-radius:999px; border:1px solid var(--border); color:var(--muted); }
  .pill code { color:var(--blue); }
  header .grow { flex:1; }
  input[type=search] {
    background:var(--panel2); border:1px solid var(--border); color:var(--text);
    border-radius:8px; padding:6px 12px; width:220px; outline:none; font:inherit;
  }
  button {
    background:var(--panel); border:1px solid var(--border); color:var(--text);
    border-radius:8px; padding:6px 14px; cursor:pointer; font:inherit;
  }
  button:hover { border-color:var(--blue); }
  main { flex:1; display:flex; min-height:0; }
  #list { width:380px; overflow-y:auto; border-right:1px solid var(--border); }
  .item { padding:10px 16px; border-bottom:1px solid var(--panel2); cursor:pointer; display:flex; gap:10px; align-items:baseline; }
  .item:hover { background:var(--panel); }
  .item.sel { background:var(--panel); box-shadow:inset 3px 0 var(--blue); }
  .method { font:600 11px/1 "Cascadia Mono",Consolas,monospace; padding:4px 7px; border-radius:6px; min-width:46px; text-align:center; }
  .m-GET{color:var(--blue);border:1px solid var(--blue)} .m-POST{color:var(--green);border:1px solid var(--green)}
  .m-PUT{color:var(--amber);border:1px solid var(--amber)} .m-PATCH{color:var(--violet);border:1px solid var(--violet)}
  .m-DELETE{color:var(--red);border:1px solid var(--red)} .m-OTHER{color:var(--muted);border:1px solid var(--muted)}
  .item .path { flex:1; overflow:hidden; text-overflow:ellipsis; white-space:nowrap; font-family:"Cascadia Mono",Consolas,monospace; font-size:13px; }
  .item .meta { color:var(--muted); font-size:11px; white-space:nowrap; }
  #detail { flex:1; overflow-y:auto; padding:22px 26px; }
  #empty { color:var(--muted); padding:60px 40px; }
  #empty h2 { color:var(--text); margin-bottom:12px; font-size:18px; }
  #empty pre { background:var(--panel2); border:1px solid var(--border); border-radius:10px; padding:14px 18px; margin-top:14px; color:var(--green); overflow-x:auto; }
  .reqline { font:600 16px "Cascadia Mono",Consolas,monospace; margin-bottom:4px; word-break:break-all; }
  .subline { color:var(--muted); font-size:12px; margin-bottom:18px; }
  h3 { font-size:11px; text-transform:uppercase; letter-spacing:1.2px; color:var(--muted); margin:20px 0 8px; }
  table { border-collapse:collapse; width:100%; font-size:13px; }
  td { padding:5px 12px 5px 0; vertical-align:top; border-bottom:1px solid var(--panel2); }
  td:first-child { color:var(--violet); font-family:"Cascadia Mono",Consolas,monospace; white-space:nowrap; }
  pre.body { background:var(--panel2); border:1px solid var(--border); border-radius:10px; padding:14px 16px; overflow-x:auto; font:13px/1.5 "Cascadia Mono",Consolas,monospace; white-space:pre-wrap; word-break:break-word; }
  .toolbar { display:flex; gap:10px; margin-top:18px; }
  .note { color:var(--amber); font-size:12px; margin-top:6px; }
</style>
</head>
<body>
<header>
  <h1>&#128269; hook<span>lens</span></h1>
  <span class="pill">v__VERSION__</span>
  <span class="pill">capturing on <code id="base"></code></span>
  <div class="grow"></div>
  <input type="search" id="filter" placeholder="filter by method or path…">
  <button id="clear">Clear</button>
</header>
<main>
  <div id="list"></div>
  <div id="detail">
    <div id="empty">
      <h2>Waiting for requests…</h2>
      <p>Send anything to any path — it shows up here instantly.</p>
      <pre id="hint"></pre>
      <p>Only <code>/</code> (this dashboard) and <code>/_hooklens/*</code> are reserved.</p>
    </div>
  </div>
</main>
<script>
  const $ = (id) => document.getElementById(id);
  const esc = (s) => String(s).replace(/[&<>"]/g, c => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;"}[c]));
  let requests = [], selected = null;

  $("base").textContent = location.host;
  $("hint").textContent =
    `curl -X POST ${location.origin}/pay/webhook \\\n  -H "Content-Type: application/json" \\\n  -d '{"event":"invoice.paid","amount":4200}'`;

  function fmtSize(n) {
    if (n < 1024) return n + " B";
    if (n < 1048576) return (n/1024).toFixed(1) + " KB";
    return (n/1048576).toFixed(1) + " MB";
  }
  function methodClass(m) {
    return ["GET","POST","PUT","PATCH","DELETE"].includes(m) ? "m-"+m : "m-OTHER";
  }
  function renderList() {
    const q = $("filter").value.toLowerCase();
    const rows = requests.filter(r => (r.method + " " + r.path).toLowerCase().includes(q));
    $("list").innerHTML = rows.slice().reverse().map(r => `
      <div class="item ${selected === r.id ? "sel" : ""}" data-id="${r.id}">
        <span class="method ${methodClass(r.method)}">${esc(r.method)}</span>
        <span class="path">${esc(r.path)}</span>
        <span class="meta">${r.time.slice(11,19)} · ${fmtSize(r.body_bytes)}</span>
      </div>`).join("");
  }
  function prettyBody(r) {
    if (!r.body_bytes) return "(empty body)";
    if (r.body_is_binary) return `(binary body, ${fmtSize(r.body_bytes)} — base64 preview)\n` + r.body_text;
    try { return JSON.stringify(JSON.parse(r.body_text), null, 2); }
    catch { return r.body_text; }
  }
  function asCurl(r) {
    let c = `curl -X ${r.method} '${location.origin}${r.path}` +
      (r.query.length ? "?" + r.query.map(([k,v]) => encodeURIComponent(k)+"="+encodeURIComponent(v)).join("&") : "") + "'";
    for (const [k,v] of r.headers)
      if (!["host","content-length","connection","accept-encoding"].includes(k.toLowerCase()))
        c += ` \\\n  -H '${k}: ${v}'`;
    if (r.body_bytes && !r.body_is_binary) c += ` \\\n  --data-raw '${r.body_text.replace(/'/g, "'\\''")}'`;
    return c;
  }
  function renderDetail() {
    const r = requests.find(x => x.id === selected);
    if (!r) return;
    $("detail").innerHTML = `
      <div class="reqline"><span class="method ${methodClass(r.method)}">${esc(r.method)}</span> ${esc(r.path)}</div>
      <div class="subline">#${r.id} · ${esc(r.time)} · from ${esc(r.client)} · ${fmtSize(r.body_bytes)}${r.content_type ? " · " + esc(r.content_type) : ""}</div>
      ${r.query.length ? `<h3>Query</h3><table>${r.query.map(([k,v]) => `<tr><td>${esc(k)}</td><td>${esc(v)}</td></tr>`).join("")}</table>` : ""}
      <h3>Headers</h3>
      <table>${r.headers.map(([k,v]) => `<tr><td>${esc(k)}</td><td>${esc(v)}</td></tr>`).join("")}</table>
      <h3>Body</h3>
      <pre class="body">${esc(prettyBody(r))}</pre>
      ${r.body_truncated ? '<div class="note">body truncated at 256 KB</div>' : ""}
      <div class="toolbar"><button id="curl">Copy as curl</button></div>`;
    $("curl").onclick = () => navigator.clipboard.writeText(asCurl(r));
  }
  $("list").addEventListener("click", (e) => {
    const item = e.target.closest(".item");
    if (!item) return;
    selected = Number(item.dataset.id);
    renderList(); renderDetail();
  });
  $("filter").addEventListener("input", renderList);
  $("clear").onclick = async () => {
    await fetch("/_hooklens/api/clear", {method: "POST"});
  };

  async function load() {
    requests = await (await fetch("/_hooklens/api/requests")).json();
    if (requests.length && selected === null) selected = requests[requests.length-1].id;
    renderList(); if (selected) renderDetail();
  }
  const es = new EventSource("/_hooklens/api/events");
  es.onmessage = (e) => {
    const msg = JSON.parse(e.data);
    if (msg.type === "capture") {
      requests.push(msg.request);
      if (selected === null) selected = msg.request.id;
      renderList(); renderDetail();
    } else if (msg.type === "clear") {
      requests = []; selected = null;
      renderList();
      $("detail").innerHTML = '<div id="empty"><h2>Cleared.</h2><p>Waiting for the next request…</p></div>';
    }
  };
  load();
</script>
</body>
</html>
"""


# --------------------------------------------------------------------- main
def main(argv=None):
    parser = argparse.ArgumentParser(
        prog="hooklens",
        description="Zero-dependency webhook & HTTP request inspector.",
    )
    parser.add_argument("--host", default="127.0.0.1", help="bind address (default 127.0.0.1)")
    parser.add_argument("--port", type=int, default=8787, help="port (default 8787)")
    parser.add_argument("--keep", type=int, default=200, help="requests to keep (default 200)")
    parser.add_argument("--status", type=int, default=200,
                        help="status code returned to captured requests (default 200)")
    parser.add_argument("--quiet", action="store_true", help="don't log captures to stdout")
    parser.add_argument("--open", action="store_true", help="open the dashboard in a browser")
    parser.add_argument("--version", action="version", version=f"hooklens {__version__}")
    args = parser.parse_args(argv)

    store = CaptureStore(keep=args.keep)
    server = HooklensServer((args.host, args.port), store, args.status, args.quiet)
    url = f"http://{args.host}:{server.server_address[1]}"
    print(f"hooklens v{__version__}")
    print(f"  dashboard  {url}/")
    print(f"  capture    {url}/<any-path>")
    print(f"  keeping the last {args.keep} requests · replying {args.status} · Ctrl+C to stop",
          flush=True)
    if args.open:
        webbrowser.open(url)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nbye")
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
