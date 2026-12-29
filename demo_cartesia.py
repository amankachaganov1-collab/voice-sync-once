"""Reproduce duplicate orphan voices on cartesia 5.8.0 during 502/timeout outages: python demo_cartesia.py

Runs the real installed `cartesia` Python SDK against a local stand-in server implementing
POST /voices/clone, POST /voices/localize, paginated GET /voices, and DELETE /voices/{id}.
No live Cartesia API key or network calls leave localhost.
"""

from __future__ import annotations

import json
import re
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import cartesia
from cartesia import Cartesia

from voice_sync_once import UnknownOutcomeError, VoiceSyncGuard


class StandInVoicesAPI:
    """In-memory stand-in for Cartesia's Voices endpoints."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.mode = "ok"
        self.fail_first = 0
        self.posts = 0
        self.deletes = 0
        self.voices: list[dict] = []

    def reset(self, mode: str = "ok", fail_first: int = 0) -> None:
        with self.lock:
            self.mode = mode
            self.fail_first = fail_first
            self.posts = 0
            self.deletes = 0
            self.voices = []


STATE = StandInVoicesAPI()


def _parse_multipart_field(body: bytes, name: str) -> str:
    pattern = rf'name="{re.escape(name)}"\r\n\r\n(.*?)\r\n--'.encode("utf-8")
    m = re.search(pattern, body, flags=re.S)
    return m.group(1).decode("utf-8", errors="replace") if m else ""


class Handler(BaseHTTPRequestHandler):
    def _read_body(self) -> bytes:
        n = int(self.headers.get("Content-Length", 0))
        return self.rfile.read(n) if n > 0 else b""

    def _send_json(self, code: int, payload: dict) -> None:
        raw = json.dumps(payload).encode("utf-8")
        try:
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)
        except OSError:
            pass

    def do_POST(self) -> None:
        body = self._read_body()
        path = urlparse(self.path).path

        if path == "/voices/clone":
            name = _parse_multipart_field(body, "name") or "Untitled"
            desc = _parse_multipart_field(body, "description")
            lang = _parse_multipart_field(body, "language") or "en"
        elif path == "/voices/localize":
            data = json.loads(body.decode("utf-8"))
            name = data.get("name", "Untitled")
            desc = data.get("description", "")
            lang = data.get("language", "en")
        else:
            self._send_json(404, {"error": "not found"})
            return

        if STATE.mode == "create_late":
            time.sleep(0.8)  # elevated latency: the voice does not exist yet while the client gives up

        with STATE.lock:
            STATE.posts += 1
            n = STATE.posts
            vid = f"voice_{n:04d}"
            created_at = f"2026-12-29T00:00:{n:02d}Z"
            record = {
                "id": vid,
                "user_id": "user_demo",
                "is_public": False,
                "is_owner": True,
                "access": "private",
                "visibility": "private",
                "status": "ready",
                "name": name,
                "description": desc,
                "language": lang,
                "locales": [lang],
                "tagline": "",
                "created_at": created_at,
            }
            STATE.voices.append(record)
            mode = STATE.mode
            should_fail = n <= STATE.fail_first

        if should_fail and mode == "502_after_create":
            self.send_response(502)
            self.send_header("Content-Length", "11")
            self.end_headers()
            self.wfile.write(b"Bad Gateway")
            return
        if should_fail and mode == "timeout_after_create":
            time.sleep(0.5)

        self._send_json(200, record)

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        if parsed.path != "/voices":
            self._send_json(404, {"error": "not found"})
            return
        qs = parse_qs(parsed.query)
        q = (qs.get("q", [""])[0] or "").lower()
        is_owner = qs.get("is_owner", [""])[0].lower() == "true"
        limit = int(qs.get("limit", ["100"])[0])
        starting_after = qs.get("starting_after", [None])[0]

        with STATE.lock:
            items = list(STATE.voices)

        if is_owner:
            items = [v for v in items if v.get("is_owner")]
        if q:
            items = [
                v for v in items
                if q in v["name"].lower() or q in v["description"].lower() or q in v["id"].lower()
            ]
        if starting_after:
            ids = [v["id"] for v in items]
            items = items[ids.index(starting_after) + 1 :] if starting_after in ids else []

        page = items[:limit]
        has_more = len(items) > limit
        self._send_json(200, {"data": page, "has_more": has_more})

    def do_DELETE(self) -> None:
        path = urlparse(self.path).path
        vid = path.rsplit("/", 1)[-1]
        with STATE.lock:
            before = len(STATE.voices)
            STATE.voices = [v for v in STATE.voices if v["id"] != vid]
            if len(STATE.voices) < before:
                STATE.deletes += 1
        self.send_response(204)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def log_message(self, *args) -> None:
        pass


def run_demo(tmp_dir: Path) -> dict:
    srv = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    base_url = f"http://127.0.0.1:{srv.server_port}"
    clip = b"RIFF" + bytes(4096)
    try:
        # 1. SDK alone on 502 after server created the voice
        STATE.reset(mode="502_after_create", fail_first=2)
        c1 = Cartesia(api_key="local-demo", base_url=base_url)
        v1 = c1.voices.clone(clip=("sample.wav", clip, "audio/wav"), name="Support EN", language="en")
        sdk_502 = {"posts": STATE.posts, "created": len(STATE.voices), "returned": v1.id, "orphans": len(STATE.voices) - 1}

        # 2. SDK alone on client timeout after server created the voice
        STATE.reset(mode="timeout_after_create", fail_first=2)
        c2 = Cartesia(api_key="local-demo", base_url=base_url, timeout=0.2)
        v2 = c2.voices.clone(clip=("sample.wav", clip, "audio/wav"), name="Support EN", language="en")
        sdk_timeout = {"posts": STATE.posts, "created": len(STATE.voices), "returned": v2.id, "orphans": len(STATE.voices) - 1}

        # 3. SDK + VoiceSyncGuard on 502 after create -> reconciles via GET /voices
        STATE.reset(mode="502_after_create", fail_first=1)
        guard = VoiceSyncGuard(tmp_dir / "guard.db")
        try:
            guard.clone(c1, clip=clip, name="Support EN", language="en")
        except UnknownOutcomeError:
            pass
        # Caller retries safely: guard reconciles and adopts the voice created on attempt 1
        res = guard.clone(c1, clip=clip, name="Support EN", language="en")
        guarded_502 = {
            "posts": STATE.posts,
            "created": len(STATE.voices),
            "returned": res.voice_id,
            "source": res.source,
            "orphans": len(STATE.voices) - 1,
        }

        # 4. Localize under 502 -> also reconciled with 1 POST and 0 orphans
        STATE.reset(mode="502_after_create", fail_first=1)
        guard_loc = VoiceSyncGuard(tmp_dir / "loc.db")
        try:
            guard_loc.localize(c1, voice_id="voice_src", name="Support ES", accent="mexican", language="es")
        except UnknownOutcomeError:
            pass
        loc_res = guard_loc.localize(c1, voice_id="voice_src", name="Support ES", accent="mexican", language="es")
        guarded_localize = {
            "posts": STATE.posts,
            "created": len(STATE.voices),
            "returned": loc_res.voice_id,
            "source": loc_res.source,
            "orphans": len(STATE.voices) - 1,
        }

        # 5. Slow server: the voice appears only after the client has given up, and the caller asks again at once
        STATE.reset(mode="create_late")
        impatient = Cartesia(api_key="local-demo", base_url=base_url, timeout=0.3)
        guard_slow = VoiceSyncGuard(tmp_dir / "slow.db")
        answers = []
        for _ in range(2):
            try:
                answers.append(guard_slow.clone(impatient, clip=clip, name="Support EN", language="en").source)
            except UnknownOutcomeError:
                answers.append("refused")
        time.sleep(1.2)
        slow_res = guard_slow.clone(c1, clip=clip, name="Support EN", language="en")
        guarded_slow = {
            "posts": STATE.posts,
            "created": len(STATE.voices),
            "returned": slow_res.voice_id,
            "source": slow_res.source,
            "orphans": len(STATE.voices) - 1,
            "answers": answers,
        }

        # 6. 8 concurrent workers provisioning the exact same voice
        STATE.reset(mode="ok", fail_first=0)
        guard_conc = VoiceSyncGuard(tmp_dir / "conc.db")

        def worker(_):
            try:
                return guard_conc.clone(c1, clip=clip, name="Team Voice", language="en").voice_id
            except Exception as exc:
                return type(exc).__name__

        with ThreadPoolExecutor(max_workers=8) as pool:
            outcomes = list(pool.map(worker, range(8)))
        concurrent = {
            "posts": STATE.posts,
            "created": len(STATE.voices),
            "orphans": len(STATE.voices) - 1,
            "outcomes": outcomes,
        }

        return {
            "sdk_version": cartesia.__version__,
            "sdk_502": sdk_502,
            "sdk_timeout": sdk_timeout,
            "guarded_502": guarded_502,
            "guarded_localize": guarded_localize,
            "guarded_slow": guarded_slow,
            "concurrent": concurrent,
        }
    finally:
        srv.shutdown()
        srv.server_close()


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        r = run_demo(Path(tmp))
    print(f"cartesia {r['sdk_version']}, local stand-in Voices API\n")
    print(f"SDK alone, 502 after create      {r['sdk_502']['posts']} POSTs, {r['sdk_502']['created']} voices created, {r['sdk_502']['orphans']} orphans leaked (returned {r['sdk_502']['returned']})")
    print(f"SDK alone, timeout after create  {r['sdk_timeout']['posts']} POSTs, {r['sdk_timeout']['created']} voices created, {r['sdk_timeout']['orphans']} orphans leaked (returned {r['sdk_timeout']['returned']})")
    print(f"SDK + voice-sync-once (clone)    {r['guarded_502']['posts']} POST, {r['guarded_502']['created']} voice created, {r['guarded_502']['orphans']} orphans ({r['guarded_502']['source']} {r['guarded_502']['returned']})")
    print(f"SDK + voice-sync-once (localize) {r['guarded_localize']['posts']} POST, {r['guarded_localize']['created']} voice created, {r['guarded_localize']['orphans']} orphans ({r['guarded_localize']['source']} {r['guarded_localize']['returned']})")
    print(f"SDK + voice-sync-once (slow)     {r['guarded_slow']['posts']} POST, {r['guarded_slow']['created']} voice created, {r['guarded_slow']['orphans']} orphans (asked twice too early: {', '.join(r['guarded_slow']['answers'])}; then {r['guarded_slow']['source']} {r['guarded_slow']['returned']})")
    print(f"8 concurrent workers             {r['concurrent']['posts']} POST, {r['concurrent']['created']} voice created, {r['concurrent']['orphans']} orphans")
