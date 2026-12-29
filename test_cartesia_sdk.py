"""Real cartesia SDK integration tests against the local stand-in Voices API."""

from pathlib import Path

import pytest

pytest.importorskip("cartesia")

import demo_cartesia as demo  # noqa: E402


@pytest.fixture(scope="module")
def results(tmp_path_factory):
    return demo.run_demo(tmp_path_factory.mktemp("cartesia_demo"))


def test_sdk_alone_creates_duplicate_orphans_on_502_and_timeout(results):
    assert results["sdk_502"]["posts"] == 3
    assert results["sdk_502"]["created"] == 3
    assert results["sdk_502"]["orphans"] == 2

    assert results["sdk_timeout"]["posts"] == 3
    assert results["sdk_timeout"]["created"] == 3
    assert results["sdk_timeout"]["orphans"] == 2


def test_guard_prevents_duplicates_and_reconciles_clone_and_localize(results):
    assert results["guarded_502"]["posts"] == 1
    assert results["guarded_502"]["created"] == 1
    assert results["guarded_502"]["orphans"] == 0
    assert results["guarded_502"]["source"] == "reconciled"

    assert results["guarded_localize"]["posts"] == 1
    assert results["guarded_localize"]["created"] == 1
    assert results["guarded_localize"]["orphans"] == 0
    assert results["guarded_localize"]["source"] == "reconciled"


def test_slow_server_and_an_impatient_caller_still_make_one_voice(results):
    slow = results["guarded_slow"]
    assert slow["answers"] == ["refused", "refused"]
    assert (slow["posts"], slow["created"], slow["orphans"]) == (1, 1, 0)
    assert slow["source"] == "reconciled"


def test_concurrent_workers_create_single_voice(results):
    assert results["concurrent"]["posts"] == 1
    assert results["concurrent"]["created"] == 1
    assert results["concurrent"]["orphans"] == 0


def test_stand_in_server_is_fair_when_healthy(tmp_path: Path):
    import threading
    from http.server import ThreadingHTTPServer
    from cartesia import Cartesia

    demo.STATE.reset(mode="ok", fail_first=0)
    srv = ThreadingHTTPServer(("127.0.0.1", 0), demo.Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        c = Cartesia(api_key="local-demo", base_url=f"http://127.0.0.1:{srv.server_port}")
        v = c.voices.clone(clip=("sample.wav", b"RIFF" + bytes(1024), "audio/wav"), name="Healthy", language="en")
        assert v.id == "voice_0001" and demo.STATE.posts == 1 and len(demo.STATE.voices) == 1
    finally:
        srv.shutdown()
        srv.server_close()
