import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import pytest

import voice_sync_once as vso
from voice_sync_once import (
    FAILED,
    MAX_CLIP_BYTES,
    PENDING,
    READY,
    UNKNOWN,
    InFlightError,
    UnknownOutcomeError,
    VoiceSyncGuard,
    make_tag,
    stamp_description,
)


class FakeHTTPError(RuntimeError):
    def __init__(self, status_code: int, message: str = "http error") -> None:
        super().__init__(message)
        self.status_code = status_code


class FakeVoicesAPI:
    def __init__(self) -> None:
        self.clone_calls = 0
        self.localize_calls = 0
        self.list_calls = 0
        self.deleted: list[str] = []
        self.max_retries_seen: list[int | None] = []
        self.stored: list[SimpleNamespace] = []
        self.clone_behavior = None
        self.localize_behavior = None
        self.list_behavior = None

    def make_client(self, max_retries: int | None = 2):
        api = self

        class FakeClient:
            def __init__(self, mr: int | None) -> None:
                self._mr = mr
                self.voices = self

            def with_options(self, *, max_retries: int = 0):
                return FakeClient(max_retries)

            def clone(self, **kwargs):
                api.clone_calls += 1
                api.max_retries_seen.append(self._mr)
                if api.clone_behavior is not None:
                    return api.clone_behavior(kwargs)
                vid = f"v_clone_{api.clone_calls}"
                voice = SimpleNamespace(
                    id=vid,
                    is_owner=True,
                    description=kwargs.get("description", ""),
                    created_at=f"2026-12-29T00:00:{api.clone_calls:02d}Z",
                )
                api.stored.append(voice)
                return voice

            def localize(self, **kwargs):
                api.localize_calls += 1
                api.max_retries_seen.append(self._mr)
                if api.localize_behavior is not None:
                    return api.localize_behavior(kwargs)
                vid = f"v_loc_{api.localize_calls}"
                voice = SimpleNamespace(
                    id=vid,
                    is_owner=True,
                    description=kwargs.get("description", ""),
                    created_at=f"2026-12-29T00:00:{api.localize_calls:02d}Z",
                )
                api.stored.append(voice)
                return voice

            def list(self, *, is_owner=None, q=None, limit=100):
                api.list_calls += 1
                api.max_retries_seen.append(self._mr)
                if api.list_behavior is not None:
                    return api.list_behavior(is_owner=is_owner, q=q, limit=limit)
                return list(api.stored)

            def delete(self, vid: str):
                api.deleted.append(vid)
                api.stored = [v for v in api.stored if v.id != vid]

        return FakeClient(max_retries)


@pytest.fixture
def guard(tmp_path):
    return VoiceSyncGuard(tmp_path / "voices.db")


@pytest.fixture
def api():
    return FakeVoicesAPI()


def test_clone_creates_once_and_caches_subsequent_calls(guard, api):
    c = api.make_client()
    r1 = guard.clone(c, clip=b"RIFF1234", name="Support EN", language="en", description="Main agent")
    r2 = guard.clone(c, clip=b"RIFF1234", name="Support EN", language="en", description="Main agent")
    assert r1.source == "created" and r2.source == "cached"
    assert r1.voice_id == r2.voice_id
    assert api.clone_calls == 1
    assert api.max_retries_seen == [0]
    assert r1.tag in api.stored[0].description and "Main agent" in api.stored[0].description


def test_clone_from_file_path_matches_bytes_fingerprint(guard, api, tmp_path):
    p = tmp_path / "clip.wav"
    p.write_bytes(b"RIFFabcd")
    c = api.make_client()
    r1 = guard.clone(c, clip=p, name="Brand", language="en")
    r2 = guard.clone(c, clip=b"RIFFabcd", name="Brand", language="en")
    assert r1.voice_id == r2.voice_id and r2.source == "cached" and api.clone_calls == 1


def test_different_clip_or_accent_gets_distinct_intent_key(guard, api):
    c = api.make_client()
    r1 = guard.clone(c, clip=b"RIFF1111", name="Brand", language="en", accent="southern-us")
    r2 = guard.clone(c, clip=b"RIFF2222", name="Brand", language="en", accent="southern-us")
    r3 = guard.clone(c, clip=b"RIFF1111", name="Brand", language="en", accent="parisian")
    assert len({r1.intent_key, r2.intent_key, r3.intent_key}) == 3
    assert api.clone_calls == 3


def test_preflight_rejects_empty_and_oversized_clips_without_network_or_db_row(guard, api, tmp_path):
    c = api.make_client()
    with pytest.raises(ValueError, match="empty"):
        guard.clone(c, clip=b"", name="A", language="en")
    empty_file = tmp_path / "empty.wav"
    empty_file.write_bytes(b"")
    with pytest.raises(ValueError, match="empty"):
        guard.clone(c, clip=empty_file, name="A", language="en")
    with pytest.raises(ValueError, match="limit"):
        guard.clone(c, clip=b"x" * (MAX_CLIP_BYTES + 1), name="A", language="en")
    with pytest.raises(ValueError, match="does not exist"):
        guard.clone(c, clip=tmp_path / "missing.wav", name="A", language="en")
    with pytest.raises(TypeError):
        guard.clone(c, clip=12345, name="A", language="en")  # type: ignore[arg-type]
    assert api.clone_calls == 0 and guard.summary() == {READY: 0, UNKNOWN: 0, PENDING: 0, FAILED: 0}


def test_preflight_rejects_blank_required_fields(guard, api):
    c = api.make_client()
    with pytest.raises(ValueError):
        guard.clone(c, clip=b"RIFF", name="   ", language="en")
    with pytest.raises(ValueError):
        guard.clone(c, clip=b"RIFF", name="A", language="")
    with pytest.raises(ValueError):
        guard.localize(c, voice_id="", name="A", accent="parisian")
    with pytest.raises(ValueError):
        guard.localize(c, voice_id="v1", name=" ", accent="parisian")
    with pytest.raises(ValueError):
        guard.localize(c, voice_id="v1", name="A", accent=" ")
    assert api.clone_calls == 0 and api.localize_calls == 0


def test_stamp_description_rejects_conflicting_vkey_and_avoids_duplicating_same_tag():
    tag = make_tag("a" * 64)
    assert stamp_description(f"ok {tag}", tag) == f"ok {tag}"
    assert stamp_description("", tag) == tag
    with pytest.raises(ValueError, match="conflicting"):
        stamp_description(f"ok {make_tag('b' * 64)}", tag)


def test_502_after_server_create_marks_unknown_then_reconciles_without_second_post(guard, api):
    c = api.make_client()

    def fail_after_create(kwargs):
        api.stored.append(
            SimpleNamespace(id="v_created_before_502", is_owner=True, description=kwargs["description"], created_at="2026-12-29T00:00:01Z")
        )
        raise FakeHTTPError(502, "Bad Gateway")

    api.clone_behavior = fail_after_create
    with pytest.raises(UnknownOutcomeError):
        guard.clone(c, clip=b"RIFF", name="Support", language="en")
    assert guard.summary()[UNKNOWN] == 1 and api.clone_calls == 1

    api.clone_behavior = None
    res = guard.clone(c, clip=b"RIFF", name="Support", language="en")
    assert res.voice_id == "v_created_before_502"
    assert res.source == "reconciled"
    assert api.clone_calls == 1 and api.list_calls == 1
    assert guard.summary() == {READY: 1, UNKNOWN: 0, PENDING: 0, FAILED: 0}


@pytest.fixture
def clock(monkeypatch):
    now = [1_000_000.0]
    monkeypatch.setattr(vso.time, "time", lambda: now[0])
    return now


def test_empty_list_right_after_a_lost_reply_is_not_trusted(guard, api, clock):
    """Elevated latency: the client gives up, the voice appears later. Asking again must not make a second one."""
    c = api.make_client()
    api.clone_behavior = lambda _kw: (_ for _ in ()).throw(TimeoutError("timed out"))
    with pytest.raises(UnknownOutcomeError):
        guard.clone(c, clip=b"RIFF", name="Slow", language="en")
    api.clone_behavior = None

    for _ in range(3):  # asking again and again must not restart the clock either
        clock[0] += 39
        with pytest.raises(UnknownOutcomeError, match="may still finish"):
            guard.clone(c, clip=b"RIFF", name="Slow", language="en")
    assert api.clone_calls == 1

    tag = make_tag(guard.events()[0]["intent_key"])
    api.stored.append(SimpleNamespace(id="v_late", is_owner=True, description=tag, created_at="2026-12-29T00:00:09Z"))
    res = guard.clone(c, clip=b"RIFF", name="Slow", language="en")
    assert res.voice_id == "v_late" and res.source == "reconciled" and api.clone_calls == 1


def test_empty_list_is_trusted_once_the_settle_time_has_passed(guard, api, clock):
    c = api.make_client()
    api.clone_behavior = lambda _kw: (_ for _ in ()).throw(TimeoutError("timed out"))
    with pytest.raises(UnknownOutcomeError):
        guard.clone(c, clip=b"RIFF", name="Gone", language="en")
    api.clone_behavior = None
    clock[0] += 119
    with pytest.raises(UnknownOutcomeError):
        guard.clone(c, clip=b"RIFF", name="Gone", language="en")
    clock[0] += 2
    assert guard.clone(c, clip=b"RIFF", name="Gone", language="en").source == "created" and api.clone_calls == 2


def test_stale_empty_list_does_not_send_a_second_post(tmp_path, api):
    """Worker B reads an empty list. Before B acts, worker A posts and loses the reply. B must not post on old news."""
    g = VoiceSyncGuard(tmp_path / "race.db", settle_seconds=0)
    c = api.make_client()

    def ask():
        return g.clone(c, clip=b"RIFF", name="Race", language="en")

    api.clone_behavior = lambda _kw: (_ for _ in ()).throw(TimeoutError("never arrived"))
    with pytest.raises(UnknownOutcomeError):
        ask()

    def create_then_lose_reply(kwargs):
        api.stored.append(SimpleNamespace(id="v_a", is_owner=True, description=kwargs["description"], created_at="1"))
        raise TimeoutError("reply lost")

    api.clone_behavior = create_then_lose_reply

    def list_while_a_works(**_kw):
        api.list_behavior = None
        with pytest.raises(UnknownOutcomeError):
            ask()  # worker A runs from start to finish here
        return []  # what B saw before that

    api.list_behavior = list_while_a_works
    with pytest.raises(InFlightError):
        ask()
    assert [v.id for v in api.stored] == ["v_a"]
    assert ask().voice_id == "v_a"


def test_extra_voice_options_change_the_fingerprint_and_transport_options_do_not(guard, api):
    c = api.make_client()
    base = guard.localize(c, voice_id="v", name="ES", accent="mexican")
    assert guard.localize(c, voice_id="v", name="ES", accent="mexican", timeout=5).source == "cached"
    assert guard.localize(c, voice_id="v", name="ES", accent="mexican", tagline="calm").intent_key != base.intent_key
    plain = guard.clone(c, clip=b"RIFF", name="N", language="en")
    assert guard.clone(c, clip=b"RIFF", name="N", language="en", extra_headers={"x": "1"}).source == "cached"
    assert guard.clone(c, clip=b"RIFF", name="N", language="en", extra_body={"mode": "b"}).intent_key != plain.intent_key


def test_timeout_when_server_did_not_create_reconciles_absent_then_creates_once(tmp_path, api):
    guard = VoiceSyncGuard(tmp_path / "voices.db", settle_seconds=0)
    c = api.make_client()

    def timeout_before_create(_kwargs):
        raise TimeoutError("timed out")

    api.clone_behavior = timeout_before_create
    with pytest.raises(UnknownOutcomeError):
        guard.clone(c, clip=b"RIFF", name="Support", language="en")
    assert guard.summary()[UNKNOWN] == 1

    api.clone_behavior = None
    res = guard.clone(c, clip=b"RIFF", name="Support", language="en")
    assert res.source == "created" and api.clone_calls == 2 and api.list_calls == 1
    assert guard.summary()[READY] == 1


def test_failed_reconcile_fails_closed_and_refuses_blind_retry(guard, api):
    c = api.make_client()
    api.clone_behavior = lambda _kw: (_ for _ in ()).throw(FakeHTTPError(503, "unavailable"))
    with pytest.raises(UnknownOutcomeError):
        guard.clone(c, clip=b"RIFF", name="Support", language="en")

    api.clone_behavior = None
    api.list_behavior = lambda **_kw: (_ for _ in ()).throw(ConnectionError("list down"))
    with pytest.raises(UnknownOutcomeError, match="refusing blind retry"):
        guard.clone(c, clip=b"RIFF", name="Support", language="en")
    assert api.clone_calls == 1 and guard.summary()[UNKNOWN] == 1


def test_reconcile_ignores_non_owner_and_fuzzy_non_matching_voices(guard, api):
    c = api.make_client()
    api.clone_behavior = lambda _kw: (_ for _ in ()).throw(TimeoutError("timeout"))
    with pytest.raises(UnknownOutcomeError):
        guard.clone(c, clip=b"RIFF", name="Support", language="en")

    tag = guard.events()[0]  # ensure event logged
    assert tag["event"] == "started"
    # Inject a public non-owner voice with the tag, and an owner voice without the tag
    intent_key = tag["intent_key"]
    exact_tag = make_tag(intent_key)
    api.stored.append(SimpleNamespace(id="v_other_org", is_owner=False, description=exact_tag, created_at="2026-12-29T00:00:01Z"))
    api.stored.append(SimpleNamespace(id="v_fuzzy", is_owner=True, description="Support voice", created_at="2026-12-29T00:00:02Z"))

    rep = guard.reconcile(c, intent_key)
    assert rep.status == "not_found" and rep.voice_id is None


def test_reconcile_keeps_oldest_canonical_voice_and_only_prunes_when_requested(guard, api):
    c = api.make_client()
    api.clone_behavior = lambda _kw: (_ for _ in ()).throw(FakeHTTPError(502, "502"))
    with pytest.raises(UnknownOutcomeError):
        guard.clone(c, clip=b"RIFF", name="Dup", language="en")
    intent_key = guard.events()[0]["intent_key"]
    tag = make_tag(intent_key)

    # Out-of-order legacy duplicates from an earlier outage
    api.stored = [
        SimpleNamespace(id="v_newer", is_owner=True, description=f"Dup {tag}", created_at="2026-12-29T00:00:05Z"),
        SimpleNamespace(id="v_oldest", is_owner=True, description=f"Dup {tag}", created_at="2026-12-29T00:00:01Z"),
        SimpleNamespace(id="v_mid", is_owner=True, description=f"Dup {tag}", created_at="2026-12-29T00:00:03Z"),
    ]

    rep_keep = guard.reconcile(c, intent_key, prune_orphans=False)
    assert rep_keep.voice_id == "v_oldest"
    assert rep_keep.orphans_found == ("v_mid", "v_newer")
    assert rep_keep.orphans_pruned == () and api.deleted == []

    rep_prune = guard.reconcile(c, intent_key, prune_orphans=True)
    assert rep_prune.voice_id == "v_oldest"
    assert rep_prune.orphans_pruned == ("v_mid", "v_newer")
    assert api.deleted == ["v_mid", "v_newer"]


def test_deterministic_4xx_marks_failed_and_allows_clean_retry_without_reconcile(guard, api):
    c = api.make_client()
    api.clone_behavior = lambda _kw: (_ for _ in ()).throw(FakeHTTPError(422, "bad accent"))
    with pytest.raises(FakeHTTPError):
        guard.clone(c, clip=b"RIFF", name="Bad", language="en", accent="bad")
    assert guard.summary()[FAILED] == 1

    api.clone_behavior = None
    res = guard.clone(c, clip=b"RIFF", name="Bad", language="en", accent="bad")
    assert res.source == "created" and api.list_calls == 0 and api.clone_calls == 2


@pytest.mark.parametrize("status_code", [408, 409, 429, 500, 502, 503, 504])
def test_ambiguous_http_statuses_always_mark_unknown(guard, api, status_code):
    c = api.make_client()
    api.clone_behavior = lambda _kw: (_ for _ in ()).throw(FakeHTTPError(status_code, "ambiguous"))
    with pytest.raises(UnknownOutcomeError):
        guard.clone(c, clip=b"RIFF", name=f"S{status_code}", language="en")
    assert guard.summary()[UNKNOWN] == 1


def test_localize_idempotency_and_502_reconcile(guard, api):
    c = api.make_client()

    def fail_after_localize(kwargs):
        api.stored.append(
            SimpleNamespace(id="v_loc_1", is_owner=True, description=kwargs["description"], created_at="2026-12-29T00:00:01Z")
        )
        raise FakeHTTPError(504, "Gateway Timeout")

    api.localize_behavior = fail_after_localize
    with pytest.raises(UnknownOutcomeError):
        guard.localize(c, voice_id="v_src", name="ES", accent="mexican", language="es", dialect="mx")
    api.localize_behavior = None
    res = guard.localize(c, voice_id="v_src", name="ES", accent="mexican", language="es", dialect="mx")
    assert res.voice_id == "v_loc_1" and res.source == "reconciled" and api.localize_calls == 1
    res2 = guard.localize(c, voice_id="v_src", name="ES", accent="mexican", language="es", dialect="mx")
    assert res2.source == "cached" and api.localize_calls == 1


def test_missing_voice_id_in_response_marks_unknown(guard, api):
    c = api.make_client()
    api.clone_behavior = lambda _kw: SimpleNamespace(id="")
    with pytest.raises(UnknownOutcomeError, match="missing voice id"):
        guard.clone(c, clip=b"RIFF", name="EmptyID", language="en")
    assert guard.summary()[UNKNOWN] == 1


def test_concurrent_workers_send_single_post(guard, api):
    c = api.make_client()
    entered = threading.Event()
    release = threading.Event()

    def slow_clone(kwargs):
        entered.set()
        release.wait(timeout=5)
        v = SimpleNamespace(id="v_once", is_owner=True, description=kwargs["description"], created_at="2026-12-29T00:00:01Z")
        api.stored.append(v)
        return v

    api.clone_behavior = slow_clone
    results = []

    def run_one(_):
        try:
            return guard.clone(c, clip=b"RIFF", name="Concurrent", language="en").voice_id
        except InFlightError:
            return "IN_FLIGHT"

    with ThreadPoolExecutor(max_workers=8) as pool:
        futs = [pool.submit(run_one, i) for i in range(8)]
        assert entered.wait(timeout=5)
        time.sleep(0.05)
        release.set()
        results = [f.result() for f in futs]

    assert api.clone_calls == 1
    assert results.count("v_once") >= 1
    assert all(r in ("v_once", "IN_FLIGHT") for r in results)


def test_expired_pending_lease_triggers_reconcile_instead_of_in_flight(tmp_path, api):
    g = VoiceSyncGuard(tmp_path / "lease.db", lease_seconds=0.01)
    c = api.make_client()
    # Simulate a crashed worker that left PENDING in DB after creating voice remotely
    intent_key = vso._canonical_hash(
        {"op": "clone", "clip_sha256": vso.hashlib.sha256(b"RIFF").hexdigest(), "name": "Stale", "language": "en", "accent": None, "access": "private"}
    )
    tag = make_tag(intent_key)
    api.stored.append(SimpleNamespace(id="v_from_crashed_worker", is_owner=True, description=tag, created_at="2026-12-29T00:00:01Z"))
    with g._connect() as conn:
        conn.execute(
            "INSERT INTO voice_intents (intent_key, tag, op, name, status, voice_id, last_error, updated_at) "
            "VALUES (?, ?, 'clone', 'Stale', 'pending', NULL, NULL, ?)",
            (intent_key, tag, time.time() - 5.0),
        )
    res = g.clone(c, clip=b"RIFF", name="Stale", language="en")
    assert res.voice_id == "v_from_crashed_worker" and res.source == "reconciled" and api.clone_calls == 0


def test_status_cli_exit_codes(guard, api, tmp_path):
    def cli(path):
        r = subprocess.run([sys.executable, vso.__file__, "status", str(path)], capture_output=True, text=True)
        return r.returncode, r.stdout.strip()

    assert cli(tmp_path / "missing.db")[0] == 2
    assert cli(guard.db_path) == (0, "ready 0, unknown 0, pending 0, failed 0")

    c = api.make_client()
    guard.clone(c, clip=b"RIFF1", name="Ok", language="en")
    assert cli(guard.db_path) == (0, "ready 1, unknown 0, pending 0, failed 0")

    api.clone_behavior = lambda _kw: (_ for _ in ()).throw(FakeHTTPError(502, "502"))
    with pytest.raises(UnknownOutcomeError):
        guard.clone(c, clip=b"RIFF2", name="Bad", language="en")
    assert cli(guard.db_path) == (1, "ready 1, unknown 1, pending 0, failed 0")
