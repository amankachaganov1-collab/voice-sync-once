"""Provision Cartesia cloned and localized voices at most once, even across 502s and timeouts.

    guard = VoiceSyncGuard("/data/voices.db")
    res = guard.clone(client, clip=clip_bytes, name="Support EN", language="en")
    res = guard.localize(client, voice_id=res.voice_id, name="Support ES", accent="mexican", language="es")

    python voice_sync_once.py status /data/voices.db   # exit 1 when any voice is in UNKNOWN/PENDING

Standard library only. Works with the official `cartesia` Python SDK (tested on 5.8.0) or any client
exposing `with_options(max_retries=0)` and `.voices.{clone, localize, list, delete}`.
"""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import json
import re
import sqlite3
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

MAX_CLIP_BYTES = 16 * 1024 * 1024  # Documented Cartesia Instant Voice Clone limit (16 MB)
TAG_RE = re.compile(r"\[vkey:([0-9a-f]{16})\]")
DETERMINISTIC_CLIENT_ERRORS = frozenset({400, 401, 403, 404, 413, 415, 422})
TRANSPORT_OPTIONS = frozenset({"timeout", "extra_headers", "extra_query"})  # do not change which voice is made

READY, PENDING, UNKNOWN, FAILED = "ready", "pending", "unknown", "failed"


class VoiceSyncError(RuntimeError):
    """Base error for voice provisioning failures."""


class UnknownOutcomeError(VoiceSyncError):
    """The server may have created the voice, and reconciliation could not confirm whether it exists."""


class InFlightError(VoiceSyncError):
    """Another worker currently holds an active lease to provision this exact voice."""


@dataclass(frozen=True)
class SyncResult:
    voice_id: str
    intent_key: str
    tag: str
    source: str  # "created" | "cached" | "reconciled"
    orphans_found: tuple[str, ...] = ()
    orphans_pruned: tuple[str, ...] = ()


@dataclass(frozen=True)
class ReconcileReport:
    intent_key: str
    tag: str
    status: str  # READY | UNKNOWN | "not_found"
    voice_id: str | None = None
    orphans_found: tuple[str, ...] = ()
    orphans_pruned: tuple[str, ...] = ()


def _canonical_hash(payload: dict[str, Any]) -> str:
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=str).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def _voice_options(extra: dict[str, Any]) -> dict[str, Any]:
    """Extra keyword arguments that describe the voice, so they belong in its fingerprint."""
    options = {k: v for k, v in extra.items() if k not in TRANSPORT_OPTIONS}
    return {"extra": options} if options else {}


def make_tag(intent_key: str) -> str:
    return f"[vkey:{intent_key[:16]}]"


def stamp_description(description: str | None, tag: str) -> str:
    base = (description or "").strip()
    existing = TAG_RE.findall(base)
    expected_hex = tag[6:-1]
    if existing and any(h != expected_hex for h in existing):
        raise ValueError("description already contains a conflicting vkey tag")
    if tag in base:
        return base
    return f"{base} {tag}".strip() if base else tag


def _read_clip_bytes(clip: bytes | bytearray | Path | str) -> tuple[str, bytes]:
    if isinstance(clip, (str, Path)):
        path = Path(clip)
        if not path.is_file():
            raise ValueError(f"clip file does not exist: {path}")
        size = path.stat().st_size
        if size == 0:
            raise ValueError("clip audio is empty")
        if size > MAX_CLIP_BYTES:
            raise ValueError(f"clip exceeds {MAX_CLIP_BYTES} byte limit ({size} bytes)")
        return path.name, path.read_bytes()
    if isinstance(clip, (bytes, bytearray)):
        data = bytes(clip)
        if not data:
            raise ValueError("clip audio is empty")
        if len(data) > MAX_CLIP_BYTES:
            raise ValueError(f"clip exceeds {MAX_CLIP_BYTES} byte limit ({len(data)} bytes)")
        return "clip.wav", data
    raise TypeError("clip must be bytes, bytearray, str, or Path")


def _status_code(exc: BaseException) -> int | None:
    code = getattr(exc, "status_code", None)
    if isinstance(code, int):
        return code
    resp = getattr(exc, "response", None)
    rc = getattr(resp, "status_code", None)
    return rc if isinstance(rc, int) else None


def _is_deterministic_rejection(exc: BaseException) -> bool:
    code = _status_code(exc)
    return code in DETERMINISTIC_CLIENT_ERRORS


def _no_retry_client(client: Any) -> Any:
    with_options = getattr(client, "with_options", None)
    if callable(with_options):
        return with_options(max_retries=0)
    return client


def _voice_sort_key(voice: Any) -> tuple[str, str]:
    created = getattr(voice, "created_at", None)
    created_s = created.isoformat() if hasattr(created, "isoformat") else str(created or "")
    return (created_s, str(getattr(voice, "id", "")))


class VoiceSyncGuard:
    def __init__(self, db_path: str | Path, *, lease_seconds: float = 120.0, settle_seconds: float = 120.0) -> None:
        """lease_seconds: how long a claim blocks other workers. Keep it above your client timeout.
        settle_seconds: how long after a lost reply an empty voice list is not yet proof that no voice was made.
        """
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.lease_seconds = float(lease_seconds)
        self.settle_seconds = float(settle_seconds)
        self._init_db()

    @contextlib.contextmanager
    def _connect(self):
        conn = sqlite3.connect(self.db_path, timeout=30.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA busy_timeout=30000")
        try:
            yield conn
        finally:
            conn.close()

    def _init_db(self) -> None:
        with self._connect() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS voice_intents (
                    intent_key TEXT PRIMARY KEY,
                    tag TEXT NOT NULL UNIQUE,
                    op TEXT NOT NULL,
                    name TEXT NOT NULL,
                    status TEXT NOT NULL CHECK (status IN ('ready', 'pending', 'unknown', 'failed')),
                    voice_id TEXT,
                    last_error TEXT,
                    updated_at REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS voice_events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    intent_key TEXT NOT NULL,
                    event TEXT NOT NULL,
                    detail TEXT NOT NULL DEFAULT '',
                    created_at REAL NOT NULL
                );
                """
            )

    def _record_event(self, conn: sqlite3.Connection, intent_key: str, event: str, detail: str = "") -> None:
        conn.execute(
            "INSERT INTO voice_events (intent_key, event, detail, created_at) VALUES (?, ?, ?, ?)",
            (intent_key, event, detail, time.time()),
        )

    def events(self, intent_key: str | None = None) -> list[dict[str, Any]]:
        with self._connect() as conn:
            if intent_key is None:
                rows = conn.execute("SELECT intent_key, event, detail, created_at FROM voice_events ORDER BY id").fetchall()
            else:
                rows = conn.execute(
                    "SELECT intent_key, event, detail, created_at FROM voice_events WHERE intent_key = ? ORDER BY id",
                    (intent_key,),
                ).fetchall()
            return [dict(r) for r in rows]

    def summary(self) -> dict[str, int]:
        counts = {READY: 0, UNKNOWN: 0, PENDING: 0, FAILED: 0}
        with self._connect() as conn:
            for row in conn.execute("SELECT status, COUNT(*) AS c FROM voice_intents GROUP BY status"):
                counts[row["status"]] = int(row["c"])
        return counts

    def clone(
        self,
        client: Any,
        *,
        clip: bytes | bytearray | Path | str,
        name: str,
        language: str,
        description: str | None = None,
        accent: str | None = None,
        access: str = "private",
        prune_orphans: bool = False,
        **extra: Any,
    ) -> SyncResult:
        if not name or not name.strip():
            raise ValueError("name must be non-empty")
        if not language or not language.strip():
            raise ValueError("language must be non-empty")
        filename, clip_bytes = _read_clip_bytes(clip)
        clip_sha256 = hashlib.sha256(clip_bytes).hexdigest()
        intent_key = _canonical_hash(
            {
                "op": "clone",
                "clip_sha256": clip_sha256,
                "name": name.strip(),
                "language": language.strip(),
                "accent": accent,
                "access": access,
                **_voice_options(extra),
            }
        )
        tag = make_tag(intent_key)
        tagged_desc = stamp_description(description, tag)

        def call_api(strict_client: Any) -> Any:
            kwargs: dict[str, Any] = {
                "clip": (filename, clip_bytes, "application/octet-stream"),
                "name": name.strip(),
                "language": language.strip(),
                "description": tagged_desc,
                "access": access,
                **extra,
            }
            if accent is not None:
                kwargs["accent"] = accent
            return strict_client.voices.clone(**kwargs)

        return self._provision(
            client,
            intent_key=intent_key,
            tag=tag,
            op="clone",
            name=name.strip(),
            call_api=call_api,
            prune_orphans=prune_orphans,
        )

    def localize(
        self,
        client: Any,
        *,
        voice_id: str,
        name: str,
        accent: str,
        language: str | None = None,
        dialect: str | None = None,
        description: str | None = None,
        original_speaker_gender: str | None = None,
        prune_orphans: bool = False,
        **extra: Any,
    ) -> SyncResult:
        if not voice_id or not voice_id.strip():
            raise ValueError("voice_id must be non-empty")
        if not name or not name.strip():
            raise ValueError("name must be non-empty")
        if not accent or not accent.strip():
            raise ValueError("accent must be non-empty")
        intent_key = _canonical_hash(
            {
                "op": "localize",
                "source_voice_id": voice_id.strip(),
                "name": name.strip(),
                "accent": accent.strip(),
                "language": language,
                "dialect": dialect,
                "original_speaker_gender": original_speaker_gender,
                **_voice_options(extra),
            }
        )
        tag = make_tag(intent_key)
        tagged_desc = stamp_description(description, tag)

        def call_api(strict_client: Any) -> Any:
            kwargs: dict[str, Any] = {
                "voice_id": voice_id.strip(),
                "name": name.strip(),
                "accent": accent.strip(),
                "description": tagged_desc,
                **extra,
            }
            if language is not None:
                kwargs["language"] = language
            if dialect is not None:
                kwargs["dialect"] = dialect
            if original_speaker_gender is not None:
                kwargs["original_speaker_gender"] = original_speaker_gender
            return strict_client.voices.localize(**kwargs)

        return self._provision(
            client,
            intent_key=intent_key,
            tag=tag,
            op="localize",
            name=name.strip(),
            call_api=call_api,
            prune_orphans=prune_orphans,
        )

    def reconcile(self, client: Any, intent_key: str, *, prune_orphans: bool = False) -> ReconcileReport:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT intent_key, tag, status, voice_id FROM voice_intents WHERE intent_key = ?",
                (intent_key,),
            ).fetchone()
            if row is None:
                raise KeyError(f"unknown intent_key: {intent_key}")
            tag = row["tag"]

        matches = self._find_remote_matches(client, tag)
        if not matches:
            return ReconcileReport(intent_key=intent_key, tag=tag, status="not_found")

        ordered = sorted(matches, key=_voice_sort_key)
        canonical_id = str(ordered[0].id)
        orphan_ids = tuple(str(v.id) for v in ordered[1:])
        pruned: list[str] = []
        if prune_orphans and orphan_ids:
            strict = _no_retry_client(client)
            for oid in orphan_ids:
                strict.voices.delete(oid)
                pruned.append(oid)

        now = time.time()
        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                "UPDATE voice_intents SET status = ?, voice_id = ?, last_error = NULL, updated_at = ? WHERE intent_key = ?",
                (READY, canonical_id, now, intent_key),
            )
            self._record_event(
                conn,
                intent_key,
                "reconciled",
                json.dumps({"voice_id": canonical_id, "orphans": list(orphan_ids), "pruned": pruned}),
            )
            conn.execute("COMMIT")

        return ReconcileReport(
            intent_key=intent_key,
            tag=tag,
            status=READY,
            voice_id=canonical_id,
            orphans_found=orphan_ids,
            orphans_pruned=tuple(pruned),
        )

    def _find_remote_matches(self, client: Any, tag: str) -> list[Any]:
        strict = _no_retry_client(client)
        page = strict.voices.list(is_owner=True, q=tag, limit=100)
        matches = []
        for voice in page:
            if not getattr(voice, "is_owner", False):
                continue
            desc = getattr(voice, "description", "") or ""
            if tag in desc:
                matches.append(voice)
        return matches

    def _provision(
        self,
        client: Any,
        *,
        intent_key: str,
        tag: str,
        op: str,
        name: str,
        call_api: Any,
        prune_orphans: bool,
    ) -> SyncResult:
        now = time.time()
        action: str
        cached_voice_id: str | None = None
        lost_at = 0.0  # when the last POST was given up on

        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT status, voice_id, updated_at FROM voice_intents WHERE intent_key = ?",
                (intent_key,),
            ).fetchone()
            if row is None:
                conn.execute(
                    "INSERT INTO voice_intents (intent_key, tag, op, name, status, voice_id, last_error, updated_at) "
                    "VALUES (?, ?, ?, ?, ?, NULL, NULL, ?)",
                    (intent_key, tag, op, name, PENDING, now),
                )
                self._record_event(conn, intent_key, "started", op)
                conn.execute("COMMIT")
                action = "create"
            elif row["status"] == READY and row["voice_id"]:
                cached_voice_id = str(row["voice_id"])
                conn.execute("COMMIT")
                action = "cached"
            elif row["status"] == FAILED:
                conn.execute(
                    "UPDATE voice_intents SET status = ?, last_error = NULL, updated_at = ? WHERE intent_key = ?",
                    (PENDING, now, intent_key),
                )
                self._record_event(conn, intent_key, "retried_after_4xx", op)
                conn.execute("COMMIT")
                action = "create"
            elif row["status"] == PENDING and (now - float(row["updated_at"])) < self.lease_seconds:
                conn.execute("COMMIT")
                raise InFlightError(f"voice intent {intent_key[:16]} is already in flight")
            else:
                # UNKNOWN or expired PENDING lease: must reconcile against Cartesia before any retry.
                # updated_at stays as it is: it is the clock for settle_seconds, and asking again must not restart it.
                lost_at = float(row["updated_at"])
                conn.execute(
                    "UPDATE voice_intents SET status = ? WHERE intent_key = ?",
                    (UNKNOWN, intent_key),
                )
                self._record_event(conn, intent_key, "reconcile_required", row["status"])
                conn.execute("COMMIT")
                action = "reconcile"

        if action == "cached":
            assert cached_voice_id is not None
            return SyncResult(voice_id=cached_voice_id, intent_key=intent_key, tag=tag, source="cached")

        if action == "reconcile":
            try:
                rep = self.reconcile(client, intent_key, prune_orphans=prune_orphans)
            except Exception as exc:
                raise UnknownOutcomeError(f"reconcile failed for {tag}; refusing blind retry: {exc}") from exc
            if rep.status == READY and rep.voice_id:
                return SyncResult(
                    voice_id=rep.voice_id,
                    intent_key=intent_key,
                    tag=tag,
                    source="reconciled",
                    orphans_found=rep.orphans_found,
                    orphans_pruned=rep.orphans_pruned,
                )
            # No voice carries the tag. Right after a lost reply that proves nothing: the server may still be making it.
            waited = now - lost_at
            if waited < self.settle_seconds:
                raise UnknownOutcomeError(
                    f"no voice carries {tag} yet, but the last request was lost {waited:.0f}s ago and may still finish; "
                    f"call again in {self.settle_seconds - waited:.0f}s"
                )
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                row = conn.execute(
                    "SELECT status, voice_id, updated_at FROM voice_intents WHERE intent_key = ?",
                    (intent_key,),
                ).fetchone()
                if row is not None and row["status"] == READY and row["voice_id"]:
                    conn.execute("COMMIT")
                    return SyncResult(voice_id=str(row["voice_id"]), intent_key=intent_key, tag=tag, source="cached")
                # The empty list is only valid for the attempt we looked at. If anything moved since, it is stale.
                if row is None or row["status"] != UNKNOWN or float(row["updated_at"]) != lost_at:
                    conn.execute("COMMIT")
                    raise InFlightError(f"voice intent {intent_key[:16]} was taken over by another worker")
                conn.execute(
                    "UPDATE voice_intents SET status = ?, updated_at = ? WHERE intent_key = ?",
                    (PENDING, time.time(), intent_key),
                )
                self._record_event(conn, intent_key, "reconciled_absent_retrying", tag)
                conn.execute("COMMIT")

        strict = _no_retry_client(client)
        try:
            voice = call_api(strict)
        except Exception as exc:
            err_text = f"{type(exc).__name__}: {exc}"
            if _is_deterministic_rejection(exc):
                with self._connect() as conn:
                    conn.execute("BEGIN IMMEDIATE")
                    conn.execute(
                        "UPDATE voice_intents SET status = ?, last_error = ?, updated_at = ? WHERE intent_key = ?",
                        (FAILED, err_text, time.time(), intent_key),
                    )
                    self._record_event(conn, intent_key, "failed_4xx", err_text)
                    conn.execute("COMMIT")
                raise
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    "UPDATE voice_intents SET status = ?, last_error = ?, updated_at = ? WHERE intent_key = ?",
                    (UNKNOWN, err_text, time.time(), intent_key),
                )
                self._record_event(conn, intent_key, "unknown_outcome", err_text)
                conn.execute("COMMIT")
            raise UnknownOutcomeError(f"{op} outcome unknown for {tag} ({err_text}); reconcile before retrying") from exc

        created_id = str(getattr(voice, "id", "") or "")
        if not created_id:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    "UPDATE voice_intents SET status = ?, last_error = ?, updated_at = ? WHERE intent_key = ?",
                    (UNKNOWN, "response missing voice id", time.time(), intent_key),
                )
                self._record_event(conn, intent_key, "unknown_outcome", "response missing voice id")
                conn.execute("COMMIT")
            raise UnknownOutcomeError(f"{op} response missing voice id for {tag}")

        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                "UPDATE voice_intents SET status = ?, voice_id = ?, last_error = NULL, updated_at = ? WHERE intent_key = ?",
                (READY, created_id, time.time(), intent_key),
            )
            self._record_event(conn, intent_key, "created", created_id)
            conn.execute("COMMIT")

        return SyncResult(voice_id=created_id, intent_key=intent_key, tag=tag, source="created")


def main() -> int:
    ap = argparse.ArgumentParser(description="Check whether any Cartesia voice provisioning intent needs reconciliation.")
    ap.add_argument("command", choices=["status"])
    ap.add_argument("db_path", type=Path)
    args = ap.parse_args()
    if not args.db_path.is_file():
        print(f"no ledger at {args.db_path}")
        return 2
    guard = VoiceSyncGuard(args.db_path)
    counts = guard.summary()
    print(f"ready {counts[READY]}, unknown {counts[UNKNOWN]}, pending {counts[PENDING]}, failed {counts[FAILED]}")
    return 1 if (counts[UNKNOWN] > 0 or counts[PENDING] > 0) else 0


if __name__ == "__main__":
    sys.exit(main())
