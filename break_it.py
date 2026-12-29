"""Break voice_sync_once.py one line at a time and check whether the tests catch every break."""

from __future__ import annotations

import shutil
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

SRC = Path(__file__).parent
TARGET = "voice_sync_once.py"

MUTANTS = {
    "empty bytes clip allowed": ('if not data:\n            raise ValueError("clip audio is empty")', 'if False:\n            raise ValueError("clip audio is empty")'),
    "oversized bytes clip allowed": ('if len(data) > MAX_CLIP_BYTES:\n            raise ValueError(f"clip exceeds {MAX_CLIP_BYTES} byte limit ({len(data)} bytes)")', 'if False:\n            raise ValueError(f"clip exceeds {MAX_CLIP_BYTES} byte limit ({len(data)} bytes)")'),
    "empty file clip allowed": ('if size == 0:\n            raise ValueError("clip audio is empty")', 'if False:\n            raise ValueError("clip audio is empty")'),
    "missing file not checked": ('if not path.is_file():\n            raise ValueError(f"clip file does not exist: {path}")', 'if False:\n            raise ValueError(f"clip file does not exist: {path}")'),
    "blank clone name allowed": ('if not name or not name.strip():\n            raise ValueError("name must be non-empty")\n        if not language', 'if False:\n            raise ValueError("name must be non-empty")\n        if not language'),
    "blank clone language allowed": ('if not language or not language.strip():\n            raise ValueError("language must be non-empty")', 'if False:\n            raise ValueError("language must be non-empty")'),
    "blank localize voice_id allowed": ('if not voice_id or not voice_id.strip():\n            raise ValueError("voice_id must be non-empty")', 'if False:\n            raise ValueError("voice_id must be non-empty")'),
    "blank localize accent allowed": ('if not accent or not accent.strip():\n            raise ValueError("accent must be non-empty")', 'if False:\n            raise ValueError("accent must be non-empty")'),
    "conflicting vkey tag ignored": ('if existing and any(h != expected_hex for h in existing):\n        raise ValueError("description already contains a conflicting vkey tag")', 'if False:\n        raise ValueError("description already contains a conflicting vkey tag")'),
    "vkey tag duplicated in description": ('if tag in base:\n        return base', 'if False:\n        return base'),
    "vkey tag omitted from description": ('return f"{base} {tag}".strip() if base else tag', 'return base'),
    "clip bytes ignored in fingerprint": ('"clip_sha256": clip_sha256,', '"clip_sha256": "constant",'),
    "accent ignored in clone fingerprint": ('"accent": accent,\n                "access": access,', '"accent": None,\n                "access": access,'),
    "sdk retries left enabled": ('return with_options(max_retries=0)', 'return client'),
    "cached ready voice triggers network call": ('elif row["status"] == READY and row["voice_id"]:', 'elif False and row["voice_id"]:'),
    "4xx treated as unknown": ('return code in DETERMINISTIC_CLIENT_ERRORS', 'return False'),
    "502 treated as deterministic 4xx": ('DETERMINISTIC_CLIENT_ERRORS = frozenset({400, 401, 403, 404, 413, 415, 422})', 'DETERMINISTIC_CLIENT_ERRORS = frozenset({400, 401, 403, 404, 413, 415, 422, 502})'),
    "429 treated as deterministic 4xx": ('DETERMINISTIC_CLIENT_ERRORS = frozenset({400, 401, 403, 404, 413, 415, 422})', 'DETERMINISTIC_CLIENT_ERRORS = frozenset({400, 401, 403, 404, 413, 415, 422, 429})'),
    "408 treated as deterministic 4xx": ('DETERMINISTIC_CLIENT_ERRORS = frozenset({400, 401, 403, 404, 413, 415, 422})', 'DETERMINISTIC_CLIENT_ERRORS = frozenset({400, 401, 403, 404, 413, 415, 422, 408})'),
    "in-flight worker not blocked": ('elif row["status"] == PENDING and (now - float(row["updated_at"])) < self.lease_seconds:', 'elif False:'),
    "expired pending lease never expires": ('(now - float(row["updated_at"])) < self.lease_seconds:', 'True:'),
    "reconcile adopts non-owner voices": ('if not getattr(voice, "is_owner", False):\n                continue', 'if False:\n                continue'),
    "reconcile accepts fuzzy match without tag": ('if tag in desc:\n                matches.append(voice)', 'if True:\n                matches.append(voice)'),
    "reconcile picks newest instead of oldest": ('ordered = sorted(matches, key=_voice_sort_key)', 'ordered = sorted(matches, key=_voice_sort_key, reverse=True)'),
    "reconcile prunes orphans without opt-in": ('if prune_orphans and orphan_ids:', 'if orphan_ids:'),
    "reconcile never prunes orphans": ('if prune_orphans and orphan_ids:', 'if False and orphan_ids:'),
    "failed reconcile falls through to blind POST": ('raise UnknownOutcomeError(f"reconcile failed for {tag}; refusing blind retry: {exc}") from exc', 'rep = ReconcileReport(intent_key=intent_key, tag=tag, status="not_found")'),
    "unknown error does not persist UNKNOWN status": ('(UNKNOWN, err_text, time.time(), intent_key),\n                )\n                self._record_event(conn, intent_key, "unknown_outcome", err_text)', '(FAILED, err_text, time.time(), intent_key),\n                )\n                self._record_event(conn, intent_key, "unknown_outcome", err_text)'),
    "missing voice id accepted": ('if not created_id:\n            with self._connect() as conn:', 'if False:\n            with self._connect() as conn:'),
    "empty list trusted right after a lost reply": ('if waited < self.settle_seconds:', 'if False:'),
    "empty list never trusted": ('if waited < self.settle_seconds:', 'if True:'),
    "asking again restarts the settle clock": ('"UPDATE voice_intents SET status = ? WHERE intent_key = ?",\n                    (UNKNOWN, intent_key),', '"UPDATE voice_intents SET status = ?, updated_at = ? WHERE intent_key = ?",\n                    (UNKNOWN, now, intent_key),'),
    "stale empty list still posts": (' or float(row["updated_at"]) != lost_at:', ':'),
    "extra clone options ignored": ('"access": access,\n                **_voice_options(extra),', '"access": access,'),
    "extra localize options ignored": ('"original_speaker_gender": original_speaker_gender,\n                **_voice_options(extra),', '"original_speaker_gender": original_speaker_gender,'),
    "timeout option changes the fingerprint": ('if k not in TRANSPORT_OPTIONS}', '}'),
    "status cli ignores missing db": ('if not args.db_path.is_file():\n        print(f"no ledger at {args.db_path}")\n        return 2', 'if False:\n        print(f"no ledger at {args.db_path}")\n        return 2'),
    "status cli never alarms on unknown": ('return 1 if (counts[UNKNOWN] > 0 or counts[PENDING] > 0) else 0', 'return 0'),
}


def run_one(item: tuple[str, tuple[str, str] | None]) -> tuple[str, int, str]:
    name, change = item
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
        work = Path(tmp) / "repo"
        shutil.copytree(SRC, work, ignore=shutil.ignore_patterns("__pycache__", ".github", ".pytest_cache", ".git"))
        if change is not None:
            old, new = change
            text = (work / TARGET).read_text(encoding="utf-8")
            assert text.count(old) == 1, f"{name}: expected 1 match, got {text.count(old)}"
            (work / TARGET).write_text(text.replace(old, new), encoding="utf-8")
        done = subprocess.run(
            [sys.executable, "-B", "-m", "pytest", "-q", "-x", "-p", "no:cacheprovider", "test_voice_sync_once.py"],
            cwd=work,
            capture_output=True,
            text=True,
            timeout=60,
        )
        lines = done.stdout.strip().splitlines() or [done.stderr.strip()[-200:]]
        return name, done.returncode, lines[-1]


if __name__ == "__main__":
    missed = []
    with ThreadPoolExecutor(max_workers=8) as pool:
        for name, code, last in pool.map(run_one, [("ORIGINAL", None), *MUTANTS.items()]):
            ok = (code == 0) == (name == "ORIGINAL")
            if not ok:
                missed.append(name)
            print(f"{'ok    ' if ok else 'MISSED'} {name}: {last}")
    print(f"{len(MUTANTS)} breaks, {len(missed)} missed")
    sys.exit(1 if missed else 0)
