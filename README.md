# voice-sync-once

A voice pipeline calls `client.voices.clone()` or `client.voices.localize()`. The voice is created on the server, then a
502 or client timeout drops the reply. `cartesia` 5.8.0 retries up to twice on its own with no idempotency key. Each lost
reply leaves one more voice behind: up to three voices for one call, two of them with IDs the caller never receives.

```
python demo_cartesia.py
```

```
cartesia 5.8.0, local stand-in Voices API

SDK alone, 502 after create      3 POSTs, 3 voices created, 2 orphans leaked (returned voice_0003)
SDK alone, timeout after create  3 POSTs, 3 voices created, 2 orphans leaked (returned voice_0003)
SDK + voice-sync-once (clone)    1 POST, 1 voice created, 0 orphans (reconciled voice_0001)
SDK + voice-sync-once (localize) 1 POST, 1 voice created, 0 orphans (reconciled voice_0001)
SDK + voice-sync-once (slow)     1 POST, 1 voice created, 0 orphans (asked twice too early: refused, refused; then reconciled voice_0001)
8 concurrent workers             1 POST, 1 voice created, 0 orphans
```

The first two rows lose the reply twice in a row. In the `slow` row the voice appears only after the client has given up.

The client in the demo is the real `cartesia` 5.8.0 package. The Voices API server is a local stand-in on `127.0.0.1` and
the audio bytes are synthetic.

## Why

Two public facts combine here:

1. **Voice Cloning latency and regional API incidents happen.** Cartesia's status page documents:
   - [23 October 2026](https://status.cartesia.ai/incidents/01M5MQP4GFAKRZC6DAQ9PXXY9T): Elevated latency for instant voice
     cloning (64 minutes).
   - [7–8 October 2026](https://status.cartesia.ai/incidents/01M4CAGW6BB52AVXQXAK4Q7ECF): Degraded API performance in US
     regions affecting Voice Cloning, TTS, and STT.
2. **The Python SDK retries `POST /voices/clone` and `POST /voices/localize` without an idempotency header.**
   - `src/cartesia/_constants.py`: `DEFAULT_MAX_RETRIES = 2` (3 total attempts).
   - `src/cartesia/_base_client.py`: `self._idempotency_header = None`; `_should_retry()` retries 408, 409, 429, `>=500`,
     timeouts, and connection drops automatically.
   - `src/cartesia/resources/voices.py`: `clone()` and `localize()` create new voice resources and accept no idempotency key.

When a reply is lost after the voice is created, the SDK retries silently and returns only the last voice ID. The earlier
voices stay orphaned in the organization's library, consuming voice slots and cluttering `GET /voices`.

## Use

```python
from cartesia import Cartesia
from voice_sync_once import VoiceSyncGuard

client = Cartesia()
guard = VoiceSyncGuard("/data/voices.db")

cloned = guard.clone(
    client,
    clip=open("speaker.wav", "rb").read(),
    name="Support EN",
    language="en",
    description="Main support voice",
)

localized = guard.localize(
    client,
    voice_id=cloned.voice_id,
    name="Support ES",
    accent="mexican",
    language="es",
)
```

If a `502` or timeout leaves the outcome unknown, `VoiceSyncGuard` marks the intent `unknown` in SQLite (WAL), refuses blind
retries, and on the next call reconciles against `client.voices.list(is_owner=True, q=tag)` using a deterministic content
fingerprint `[vkey:<16-hex>]` stored in `description`:

- **1 matching voice found** → adopts its real `voice_id` without sending another `POST`.
- **>1 matching voices found** → keeps the oldest canonical voice and reports the orphan IDs (only deletes them when
  `prune_orphans=True` is explicitly passed).
- **0 matching voices found** less than `settle_seconds` (default 120) after the reply was lost → refuses with
  `UnknownOutcomeError`. A slow server may still be making the voice, so an empty list proves nothing yet.
- **0 matching voices found** after that time → runs one fresh `POST`.
- **`list()` itself fails** → fails closed with `UnknownOutcomeError`; never sends a blind retry.

Health check for cron or CI:

```
python voice_sync_once.py status /data/voices.db
```

Exits `0` when no intents are `unknown` or `pending`, `1` when reconciliation is needed, `2` if the database file is missing.

## What it promises

1. **Zero hidden SDK retries** on `clone` and `localize` (`client.with_options(max_retries=0)`).
2. **Pre-flight clip checks** enforce the documented 16 MB Instant Voice Clone limit and non-empty inputs before network or DB writes.
3. **Deterministic content fingerprinting** ties each intent to the exact clip SHA-256 + voice parameters. `description` is not part
   of it: the same clip with a new description returns the voice you already have.
4. **Fail-closed reconciliation** filters strictly by `is_owner=True` and exact `[vkey:...]` tag match (never trusts fuzzy search alone).
5. **Concurrent worker safety** serializes parallel callers via SQLite `BEGIN IMMEDIATE` so 8 workers send 1 `POST`. The others get the
   finished voice or `InFlightError`.
6. **No silent deletion** of duplicate voices unless the caller opts in with `prune_orphans=True`.

## Limits

- `settle_seconds` is a waiting time, not proof. If Cartesia finishes a request later than that, a second voice is still
  possible. Keep `lease_seconds` above your client timeout (the SDK default is 60 seconds).
- A voice deleted on Cartesia by hand is still returned from the local database.
- Uses `description` to carry the `[vkey:<16-hex>]` tag because the API has no dedicated idempotency header. If another tool
  overwrites or strips `description` on Cartesia, reconciliation will not find the voice.
- The real server-side fix is an `Idempotency-Key` header enabled in Cartesia's Stainless config and enforced on
  `POST /voices/clone` and `POST /voices/localize`. This library is a client-side guard until that exists.
- Tested against the real `cartesia` 5.8.0 SDK using a local HTTP stand-in server. I have not run it against live Cartesia
  production APIs.

## Tests

```
pip install pytest cartesia==5.8.0
python -m pytest
python break_it.py
```

28 unit tests + 5 tests with the real SDK against the stand-in server (`33 passed`). `break_it.py` breaks
`voice_sync_once.py` in 38 ways, one at a time, and checks whether the tests notice (`38 breaks, 0 missed`).

## Fixed on 30 December 2026

The first version trusted an empty voice list at once. With a slow server, a caller who asked again straight away got a
second voice: the very thing this library is meant to stop. All 28 tests were green, because none of them had a voice that
appears late. The same review found that two workers could act on an outdated empty list, and that extra options such as
`tagline` were left out of the fingerprint. Each case now has a test.

Python 3.11+, `voice_sync_once.py` uses only the standard library. Not affiliated with Cartesia. Built with an AI coding
agent. MIT license.
