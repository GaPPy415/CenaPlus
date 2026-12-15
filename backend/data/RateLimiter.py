"""Token-aware rate limiter shared by Gemini pipeline stages."""

import asyncio
import atexit
import json
import os
import re
import time
from collections import deque
from pathlib import Path
from typing import Callable, Optional, Tuple

WINDOW_SECONDS = 60
TEXT_MODEL_RPM_LIMIT = int(os.getenv("GEMINI_RPM_LIMIT", "3900"))
TEXT_MODEL_TPM_LIMIT = int(os.getenv("GEMINI_TPM_LIMIT", "3900000"))
TEXT_MODEL_SCOPE = "gemini-text"

_RETRYABLE_CODES = {429, 500, 502, 503, 504}
_RETRYABLE_STATUSES = {
    "RESOURCE_EXHAUSTED",
    "UNAVAILABLE",
    "INTERNAL",
    "DEADLINE_EXCEEDED",
}
_STATE_DIR = Path(__file__).resolve().parent / "logs" / "rate-limiter"
_PERSIST_INTERVAL = 1.0
_instances: dict = {}


def get_rate_limiter(
    rpm_limit: int = 3900,
    tpm_limit: int = 3_800_000,
    scope: Optional[str] = None,
    state_file: Optional[Path] = None,
) -> "RateLimiter":
    scope = scope or f"{rpm_limit}-{tpm_limit}"
    key = (scope, rpm_limit, tpm_limit)
    if key not in _instances:
        _instances[key] = RateLimiter(
            rpm_limit=rpm_limit, tpm_limit=tpm_limit, scope=scope, state_file=state_file
        )
    return _instances[key]


class RateLimiter:
    def __init__(
        self,
        rpm_limit: int = 3900,
        tpm_limit: int = 3800000,
        scope: Optional[str] = None,
        state_file: Optional[Path] = None,
    ):
        self.rpm_limit, self.tpm_limit = rpm_limit, tpm_limit
        self.scope = scope or f"{rpm_limit}-{tpm_limit}"
        self.request_times = deque()
        self.token_times = deque()
        self.lock = asyncio.Lock()
        self.total_requests = 0
        self.total_tokens = 0
        self.state_file = (
            Path(state_file) if state_file else _STATE_DIR / f"{self.scope}.json"
        )
        self._last_persist = 0.0
        self._load_state()
        atexit.register(self.flush)

    def _load_state(self) -> None:
        try:
            payload = json.loads(self.state_file.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return
        cutoff = time.time() - WINDOW_SECONDS
        requests = [float(t) for t in payload.get("requests", []) if float(t) > cutoff]
        self.request_times.extend(requests)
        self.token_times.extend(
            (float(s), int(c))
            for s, c in payload.get("tokens", [])
            if float(s) > cutoff
        )
        if requests:
            print(
                f"[rate-limiter] '{self.scope}': resumed {len(requests)} requests from the previous {WINDOW_SECONDS}s window"
            )

    def _persist(self, force: bool = False) -> None:
        now = time.time()
        if not force and now - self._last_persist < _PERSIST_INTERVAL:
            return
        self._last_persist = now
        self._clean_old_entries()
        payload = {
            "scope": self.scope,
            "rpm_limit": self.rpm_limit,
            "tpm_limit": self.tpm_limit,
            "saved_at": now,
            "requests": list(self.request_times),
            "tokens": [[s, c] for s, c in self.token_times],
        }
        tmp = self.state_file.with_suffix(f".{os.getpid()}.tmp")
        try:
            self.state_file.parent.mkdir(parents=True, exist_ok=True)
            tmp.write_text(json.dumps(payload), encoding="utf-8")
            os.replace(tmp, self.state_file)
        except OSError as exc:
            print(
                f"[rate-limiter] WARNING: could not persist state to {self.state_file}: {exc}"
            )

    def flush(self) -> None:
        self._persist(force=True)

    def apply_quota_hint(self, kind: str, value: int) -> None:
        if value <= 0:
            return
        if kind == "tokens" and value < self.tpm_limit:
            print(
                f"[rate-limiter] '{self.scope}' TPM budget {self.tpm_limit:,} -> {value:,} (server quota)"
            )
            self.tpm_limit = value
        elif kind == "requests" and value < self.rpm_limit:
            print(
                f"[rate-limiter] '{self.scope}' RPM budget {self.rpm_limit:,} -> {value:,} (server quota)"
            )
            self.rpm_limit = value

    def _clean_old_entries(self):
        cutoff = time.time() - WINDOW_SECONDS
        while self.request_times and self.request_times[0] < cutoff:
            self.request_times.popleft()
        while self.token_times and self.token_times[0][0] < cutoff:
            self.token_times.popleft()

    def _get_current_usage(self) -> Tuple[int, int]:
        self._clean_old_entries()
        return len(self.request_times), sum(tokens for _, tokens in self.token_times)

    async def acquire(self, estimated_tokens: int):
        async with self.lock:
            while True:
                rpm_used, tpm_used = self._get_current_usage()
                if (
                    rpm_used < self.rpm_limit
                    and tpm_used + estimated_tokens < self.tpm_limit
                ):
                    now = time.time()
                    self.request_times.append(now)
                    self.token_times.append((now, estimated_tokens))
                    self.total_requests += 1
                    self.total_tokens += estimated_tokens
                    self._persist()
                    return
                wait_time = 1.0
                if rpm_used >= self.rpm_limit and self.request_times:
                    wait_time = max(
                        wait_time,
                        WINDOW_SECONDS - (time.time() - self.request_times[0]) + 0.2,
                    )
                if tpm_used + estimated_tokens >= self.tpm_limit and self.token_times:
                    wait_time = max(
                        wait_time,
                        WINDOW_SECONDS - (time.time() - self.token_times[0][0]) + 0.2,
                    )
                print(
                    f"[rate-limiter] waiting: RPM {rpm_used}/{self.rpm_limit}, TPM {tpm_used:,}/{self.tpm_limit:,}. Waiting {wait_time:.1f}s..."
                )
                await asyncio.sleep(wait_time)

    def get_stats(self) -> dict:
        rpm_used, tpm_used = self._get_current_usage()
        return {
            "total_requests": self.total_requests,
            "total_tokens": self.total_tokens,
            "current_rpm": rpm_used,
            "current_tpm": tpm_used,
            "rpm_limit": self.rpm_limit,
            "tpm_limit": self.tpm_limit,
        }


def _error_payload(exc: BaseException) -> dict:
    details = getattr(exc, "details", None)
    if isinstance(details, dict):
        err = details.get("error")
        return err if isinstance(err, dict) else details
    response = getattr(exc, "response", None)
    if response is not None and hasattr(response, "json"):
        try:
            payload = response.json()
            if isinstance(payload, dict) and isinstance(payload.get("error"), dict):
                return payload["error"]
        except Exception:  # noqa: BLE001
            pass
    return {}


def is_retryable(exc: BaseException) -> bool:
    try:
        if int(getattr(exc, "code", None)) in _RETRYABLE_CODES:
            return True
    except (TypeError, ValueError):
        pass
    return str(getattr(exc, "status", "") or "").upper() in _RETRYABLE_STATUSES or any(
        t in str(exc).upper()
        for t in ("RESOURCE_EXHAUSTED", "UNAVAILABLE", "429", "503")
    )


def retry_after_seconds(exc: BaseException) -> Optional[float]:
    for entry in _error_payload(exc).get("details") or []:
        if (
            isinstance(entry, dict)
            and entry.get("retryDelay")
            and (m := re.match(r"([\d.]+)s", str(entry["retryDelay"])))
        ):
            return float(m.group(1))
    return (
        float(m.group(1))
        if (m := re.search(r"retry in ([\d.]+)s", str(exc), re.IGNORECASE))
        else None
    )


def quota_hint(exc: BaseException) -> Optional[Tuple[str, int]]:
    for entry in _error_payload(exc).get("details") or []:
        if not isinstance(entry, dict):
            continue
        for violation in entry.get("violations") or []:
            if not isinstance(violation, dict):
                continue
            metric = " ".join(
                str(violation.get(f, ""))
                for f in ("quotaId", "quotaMetric", "quotaDimensions")
            ).lower()
            if "minute" not in metric and "per_minute" not in metric:
                continue
            try:
                value = int(violation.get("quotaValue"))
            except (TypeError, ValueError):
                continue
            return ("tokens" if "token" in metric else "requests"), value
    return None


async def call_with_retries(
    request: Callable[[], "asyncio.Future"],
    *,
    rate_limiter: RateLimiter,
    estimated_tokens: int,
    attempts: int = 5,
    label: str = "gemini",
):
    for attempt in range(1, attempts + 1):
        await rate_limiter.acquire(estimated_tokens)
        try:
            return await request()
        except Exception as exc:  # noqa: BLE001
            if not is_retryable(exc) or attempt == attempts:
                raise
            if hint := quota_hint(exc):
                rate_limiter.apply_quota_hint(*hint)
            delay = retry_after_seconds(exc)
            if delay is None:
                delay = min(2**attempt, WINDOW_SECONDS)
            print(
                f"   [{label}] retry {attempt}/{attempts - 1} in {delay:.1f}s ({type(exc).__name__})"
            )
            await asyncio.sleep(delay)
