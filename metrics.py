"""Request records, SSE inspection, speed formulas, and live-event broadcast."""

import asyncio
import json
import logging
import os
import time
import uuid
from collections import deque
from dataclasses import dataclass
from datetime import datetime

log = logging.getLogger("uvicorn.error")

# Last 200 chat-completion records. Newest is on the right.
history: deque["Record"] = deque(maxlen=200)
# Latest progress snapshot per running request, keyed by id.
in_flight: dict[str, dict] = {}
# One bounded queue per open /events connection. broadcast() never awaits.
subscribers: set[asyncio.Queue] = set()


def broadcast(event: str, data: dict) -> None:
    """Push one SSE message. A full queue drops the event so a slow tab cannot stall a stream."""
    message = f"event: {event}\ndata: {json.dumps(data, separators=(',', ':'))}\n\n"
    for queue in list(subscribers):
        try:
            queue.put_nowait(message)
        except asyncio.QueueFull:
            pass


def note_start(rec: "Record") -> None:
    # in_flight also keeps model/stream/time so a page refresh can label the row.
    # The progress SSE event itself stays limited to the fields in the spec.
    in_flight[rec.id] = {
        "id": rec.id,
        "model": rec.model,
        "stream": rec.stream,
        "time": rec.time,
        "elapsed_ms": 0,
        "ttft_ms": None,
        "tokens_so_far": 0,
        "live_tps": None,
    }
    broadcast("start", {"id": rec.id, "model": rec.model, "stream": rec.stream, "time": rec.time})


def _as_int(value: object) -> int | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return int(value)


def _inspect_text(obj: dict) -> tuple[int, bool]:
    """Return (characters, counts_as_token).

    Assumption: non-empty `reasoning` counts toward the character estimate, same as
    content, reasoning_content, and tool-call arguments, because it is a first-token signal.
    """
    chars = 0
    hit = False
    for key in ("content", "reasoning_content", "reasoning"):
        val = obj.get(key)
        if isinstance(val, str):
            chars += len(val)
            if val:
                hit = True
        elif val:
            hit = True
    tools = obj.get("tool_calls")
    if isinstance(tools, list) and tools:
        hit = True
        for tool in tools:
            if not isinstance(tool, dict):
                continue
            fn = tool.get("function")
            if isinstance(fn, dict) and isinstance(fn.get("arguments"), str):
                chars += len(fn["arguments"])
    return chars, hit


@dataclass
class Record:
    id: str
    time: str
    model: str
    stream: bool
    status: int = 0
    ttft_ms: int | None = None
    total_ms: int = 0
    prompt_tokens: int | None = None
    cached_tokens: int | None = None
    completion_tokens: int | None = None
    reasoning_tokens: int | None = None
    decode_tps: float | None = None
    e2e_tps: float | None = None
    estimated: bool = False
    finish_reason: str | None = None
    error: str | None = None
    t_start: float = 0.0
    t_first: float | None = None
    t_last: float | None = None
    t_done: float | None = None
    chars: int = 0
    saw_usage: bool = False
    metrics_warned: bool = False
    finished: bool = False
    last_progress: float = 0.0

    @classmethod
    def create(cls, model: str, stream: bool) -> "Record":
        return cls(
            id=uuid.uuid4().hex[:12],
            time=datetime.now().astimezone().isoformat(timespec="seconds"),
            model=model,
            stream=stream,
        )

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "time": self.time,
            "model": self.model,
            "stream": self.stream,
            "status": self.status,
            "ttft_ms": self.ttft_ms,
            "total_ms": self.total_ms,
            "prompt_tokens": self.prompt_tokens,
            "cached_tokens": self.cached_tokens,
            "completion_tokens": self.completion_tokens,
            "reasoning_tokens": self.reasoning_tokens,
            "decode_tps": self.decode_tps,
            "e2e_tps": self.e2e_tps,
            "estimated": self.estimated,
            "finish_reason": self.finish_reason,
            "error": self.error,
        }

    def _apply_usage(self, usage: dict) -> None:
        prompt = _as_int(usage.get("prompt_tokens"))
        completion = _as_int(usage.get("completion_tokens"))
        if prompt is not None:
            self.prompt_tokens = prompt
        if completion is not None:
            self.completion_tokens = completion
            self.estimated = False
        prompt_details = usage.get("prompt_tokens_details")
        if isinstance(prompt_details, dict):
            cached = _as_int(prompt_details.get("cached_tokens"))
            if cached is not None:
                self.cached_tokens = cached
        completion_details = usage.get("completion_tokens_details")
        if isinstance(completion_details, dict):
            reasoning = _as_int(completion_details.get("reasoning_tokens"))
            if reasoning is not None:
                self.reasoning_tokens = reasoning

    def _take(self, obj: dict, usage_injected: bool, now: float) -> bool:
        """Inspect one JSON payload. Return True only to drop an injected usage-only chunk."""
        choices = obj.get("choices")
        usage = obj.get("usage")
        if isinstance(usage, dict):
            self._apply_usage(usage)
            self.saw_usage = True
            # Usage-only chunk: empty choices. Strip it only when we added include_usage.
            if not choices and usage_injected:
                return True
        if not isinstance(choices, list) or not choices or not isinstance(choices[0], dict):
            return False
        choice = choices[0]
        reason = choice.get("finish_reason")
        if isinstance(reason, str) and reason:
            self.finish_reason = reason
        delta = choice.get("delta")
        if not isinstance(delta, dict):
            message = choice.get("message")
            delta = message if isinstance(message, dict) else None
        if not isinstance(delta, dict):
            return False
        chars, hit = _inspect_text(delta)
        self.chars += chars
        if hit:
            if self.t_first is None:
                self.t_first = now
            self.t_last = now
        return False

    def observe_event(self, event: bytes, usage_injected: bool, now: float | None = None) -> bool:
        """Update metrics from one SSE event. False means do not forward it.

        `now` is when the bytes arrived, so a later call does not move TTFT.
        The relay stores that time on `_arrived` and calls this after the yield.
        """
        if now is None:
            arrived = getattr(self, "_arrived", None)
            now = time.perf_counter() if arrived is None else arrived
        forward = True
        for raw_line in event.decode("utf-8", "replace").split("\n"):
            line = raw_line.rstrip("\r")
            if not line.startswith("data:"):
                continue
            data = line[5:].lstrip()
            if data == "[DONE]":
                # t_end prefers this moment over the later connection close.
                if self.t_done is None:
                    self.t_done = now
                continue
            try:
                obj = json.loads(data)
            except Exception:
                continue
            if isinstance(obj, dict) and self._take(obj, usage_injected, now):
                forward = False
        return forward

    def observe_completion(self, raw: bytes) -> None:
        obj = json.loads(raw)
        if isinstance(obj, dict):
            self._take(obj, False, time.perf_counter())

    def maybe_broadcast_progress(self, now: float | None = None) -> None:
        if now is None:
            now = time.perf_counter()
        if self.last_progress and now - self.last_progress < 0.25:
            return
        self.last_progress = now
        if self.saw_usage and self.completion_tokens is not None:
            tokens = self.completion_tokens
        else:
            tokens = self.chars // 4
        ttft = None
        if self.t_first is not None:
            ttft = int(round((self.t_first - self.t_start) * 1000))
        # live_tps = tokens so far ÷ seconds since the first token. Null until both exist.
        live = None
        if self.t_first is not None and tokens and now > self.t_first:
            live = round(tokens / (now - self.t_first), 1)
        snap = {
            "id": self.id,
            "elapsed_ms": int(round((now - self.t_start) * 1000)),
            "ttft_ms": ttft,
            "tokens_so_far": tokens,
            "live_tps": live,
        }
        row = in_flight.get(self.id)
        if row is not None:
            row.update(snap)
        broadcast("progress", snap)

    def finish(self) -> None:
        self._finalize()
        # Sync path for callers that are not on the relay. The request path uses afinish.
        _write_log(self)

    async def afinish(self) -> None:
        self._finalize()
        if os.environ.get("LOG_FILE", ""):
            # One append after the bytes are done. The thread keeps the loop free.
            await asyncio.to_thread(_write_log, self)

    def _finalize(self) -> None:
        if self.finished:
            return
        self.finished = True
        end = self.t_done or time.perf_counter()
        if not self.t_start:
            self.t_start = end
        self.total_ms = int(round((end - self.t_start) * 1000))
        # No usage chunk: estimate output tokens as characters ÷ 4.
        if self.completion_tokens is None and self.status < 400 and not self.error:
            self.completion_tokens = self.chars // 4
            self.estimated = True
        if self.status >= 400:
            # Upstream HTTP errors record the status and no speed numbers.
            self.ttft_ms = None
            self.decode_tps = None
            self.e2e_tps = None
        else:
            self._speeds(end)
        in_flight.pop(self.id, None)
        history.append(self)
        broadcast("done", self.to_dict())

    def _speeds(self, end: float) -> None:
        # ttft_ms = (t_first - t_start) * 1000. Includes network and queueing.
        # Non-streaming requests leave ttft_ms and decode_tps null.
        if self.stream and self.t_first is not None:
            self.ttft_ms = int(round((self.t_first - self.t_start) * 1000))
        else:
            self.ttft_ms = None
        # decode_tps = (completion_tokens - 1) / (t_last - t_first)
        # null when completion_tokens < 2 or (t_last - t_first) < 0.05s
        dt = 0.0
        if self.t_first is not None and self.t_last is not None:
            dt = self.t_last - self.t_first
        tokens = self.completion_tokens
        if self.stream and tokens is not None and tokens >= 2 and dt >= 0.05:
            self.decode_tps = round((tokens - 1) / dt, 1)
        else:
            self.decode_tps = None
        # e2e_tps = completion_tokens / (t_end - t_start)
        total_s = end - self.t_start
        if tokens is not None and total_s > 0:
            self.e2e_tps = round(tokens / total_s, 1)
        else:
            self.e2e_tps = None


def _write_log(rec: Record) -> None:
    path = os.environ.get("LOG_FILE", "")
    if not path:
        return
    try:
        with open(path, "a", encoding="utf-8") as handle:
            handle.write(json.dumps(rec.to_dict()) + "\n")
    except Exception as exc:
        log.warning("LOG_FILE write failed (%s)", type(exc).__name__)


def _ok(rec: Record) -> bool:
    return rec.status < 400 and not rec.error


def _avg(values: list[float], places: int) -> float | int | None:
    if not values:
        return None
    mean = sum(values) / len(values)
    return int(round(mean)) if places == 0 else round(mean, places)


def _median(values: list[float], places: int) -> float | int | None:
    if not values:
        return None
    ordered = sorted(values)
    mid = len(ordered) // 2
    value = ordered[mid] if len(ordered) % 2 else (ordered[mid - 1] + ordered[mid]) / 2
    return int(round(value)) if places == 0 else round(value, places)


def stats() -> dict:
    """Averages skip nulls and failed requests. median_decode_tps covers every stored row."""
    rows = list(history)
    good = [rec for rec in rows if _ok(rec)]
    decode = [rec.decode_tps for rec in good if rec.decode_tps is not None]
    ttft = [rec.ttft_ms for rec in good if rec.ttft_ms is not None]
    by_model: dict[str, dict] = {}
    grouped: dict[str, list[Record]] = {}
    counts: dict[str, int] = {}
    for rec in rows:
        counts[rec.model] = counts.get(rec.model, 0) + 1
        if _ok(rec):
            grouped.setdefault(rec.model, []).append(rec)
    for model, count in counts.items():
        group = grouped.get(model, [])
        by_model[model] = {
            "requests": count,
            "avg_decode_tps": _avg([rec.decode_tps for rec in group if rec.decode_tps is not None], 1),
            "avg_ttft_ms": _avg([rec.ttft_ms for rec in group if rec.ttft_ms is not None], 0),
        }
    return {
        "summary": {
            "requests": len(rows),
            "errors": sum(1 for rec in rows if rec.status >= 400 or rec.error),
            "avg_decode_tps": _avg(decode, 1),
            "median_decode_tps": _median(decode, 1),
            "avg_ttft_ms": _avg(ttft, 0),
            "by_model": by_model,
        },
        "in_flight": list(in_flight.values()),
        "recent": [rec.to_dict() for rec in reversed(rows)],
    }
