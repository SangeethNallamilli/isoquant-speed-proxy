"""Isoquant speed proxy: forward chat completions and stream them back unchanged."""

import asyncio
import contextlib
import hashlib
import json
import logging
import os
import signal
import time
from contextlib import asynccontextmanager
from pathlib import Path

import httpx
from dotenv import load_dotenv
from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse, Response, StreamingResponse

from metrics import Record, catch_up, load_history, note_start, stats, subscribers

# Warnings share uvicorn's logger. The process logs startup and warnings only.
log = logging.getLogger("uvicorn.error")

load_dotenv(Path(__file__).resolve().with_name(".env"))

# Trailing slash stripped so /chat/completions joins to a single path.
BASE = os.environ.get("UPSTREAM_BASE_URL", "https://api.isoquant.ai/v1").rstrip("/")
API_KEY = os.environ.get("UPSTREAM_API_KEY", "")
EXTRA_HEADERS = os.environ.get("EXTRA_HEADERS", "Isoquant-ZDR: required")
HOST = os.environ.get("HOST", "127.0.0.1")
PORT = int(os.environ.get("PORT", "8787"))
# Wait for the next upstream bytes. A stream that keeps sending is not cut off at this budget.
TIMEOUT = float(os.environ.get("UPSTREAM_TIMEOUT_S", "600"))

# Named hop-by-hop headers, plus any name listed on the incoming Connection header.
_HOP = {
    "host",
    "content-length",
    "connection",
    "accept-encoding",
    "keep-alive",
    "transfer-encoding",
    "te",
    "trailer",
    "upgrade",
    "proxy-connection",
    "proxy-authenticate",
    "proxy-authorization",
}
_FORWARD = {"authorization", "content-type", "accept", "isoquant-zdr"}

_DASHBOARD_RAW = (Path(__file__).resolve().with_name("dashboard.html")).read_text(encoding="utf-8")
# /stats sends this so a tab opened before a deploy can offer to reload the new page.
_DASHBOARD_REV = hashlib.sha1(_DASHBOARD_RAW.encode()).hexdigest()[:12]
_DASHBOARD = _DASHBOARD_RAW.replace("__DASHBOARD_REV__", _DASHBOARD_REV)

# Set on Ctrl+C so an open /events stream ends before shutdown cancels it.
_stopping: asyncio.Event | None = None


def _note_stop() -> None:
    if _stopping is not None:
        _stopping.set()


@asynccontextmanager
async def lifespan(app: FastAPI):
    # No per-request access line; dictConfig may have re-enabled the access logger.
    logging.getLogger("uvicorn.access").disabled = True
    global _stopping
    _stopping = asyncio.Event()
    loop = asyncio.get_running_loop()
    restored: list[tuple[signal.Signals, signal.Handlers]] = []
    for sig in (signal.SIGINT, signal.SIGTERM):
        previous = signal.getsignal(sig)

        def handler(signum: int, frame: object, previous: object = previous) -> None:
            loop.call_soon_threadsafe(_note_stop)
            if callable(previous) and previous not in (signal.SIG_DFL, signal.SIG_IGN):
                previous(signum, frame)

        signal.signal(sig, handler)
        restored.append((sig, previous))
    app.state.client = httpx.AsyncClient(timeout=httpx.Timeout(TIMEOUT))
    load_history()
    try:
        yield
    finally:
        for sig, previous in restored:
            signal.signal(sig, previous)
        await app.state.client.aclose()


app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None, lifespan=lifespan)


class TransitTimingMiddleware:
    """Time chat requests through the final ASGI body send, without touching stream chunks."""
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or scope["path"] != "/v1/chat/completions" or scope["method"] != "POST":
            await self.app(scope, receive, send)
            return
        started = time.perf_counter()
        sent = None

        async def timed_send(message):
            nonlocal sent
            await send(message)
            if message["type"] == "http.response.body" and not message.get("more_body", False):
                sent = time.perf_counter()

        try:
            await self.app(scope, receive, timed_send)
        finally:
            rec = scope.get("isoquant_record")
            if rec is not None:
                if sent is not None:
                    rec.proxy_transit_ms = round((sent - started) * 1000, 3)
                    if rec.t_upstream_end is not None and not rec.error and rec.finish_reason != "client_disconnect":
                        upstream_ms = (rec.t_upstream_end - rec.t_start) * 1000
                        rec.proxy_overhead_ms = round(max(0.0, rec.proxy_transit_ms - upstream_ms), 3)
                try:
                    await rec.afinish()
                except Exception as exc:
                    _warn_metrics(rec, exc)


app.add_middleware(TransitTimingMiddleware)


def build_headers(request: Request) -> dict[str, str]:
    listed = set()
    for key, value in request.headers.items():
        if key.lower() == "connection":
            listed.update(part.strip().lower() for part in value.split(","))
    out: dict[str, str] = {}
    for key, value in request.headers.items():
        low = key.lower()
        if low in _HOP or low in listed:
            continue
        if low in _FORWARD or low.startswith("x-") or low.startswith("openai-"):
            out[key] = value
    # A header the client sent wins over EXTRA_HEADERS.
    have = {key.lower() for key in out}
    for part in EXTRA_HEADERS.split(";"):
        if ":" not in part:
            continue
        name, value = part.split(":", 1)
        name, value = name.strip(), value.strip()
        if name and name.lower() not in have:
            out[name] = value
            have.add(name.lower())
    if "authorization" not in have and API_KEY:
        out["Authorization"] = f"Bearer {API_KEY}"
    out["Accept-Encoding"] = "identity"
    return out


def prepare(raw: bytes) -> tuple[bytes, str, bool, bool]:
    """Return body, model, stream, usage_injected.

    Assumption: JSON that is not an object is forwarded unchanged, like invalid JSON.
    Only a JSON boolean true enables streaming or counts as include_usage already set.
    """
    try:
        data = json.loads(raw)
    except Exception:
        return raw, "unknown", False, False
    if not isinstance(data, dict):
        return raw, "unknown", False, False
    model = data.get("model")
    if not isinstance(model, str) or not model:
        model = "unknown"
    if data.get("stream") is not True:
        return raw, model, False, False
    options = data.get("stream_options")
    if isinstance(options, dict) and options.get("include_usage") is True:
        return raw, model, True, False
    if not isinstance(options, dict):
        data["stream_options"] = {"include_usage": True}
    else:
        options["include_usage"] = True
    return json.dumps(data, ensure_ascii=False).encode(), model, True, True


def short_reason(exc: BaseException) -> str:
    detail = str(exc).replace("\n", " ").strip()
    if API_KEY and detail:
        detail = detail.replace(API_KEY, "***")
    if "bearer " in detail.lower():
        detail = "redacted"
    if len(detail) > 160:
        detail = detail[:160]
    return f"{type(exc).__name__}: {detail}" if detail else type(exc).__name__


def error_response(status: int, reason: str) -> JSONResponse:
    return JSONResponse(
        status_code=status,
        content={"error": {"message": f"proxy: upstream unreachable: {reason}", "type": "proxy_error"}},
    )


def _warn_metrics(rec: Record, exc: BaseException) -> None:
    if not rec.metrics_warned:
        rec.metrics_warned = True
        log.warning("metrics failed (%s); relay continues", type(exc).__name__)


async def _fail(rec: Record, status: int, reason: str) -> JSONResponse:
    rec.status = status
    rec.error = f"proxy: upstream unreachable: {reason}"
    if not rec.t_start:
        rec.t_start = time.perf_counter()
    return error_response(status, reason)


def _response_headers(resp: httpx.Response) -> dict[str, str]:
    headers = {}
    content_type = resp.headers.get("content-type")
    if content_type:
        headers["content-type"] = content_type
    request_id = resp.headers.get("x-request-id")
    if request_id:
        headers["x-request-id"] = request_id
    return headers


def _upstream_error(payload: bytes) -> str | None:
    try:
        obj = json.loads(payload)
    except Exception:
        return None
    if not isinstance(obj, dict):
        return None
    err = obj.get("error")
    if isinstance(err, dict) and isinstance(err.get("message"), str):
        return err["message"][:200]
    if isinstance(err, str):
        return err[:200]
    return None


def _split_sse(buf: bytes) -> tuple[bytes, bytes, bytes] | None:
    """Split on a blank line. Assumption: framing may be LF or CRLF; forward the separator we found."""
    found: tuple[int, bytes] | None = None
    for sep in (b"\r\n\r\n", b"\n\n"):
        idx = buf.find(sep)
        if idx != -1 and (found is None or idx < found[0]):
            found = (idx, sep)
    if found is None:
        return None
    idx, sep = found
    return buf[:idx], buf[idx + len(sep) :], sep


async def _anext(iterator):
    try:
        return await anext(iterator)
    except StopAsyncIteration:
        return None


def _quiet_task(task: asyncio.Task) -> None:
    # A read closed with the upstream socket must not dump a traceback later.
    if task.cancelled():
        return
    with contextlib.suppress(BaseException):
        task.exception()


async def _until_disconnect(receive) -> None:
    while True:
        message = await receive()
        if message.get("type") == "http.disconnect":
            return


def _hold_for_usage(event: bytes, usage_injected: bool) -> bool:
    # Content is forwarded as soon as the event is framed. Only a chunk that
    # might be the injected usage-only event is parsed before that decision.
    return usage_injected and b'"usage"' in event


def _measure_later(rec: Record, backlog: list[tuple[bytes, float]]) -> None:
    """Apply metrics for events already handed to the client."""
    if not backlog:
        return
    now = backlog[-1][1]
    for event, arrived in backlog:
        rec._arrived = arrived
        try:
            rec.observe_event(event, False)
        except Exception as exc:
            _warn_metrics(rec, exc)
    backlog.clear()
    try:
        rec.maybe_broadcast_progress(now)
    except Exception as exc:
        _warn_metrics(rec, exc)


async def relay(resp: httpx.Response, rec: Record, usage_injected: bool, receive):
    """Forward each SSE event as it arrives.

    Uvicorn does not cancel this task when the client leaves (send becomes a no-op),
    so each upstream read is raced against http.disconnect and the upstream is closed.
    Metrics run after the bytes are yielded, and only while the next read is still waiting.
    """
    buf = b""
    client_gone = False
    upstream_done = False
    pending: asyncio.Task | None = None
    backlog: list[tuple[bytes, float]] = []
    disc = asyncio.create_task(_until_disconnect(receive))
    iterator = resp.aiter_raw().__aiter__()
    # Headers are already on the wire. Show the row while the first token is in flight.
    note_start(rec)
    try:
        pending = asyncio.create_task(_anext(iterator))
        pending.add_done_callback(_quiet_task)
        while True:
            await asyncio.wait({pending, disc}, return_when=asyncio.FIRST_COMPLETED)
            if not pending.done():
                client_gone = True
                break
            item = pending.result()
            pending = None
            if isinstance(item, Exception):
                raise item
            if item is None:
                upstream_done = True
                rec.t_upstream_end = time.perf_counter()
                break
            arrived = time.perf_counter()
            buf += item
            # The next upstream read overlaps the send and any later measurement.
            if not disc.done():
                pending = asyncio.create_task(_anext(iterator))
                pending.add_done_callback(_quiet_task)
            while True:
                split = _split_sse(buf)
                if split is None:
                    break
                event, buf, sep = split
                if _hold_for_usage(event, usage_injected):
                    forward = True
                    rec._arrived = arrived
                    try:
                        forward = rec.observe_event(event, True)
                    except Exception as exc:
                        _warn_metrics(rec, exc)
                    if not forward:
                        continue
                else:
                    backlog.append((event, arrived))
                yield event + sep
            if pending is None or not pending.done():
                # Next byte has not arrived, so measuring does not hold it.
                _measure_later(rec, backlog)
            if disc.done():
                client_gone = True
                break
        if upstream_done and buf.strip() and not client_gone:
            yield buf
        _measure_later(rec, backlog)
    except (asyncio.CancelledError, GeneratorExit):
        if not upstream_done:
            client_gone = True
        raise
    except Exception as exc:
        # Status is already 200 once streaming starts, so this cannot become a 504.
        rec.error = "stream interrupted"
        log.warning("stream interrupted id=%s (%s)", rec.id, type(exc).__name__)
    finally:
        # finish() must run even when closing the upstream socket raises or times out.
        try:
            if not disc.done():
                disc.cancel()
            with contextlib.suppress(BaseException):
                await disc
            # resp.aclose() can leave the upstream socket up while a read is in flight.
            # Closing the network stream drops it so the upstream stops generating.
            network = resp.extensions.get("network_stream") if resp.extensions else None
            if network is not None and client_gone:
                with contextlib.suppress(Exception):
                    await asyncio.wait_for(network.aclose(), timeout=1)
            if pending is not None:
                if not pending.done():
                    pending.cancel()
                    with contextlib.suppress(BaseException):
                        await asyncio.wait_for(pending, timeout=1)
                if pending.done():
                    # Retrieve a read error from the abandoned upstream read so asyncio stays quiet.
                    with contextlib.suppress(BaseException):
                        pending.exception()
            with contextlib.suppress(Exception):
                await asyncio.wait_for(resp.aclose(), timeout=1)
        finally:
            try:
                _measure_later(rec, backlog)
                # A finish_reason that already arrived means the answer was complete and the
                # client hung up before the upstream closed (some clients skip [DONE]). Keep it.
                if client_gone and not upstream_done and not rec.finish_reason:
                    rec.finish_reason = "client_disconnect"
                if rec.t_done is None:
                    rec.t_done = time.perf_counter()
            except Exception as exc:
                _warn_metrics(rec, exc)


@app.get("/health")
def health() -> Response:
    # Exact payload from the acceptance curl, including the space.
    return Response(content=b'{"ok": true}', media_type="application/json")


@app.get("/stats")
async def get_stats(response: Response) -> dict:
    # On the event loop, so catch_up() never races a request appending to history.
    catch_up()
    response.headers["X-Dashboard-Rev"] = _DASHBOARD_REV
    return stats()


@app.get("/", response_class=HTMLResponse)
def home() -> HTMLResponse:
    return HTMLResponse(_DASHBOARD)


@app.get("/events")
async def events(request: Request) -> StreamingResponse:
    queue: asyncio.Queue = asyncio.Queue(maxsize=100)
    subscribers.add(queue)
    disc = asyncio.create_task(_until_disconnect(request.receive))
    # Same event every dashboard waits on; None only if the app was not started.
    stop = asyncio.create_task(_stopping.wait()) if _stopping is not None else None

    async def generate():
        pending: asyncio.Task | None = None
        try:
            # Browser retries about a second after this stream ends.
            yield "retry: 1000\n\n"
            while True:
                pending = asyncio.create_task(queue.get())
                waiting = {pending, disc}
                if stop is not None:
                    waiting.add(stop)
                done, _ = await asyncio.wait(waiting, timeout=15, return_when=asyncio.FIRST_COMPLETED)
                if disc in done or (stop is not None and stop in done):
                    pending.cancel()
                    with contextlib.suppress(BaseException):
                        await pending
                    break
                if pending in done:
                    yield pending.result()
                    pending = None
                    continue
                pending.cancel()
                with contextlib.suppress(BaseException):
                    await pending
                pending = None
                yield ": ping\n\n"
        finally:
            subscribers.discard(queue)
            if pending is not None and not pending.done():
                pending.cancel()
                with contextlib.suppress(BaseException):
                    await pending
            for task in (disc, stop):
                if task is not None and not task.done():
                    task.cancel()
                if task is not None:
                    with contextlib.suppress(BaseException):
                        await task

    return StreamingResponse(
        generate(),
        headers={"Content-Type": "text/event-stream", "Cache-Control": "no-cache"},
    )


@app.get("/v1/models")
async def models(request: Request) -> Response:
    try:
        resp = await app.state.client.get(f"{BASE}/models", headers=build_headers(request))
    except httpx.TimeoutException:
        return error_response(504, "timed out")
    except httpx.RequestError as exc:
        return error_response(502, short_reason(exc))
    return Response(content=resp.content, status_code=resp.status_code, headers=_response_headers(resp))


@app.post("/v1/chat/completions")
async def chat(request: Request) -> Response:
    raw = await request.body()
    setup_start = time.perf_counter()
    body, model, stream, usage_injected = prepare(raw)
    rec = Record.create(model, stream)
    request.scope["isoquant_record"] = rec
    upstream = None
    handed = False
    try:
        client: httpx.AsyncClient = app.state.client
        outgoing = client.build_request(
            "POST", f"{BASE}/chat/completions", headers=build_headers(request), content=body
        )
        rec.t_start = time.perf_counter()
        rec.proxy_setup_ms = round((rec.t_start - setup_start) * 1000, 3)
        try:
            upstream = await client.send(outgoing, stream=True)
        except httpx.TimeoutException:
            return await _fail(rec, 504, "timed out")
        except httpx.RequestError as exc:
            return await _fail(rec, 502, short_reason(exc))
        rec.status = upstream.status_code
        request_id = upstream.headers.get("x-request-id")
        if request_id:
            rec.id = request_id
        # Assumption: HTTP errors are buffered even when the client asked to stream,
        # so the status and body reach the client unchanged.
        if stream and upstream.status_code < 400:
            handed = True
            headers = {"Content-Type": "text/event-stream", "Cache-Control": "no-cache"}
            if request_id:
                headers["x-request-id"] = request_id
            return StreamingResponse(
                relay(upstream, rec, usage_injected, request.receive),
                headers=headers,
            )
        try:
            payload = await upstream.aread()
        except httpx.TimeoutException:
            return await _fail(rec, 504, "timed out")
        except httpx.RequestError as exc:
            return await _fail(rec, 502, short_reason(exc))
        # Clock stops when the upstream body is in hand, before metrics or the log append.
        rec.t_upstream_end = time.perf_counter()
        if rec.t_done is None:
            rec.t_done = time.perf_counter()
        if upstream.status_code >= 400:
            rec.error = _upstream_error(payload) or f"upstream status {upstream.status_code}"
        else:
            try:
                rec.observe_completion(payload)
            except Exception as exc:
                _warn_metrics(rec, exc)
        return Response(content=payload, status_code=upstream.status_code, headers=_response_headers(upstream))
    finally:
        if upstream is not None and not handed:
            with contextlib.suppress(Exception):
                await upstream.aclose()


if __name__ == "__main__":
    import uvicorn

    # One second so Ctrl+C is not held open by a live dashboard stream.
    uvicorn.run(app, host=HOST, port=PORT, access_log=False, timeout_graceful_shutdown=1)
