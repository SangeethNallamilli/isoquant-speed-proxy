# Isoquant Speed Proxy

Local proxy between OpenBot and the Isoquant API. It forwards Chat Completions unchanged (including streams) and measures tokens per second. One process, one Mac, no database.

## Setup

Python 3.11+.

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
```

Leave `UPSTREAM_API_KEY` empty when OpenBot sends the Isoquant key. The proxy forwards that `Authorization` header and never logs it.

## Run

```bash
python proxy.py
```

Or:

```bash
uvicorn proxy:app --host 127.0.0.1 --port 8787 --timeout-graceful-shutdown 1
```

`python proxy.py` reads `HOST` and `PORT` (default `127.0.0.1:8787`) and uses that same one-second shutdown. The terminal shows uvicorn's startup line and warnings only. Ctrl+C closes an open dashboard stream, the page shows Reconnecting, and it returns to Live feed when the proxy is started again.

- Dashboard: http://127.0.0.1:8787/
- Stats: http://127.0.0.1:8787/stats
- Health: http://127.0.0.1:8787/health

Open the dashboard before a run and leave the tab open. It connects to `/events` and reconciles the initial `/stats` snapshot with stream activity and completions received during the fetch.

## Dashboard

**Scope.** Choose a model and the latest 20, 50 (default), 100 or all retained finished requests for that model. The window follows completion order. The proxy retains up to 1,000 requests across all models. Model and window preferences persist in the browser. **Pause history** freezes the selected history while new requests arrive. Resume to catch up. The event feed and observed stream activity remain live across all models.

**Reasoning activity.** An animated tile identifies streams by request ID when recent progress samples contain non-empty `reasoning_content` or `reasoning` text. It settles after 1.2 seconds without a fresh reasoning signal, on completion, or when the feed disconnects. Reduced-motion settings keep the activity label and use a static highlight. The proxy includes only the age of the last reasoning delta in existing progress updates. Reasoning text and this signal are omitted from history and JSONL. Very brief bursts between progress samples may never light the tile. Request IDs identify individual calls; a single OpenBot agent may make several calls.

**Proxy transit and estimated overhead.** Transit measures elapsed time from the ASGI application receiving the request until the server accepts the final response body. Estimated overhead subtracts the elapsed upstream exchange, from initiating the upstream request until its response body ends. Reads and downstream sends overlap for streams, and scheduling, client backpressure and buffering affect the result. It is an estimate, not a comparison with the same direct request. ASGI send completion does not guarantee the client has received the bytes. Timing adds a branch per body message and a clock read at the final send. Interrupted requests and earlier history may have no estimate. JSONL persistence and dashboard completion events occur after the final response body.

**Performance.** The overview shows median decode speed, median time to first token, median request duration and the number of errors. Each performance metric shows its own sample count and 90th percentile. The browser skips missing measurements and rows with an HTTP or recorded error for these aggregates. A client disconnect, truncated output or content filter can still have usable measurements. The error count includes interrupted HTTP 200 streams. The outcome breakdown keeps these finish reasons distinct.

- **Decode speed** is (output tokens − 1) divided by seconds between first and last output signals. A stream needs at least two output tokens and a span of at least 50 ms. TTFT measures time from sending upstream until the first content, reasoning or tool-call signal. Non-streaming requests have no TTFT or decode speed.
- **Request duration** runs from sending upstream to the recorded end. For a stream this is the `[DONE]` arrival when available, otherwise finalization. For a buffered response it is when the proxy has the body. End-to-end speed divides all output tokens by total seconds. Duration after the first token includes any stream tail.
- **Observed streams** appear after upstream headers arrive for streaming responses below HTTP 400. Pre-header waits, non-streaming requests and HTTP errors appear in history upon completion. Live output and rates are provisional. Live rate divides tokens so far by elapsed time since the first signal. Progress may use character counts until the provider supplies usage.

**Timeline and drill-down.** Switch between decode speed, latency and prompt size. Positions are equally spaced requests in completion order, oldest on the left. Decode dots show per-request speed, with a rolling median of up to five eligible measurements. Hollow dots identify rates calculated from estimated output. Latency bars separate time to first token from the remaining duration when both are known. Prompt bars separate cached and uncached input when the provider supplies both counts. The chart links directly to the lowest decode speed, longest duration or largest prompt in the window. Hover to inspect a request or click to open its details. With the chart focused, use the arrow keys and Enter.

**Token usage.** Input and output totals each sum available counts on error-free requests. The panel shows coverage. Cached and reasoning tokens are subsets of input and output respectively. Each percentage divides the summed subset by its corresponding total over paired reports with a valid split. Reasoning share uses reported output counts. Missing fields remain unavailable, and reported zeros count as measurements. A missing completion count can be estimated from observed characters divided by four, rounded down. The ≈ mark identifies affected output counts, rates and aggregates that include estimates.

**Request log.** Select an outcome to filter the log or open a recent error directly. Search by ID, model or error, and sort by the displayed fields. Request details retain the full ID, timestamps, HTTP status, raw finish reason, error text, timing and usage. The ID is the upstream request ID when provided, otherwise the proxy generates it. CSV exports the matching log rows in the displayed sort order, with all stored fields including `estimated`. Log search and outcome filters apply only to the log and its export. Model comparison appears when the selected window contains multiple models.

The page uses inline CSS, JavaScript and SVG. Presentation, filtering, charting and exports run in the browser using the existing snapshot and event feed. There are no background history polls. The proxy reads the dashboard file at process startup.

## Updating without downtime

`deploy.sh` runs the proxy under gunicorn with one worker. A reload starts a worker with the new code. New requests go to that worker, and the old worker finishes its in-flight requests (up to `UPSTREAM_TIMEOUT_S`) before it exits. The port never closes.

```bash
./deploy.sh start      # once, instead of python proxy.py (Ctrl+C stops it)
./deploy.sh            # after editing: check the code, then reload it
./deploy.sh rollback   # reload the code from the deploy before the last one
./deploy.sh status
./deploy.sh stop       # waits for in-flight requests
```

Before every reload, the script compiles the code and boots it on port 8799 (`CHECK_PORT`) with a dead upstream and a copy of the log. If that fails, nothing is reloaded. The check copy is stopped and its temp directory removed however the script ends, including Ctrl+C, `kill` or a closed terminal, so an interrupted deploy does not leave port 8799 taken. Without this check, code that fails to import would take the proxy down: gunicorn stops the old worker and cannot start the new one. The script saves the code it deploys in `.deploy/current/`, and the code from the deploy before that in `.deploy/previous/`. `rollback` first copies the files on disk to `.deploy/rolled-back-<time>/`. `.env` is reloaded too, but it is not saved in `.deploy/`.

On macOS the script sets `OBJC_DISABLE_INITIALIZE_FORK_SAFETY=YES`, because a forked worker crashes without it.

## OpenBot

Copy the existing Isoquant provider and change only the base URL.

| Field | Value |
| --- | --- |
| Provider ID | `isoquant-proxy` |
| Display name | Isoquant (speed proxy) |
| Base URL | `http://127.0.0.1:8787/v1` |
| API key | your Isoquant key (forwarded; `UPSTREAM_API_KEY` can stay empty) |
| Model ID | `deepseek-v4.1-flash-1017-fast` |
| Context window | `1048576` |
| Max output | `16384` |
| Efforts | Low |
| Accepts | Images |

DeepSeek on Isoquant defaults to High reasoning when no effort is sent. Set Low (or None). Reasoning tokens count toward speed, and a higher effort spends more of them before the visible answer.

`Isoquant-ZDR: required` can be set on the provider or left to `EXTRA_HEADERS`. Either works. Find models calls `GET /v1/models` through the proxy.

## Configuration

Settings come from the environment, and from a `.env` file next to `proxy.py`. Variables already set in the environment win over the file.

| Variable | Default | Purpose |
| --- | --- | --- |
| `UPSTREAM_BASE_URL` | `https://api.isoquant.ai/v1` | Where requests are forwarded. No trailing slash. |
| `UPSTREAM_API_KEY` | empty | Used only when the client sends no `Authorization` header. |
| `EXTRA_HEADERS` | `Isoquant-ZDR: required` | Added to every upstream request, separated by `;`. A client header wins. |
| `HOST` | `127.0.0.1` | Bind address. |
| `PORT` | `8787` | Bind port. |
| `LOG_FILE` | empty | If set, append each request record as one JSON line and restore history from the file tail at startup. A relative path is relative to the working directory. `.env.example` sets `requests.jsonl`. |
| `UPSTREAM_TIMEOUT_S` | `600` | Max seconds to wait for the next upstream bytes. |

## Assumptions

- A request body that is valid JSON but not an object is forwarded unchanged with `model` `unknown`, the same as invalid JSON.
- Only the JSON boolean `true` turns on streaming. `stream_options.include_usage` counts as already set only when it is boolean `true`.
- SSE events are split on LF or CRLF blank lines, and the separator that arrived is the one forwarded.
- Non-empty `reasoning` text is included in the character-based token estimate, with `content`, `reasoning_content`, and tool-call arguments.
- `start` is emitted when the stream relay begins after upstream headers arrive, so `id` can be the upstream `x-request-id`.
- `UPSTREAM_TIMEOUT_S` is the connect, read, write, and pool timeout. A stall before response headers returns 504. A stall after the stream response has started ends it with `error` `stream interrupted`, because the 200 is already committed.
- Client disconnect is detected by racing each upstream read against the ASGI disconnect message, then closing the upstream response. The partial record is kept with `finish_reason` `client_disconnect`. If the upstream already sent a finish reason, the answer was complete and the client only hung up before the stream closed, so that reason is kept.
- `/stats` `recent` is every in-memory record (up to 1,000), newest first. Summary averages and `median_decode_tps` use those rows, skipping nulls and failed requests. The dashboard computes its own performance percentiles over the selected window, using linear interpolation between adjacent ordered measurements.
- `/stats` `in_flight` adds `model`, `stream`, and `time` to the latest progress fields so a refresh can label the row. Progress events on `/events` keep the spec fields only.
- Outcome labels follow the raw finish reason, with HTTP and recorded errors taking precedence. `tool_calls` and `function_call` appear as Tool call, `stop` as Answer, `length` as Truncated, `content_filter` as Filtered, and `client_disconnect` as Client closed. The log shows the HTTP code on HTTP errors and Interrupted on a broken stream whose headers were already sent.
- Hop-by-hop names dropped besides Host, Content-Length, Connection, and Accept-Encoding: keep-alive, transfer-encoding, te, trailer, upgrade, proxy-connection, proxy-authenticate, proxy-authorization, and any name listed on `Connection`.
- Upstream HTTP errors (status 400 and above) are buffered and returned as-is even if the request set `stream`, so the status code reaches the client. The record stores `error.message` when the body has one.
- The dashboard fetches `/stats` when the event stream opens or reconnects, and attempts an initial snapshot if the first connection fails. The browser merges events received during a snapshot, deduplicates completed IDs and ticks observed elapsed time locally between progress updates. If a snapshot fails, Retry history requests another. `/events` starts with `retry: 1000`. One-second graceful shutdown closes the event stream on Ctrl+C. `/stats` sends `X-Dashboard-Rev`, a hash of the dashboard source. A revision change offers a page reload.
- Streamed events are yielded before they are parsed for speed. The arrival time is kept so TTFT does not move. An injected usage-only chunk is the one event parsed before forward, so it can be dropped without holding earlier bytes. The JSONL line is written on a worker thread after the response bytes are done.
- A non-streaming response with no `usage` object estimates completion tokens from the assistant message so `e2e_tps` can still be set. `ttft_ms` and `decode_tps` stay null.
- With `LOG_FILE` set, startup examines the last 1,000 physical lines and loads valid, complete records into history, so a restart or reload keeps the dashboard's rows. The whole file is read once, so a very large log slows startup. `/stats` also appends rows another process logged since the last read, newest last, so a stream the old worker finishes after a reload still appears. Ids already held are skipped. A live `done` event for that row went to the old worker's dashboard stream, so the page shows it on its next `/stats` fetch.
