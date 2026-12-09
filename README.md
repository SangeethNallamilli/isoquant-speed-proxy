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

`python proxy.py` reads `HOST` and `PORT` (default `127.0.0.1:8787`) and uses that same one-second shutdown. The terminal shows uvicorn's startup line and warnings only. Ctrl+C closes an open dashboard stream, the page shows Reconnecting…, and it returns to Live when the proxy is started again.

- Dashboard: http://127.0.0.1:8787/
- Stats: http://127.0.0.1:8787/stats
- Health: http://127.0.0.1:8787/health

Open the dashboard before a run and leave the tab open. It loads history from `/stats`, then applies live `start`, `progress`, and `done` events from `/events`.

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
| `LOG_FILE` | empty | If set, append each request record as one JSON line. |
| `UPSTREAM_TIMEOUT_S` | `600` | Max seconds to wait for the next upstream bytes. |

## Assumptions

- A request body that is valid JSON but not an object is forwarded unchanged with `model` `unknown`, the same as invalid JSON.
- Only the JSON boolean `true` turns on streaming. `stream_options.include_usage` counts as already set only when it is boolean `true`.
- SSE events are split on LF or CRLF blank lines, and the separator that arrived is the one forwarded.
- Non-empty `reasoning` text is included in the character-based token estimate, with `content`, `reasoning_content`, and tool-call arguments.
- `start` is emitted when upstream response headers arrive, so `id` can be the upstream `x-request-id`.
- `UPSTREAM_TIMEOUT_S` is the connect, read, write, and pool timeout. A stall before response headers returns 504. A stall after the stream response has started ends it with `error` `stream interrupted`, because the 200 is already committed.
- Client disconnect is detected by racing each upstream read against the ASGI disconnect message, then closing the upstream response. The partial record is kept with `finish_reason` `client_disconnect`.
- `/stats` `recent` is every in-memory record (up to 200), newest first. Summary averages and `median_decode_tps` use those rows, skipping nulls and failed requests. The page's median cards use the newest 50 only.
- `/stats` `in_flight` adds `model`, `stream`, and `time` to the latest progress fields so a refresh can label the row. Progress events on `/events` keep the spec fields only.
- The finish column shows the error text when a failed row has no finish reason. Reasoning tokens, when reported, are shown beside the output count as `r<n>`.
- Hop-by-hop names dropped besides Host, Content-Length, Connection, and Accept-Encoding: keep-alive, transfer-encoding, te, trailer, upgrade, proxy-connection, proxy-authenticate, proxy-authorization, and any name listed on `Connection`.
- Upstream HTTP errors (status 400 and above) are buffered and returned as-is even if the request set `stream`, so the status code reaches the client. The record stores `error.message` when the body has one.
- The dashboard refetches `/stats` when EventSource reconnects, and ticks in-flight elapsed time locally between progress events. `/events` starts with `retry: 1000`. A one-second graceful shutdown closes that stream on Ctrl+C so the corner shows Reconnecting… and the process can exit.
- Streamed events are yielded before they are parsed for speed. The arrival time is kept so TTFT does not move. An injected usage-only chunk is the one event parsed before forward, so it can be dropped without holding earlier bytes. The JSONL line is written on a worker thread after the response bytes are done.
- A non-streaming response with no `usage` object estimates completion tokens from the assistant message so `e2e_tps` can still be set. `ttft_ms` and `decode_tps` stay null.
