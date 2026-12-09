---
name: smoke
description: Smoke-test the Isoquant speed proxy locally after changing proxy.py, metrics.py, or dashboard.html. Starts a throwaway copy on a spare port with a dead upstream, hits every endpoint, and stops it. Makes no real Isoquant calls.
---

Run from the project root. Use a spare port (8799) so the user's instance on 8787 is untouched, and point upstream at a closed port so nothing reaches Isoquant.

1. Compile check:
   `.venv/bin/python -m py_compile proxy.py metrics.py`

2. Start the proxy in the background (env vars override `.env`):
   `PORT=8799 UPSTREAM_BASE_URL=http://127.0.0.1:9 UPSTREAM_API_KEY= LOG_FILE= .venv/bin/python proxy.py`
   Wait until `curl -s http://127.0.0.1:8799/health` succeeds (poll up to ~10s).

3. Check endpoints:
   - `curl -si http://127.0.0.1:8799/health` → 200
   - `curl -s http://127.0.0.1:8799/` → HTML containing `EventSource`
   - `curl -s http://127.0.0.1:8799/stats` → JSON with `recent` and `in_flight`; `curl -s -D - -o /dev/null http://127.0.0.1:8799/stats` shows an `x-dashboard-rev` header matching the `dashboard-rev` meta tag in `/` (no `__DASHBOARD_REV__` left in the page)
   - `curl -sN --max-time 2 http://127.0.0.1:8799/events` → starts with `retry: 1000`
   - `curl -si -X POST http://127.0.0.1:8799/v1/chat/completions -H 'Content-Type: application/json' -d '{"model":"smoke","messages":[{"role":"user","content":"hi"}],"stream":true}'` → 502 JSON error (dead upstream), and `/stats` `recent` now has a failed `smoke` row.
   - Same POST with a non-JSON body (`-d 'not json'`) → still 502, recorded with model `unknown`.

4. Stop the proxy with SIGINT (`kill -INT <pid>`) and confirm it exits within ~2s (one-second graceful shutdown). Check the process output for tracebacks.

Report each check as pass/fail with the actual status or output for any failure. If the change touched streaming/relay logic, say that the smoke run cannot exercise a real stream and suggest the user try one request through OpenBot.
