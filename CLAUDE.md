# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

Local FastAPI proxy between OpenBot and the Isoquant API: forwards Chat Completions unchanged (including SSE streams) and measures tokens/sec. `proxy.py` is the app, `metrics.py` holds records/stats/SSE broadcast, `dashboard.html` is the UI served at `/`.

## Run and verify

- Use the project venv: `.venv/bin/python proxy.py` (Python 3.11). Defaults to `127.0.0.1:8787`.
- Environment variables override `.env` (loaded next to `proxy.py`), so `PORT=8799 .venv/bin/python proxy.py` runs a second copy without touching the user's instance on 8787.
- No tests or linter. Verify changes with the `/smoke` skill (local only, no real Isoquant calls). Don't send real requests upstream — they spend the user's tokens.
- `dashboard.html` is read once at import; restart the proxy to see UI changes. It is self-contained (inline SVG, no CDN, fonts or libraries) and computes every figure in the browser from `/stats` and `/events`. Keep UI work off the proxy.
- The user's live instance runs under gunicorn via `deploy.sh` (see README "Updating without downtime"). Don't kill or restart it. Code changes go live with `./deploy.sh`, and only when the user asks.
- Keep one gunicorn worker: history, in-flight rows and dashboard subscribers are in-process memory.

## Behavior contract

- The README "Assumptions" section is the spec for edge cases (stream detection, SSE splitting, timeouts, disconnects, hop-by-hop headers, stats math). Keep code and that section in sync; update it when behavior changes.
- Never log or record the `Authorization` header or API keys.
- Streamed bytes must be forwarded before they are parsed for metrics (only the injected usage-only chunk is parsed first). Don't add buffering to the relay path.
- The terminal shows uvicorn startup and warnings only — no per-request logging.

## Git

This folder is not its own repo; it's untracked inside an unrelated repo rooted at `~/Desktop`. Don't run git commands (commit, add, push) here.
