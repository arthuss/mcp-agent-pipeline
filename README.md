# Agent Workflow

A lightweight, multi‑agent workflow that:

1) searches the web for candidate sources
2) validates/scrapes content via MCP tools
3) summarizes and writes structured output

This repo is designed to be called from a larger pipeline and supports both **single‑run** and **batch** modes.

## Quick Start

```powershell
# single run
python agent_workflow.py "Buch Henoch"

# single run with explicit output
python agent_workflow.py "Buch Henoch" --out run.json
```

## Batch Mode (JSON/JSONL)

```powershell
python agent_workflow.py --jobs-file jobs.jsonl --out results.jsonl --concurrency 4 --skip-existing
```

### jobs.jsonl example

```json
{"job_id":"job-1","verse_id":"v-001","subject_id":"s-001","scope":"OT apocrypha","lang":"de","subject":"Buch Henoch"}
{"job_id":"job-2","verse_id":"v-002","subject_id":"s-002","scope":"apocalyptic text","lang":"en","subject":"Book of Enoch","alias_hits":["1 Enoch","Ethiopic Enoch"],"verse_meta":{"keywords":["apocalyptic","watchers"]}}
```

### jobs.json example

```json
{
  "jobs": [
    {
      "job_id": "job-1",
      "verse_id": "v-001",
      "subject_id": "s-001",
      "scope": "OT apocrypha",
      "lang": "de",
      "subject": "Buch Henoch"
    }
  ]
}
```

## Output Schema

Each job emits:

```json
{
  "job_id": "job-1",
  "verse_id": "v-001",
  "subject_id": "s-001",
  "scope": "OT apocrypha",
  "lang": "de",
  "query": "Buch Henoch OT apocrypha",
  "sources": [
    {
      "url": "https://de.wikipedia.org/wiki/Buch_Henoch",
      "summary": "...",
      "content": "...",
      "file_info": {"path": "/tmp/xyz.md", "url": "http://127.0.0.1:7860/gradio_api/file=..."},
      "metadata": {"status_code": 200, "content_type": "text/html"},
      "request_id": "job-1",
      "trace_id": "trace-abc",
      "raw_text": "(optional)",
      "raw_path": "(optional)"
    }
  ],
  "summary": "...",
  "request_id": "job-1",
  "trace_id": "trace-abc"
}
```

Notes:
- `raw_text` and `raw_path` appear only when `--include-raw` or `INCLUDE_RAW=1`.
- `content` is kept for backward compatibility (same value as `summary`).

## CLI Options

- `--jobs-file <path>`: JSON or JSONL job file.
- `--out <path|->`: Write JSON/JSONL output or stdout when `-`.
- `--out-format <json|jsonl>`: Override format (otherwise inferred from file extension).
- `--skip-existing`: Skip jobs whose `job_id` already appears in output.
- `--concurrency <n>`: Parallel jobs (default `1`).
- `--include-raw`: Include raw tool text + raw file path in output.
- `--request-id`, `--trace-id`: Override correlation IDs.
- `--query`: Override search query in single run.

## Query Builder

If a job has no explicit `query`, it is built from:

- `subject` / `topic`
- `scope`
- `alias_hits` (or `aliases`)
- `verse_meta` (keywords, theme, type, context, etc.)

## MCP Tool Integration

The scraper MCP tool is called with:

- `request_id` / `trace_id`
- `allowlist`, `respect_robots`
- `cache_ttl`
- `max_chars` / `max_tokens`
- `user_agent` / `accept_language`

These are controlled by environment variables (see below).

## Environment Variables

Search:

- `SEARCH_CANDIDATE_LIMIT`
- `SEARCH_MAX_URLS`
- `SEARCH_MIN_TERM_HITS`
- `SEARCH_DENYLIST_DOMAINS` (comma-separated)
- `SEARCH_TERMS`
- `DDG_REGION`, `DDG_SAFESEARCH`, `DDG_BACKEND`
- `SEARXNG_URL`

Scraper:

- `SCRAPE_ALLOWLIST`
- `SCRAPE_RESPECT_ROBOTS`
- `SCRAPE_CACHE_TTL`
- `SCRAPE_MAX_CHARS`
- `SCRAPE_MAX_TOKENS`
- `SCRAPE_USER_AGENT`
- `SCRAPE_ACCEPT_LANGUAGE`
- `SCRAPE_RETURN_BASE64`

Output:

- `OUTPUT_JSON`
- `INCLUDE_RAW`

Retries:

- `TOOL_RETRIES`
- `TOOL_RETRY_BACKOFF`
- `TOOL_RETRY_MAX_SECONDS`

## Notes

- Parallel runs are safe. LM Studio will queue beyond its configured concurrency.
- Output is JSONL for large batch runs to avoid merge conflicts.
