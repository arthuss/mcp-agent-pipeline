import argparse
import asyncio
import json
import os
import random
import re
import httpx
import time
import uuid
from datetime import datetime
from urllib.parse import urlparse
from dotenv import load_dotenv

try:
    from ddgs import DDGS  # preferred
    _DDGS_SOURCE = "ddgs"
except Exception:
    from duckduckgo_search import DDGS  # fallback (deprecated)
    _DDGS_SOURCE = "duckduckgo_search"

load_dotenv()

# --- CONFIGURATION ---
def _env_int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, str(default)))
    except (TypeError, ValueError):
        return default


def _env_float(name: str, default: float) -> float:
    try:
        return float(os.getenv(name, str(default)))
    except (TypeError, ValueError):
        return default

LM_STUDIO_URL = "http://localhost:1234/api/v1/chat"
LM_MODELS_URL = "http://localhost:1234/v1/models"
LM_API_TOKEN = os.getenv("LM_API_TOKEN", "lm-studio")
MCP_SERVER_URL = os.getenv("MCP_SERVER_URL", "http://127.0.0.1:7860/gradio_api/mcp/sse")
MCP_INTEGRATION_TYPE = os.getenv("MCP_INTEGRATION_TYPE", "ephemeral_mcp")
MCP_SERVER_LABEL = os.getenv("MCP_SERVER_LABEL", "local-scraper")
MODEL_ID = "local-model" # Fallback, autodetection preferred
REGISTRY_FILE = "registry.jsonl"
SEARXNG_URL = os.getenv("SEARXNG_URL", "http://127.0.0.1:8080/search")
DDG_REGION = os.getenv("DDG_REGION", "de-de")
DDG_SAFESEARCH = os.getenv("DDG_SAFESEARCH", "moderate")
DDG_BACKEND = os.getenv("DDG_BACKEND", "auto")
SEARCH_CANDIDATE_LIMIT = _env_int("SEARCH_CANDIDATE_LIMIT", 10)
SEARCH_MAX_URLS = _env_int("SEARCH_MAX_URLS", 5)
SEARCH_MIN_TERM_HITS = _env_int("SEARCH_MIN_TERM_HITS", 1)
SEARCH_DENYLIST_DOMAINS = os.getenv("SEARCH_DENYLIST_DOMAINS", "")
SEARCH_TERMS = os.getenv("SEARCH_TERMS", "")

SCRAPE_ALLOWLIST = os.getenv("SCRAPE_ALLOWLIST", "")
SCRAPE_RESPECT_ROBOTS = os.getenv("SCRAPE_RESPECT_ROBOTS", "0") == "1"
SCRAPE_CACHE_TTL = _env_int("SCRAPE_CACHE_TTL", 0)
SCRAPE_MAX_CHARS = _env_int("SCRAPE_MAX_CHARS", 0)
SCRAPE_MAX_TOKENS = _env_int("SCRAPE_MAX_TOKENS", 0)
SCRAPE_USER_AGENT = os.getenv("SCRAPE_USER_AGENT", "")
SCRAPE_ACCEPT_LANGUAGE = os.getenv("SCRAPE_ACCEPT_LANGUAGE", "")
SCRAPE_RETURN_BASE64 = os.getenv("SCRAPE_RETURN_BASE64", "0") == "1"
INCLUDE_RAW = os.getenv("INCLUDE_RAW", "0") == "1"

TOOL_RETRIES = _env_int("TOOL_RETRIES", 2)
TOOL_RETRY_BACKOFF = _env_float("TOOL_RETRY_BACKOFF", 1.5)
TOOL_RETRY_MAX_SECONDS = _env_float("TOOL_RETRY_MAX_SECONDS", 8.0)

OUTPUT_JSON = os.getenv("OUTPUT_JSON", "")

# --- LM STUDIO CLIENT ---
class LMStudioClient:
    def __init__(self, base_url, api_key):
        self.base_url = base_url
        self.headers = {
            "Authorization": f"Bearer {api_key}",
            "Content-Type": "application/json"
        }
        self.last_response_id = None
        self.model_id = MODEL_ID

    async def resolve_model(self):
        """Auto-detect the currently loaded model in LM Studio."""
        async with httpx.AsyncClient() as client:
            try:
                # Use a short timeout to fail fast if not reachable
                resp = await client.get(LM_MODELS_URL, headers=self.headers, timeout=2.0)
                if resp.status_code == 200:
                    data = resp.json()
                    if data.get("data"):
                        # Usually the first model in the list is the one loaded
                        self.model_id = data["data"][0]["id"]
                        print(f"🤖 Auto-detected Model: {self.model_id}")
                    else:
                        print("⚠️ No models found in /v1/models response.")
                else:
                    print(f"⚠️ Could not detect model (Status {resp.status_code})")
            except Exception as e:
                print(f"⚠️ Model detection failed: {e}")

    async def chat(self, user_input, model=None, integrations=None, stream=True, temperature=0.7, json_mode=False, use_state=False, return_tool_calls=False):
        """
        Sends a chat request to LM Studio's stateful /api/v1/chat endpoint.
        """
        # Use detected model if none specified
        target_model = model if model else self.model_id

        payload = {
            "model": target_model,
            "input": user_input,
            "stream": stream,
            "temperature": temperature,
        }
        
        if integrations:
            payload["integrations"] = integrations
            
        if use_state and self.last_response_id:
            payload["previous_response_id"] = self.last_response_id
        
        async with httpx.AsyncClient(timeout=120.0) as client:
            try:
                async with client.stream("POST", self.base_url, headers=self.headers, json=payload) as response:
                    if response.status_code != 200:
                        error_text = await response.aread()
                        print(f"❌ API Error {response.status_code}: {error_text.decode('utf-8')}")
                        print(f"DEBUG: Payload was: {json.dumps(payload, indent=2)}")
                        return None

                    full_content = ""
                    tool_calls = []
                    print(f"🤖 ({target_model}) ", end="", flush=True)

                    async for line in response.aiter_lines():
                        if not line:
                            continue
                        # Accept both "data:" and "data: " SSE formats
                        if not line.startswith("data:"):
                            continue
                        
                        data_str = line[5:].lstrip()
                        if data_str == "[DONE]":
                            break
                        
                        try:
                            data = json.loads(data_str)
                            
                            if "result" in data and "response_id" in data["result"]:
                                self.last_response_id = data["result"]["response_id"]

                            event_type = data.get("type") 
                            
                            if event_type in ("message.delta", "output_text.delta", "response.output_text.delta"):
                                content = data.get("content", "") or data.get("delta", "")
                                if content:
                                    print(content, end="", flush=True)
                                    full_content += content
                            elif event_type in ("message", "message.completed", "response.output_text"):
                                content = data.get("content", "")
                                if content:
                                    print(content, end="", flush=True)
                                    full_content += content
                            
                            elif event_type == "tool_call.success":
                                tool_name = data.get("tool") or data.get("name") or data.get("tool_name")
                                # Print usage but don't dump huge content
                                print(f"\n🛠️  Tool Used: {tool_name}", end="", flush=True)
                            elif event_type and event_type.startswith("tool_"):
                                tool_name = data.get("tool") or data.get("name") or data.get("tool_name")
                                print(f"\n🛠️  Tool Event: {event_type} ({tool_name})", end="", flush=True)
                                
                            elif event_type == "error":
                                print(f"\n❌ Stream Error: {data.get('error')}")

                            elif event_type == "chat.end":
                                if "result" in data and "response_id" in data["result"]:
                                    self.last_response_id = data["result"]["response_id"]
                                if return_tool_calls and "result" in data:
                                    output_items = data["result"].get("output") or []
                                    for item in output_items:
                                        if isinstance(item, dict) and item.get("type") == "tool_call":
                                            tool_calls.append(item)

                        except json.JSONDecodeError:
                            pass
                    
                    print() 
                    return (full_content, tool_calls) if return_tool_calls else full_content

            except httpx.ConnectError:
                print("❌ Could not connect to LM Studio. Is it running on port 1234?")
                return (None, []) if return_tool_calls else None

# --- HELPERS ---
def _parse_env_list(value: str) -> list[str]:
    if not value:
        return []
    return [v.strip().lower() for v in value.split(",") if v.strip()]


def _normalize_result(item) -> dict:
    if isinstance(item, str):
        return {"url": item, "title": "", "snippet": ""}
    if isinstance(item, dict):
        return {
            "url": item.get("href") or item.get("url") or item.get("link"),
            "title": item.get("title", "") or "",
            "snippet": item.get("body", "") or item.get("content", "") or "",
        }
    return {"url": "", "title": "", "snippet": ""}


def _get_search_terms(topic: str) -> list[str]:
    source = SEARCH_TERMS or topic
    terms = [t.lower() for t in re.findall(r"[A-Za-z0-9]+", source)]
    return [t for t in terms if len(t) >= 3]


def _collect_strings(value) -> list[str]:
    items: list[str] = []
    if value is None:
        return items
    if isinstance(value, str):
        return [value]
    if isinstance(value, (int, float, bool)):
        return [str(value)]
    if isinstance(value, list):
        for v in value:
            items.extend(_collect_strings(v))
        return items
    if isinstance(value, dict):
        for v in value.values():
            items.extend(_collect_strings(v))
        return items
    return items


def _build_query(job: dict) -> str:
    if not isinstance(job, dict):
        return str(job)
    if job.get("query"):
        return str(job.get("query"))

    subject = job.get("subject") or job.get("topic") or job.get("title") or ""
    scope = job.get("scope") or ""

    alias_hits = job.get("alias_hits") or job.get("aliases") or []
    alias_terms = []
    for item in _collect_strings(alias_hits):
        if item and len(item) >= 3:
            alias_terms.append(item)

    verse_meta = job.get("verse_meta") or {}
    meta_terms = []
    if isinstance(verse_meta, dict):
        for key in ("genre", "type", "theme", "keywords", "context", "gloss", "summary"):
            if key in verse_meta:
                meta_terms.extend(_collect_strings(verse_meta.get(key)))
    else:
        meta_terms.extend(_collect_strings(verse_meta))

    parts = [subject, scope]
    for term in alias_terms:
        if term not in parts:
            parts.append(term)
        if len(parts) >= 5:
            break
    for term in meta_terms:
        if term not in parts:
            parts.append(term)
        if len(parts) >= 7:
            break

    parts = [p for p in parts if p]
    if not parts:
        return ""
    return " ".join(dict.fromkeys(parts))


def _job_identity(job: dict) -> tuple[str, str | None, str | None]:
    job_id = job.get("job_id") or job.get("id") or uuid.uuid4().hex
    request_id = job.get("request_id") or job_id
    trace_id = job.get("trace_id")
    return str(job_id), str(request_id), str(trace_id) if trace_id else None


def _log_job(job_id: str, message: str) -> None:
    stamp = datetime.now().strftime("%H:%M:%S")
    print(f"[{stamp}] [{job_id}] {message}")


def _detect_out_format(path: str | None, explicit: str | None) -> str | None:
    if not path and not explicit:
        return None
    if explicit:
        return explicit.lower()
    if path and path.lower().endswith(".jsonl"):
        return "jsonl"
    return "json"


def _load_existing_job_ids(path: str, fmt: str) -> set[str]:
    if not path or not os.path.exists(path):
        return set()
    ids: set[str] = set()
    try:
        if fmt == "jsonl":
            with open(path, "r", encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        obj = json.loads(line)
                        if isinstance(obj, dict) and obj.get("job_id"):
                            ids.add(str(obj["job_id"]))
                    except json.JSONDecodeError:
                        continue
        else:
            with open(path, "r", encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, list):
                for obj in data:
                    if isinstance(obj, dict) and obj.get("job_id"):
                        ids.add(str(obj["job_id"]))
            elif isinstance(data, dict):
                for obj in data.get("jobs", []):
                    if isinstance(obj, dict) and obj.get("job_id"):
                        ids.add(str(obj["job_id"]))
    except Exception:
        return ids
    return ids


async def _write_job_output(path: str, fmt: str, payload: dict, lock: asyncio.Lock | None = None) -> None:
    if not path:
        return
    if lock:
        async with lock:
            await _write_job_output(path, fmt, payload, lock=None)
        return
    if fmt == "jsonl":
        with open(path, "a", encoding="utf-8") as f:
            f.write(json.dumps(payload, ensure_ascii=False) + "\n")
        return

    # json (array) output
    data = []
    if os.path.exists(path):
        try:
            with open(path, "r", encoding="utf-8") as f:
                existing = json.load(f)
            if isinstance(existing, list):
                data = existing
            elif isinstance(existing, dict) and isinstance(existing.get("jobs"), list):
                data = existing["jobs"]
        except Exception:
            data = []
    data.append(payload)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)


def _term_hits(text: str, terms: list[str]) -> int:
    if not terms:
        return 0
    text_lower = text.lower()
    return sum(1 for t in set(terms) if t in text_lower)


def _filter_search_results(results, topic: str) -> list[str]:
    denylist = _parse_env_list(SEARCH_DENYLIST_DOMAINS)
    terms = _get_search_terms(topic)
    filtered: list[str] = []
    seen = set()

    for item in results or []:
        norm = _normalize_result(item)
        url = norm.get("url") or ""
        if not url:
            continue
        if url in seen:
            continue
        netloc = urlparse(url).netloc.lower()
        if any(netloc == d or netloc.endswith(f".{d}") for d in denylist):
            continue
        if SEARCH_MIN_TERM_HITS > 0 and terms:
            haystack = " ".join([url, norm.get("title", ""), norm.get("snippet", "")])
            if _term_hits(haystack, terms) < SEARCH_MIN_TERM_HITS:
                continue
        seen.add(url)
        filtered.append(url)

    if not filtered and results:
        # Fallback to raw URLs if filters are too strict
        for item in results:
            norm = _normalize_result(item)
            url = norm.get("url") or ""
            if url and url not in seen:
                filtered.append(url)
                seen.add(url)

    return filtered[:SEARCH_MAX_URLS]


def _strip_code_fences(text: str) -> str:
    return text.replace("```json", "").replace("```", "").strip()


def _extract_json_object(text: str) -> dict | None:
    start = text.find("{")
    if start == -1:
        return None
    depth = 0
    for idx in range(start, len(text)):
        ch = text[idx]
        if ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                candidate = text[start : idx + 1]
                try:
                    return json.loads(candidate)
                except json.JSONDecodeError:
                    return None
    return None


def _parse_json_from_text(text: str) -> dict | None:
    if not text:
        return None
    cleaned = _strip_code_fences(text)
    try:
        return json.loads(cleaned)
    except json.JSONDecodeError:
        return _extract_json_object(cleaned)


def _pick_tool_call(tool_calls: list, url: str, tool_name: str):
    for call in tool_calls or []:
        if call.get("type") != "tool_call":
            continue
        name = call.get("tool") or call.get("name") or call.get("tool_name")
        if name != tool_name:
            continue
        args = call.get("arguments") or {}
        if not url or args.get("url") == url:
            return call
    return tool_calls[0] if tool_calls else None


def _parse_tool_output(tool_call) -> tuple[str, dict | None, dict | None]:
    if not tool_call:
        return "", None, None
    output = tool_call.get("output")
    if isinstance(output, str):
        try:
            output = json.loads(output)
        except json.JSONDecodeError:
            output = [output]

    text_parts: list[str] = []
    file_info: dict | None = None
    metadata: dict | None = None

    if isinstance(output, list):
        for part in output:
            if isinstance(part, dict):
                if "text" in part:
                    text = part.get("text") or ""
                    try:
                        parsed = json.loads(text)
                        if isinstance(parsed, dict) and (
                            "status_code" in parsed or "content_type" in parsed or "mode" in parsed
                        ):
                            metadata = parsed
                            continue
                    except json.JSONDecodeError:
                        pass
                    if text:
                        text_parts.append(text)
                elif "path" in part:
                    file_info = part
                elif "data" in part and isinstance(part["data"], dict):
                    metadata = part["data"]
            elif isinstance(part, str):
                text_parts.append(part)
    elif isinstance(output, dict):
        metadata = output

    return "\n".join([t for t in text_parts if t]).strip(), file_info, metadata


def _is_retryable(meta: dict | None) -> bool:
    if not meta:
        return True
    status = meta.get("status_code")
    if isinstance(status, int) and status in {408, 429, 500, 502, 503, 504}:
        return True
    err = (meta.get("error") or "").lower()
    retry_signals = ["timeout", "temporar", "connection", "reset", "rate"]
    return any(sig in err for sig in retry_signals)


def _meta_is_usable(meta: dict | None) -> bool:
    if not meta:
        return True
    if meta.get("error"):
        return False
    status = meta.get("status_code")
    if isinstance(status, int) and status >= 400:
        return False
    content_type = (meta.get("content_type") or "").lower()
    if content_type and not (
        "text/html" in content_type
        or "text/plain" in content_type
        or "application/pdf" in content_type
    ):
        return False
    return True


def _backoff_seconds(attempt: int) -> float:
    delay = min(TOOL_RETRY_BACKOFF ** attempt, TOOL_RETRY_MAX_SECONDS)
    jitter = random.uniform(0.7, 1.3)
    return delay * jitter


def _parse_summary(text: str) -> str | None:
    if not text:
        return None
    cleaned = text.strip()
    if cleaned.upper().startswith("SKIP"):
        return None
    if "SUMMARY:" in cleaned:
        return cleaned.split("SUMMARY:", 1)[1].strip()
    parsed = _parse_json_from_text(cleaned)
    if isinstance(parsed, dict):
        summary = parsed.get("summary") or parsed.get("content")
        if isinstance(summary, str):
            return summary.strip()
    return cleaned if cleaned else None


def _safe_write_json(path: str, data: dict) -> None:
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)


def _read_jobs(path: str) -> list[dict]:
    if not path:
        return []
    if path.lower().endswith(".jsonl"):
        jobs = []
        with open(path, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    obj = json.loads(line)
                    if isinstance(obj, dict):
                        jobs.append(obj)
                except json.JSONDecodeError:
                    continue
        return jobs
    with open(path, "r", encoding="utf-8") as f:
        data = json.load(f)
    if isinstance(data, list):
        return [d for d in data if isinstance(d, dict)]
    if isinstance(data, dict):
        if isinstance(data.get("jobs"), list):
            return [d for d in data["jobs"] if isinstance(d, dict)]
    return []


def _compact_args(args: dict) -> dict:
    compacted = {}
    for k, v in args.items():
        if v is None:
            continue
        if isinstance(v, str) and v.strip() == "":
            continue
        compacted[k] = v
    return compacted

# --- AGENTS ---

def _extract_urls(results):
    urls = []
    for r in results or []:
        url = r.get("href") or r.get("url") or r.get("link")
        if url and url not in urls:
            urls.append(url)
    return urls

def _ddgs_text(query: str, max_results: int):
    ddgs = DDGS()
    try:
        return ddgs.text(
            query,
            max_results=max_results,
            region=DDG_REGION,
            safesearch=DDG_SAFESEARCH,
            backend=DDG_BACKEND,
        )
    except TypeError:
        # fallback for older duckduckgo_search signature
        return ddgs.text(query, max_results=max_results)

async def _searxng_text(query: str, max_results: int):
    params = {
        "q": query,
        "format": "json",
    }
    async with httpx.AsyncClient(timeout=10.0) as client:
        resp = await client.get(SEARXNG_URL, params=params)
        resp.raise_for_status()
        data = resp.json()
        results = data.get("results", [])
        return results[:max_results]

async def agent1_link_finder(client: LMStudioClient, topic: str, search_query: str | None = None):
    print(f"\n🚀 --- Agent 1: LinkFinder (Topic: {topic}) ---")
    
    print("🔍 Searching DuckDuckGo...")
    urls = []
    query = search_query or topic
    
    # Retry logic for DDG
    for attempt in range(3):
        try:
            results = _ddgs_text(query, max_results=SEARCH_CANDIDATE_LIMIT)
            urls = _filter_search_results(results, query)
            if urls:
                print(f"Found {len(urls)} URLs via {_DDGS_SOURCE} (filtered).")
                break
            else:
                print("Found 0 URLs, retrying...")
                time.sleep(1)
        except Exception as e:
            print(f"Search attempt {attempt+1} failed: {e}")
            time.sleep(2)
            
    if not urls:
        print("🔍 DuckDuckGo empty. Trying SearXNG...")
        try:
            results = await _searxng_text(query, max_results=SEARCH_CANDIDATE_LIMIT)
            urls = _filter_search_results(results, query)
            if urls:
                print(f"Found {len(urls)} URLs via SearXNG (filtered).")
        except Exception as e:
            print(f"SearXNG search failed: {e}")

    if not urls:
        print("❌ Search failed completely. Switching to fallback URLs for testing.")
        urls = [
            "https://de.wikipedia.org/wiki/Henochbuch_(oder_Erster_Henoch)",
            "https://www.bibelwissenschaft.de/stichwort/21028/"
        ]

    # Planning
    prompt = f"""
    You are a Research Planner.
    Topic: {topic}
    Search Query: {query}
    URLs found: {json.dumps(urls)}

    Task: Select the best URLs (max 3) for deep research.
    Only choose from the URLs provided above.

    Return strictly valid JSON (no code fences, no extra text) with:
    {{
        "topic": "{topic}",
        "urls": ["url1", "url2"],
        "must_include": ["keyword1"]
    }}
    """
    
    client.last_response_id = None 
    response_text = await client.chat(prompt, temperature=0.2)
    if not response_text: return None
    
    plan = _parse_json_from_text(response_text)
    if not plan or not isinstance(plan, dict):
        print("❌ Agent 1 failed to produce JSON.")
        return {"urls": urls[:3], "topic": topic, "must_include": []}

    plan_urls = plan.get("urls")
    if not isinstance(plan_urls, list) or not plan_urls:
        plan["urls"] = urls[:3]
    else:
        # keep only provided URLs and cap to 3
        provided = set(urls)
        cleaned = [u for u in plan_urls if isinstance(u, str) and u in provided]
        plan["urls"] = cleaned[:3] if cleaned else urls[:3]

    plan["topic"] = plan.get("topic") or topic
    plan["query"] = plan.get("query") or query
    if "must_include" not in plan or not isinstance(plan.get("must_include"), list):
        plan["must_include"] = []
    return plan

async def agent2_scraper_validator(client: LMStudioClient, plan: dict, request_id: str | None, trace_id: str | None, include_raw: bool):
    print(f"\n🕵️  --- Agent 2: Scrape & Validate ---")
    
    urls = plan.get("urls", [])
    valid_sources = []
    
    integrations = [{
        "type": MCP_INTEGRATION_TYPE,
        "server_label": MCP_SERVER_LABEL,
        "server_url": MCP_SERVER_URL,
    }]

    for url in urls:
        print(f"\n⬇️  Processing: {url}")

        scrape_args = _compact_args({
            "url": url,
            "request_id": request_id,
            "trace_id": trace_id,
            "max_chars": SCRAPE_MAX_CHARS,
            "max_tokens": SCRAPE_MAX_TOKENS,
            "user_agent": SCRAPE_USER_AGENT,
            "accept_language": SCRAPE_ACCEPT_LANGUAGE,
            "cache_ttl": SCRAPE_CACHE_TTL,
            "allowlist": SCRAPE_ALLOWLIST,
            "respect_robots": SCRAPE_RESPECT_ROBOTS,
            "return_base64": SCRAPE_RETURN_BASE64,
        })

        prompt = f"""
        You are a Content Validator.
        1. Use the tool `scrape_website_content` with these arguments:
        {json.dumps(scrape_args, ensure_ascii=False)}
        2. Validate if the content is relevant to: "{plan.get('topic')}"
        3. If relevant, output a short summary.

        Output format (strict JSON, no code fences):
        {{"relevant": true/false, "summary": "one short paragraph"}}
        """

        response_text = None
        tool_calls = []
        tool_meta = None
        tool_text = ""

        for attempt in range(TOOL_RETRIES + 1):
            client.last_response_id = None
            response_text, tool_calls = await client.chat(
                prompt,
                integrations=integrations,
                temperature=0.0,
                return_tool_calls=True
            )

            tool_call = _pick_tool_call(tool_calls, url, "scrape_website_content")
            tool_text, file_info, tool_meta = _parse_tool_output(tool_call)

            if tool_meta and not _meta_is_usable(tool_meta) and _is_retryable(tool_meta) and attempt < TOOL_RETRIES:
                await asyncio.sleep(_backoff_seconds(attempt))
                continue
            if response_text is None and attempt < TOOL_RETRIES:
                await asyncio.sleep(_backoff_seconds(attempt))
                continue
            break

        if tool_meta and not _meta_is_usable(tool_meta):
            continue

        summary = None
        parsed = _parse_json_from_text(response_text or "")
        if isinstance(parsed, dict):
            if parsed.get("relevant") is False:
                summary = None
            else:
                summary = parsed.get("summary")
        if not summary:
            summary = _parse_summary(response_text or "")
        if not summary and tool_text:
            summary = _parse_summary(tool_text)

        if summary:
            source_entry = {
                "url": url,
                "summary": summary,
                "content": summary,
                "metadata": tool_meta or {},
                "file_info": file_info,
                "request_id": request_id,
                "trace_id": trace_id
            }
            if include_raw:
                source_entry["raw_text"] = tool_text
                if file_info and isinstance(file_info, dict):
                    source_entry["raw_path"] = file_info.get("path") or file_info.get("url")
            valid_sources.append(source_entry)
            
    return valid_sources

async def agent3_summarizer(client: LMStudioClient, sources: list, topic: str, request_id: str | None, trace_id: str | None):
    print(f"\n📝 --- Agent 3: Summarizer ---")
    
    if not sources:
        print("No valid sources to summarize.")
        return

    combined_text = "\n\n".join([
        f"Source ({s.get('url')}):\n{(s.get('summary') or s.get('content') or '')}"
        for s in sources
    ])
    
    prompt = f"""
    You are an expert technical writer.
    Topic: {topic}
    
    Synthesize the following validated information into a cohesive, markdown-formatted report.
    
    {combined_text}
    """
    
    client.last_response_id = None
    summary = await client.chat(prompt, temperature=0.2)
    
    entry = {
        "timestamp": datetime.now().isoformat(),
        "request_id": request_id,
        "trace_id": trace_id,
        "topic": topic,
        "summary": summary,
        "sources": [
            {
                "url": s.get("url"),
                "metadata": s.get("metadata", {}),
                "file_info": s.get("file_info"),
                "request_id": s.get("request_id"),
                "trace_id": s.get("trace_id")
            }
            for s in sources
        ]
    }
    
    with open(REGISTRY_FILE, "a", encoding="utf-8") as f:
        f.write(json.dumps(entry) + "\n")
    
    print(f"\n✅ Saved to {REGISTRY_FILE}")
    return summary

# --- MAIN WORKFLOW ---

async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("topic", nargs="?", default="Buch Henoch")
    parser.add_argument("--request-id", dest="request_id", default=None)
    parser.add_argument("--trace-id", dest="trace_id", default=None)
    parser.add_argument("--out", dest="out_path", default=None)
    parser.add_argument("--jobs-file", dest="jobs_file", default=None)
    parser.add_argument("--out-format", dest="out_format", default=None)
    parser.add_argument("--skip-existing", dest="skip_existing", action="store_true")
    parser.add_argument("--concurrency", dest="concurrency", type=int, default=1)
    parser.add_argument("--include-raw", dest="include_raw", action="store_true")
    parser.add_argument("--query", dest="query", default=None)
    args = parser.parse_args()

    topic = args.topic
    request_id = args.request_id or os.getenv("REQUEST_ID") or uuid.uuid4().hex
    trace_id = args.trace_id or os.getenv("TRACE_ID")
    out_path = args.out_path or OUTPUT_JSON or None
    include_raw = args.include_raw or INCLUDE_RAW

    client = LMStudioClient(LM_STUDIO_URL, LM_API_TOKEN)
    
    # Auto-detect loaded model
    await client.resolve_model()

    if args.jobs_file:
        jobs = _read_jobs(args.jobs_file)
        if not jobs:
            print("❌ No jobs found.")
            return
        out_format = _detect_out_format(out_path, args.out_format)
        if args.skip_existing and not out_path:
            print("⚠️ --skip-existing ignored (no --out path).")
            args.skip_existing = False
        existing_ids = _load_existing_job_ids(out_path, out_format) if args.skip_existing and out_path else set()
        lock = asyncio.Lock() if out_path else None

        sem = asyncio.Semaphore(max(1, args.concurrency))

        async def process_job(job: dict):
            job_id, job_req_id, job_trace = _job_identity(job)
            if args.skip_existing and job_id in existing_ids:
                _log_job(job_id, "SKIP existing")
                return None
            async with sem:
                _log_job(job_id, "START")
                job_topic = job.get("subject") or job.get("topic") or job.get("title") or job.get("query") or job_id
                job_query = args.query or _build_query(job) or job_topic

                plan = await agent1_link_finder(client, job_topic, search_query=job_query)
                if not plan:
                    _log_job(job_id, "NO PLAN")
                    return None
                plan["request_id"] = job_req_id
                plan["trace_id"] = job_trace

                sources = await agent2_scraper_validator(client, plan, job_req_id, job_trace, include_raw=include_raw)
                if not sources:
                    _log_job(job_id, "NO SOURCES")
                    sources = []

                summary = None
                if sources:
                    summary = await agent3_summarizer(client, sources, job_topic, job_req_id, job_trace)

                result = {
                    "job_id": job_id,
                    "verse_id": job.get("verse_id"),
                    "subject_id": job.get("subject_id"),
                    "scope": job.get("scope"),
                    "lang": job.get("lang"),
                    "query": job_query,
                    "sources": sources,
                    "summary": summary,
                    "request_id": job_req_id,
                    "trace_id": job_trace
                }
                if out_path and out_format:
                    await _write_job_output(out_path, out_format, result, lock)
                _log_job(job_id, "DONE")
                return result

        results = await asyncio.gather(*(process_job(j) for j in jobs))
        if not out_path:
            # print combined if no output file
            combined = [r for r in results if r]
            if combined:
                print(json.dumps(combined, ensure_ascii=False))
        return

    # Single-run mode
    query = args.query or topic
    plan = await agent1_link_finder(client, topic, search_query=query)
    if not plan:
        return
    plan["request_id"] = request_id
    plan["trace_id"] = trace_id

    sources = await agent2_scraper_validator(client, plan, request_id, trace_id, include_raw=include_raw)
    if not sources:
        print("❌ No valid sources found.")
        sources = []

    summary = None
    if sources:
        summary = await agent3_summarizer(client, sources, topic, request_id, trace_id)

    run_result = {
        "job_id": None,
        "verse_id": None,
        "subject_id": None,
        "scope": None,
        "lang": None,
        "query": query,
        "sources": sources,
        "summary": summary,
        "request_id": request_id,
        "trace_id": trace_id
    }

    if out_path:
        out_format = _detect_out_format(out_path, args.out_format) or "json"
        if out_path == "-":
            print(json.dumps(run_result, ensure_ascii=False))
        else:
            await _write_job_output(out_path, out_format, run_result, asyncio.Lock())
            print(f"🧾 Wrote run output to {out_path}")
    else:
        print(json.dumps(run_result, ensure_ascii=False))

if __name__ == "__main__":
    asyncio.run(main())
