# Copilot Instructions

## Build, Run, and Test

- **Install Dependencies**: `pip install -r requirements.txt`
- **Run Workflow**: `python agent_workflow.py "Your Topic"`
  - Default topic if argument omitted: "Buch Henoch"
- **Environment**:
  - Requires `.env` file or environment variables for `LM_API_TOKEN` (optional).
  - Depends on local services:
    - LM Studio: `http://localhost:1234/api/v1/chat`
    - MCP Server: `http://127.0.0.1:7860/gradio_api/mcp/sse`

## High-Level Architecture

This project implements a multi-agent research workflow using a local LLM (via LM Studio) and the Model Context Protocol (MCP).

1.  **LMStudioClient**: A custom `httpx`-based async client that handles:
    - OpenAI-compatible chat completions
    - Streaming response parsing (handling both standard and LM Studio specific events)
    - MCP integration via "ephemeral_mcp"
    - JSON mode enforcement

2.  **Workflow Stages (Agents)**:
    - **Agent 1 (Link Finder)**: Uses `DuckDuckGo` to find URLs and an LLM to select the most relevant ones.
    - **Agent 2 (Scraper & Validator)**: Uses an MCP tool (likely `scrape_url`) to fetch content and an LLM to validate relevance.
    - **Agent 3 (Summarizer)**: Synthesizes validated sources into a markdown report.

3.  **Persistence**:
    - Results are appended to `registry.jsonl` with timestamps.

## Key Conventions

- **Async/Await**: All agent interactions and network calls are asynchronous. Use `async def` and `await`.
- **Local LLM Optimization**: 
  - Code is designed for local inference (e.g., handling specific stream events like `tool_call.success`).
  - Uses `json_mode=True` for structured tasks (Planning).
- **Error Handling**:
  - The `LMStudioClient` manually parses Server-Sent Events (SSE).
  - Includes specific handling for `data: [DONE]` and JSON decode errors in streams.
- **MCP Usage**:
  - MCP servers are defined in the `integrations` payload passed to the chat endpoint.
  - The client expects the server to handle tool execution and return `tool_call.success` events in the stream.
