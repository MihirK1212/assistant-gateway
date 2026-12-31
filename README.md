# Assistant Gateway

Assistant Gateway provides an AI chat interface for existing REST APIs. It accepts messages through FastAPI, manages conversation history, and runs an agent that calls backend endpoints through typed tools. Agent execution runs in the API process (`sync`) or on Celery workers (`background`).

[![PyPI version](https://img.shields.io/pypi/v/assistant-gateway)](https://pypi.org/project/assistant-gateway/)
[![Python](https://img.shields.io/pypi/pyversions/assistant-gateway)](https://pypi.org/project/assistant-gateway/)

Install from [PyPI](https://pypi.org/project/assistant-gateway/0.1.0/):

```bash
pip install assistant-gateway
```

For the calculator example (Streamlit UI and related deps):

```bash
pip install "assistant-gateway[examples]"
```

From this repo:

```bash
pip install -e .
# or: pip install -e ".[examples]"
```

[Calculator example walkthrough](https://drive.google.com/file/d/1baSkhkRtuswcT7CsExEwq6yUt917eNYc/view?usp=sharing)

![Agent calling a calculator endpoint through a REST tool](screenshots/AssistantGateway_Screenshot1.png)

![Chat interface with synchronous and background execution](screenshots/AssistantGateway_Screenshot2.png)

---

## Concepts

| Term | Meaning |
| --- | --- |
| **Agent** | Implements `Agent.run(interactions, input_overrides) -> AgentOutput`. Subclass `ClaudeBaseAgent` to use the built-in Claude integration. |
| **Tool** | Named asynchronous callable with optional Pydantic input and output models. `RESTTool` wraps a backend endpoint. |
| **Chat** | Conversation associated with one `agent_name`, including user inputs and assistant outputs. |
| **Task** | One agent run for a user message. States: `pending` → `in_progress` → `completed`, `failed`, or `interrupted`. |
| **`run_mode`** | Execution mode. `sync` waits for the response. `background` queues the run and returns a task with HTTP `202`. |
| **`queue_id`** | Celery queue for background execution. The example uses `high`, `medium`, and `low`. |
| **`input_overrides`** | Tool inputs supplied at runtime. The `__global__` key applies to all tools. A tool name key applies only to that tool. |
| **`backend_url`** | Base URL required by `RESTTool`. Supply it through `input_overrides`, for example `{"__global__": {"backend_url": "http://127.0.0.1:5000"}}`. |

Tool inputs are merged in this order, with later values taking precedence:

1. Model-generated arguments
2. `input_overrides["__global__"]`
3. Tool-specific `input_overrides`
4. `tool_level_input_overrides` defined by the tool author

---

## Architecture

```mermaid
flowchart TD
    client["Client (Streamlit / HTTP)"] --> api["FastAPI<br/>Chats, messages, tasks, and events"]
    api --> orchestrator["ConversationOrchestrator<br/>Redis lock per chat<br/>ChatStore (file or memory)<br/>AgentTaskManager → clauq-btm"]

    orchestrator -->|sync| inline["Agent.run()<br/>API process"]
    orchestrator -->|background| redis[("Redis task queue")]
    redis --> worker["Celery worker"]
    worker --> background["Agent.run()<br/>Worker process"]

    inline --> sdk["Claude SDK + MCP tools"]
    background --> sdk
    sdk --> tool["RESTTool"]
    tool --> backend["Backend REST API"]
```

---

## Configuration

The runner loads a JSON configuration file. Components can be configured inline or referenced by Python import strings where supported.

```json
{
  "agents": {
    "calculator": "myapp.agent:build_calculator_agent"
  },
  "chat_store": {
    "type": "file_system",
    "config": { "file_path": "chat_store/chats.json" }
  },
  "clauq_btm": {
    "redis_url": "redis://localhost:6379",
    "celery_app_name": "assistant_gateway",
    "default_queues": ["high", "medium", "low"]
  },
  "lock_manager_redis_url": "redis://localhost:6379",
  "rest_api": {
    "type": "fast_api",
    "config": {
      "app": "myapp.app:app",
      "api_prefix": "/api/v1",
      "router_tags": ["assistant"]
    }
  }
}
```

| Key | Role |
| --- | --- |
| `agents` | Maps each agent name to a factory that takes no arguments and returns an `Agent`. |
| `chat_store` | Conversation storage. Accepts a `file_system` configuration or an import path to a store instance or factory. Defaults to in-memory storage. |
| `clauq_btm` | Task manager configuration, required by both the API server and Celery workers. |
| `lock_manager_redis_url` | Redis connection for distributed chat locking. Omit only for local, single-process use. |
| `rest_api` | FastAPI application and routing configuration. The runner mounts the assistant router on the supplied app. |

Import strings use the format `"package.module:factory_or_instance"`. Relative `file_path` values resolve from the runner's working directory.

Additional configuration examples are available in `src/python/assistant_gateway/runner/samples.json`.

---

## Runner

Installing the package provides the `assistant-gateway` CLI. Run the API server and Celery worker as separate processes.

```bash
# API server (default http://127.0.0.1:8000)
assistant-gateway --config path/to/config.json --fastapi

# Celery worker (needed for run_mode=background)
assistant-gateway --config path/to/config.json --celery
```

Common options:

- API server: `--host`, `--port`, `--no-reload`
- Working directory: `--working-dir`
- Celery worker: `--celery-pool`, `--celery-concurrency`, `--celery-loglevel`

`--fastapi` and `--celery` are mutually exclusive. Both modes require `clauq_btm` configuration. API mode also requires `rest_api`.

The CLI can also be invoked as a Python module:

```bash
python -m assistant_gateway.runner.launcher --config path/to/config.json --fastapi
```

---

## HTTP API

All paths below are relative to the configured `api_prefix`, such as `/api/v1`.

| Method | Path | Purpose |
| --- | --- | --- |
| `POST` | `/chats` | Create a chat. The request body requires `user_id` and `agent_name`. |
| `GET` | `/chats/{chat_id}` | Retrieve chat metadata |
| `GET` | `/chats/{chat_id}/interactions` | Retrieve conversation history in order |
| `POST` | `/chats/{chat_id}/messages` | Send a message |
| `GET` | `/chats/{chat_id}/tasks/{task_id}` | Retrieve task status and result |
| `WS` | `/events?queue_id=` | Subscribe to task events, optionally filtered by queue |

Example request body for `POST /chats/{chat_id}/messages`:

```json
{
  "content": "fetch the mihir custom series for 28",
  "run_mode": "sync",
  "queue_id": "low",
  "input_overrides": {
    "__global__": { "backend_url": "http://127.0.0.1:5000" }
  }
}
```

Response behavior:

- `sync` returns HTTP `200` with `assistant_response`.
- `background` returns HTTP `202` with a `task`.
- Concurrent writes to the same chat return HTTP `409`.

---

## Calculator example

The example connects a Streamlit chat interface to a calculator REST API through the gateway. It uses four application processes: the calculator API, gateway API, Celery worker, and Streamlit UI. Redis must also be running.

### Prerequisites

- Python 3.11 or later
- Redis running on `localhost:6379`
- An Anthropic API key

### Installation

```bash
cd /path/to/assistant-gateway
python -m venv .venv
source .venv/bin/activate
pip install -e ".[examples]"

export ANTHROPIC_API_KEY=sk-ant-...
# optional: put the same key in a .env at the repo root (the example agent loads dotenv)
```

Start Redis with `redis-server` or Docker if it is not already running. Run each service below in a separate terminal, starting from the repository root.

### 1. Calculator REST API (`:5000`)

```bash
cd src/python/assistant_gateway/examples/calculator_web_app/calculator_api
fastapi dev api.py --port 5000
```

The calculator API exposes:

- GET endpoints: `/add`, `/multiply`, `/divide`, `/mihir_custom_transform`, `/mihir_custom_series`
- POST endpoint: `/mihir_custom_log`, which waits 60–80 seconds before appending a message to `logs.txt`

### 2. Gateway API (`:8000`)

Use `calculator_web_app` as the working directory so the configured `chat_store/chats.json` path resolves correctly.

```bash
cd src/python/assistant_gateway/examples/calculator_web_app
assistant-gateway \
  --config calculator_chat_gateway/config.json \
  --working-dir . \
  --fastapi
```

### 3. Celery worker

```bash
cd src/python/assistant_gateway/examples/calculator_web_app
assistant-gateway \
  --config calculator_chat_gateway/config.json \
  --working-dir . \
  --celery
```

### 4. Streamlit UI

```bash
cd src/python/assistant_gateway/examples/calculator_web_app/calc_chat_web_app
streamlit run calculator_chat_app.py
```

Open the URL reported by Streamlit and send a test message:

- Synchronous run: `fetch the mihir custom series for 28`
- Background run: `mihir custom log the message: "assistant gateway demo"`

Use background mode for the log request because the endpoint takes 60–80 seconds to complete.

The UI sets `input_overrides.__global__.backend_url` to `http://127.0.0.1:5000` on every request.

### File layout

```
calculator_web_app/
  calculator_api/api.py              # backend the agent calls
  calculator_chat_gateway/
    app.py                           # empty FastAPI shell
    agent.py                         # Claude agent + REST tools
    config.json                      # runner config
  calc_chat_web_app/calculator_chat_app.py
  chat_store/chats.json
```

`calculator_chat_gateway/agent.py` defines one `RESTTool` per endpoint and registers the tools with the `calculator` MCP server. The example uses the `claude-haiku-4-5-20251001` model.

---
