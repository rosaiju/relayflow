"""MCP server for benchmark runs: lets an AI agent start, watch, list and cancel them.

    uv run python -m relayflow.bench.mcp_server          # stdio; RELAYFLOW_API_URL

It is a thin client of the RelayFlow HTTP API (spec section 10). It holds no state, has no
database connection and never executes tasks: every tool is one or two API requests.

* start_run   -> POST /api/bench/runs
* run_status  -> GET  /api/bench/runs/{id}
* list_runs   -> GET  /api/bench/runs
* cancel_run  -> GET  /api/bench/runs/{id} (it must be a benchmark run), then
                 POST /api/runs/{id}/cancel, then GET /api/bench/runs/{id} again
"""

from __future__ import annotations

from typing import Any
from uuid import UUID

import anyio
import httpx
from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError

from relayflow.config import get_settings

INSTRUCTIONS = (
    "Controls RelayFlow benchmark runs (local, educational). A run has one generation step "
    "per (model, question) pair and one scoring step. Each result is stored once. Workers "
    "holding the GPU resources execute the steps; this server only records requests and "
    "reads progress. Execution is at-least-once: a step interrupted by a crash runs again, "
    "but only one result per (model, question) is kept."
)


class ApiClient:
    """Blocking HTTP calls to the API, run in a worker thread so the server stays responsive."""

    def __init__(self, http: httpx.Client) -> None:
        self.http = http

    async def request(self, method: str, path: str, **kwargs: Any) -> Any:
        def call() -> httpx.Response:
            return self.http.request(method, path, **kwargs)

        try:
            response = await anyio.to_thread.run_sync(call)
        except httpx.HTTPError as exc:
            raise ToolError(f"RelayFlow API unreachable at {self.http.base_url}: {exc}") from None
        if response.status_code >= 400:
            raise ToolError(_error_text(response))
        return response.json()


def _error_text(response: httpx.Response) -> str:
    try:
        detail = response.json().get("detail")
    except ValueError:
        return f"HTTP {response.status_code}: {response.text[:300]}"
    if isinstance(detail, dict):
        message = str(detail.get("message", ""))
        errors = detail.get("errors")
        if errors:
            message += ": " + "; ".join(str(e) for e in errors)
        return f"HTTP {response.status_code} {detail.get('code', '')}: {message}"
    return f"HTTP {response.status_code}: {detail}"


def _run_id(value: str) -> str:
    try:
        return str(UUID(value))
    except ValueError:
        raise ToolError(f"run_id must be a UUID, got {value!r}") from None


def _kept(status: dict[str, Any]) -> dict[str, Any]:
    return {
        "results_stored": sum(m["results_stored"] for m in status["models"]),
        "steps_still_running": sum(m["running"] for m in status["models"]),
    }


def build_server(http: httpx.Client) -> MCPServer:
    """The MCP server, calling the RelayFlow API through `http` (its base_url is the API)."""
    api = ApiClient(http)
    server = MCPServer("relayflow-bench", instructions=INSTRUCTIONS)

    @server.tool()
    async def start_run(question_set: str, models: list[str] | None = None) -> dict[str, Any]:
        """Start a benchmark run and return its run_id.

        question_set: name of a benchmark spec on the API host (e.g. "fake-10").
        models: model keys from that spec; omit or [] for all of them.
        Starting the same question set with the same models again returns the same run
        (created=false) instead of starting a duplicate.
        """
        body = {"question_set": question_set, "models": models or None}
        return dict(await api.request("POST", "/api/bench/runs", json=body))

    @server.tool()
    async def run_status(run_id: str) -> dict[str, Any]:
        """Progress of one benchmark run.

        Per model: done, failed, running, remaining, results stored. Per resource (GPU): the
        worker holding it, the last model loaded there, the steps running there, and time
        left. Time left is measured from finished items; it is null with the reason
        (eta_basis) until there is something to measure.
        """
        return dict(await api.request("GET", f"/api/bench/runs/{_run_id(run_id)}"))

    @server.tool()
    async def list_runs(limit: int = 20) -> list[dict[str, Any]]:
        """Recent benchmark runs, newest first, with status and generation-step counts."""
        if not 1 <= limit <= 200:
            raise ToolError("limit must be between 1 and 200")
        return list(await api.request("GET", "/api/bench/runs", params={"limit": limit}))

    @server.tool()
    async def cancel_run(run_id: str) -> dict[str, Any]:
        """Cancel a benchmark run safely.

        Steps not yet started are cancelled. Results already stored are kept (they cannot be
        changed or deleted). A step running right now either stops before storing anything
        or, if it finishes first, stores its single result; it is never stored twice. The
        run becomes "cancelled" once no step is running. Cancelling again while it is
        "cancelling" is harmless. A cancelled run cannot be resumed.
        """
        rid = _run_id(run_id)
        before = await api.request("GET", f"/api/bench/runs/{rid}")  # 404 if not a benchmark
        if before["status"] in ("succeeded", "failed", "cancelled"):
            raise ToolError(
                f"run {rid} is already {before['status']}; only a running run can be "
                "cancelled. Nothing was changed."
            )
        result = await api.request("POST", f"/api/runs/{rid}/cancel")
        after = await api.request("GET", f"/api/bench/runs/{rid}")
        return {
            "run_id": rid,
            "status": result["status"],
            "kept": _kept(after),
            "note": (
                "cancelled"
                if result["status"] == "cancelled"
                else "cancelling: waiting for running steps to stop; check run_status"
            ),
        }

    return server


def main() -> None:
    settings = get_settings()
    with httpx.Client(base_url=settings.api_url, timeout=30.0) as http:
        build_server(http).run()  # stdio transport


if __name__ == "__main__":
    main()
