"""Runtime configuration, read from RELAYFLOW_* environment variables.

See docs/architecture.md section 11 for the meaning of each setting.
"""

from __future__ import annotations

from functools import lru_cache

from pydantic import model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

DEFAULT_DATABASE_URL = "postgresql+psycopg://relayflow:relayflow@127.0.0.1:5433/relayflow"


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="RELAYFLOW_", extra="ignore")

    database_url: str = DEFAULT_DATABASE_URL
    lease_seconds: float = 10.0
    heartbeat_seconds: float = 3.0
    poll_interval_seconds: float = 0.5
    worker_concurrency: int = 4
    worker_name: str = "worker"
    scheduler_interval_seconds: float = 1.0
    timeout_grace_seconds: float = 5.0
    shutdown_grace_seconds: float = 10.0
    notify_url: str = "http://127.0.0.1:8100"
    enable_fault_injection: bool = False
    db_pool_size: int = 10
    # Comma-separated. Empty (the default) means built-in task types only.
    task_modules: str = ""
    declared_task_types: str = ""
    # Restricts which executable types this worker claims. Empty = all it can execute.
    worker_task_types: str = ""
    # Spec 1.3. Resources this worker holds exclusively (e.g. "gpu0" or "scoring"); it
    # claims tasks tagged with them, and a second worker cannot hold the same resource.
    worker_resources: str = ""
    # Spec 1.3: stay on the current group (model) while one of its retries is due within
    # this many seconds, instead of switching models and switching back. 0 = off.
    worker_group_hold_seconds: float = 0.0
    # Directory with benchmark data files (items, keys) on this host. Never in git.
    bench_data_dir: str = ""
    # Directory with benchmark specs (<question_set>.json) that POST /api/bench/runs may
    # start. Empty = starting benchmark runs through the API is disabled.
    bench_spec_dir: str = ""
    # Where the MCP server (relayflow.bench.mcp_server) reaches the RelayFlow API.
    api_url: str = "http://127.0.0.1:8000"
    # Spec 1.4: the research harness on this host, for the "research" backend and scorer
    # (relayflow.bench.research). Its own interpreter, the directory of its runner
    # modules (called where they live, never copied), and a work directory for server
    # logs, GPU telemetry and judge outputs. All outside the repository.
    research_python: str = ""
    research_code_dir: str = ""
    research_work_dir: str = ""

    @property
    def worker_resource_list(self) -> list[str]:
        return sorted({r.strip() for r in self.worker_resources.split(",") if r.strip()})

    @property
    def task_module_list(self) -> list[str]:
        return [m.strip() for m in self.task_modules.split(",") if m.strip()]

    @property
    def declared_task_type_set(self) -> frozenset[str]:
        return frozenset(t.strip() for t in self.declared_task_types.split(",") if t.strip())

    @property
    def worker_task_type_set(self) -> frozenset[str]:
        return frozenset(t.strip() for t in self.worker_task_types.split(",") if t.strip())

    @model_validator(mode="after")
    def _check_timings(self) -> Settings:
        if self.lease_seconds <= 0:
            raise ValueError("lease_seconds must be positive")
        if self.heartbeat_seconds * 2 >= self.lease_seconds:
            raise ValueError("heartbeat_seconds must be less than lease_seconds / 2")
        if not 1 <= self.worker_concurrency <= 64:
            raise ValueError("worker_concurrency must be between 1 and 64")
        from relayflow.definitions import RESOURCE_RE

        bad = [r for r in self.worker_resource_list if not RESOURCE_RE.match(r)]
        if bad:
            raise ValueError(f"worker_resources: invalid names {bad}")
        return self


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
