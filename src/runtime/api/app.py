from __future__ import annotations

from fastapi import FastAPI

from runtime.api.tasks import router as tasks_router


def create_app() -> FastAPI:
    app = FastAPI(title="agent-runtime-py", version="0.1.0")
    app.include_router(tasks_router)
    return app


app = create_app()
