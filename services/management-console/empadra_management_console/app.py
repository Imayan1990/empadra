"""Empadra Management Console — placeholder entry point."""
import asyncio
from fastapi import FastAPI
from fastapi.responses import JSONResponse
from prometheus_client import make_asgi_app
import structlog

log = structlog.get_logger(__name__)

app = FastAPI(title="Empadra Management Console", version="1.0.0")

@app.get("/health")
async def health() -> JSONResponse:
    return JSONResponse({"status": "healthy", "service": "management-console"})

app.mount("/metrics", make_asgi_app())

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8001, log_config=None)
