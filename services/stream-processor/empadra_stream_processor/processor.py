"""Empadra Stream Processor — placeholder entry point."""
import asyncio
import structlog
from fastapi import FastAPI
from fastapi.responses import JSONResponse
from prometheus_client import make_asgi_app

log = structlog.get_logger(__name__)

app = FastAPI(title="Empadra Stream Processor", version="1.0.0", docs_url=None)

@app.get("/health")
async def health() -> JSONResponse:
    return JSONResponse({"status": "healthy", "service": "stream-processor"})

app.mount("/metrics", make_asgi_app())

async def main() -> None:
    import uvicorn
    from empadra.config.settings import get_settings
    from empadra.observability.telemetry import configure_logging
    settings = get_settings()
    configure_logging(service_name="stream-processor")
    log.info("Stream processor starting")
    config = uvicorn.Config(app, host="0.0.0.0", port=8004, log_config=None)
    server = uvicorn.Server(config)
    await server.serve()

if __name__ == "__main__":
    asyncio.run(main())
