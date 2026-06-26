"""
OptiFlow Historian — serviço standalone de séries temporais industriais.

Responsabilidades:
  1. Consome gateway:readings (Redis Streams, consumer group historian-writer)
  2. Aplica compressão PI-equivalente (Deadband + Swinging Door)
  3. Persiste em TimescaleDB com hypertables + continuous aggregates
  4. Exporta Parquet periódico para treinamento do OPERA
  5. Expõe REST API para queries de visualização e integração

Compatibilidade: OPERA lê do mesmo TimescaleDB — upgrade zero-friction.
"""
import asyncio
import logging
import os
import threading
import time
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from app.core.config import settings
from app.api.routes import router
from app.api.routes_analytics_density import router as analytics_density_router
from app.api.routes_heartbeat_simulator import router as heartbeat_simulator_router
from app.db.session import init_schema

logging.basicConfig(
    level=getattr(logging, settings.LOG_LEVEL),
    format="%(asctime)s %(name)s %(levelname)s %(message)s",
)
log = logging.getLogger(__name__)

_writer_task:   asyncio.Task | None = None
_exporter_task: asyncio.Task | None = None
_writer = None

# Watchdog-timer de software: detecta hang do event loop e força restart.
_WATCHDOG_STUCK_S = float(os.getenv("WATCHDOG_STUCK_S", "0"))
_LIVENESS = {"ts": time.monotonic()}


async def _liveness_beat() -> None:
    while True:
        _LIVENESS["ts"] = time.monotonic()
        await asyncio.sleep(2.0)


def _start_loop_watchdog() -> None:
    """Thread de SO que mata o processo se o event loop travar -> Docker
    reinicia. Mesmo padrão do gateway: hang silencioso vira restart rápido."""
    if _WATCHDOG_STUCK_S <= 0:
        log.info("historian.loop_watchdog_disabled")
        return

    def _run() -> None:
        while True:
            time.sleep(5.0)
            lag = time.monotonic() - _LIVENESS["ts"]
            if lag > _WATCHDOG_STUCK_S:
                log.critical("historian.loop_stuck lag=%.1fs — os._exit(1) p/ Docker reiniciar", lag)
                os._exit(1)
    threading.Thread(target=_run, name="loop-watchdog", daemon=True).start()
    log.info("historian.loop_watchdog_armado stuck_after=%.0fs", _WATCHDOG_STUCK_S)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _writer_task, _exporter_task, _writer

    log.info("historian.starting")

    try:
        await init_schema()
        log.info("historian.schema_ready")
    except Exception as e:
        log.error("historian.schema_failed", extra={"error": str(e)})
        raise

    from app.services.writer import HistorianWriter
    from app.services.parquet_exporter import ParquetExporter

    _writer = HistorianWriter()
    await _writer.connect()

    _writer_task = asyncio.create_task(_writer.run(), name="historian-writer")
    log.info("historian.writer_started")

    # Watchdog interno: hang do event loop -> os._exit -> Docker reinicia.
    asyncio.create_task(_liveness_beat(), name="liveness")
    _start_loop_watchdog()

    exporter = ParquetExporter(settings.PARQUET_OUTPUT_DIR, settings.PARQUET_EXPORT_DAYS)
    _exporter_task = asyncio.create_task(
        exporter.run_scheduled(interval_hours=24), name="parquet-exporter"
    )
    log.info("historian.exporter_started")

    yield

    for task in (_writer_task, _exporter_task):
        if task:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    if _writer:
        await _writer.close()

    log.info("historian.stopped")


app = FastAPI(
    title=settings.APP_NAME,
    version=settings.APP_VERSION,
    description="Industrial time-series historian with PI-equivalent compression",
    openapi_url=f"{settings.API_PREFIX}/openapi.json",
    docs_url="/docs",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(router, prefix=settings.API_PREFIX)
app.include_router(analytics_density_router, prefix=settings.API_PREFIX)
app.include_router(heartbeat_simulator_router, prefix=settings.API_PREFIX)


@app.get("/")
async def root():
    return {"name": settings.APP_NAME, "version": settings.APP_VERSION, "docs": "/docs"}


@app.get("/health")
async def health():
    stats = _writer.stats if _writer else {}
    live = bool(stats.get("live"))
    return JSONResponse(
        {
            "status": "healthy" if live else "degraded",
            "version": settings.APP_VERSION,
            "live": live,
            "writer": stats,
        },
        status_code=200 if live else 503,
    )


@app.get("/stats")
async def stats():
    return _writer.stats if _writer else {}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("app.main:app", host=settings.HOST, port=settings.PORT, reload=False)
