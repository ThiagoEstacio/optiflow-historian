"""
Historian REST API — queries sobre process_readings e aggregates.

Endpoints principais:
  GET  /tags                              → lista todos os dispositivos e tags conhecidos
  GET  /tags/{device_id}/{tag_id}/raw     → leituras brutas (comprimidas) em janela de tempo
  GET  /tags/{device_id}/{tag_id}/trend   → aggregate por bucket (1min / 1hour / 1day)
  GET  /tags/{device_id}/{tag_id}/last    → último valor conhecido
  GET  /sites                             → lista de sites
  POST /export/parquet                    → dispara export Parquet
  GET  /compression/config                → configuração de compressão por tag
  PUT  /compression/config/{device}/{tag} → atualiza deadband/SDT por tag
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Literal, Optional

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.session import get_session

router = APIRouter()


# ─── Schemas de resposta ──────────────────────────────────────────────────────

class RawPoint(BaseModel):
    ts: datetime
    value: float
    quality: str


class TrendPoint(BaseModel):
    bucket: datetime
    avg_val: float
    min_val: float
    max_val: float
    last_val: float
    sample_count: int


class TagMeta(BaseModel):
    site_id: str
    device_id: str
    device_type: str
    tag_id: str
    unit: str
    last_ts: Optional[datetime]
    last_val: Optional[float]


class CompressionConfig(BaseModel):
    device_id: str
    tag_id: str
    deadband: float = 0.0
    sdt_deviation: float = 0.5
    enabled: bool = True


# ─── Tags ─────────────────────────────────────────────────────────────────────

@router.get("/tags", response_model=list[TagMeta])
async def list_tags(
    site_id: Optional[str] = None,
    device_type: Optional[str] = None,
    session: AsyncSession = Depends(get_session),
):
    where = "WHERE 1=1"
    params: dict = {}
    if site_id:
        where += " AND site_id = :site_id"
        params["site_id"] = site_id
    if device_type:
        where += " AND device_type = :device_type"
        params["device_type"] = device_type

    rows = await session.execute(text(f"""
        SELECT
            site_id, device_id, device_type, tag_id, unit,
            max(ts)    AS last_ts,
            last(value, ts) AS last_val
        FROM process_readings
        {where}
        GROUP BY site_id, device_id, device_type, tag_id, unit
        ORDER BY device_id, tag_id
    """), params)
    return [TagMeta(**dict(r._mapping)) for r in rows]


@router.get("/tags/{device_id}/{tag_id}/last", response_model=RawPoint)
async def get_last_value(
    device_id: str,
    tag_id: str,
    session: AsyncSession = Depends(get_session),
):
    row = await session.execute(text("""
        SELECT ts, value, quality
        FROM process_readings
        WHERE device_id = :d AND tag_id = :t
        ORDER BY ts DESC
        LIMIT 1
    """), {"d": device_id, "t": tag_id})
    r = row.first()
    if not r:
        raise HTTPException(status_code=404, detail="Tag não encontrada")
    return RawPoint(**dict(r._mapping))


@router.get("/tags/{device_id}/{tag_id}/raw", response_model=list[RawPoint])
async def get_raw(
    device_id: str,
    tag_id: str,
    start: datetime = Query(default_factory=lambda: datetime.now(timezone.utc) - timedelta(hours=1)),
    end:   datetime = Query(default_factory=lambda: datetime.now(timezone.utc)),
    limit: int = Query(default=10_000, le=100_000),
    session: AsyncSession = Depends(get_session),
):
    rows = await session.execute(text("""
        SELECT ts, value, quality
        FROM process_readings
        WHERE device_id = :d AND tag_id = :t
          AND ts BETWEEN :start AND :end
          AND quality != 'bad'
        ORDER BY ts
        LIMIT :limit
    """), {"d": device_id, "t": tag_id, "start": start, "end": end, "limit": limit})
    return [RawPoint(**dict(r._mapping)) for r in rows]


@router.get("/tags/{device_id}/{tag_id}/trend", response_model=list[TrendPoint])
async def get_trend(
    device_id: str,
    tag_id: str,
    start: datetime = Query(default_factory=lambda: datetime.now(timezone.utc) - timedelta(hours=24)),
    end:   datetime = Query(default_factory=lambda: datetime.now(timezone.utc)),
    resolution: Literal["1min", "1hour", "1day"] = Query(default="1min"),
    session: AsyncSession = Depends(get_session),
):
    # Seleciona a continuous aggregate correta pela resolução
    view = {
        "1min":  "readings_1min",
        "1hour": "readings_1hour",
        "1day":  "readings_1day",
    }[resolution]

    rows = await session.execute(text(f"""
        SELECT bucket, avg_val, min_val, max_val, last_val, sample_count
        FROM {view}
        WHERE device_id = :d AND tag_id = :t
          AND bucket BETWEEN :start AND :end
        ORDER BY bucket
    """), {"d": device_id, "t": tag_id, "start": start, "end": end})
    return [TrendPoint(**dict(r._mapping)) for r in rows]


# ─── Sites ────────────────────────────────────────────────────────────────────

@router.get("/sites")
async def list_sites(session: AsyncSession = Depends(get_session)):
    rows = await session.execute(text(
        "SELECT DISTINCT site_id FROM process_readings ORDER BY site_id"
    ))
    return [r.site_id for r in rows]


# ─── Compressão config ────────────────────────────────────────────────────────

@router.get("/compression/config", response_model=list[CompressionConfig])
async def list_compression_config(session: AsyncSession = Depends(get_session)):
    rows = await session.execute(text(
        "SELECT device_id, tag_id, deadband, sdt_deviation, enabled FROM tag_compression_config ORDER BY device_id, tag_id"
    ))
    return [CompressionConfig(**dict(r._mapping)) for r in rows]


@router.put("/compression/config/{device_id}/{tag_id}", response_model=CompressionConfig)
async def update_compression_config(
    device_id: str,
    tag_id: str,
    cfg: CompressionConfig,
    session: AsyncSession = Depends(get_session),
):
    await session.execute(text("""
        INSERT INTO tag_compression_config (device_id, tag_id, deadband, sdt_deviation, enabled, updated_at)
        VALUES (:device_id, :tag_id, :deadband, :sdt_deviation, :enabled, now())
        ON CONFLICT (device_id, tag_id) DO UPDATE SET
            deadband     = EXCLUDED.deadband,
            sdt_deviation = EXCLUDED.sdt_deviation,
            enabled      = EXCLUDED.enabled,
            updated_at   = now()
    """), cfg.model_dump())
    await session.commit()
    return cfg


# ─── Export Parquet ───────────────────────────────────────────────────────────

class ExportRequest(BaseModel):
    start: datetime
    end: datetime
    site_id: Optional[str] = None
    device_type: Optional[str] = None


@router.post("/export/parquet")
async def trigger_parquet_export(req: ExportRequest):
    from app.services.parquet_exporter import ParquetExporter
    from app.core.config import settings
    import asyncio

    exporter = ParquetExporter(settings.PARQUET_OUTPUT_DIR, settings.PARQUET_EXPORT_DAYS)
    asyncio.create_task(exporter.export_range(req.start, req.end, req.site_id, req.device_type))
    return {"status": "export_started", "start": req.start, "end": req.end}
