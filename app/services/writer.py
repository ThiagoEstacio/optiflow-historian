"""
HistorianWriter — consome gateway:readings, aplica compressão e persiste no TimescaleDB.

Consumer group: historian-writer
Garante at-least-once: XACK somente após commit confirmado.
"""
from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timezone
from typing import Any

import redis.asyncio as aioredis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.db.session import AsyncSessionLocal
from app.services.compression import CompressionPipeline

log = logging.getLogger(__name__)

STREAM  = "gateway:readings"
GROUP   = settings.CONSUMER_GROUP
CONSUMER = settings.CONSUMER_NAME


class HistorianWriter:

    def __init__(self):
        self._redis: aioredis.Redis | None = None
        self._compression = CompressionPipeline(
            default_deadband=settings.DEFAULT_DEADBAND,
            default_sdt=settings.DEFAULT_SDT_DEVIATION,
            heartbeat_s=settings.HISTORIAN_HEARTBEAT_S,
        )
        self._written = 0
        self._dropped = 0
        self._errors  = 0
        self._last_write_at: datetime | None = None
        self._last_input_at: datetime | None = None
        self._last_error: str | None = None
        self._last_observed_value: dict[str, float] = {}

    async def connect(self) -> None:
        self._redis = aioredis.from_url(
            settings.REDIS_URL,
            encoding="utf-8",
            decode_responses=True,
            socket_connect_timeout=5,
            retry_on_timeout=True,
        )
        await self._redis.ping()
        await self._ensure_group()
        await self._load_compression_config()
        log.info("historian_writer.connected", extra={"redis": settings.REDIS_URL})

    async def close(self) -> None:
        if self._redis:
            await self._redis.aclose()

    async def _ensure_group(self) -> None:
        try:
            await self._redis.xgroup_create(STREAM, GROUP, id="$", mkstream=True)
        except aioredis.ResponseError as e:
            if "BUSYGROUP" not in str(e):
                raise

    async def _load_compression_config(self) -> None:
        """Carrega deadband e SDT deviation por tag do TimescaleDB."""
        async with AsyncSessionLocal() as session:
            rows = await session.execute(
                text("SELECT device_id, tag_id, deadband, sdt_deviation FROM tag_compression_config WHERE enabled")
            )
            for row in rows:
                key = f"{row.device_id}.{row.tag_id}"
                self._compression.configure_tag(key, row.deadband, row.sdt_deviation)
        log.info("historian_writer.compression_config_loaded")

    async def run(self) -> None:
        log.info("historian_writer.starting", extra={"batch": settings.BATCH_SIZE})
        while True:
            try:
                results = await self._redis.xreadgroup(
                    groupname=GROUP,
                    consumername=CONSUMER,
                    streams={STREAM: ">"},
                    count=settings.BATCH_SIZE,
                    block=settings.BLOCK_MS,
                )
                if not results:
                    continue

                points: list[dict] = []
                redis_ids: list[str] = []

                for _stream, messages in results:
                    for redis_id, fields in messages:
                        redis_ids.append(redis_id)
                        point = _parse_fields(fields)
                        if point is None:
                            continue
                        self._last_input_at = datetime.now(timezone.utc)

                        tag_key = f"{point['device_id']}.{point['tag_id']}"
                        if self._should_force_write(tag_key, point):
                            points.append(point)
                        elif self._compression.should_write(tag_key, point["ts"], point["value"]):
                            points.append(point)
                        else:
                            self._dropped += 1

                if points:
                    ok = await _bulk_insert(points)
                    if ok:
                        self._written += len(points)
                        self._last_write_at = max(point["ts"] for point in points)
                        self._last_error = None
                        log.debug("historian_writer.batch_ok",
                                  extra={"written": len(points), "dropped_session": self._dropped})
                    else:
                        self._errors += 1
                        self._last_error = "bulk_insert_failed"
                        await asyncio.sleep(2)
                        continue

                if redis_ids:
                    await self._redis.xack(STREAM, GROUP, *redis_ids)

            except aioredis.ConnectionError as e:
                self._last_error = str(e)
                log.error("historian_writer.redis_error", extra={"error": str(e)})
                await asyncio.sleep(5)
            except asyncio.CancelledError:
                break
            except Exception as e:
                self._errors += 1
                self._last_error = str(e)
                log.error("historian_writer.error", extra={"error": str(e)})
                await asyncio.sleep(2)

    def _should_force_write(self, tag_key: str, point: dict[str, Any]) -> bool:
        value = float(point["value"])
        previous = self._last_observed_value.get(tag_key)
        self._last_observed_value[tag_key] = value
        if previous is None:
            return _is_discrete_or_command_tag(point["tag_id"])
        return _is_discrete_or_command_tag(point["tag_id"]) and abs(value - previous) > 1e-9

    @property
    def stats(self) -> dict:
        total = self._written + self._dropped
        ratio = round(self._dropped / total, 3) if total else 0.0
        last_input_age_s = _age_seconds(self._last_input_at)
        last_write_age_s = _age_seconds(self._last_write_at)
        live = (
            (last_input_age_s is not None and last_input_age_s <= 30)
            or (last_write_age_s is not None and last_write_age_s <= 30)
        )
        return {
            "written": self._written,
            "dropped_by_compression": self._dropped,
            "compression_ratio": ratio,
            "errors": self._errors,
            "last_input_at": self._last_input_at.isoformat() if self._last_input_at else None,
            "last_write_at": self._last_write_at.isoformat() if self._last_write_at else None,
            "last_input_age_s": last_input_age_s,
            "last_write_age_s": last_write_age_s,
            "live": live,
            "last_error": self._last_error,
        }


# ─── helpers ─────────────────────────────────────────────────────────────────

def _parse_fields(fields: dict[str, str]) -> dict[str, Any] | None:
    try:
        return {
            "ts":          datetime.fromisoformat(fields["ts"]),
            "site_id":     fields.get("site_id", ""),
            "device_id":   fields["device_id"],
            "device_type": fields.get("device_type", "GENERIC"),
            "tag_id":      fields["tag_id"],
            "value":       float(fields["value"]),
            "quality":     fields.get("quality", "good"),
            "unit":        fields.get("unit", ""),
            "protocol":    fields.get("protocol", ""),
        }
    except (KeyError, ValueError):
        return None


def _is_discrete_or_command_tag(tag_id: str) -> bool:
    return (
        tag_id in {
            "bombas",
            "online",
            "pump_mode",
            "pump_mode_cmd",
            "q_in_setpoint",
            "q_in_setpoint_cmd",
            "sp",
            "sp_cmd",
        }
        or tag_id.startswith("pump_")
    )


async def _bulk_insert(points: list[dict]) -> bool:
    sql = text("""
        INSERT INTO process_readings
            (ts, site_id, device_id, device_type, tag_id, value, quality, unit, protocol)
        SELECT
            :ts, :site_id, :device_id, :device_type, :tag_id, :value, :quality, :unit, :protocol
        WHERE NOT EXISTS (
            SELECT 1
            FROM process_readings
            WHERE ts = :ts
              AND device_id = :device_id
              AND tag_id = :tag_id
        )
    """)
    try:
        async with AsyncSessionLocal() as session:
            await session.execute(sql, points)
            await session.commit()
        return True
    except Exception as e:
        log.error("historian_writer.insert_failed", extra={"error": str(e)})
        return False


def _age_seconds(ts: datetime | None) -> float | None:
    if ts is None:
        return None
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    return round((datetime.now(timezone.utc) - ts).total_seconds(), 3)
