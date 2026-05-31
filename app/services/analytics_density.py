from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

log = logging.getLogger(__name__)

DEFAULT_WINDOW_DAYS = 30
MIN_ANALYTICS_SAMPLE_COUNT = 30


@dataclass(frozen=True)
class DensityMetrics:
    tag_id: str
    sample_count: int
    first_timestamp: datetime | None
    last_timestamp: datetime | None
    expected_samples: int
    coverage_ratio: float
    density_status: str
    heartbeat_recommended: bool
    insufficient_history: bool

    def to_payload(self) -> dict[str, Any]:
        return {
            "tag_id": self.tag_id,
            "sample_count": self.sample_count,
            "first_timestamp": self.first_timestamp,
            "last_timestamp": self.last_timestamp,
            "expected_samples": self.expected_samples,
            "coverage_ratio": self.coverage_ratio,
            "density_status": self.density_status,
            "heartbeat_recommended": self.heartbeat_recommended,
            "insufficient_history": self.insufficient_history,
        }


class AnalyticsDensityService:
    """Read-only analytics density calculator over process_readings."""

    def __init__(self, session: AsyncSession, window_days: int = DEFAULT_WINDOW_DAYS):
        self._session = session
        self._window_days = max(1, window_days)
        self._window_start = datetime.now(timezone.utc) - timedelta(days=self._window_days)
        self._expected_samples = self._window_days * 24

    async def list_assets(self) -> list[dict[str, Any]]:
        rows = await self._session.execute(text("""
            SELECT DISTINCT device_id AS asset_id
            FROM process_readings
            WHERE device_id IS NOT NULL
              AND device_id != ''
            ORDER BY device_id
        """))
        payload: list[dict[str, Any]] = []
        for row in rows:
            asset_payload = await self.get_asset(row.asset_id)
            if asset_payload.get("status") == "not_found":
                continue
            payload.append({
                "asset_id": asset_payload["asset_id"],
                "window_days": asset_payload["window_days"],
                "analytics_readiness_score": asset_payload["analytics_readiness_score"],
            })
        return payload

    async def get_asset(self, asset_id: str) -> dict[str, Any]:
        if not await self._asset_exists(asset_id):
            return {"status": "not_found", "asset_id": asset_id}

        metrics = await self._metrics_for_asset(asset_id)
        score = _analytics_readiness_score(metrics)
        for metric in metrics:
            _log_metric(asset_id, metric, score)

        log.info(
            "analytics_density.calculated",
            extra={
                "asset_id": asset_id,
                "analytics_readiness_score": score,
                "window_days": self._window_days,
            },
        )
        return {
            "asset_id": asset_id,
            "window_days": self._window_days,
            "analytics_readiness_score": score,
            "tags": [metric.to_payload() for metric in metrics],
        }

    async def get_tag(self, asset_id: str, tag_id: str) -> dict[str, Any]:
        if not await self._asset_exists(asset_id):
            return {"status": "not_found", "asset_id": asset_id}
        if not await self._tag_exists(asset_id, tag_id):
            return {"status": "not_found", "asset_id": asset_id, "tag_id": tag_id}

        metric = await self._metrics_for_tag(asset_id, tag_id)
        score = _analytics_readiness_score([metric])
        _log_metric(asset_id, metric, score)
        return {
            "asset_id": asset_id,
            "window_days": self._window_days,
            "analytics_readiness_score": score,
            "tag": metric.to_payload(),
        }

    async def _asset_exists(self, asset_id: str) -> bool:
        row = await self._session.execute(text("""
            SELECT 1
            FROM process_readings
            WHERE device_id = :asset_id
            LIMIT 1
        """), {"asset_id": asset_id})
        return row.first() is not None

    async def _tag_exists(self, asset_id: str, tag_id: str) -> bool:
        row = await self._session.execute(text("""
            SELECT 1
            FROM process_readings
            WHERE device_id = :asset_id
              AND tag_id = :tag_id
            LIMIT 1
        """), {"asset_id": asset_id, "tag_id": tag_id})
        return row.first() is not None

    async def _metrics_for_asset(self, asset_id: str) -> list[DensityMetrics]:
        rows = await self._session.execute(text("""
            SELECT
                tag_id,
                count(*)::int AS sample_count,
                min(ts) AS first_timestamp,
                max(ts) AS last_timestamp
            FROM process_readings
            WHERE device_id = :asset_id
              AND ts >= :window_start
              AND quality != 'bad'
            GROUP BY tag_id
            ORDER BY tag_id
        """), {"asset_id": asset_id, "window_start": self._window_start})
        return [
            _build_metric(
                tag_id=row.tag_id,
                sample_count=row.sample_count,
                first_timestamp=row.first_timestamp,
                last_timestamp=row.last_timestamp,
                expected_samples=self._expected_samples,
            )
            for row in rows
        ]

    async def _metrics_for_tag(self, asset_id: str, tag_id: str) -> DensityMetrics:
        row = await self._session.execute(text("""
            SELECT
                count(*)::int AS sample_count,
                min(ts) AS first_timestamp,
                max(ts) AS last_timestamp
            FROM process_readings
            WHERE device_id = :asset_id
              AND tag_id = :tag_id
              AND ts >= :window_start
              AND quality != 'bad'
        """), {
            "asset_id": asset_id,
            "tag_id": tag_id,
            "window_start": self._window_start,
        })
        result = row.one()
        return _build_metric(
            tag_id=tag_id,
            sample_count=result.sample_count,
            first_timestamp=result.first_timestamp,
            last_timestamp=result.last_timestamp,
            expected_samples=self._expected_samples,
        )


def _build_metric(
    tag_id: str,
    sample_count: int,
    first_timestamp: datetime | None,
    last_timestamp: datetime | None,
    expected_samples: int,
) -> DensityMetrics:
    coverage_ratio = min(1.0, max(0.0, sample_count / expected_samples))
    density_status = _density_status(coverage_ratio)
    insufficient_history = sample_count < MIN_ANALYTICS_SAMPLE_COUNT
    heartbeat_recommended = density_status == "poor" or insufficient_history
    return DensityMetrics(
        tag_id=tag_id,
        sample_count=sample_count,
        first_timestamp=first_timestamp,
        last_timestamp=last_timestamp,
        expected_samples=expected_samples,
        coverage_ratio=round(coverage_ratio, 4),
        density_status=density_status,
        heartbeat_recommended=heartbeat_recommended,
        insufficient_history=insufficient_history,
    )


def _density_status(coverage_ratio: float) -> str:
    if coverage_ratio >= 0.80:
        return "good"
    if coverage_ratio >= 0.50:
        return "degraded"
    return "poor"


def _analytics_readiness_score(metrics: list[DensityMetrics]) -> int:
    if not metrics:
        return 0
    tag_scores = []
    for metric in metrics:
        score = 100
        if metric.density_status == "degraded":
            score -= 20
        elif metric.density_status == "poor":
            score -= 50
        if metric.insufficient_history:
            score -= 30
        tag_scores.append(max(0, min(100, score)))
    return round(sum(tag_scores) / len(tag_scores))


def _log_metric(asset_id: str, metric: DensityMetrics, analytics_readiness_score: int) -> None:
    event = f"analytics_density.{metric.density_status}"
    fields = {
        "asset_id": asset_id,
        "tag_id": metric.tag_id,
        "sample_count": metric.sample_count,
        "coverage_ratio": metric.coverage_ratio,
        "density_status": metric.density_status,
        "analytics_readiness_score": analytics_readiness_score,
    }
    log.info(event, extra=fields)
    if metric.heartbeat_recommended:
        log.info("analytics_density.heartbeat_candidate", extra=fields)
