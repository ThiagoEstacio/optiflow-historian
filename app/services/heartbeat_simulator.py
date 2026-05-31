from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession

from app.services.analytics_density import AnalyticsDensityService, DEFAULT_WINDOW_DAYS

log = logging.getLogger(__name__)

HEARTBEAT_POLICIES = {
    "heartbeat_15m": 30 * 24 * 4,
    "heartbeat_30m": 30 * 24 * 2,
    "heartbeat_60m": 30 * 24,
    "heartbeat_120m": 30 * 12,
}


@dataclass(frozen=True)
class HeartbeatSimulation:
    policy: str
    additional_samples_per_month: int
    estimated_sample_count: int
    estimated_coverage_ratio: float
    estimated_density_status: str
    estimated_analytics_readiness_score: int
    storage_cost_index: float | None

    def to_payload(self) -> dict[str, Any]:
        return {
            "additional_samples_per_month": self.additional_samples_per_month,
            "estimated_sample_count": self.estimated_sample_count,
            "estimated_coverage_ratio": self.estimated_coverage_ratio,
            "estimated_density_status": self.estimated_density_status,
            "estimated_analytics_readiness_score": self.estimated_analytics_readiness_score,
            "storage_cost_index": self.storage_cost_index,
        }


class HeartbeatSimulatorService:
    """Read-only heartbeat policy simulator over Analytics Density results."""

    def __init__(self, session: AsyncSession, window_days: int = DEFAULT_WINDOW_DAYS):
        self._density = AnalyticsDensityService(session, window_days)
        self._window_days = max(1, window_days)

    async def list_assets(self) -> list[dict[str, Any]] | dict[str, str]:
        density_assets = await self._density.list_assets()
        if isinstance(density_assets, dict):
            return {"status": "degraded", "reason": "density_engine_unavailable"}

        payload: list[dict[str, Any]] = []
        for item in density_assets:
            asset = await self.get_asset(item["asset_id"])
            if asset.get("status") == "not_found":
                continue
            payload.append({
                "asset_id": asset["asset_id"],
                "window_days": asset["window_days"],
                "recommended_policy": asset["recommended_policy"],
                "analytics_readiness_score": asset["current"]["analytics_readiness_score"],
                "estimated_analytics_readiness_score": asset["estimated_analytics_readiness_score"],
            })
        return payload

    async def get_asset(self, asset_id: str) -> dict[str, Any]:
        density = await self._density.get_asset(asset_id)
        if density.get("status") == "not_found":
            return {"status": "not_found", "asset_id": asset_id}
        if "tags" not in density:
            return {"status": "degraded", "reason": "density_engine_unavailable"}

        tag_payloads = [_simulate_tag(asset_id, tag) for tag in density["tags"]]
        recommended_policy = _asset_recommendation(tag_payloads)
        estimated_score = _mean_score([
            tag["recommended_simulation"]["estimated_analytics_readiness_score"]
            for tag in tag_payloads
        ])

        log.info(
            "heartbeat_simulation.completed",
            extra={
                "asset_id": asset_id,
                "recommended_policy": recommended_policy,
                "estimated_analytics_readiness_score": estimated_score,
            },
        )

        return {
            "asset_id": asset_id,
            "window_days": self._window_days,
            "current": {
                "analytics_readiness_score": density["analytics_readiness_score"],
            },
            "estimated_analytics_readiness_score": estimated_score,
            "recommended_policy": recommended_policy,
            "tags": tag_payloads,
        }

    async def get_tag(self, asset_id: str, tag_id: str) -> dict[str, Any]:
        density = await self._density.get_tag(asset_id, tag_id)
        if density.get("status") == "not_found":
            return density
        if "tag" not in density:
            return {"status": "degraded", "reason": "density_engine_unavailable"}
        return _simulate_tag(asset_id, density["tag"])


def _simulate_tag(
    asset_id: str,
    tag: dict[str, Any],
) -> dict[str, Any]:
    tag_id = tag["tag_id"]
    current_sample_count = int(tag["sample_count"])
    expected_samples = int(tag["expected_samples"])
    current_coverage_ratio = float(tag["coverage_ratio"])
    current_analytics_readiness_score = _readiness_score(tag["density_status"], current_sample_count)
    recommended_policy = _recommended_policy(current_coverage_ratio)

    log.info(
        "heartbeat_simulation.started",
        extra={
            "asset_id": asset_id,
            "tag_id": tag_id,
            "current_coverage_ratio": current_coverage_ratio,
            "recommended_policy": recommended_policy,
        },
    )

    simulations = {
        policy: _simulate_policy(current_sample_count, expected_samples, additional).to_payload()
        for policy, additional in HEARTBEAT_POLICIES.items()
    }

    recommended_key = _policy_key(recommended_policy)
    recommended_simulation = (
        simulations[recommended_key]
        if recommended_key is not None
        else {
            "additional_samples_per_month": 0,
            "estimated_sample_count": current_sample_count,
            "estimated_coverage_ratio": current_coverage_ratio,
            "estimated_density_status": tag["density_status"],
            "estimated_analytics_readiness_score": current_analytics_readiness_score,
            "storage_cost_index": 0.0,
        }
    )

    event = "heartbeat_simulation.no_action" if recommended_policy == "NO_ACTION" else "heartbeat_simulation.recommended"
    log.info(
        event,
        extra={
            "asset_id": asset_id,
            "tag_id": tag_id,
            "current_coverage_ratio": current_coverage_ratio,
            "recommended_policy": recommended_policy,
            "estimated_coverage_ratio": recommended_simulation["estimated_coverage_ratio"],
            "storage_cost_index": recommended_simulation["storage_cost_index"],
        },
    )

    return {
        "asset_id": asset_id,
        "tag_id": tag_id,
        "current": {
            "sample_count": current_sample_count,
            "coverage_ratio": current_coverage_ratio,
            "density_status": tag["density_status"],
            "analytics_readiness_score": current_analytics_readiness_score,
        },
        "simulations": simulations,
        "recommended_policy": recommended_policy,
        "recommended_simulation": recommended_simulation,
    }


def _simulate_policy(
    current_sample_count: int,
    expected_samples: int,
    additional_samples_per_month: int,
) -> HeartbeatSimulation:
    estimated_sample_count = current_sample_count + additional_samples_per_month
    estimated_ratio = _coverage_ratio(estimated_sample_count, expected_samples)
    estimated_status = _density_status(estimated_ratio)
    return HeartbeatSimulation(
        policy="",
        additional_samples_per_month=additional_samples_per_month,
        estimated_sample_count=estimated_sample_count,
        estimated_coverage_ratio=estimated_ratio,
        estimated_density_status=estimated_status,
        estimated_analytics_readiness_score=_readiness_score(estimated_status, estimated_sample_count),
        storage_cost_index=_storage_cost_index(current_sample_count, additional_samples_per_month),
    )


def _recommended_policy(coverage_ratio: float) -> str:
    if coverage_ratio >= 0.80:
        return "NO_ACTION"
    if coverage_ratio >= 0.60:
        return "HEARTBEAT_120M"
    if coverage_ratio >= 0.40:
        return "HEARTBEAT_60M"
    if coverage_ratio >= 0.20:
        return "HEARTBEAT_30M"
    return "HEARTBEAT_15M"


def _policy_key(recommended_policy: str) -> str | None:
    if recommended_policy == "NO_ACTION":
        return None
    return recommended_policy.lower()


def _asset_recommendation(tag_payloads: list[dict[str, Any]]) -> str:
    priority = {
        "NO_ACTION": 0,
        "HEARTBEAT_120M": 1,
        "HEARTBEAT_60M": 2,
        "HEARTBEAT_30M": 3,
        "HEARTBEAT_15M": 4,
    }
    if not tag_payloads:
        return "NO_ACTION"
    return max((tag["recommended_policy"] for tag in tag_payloads), key=lambda p: priority[p])


def _coverage_ratio(sample_count: int, expected_samples: int) -> float:
    if expected_samples <= 0:
        return 0.0
    return round(min(1.0, max(0.0, sample_count / expected_samples)), 4)


def _density_status(coverage_ratio: float) -> str:
    if coverage_ratio >= 0.80:
        return "good"
    if coverage_ratio >= 0.50:
        return "degraded"
    return "poor"


def _readiness_score(density_status: str, sample_count: int) -> int:
    score = 100
    if density_status == "degraded":
        score -= 20
    elif density_status == "poor":
        score -= 50
    if sample_count < 30:
        score -= 30
    return max(0, min(100, score))


def _storage_cost_index(current_sample_count: int, additional_samples_per_month: int) -> float | None:
    if current_sample_count <= 0:
        return None
    return round(additional_samples_per_month / current_sample_count, 4)


def _mean_score(scores: list[int]) -> int:
    if not scores:
        return 0
    return round(sum(scores) / len(scores))
