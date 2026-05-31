from __future__ import annotations

import logging

from fastapi import APIRouter, Depends, Query
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.session import get_session
from app.services.analytics_density import DEFAULT_WINDOW_DAYS
from app.services.heartbeat_simulator import HeartbeatSimulatorService

log = logging.getLogger(__name__)

router = APIRouter()


@router.get("/analytics/heartbeat")
async def list_heartbeat_simulations(
    window_days: int = Query(default=DEFAULT_WINDOW_DAYS, ge=1, le=365),
    session: AsyncSession = Depends(get_session),
):
    try:
        return await HeartbeatSimulatorService(session, window_days).list_assets()
    except SQLAlchemyError as exc:
        log.error("heartbeat_simulation.unavailable", extra={"error": str(exc)})
        return {"status": "degraded", "reason": "historian_unavailable"}
    except Exception as exc:
        log.error("heartbeat_simulation.density_unavailable", extra={"error": str(exc)})
        return {"status": "degraded", "reason": "density_engine_unavailable"}


@router.get("/analytics/heartbeat/{asset_id}")
async def get_asset_heartbeat_simulation(
    asset_id: str,
    window_days: int = Query(default=DEFAULT_WINDOW_DAYS, ge=1, le=365),
    session: AsyncSession = Depends(get_session),
):
    try:
        return await HeartbeatSimulatorService(session, window_days).get_asset(asset_id)
    except SQLAlchemyError as exc:
        log.error("heartbeat_simulation.unavailable", extra={"asset_id": asset_id, "error": str(exc)})
        return {"status": "degraded", "reason": "historian_unavailable"}
    except Exception as exc:
        log.error("heartbeat_simulation.density_unavailable", extra={"asset_id": asset_id, "error": str(exc)})
        return {"status": "degraded", "reason": "density_engine_unavailable"}


@router.get("/analytics/heartbeat/{asset_id}/{tag_id}")
async def get_tag_heartbeat_simulation(
    asset_id: str,
    tag_id: str,
    window_days: int = Query(default=DEFAULT_WINDOW_DAYS, ge=1, le=365),
    session: AsyncSession = Depends(get_session),
):
    try:
        return await HeartbeatSimulatorService(session, window_days).get_tag(asset_id, tag_id)
    except SQLAlchemyError as exc:
        log.error(
            "heartbeat_simulation.unavailable",
            extra={"asset_id": asset_id, "tag_id": tag_id, "error": str(exc)},
        )
        return {"status": "degraded", "reason": "historian_unavailable"}
    except Exception as exc:
        log.error(
            "heartbeat_simulation.density_unavailable",
            extra={"asset_id": asset_id, "tag_id": tag_id, "error": str(exc)},
        )
        return {"status": "degraded", "reason": "density_engine_unavailable"}
