from __future__ import annotations

import logging

from fastapi import APIRouter, Depends, Query
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.session import get_session
from app.services.analytics_density import AnalyticsDensityService, DEFAULT_WINDOW_DAYS

log = logging.getLogger(__name__)

router = APIRouter()


@router.get("/analytics/density")
async def list_analytics_density(
    window_days: int = Query(default=DEFAULT_WINDOW_DAYS, ge=1, le=365),
    session: AsyncSession = Depends(get_session),
):
    try:
        return await AnalyticsDensityService(session, window_days).list_assets()
    except SQLAlchemyError as exc:
        log.error("analytics_density.unavailable", extra={"error": str(exc)})
        return {"status": "degraded", "reason": "historian_unavailable"}


@router.get("/analytics/density/{asset_id}")
async def get_asset_analytics_density(
    asset_id: str,
    window_days: int = Query(default=DEFAULT_WINDOW_DAYS, ge=1, le=365),
    session: AsyncSession = Depends(get_session),
):
    try:
        return await AnalyticsDensityService(session, window_days).get_asset(asset_id)
    except SQLAlchemyError as exc:
        log.error("analytics_density.unavailable", extra={"asset_id": asset_id, "error": str(exc)})
        return {"status": "degraded", "reason": "historian_unavailable"}


@router.get("/analytics/density/{asset_id}/{tag_id}")
async def get_tag_analytics_density(
    asset_id: str,
    tag_id: str,
    window_days: int = Query(default=DEFAULT_WINDOW_DAYS, ge=1, le=365),
    session: AsyncSession = Depends(get_session),
):
    try:
        return await AnalyticsDensityService(session, window_days).get_tag(asset_id, tag_id)
    except SQLAlchemyError as exc:
        log.error(
            "analytics_density.unavailable",
            extra={"asset_id": asset_id, "tag_id": tag_id, "error": str(exc)},
        )
        return {"status": "degraded", "reason": "historian_unavailable"}
