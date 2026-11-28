"""Versioned API router."""
from fastapi import APIRouter

from app.api.health import router as health_router
from app.api.market_data import router as market_data_router

api_router = APIRouter()
api_router.include_router(health_router)
api_router.include_router(market_data_router)
