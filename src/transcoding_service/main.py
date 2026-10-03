from fastapi import FastAPI

from transcoding_service.api.routes.health import router as health_router
from transcoding_service.config import settings
from transcoding_service.telemetry import setup_telemetry

app = FastAPI(title=settings.service_name)

setup_telemetry(app)

app.include_router(health_router)
