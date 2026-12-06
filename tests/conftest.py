"""pytest 夹具：每个测试使用独立临时共享卷与独立 FastAPI 应用/管理器。"""

from __future__ import annotations

import pytest_asyncio
from httpx import ASGITransport, AsyncClient

from app.engine import DrillManager
from app.main import create_app
from app.volume import VolumeStore


@pytest_asyncio.fixture
async def env(tmp_path):
    volume = VolumeStore(tmp_path / "shared")
    manager = DrillManager(volume)
    app = create_app(manager=manager)
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://drill-test") as client:
        yield {"client": client, "manager": manager, "volume": volume, "tmp": tmp_path}
    await manager.aclose()
