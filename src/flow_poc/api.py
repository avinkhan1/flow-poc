import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Annotated, Any, Literal
from uuid import UUID

from fastapi import Depends, FastAPI, HTTPException, Query, Request, Response, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel, ConfigDict, Field

from flow_poc import catalog
from flow_poc.auth import InvalidTokenError, tenant_from_token
from flow_poc.config import Settings
from flow_poc.db import Pool, TenantDb, open_pool
from flow_poc.models import Exposure, Label, Status, WorkClass

MAX_TEXT_LENGTH = 200_000
MAX_PAGE_SIZE = 200
MAX_REPLAY_DELAY_SECONDS = 86_400

bearer = HTTPBearer()
logger = logging.getLogger(__name__)


class FileIn(BaseModel):
    external_id: str = Field(min_length=1, max_length=512)
    name: str = Field(min_length=1, max_length=1024)
    version: int = Field(ge=1)
    exposure: Exposure
    text: str = Field(max_length=MAX_TEXT_LENGTH)
    work_class: WorkClass = WorkClass.FRESH


class FileRegistered(BaseModel):
    file_id: UUID
    version: int
    work_item_created: bool


class FileOut(BaseModel):
    file_id: UUID
    external_id: str
    name: str
    version: int
    exposure: Exposure
    label: Label | None
    modified_at: datetime


class FilePage(BaseModel):
    items: list[FileOut]
    next_after: UUID | None


class QuarantinedOut(BaseModel):
    work_item_id: UUID
    file_id: UUID
    file_name: str | None
    attempts: int
    last_error: str | None
    created_at: datetime


class ReplayIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    include_failed: bool = False
    delay_seconds: int = Field(default=0, ge=0, le=MAX_REPLAY_DELAY_SECONDS)


def tenant_db(
    request: Request, credentials: Annotated[HTTPAuthorizationCredentials, Depends(bearer)]
) -> TenantDb:
    """The tenant comes from the verified token and from nowhere else."""
    secret = request.app.state.settings.jwt_secret.get_secret_value()
    try:
        tenant_id = tenant_from_token(credentials.credentials, secret)
    except InvalidTokenError as error:
        raise HTTPException(status.HTTP_401_UNAUTHORIZED, "invalid token") from error
    return TenantDb(request.app.state.pool, tenant_id)


Db = Annotated[TenantDb, Depends(tenant_db)]


def create_app(settings: Settings | None = None) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        app.state.settings = settings or Settings()
        app.state.pool = open_pool(
            app.state.settings.app_database_url, max_size=app.state.settings.api_pool_size
        )
        yield
        app.state.pool.close()

    app = FastAPI(title="flow-poc", lifespan=lifespan)

    @app.get("/healthz")
    def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/readyz")
    def readyz(request: Request) -> dict[str, str]:
        pool: Pool = request.app.state.pool
        with pool.connection() as conn:
            conn.execute("SELECT 1")
        return {"status": "ready"}

    @app.post("/v1/files", response_model=FileRegistered)
    def register_file(body: FileIn, response: Response, db: Db) -> catalog.Registered:
        with db.transaction() as conn:
            registered = catalog.register_file(conn, **body.model_dump())
        if registered.work_item_created:
            response.status_code = status.HTTP_201_CREATED
        return registered

    @app.get("/v1/files", response_model=FilePage)
    def list_files(
        db: Db,
        limit: Annotated[int, Query(ge=1, le=MAX_PAGE_SIZE)] = 50,
        after: UUID | None = None,
        exposure: Exposure | None = None,
    ) -> dict[str, object]:
        with db.transaction() as conn:
            rows = catalog.list_files(conn, limit=limit, after=after, exposure=exposure)
        next_after = rows[-1]["file_id"] if len(rows) == limit else None
        return {"items": rows, "next_after": next_after}

    @app.get("/v1/work-items/summary")
    def work_summary(db: Db) -> dict[Status, int]:
        with db.transaction() as conn:
            return catalog.work_summary(conn)

    @app.get("/v1/work-items/quarantined", response_model=list[QuarantinedOut])
    def list_quarantined(
        db: Db,
        limit: Annotated[int, Query(ge=1, le=MAX_PAGE_SIZE)] = 50,
        offset: Annotated[int, Query(ge=0)] = 0,
        sort: Literal["created_at", "attempts"] = "created_at",
        error_contains: str | None = None,
    ) -> list[dict[str, Any]]:
        with db.transaction() as conn:
            return catalog.list_quarantined(
                conn, limit=limit, offset=offset, sort=sort, error_contains=error_contains
            )

    @app.post("/v1/work-items/replay")
    def replay(body: ReplayIn, db: Db) -> dict[str, int]:
        with db.transaction() as conn:
            replayed = catalog.replay(
                conn, include_failed=body.include_failed, delay_seconds=body.delay_seconds
            )
        logger.info("replayed %d work items", replayed, extra={"tenant_id": str(db.tenant_id)})
        return {"replayed": replayed}

    return app
