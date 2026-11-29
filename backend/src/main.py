import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from scripts.seed_demo import seed
from src.config import SEED_DEMO
from src.database import engine
from src.domain.spec import TITLE
from src.http_support import database_error, request_metadata
from src.models import metadata
from src.routes import auth, batches, runs, system


def upgrade_schema() -> None:
    """Apply the seal columns to a database created by an earlier build.

    ``create_all`` only creates missing tables, so an existing demo volume
    needs the payload nullability and the seal marker added explicitly.
    """
    if engine.dialect.name != "postgresql":
        return
    statements = (
        "ALTER TABLE input_batches ADD COLUMN IF NOT EXISTS sealed_at_ms BIGINT",
        "ALTER TABLE input_batches ALTER COLUMN payload DROP NOT NULL",
        "CREATE INDEX IF NOT EXISTS runs_input_status ON runs (input_id, status)",
    )
    with engine.begin() as connection:
        for statement in statements:
            connection.execute(text(statement))


@asynccontextmanager
async def lifespan(_app):
    metadata.create_all(engine)
    upgrade_schema()
    if SEED_DEMO:
        try:
            seed()
        except Exception:
            logging.getLogger(__name__).exception("Could not install demo data")
    yield
    engine.dispose()


app = FastAPI(title=TITLE, lifespan=lifespan, docs_url=None, redoc_url=None)
app.middleware("http")(request_metadata)
app.add_exception_handler(SQLAlchemyError, database_error)
for section in (system, auth, batches, runs):
    app.include_router(section.router)
