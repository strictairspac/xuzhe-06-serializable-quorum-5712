from uuid import uuid4

from sqlalchemy import and_, or_, select

from src.constants import Action, LEASE_MS, MAX_ATTEMPTS, Status
from src.database import engine
from src.encoding import checksum, now_ms
from src.models import inputs, results, runs
from src.repositories.audit import record
from src.repositories.batches import register_run, settle


public = [column for column in runs.c if column.name not in {"claim", "lease_at_ms"}]


def enqueue(batch_id: str, actor: str):
    with engine.begin() as connection:
        return register_run(connection, batch_id, actor)


def _fail(connection, row, now: int, message: str) -> None:
    connection.execute(runs.update().where(runs.c.id == row["id"]).values(
        status=Status.FAILED, finished_at_ms=now, claim=None, lease_at_ms=None, error=message,
    ))
    record(connection, row["actor"], Action.COMPLETE, row["id"])
    settle(connection, row["input_id"], row["actor"])


def claim_next():
    with engine.begin() as connection:
        now = now_ms()
        claimable = or_(
            runs.c.status == Status.QUEUED,
            and_(runs.c.status == Status.RUNNING, runs.c.lease_at_ms <= now),
        )
        query = select(runs).where(claimable).order_by(runs.c.created_at_ms, runs.c.id)
        row = connection.execute(query.limit(1).with_for_update(skip_locked=True)).mappings().first()
        if row is None:
            return None
        if row["attempts"] >= MAX_ATTEMPTS:
            _fail(connection, row, now, "Execution lease expired repeatedly")
            return None
        payload = connection.execute(
            select(inputs.c.payload).where(inputs.c.id == row["input_id"])
        ).scalar_one_or_none()
        if payload is None:
            # A sealed batch keeps its roster until every accepted run has
            # finished, so a missing payload means this run cannot be replayed.
            _fail(connection, row, now, "Input roster is no longer available")
            return None
        claim = str(uuid4())
        connection.execute(runs.update().where(runs.c.id == row["id"]).values(
            status=Status.RUNNING, attempts=row["attempts"] + 1, claim=claim,
            lease_at_ms=now + LEASE_MS,
        ))
        return row["id"], claim, row["actor"], payload


def finish(run_id: str, claim: str, actor: str, evidence=None, error=None) -> bool:
    with engine.begin() as connection:
        statement = runs.update().where(
            runs.c.id == run_id, runs.c.claim == claim, runs.c.status == Status.RUNNING,
        ).values(
            status=Status.FAILED if error else Status.SUCCEEDED, finished_at_ms=now_ms(),
            claim=None, lease_at_ms=None, error=error,
        )
        if connection.execute(statement).rowcount != 1:
            return False
        if error is None:
            connection.execute(results.insert().values(
                run_id=run_id, checksum=checksum(evidence), evidence=evidence,
            ))
        record(connection, actor, Action.COMPLETE, run_id)
        input_id = connection.execute(
            select(runs.c.input_id).where(runs.c.id == run_id)
        ).scalar_one()
        settle(connection, input_id, actor)
        return True


def get_run(run_id: str):
    query = select(
        *public, results.c.evidence, results.c.checksum,
        inputs.c.checksum.label("input_checksum"), inputs.c.sealed_at_ms.label("input_sealed_at_ms"),
    ).select_from(
        runs.join(inputs, runs.c.input_id == inputs.c.id)
        .outerjoin(results, runs.c.id == results.c.run_id)
    ).where(runs.c.id == run_id)
    with engine.connect() as connection:
        row = connection.execute(query).mappings().first()
        return dict(row) if row else None


def list_runs(limit: int, offset: int):
    results_query = select(*public).order_by(runs.c.created_at_ms.desc(), runs.c.id.desc())
    with engine.connect() as connection:
        return [dict(row) for row in connection.execute(results_query.limit(limit).offset(offset)).mappings()]
