from sqlalchemy import func, select

from src.constants import Action, Status
from src.database import engine
from src.encoding import checksum, new_id, now_ms
from src.models import inputs, runs
from src.repositories.audit import record


OPEN_STATUSES = (Status.QUEUED, Status.RUNNING)


class BatchMissing(Exception):
    """The requested batch does not exist."""


class BatchSealed(Exception):
    """The batch was sealed, so no further run may be accepted for it."""


def create_batch(label: str, payload: dict, owner: str):
    row = {
        "id": new_id(), "label": label, "owner": owner, "payload": payload,
        "checksum": checksum(payload), "is_demo": False, "created_at_ms": now_ms(),
    }
    with engine.begin() as connection:
        connection.execute(inputs.insert().values(**row))
        record(connection, owner, Action.NEW_INPUT, row["id"])
    return row


def read_batch(batch_id: str):
    with engine.connect() as connection:
        row = connection.execute(select(inputs).where(inputs.c.id == batch_id)).mappings().first()
        return dict(row) if row else None


def list_batches(limit: int, offset: int):
    columns = [column for column in inputs.c if column.name != "payload"]
    query = select(*columns).order_by(inputs.c.created_at_ms.desc(), inputs.c.id.desc())
    with engine.connect() as connection:
        return [dict(row) for row in connection.execute(query.limit(limit).offset(offset)).mappings()]


def open_run_count(connection, batch_id: str) -> int:
    """Accepted runs that have not reached a terminal state yet."""
    return connection.scalar(
        select(func.count()).select_from(runs).where(
            runs.c.input_id == batch_id, runs.c.status.in_(OPEN_STATUSES),
        )
    )


def settle(connection, batch_id: str, actor: str) -> bool:
    """Release the roster payload once a sealed batch has no open runs left.

    The batch row is locked first, so the open-run count and the payload
    removal are one atomic decision. A run is either queued before this
    lock (and therefore counted) or blocked here and sees the seal.
    """
    row = connection.execute(
        select(inputs.c.sealed_at_ms, inputs.c.payload).where(inputs.c.id == batch_id).with_for_update()
    ).mappings().first()
    if row is None or row["sealed_at_ms"] is None or row["payload"] is None:
        return False
    if open_run_count(connection, batch_id) != 0:
        return False
    connection.execute(inputs.update().where(inputs.c.id == batch_id).values(payload=None))
    record(connection, actor, Action.PURGE, batch_id)
    return True


def _seal_view(connection, batch_id: str) -> dict:
    row = connection.execute(
        select(
            inputs.c.id, inputs.c.label, inputs.c.owner, inputs.c.checksum,
            inputs.c.sealed_at_ms, inputs.c.payload,
        ).where(inputs.c.id == batch_id)
    ).mappings().one()
    return {
        "id": row["id"],
        "label": row["label"],
        "owner": row["owner"],
        "checksum": row["checksum"],
        "sealed": True,
        "sealed_at_ms": row["sealed_at_ms"],
        "payload_retained": row["payload"] is not None,
        "open_runs": open_run_count(connection, batch_id),
    }


def seal_batch(actor: str, batch_id: str) -> dict:
    """Seal a batch. Repeated seals converge and never re-stamp the epoch."""
    with engine.begin() as connection:
        row = connection.execute(
            select(inputs.c.id, inputs.c.sealed_at_ms).where(inputs.c.id == batch_id).with_for_update()
        ).mappings().first()
        if row is None:
            raise BatchMissing()
        if row["sealed_at_ms"] is None:
            connection.execute(
                inputs.update().where(inputs.c.id == batch_id).values(sealed_at_ms=now_ms())
            )
            record(connection, actor, Action.SEAL, batch_id)
        # Runs accepted before this point keep the original roster. If none
        # are open, the payload is released in the same transaction.
        settle(connection, batch_id, actor)
        return _seal_view(connection, batch_id)


def register_run(connection, batch_id: str, actor: str) -> dict:
    """Insert a queued run while the batch row lock decides seal ordering.

    Called from the enqueue transaction, so a run either commits before the
    seal (and the seal counts it) or blocks and is rejected afterwards.
    """
    row = connection.execute(
        select(inputs.c.sealed_at_ms, inputs.c.payload).where(inputs.c.id == batch_id).with_for_update()
    ).mappings().first()
    if row is None:
        raise BatchMissing()
    if row["sealed_at_ms"] is not None or row["payload"] is None:
        raise BatchSealed()
    run = {
        "id": new_id(), "input_id": batch_id, "actor": actor,
        "status": Status.QUEUED, "attempts": 0, "created_at_ms": now_ms(),
    }
    connection.execute(runs.insert().values(**run))
    record(connection, actor, Action.QUEUE, run["id"])
    return run
