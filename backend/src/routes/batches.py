from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query

from src.repositories.batches import (
    BatchMissing, create_batch, list_batches, read_batch, seal_batch,
)
from src.schemas.jobs import BatchCreate
from src.security.access import Actor, actor, can_write


router = APIRouter(prefix="/api/batches", tags=["inputs"])

HIDDEN_COLUMNS = {"payload"}


def sealed_view(row: dict) -> dict:
    """Sealed batches keep their identity and checksum but lose the roster body."""
    retained = row.get("payload") is not None
    if row.get("sealed_at_ms") is None:
        return {**row, "sealed": False, "payload_retained": retained}
    return {
        **{key: value for key, value in row.items() if key not in HIDDEN_COLUMNS},
        "sealed": True,
        "payload_retained": retained,
    }


@router.get("", dependencies=[Depends(actor)])
def batches(limit: int = Query(20, ge=1, le=100), offset: int = Query(0, ge=0)):
    items = [
        {**row, "sealed": row["sealed_at_ms"] is not None}
        for row in list_batches(limit, offset)
    ]
    return {"items": items, "limit": limit, "offset": offset}


@router.get("/{batch_id}", dependencies=[Depends(actor)])
def batch(batch_id: UUID):
    value = read_batch(str(batch_id))
    if value is None:
        raise HTTPException(404, "Input batch not found")
    if value["sealed_at_ms"] is not None:
        return sealed_view(value)
    return {**value, "sealed": False, "payload_retained": True}


@router.post("", status_code=201)
def create(body: BatchCreate, current: Actor = Depends(can_write)):
    return create_batch(body.label, body.data.model_dump(mode="json"), current.email)


@router.post("/{batch_id}/seal")
def seal(batch_id: UUID, current: Actor = Depends(can_write)):
    try:
        return seal_batch(current.email, str(batch_id))
    except BatchMissing:
        raise HTTPException(404, "Input batch not found")
