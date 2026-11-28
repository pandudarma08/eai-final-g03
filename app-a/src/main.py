import os

import grpc
import httpx
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

import room_pb2
import room_pb2_grpc

ROOM_SERVICE_URL = os.getenv(
    "ROOM_SERVICE_URL",
    "http://app-b:8000",
).rstrip("/")

ROOM_GRPC_ADDRESS = os.getenv(
    "ROOM_GRPC_ADDRESS",
    "app-b:50051",
)


class Room(BaseModel):
    id: str
    name: str
    capacity: int
    location: str


class SlotAvailability(BaseModel):
    available: bool
    reason: str


app = FastAPI(title="Pemesanan Ruang API")


@app.get("/health")
def health():
    return {"status": "ok", "service": "app-a"}


@app.get("/v1/rooms", response_model=list[Room])
def rooms():
    try:
        response = httpx.get(
            f"{ROOM_SERVICE_URL}/v1/rooms",
            timeout=2.0,
        )
        response.raise_for_status()
    except httpx.HTTPError as error:
        raise HTTPException(
            status_code=503,
            detail="Room service unavailable",
        ) from error

    return response.json()


@app.get("/v1/slots/check", response_model=SlotAvailability)
def check_slot(
    room_id: str,
    booking_date: str,
    start_time: str,
    end_time: str,
):
    request = room_pb2.CheckSlotAvailabilityRequest(
        room_id=room_id,
        booking_date=booking_date,
        start_time=start_time,
        end_time=end_time,
    )

    try:
        with grpc.insecure_channel(ROOM_GRPC_ADDRESS) as channel:
            stub = room_pb2_grpc.RoomServiceStub(channel)
            response = stub.CheckSlotAvailability(
                request,
                timeout=2.0,
            )
    except grpc.RpcError as error:
        if error.code() == grpc.StatusCode.INVALID_ARGUMENT:
            raise HTTPException(
                status_code=422,
                detail=error.details(),
            ) from error

        if error.code() == grpc.StatusCode.DEADLINE_EXCEEDED:
            raise HTTPException(
                status_code=504,
                detail="Room service timeout",
            ) from error

        raise HTTPException(
            status_code=503,
            detail="Room service unavailable",
        ) from error

    return SlotAvailability(
        available=response.available,
        reason=response.reason,
    )