import asyncio
import os
from contextlib import asynccontextmanager, suppress
from datetime import date, datetime, time, timezone
from pathlib import Path
from uuid import uuid4

import grpc
import httpx
from fastapi import FastAPI, HTTPException
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

import room_pb2
import room_pb2_grpc
from database import (
    check_database,
    create_booking,
    get_booking,
    get_bookings,
    init_db,
)
from event_consumer import consume_booking_events
from outbox import dispatch_outbox

ROOM_SERVICE_URL = os.getenv(
    "ROOM_SERVICE_URL",
    "http://app-b:8000",
).rstrip("/")

ROOM_GRPC_ADDRESS = os.getenv(
    "ROOM_GRPC_ADDRESS",
    "app-b:50051",
)

COMMAND_SCHEMA_VERSION = 1


class Room(BaseModel):
    id: str
    name: str
    capacity: int
    location: str


class SlotAvailability(BaseModel):
    available: bool
    reason: str


class BookingRequest(BaseModel):
    room_id: str
    booking_date: date
    start_time: time
    end_time: time


class BookingResult(BaseModel):
    transaction_id: str
    correlation_id: str
    status: str


class Booking(BaseModel):
    id: str
    transaction_id: str
    room_id: str
    booking_date: date
    start_time: time
    end_time: time
    status: str


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    dispatcher = asyncio.create_task(dispatch_outbox())
    event_consumer = asyncio.create_task(consume_booking_events())
    yield
    dispatcher.cancel()
    event_consumer.cancel()
    with suppress(asyncio.CancelledError):
        await dispatcher
    with suppress(asyncio.CancelledError):
        await event_consumer


app = FastAPI(title="Pemesanan Ruang API", lifespan=lifespan)


@app.get("/health")
def health():
    check_database()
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


def get_slot_availability(
    room_id: str,
    booking_date: date,
    start_time: time,
    end_time: time,
):
    request = room_pb2.CheckSlotAvailabilityRequest(
        room_id=room_id,
        booking_date=booking_date.isoformat(),
        start_time=start_time.strftime("%H:%M"),
        end_time=end_time.strftime("%H:%M"),
    )

    try:
        with grpc.insecure_channel(ROOM_GRPC_ADDRESS) as channel:
            stub = room_pb2_grpc.RoomServiceStub(channel)
            return stub.CheckSlotAvailability(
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


@app.get("/v1/slots/check", response_model=SlotAvailability)
def check_slot(
    room_id: str,
    booking_date: date,
    start_time: time,
    end_time: time,
):
    result = get_slot_availability(
        room_id,
        booking_date,
        start_time,
        end_time,
    )

    return SlotAvailability(
        available=result.available,
        reason=result.reason,
    )


@app.post("/v1/bookings", response_model=BookingResult)
def book_room(request: BookingRequest):
    slot = get_slot_availability(
        request.room_id,
        request.booking_date,
        request.start_time,
        request.end_time,
    )

    if not slot.available:
        status_code = 404 if slot.reason == "Room not found" else 409
        raise HTTPException(status_code=status_code, detail=slot.reason)

    transaction_id = str(uuid4())
    booking_id = str(uuid4())
    correlation_id = str(uuid4())

    command = {
        "message_id": str(uuid4()),
        "transaction_id": transaction_id,
        "correlation_id": correlation_id,
        "schema_version": COMMAND_SCHEMA_VERSION,
        "type": "ProcessBooking",
        "occurred_at": datetime.now(timezone.utc).isoformat(),
        "payload": {
            "booking_id": booking_id,
            "room_id": request.room_id,
            "booking_date": request.booking_date.isoformat(),
            "start_time": request.start_time.strftime("%H:%M"),
            "end_time": request.end_time.strftime("%H:%M"),
        },
    }

    create_booking(command)

    return BookingResult(
        transaction_id=transaction_id,
        correlation_id=correlation_id,
        status="pending",
    )


@app.get("/v1/bookings", response_model=list[Booking])
def bookings():
    return get_bookings()


@app.get("/v1/bookings/{transaction_id}")
def booking_status(transaction_id: str):
    booking = get_booking(transaction_id)

    if booking is None:
        raise HTTPException(status_code=404, detail="Booking not found")

    return booking


STATIC_DIR = Path(__file__).resolve().parent / "static"

app.mount(
    "/",
    StaticFiles(directory=STATIC_DIR, html=True),
    name="static",
)
