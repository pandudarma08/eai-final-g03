import asyncio
import os
import secrets
import socket
from concurrent import futures
from contextlib import asynccontextmanager, suppress
from datetime import date, time
from pathlib import Path

import grpc
from fastapi import FastAPI, Header, HTTPException
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel
from consumer import (
    consume_commands,
    pause_worker as pause_command_worker,
    resume_worker as resume_command_worker,
    worker_is_running,
)
from event_outbox import dispatch_events

import room_pb2
import room_pb2_grpc
from database import (
    check_database,
    check_slot_availability,
    get_bookings,
    get_rooms,
    init_db,
)

OPERATOR_TOKEN = os.getenv("OPERATOR_TOKEN", "").strip()


class Room(BaseModel):
    id: str
    name: str
    capacity: int
    location: str


class Booking(BaseModel):
    id: str
    transaction_id: str
    room_id: str
    booking_date: date
    start_time: time
    end_time: time
    status: str
    correlation_id: str | None = None


class WorkerStatus(BaseModel):
    running: bool


class RoomService(room_pb2_grpc.RoomServiceServicer):
    def CheckSlotAvailability(self, request, context):
        try:
            booking_date = date.fromisoformat(request.booking_date)
            start_time = time.fromisoformat(request.start_time)
            end_time = time.fromisoformat(request.end_time)
        except ValueError:
            context.abort(
                grpc.StatusCode.INVALID_ARGUMENT,
                "Use YYYY-MM-DD for date and HH:MM for time",
            )

        if start_time >= end_time:
            context.abort(
                grpc.StatusCode.INVALID_ARGUMENT,
                "end_time must be later than start_time",
            )

        available, reason = check_slot_availability(
            request.room_id,
            booking_date.isoformat(),
            start_time.strftime("%H:%M"),
            end_time.strftime("%H:%M"),
        )

        return room_pb2.CheckSlotAvailabilityResponse(
            available=available,
            reason=reason,
        )


def start_grpc_server():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    room_pb2_grpc.add_RoomServiceServicer_to_server(
        RoomService(),
        server,
    )
    server.add_insecure_port("0.0.0.0:50051")
    server.start()
    return server


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    resume_command_worker()
    grpc_server = start_grpc_server()
    consumer = asyncio.create_task(consume_commands())
    event_dispatcher = asyncio.create_task(dispatch_events())
    yield
    consumer.cancel()
    event_dispatcher.cancel()
    with suppress(asyncio.CancelledError):
        await consumer
    with suppress(asyncio.CancelledError):
        await event_dispatcher
    grpc_server.stop(grace=5).wait()


app = FastAPI(title="Pengelola Ruang API", lifespan=lifespan)


def require_operator(authorization: str | None):
    if not OPERATOR_TOKEN:
        raise HTTPException(
            status_code=503,
            detail="OPERATOR_TOKEN belum dikonfigurasi",
        )

    scheme, _, token = (authorization or "").partition(" ")

    if scheme.lower() != "bearer" or not secrets.compare_digest(
        token.strip(),
        OPERATOR_TOKEN,
    ):
        raise HTTPException(
            status_code=401,
            detail="Token operator tidak valid",
            headers={"WWW-Authenticate": "Bearer"},
        )


@app.get("/health")
def health():
    check_database()
    with socket.create_connection(("127.0.0.1", 50051), timeout=1):
        pass
    return {"status": "ok", "service": "app-b"}


@app.get("/v1/rooms", response_model=list[Room])
def rooms():
    return get_rooms()


@app.get("/v1/bookings", response_model=list[Booking])
def bookings():
    return get_bookings()


@app.get("/v1/worker/status", response_model=WorkerStatus)
async def worker_status(
    authorization: str | None = Header(default=None),
):
    require_operator(authorization)
    return WorkerStatus(running=worker_is_running())


@app.post("/v1/worker/pause", response_model=WorkerStatus)
async def worker_pause(
    authorization: str | None = Header(default=None),
):
    require_operator(authorization)
    pause_command_worker()
    return WorkerStatus(running=worker_is_running())


@app.post("/v1/worker/resume", response_model=WorkerStatus)
async def worker_resume(
    authorization: str | None = Header(default=None),
):
    require_operator(authorization)
    resume_command_worker()
    return WorkerStatus(running=worker_is_running())


STATIC_DIR = Path(__file__).resolve().parent / "static"

app.mount(
    "/",
    StaticFiles(directory=STATIC_DIR, html=True),
    name="static",
)
