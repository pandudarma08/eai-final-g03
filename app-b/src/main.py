import socket
from concurrent import futures
from contextlib import asynccontextmanager
from datetime import date, time

import grpc
from fastapi import FastAPI
from pydantic import BaseModel

import room_pb2
import room_pb2_grpc
from database import (
    check_database,
    check_slot_availability,
    get_rooms,
    init_db,
)


class Room(BaseModel):
    id: str
    name: str
    capacity: int
    location: str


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
    grpc_server = start_grpc_server()
    yield
    grpc_server.stop(grace=5).wait()


app = FastAPI(title="Pengelola Ruang API", lifespan=lifespan)


@app.get("/health")
def health():
    check_database()
    with socket.create_connection(("127.0.0.1", 50051), timeout=1):
        pass
    return {"status": "ok", "service": "app-b"}


@app.get("/v1/rooms", response_model=list[Room])
def rooms():
    return get_rooms()