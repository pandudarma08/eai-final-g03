from contextlib import asynccontextmanager

from fastapi import FastAPI
from pydantic import BaseModel

from database import check_database, get_rooms, init_db


class Room(BaseModel):
    id: str
    name: str
    capacity: int
    location: str


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    yield


app = FastAPI(title="Pengelola Ruang API", lifespan=lifespan)


@app.get("/health")
def health():
    check_database()
    return {"status": "ok", "service": "app-b"}


@app.get("/v1/rooms", response_model=list[Room])
def rooms():
    return get_rooms()