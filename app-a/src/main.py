import os

import httpx
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

ROOM_SERVICE_URL = os.getenv(
    "ROOM_SERVICE_URL",
    "http://app-b:8000",
).rstrip("/")


class Room(BaseModel):
    id: str
    name: str
    capacity: int
    location: str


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