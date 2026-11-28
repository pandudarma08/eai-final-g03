from fastapi import FastAPI

app = FastAPI(title="Pemesanan Ruang API")


@app.get("/health")
def health():
    return {"status": "ok", "service": "app-a"}