from fastapi import FastAPI

app = FastAPI(title="Pengelola Ruang API")


@app.get("/health")
def health():
    return {"status": "ok", "service": "app-b"}