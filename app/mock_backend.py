"""A stand-in 'real' service so the gateway has something to protect."""

from fastapi import FastAPI

app = FastAPI(title="Mock Backend")


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.get("/hello")
async def hello():
    return {"message": "hello from the backend"}


@app.get("/data/{item_id}")
async def get_data(item_id: str):
    return {"item_id": item_id, "value": "some expensive computed result"}
