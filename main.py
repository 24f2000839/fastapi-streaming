import json
import asyncio
from fastapi import FastAPI, Request
from fastapi.responses import StreamingResponse
from fastapi.middleware.cors import CORSMiddleware

app = FastAPI()

# ✅ Required for browser validator
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

@app.post("/stream")
async def stream_response(request: Request):
    body = await request.json()
    prompt = body.get("prompt")
    stream = body.get("stream")

    if stream is not True or not prompt:
        return {"error": "Invalid request"}

    async def event_generator():
        try:
            # 🔴 Explicit small chunks (valid
