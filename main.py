import json
import asyncio
from fastapi import FastAPI, Request
from fastapi.responses import StreamingResponse

app = FastAPI()

@app.post("/stream")
async def stream_response(request: Request):
    body = await request.json()
    prompt = body.get("prompt")
    stream = body.get("stream")

    if stream is not True:
        return {"error": "stream must be true"}

    async def event_generator():
        chunks = [
            "First",
            " chunk",
            " of streamed",
            " response"
        ]

        try:
            for chunk in chunks:
                payload = {
                    "choices": [
                        {
                            "delta": {
                                "content": chunk
                            }
                        }
                    ]
                }

                yield f"data: {json.dumps(payload, ensure_ascii=False)}\n\n"
                await asyncio.sleep(0.2)

            yield "data: [DONE]\n\n"

        except Exception as e:
            yield f"data: {json.dumps({'error': str(e)})}\n\n"

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream; charset=utf-8",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no"
        }
    )
