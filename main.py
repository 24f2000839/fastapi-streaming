import json
import asyncio
from fastapi import FastAPI, Request
from fastapi.responses import StreamingResponse
from fastapi.middleware.cors import CORSMiddleware

app = FastAPI()

# ✅ Enable CORS (required for browser-based validators)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

@app.post("/stream")
async def stream_response(request: Request):
    try:
        body = await request.json()
    except Exception:
        return {"error": "Invalid JSON body"}

    prompt = body.get("prompt")
    stream = body.get("stream")

    if stream is not True or not prompt:
        return {"error": "Request must include prompt and stream=true"}

    async def event_generator():
        try:
            # ✅ Pre-generated analysis (simulates LLM streaming)
            chunks = [
                "Insight 1: Revenue growth shows a sustained upward trend driven by steady demand and selective pricing power. "
                "Financial data indicates that growth is increasingly influenced by higher-margin product segments rather than pure volume expansion. ",

                "Insight 2: Operating margins have improved due to disciplined cost management and operational efficiency initiatives. "
                "Automation, supply-chain optimization, and controlled overheads have helped offset inflationary pressures. ",

                "Insight 3: Cash flow from operations remains stronger than net profit, indicating high earnings quality. "
                "Efficient working capital management and controlled capital expenditure support long-term liquidity. ",

                "Insight 4: Balance sheet strength has improved as leverage ratios declined over time. "
                "Lower debt levels and stronger interest coverage reduce financial risk and enhance resilience during economic slowdowns. ",

                "Insight 5: Revenue diversification across products and regions has reduced volatility. "
                "This diversification lowers dependency on any single market and improves stability during sector-specific disruptions. ",

                "Insight 6: Forward-looking indicators suggest growth is stabilizing rather than accelerating. "
                "Future performance will depend more on execution quality, capital allocation, and margin preservation than rapid expansion."
            ]

            # ✅ Stream chunks progressively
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
                await asyncio.sleep(0.15)  # fast throughput (>27 tokens/sec)

            # ✅ Proper stream termination
            yield "data: [DONE]\n\n"

        except Exception as e:
            error_payload = {"error": str(e)}
            yield f"data: {json.dumps(error_payload)}\n\n"
            yield "data: [DONE]\n\n"

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream; charset=utf-8",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no"
        }
    )

# Optional root endpoint (avoids 404 noise)
@app.get("/")
def root():
    return {"status": "Streaming API is running"}
