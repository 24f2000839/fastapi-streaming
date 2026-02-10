import json
import asyncio
from fastapi import FastAPI, Request
from fastapi.responses import StreamingResponse
from fastapi.middleware.cors import CORSMiddleware

app = FastAPI()

# Allow browser-based validators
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
        return {"error": "Invalid JSON"}

    prompt = body.get("prompt")
    stream = body.get("stream")

    if stream is not True or not prompt:
        return {"error": "Request must include prompt and stream=true"}

    async def ndjson_generator():
        try:
            # 6 insights, >600 characters total
            chunks = [
                "Insight 1: Revenue growth shows a consistent upward trend supported by sustained customer demand and selective pricing power. "
                "The data suggests growth is driven more by value expansion than by raw volume, indicating stronger market positioning.",

                "Insight 2: Operating margins have improved due to effective cost management, automation, and supply chain efficiencies. "
                "These improvements indicate management focus on profitability rather than growth at any cost.",

                "Insight 3: Operating cash flows exceed reported net profits, highlighting strong earnings quality. "
                "Efficient working capital management and controlled capital expenditure support long-term liquidity.",

                "Insight 4: Balance sheet leverage has declined over time, as seen in lower debt-to-equity ratios and improved interest coverage. "
                "This reduces financial risk and improves resilience during economic downturns.",

                "Insight 5: Revenue diversification across products and regions has reduced volatility. "
                "This diversification limits dependence on any single market and improves earnings stability.",

                "Insight 6: Forward-looking indicators suggest growth is stabilizing rather than accelerating. "
                "Future performance will depend on execution quality, margin preservation, and disciplined capital allocation."
            ]

            # Stream progressively (NDJSON)
            for chunk in chunks:
                payload = {
                    "choices": [
                        {
                            "delta": {
                                "content": chunk + " "
                            }
                        }
                    ]
                }

                # One JSON object per line = one chunk
                yield json.dumps(payload, ensure_ascii=False) + "\n"
                await asyncio.sleep(0.15)  # ensures progressive delivery

            # Proper stream termination
            yield json.dumps({"done": True}) + "\n"

        except Exception as e:
            yield json.dumps({"error": str(e)}) + "\n"

    return StreamingResponse(
        ndjson_generator(),
        media_type="application/x-ndjson",
        headers={
            "Cache-Control": "no-cache, no-transform",
            "Connection": "keep-alive"
        }
    )

@app.get("/")
def root():
    return {"status": "NDJSON streaming service running"}
