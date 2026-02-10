import json
import asyncio
from fastapi import FastAPI, Request
from fastapi.responses import StreamingResponse

app = FastAPI()

@app.post("/stream")
async def stream_response(request: Request):
    body = await request.json()
    prompt = body.get("prompt")
    stream = body.get("stream", False)

    if not stream:
        return {"error": "stream must be true"}

    async def event_generator():
        insights = [
            "Insight 1: Revenue growth has shown a consistent upward trend driven by increased demand and pricing power. ",
            "Insight 2: Operating margins improved due to cost optimization, automation, and better supply chain efficiency. ",
            "Insight 3: Cash flow from operations strengthened, indicating improved liquidity and sustainability of earnings. ",
            "Insight 4: Debt-to-equity ratios declined, reflecting better balance sheet health and lower financial risk. ",
            "Insight 5: Diversification across markets reduced exposure to regional economic volatility and sector-specific risks. ",
            "Insight 6: Forward-looking indicators suggest stable earnings growth supported by strong order pipelines and demand forecasts."
        ]

        try:
            for text in insights:
                yield f"data: {json.dumps({'choices':[{'delta':{'content': text}}]})}\n\n"
                await asyncio.sleep(0.5)

            yield "data: [DONE]\n\n"

        except Exception as e:
            yield f"data: {json.dumps({'error': str(e)})}\n\n"

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
        }
    )
