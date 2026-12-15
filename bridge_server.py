import asyncio
import json
import os
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from pocketoptionapi_async.client import AsyncPocketOptionClient

app = FastAPI(title="Pocket Signal Bridge")

SSID = os.getenv("POCKET_SSID", "").strip()
PO_CLIENT: AsyncPocketOptionClient | None = None
CLIENT_LOCK = asyncio.Lock()


async def get_client() -> AsyncPocketOptionClient:
    global PO_CLIENT
    async with CLIENT_LOCK:
        if PO_CLIENT is None:
            if not SSID:
                raise RuntimeError("Missing POCKET_SSID environment variable on Render.")
            client = AsyncPocketOptionClient(ssid=SSID)
            await client.connect()
            PO_CLIENT = client
        return PO_CLIENT


async def keepalive_ping(websocket: WebSocket, interval: float = 2.0):
    """Voye yon ping chak 2 segonn bay kliyan WebSocket la pou kenbe koneksyon an vivan."""
    while True:
        await asyncio.sleep(interval)
        await websocket.send_text(json.dumps({"type": "ping"}))


@app.get("/health")
async def health():
    return {"status": "ok", "ssid_set": bool(SSID)}


@app.websocket("/ws")
async def ws_endpoint(websocket: WebSocket):
    await websocket.accept()
    ping_task = asyncio.create_task(keepalive_ping(websocket, interval=2.0))
    try:
        client = await get_client()
        await websocket.send_text(json.dumps({
            "type": "status",
            "message": "Connected to PocketOption"
        }))

        while True:
            raw = await websocket.receive_text()
            data = json.loads(raw)
            action = data.get("action", "")
            asset = data.get("asset", "EURUSD_otc")
            timeframe = int(data.get("timeframe", 60))

            if action in ("subscribe", "get_candles"):
                candles = await client.get_candles(asset, timeframe, 50)
                balance = None
                try:
                    bal = await client.get_balance()
                    balance = getattr(bal, "balance", bal)
                except Exception:
                    balance = None

                await websocket.send_text(json.dumps({
                    "type": "candles",
                    "asset": asset,
                    "timeframe": timeframe,
                    "balance": balance,
                    "candles": candles if isinstance(candles, list) else []
                }, default=str))

            elif action == "ping":
                await websocket.send_text(json.dumps({"type": "pong"}))

    except WebSocketDisconnect:
        pass
    except Exception as exc:
        try:
            await websocket.send_text(json.dumps({
                "type": "error",
                "message": str(exc)
            }))
        except Exception:
            pass
    finally:
        ping_task.cancel()
        try:
            await ping_task
        except asyncio.CancelledError:
            pass
                
