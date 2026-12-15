import asyncio
import json
import os
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from pocketoptionapi_async.client import AsyncPocketOptionClient

app = FastAPI(title="Pocket Signal Bridge")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

SSID = os.getenv("POCKET_SSID", "").strip()
PO_CLIENT: AsyncPocketOptionClient | None = None
CLIENT_LOCK = asyncio.Lock()


async def reset_client():
    global PO_CLIENT
    if PO_CLIENT is not None:
        try:
            await PO_CLIENT.disconnect()
        except Exception:
            pass
        PO_CLIENT = None


async def get_client(force_reconnect: bool = False) -> AsyncPocketOptionClient:
    global PO_CLIENT
    async with CLIENT_LOCK:
        if force_reconnect:
            await reset_client()

        if PO_CLIENT is not None and getattr(PO_CLIENT, "is_connected", True) is False:
            await reset_client()

        if PO_CLIENT is None:
            if not SSID:
                raise RuntimeError("Missing POCKET_SSID environment variable on Render.")
            client = AsyncPocketOptionClient(ssid=SSID)
            await asyncio.wait_for(client.connect(), timeout=15)
            PO_CLIENT = client

        return PO_CLIENT


async def keepalive_ping(websocket: WebSocket, interval: float = 2.0):
    """Voye yon ping chak 2 segonn bay kliyan WebSocket la pou kenbe koneksyon an vivan."""
    while True:
        await asyncio.sleep(interval)
        await websocket.send_text(json.dumps({"type": "ping"}))


@app.get("/health")
async def health():
    connected = bool(PO_CLIENT is not None and getattr(PO_CLIENT, "is_connected", False))
    return {
        "status": "ok",
        "ssid_set": bool(SSID),
        "po_connected": connected
    }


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
            asset = str(data.get("asset", "EURUSD_otc")).strip() or "EURUSD_otc"
            timeframe = int(data.get("timeframe", 60))
            count = int(data.get("count", 50))

            if action in ("subscribe", "get_candles"):
                try:
                    client = await get_client()
                    candles = await asyncio.wait_for(
                        client.get_candles(asset, timeframe, count),
                        timeout=12
                    )
                except asyncio.TimeoutError:
                    # Re-inisyalize kliyan an si l te bloke apre yon dekoneksyon
                    await get_client(force_reconnect=True)
                    await websocket.send_text(json.dumps({
                        "type": "error",
                        "asset": asset,
                        "timeframe": timeframe,
                        "message": f"Timeout pou {asset}: PocketOption pa voye bouji a tan (tcheke logs pou wè si li fèmen ak 41)."
                    }))
                    continue
                except Exception as fetch_exc:
                    await get_client(force_reconnect=True)
                    await websocket.send_text(json.dumps({
                        "type": "error",
                        "asset": asset,
                        "timeframe": timeframe,
                        "message": str(fetch_exc)
                    }))
                    continue

                balance = None
                try:
                    bal = await asyncio.wait_for(client.get_balance(), timeout=8)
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
            
