import os
import json
import asyncio
from urllib.parse import urlencode

from channels.generic.websocket import AsyncWebsocketConsumer


class DeepgramProxyConsumer(AsyncWebsocketConsumer):
    """Bidirectional proxy between browser and Deepgram realtime WS.

    Browser connects to /dg_ws. We open a connection to Deepgram and forward
    binary audio frames upstream and transcription messages downstream.
    """

    async def connect(self):
        self.dg_ws = None
        self.dg_task = None
        self.closed = False

        api_key = os.getenv("DEEPGRAM_API_KEY", "")
        if not api_key:
            await self.close()
            return

        await self.accept()
        self.api_key = api_key

    async def receive(self, text_data=None, bytes_data=None):
        # First text message is expected to be config {sample_rate, model}
        if self.dg_ws is None and text_data:
            try:
                cfg = json.loads(text_data or "{}")
            except Exception:
                cfg = {}
            sample_rate = int(cfg.get("sample_rate") or 16000)
            model = cfg.get("model") or "flux-general-en"
            await self._open_deepgram(sample_rate, model)
            # Notify connected
            try:
                await self.send(json.dumps({"type": "Connected"}))
            except Exception:
                pass
            return

        # Forward audio to Deepgram
        if bytes_data is not None and self.dg_ws is not None:
            try:
                await self.dg_ws.send(bytes_data)
            except Exception:
                pass

    async def disconnect(self, code):
        self.closed = True
        try:
            if self.dg_ws is not None:
                await self.dg_ws.close()
        except Exception:
            pass

    async def _open_deepgram(self, sample_rate: int, model: str):
        qs = urlencode({
            "model": model,
            "encoding": "linear16",
            "sample_rate": str(sample_rate),
            "channels": "1",
            "interim_results": "true",
            "smart_format": "true",
            "punctuate": "true",
        })
        url = f"wss://api.deepgram.com/v2/listen?{qs}"

        async def reader():
            try:
                import websockets
                async with websockets.connect(
                    url,
                    extra_headers=[("Authorization", f"Token {self.api_key}")],
                    max_queue=32,
                ) as ws:
                    self.dg_ws = ws
                    # Send v2 start config
                    try:
                        await ws.send(json.dumps({
                            "type": "start",
                            "config": {
                                "model": model,
                                "encoding": "linear16",
                                "sample_rate": sample_rate,
                                "channels": 1,
                                "interim_results": True,
                                "smart_format": True,
                                "punctuate": True,
                            }
                        }))
                    except Exception:
                        pass

                    while not self.closed:
                        try:
                            msg = await ws.recv()
                        except Exception:
                            break
                        try:
                            await self.send(msg)
                        except Exception:
                            break
            finally:
                try:
                    await self.close()
                except Exception:
                    pass

        # Launch background reader
        self.dg_task = asyncio.create_task(reader())


# ASGI entry point wrapper for URLRouter
deepgram_ws_app = DeepgramProxyConsumer.as_asgi()


