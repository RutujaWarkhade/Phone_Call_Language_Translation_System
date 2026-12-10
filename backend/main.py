"""VoiceBridge backend: WebSocket rooms + translation relay.
Run:  uvicorn main:app --reload --port 8000   (from the backend folder)
"""
import json
from pathlib import Path
from dotenv import load_dotenv
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
import edge_tts
from fastapi import Response

load_dotenv()
from translator import LANGUAGES, translate  # noqa: E402

app = FastAPI(title="VoiceBridge")
rooms: dict[str, dict[str, dict]] = {}  # room -> {client_id: {"ws", "lang", "name"}}
FRONTEND = Path(__file__).parent.parent / "frontend"


@app.get("/api/languages")
def languages():
    return LANGUAGES


async def broadcast_presence(room: str):
    peers = [{"name": c["name"], "lang": c["lang"]} for c in rooms.get(room, {}).values()]
    for c in rooms.get(room, {}).values():
        await c["ws"].send_text(json.dumps({"type": "presence", "peers": peers}))


@app.websocket("/ws/{room}/{name}")
async def ws_endpoint(ws: WebSocket, room: str, name: str, lang: str = "en"):
    await ws.accept()
    if lang not in LANGUAGES:
        lang = "en"
    members = rooms.setdefault(room, {})
    if len(members) >= 2:  # v1 = one-to-one calls
        await ws.send_text(json.dumps({"type": "error", "message": "Room is full (2 people max)."}))
        await ws.close()
        return
    cid = f"{name}-{id(ws)}"
    members[cid] = {"ws": ws, "lang": lang, "name": name}
    await broadcast_presence(room)
    try:
        while True:
            msg = json.loads(await ws.receive_text())
            if msg.get("type") == "speech":
                text, final = msg.get("text", ""), bool(msg.get("final"))
                if not final:
                    continue  # only translate finished phrases
                for pid, peer in list(members.items()):
                    if pid == cid:
                        continue
                    translated = await translate(text, lang, peer["lang"])
                    if not translated:
                        await ws.send_text(json.dumps({
                            "type": "notice",
                            "message": "Translation service is busy. Please wait a minute and try again."}))
                        continue
                    await peer["ws"].send_text(json.dumps({
                        "type": "translation", "from": name, "original": text,
                        "translated": translated, "final": final,
                        "src_lang": lang, "tgt_lang": peer["lang"],
                    }))
    except WebSocketDisconnect:
        pass
    finally:
        members.pop(cid, None)
        if members:
            await broadcast_presence(room)
        else:
            rooms.pop(room, None)

VOICES = {"en": "en-IN-NeerjaNeural", "hi": "hi-IN-SwaraNeural", "mr": "mr-IN-AarohiNeural"}


@app.get("/api/tts")
async def tts(text: str, lang: str = "en"):
    comm = edge_tts.Communicate(text, VOICES.get(lang, VOICES["en"]))
    audio = b""
    async for chunk in comm.stream():
        if chunk["type"] == "audio":
            audio += chunk["data"]
    return Response(audio, media_type="audio/mpeg")

@app.get("/")
def index():
    return FileResponse(FRONTEND / "index.html", headers={"Cache-Control": "no-store"})


app.mount("/static", StaticFiles(directory=FRONTEND), name="static")