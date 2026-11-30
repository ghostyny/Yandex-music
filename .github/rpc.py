import asyncio, json, os, time, uuid
import aiohttp
from yandex_music import ClientAsync

YA, DC, APP = os.environ["YA_TOKEN"], os.environ["DC_TOKEN"], os.environ["DC_APP_ID"]
DEV = uuid.uuid4().hex[:16]
IDLE = 15 * 60
HOST = "wss://ynison.music.yandex.net"
S = {"tid": None, "paused": True, "prog": 0, "at": 0, "speaker": False}
last_play = time.time()

def proto(extra):
    d = {"Ynison-Device-Id": DEV,
         "Ynison-Device-Info": json.dumps({"app_name": "Chrome", "type": 1})} | extra
    return f"Bearer, v2, {json.dumps(d)}"

def hdr(extra):
    return {"Sec-WebSocket-Protocol": proto(extra),
            "Origin": "http://music.yandex.ru",
            "Authorization": f"OAuth {YA}"}

def init():
    v = {"device_id": DEV, "version": 0, "timestamp_ms": 0}
    return {"update_full_state": {
        "player_state": {
            "player_queue": {"current_playable_index": -1, "entity_id": "",
                "entity_type": "VARIOUS", "playable_list": [],
                "options": {"repeat_mode": "NONE"},
                "entity_context": "BASED_ON_ENTITY_BY_DEFAULT",
                "version": v, "from_optional": ""},
            "status": {"duration_ms": 0, "paused": True, "playback_speed": 1,
                "progress_ms": 0, "version": v}},
        "device": {"capabilities": {"can_be_player": True,
                "can_be_remote_controller": False, "volume_granularity": 16},
            "info": {"device_id": DEV, "type": "WEB",
                "title": "Chrome Browser", "app_name": "Chrome"},
            "volume_info": {"volume": 0}, "is_shadow": True},
        "is_currently_active": False},
        "rid": str(uuid.uuid4()), "player_action_timestamp_ms": 0,
        "activity_interception_type": "DO_NOT_INTERCEPT_BY_DEFAULT"}

def handle(d):
    global last_play
    ps = d.get("player_state", {})
    q, st = ps.get("player_queue", {}), ps.get("status", {})
    i, pl = int(q.get("current_playable_index", -1)), q.get("playable_list", [])
    S["tid"] = pl[i]["playable_id"] if 0 <= i < len(pl) else None
    S["paused"] = st.get("paused", True)
    S["prog"] = int(st.get("progress_ms", 0))
    S["at"] = time.time()
    act = d.get("active_device_id_optional")
    dev = next((x for x in d.get("devices", [])
                if x.get("info", {}).get("device_id") == act), {})
    t = str(dev.get("info", {}).get("type", "")).upper()
    S["speaker"] = "SPEAKER" in t or "STATION" in t
    if S["tid"] and not S["paused"]:
        last_play = time.time()

async def ynison(ses):
    while True:
        try:
            async with ses.ws_connect(
                f"{HOST}/redirector.YnisonRedirectService/GetRedirectToYnison",
                headers=hdr({})) as ws:
                red = await ws.receive_json()
            async with ses.ws_connect(
                f"wss://{red['host']}/ynison_state.YnisonStateService/PutYnisonState",
                headers=hdr({"Ynison-Redirect-Ticket": red["redirect_ticket"]})) as ws:
                await ws.send_json(init())
                async for m in ws:
                    handle(m.json())
        except Exception as e:
            print("ynison:", type(e).__name__)
            await asyncio.sleep(5)

assets = {}
async def asset(ses, url):
    # просим Дискорд "усыновить" картинку по ссылке, чтобы показать её как обложку
    if not url:
        return None
    if url in assets:
        return assets[url]
    try:
        async with ses.post(
            f"https://discord.com/api/v9/applications/{APP}/external-assets",
            headers={"Authorization": DC}, json={"urls": [url]}) as r:
            j = await r.json()
        assets[url] = "mp:" + j[0]["external_asset_path"]
    except Exception as e:
        print("asset:", type(e).__name__)
        assets[url] = None
    return assets[url]

async def main():
    ya = await ClientAsync(YA).init()
    cache = {}
    async with aiohttp.ClientSession() as ses:
        asyncio.create_task(ynison(ses))
        async with ses.ws_connect("wss://gateway.discord.gg/?v=10&encoding=json") as ws:
            hb = (await ws.receive_json())["d"]["heartbeat_interval"] / 1000
            await ws.send_json({"op": 2, "d": {"token": DC,
                "properties": {"os": "Windows", "browser": "Chrome", "device": ""},
                "presence": {"status": "online", "afk": False, "activities": []}}})
            seq = None
            async def reader():
                nonlocal seq
                async for m in ws:
                    if m.type == aiohttp.WSMsgType.TEXT:
                        seq = m.json().get("s", seq)
            async def beat():
                while True:
                    await asyncio.sleep(hb)
                    await ws.send_json({"op": 1, "d": seq})
            asyncio.create_task(reader()); asyncio.create_task(beat())

            prev = None
            while time.time() - last_play < IDLE:
                await asyncio.sleep(5)
                act = []
                if S["tid"] and not S["paused"]:
                    if S["tid"] not in cache:
                        t = (await ya.tracks([S["tid"]]))[0]
                        cover = ("https://" + t.cover_uri.replace("%%", "400x400")) \
                            if t.cover_uri else None
                        cache[S["tid"]] = (t.title,
                            ", ".join(a.name for a in t.artists),
                            t.duration_ms or 0, cover)
                    title, artist, dur, cover = cache[S["tid"]]
                    img = await asset(ses, cover)
                    start = int((S["at"] - S["prog"] / 1000) * 1000)
                    a = {"name": "Яндекс Музыка", "type": 2,
                         "application_id": APP,
                         "details": title,
                         "state": artist,
                         "timestamps": {"start": start, "end": start + dur}}
                    if img:
                        a["assets"] = {"large_image": img,
                            "large_text": "На колонке Алисы" if S["speaker"] else title}
                    if S["speaker"]:
                        a["state"] = artist + " · на колонке"
                    act = [a]
                key = (S["tid"], S["paused"], S["speaker"], S["prog"] // 4000)
                if key != prev or not act:
                    prev = key
                    await ws.send_json({"op": 3, "d": {"since": None,
                        "activities": act, "status": "online", "afk": False}})
    print("idle, exit")

asyncio.run(main())
