import os
import re
import json
import random
import asyncio
from typing import Optional, Dict, Any
import httpx
from starlette.applications import Starlette
from starlette.responses import JSONResponse, HTMLResponse, PlainTextResponse, RedirectResponse
from starlette.routing import Route
from starlette.middleware import Middleware
from starlette.middleware.cors import CORSMiddleware
from starlette.requests import Request
from telethon import TelegramClient
from telethon.sessions import StringSession
from telethon.tl.types import DocumentAttributeFilename

def _safe_int(val: Any) -> int:
    try:
        return int(str(val).strip())
    except Exception:
        return 0

CFG = {
    "api_id": _safe_int(os.environ.get("TG_API_ID", "0")),
    "api_hash": os.environ.get("TG_API_HASH", "").strip(),
    "session_string": os.environ.get("TG_SESSION_STRING", "").strip(),
    "api_key": os.environ.get("TG_API_KEY", "").strip(),
    "bot_token": os.environ.get("TG_BOT_TOKEN", "").strip()
}

_client: Optional[TelegramClient] = None
_loop = None
_cached_tunnel: Dict[str, Any] = {}

async def get_tg() -> TelegramClient:
    """Stateless, multi-bot safe MTProto connection (receive_updates=False prevents session locks)."""
    global _client, _loop
    if not CFG["api_id"] or not CFG["session_string"]:
        raise RuntimeError("Missing TG_API_ID, TG_API_HASH, or TG_SESSION_STRING in Vercel Environment Variables")

    cur_loop = asyncio.get_running_loop()
    if _client is None or _loop != cur_loop:
        _loop = cur_loop
        _client = TelegramClient(
            StringSession(CFG["session_string"]),
            int(CFG["api_id"]),
            CFG["api_hash"],
            receive_updates=False,
            request_retries=5,
            connection_retries=5,
            entity_cache_limit=10
        )
    if not _client.is_connected():
        await _client.connect()
    return _client

def check_auth(request: Request) -> bool:
    key = CFG["api_key"]
    if not key:
        return True
    auth = request.headers.get("authorization", "")
    bearer = auth.replace("Bearer ", "").strip() if auth.startswith("Bearer ") else None
    provided = request.headers.get("x-api-key") or request.query_params.get("key") or bearer
    return provided == key

def compact_json(data: Any, status: int = 200, edge_cache: int = 0) -> JSONResponse:
    headers = {}
    if edge_cache > 0:
        headers["Cache-Control"] = f"public, s-maxage={edge_cache}, max-age={edge_cache}, stale-while-revalidate=600"
    return JSONResponse(data, status_code=status, headers=headers)

def format_meta(msg) -> Dict[str, Any]:
    f = None
    is_manifest = bool(msg.raw_text and msg.raw_text.startswith("#CHUNK_MANIFEST"))
    if msg.file:
        fname = msg.file.name or f"file_{msg.id}{msg.file.ext or ''}"
        f = {
            "n": fname,
            "b": msg.file.size or 0,
            "mb": round((msg.file.size or 0) / 1048576, 2),
            "m": msg.file.mime_type
        }
    elif is_manifest:
        try:
            meta = json.loads(msg.raw_text.split("\n", 1)[1])
            sz = int(meta.get("size", 0))
            f = {
                "n": meta.get("name", f"bundle_{msg.id}.bin"),
                "b": sz,
                "mb": round(sz / 1048576, 2),
                "m": "application/octet-stream",
                "chunked": True,
                "parts": len(meta.get("parts", []))
            }
        except Exception:
            pass
    return {
        "id": msg.id,
        "t": (msg.raw_text or "").split("\n")[0][:120],
        "f": f
    }

# =========================================================
# 1. AUTO-PROVISIONED DIRECT TELEGRAM TUNNEL (0 VERCEL DATA)
# =========================================================
async def _ensure_direct_tunnel(auto_create: bool = False) -> Dict[str, Any]:
    """
    Retrieves or auto-creates a personal Telegram Bot tunnel via @BotFather
    so browsers, curl, and webhooks can upload/download directly to api.telegram.org
    while Telethon copies pointers server-side into Saved Messages ('me')!
    """
    global _cached_tunnel
    if _cached_tunnel.get("bot_token") and _cached_tunnel.get("user_id"):
        return _cached_tunnel

    tg = await get_tg()
    me = await tg.get_me()
    user_id = me.id
    bot_token = CFG["bot_token"]
    bot_user = ""

    # Check Saved Messages KV for an existing auto-provisioned bot token
    if not bot_token:
        async for m in tg.iter_messages("me", limit=5, search="#KV__SYS_TUNNEL"):
            if m.raw_text and m.raw_text.startswith("#KV__SYS_TUNNEL"):
                try:
                    d = json.loads(m.raw_text.split("\n", 1)[1])
                    bot_token = d.get("bot_token", "")
                    bot_user = d.get("bot_user", "")
                    break
                except Exception:
                    pass

    # Auto-create via @BotFather if requested and not yet present
    if not bot_token and auto_create:
        suffix = f"{user_id % 10000}_{random.randint(100, 999)}"
        new_username = f"tgcloud_{suffix}_bot"
        async with tg.conversation("@BotFather", timeout=25) as conv:
            await conv.send_message("/newbot")
            await conv.get_response()
            await conv.send_message("TG Cloud Personal Tunnel")
            await conv.get_response()
            await conv.send_message(new_username)
            resp = await conv.get_response()
            match = re.search(r"(\d+:[A-Za-z0-9_-]{30,})", resp.raw_text or "")
            if match:
                bot_token = match.group(1)
                bot_user = new_username
                await tg.send_message(f"@{bot_user}", "/start")
                val_str = json.dumps({"bot_token": bot_token, "bot_user": bot_user})
                await tg.send_message("me", f"#KV__SYS_TUNNEL\n{val_str}")

    if bot_token and not bot_user:
        async with httpx.AsyncClient(timeout=10.0) as http:
            r = await http.get(f"https://api.telegram.org/bot{bot_token}/getMe")
            if r.status_code == 200:
                bot_user = r.json().get("result", {}).get("username", "")
                if bot_user:
                    try:
                        await tg.send_message(f"@{bot_user}", "/start")
                    except Exception:
                        pass

    _cached_tunnel = {
        "user_id": user_id,
        "bot_token": bot_token,
        "bot_user": bot_user
    }
    return _cached_tunnel

async def handle_ticket(request: Request):
    """GET /api/ticket -> Returns MTProto & Direct Tunnel credentials (<300 Bytes)."""
    if not check_auth(request):
        return compact_json({"ok": 0, "err": "Unauthorized"}, 401)
    if not CFG["api_id"] or not CFG["session_string"]:
        return compact_json({"ok": 0, "err": "Missing Vercel Env Vars"}, 400)

    provision = request.query_params.get("provision") == "1"
    try:
        tunnel = await _ensure_direct_tunnel(auto_create=provision)
    except Exception:
        tunnel = {"user_id": 0, "bot_token": CFG["bot_token"], "bot_user": ""}

    return compact_json({
        "ok": 1,
        "id": CFG["api_id"],
        "hash": CFG["api_hash"],
        "s": CFG["session_string"],
        "uid": tunnel.get("user_id", 0),
        "bt": tunnel.get("bot_token", ""),
        "bu": tunnel.get("bot_user", "")
    }, edge_cache=3600 if not provision and not CFG["api_key"] else 0)

async def handle_sync_pointer(request: Request):
    """
    POST /api/sync
    After Browser/Curl uploads a file directly to api.telegram.org (0 Bytes on Vercel),
    this endpoint copies the 64-byte media pointer inside Telegram Data Center straight
    into Saved Messages ('me') and deletes the temp bot message!
    """
    if not check_auth(request):
        return compact_json({"ok": 0, "err": "Unauthorized"}, 401)
    try:
        body = await request.json()
        tg = await get_tg()
        tunnel = await _ensure_direct_tunnel(auto_create=False)
        bot_user = body.get("bot_user") or tunnel.get("bot_user")
        tag = str(body.get("tag", "#storage")).strip()
        fname = str(body.get("filename", "file.bin")).strip()

        # Multi-part large file manifest (>45MB browser upload)
        if body.get("parts"):
            manifest = {
                "name": fname,
                "size": body.get("total_size", 0),
                "tag": tag,
                "parts": body["parts"]
            }
            m = await tg.send_message("me", f"#CHUNK_MANIFEST {tag} {fname}\n" + json.dumps(manifest, separators=(",", ":")))
            return compact_json({"ok": 1, "id": m.id, "name": fname, "vercel_bytes": 0})

        # Single file pointer copy inside Telegram DC (0 Bytes through Vercel!)
        bot_msg_id = int(body["bot_msg_id"])
        if bot_user:
            msg = await tg.get_messages(f"@{bot_user}", ids=bot_msg_id)
            if msg and msg.media:
                saved = await tg.send_file(
                    "me",
                    file=msg.media,
                    caption=f"{tag} {fname}".strip(),
                    force_document=True,
                    attributes=[DocumentAttributeFilename(file_name=fname)]
                )
                await tg.delete_messages(f"@{bot_user}", [bot_msg_id])
                return compact_json({"ok": 1, "item": format_meta(saved), "vercel_bytes": 0})

        return compact_json({"ok": 0, "err": "Media pointer not found"}, 404)
    except Exception as e:
        return compact_json({"ok": 0, "err": str(e)}, 500)

async def handle_direct_dl_redirect(request: Request, mid: int):
    """
    GET /dl/{id}
    Copies the Saved Messages file pointer server-side to the tunnel bot (0 Bytes on Vercel)
    and issues an HTTP 302 Redirect directly to https://api.telegram.org/file/bot...
    """
    if not check_auth(request):
        return compact_json({"ok": 0, "err": "Unauthorized"}, 401)
    try:
        tg = await get_tg()
        tunnel = await _ensure_direct_tunnel(auto_create=True)
        bot_token = tunnel.get("bot_token")
        bot_user = tunnel.get("bot_user")
        if not bot_token or not bot_user:
            return compact_json({"ok": 0, "err": "Direct tunnel not initialized. Open Dashboard and click Auto-Enable Direct Tunnel."}, 400)

        msg = await tg.get_messages("me", ids=mid)
        if not msg:
            return compact_json({"ok": 0, "err": "File not found"}, 404)

        # If chunked manifest, return JSON manifest of direct part file_ids
        if msg.raw_text and msg.raw_text.startswith("#CHUNK_MANIFEST"):
            meta = json.loads(msg.raw_text.split("\n", 1)[1])
            return compact_json({"ok": 1, "chunked": True, "manifest": meta, "bot_token": bot_token})

        if not msg.file:
            return compact_json({"ok": 0, "err": "Message has no file"}, 400)

        if (msg.file.size or 0) > 20 * 1024 * 1024:
            return compact_json({
                "ok": 0,
                "err": "File > 20MB (Telegram Bot CDN limit). Use 'python tgcloud.py dl " + str(mid) + "' for 4x Parallel Direct MTProto download (up to 4GB)!"
            }, 400)

        # Server-side pointer copy to bot -> get file_path -> 302 Redirect to Telegram CDN!
        fwd = await tg.send_file(f"@{bot_user}", file=msg.media)
        async with httpx.AsyncClient(timeout=10.0) as http:
            # Fetch updates or getChat/forward via Bot API to resolve file_path
            r = await http.post(
                f"https://api.telegram.org/bot{bot_token}/ copyMessage".replace(" ", ""),
                json={"chat_id": tunnel["user_id"], "from_chat_id": tunnel["user_id"], "message_id": fwd.id}
            )
            await tg.delete_messages(f"@{bot_user}", [fwd.id])
            if r.status_code == 200 and r.json().get("ok"):
                copied_id = r.json()["result"]["message_id"]
                # Forward to self to read document.file_id from Bot API response
                r2 = await http.post(
                    f"https://api.telegram.org/bot{bot_token}/forwardMessage",
                    json={"chat_id": tunnel["user_id"], "from_chat_id": tunnel["user_id"], "message_id": copied_id}
                )
                await http.post(f"https://api.telegram.org/bot{bot_token}/deleteMessage", json={"chat_id": tunnel["user_id"], "message_id": copied_id})
                if r2.status_code == 200 and r2.json().get("ok"):
                    res_obj = r2.json()["result"]
                    f_id = (
                        res_obj.get("document", {}).get("file_id")
                        or (res_obj.get("photo", [{}])[-1].get("file_id") if res_obj.get("photo") else None)
                        or res_obj.get("video", {}).get("file_id")
                        or res_obj.get("audio", {}).get("file_id")
                    )
                    await http.post(f"https://api.telegram.org/bot{bot_token}/deleteMessage", json={"chat_id": tunnel["user_id"], "message_id": res_obj["message_id"]})
                    if f_id:
                        r3 = await http.get(f"https://api.telegram.org/bot{bot_token}/getFile", params={"file_id": f_id})
                        fpath = r3.json().get("result", {}).get("file_path")
                        if fpath:
                            cdn_url = f"https://api.telegram.org/file/bot{bot_token}/{fpath}"
                            if request.query_params.get("json") == "1":
                                return compact_json({"ok": 1, "cdn_url": cdn_url})
                            return RedirectResponse(url=cdn_url, status_code=302)

        return compact_json({"ok": 0, "err": "Use tgcloud.py SDK for this file type"}, 400)
    except Exception as e:
        return compact_json({"ok": 0, "err": str(e)}, 500)

# =========================================================
# 2. METADATA, KV DATABASE & SDK ENDPOINTS
# =========================================================
async def handle_health(request: Request):
    env_ready = bool(CFG["api_id"] and CFG["api_hash"] and CFG["session_string"])
    return compact_json({
        "ok": 1,
        "engine": "TG-Cloud V12 Final Hard-Brick Edition",
        "env_configured": env_ready,
        "vercel_file_transfer": "0.00 Bytes (Hard-Bricked 8KB Firewall + Direct Telegram Bypass)",
        "multi_bot_safe": True
    }, edge_cache=3600)

async def handle_sdk(request: Request):
    for p in (
        os.path.join(os.path.dirname(os.path.dirname(__file__)), "tgcloud.py"),
        os.path.join(os.path.dirname(__file__), "tgcloud.py"),
        "tgcloud.py"
    ):
        if os.path.exists(p):
            with open(p, "r", encoding="utf-8") as f:
                return PlainTextResponse(f.read(), headers={"Cache-Control": "public, s-maxage=31536000, max-age=31536000, immutable"})
    return PlainTextResponse("# tgcloud.py not found\n", status_code=404)

async def handle_files(request: Request):
    if not check_auth(request):
        return compact_json({"ok": 0, "err": "Unauthorized"}, 401)
    try:
        tg = await get_tg()
        limit = min(_safe_int(request.query_params.get("limit", 25)) or 25, 100)
        q = request.query_params.get("q") or request.query_params.get("search") or None
        offset_id = _safe_int(request.query_params.get("offset_id", 0))
        items = [format_meta(m) async for m in tg.iter_messages("me", limit=limit, search=q, offset_id=offset_id)]
        return compact_json({"ok": 1, "count": len(items), "items": items, "next": items[-1]["id"] if items else 0})
    except Exception as e:
        return compact_json({"ok": 0, "err": str(e)}, 500)

async def handle_kv(request: Request, k: str):
    if not check_auth(request):
        return compact_json({"ok": 0, "err": "Unauthorized"}, 401)
    try:
        tg = await get_tg()
        if not k:
            keys = {}
            async for m in tg.iter_messages("me", limit=50, search="#KV_"):
                if m.raw_text and m.raw_text.startswith("#KV_"):
                    parts = m.raw_text.split("\n", 1)
                    key_name = parts[0].replace("#KV_", "").strip()
                    if key_name.startswith("_SYS_"):
                        continue
                    val_raw = parts[1].strip() if len(parts) > 1 else ""
                    if key_name not in keys:
                        try:
                            keys[key_name] = json.loads(val_raw)
                        except Exception:
                            keys[key_name] = val_raw
            return compact_json({"ok": 1, "count": len(keys), "data": keys})

        tag = f"#KV_{k}"
        if request.method == "GET":
            async for m in tg.iter_messages("me", limit=5, search=tag):
                if m.raw_text and m.raw_text.startswith(tag):
                    raw = m.raw_text[len(tag):].strip()
                    try:
                        val = json.loads(raw)
                    except Exception:
                        val = raw
                    return compact_json({"ok": 1, "k": k, "v": val, "id": m.id})
            return compact_json({"ok": 0, "err": "not_found"}, 404)

        if request.method == "DELETE":
            ids = [m.id async for m in tg.iter_messages("me", limit=5, search=tag) if m.raw_text and m.raw_text.startswith(tag)]
            if ids:
                await tg.delete_messages("me", ids)
            return compact_json({"ok": 1, "del": k})

        body = await request.json()
        val_obj = body.get("v", body.get("value", body))
        val_str = json.dumps(val_obj, separators=(",", ":"), ensure_ascii=False)
        ids = [m.id async for m in tg.iter_messages("me", limit=5, search=tag) if m.raw_text and m.raw_text.startswith(tag)]
        if ids:
            await tg.delete_messages("me", ids)
        msg = await tg.send_message("me", f"{tag}\n{val_str}")
        return compact_json({"ok": 1, "k": k, "id": msg.id})
    except Exception as e:
        return compact_json({"ok": 0, "err": str(e)}, 500)

async def handle_delete(request: Request, mid: int):
    if not check_auth(request):
        return compact_json({"ok": 0, "err": "Unauthorized"}, 401)
    try:
        tg = await get_tg()
        await tg.delete_messages("me", [mid])
        return compact_json({"ok": 1, "del": mid})
    except Exception as e:
        return compact_json({"ok": 0, "err": str(e)}, 500)

# =========================================================
# 3. ZERO-VERCEL-BANDWIDTH DIRECT UPLOAD/DOWNLOAD DASHBOARD
# =========================================================
async def handle_meta(request: Request, mid: int):
    """GET /meta/{id} - metadata of one stored file (name, size, mime, tag, caption, date). No file bytes."""
    if not check_auth(request):
        return compact_json({"ok": 0, "err": "Unauthorized"}, 401)
    try:
        tg = await get_tg()
        msg = await tg.get_messages("me", ids=mid)
        if not msg:
            return compact_json({"ok": 0, "err": "not_found"}, 404)
        raw = msg.raw_text or ""
        d = format_meta(msg)
        d.update({"caption": raw, "tag": raw.split()[0] if raw.startswith("#") else "", "date": msg.date.isoformat() if msg.date else None})
        return compact_json({"ok": 1, "item": d})
    except Exception as e:
        return compact_json({"ok": 0, "err": str(e)}, 500)

async def handle_usage(request: Request):
    """GET /usage?limit=500 - storage summary by tag and by type (scans recent Saved Messages)."""
    if not check_auth(request):
        return compact_json({"ok": 0, "err": "Unauthorized"}, 401)
    try:
        tg = await get_tg()
        limit = min(_safe_int(request.query_params.get("limit", 500)) or 500, 2000)
        by_tag: Dict[str, Any] = {}
        by_type: Dict[str, Any] = {}
        files = total = scanned = 0
        async for m in tg.iter_messages("me", limit=limit):
            scanned += 1
            if not m.file:
                continue
            size = m.file.size or 0
            raw = m.raw_text or ""
            tag = raw.split()[0] if raw.startswith("#") else "(none)"
            kind = (m.file.mime_type or "other").split("/")[0]
            for bucket, key in ((by_tag, tag), (by_type, kind)):
                b = bucket.setdefault(key, {"files": 0, "bytes": 0})
                b["files"] += 1
                b["bytes"] += size
            files += 1
            total += size
        return compact_json({"ok": 1, "scanned": scanned, "files": files, "bytes": total, "mb": round(total / 1048576, 2), "by_tag": by_tag, "by_type": by_type})
    except Exception as e:
        return compact_json({"ok": 0, "err": str(e)}, 500)

async def handle_bulk(request: Request):
    """POST /bulk {"action": "delete|tag|trash|restore", "ids": [..], "tag": "#x"} - many files in one call."""
    if not check_auth(request):
        return compact_json({"ok": 0, "err": "Unauthorized"}, 401)
    try:
        body = await request.json()
        act = str(body.get("action", ""))
        ids = [int(i) for i in (body.get("ids") or [])][:200]
        if act not in ("delete", "tag", "trash", "restore") or not ids:
            return compact_json({"ok": 0, "err": "Need action (delete|tag|trash|restore) and ids"}, 400)
        tg = await get_tg()
        if act == "delete":
            await tg.delete_messages("me", ids)
            return compact_json({"ok": 1, "done": len(ids), "skipped": 0})
        tag = ""
        if act == "tag":
            tag = re.sub(r"[^\w#-]", "", str(body.get("tag", "")).strip())
            tag = tag if tag.startswith("#") else "#" + tag
            if len(tag) < 2:
                return compact_json({"ok": 0, "err": "Tag is empty"}, 400)
        done = skipped = 0
        for m in await tg.get_messages("me", ids=ids):
            if not m:
                continue
            raw = m.raw_text or ""
            if not m.file or raw.startswith("#CHUNK_MANIFEST") or raw.startswith("#KV_"):
                skipped += 1
                continue
            if act == "trash":
                cap = raw if raw.startswith("#TRASH") else ("#TRASH " + raw).strip()
            elif act == "restore":
                cap = re.sub(r"^#TRASH\s*", "", raw) or (m.file.name or "file")
            else:
                cap = (tag + " " + re.sub(r"^#\S+\s*", "", raw)).strip()
            if cap != raw:
                await tg.edit_message("me", m.id, cap[:1000])
            done += 1
        return compact_json({"ok": 1, "done": done, "skipped": skipped})
    except Exception as e:
        return compact_json({"ok": 0, "err": str(e)}, 500)

async def handle_rename(request: Request, mid: int):
    """POST /rename/{id}  body: {"caption": "#tag new name"} - edits the caption of a stored file."""
    if not check_auth(request):
        return compact_json({"ok": 0, "err": "Unauthorized"}, 401)
    try:
        body = await request.json()
        cap = str(body.get("caption", "")).strip()[:1000]
        if not cap:
            return compact_json({"ok": 0, "err": "Caption is empty"}, 400)
        tg = await get_tg()
        msg = await tg.get_messages("me", ids=mid)
        if not msg:
            return compact_json({"ok": 0, "err": "File not found"}, 404)
        raw = msg.raw_text or ""
        if raw.startswith("#CHUNK_MANIFEST") or raw.startswith("#KV_"):
            return compact_json({"ok": 0, "err": "System messages cannot be edited here. Use the Keys tab for keys."}, 400)
        await tg.edit_message("me", mid, cap)
        return compact_json({"ok": 1, "id": mid, "caption": cap})
    except Exception as e:
        return compact_json({"ok": 0, "err": str(e)}, 500)

_DASH_HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>TG-Cloud</title>
<style>
:root{--bg:#f1f4f8;--sf:#fff;--ink:#0c1a24;--mt:#5c6b78;--bd:#dbe3ea;--ac:#0f8b8d;--af:#fff;--rd:#d23b32;--gr:#1f8a46;--hv:#eaf1f6;--k-image:#4f8cff;--k-video:#ff8a4c;--k-audio:#3ec97b;--k-doc:#9aa7b4;--k-archive:#b07cf0}
[data-theme=dark]{--bg:#0a1218;--sf:#111c25;--ink:#e4eef5;--mt:#87a0b0;--bd:#223340;--ac:#34d1c6;--af:#04201e;--rd:#f26b61;--gr:#43c46c;--hv:#16252f}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--ink);font:15px/1.45 system-ui,-apple-system,"Segoe UI",Roboto,sans-serif;font-variant-numeric:tabular-nums}
.app{display:grid;grid-template-columns:236px 1fr;min-height:100vh}
aside{background:var(--sf);border-right:1px solid var(--bd);padding:16px 12px;display:flex;flex-direction:column;gap:4px;position:sticky;top:0;height:100vh;overflow:auto}
.brand{font-weight:800;font-size:1.2rem;letter-spacing:-.02em;padding:4px 8px}
.brand small{display:block;font-weight:500;font-size:.75rem;color:var(--mt);letter-spacing:0}
aside h3{font-size:.8rem;color:var(--mt);font-weight:600;margin:14px 8px 4px}
.nv{display:flex;justify-content:space-between;width:100%;text-align:left;border:0;background:none;padding:8px 10px;border-radius:8px;color:var(--ink);cursor:pointer;font:inherit}
.nv:hover{background:var(--hv)}
.nv.on{background:var(--ac);color:var(--af);font-weight:600}
.nv em{font-style:normal;opacity:.7;font-size:.82rem}
.foot{margin-top:auto;display:flex;flex-direction:column;gap:6px;padding-top:12px}
input,select,button{font:inherit;color:var(--ink);background:var(--sf);border:1px solid var(--bd);border-radius:8px;padding:8px 10px}
input:focus-visible,select:focus-visible,button:focus-visible{outline:2px solid var(--ac);outline-offset:1px}
button{cursor:pointer}button:hover{background:var(--hv)}
button.pri{background:var(--ac);color:var(--af);border-color:var(--ac);font-weight:600}
button.pri:hover{opacity:.9}button.dg{color:var(--rd)}
main{padding:16px 22px 70px;min-width:0;max-width:1100px;width:100%}
.top{display:flex;gap:8px;margin-bottom:14px;flex-wrap:wrap}
.top input[type=search]{flex:1;min-width:180px}
h2{margin:6px 0 2px;font-size:1.5rem;letter-spacing:-.02em}
.sub{color:var(--mt);margin:0 0 12px}
#drop{border:2px dashed var(--bd);border-radius:14px;padding:16px;display:flex;gap:12px;align-items:center;background:var(--sf);flex-wrap:wrap;transition:border-color .15s,background .15s}
#drop.over{border-color:var(--ac);background:var(--hv)}
#drop div{flex:1;min-width:200px}#drop b{display:block}#drop span{color:var(--mt);font-size:.88rem}
#utag{width:130px}
.up{display:grid;grid-template-columns:1fr 150px 150px;gap:10px;align-items:center;padding:6px 4px;font-size:.88rem}
.up span{overflow:hidden;text-overflow:ellipsis;white-space:nowrap}.up progress{width:100%;height:8px}
.up em{font-style:normal;color:var(--mt)}.up em.ok{color:var(--gr)}.up em.bad{color:var(--rd)}
#ins{background:var(--sf);border:1px solid var(--bd);border-radius:14px;padding:14px;margin:14px 0}
#ins b{font-size:1.25rem}#ins span{color:var(--mt);margin-left:6px}
.seg{display:flex;height:10px;border-radius:99px;overflow:hidden;background:var(--bd);margin:10px 0 8px}
.seg i{display:block;height:100%}
.lg{display:flex;gap:14px;flex-wrap:wrap;font-size:.82rem;color:var(--mt)}
.lg u{text-decoration:none;display:inline-block;width:9px;height:9px;border-radius:3px;margin-right:5px}
.bar{display:flex;gap:6px;align-items:center;margin:10px 0;flex-wrap:wrap}
#types{display:flex;gap:6px;flex-wrap:wrap;flex:1}
#types button{border-radius:99px;padding:4px 12px;font-size:.84rem}
#types button.on{background:var(--ink);color:var(--bg);border-color:var(--ink)}
#bulk{display:flex;gap:6px;align-items:center;padding:8px 12px;background:var(--ink);color:var(--bg);border-radius:10px;margin-bottom:8px;flex-wrap:wrap;position:sticky;top:8px;z-index:4}
#bulk button{padding:4px 10px;font-size:.84rem}
#list{background:var(--sf);border:1px solid var(--bd);border-radius:14px;overflow:hidden}
.row{display:grid;grid-template-columns:22px 50px 1fr 84px auto;gap:10px;align-items:center;padding:10px 12px;border-bottom:1px solid var(--bd)}
.row:last-child{border-bottom:0}.row:hover{background:var(--hv)}
.ty{text-align:center;font-size:.72rem;font-weight:700;padding:5px 0;border-radius:6px;color:#fff;background:var(--k-doc);overflow:hidden}
.ty.image{background:var(--k-image)}.ty.video{background:var(--k-video)}.ty.audio{background:var(--k-audio)}.ty.archive{background:var(--k-archive)}.ty.msg,.ty.kv{background:var(--mt)}
.nm{min-width:0}.nm b{display:block;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;font-weight:600}
.nm small{color:var(--mt);display:block;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.sz{color:var(--mt);font-size:.85rem;text-align:right}
.act{display:flex;gap:4px;flex-wrap:wrap;justify-content:flex-end}.act button{padding:3px 9px;font-size:.8rem}
.star{color:var(--mt)}.star.on{color:#e6a700;border-color:#e6a700}
#list.grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(190px,1fr));gap:10px;background:none;border:0;overflow:visible}
.grid .row{display:flex;flex-direction:column;align-items:flex-start;border:1px solid var(--bd);border-radius:14px;background:var(--sf);padding:12px;gap:8px}
.grid .ty{width:100%;padding:26px 0;font-size:1rem}.grid .nm,.grid .sz{width:100%;text-align:left}.grid .act{justify-content:flex-start}
.empty{padding:30px;text-align:center;color:var(--mt);margin:0}
.kvr{grid-template-columns:1fr 1fr auto}.kvr code{color:var(--mt);overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.kvf{display:grid;grid-template-columns:200px 1fr auto;gap:8px;margin-bottom:12px}
#more{display:block;margin:12px auto}
[hidden]{display:none!important}
dialog{border:1px solid var(--bd);border-radius:14px;background:var(--sf);color:var(--ink);max-width:min(92vw,720px);padding:16px}
dialog::backdrop{background:rgba(0,0,0,.5)}
dialog img{max-width:100%;max-height:70vh;display:block;margin:0 auto 10px;border-radius:8px}
dialog input{width:100%;margin:8px 0}.dlgb{display:flex;gap:8px;justify-content:flex-end}
#toasts{position:fixed;bottom:16px;left:50%;transform:translateX(-50%);display:flex;flex-direction:column;gap:6px;z-index:20;max-width:92vw}
.toast{background:var(--ink);color:var(--bg);padding:10px 14px;border-radius:10px;font-size:.9rem;word-break:break-word}.toast.bad{background:var(--rd);color:#fff}
@media(max-width:820px){.app{grid-template-columns:1fr}aside{position:static;height:auto;flex-direction:row;flex-wrap:wrap;align-items:center;border-right:0;border-bottom:1px solid var(--bd)}aside h3,#tags{display:none}.nv{width:auto}.foot{flex-direction:row;margin:0;padding:0;flex-wrap:wrap}main{padding:12px}.row{grid-template-columns:22px 44px 1fr;row-gap:6px}.sz{grid-column:3;text-align:left}.act{grid-column:1/4;justify-content:flex-start}.up,.kvf,.kvr{grid-template-columns:1fr}}
@media(prefers-reduced-motion:reduce){*{transition:none!important}}
</style>
</head>
<body>
<div class="app">
<aside>
  <div class="brand">TG-Cloud<small id="tun">Direct tunnel not linked</small></div>
  <button class="nv on" data-v="files">All files <em id="c-files"></em></button>
  <button class="nv" data-v="fav">Favorites <em id="c-fav"></em></button>
  <button class="nv" data-v="dups">Duplicates <em id="c-dups"></em></button>
  <button class="nv" data-v="trash">Trash <em id="c-trash"></em></button>
  <button class="nv" data-v="kv">Keys</button>
  <h3>Tags</h3><div id="tags"></div>
  <div class="foot">
    <input id="key" type="password" placeholder="API key (optional)" autocomplete="new-password" aria-label="API key">
    <button id="link">Link tunnel</button><button id="theme">Switch theme</button>
  </div>
</aside>
<main>
  <div class="top">
    <input id="q" type="search" placeholder="Search files and tags (press /)" aria-label="Search">
    <select id="sort" aria-label="Sort"><option value="new">Newest first</option><option value="size">Largest first</option><option value="name">Name A to Z</option></select>
    <button id="vw">Grid view</button><button id="exp">Export CSV</button>
  </div>
  <h2 id="vt">All files</h2><p class="sub" id="vs"></p>

  <section id="p-files">
    <div id="drop"><div><b>Drop files to upload</b><span>They go straight from your browser to Telegram.</span></div>
      <input type="file" id="files" multiple hidden><input id="utag" value="#storage" aria-label="Upload tag">
      <button id="pick" class="pri">Choose files</button></div>
    <div id="queue"></div>
    <div id="ins"></div>
    <div class="bar"><div id="types"></div><span id="stats" class="sub"></span></div>
    <div id="bulk" hidden></div>
    <div id="list"></div>
    <button id="more" hidden>Load more</button>
  </section>

  <section id="p-kv" hidden>
    <div class="kvf"><input id="kvk" placeholder="Key, for example app_config" aria-label="Key"><input id="kvv" placeholder='Value or JSON, for example {"pro":true}' aria-label="Value"><button id="kvs" class="pri">Save key</button></div>
    <div id="kvlist" style="background:var(--sf);border:1px solid var(--bd);border-radius:14px;overflow:hidden"></div>
  </section>
</main>
</div>
<dialog id="dlg"></dialog><div id="toasts" aria-live="polite"></div>

<script>
const $=s=>document.querySelector(s);
const esc=s=>String(s==null?'':s).replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const J={'Content-Type':'application/json'};
const S={items:[],next:0,more:false,sel:new Set(),pins:new Set(),dup:new Set(),keep:new Set(),view:'files',tag:'',type:'all',sort:'new',grid:false,tun:null,kv:{}};
const TYPES=[['all','All'],['image','Images'],['video','Video'],['audio','Audio'],['doc','Documents'],['archive','Archives'],['temp','Temporary'],['msg','Messages']];
const VIEWS={files:['All files','Everything in your Saved Messages, newest first.'],fav:['Favorites','Files you starred. Saved on this device.'],dups:['Duplicates','Files with the same name and size. Keep one, clear the rest.'],trash:['Trash','Moved here, not deleted. Restore them or delete forever.'],kv:['Keys','Small settings and JSON stored as messages.']};

document.documentElement.dataset.theme=localStorage.getItem('tg_theme')||(matchMedia('(prefers-color-scheme:dark)').matches?'dark':'light');
$('#theme').onclick=()=>{const n=document.documentElement.dataset.theme==='dark'?'light':'dark';document.documentElement.dataset.theme=n;localStorage.setItem('tg_theme',n)};
$('#key').value=sessionStorage.getItem('tg_key')||'';
$('#key').onchange=e=>{sessionStorage.setItem('tg_key',e.target.value.trim());S.tun=null;boot()};
const hdr=()=>{const k=$('#key').value.trim();return k?{'x-api-key':k}:{}};
async function api(p,o={}){try{const r=await fetch(p,{...o,headers:{...hdr(),...(o.headers||{})}});try{return await r.json()}catch(e){return{ok:0,err:'Unexpected reply ('+r.status+')'}}}catch(e){return{ok:0,err:'Network error: '+e.message}}}
function toast(m,bad){const t=document.createElement('div');t.className='toast'+(bad?' bad':'');t.textContent=m;$('#toasts').append(t);setTimeout(()=>t.remove(),4200)}
const fmt=b=>b>=1073741824?(b/1073741824).toFixed(2)+' GB':b>=1048576?(b/1048576).toFixed(1)+' MB':b>=1024?Math.round(b/1024)+' KB':b+' B';
function dialog(h){const d=$('#dlg');d.innerHTML=h;d.showModal();return d}

/* helpers */
const isTrash=i=>i.t.includes('#TRASH');
const tagOf=i=>{const m=i.t.match(/^#\S+/);return m&&!isTrash(i)?m[0]:(isTrash(i)?(i.t.replace(/^#TRASH\s*/,'').match(/^#\S+/)||[''])[0]:'')};
function kind(i){const f=i.f;if(!f)return i.t.startsWith('#KV_')?'kv':'msg';const m=f.m||'',n=f.n.toLowerCase();
  if(m.startsWith('image/'))return'image';if(m.startsWith('video/'))return'video';if(m.startsWith('audio/'))return'audio';
  if(/\.(zip|rar|7z|tar|gz)$/.test(n))return'archive';return'doc'}
const isFile=i=>!!i.f;
function dups(){const g={};S.items.filter(i=>isFile(i)&&!isTrash(i)&&!i.f.chunked).forEach(i=>{(g[i.f.n+'|'+i.f.b]=g[i.f.n+'|'+i.f.b]||[]).push(i)});
  S.dup=new Set();S.keep=new Set();Object.values(g).forEach(a=>{if(a.length>1){a.sort((x,y)=>y.id-x.id);S.keep.add(a[0].id);a.forEach(i=>S.dup.add(i.id))}})}
function show(i){
  if(S.view==='trash')return isTrash(i);
  if(isTrash(i))return false;
  const k=kind(i);
  if(S.view==='fav'&&!S.pins.has(i.id))return false;
  if(S.view==='dups'&&!S.dup.has(i.id))return false;
  if(S.tag&&tagOf(i)!==S.tag)return false;
  if(i.t.startsWith('#KV__SYS_'))return false;
  if(S.type==='all')return k!=='kv'&&k!=='msg'||S.view!=='files';
  if(S.type==='temp')return i.t.includes('#TEMP');
  if(S.type==='msg')return k==='msg'||k==='kv';
  return k===S.type;
}
function view(){const a=S.items.filter(show),s=S.sort;
  a.sort((x,y)=>S.view==='dups'?(x.f.n.localeCompare(y.f.n)||y.id-x.id):s==='size'?((y.f&&y.f.b)||0)-((x.f&&x.f.b)||0):s==='name'?(x.f?x.f.n:x.t).localeCompare(y.f?y.f.n:y.t):y.id-x.id);return a}

/* render */
function render(){
  const live=S.items.filter(i=>isFile(i)&&!isTrash(i));
  $('#c-files').textContent=live.length;$('#c-fav').textContent=S.pins.size||'';
  $('#c-dups').textContent=S.dup.size||'';$('#c-trash').textContent=S.items.filter(i=>isTrash(i)).length||'';
  const tags={};live.forEach(i=>{const t=tagOf(i)||'(none)';tags[t]=(tags[t]||0)+1});
  $('#tags').innerHTML=Object.entries(tags).sort((a,b)=>b[1]-a[1]).map(([t,c])=>`<button class="nv ${S.tag===(t==='(none)'?'':t)&&S.tag!==''?'on':''}" data-tag="${esc(t==='(none)'?'':t)}">${esc(t)} <em>${c}</em></button>`).join('');
  document.querySelectorAll('.nv[data-v]').forEach(b=>b.classList.toggle('on',b.dataset.v===S.view&&!S.tag));
  $('#vt').textContent=S.tag||VIEWS[S.view][0];$('#vs').textContent=S.tag?'Files tagged '+S.tag:VIEWS[S.view][1];
  /* insights */
  const by={};let tot=0;live.forEach(i=>{const k=kind(i);by[k]=(by[k]||0)+i.f.b;tot+=i.f.b});
  const ks=['image','video','audio','doc','archive'];
  $('#ins').innerHTML=`<b>${fmt(tot)}</b><span>across ${live.length} files loaded</span><div class="seg">${ks.map(k=>`<i style="width:${tot?by[k]/tot*100:0}%;background:var(--k-${k})"></i>`).join('')}</div><div class="lg">${ks.filter(k=>by[k]).map(k=>`<div><u style="background:var(--k-${k})"></u>${k} ${fmt(by[k])}</div>`).join('')||'<div>Upload something to see where your space goes.</div>'}</div>`;
  $('#types').innerHTML=TYPES.map(t=>`<button data-t="${t[0]}" class="${S.type===t[0]?'on':''}">${t[1]}</button>`).join('');
  const a=view(),tr=S.view==='trash';
  $('#list').className=S.grid?'grid':'';
  $('#list').innerHTML=a.map(i=>{const f=i.f,k=kind(i),name=f?f.n:i.t,pin=S.pins.has(i.id);
    const badge=(k==='msg'||k==='kv')?k:(name.includes('.')?name.split('.').pop().slice(0,4):'file');
    const acts=tr?'<button data-a="rs">Restore</button><button data-a="rm" class="dg">Delete forever</button>':
      `${f&&k==='image'?'<button data-a="view">Preview</button>':''}${f?'<button data-a="dl">Download</button><button data-a="pin" class="star '+(pin?'on':'')+'" aria-label="Star">'+(pin?'★':'☆')+'</button>':''}<button data-a="ed">Edit</button><button data-a="${f?'tr':'rm'}" class="dg">${f?'Trash':'Delete'}</button>`;
    return `<div class="row" data-id="${i.id}"><input type="checkbox" class="ck" ${S.sel.has(i.id)?'checked':''} aria-label="Select ${esc(name)}"><span class="ty ${k}">${esc(badge)}</span><div class="nm"><b title="${esc(name)}">${esc(name)}</b><small>${f?esc(i.t.slice(0,70)):''} #${i.id}${S.dup.has(i.id)&&S.view==='dups'?(S.keep.has(i.id)?' (keep)':' (extra copy)'):''}</small></div><span class="sz">${f?fmt(f.b):''}</span><div class="act">${acts}</div></div>`}).join('')||'<p class="empty">'+({fav:'No favorites yet. Star a file to pin it here.',dups:'No duplicates found in the files loaded so far.',trash:'Trash is empty.'}[S.view]||'Nothing here yet. Drop files above to upload them.')+'</p>';
  $('#stats').textContent=a.length+' shown';
  $('#more').hidden=!S.more;
  $('#p-files').hidden=S.view==='kv';$('#p-kv').hidden=S.view!=='kv';
  $('#drop').hidden=S.view!=='files'||!!S.tag;$('#ins').hidden=S.view==='trash';
  bulk();
}
function bulk(){const n=S.sel.size,b=$('#bulk'),tr=S.view==='trash';b.hidden=!n;if(!n)return;
  b.innerHTML=`<span>${n} selected</span>${tr?'<button data-b="restore">Restore</button><button data-b="delete">Delete forever</button>':'<button data-b="tag">Move to tag</button><button data-b="star">Star</button><button data-b="trash">Trash</button>'}${S.view==='dups'?'<button data-b="extras">Select extra copies</button>':''}<button data-b="clr">Clear</button>`}

/* data */
async function load(more){
  const q=$('#q').value.trim();if(!more){S.items=[];S.next=0;S.sel.clear()}
  const d=await api(`/files?limit=50&q=${encodeURIComponent(q)}${more&&S.next?'&offset_id='+S.next:''}`);
  if(!d.ok){toast(d.err||'Could not load files',1);return}
  S.items.push(...d.items);S.next=d.next||0;S.more=d.items.length>=50&&!!S.next;dups();render();
}
function loadPins(){try{S.pins=new Set(JSON.parse(localStorage.getItem('tg_pins')||'[]'))}catch(e){}}
const savePins=()=>localStorage.setItem('tg_pins',JSON.stringify([...S.pins]));
async function bulkAct(action,ids,tag){const d=await api('/bulk',{method:'POST',headers:J,body:JSON.stringify({action,ids,tag})});
  if(!d.ok){toast(d.err||'Action failed',1);return false}
  toast(`${d.done} done${d.skipped?', '+d.skipped+' skipped':''}`);await load();return true}
async function dlUrl(i){const f=i.f;
  if(f.chunked){toast('This large file is stored in parts. Use the SDK to download it.',1);return null}
  if(f.mb>20){const c=`python tgcloud.py dl ${i.id} "${f.n}"`;if(navigator.clipboard)navigator.clipboard.writeText(c);toast('Over 20 MB. SDK command copied: '+c);return null}
  const d=await api(`/dl/${i.id}?json=1`);if(d.ok&&d.cdn_url)return d.cdn_url;toast(d.err||'Could not get a download link',1);return null}

/* events */
$('#q').onkeyup=e=>{if(e.key==='Enter')load()};
$('#more').onclick=()=>load(true);
$('#sort').onchange=e=>{S.sort=e.target.value;render()};
$('#vw').onclick=e=>{S.grid=!S.grid;e.target.textContent=S.grid?'List view':'Grid view';render()};
$('#types').onclick=e=>{if(e.target.dataset.t){S.type=e.target.dataset.t;render()}};
document.addEventListener('keydown',e=>{if(e.key==='/'&&!/INPUT|TEXTAREA|SELECT/.test(document.activeElement.tagName)){e.preventDefault();$('#q').focus()}});
document.querySelector('aside').onclick=e=>{const b=e.target.closest('.nv');if(!b)return;
  if(b.dataset.v){S.view=b.dataset.v;S.tag='';S.sel.clear();if(S.view==='kv')loadKV()}
  else if('tag' in b.dataset){S.tag=b.dataset.tag;S.view='files'}
  render()};
$('#list').onclick=async e=>{
  const row=e.target.closest('.row');if(!row)return;const id=+row.dataset.id,i=S.items.find(x=>x.id===id);if(!i)return;
  if(e.target.classList.contains('ck')){e.target.checked?S.sel.add(id):S.sel.delete(id);bulk();return}
  const a=e.target.dataset.a;if(!a)return;
  if(a==='dl'){const u=await dlUrl(i);if(u)window.open(u,'_blank')}
  if(a==='view'){const u=await dlUrl(i);if(u){const d=dialog(`<img src="${esc(u)}" alt="${esc(i.f.n)}"><div class="dlgb"><button id="x">Close</button></div>`);d.querySelector('#x').onclick=()=>d.close()}}
  if(a==='pin'){S.pins.has(id)?S.pins.delete(id):S.pins.add(id);render();savePins()}
  if(a==='tr')bulkAct('trash',[id]);
  if(a==='rs')bulkAct('restore',[id]);
  if(a==='rm'&&confirm('Delete '+(i.f?i.f.n:'#'+id)+' forever? This cannot be undone.'))bulkAct('delete',[id]);
  if(a==='ed'){const d=dialog(`<b>Edit caption and tag</b><input id="cap" value="${esc(i.t)}" aria-label="Caption"><div class="dlgb"><button id="x">Cancel</button><button id="ok" class="pri">Save changes</button></div>`);
    d.querySelector('#x').onclick=()=>d.close();
    d.querySelector('#ok').onclick=async()=>{const r=await api('/rename/'+id,{method:'POST',headers:J,body:JSON.stringify({caption:d.querySelector('#cap').value})});
      if(r.ok){toast('Changes saved');d.close();load()}else toast(r.err||'Could not save changes',1)}}
};
$('#bulk').onclick=e=>{const b=e.target.dataset.b;if(!b)return;const ids=[...S.sel];
  if(b==='clr'){S.sel.clear();render()}
  if(b==='extras'){S.sel=new Set(view().filter(i=>!S.keep.has(i.id)).map(i=>i.id));render()}
  if(b==='star'){ids.forEach(x=>S.pins.add(x));S.sel.clear();render();savePins();toast('Starred')}
  if(b==='trash'||b==='restore')bulkAct(b,ids);
  if(b==='delete'&&confirm('Delete '+ids.length+' items forever? This cannot be undone.'))bulkAct('delete',ids);
  if(b==='tag'){const tags=[...new Set(S.items.map(tagOf).filter(Boolean))];
    const d=dialog(`<b>Move ${ids.length} files to a tag</b><input id="nt" list="tl" placeholder="#invoices" aria-label="Tag"><datalist id="tl">${tags.map(t=>`<option value="${esc(t)}">`).join('')}</datalist><div class="dlgb"><button id="x">Cancel</button><button id="ok" class="pri">Move files</button></div>`);
    d.querySelector('#x').onclick=()=>d.close();d.querySelector('#ok').onclick=async()=>{const t=d.querySelector('#nt').value.trim();if(!t)return;d.close();bulkAct('tag',ids,t)}}
};
$('#exp').onclick=()=>{const rows=[['id','name','size_bytes','caption']].concat(view().map(i=>[i.id,i.f?i.f.n:'',i.f?i.f.b:0,i.t]));
  const csv=rows.map(r=>r.map(c=>'"'+String(c).replace(/"/g,'""')+'"').join(',')).join('\n');
  const a=document.createElement('a');a.href=URL.createObjectURL(new Blob([csv],{type:'text/csv'}));a.download='tgcloud-files.csv';a.click()};

/* direct upload: browser to Telegram with plain fetch (as before), then a tiny /api/sync */
const TK='tg_v12_tunnel';
async function tunnel(p){
  if(!p){try{const c=JSON.parse(localStorage.getItem(TK)||'null');if(c&&c.bt&&c.uid){S.tun=c;$('#tun').textContent='Direct tunnel ready (@'+c.bu+')';return c}}catch(e){}return null}
  const d=await api('/api/ticket?provision=1');
  if(d.ok&&d.bt&&d.uid){S.tun={bt:d.bt,uid:d.uid,bu:d.bu};localStorage.setItem(TK,JSON.stringify(S.tun));$('#tun').textContent='Direct tunnel ready (@'+d.bu+')';return S.tun}
  toast(d.err||'Could not link the direct tunnel',1);return null}
$('#link').onclick=()=>{S.tun=null;tunnel(true)};
async function tgDoc(mk){
  let tk=await tunnel(false);if(!tk)tk=await tunnel(true);if(!tk)throw new Error('Direct tunnel is not linked');
  for(let a=0;a<2;a++){
    let d;try{d=await (await fetch('https://api.telegram.org/bot'+tk.bt+'/sendDocument',{method:'POST',body:mk(tk)})).json()}
    catch(e){throw new Error('Could not reach Telegram: '+e.message)}
    if(d.ok)return{d:d,tk:tk};
    if(a===0&&(d.error_code===401||d.error_code===404||/chat not found/i.test(d.description||''))){localStorage.removeItem(TK);S.tun=null;tk=await tunnel(true);if(!tk)break;continue}
    throw new Error(d.description||'Telegram rejected the upload')}
  throw new Error('Direct tunnel is not linked')}
async function syncRetry(body){let s;for(let a=0;a<3;a++){s=await api('/api/sync',{method:'POST',headers:J,body:JSON.stringify(body)});if(s.ok)return s;await new Promise(r=>setTimeout(r,1200))}throw new Error(s.err||'Sync failed')}
async function uploadFile(f,tag,set){
  if(f.size<=45*1048576){
    set(null,'Uploading to Telegram...');
    const r=await tgDoc(t=>{const fd=new FormData();fd.append('chat_id',t.uid);fd.append('document',f,f.name);return fd});
    await syncRetry({bot_msg_id:r.d.result.message_id,bot_user:r.tk.bu,filename:f.name,tag});return}
  const C=19*1048576,n=Math.ceil(f.size/C),parts=new Array(n);let nx=0,done=0;
  async function w(){while(nx<n){const i=nx++,b=f.slice(i*C,Math.min((i+1)*C,f.size));let ok=0,err;
    for(let r=0;r<10&&!ok;r++){
      try{const x=await tgDoc(t=>{const fd=new FormData();fd.append('chat_id',t.uid);fd.append('document',b,f.name+'.part'+i);return fd});
        if(x.d.result.document){parts[i]={p:i,fid:x.d.result.document.file_id,mid:x.d.result.message_id,s:b.size};ok=1;done++;set(done/n,done+' of '+n+' parts')}}catch(e){err=e}
      if(!ok)await new Promise(r=>setTimeout(r,1500))}
    if(!ok)throw err||new Error('Part '+(i+1)+' failed')}}
  set(0,'0 of '+n+' parts');
  await Promise.all(Array.from({length:Math.min(4,n)},w));
  await syncRetry({filename:f.name,total_size:f.size,tag,parts})}
async function addFiles(fl){const tag=$('#utag').value.trim()||'#storage';
  for(const f of fl){const el=document.createElement('div');el.className='up';el.innerHTML='<span>'+esc(f.name)+'</span><progress max="1" value="0"></progress><em>Waiting</em>';$('#queue').append(el);
    const p=el.querySelector('progress'),em=el.querySelector('em'),t0=Date.now();
    try{await uploadFile(f,tag,(v,m)=>{if(v==null)p.removeAttribute('value');else p.value=v;em.textContent=m});
      const sec=(Date.now()-t0)/1000||.1;p.value=1;em.textContent='Saved in '+sec.toFixed(1)+' s ('+(f.size/1048576/sec).toFixed(1)+' MB/s)';em.className='ok'}
    catch(e){p.value=0;em.textContent=e.message;em.className='bad'}}
  load()}
$('#pick').onclick=()=>$('#files').click();$('#files').onchange=e=>{addFiles([...e.target.files]);e.target.value=''};
const dz=$('#drop');['dragenter','dragover'].forEach(n=>dz.addEventListener(n,e=>{e.preventDefault();dz.classList.add('over')}));
['dragleave','drop'].forEach(n=>dz.addEventListener(n,e=>{e.preventDefault();dz.classList.remove('over')}));
dz.addEventListener('drop',e=>addFiles([...e.dataTransfer.files]));

/* keys */
async function loadKV(){const d=await api('/kv');if(!d.ok){toast(d.err||'Could not load keys',1);return}
  S.kv=d.data||{};$('#kvlist').innerHTML=Object.keys(S.kv).map(k=>`<div class="row kvr" data-k="${esc(k)}"><b>${esc(k)}</b><code>${esc(JSON.stringify(S.kv[k]))}</code><div class="act"><button data-a="ke">Edit</button><button data-a="kd" class="dg">Delete</button></div></div>`).join('')||'<p class="empty">No keys yet. Add one above to store small settings or JSON.</p>'}
$('#kvs').onclick=async()=>{const k=$('#kvk').value.trim(),v=$('#kvv').value.trim();if(!k){toast('Enter a key first',1);return}
  let p=v;try{p=JSON.parse(v)}catch(e){}
  const r=await api('/kv/'+encodeURIComponent(k),{method:'POST',headers:J,body:JSON.stringify({v:p})});if(r.ok){toast('Key saved');loadKV()}else toast(r.err||'Could not save key',1)};
$('#kvlist').onclick=async e=>{const row=e.target.closest('.row');if(!row)return;const k=row.dataset.k,a=e.target.dataset.a;
  if(a==='ke'){$('#kvk').value=k;$('#kvv').value=JSON.stringify(S.kv[k]);$('#kvv').focus()}
  if(a==='kd'&&confirm('Delete key '+k+'?')){const r=await api('/kv/'+encodeURIComponent(k),{method:'DELETE'});if(r.ok){toast('Key deleted');loadKV()}else toast(r.err||'Could not delete key',1)}};

function boot(){loadPins();tunnel(false);load()}
boot();
</script>
</body>
</html>
"""

async def handle_dashboard(request: Request):
    return HTMLResponse(_DASH_HTML, headers={"Cache-Control": "public, max-age=3600, s-maxage=86400, stale-while-revalidate=604800"})

# =========================================================
# 4. MASTER ROUTER + HARD-BRICK 8KB ASGI FIREWALL
# =========================================================
async def master_router(request: Request):
    raw_path = (
        request.query_params.get("__path")
        or request.headers.get("x-matched-path")
        or request.url.path
        or "/"
    ).strip()

    for prefix in ("/api/index.py", "/api/index"):
        if raw_path.startswith(prefix):
            raw_path = raw_path[len(prefix):]
            break

    path = "/" + raw_path.strip("/")

    if path in ("/", "/api"):
        return await handle_dashboard(request)
    if path in ("/health", "/stats", "/api/health", "/api/stats"):
        return await handle_health(request)
    if path in ("/ticket", "/api/ticket"):
        return await handle_ticket(request)
    if path in ("/sync", "/api/sync"):
        return await handle_sync_pointer(request)
    if path.endswith("/tgcloud.py") or path in ("/sdk", "/api/sdk"):
        return await handle_sdk(request)
    if path in ("/files", "/api/files"):
        return await handle_files(request)
    if path.startswith("/dl/") or path.startswith("/api/dl/"):
        parts = [p for p in path.split("/") if p]
        mid = _safe_int(parts[-1] if parts[-1].isdigit() else parts[1])
        return await handle_direct_dl_redirect(request, mid)
    if path == "/kv" or path.startswith("/kv/") or path.startswith("/api/kv"):
        k = path.split("/kv")[-1].strip("/")
        return await handle_kv(request, k)
    if path in ("/usage", "/api/usage"):
        return await handle_usage(request)
    if path in ("/bulk", "/api/bulk"):
        return await handle_bulk(request)
    if path.startswith("/meta/") or path.startswith("/api/meta/"):
        return await handle_meta(request, _safe_int(path.split("/meta/")[-1].strip("/")))
    if path.startswith("/rename/") or path.startswith("/api/rename/"):
        mid = _safe_int(path.split("/rename/")[-1].strip("/"))
        return await handle_rename(request, mid)
    if path.startswith("/delete/") or path.startswith("/api/delete/"):
        mid = _safe_int(path.split("/delete/")[-1].strip("/"))
        return await handle_delete(request, mid)

    return await handle_dashboard(request)

_starlette = Starlette(
    routes=[
        Route("/", master_router, methods=["GET", "POST", "PUT", "DELETE", "OPTIONS"]),
        Route("/{any_path:path}", master_router, methods=["GET", "POST", "PUT", "DELETE", "OPTIONS"]),
    ],
    middleware=[Middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])]
)

async def app(scope, receive, send):
    """
    HARD-BRICK ZERO-VERCEL-LOAD FIREWALL:
    Physically rejects any HTTP request body > 8 KB at the ASGI boundary before reading a single byte!
    Guarantees Vercel Fast Data Transfer / Origin Transfer can NEVER be used for files.
    """
    if scope["type"] == "http":
        headers = dict(scope.get("headers") or [])
        cl = int(headers.get(b"content-length", b"0") or b"0")
        if cl > 8192:
            resp = JSONResponse({
                "ok": 0,
                "err": "HARD-BRICK FIREWALL: File bytes (>8KB) are blocked on Vercel to guarantee 0% bandwidth usage. Use tgcloud.py SDK or Direct Browser Tunnel (api.telegram.org)!"
            }, status_code=413)
            await resp(scope, receive, send)
            return
    await _starlette(scope, receive, send)
