import asyncio
import os
from aiohttp import web
from pyrogram import Client, filters

API_ID = int(os.environ["API_ID"])
API_HASH = os.environ["API_HASH"]
BOT_TOKEN = os.environ["BOT_TOKEN"]
PORT = int(os.environ.get("PORT", 8080))
FQDN = os.environ.get("FQDN", "https://onrender.com").strip()

bot = Client(
    "veejay_bot",
    api_id=API_ID,
    api_hash=API_HASH,
    bot_token=BOT_TOKEN,
    in_memory=True,
)

# Stores the channel ID automatically the moment you post or forward anything there
VAULT_CHAT_ID = int(os.environ.get("BIN_CHANNEL", "0"))
routes = web.RouteTableDef()

@routes.get("/")
async def health(request):
    return web.Response(text=f"Veejay Proxy Active | Vault: {VAULT_CHAT_ID}")

@routes.route("*", "/stream/{msg_id}")
async def stream_handler(request):
    if request.method == "OPTIONS":
        return web.Response(
            status=204,
            headers={
                "Access-Control-Allow-Origin": "*",
                "Access-Control-Allow-Methods": "GET, HEAD, OPTIONS",
                "Access-Control-Allow-Headers": "Range, Content-Type",
            },
        )

    if VAULT_CHAT_ID == 0:
        return web.Response(status=503, text="Send a message in your Telegram channel first to link it.")

    msg_id = int(request.match_info["msg_id"])
    msg = await bot.get_messages(VAULT_CHAT_ID, msg_id)
    media = msg.video or msg.document
    if not media:
        return web.Response(status=404, text="Video not found")

    file_size = media.file_size
    mime_type = getattr(media, "mime_type", None) or "video/mp4"
    range_header = request.headers.get("Range")

    start = 0
    end = file_size - 1
    status = 200

    if range_header and range_header.startswith("bytes="):
        parts = range_header.replace("bytes=", "").split("-")
        start = int(parts[0]) if parts[0] else 0
        if len(parts) > 1 and parts[1]:
            end = min(int(parts[1]), file_size - 1)
        status = 206

    content_length = end - start + 1
    headers = {
        "Content-Type": mime_type,
        "Accept-Ranges": "bytes",
        "Content-Length": str(content_length),
        "Access-Control-Allow-Origin": "*",
        "Access-Control-Allow-Headers": "Range, Content-Type",
        "Access-Control-Expose-Headers": "Content-Length, Content-Range, Accept-Ranges",
    }
    if status == 206:
        headers["Content-Range"] = f"bytes {start}-{end}/{file_size}"

    if request.method == "HEAD":
        return web.Response(status=status, headers=headers)

    resp = web.StreamResponse(status=status, headers=headers)
    await resp.prepare(request)

    chunk_size = 1024 * 1024
    offset_chunks = start // chunk_size
    skip_bytes = start % chunk_size

    bytes_sent = 0
    first_chunk = True
    try:
        async for chunk in bot.stream_media(media, offset=offset_chunks):
            if first_chunk:
                if skip_bytes:
                    chunk = chunk[skip_bytes:]
                first_chunk = False
            if bytes_sent + len(chunk) > content_length:
                chunk = chunk[: content_length - bytes_sent]
            await resp.write(chunk)
            bytes_sent += len(chunk)
            if bytes_sent >= content_length:
                break
    except Exception:
        pass

    return resp

@bot.on_message(filters.channel)
async def on_any_channel_post(client, message):
    global VAULT_CHAT_ID
    VAULT_CHAT_ID = message.chat.id
    if message.video or message.document:
        stream_url = f"https://{FQDN}/stream/{message.id}"
        await message.reply_text(
            f"Ready to stream!\nCopy this link into Supabase:\n`{stream_url}`",
            quote=True,
        )

async def start_services():
    await bot.start()
    app = web.Application()
    app.add_routes(routes)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", PORT)
    await site.start()
    print(f"Streaming server active on port {PORT}")

if __name__ == "__main__":
    loop = asyncio.get_event_loop()
    loop.run_until_complete(start_services())
    loop.run_forever()
