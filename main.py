import os
import math
from aiohttp import web
from pyrogram import Client, filters

API_ID = int(os.environ["API_ID"])
API_HASH = os.environ["API_HASH"]
BOT_TOKEN = os.environ["BOT_TOKEN"]
BIN_CHANNEL = int(os.environ["BIN_CHANNEL"])
PORT = int(os.environ.get("PORT", 8080))
FQDN = os.environ.get("FQDN", "").strip()

bot = Client(
    "veejay_bot",
    api_id=API_ID,
    api_hash=API_HASH,
    bot_token=BOT_TOKEN,
    in_memory=True,
)

routes = web.RouteTableDef()

@routes.get("/")
async def health(request):
    return web.Response(text="Veejay Stream Proxy Running")

@routes.get("/stream/{msg_id}")
async def stream_handler(request):
    msg_id = int(request.match_info["msg_id"])
    msg = await bot.get_messages(BIN_CHANNEL, msg_id)
    media = msg.video or msg.document
    if not media:
        return web.Response(status=404, text="Video not found")

    file_size = media.file_size
    mime_type = getattr(media, "mime_type", None) or "video/mp4"
    range_header = request.headers.get("Range")

    start = 0
    end = file_size - 1
    status = 200

    if range_header:
        bytes_range = range_header.replace("bytes=", "").split("-")
        start = int(bytes_range[0]) if bytes_range[0] else 0
        if len(bytes_range) > 1 and bytes_range[1]:
            end = int(bytes_range[1])
        status = 206

    chunk_size = 1024 * 1024  # 1 MB chunks
    offset_chunks = start // chunk_size
    skip_bytes = start % chunk_size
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

    resp = web.StreamResponse(status=status, headers=headers)
    await resp.prepare(request)

    bytes_sent = 0
    first_chunk = True
    async for chunk in bot.stream_media(media, offset=offset_chunks):
        if first_chunk and skip_bytes:
            chunk = chunk[skip_bytes:]
            first_chunk = False
        if bytes_sent + len(chunk) > content_length:
            chunk = chunk[: content_length - bytes_sent]
        await resp.write(chunk)
        bytes_sent += len(chunk)
        if bytes_sent >= content_length:
            break

    return resp

@bot.on_message(filters.chat(BIN_CHANNEL) & (filters.video | filters.document))
async def on_channel_upload(client, message):
    host = FQDN or "https://onrender.com"
    stream_url = f"https://{host}/stream/{message.id}"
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
    import asyncio
    loop = asyncio.get_event_loop()
    loop.run_until_complete(start_services())
    loop.run_forever()
