import os
import json
import asyncio
import logging
import aiohttp
from aiohttp import web
from pyrogram import Client, idle
from pyrogram.handlers import MessageHandler, RawUpdateHandler
from pyrogram.types import Message
from pyrogram.raw.types import UpdateNewChannelMessage, UpdateEditChannelMessage
from pyrogram.errors import FloodWait, RPCError

# Enable standard Python logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger("telegram-bridge")

# Load environment variables
API_ID = int(os.getenv("TELEGRAM_API_ID", "0"))
API_HASH = os.getenv("TELEGRAM_API_HASH", "")
N8N_WEBHOOK_URL = os.getenv("N8N_WEBHOOK_URL", "")
PORT = int(os.getenv("PORT", "8080"))

# Parse comma-separated channel IDs (falls back to legacy TARGET_GROUP_CHAT_ID)
RAW_CHAT_IDS = os.getenv("TARGET_CHAT_IDS") or os.getenv("TARGET_GROUP_CHAT_ID", "0")
TARGET_CHAT_IDS = [
    int(cid.strip())
    for cid in RAW_CHAT_IDS.split(",")
    if cid.strip() and cid.strip() != "0"
]
DEFAULT_CHAT_ID = TARGET_CHAT_IDS[0] if TARGET_CHAT_IDS else 0

# Parse JSON session strings
SESSIONS_RAW = os.getenv("SESSIONS_JSON", "{}")
SESSIONS = json.loads(SESSIONS_RAW)

clients = {}
seen_message_ids = {}  # Bounded ordered set of (chat_id, message_id) tuples

for account_id, session_str in SESSIONS.items():
    clients[account_id] = Client(
        name=account_id,
        api_id=API_ID,
        api_hash=API_HASH,
        session_string=session_str,
        in_memory=True
    )

async def dispatch_payload_to_n8n(message_id: int, sender_id: str, sender_name: str, text: str, chat_id: int, handler_acc: str, reply_to_id=None):
    seen_key = (chat_id, message_id)
    if seen_key in seen_message_ids:
        return
    seen_message_ids[seen_key] = True

    # Evict only the oldest entry to keep memory bounded without re-triggering recent posts
    if len(seen_message_ids) > 2000:
        seen_message_ids.pop(next(iter(seen_message_ids)))

    logger.info(f"[CAPTURED] Post ID {message_id} from '{sender_name}' in Chat {chat_id}: '{text}'")

    if not N8N_WEBHOOK_URL:
        logger.error("[ERROR] N8N_WEBHOOK_URL environment variable is empty.")
        return

    payload = {
        "telegram_msg_id": message_id,
        "sender_user_id": sender_id,
        "sender_username": sender_name,
        "text": text,
        "reply_to_message_id": reply_to_id,
        "chat_id": chat_id,
        "handled_by_account": handler_acc
    }

    try:
        async with aiohttp.ClientSession() as session:
            async with session.post(N8N_WEBHOOK_URL, json=payload, timeout=aiohttp.ClientTimeout(total=5)) as resp:
                logger.info(f"[WEBHOOK SUCCESS] Sent msg {message_id} (Chat {chat_id}) to n8n (Status: {resp.status})")
    except Exception as e:
        logger.error(f"[ERROR] Failed to forward payload to n8n: {e}")

# High-Level Pyrogram Message Handler
async def handle_incoming(c: Client, message: Message):
    if TARGET_CHAT_IDS and message.chat.id not in TARGET_CHAT_IDS:
        return

    if message.from_user:
        sender_id = str(message.from_user.id)
        sender_name = message.from_user.username or message.from_user.first_name or "User"
    elif message.sender_chat:
        sender_id = str(message.sender_chat.id)
        sender_name = message.sender_chat.title or "Channel"
    else:
        sender_id = None
        sender_name = "Anonymous/Channel"

    await dispatch_payload_to_n8n(
        message_id=message.id,
        sender_id=sender_id,
        sender_name=sender_name,
        text=message.text or message.caption or "",
        chat_id=message.chat.id,
        handler_acc=c.name,
        reply_to_id=message.reply_to_message.id if message.reply_to_message else None
    )

# Raw MTProto Update Handler
async def handle_raw_update(client: Client, update, users, chats):
    if isinstance(update, (UpdateNewChannelMessage, UpdateEditChannelMessage)):
        logger.info(f"[RAW MTPROTO] {client.name} detected raw channel update: {type(update).__name__}")

# Active Background Multi-Channel Poller
async def channel_poller_task():
    logger.info(f"Starting background polling loop for {len(TARGET_CHAT_IDS)} channel(s): {TARGET_CHAT_IDS}")
    primary_client = clients.get("ACC_01") or list(clients.values())[0]

    # Warm-up phase: Pre-cache recent IDs for every channel to avoid re-sending old posts on boot
    for chat_id in TARGET_CHAT_IDS:
        try:
            count = 0
            async for message in primary_client.get_chat_history(chat_id, limit=10):
                seen_message_ids[(chat_id, message.id)] = True
                count += 1
            logger.info(f"[POLLER WARM-UP] Chat {chat_id}: pre-cached {count} existing message IDs.")
        except Exception as e:
            logger.warning(f"[POLLER WARM-UP FAILED] Chat {chat_id}: {e}")

    while True:
        for chat_id in TARGET_CHAT_IDS:
            try:
                async for message in primary_client.get_chat_history(chat_id, limit=5):
                    if (chat_id, message.id) not in seen_message_ids:
                        if message.from_user:
                            sender_id = str(message.from_user.id)
                            sender_name = message.from_user.username or message.from_user.first_name or "User"
                        elif message.sender_chat:
                            sender_id = str(message.sender_chat.id)
                            sender_name = message.sender_chat.title or "Channel"
                        else:
                            sender_id = None
                            sender_name = "Channel/Admin"

                        await dispatch_payload_to_n8n(
                            message_id=message.id,
                            sender_id=sender_id,
                            sender_name=sender_name,
                            text=message.text or message.caption or "",
                            chat_id=message.chat.id,
                            handler_acc=f"{primary_client.name}_POLLER",
                            reply_to_id=message.reply_to_message.id if message.reply_to_message else None
                        )
            except FloodWait as e:
                logger.warning(f"[POLLER FLOODWAIT] Rate-limit on chat {chat_id}. Sleeping {e.value}s.")
                await asyncio.sleep(e.value)
            except RPCError as e:
                logger.error(f"[POLLER RPC ERROR] Chat {chat_id}: {e}")
            except Exception as e:
                logger.error(f"[POLLER UNEXPECTED ERROR] Chat {chat_id}: {e}")

            if len(TARGET_CHAT_IDS) > 1:
                await asyncio.sleep(0.5)

        await asyncio.sleep(3)

# Manual Test Trigger Endpoint
async def test_trigger_handler(request):
    if not N8N_WEBHOOK_URL:
        return web.json_response({"status": "error", "message": "N8N_WEBHOOK_URL is empty"}, status=400)

    dummy_payload = {
        "telegram_msg_id": 99999,
        "sender_user_id": "123456789",
        "sender_username": "channel_admin",
        "text": "Manual trigger test from Render bridge",
        "reply_to_message_id": None,
        "chat_id": DEFAULT_CHAT_ID,
        "handled_by_account": "SYSTEM_TEST"
    }

    try:
        async with aiohttp.ClientSession() as session:
            async with session.post(N8N_WEBHOOK_URL, json=dummy_payload, timeout=aiohttp.ClientTimeout(total=5)) as resp:
                logger.info(f"[TEST TRIGGER] Manual test sent to n8n. Status: {resp.status}")
                return web.json_response({"status": "success", "n8n_http_status": resp.status})
    except Exception as e:
        logger.error(f"[TEST TRIGGER ERROR] {e}")
        return web.json_response({"status": "error", "message": str(e)}, status=500)

# Health Check Handler
async def health_check_handler(request):
    return web.json_response({
        "status": "ok",
        "service": "telegram-userbot-bridge",
        "loaded_accounts": list(clients.keys()),
        "target_chat_ids": TARGET_CHAT_IDS,
        "target_group_id": DEFAULT_CHAT_ID,
        "webhook_configured": bool(N8N_WEBHOOK_URL)
    })

# Outbound Reply Handler (Multi-Channel Aware)
async def send_message_handler(request):
    try:
        data = await request.json()
        account_id = data.get("account_id")
        text = data.get("text")

        raw_chat_id = data.get("chat_id")
        chat_id = int(raw_chat_id) if raw_chat_id not in (None, "") else DEFAULT_CHAT_ID

        raw_reply_id = data.get("reply_to_id")
        reply_to_id = int(raw_reply_id) if raw_reply_id not in (None, "") else None

        if not chat_id:
            return web.json_response({"status": "error", "message": "No target chat_id provided"}, status=400)
        if not text:
            return web.json_response({"status": "error", "message": "Message text is required"}, status=400)

        client = clients.get(account_id)
        if not client:
            return web.json_response({"status": "error", "message": f"Account {account_id} not loaded"}, status=400)

        sent_msg = await client.send_message(
            chat_id=chat_id,
            text=text,
            reply_to_message_id=reply_to_id
        )
        return web.json_response({
            "status": "success",
            "telegram_msg_id": sent_msg.id,
            "chat_id": chat_id,
            "account_id": account_id
        })
    except Exception as e:
        logger.error(f"[ERROR] /send endpoint failed: {e}")
        return web.json_response({"status": "error", "message": str(e)}, status=500)

async def main():
    if not clients:
        logger.critical("[CRITICAL] No client sessions found in SESSIONS_JSON environment variable.")
        return

    # Attach handlers to ALL clients
    for acc_id, client in clients.items():
        client.add_handler(MessageHandler(handle_incoming))
        client.add_handler(RawUpdateHandler(handle_raw_update))

    # Start sessions and cache peers for every configured channel
    for acc_id, client in clients.items():
        logger.info(f"Starting Pyrogram session for {acc_id}...")
        await client.start()

        if TARGET_CHAT_IDS:
            remaining = set(TARGET_CHAT_IDS)
            try:
                async for dialog in client.get_dialogs(limit=100):
                    if dialog.chat.id in remaining:
                        logger.info(f"[{acc_id}] Channel '{dialog.chat.title}' ({dialog.chat.id}) found and cached!")
                        remaining.remove(dialog.chat.id)
                        if not remaining:
                            break

                for missing_id in remaining:
                    try:
                        await client.get_chat(missing_id)
                        logger.info(f"[{acc_id}] Channel {missing_id} cached via direct lookup.")
                    except Exception as e:
                        logger.warning(f"[{acc_id}] Could not resolve peer for channel {missing_id}: {e}")
            except Exception as e:
                logger.warning(f"[{acc_id}] Dialog fetch failed: {e}")

    # Start active background poller loop
    asyncio.create_task(channel_poller_task())

    app = web.Application()

    # Registered routes
    app.router.add_get("/", health_check_handler)
    app.router.add_get("/healthz", health_check_handler)
    app.router.add_get("/test-trigger", test_trigger_handler)
    app.router.add_post("/send", send_message_handler)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", PORT)
    logger.info(f"Bridge active on port {PORT}...")
    await site.start()

    logger.info("Pyrogram active. Entering idle event loop...")
    await idle()

if __name__ == "__main__":
    asyncio.run(main())
