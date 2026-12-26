import os
import json
import time
import socket
import asyncio
import logging
import aiohttp
from aiohttp import web
import pyrogram.utils
from pyrogram import Client, idle
from pyrogram.handlers import MessageHandler, RawUpdateHandler
from pyrogram.types import Message
from pyrogram.raw.types import UpdateNewChannelMessage, UpdateEditChannelMessage
from pyrogram.errors import FloodWait, RPCError

# Fix Pyrogram 2.0.106 Peer ID limit for modern 10-digit Telegram channel/group IDs
pyrogram.utils.MIN_CHANNEL_ID = -1009999999999
pyrogram.utils.MIN_CHAT_ID = -999999999999

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger("telegram-bridge")

API_ID = int(os.getenv("TELEGRAM_API_ID", "0"))
API_HASH = os.getenv("TELEGRAM_API_HASH", "")
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
N8N_WEBHOOK_URL = os.getenv("N8N_WEBHOOK_URL", "").strip()
PORT = int(os.getenv("PORT", "8080"))

RAW_CHAT_IDS = os.getenv("TARGET_CHAT_IDS") or os.getenv("TARGET_GROUP_CHAT_ID", "")
TARGET_CHAT_IDS = []
for raw_cid in RAW_CHAT_IDS.split(","):
    cid_str = raw_cid.strip()
    if cid_str and cid_str != "0":
        try:
            TARGET_CHAT_IDS.append(int(cid_str))
        except ValueError:
            logger.warning(f"[CONFIG] Ignoring invalid chat ID in TARGET_CHAT_IDS: '{cid_str}'")

DEFAULT_CHAT_ID = TARGET_CHAT_IDS[0] if TARGET_CHAT_IDS else 0

try:
    SESSIONS = json.loads(os.getenv("SESSIONS_JSON", "{}"))
    if not isinstance(SESSIONS, dict):
        logger.critical("[CONFIG] SESSIONS_JSON must be a JSON object mapping account IDs to session strings.")
        SESSIONS = {}
except json.JSONDecodeError as e:
    logger.critical(f"[CONFIG] Failed to parse SESSIONS_JSON: {e}")
    SESSIONS = {}

clients = {}                # Healthy, started Pyrogram clients
failed_accounts = {}        # Accounts that failed startup (e.g., 401 USER_DEACTIVATED)
seen_message_ids = {}       # (chat_id, message_id) -> True
recent_outbound_texts = {}  # (chat_id, normalized_text) -> expiry unix timestamp
active_polled_chats = set()
primary_client = None


def prune_outbound_cache(now: float):
    expired = [k for k, exp in recent_outbound_texts.items() if exp <= now]
    for k in expired:
        recent_outbound_texts.pop(k, None)


async def dispatch_payload_to_n8n(
    message_id: int,
    sender_id: str,
    sender_name: str,
    text: str,
    chat_id: int,
    handler_acc: str,
    reply_to_id=None
):
    seen_key = (chat_id, message_id)
    if seen_key in seen_message_ids:
        return

    norm_text = (text or "").strip()
    if not norm_text:
        seen_message_ids[seen_key] = True
        return

    now = time.time()
    prune_outbound_cache(now)

    # Prevent race condition where Pyrogram captures our own /send or /send-bot post before n8n stores its ID
    outbound_key = (chat_id, norm_text)
    if recent_outbound_texts.get(outbound_key, 0) > now:
        seen_message_ids[seen_key] = True
        logger.info(f"[SKIPPED SELF-ECHO] Ignored outbound Post ID {message_id} in Chat {chat_id}")
        return

    seen_message_ids[seen_key] = True
    if len(seen_message_ids) > 2000:
        seen_message_ids.pop(next(iter(seen_message_ids)))

    logger.info(f"[CAPTURED] Post ID {message_id} from '{sender_name}' in Chat {chat_id}: '{norm_text[:120]}'")

    if not N8N_WEBHOOK_URL:
        logger.error("[ERROR] N8N_WEBHOOK_URL environment variable is empty.")
        return

    payload = {
        "telegram_msg_id": message_id,
        "sender_user_id": sender_id,
        "sender_username": sender_name,
        "text": norm_text,
        "reply_to_message_id": reply_to_id,
        "chat_id": chat_id,
        "handled_by_account": handler_acc
    }

    try:
        async with aiohttp.ClientSession() as session:
            async with session.post(
                N8N_WEBHOOK_URL,
                json=payload,
                timeout=aiohttp.ClientTimeout(total=10)
            ) as resp:
                body_preview = (await resp.text())[:150]
                if resp.status >= 400:
                    logger.error(f"[WEBHOOK FAILED] Status {resp.status} for msg {message_id}: {body_preview}")
                else:
                    logger.info(f"[WEBHOOK SUCCESS] Sent msg {message_id} (Chat {chat_id}) to n8n (Status: {resp.status})")
    except Exception as e:
        logger.error(f"[ERROR] Failed to forward msg {message_id} to n8n: {type(e).__name__}: {e!r}")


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


async def handle_raw_update(client: Client, update, users, chats):
    if isinstance(update, (UpdateNewChannelMessage, UpdateEditChannelMessage)):
        logger.debug(f"[RAW MTPROTO] {client.name} detected raw channel update: {type(update).__name__}")


async def channel_poller_task():
    if not primary_client:
        logger.error("[POLLER] No active primary client available.")
        return

    logger.info(f"Starting background polling loop via {primary_client.name} for chat(s): {list(active_polled_chats)}")

    for chat_id in list(active_polled_chats):
        try:
            count = 0
            async for message in primary_client.get_chat_history(chat_id, limit=10):
                seen_message_ids[(chat_id, message.id)] = True
                count += 1
            logger.info(f"[POLLER WARM-UP] Chat {chat_id}: pre-cached {count} existing message IDs.")
        except Exception as e:
            logger.warning(f"[POLLER WARM-UP FAILED] Chat {chat_id}: {type(e).__name__}: {e!r}")

    while True:
        for chat_id in list(active_polled_chats):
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
                logger.error(f"[POLLER UNEXPECTED ERROR] Chat {chat_id}: {type(e).__name__}: {e!r}")

            if len(active_polled_chats) > 1:
                await asyncio.sleep(0.5)

        await asyncio.sleep(3)


async def list_chats_handler(request):
    if not primary_client:
        return web.json_response({"status": "error", "message": "No active Telegram client"}, status=500)
    found = []
    try:
        async for dialog in primary_client.get_dialogs():
            if dialog.chat.type.name in ("CHANNEL", "SUPERGROUP", "GROUP"):
                found.append({
                    "chat_id": dialog.chat.id,
                    "title": dialog.chat.title,
                    "type": dialog.chat.type.name,
                    "username": dialog.chat.username
                })
        return web.json_response({"account": primary_client.name, "chats": found})
    except Exception as e:
        return web.json_response({"status": "error", "message": f"{type(e).__name__}: {e}"}, status=500)


async def list_messages_handler(request):
    if not primary_client:
        return web.json_response({"status": "error", "message": "No active Telegram client"}, status=500)

    raw_chat_id = request.query.get("chat_id")
    try:
        chat_id = int(raw_chat_id) if raw_chat_id else DEFAULT_CHAT_ID
        limit = max(1, min(int(request.query.get("limit", "15")), 30))
    except ValueError:
        return web.json_response({"status": "error", "message": "Invalid chat_id or limit parameter"}, status=400)

    if not chat_id:
        return web.json_response({"status": "error", "message": "No target chat_id provided"}, status=400)

    messages = []
    try:
        async for msg in primary_client.get_chat_history(chat_id, limit=limit):
            text = (msg.text or msg.caption or "").strip()
            if not text:
                continue
            sender = (
                (msg.from_user.username or msg.from_user.first_name)
                if msg.from_user
                else (msg.sender_chat.title if msg.sender_chat else "Channel")
            )
            messages.append({
                "message_id": msg.id,
                "chat_id": chat_id,
                "sender": sender,
                "text": text[:240],
                "date": msg.date.isoformat() if msg.date else None
            })
        return web.json_response({"chat_id": chat_id, "messages": messages})
    except Exception as e:
        return web.json_response({"status": "error", "message": f"{type(e).__name__}: {e}"}, status=500)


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
            async with session.post(
                N8N_WEBHOOK_URL,
                json=dummy_payload,
                timeout=aiohttp.ClientTimeout(total=10)
            ) as resp:
                logger.info(f"[TEST TRIGGER] Manual test sent to n8n. Status: {resp.status}")
                return web.json_response({"status": "success", "n8n_http_status": resp.status})
    except Exception as e:
        logger.error(f"[TEST TRIGGER ERROR] {type(e).__name__}: {e!r}")
        return web.json_response({"status": "error", "message": f"{type(e).__name__}: {e}"}, status=500)


async def health_check_handler(request):
    return web.json_response({
        "status": "ok",
        "service": "telegram-userbot-bridge",
        "loaded_accounts": list(clients.keys()),
        "failed_accounts": failed_accounts,
        "target_chat_ids": TARGET_CHAT_IDS,
        "active_polled_chats": list(active_polled_chats),
        "webhook_configured": bool(N8N_WEBHOOK_URL),
        "bot_token_configured": bool(TELEGRAM_BOT_TOKEN)
    })


async def send_message_handler(request):
    outbound_key = None
    try:
        data = await request.json()
        account_id = data.get("account_id")
        text = (data.get("text") or "").strip()

        raw_chat_id = data.get("chat_id")
        try:
            chat_id = int(raw_chat_id) if raw_chat_id not in (None, "") else DEFAULT_CHAT_ID
        except (TypeError, ValueError):
            return web.json_response({"status": "error", "message": f"Invalid chat_id: {raw_chat_id}"}, status=400)

        raw_reply_id = data.get("reply_to_id")
        try:
            reply_to_id = int(raw_reply_id) if raw_reply_id not in (None, "") else None
        except (TypeError, ValueError):
            reply_to_id = None

        if not chat_id:
            return web.json_response({"status": "error", "message": "No target chat_id provided"}, status=400)
        if not text:
            return web.json_response({"status": "error", "message": "Message text is required"}, status=400)

        if account_id in failed_accounts:
            return web.json_response(
                {"status": "error", "message": f"Account {account_id} unavailable: {failed_accounts[account_id]}"},
                status=503
            )

        client = clients.get(account_id)
        if not client:
            return web.json_response({"status": "error", "message": f"Account {account_id} not loaded"}, status=400)

        # Register text BEFORE sending so ACC_01's live handler skips the self-echo
        outbound_key = (chat_id, text)
        recent_outbound_texts[outbound_key] = time.time() + 25

        sent_msg = await client.send_message(
            chat_id=chat_id,
            text=text,
            reply_to_message_id=reply_to_id
        )
        seen_message_ids[(chat_id, sent_msg.id)] = True

        return web.json_response({
            "status": "success",
            "telegram_msg_id": sent_msg.id,
            "chat_id": chat_id,
            "account_id": account_id,
            "reply_to_id": reply_to_id
        })
    except FloodWait as e:
        if outbound_key:
            recent_outbound_texts.pop(outbound_key, None)
        logger.warning(f"[SEND FLOODWAIT] {e}")
        return web.json_response({"status": "error", "message": f"Telegram FloodWait: retry in {e.value}s"}, status=429)
    except Exception as e:
        if outbound_key:
            recent_outbound_texts.pop(outbound_key, None)
        logger.error(f"[ERROR] /send endpoint failed: {type(e).__name__}: {e!r}")
        return web.json_response({"status": "error", "message": f"{type(e).__name__}: {e}"}, status=500)


async def send_bot_message_handler(request):
    outbound_key = None
    try:
        data = await request.json()
        token = (data.get("bot_token") or TELEGRAM_BOT_TOKEN or "").strip()
        text = (data.get("text") or "").strip()
        parse_mode = data.get("parse_mode")

        raw_chat_id = data.get("chat_id")
        try:
            chat_id = int(raw_chat_id) if raw_chat_id not in (None, "") else DEFAULT_CHAT_ID
        except (TypeError, ValueError):
            return web.json_response({"ok": False, "error": f"Invalid chat_id: {raw_chat_id}"}, status=400)

        if not token:
            return web.json_response(
                {"ok": False, "error": "TELEGRAM_BOT_TOKEN is not configured on Render"},
                status=400
            )
        if not chat_id or not text:
            return web.json_response({"ok": False, "error": "chat_id and text are required"}, status=400)

        tg_payload = {"chat_id": chat_id, "text": text}
        if parse_mode:
            tg_payload["parse_mode"] = parse_mode

        # Pre-register bot post text so ACC_01 does not echo it back to telegram-inbound while n8n runs Init Reply Loop
        outbound_key = (chat_id, text)
        recent_outbound_texts[outbound_key] = time.time() + 25

        # Force IPv4 so Telegram Bot API never hangs on dual-stack DNS
        connector = aiohttp.TCPConnector(family=socket.AF_INET)
        async with aiohttp.ClientSession(connector=connector) as session:
            async with session.post(
                f"https://api.telegram.org/bot{token}/sendMessage",
                json=tg_payload,
                timeout=aiohttp.ClientTimeout(total=12)
            ) as resp:
                tg_data = await resp.json(content_type=None)
                if resp.status >= 400 or not tg_data.get("ok"):
                    recent_outbound_texts.pop(outbound_key, None)
                    logger.error(f"[BOT SEND FAILED] Status {resp.status}: {tg_data}")
                    return web.json_response(
                        {"ok": False, "status": resp.status, "telegram_error": tg_data},
                        status=resp.status
                    )

                msg_id = tg_data.get("result", {}).get("message_id")
                if msg_id:
                    seen_message_ids[(chat_id, msg_id)] = True

                logger.info(f"[BOT SEND SUCCESS] Posted msg {msg_id} to Chat {chat_id}")
                return web.json_response({
                    "ok": True,
                    "result": tg_data.get("result"),
                    "telegram_msg_id": msg_id,
                    "chat_id": chat_id
                })
    except Exception as e:
        if outbound_key:
            recent_outbound_texts.pop(outbound_key, None)
        logger.error(f"[BOT SEND ERROR] {type(e).__name__}: {e!r}")
        return web.json_response({"ok": False, "error": f"{type(e).__name__}: {e}"}, status=500)


async def main():
    global primary_client

    if not SESSIONS:
        logger.critical("[CRITICAL] No client sessions found in SESSIONS_JSON environment variable.")
        return

    for acc_id, session_str in SESSIONS.items():
        is_listener = (acc_id == "ACC_01")
        client = Client(
            name=acc_id,
            api_id=API_ID,
            api_hash=API_HASH,
            session_string=session_str,
            in_memory=True,
            no_updates=not is_listener,
            workers=4 if is_listener else 1
        )
        if is_listener:
            client.add_handler(MessageHandler(handle_incoming))
            client.add_handler(RawUpdateHandler(handle_raw_update))

        logger.info(f"Starting Pyrogram session for {acc_id}...")
        try:
            await client.start()
            clients[acc_id] = client
            if primary_client is None or acc_id == "ACC_01":
                primary_client = client
        except Exception as e:
            failed_accounts[acc_id] = f"{type(e).__name__}: {e}"
            logger.error(f"[ACCOUNT FAILED] Skipping {acc_id}: {type(e).__name__}: {e}")
            continue

        if TARGET_CHAT_IDS:
            remaining = set(TARGET_CHAT_IDS)
            try:
                async for dialog in client.get_dialogs():
                    if dialog.chat.id in remaining:
                        logger.info(f"[{acc_id}] Chat '{dialog.chat.title}' ({dialog.chat.id}) found and cached!")
                        if client == primary_client:
                            active_polled_chats.add(dialog.chat.id)
                        remaining.remove(dialog.chat.id)
                        if not remaining:
                            break

                for missing_id in remaining:
                    try:
                        await client.get_chat(missing_id)
                        logger.info(f"[{acc_id}] Chat {missing_id} cached via direct lookup.")
                        if client == primary_client:
                            active_polled_chats.add(missing_id)
                    except Exception as e:
                        logger.warning(f"[{acc_id}] Could not resolve peer for {missing_id}: {e}")
            except Exception as e:
                logger.warning(f"[{acc_id}] Dialog fetch failed: {e}")

        await asyncio.sleep(0.4)

    if not clients:
        logger.critical("[CRITICAL] Every Telegram account failed to start. Check SESSIONS_JSON.")
        return

    asyncio.create_task(channel_poller_task())

    app = web.Application()
    app.router.add_get("/", health_check_handler)
    app.router.add_get("/healthz", health_check_handler)
    app.router.add_get("/chats", list_chats_handler)
    app.router.add_get("/messages", list_messages_handler)
    app.router.add_get("/test-trigger", test_trigger_handler)
    app.router.add_post("/send", send_message_handler)
    app.router.add_post("/send-bot", send_bot_message_handler)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", PORT)
    logger.info(f"Bridge active on port {PORT} with {len(clients)} active account(s)...")
    await site.start()

    logger.info("Pyrogram active. Entering idle event loop...")
    await idle()


if __name__ == "__main__":
    asyncio.run(main())
