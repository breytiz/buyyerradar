# Run on your OWN computer or phone. It prints the SESSION_STRING for Render.
from telethon.sync import TelegramClient
from telethon.sessions import StringSession

api_id = int(input("API_ID: "))
api_hash = input("API_HASH: ").strip()
with TelegramClient(StringSession(), api_id, api_hash) as client:
    print("\nSESSION_STRING (keep it secret):\n")
    print(client.session.save())
