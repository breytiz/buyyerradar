import subprocess
from telethon.sync import TelegramClient
from telethon.sessions import StringSession

api_id = int(input("API_ID: "))
api_hash = input("API_HASH: ").strip()
with TelegramClient(StringSession(), api_id, api_hash) as client:
    s = client.session.save()
    subprocess.run("clip", input=s, text=True)
    print("Copied to clipboard. Length:", len(s))