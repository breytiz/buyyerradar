# Run once to log in the scanner account, then restart the service.
import os
from dotenv import load_dotenv
from telethon.sync import TelegramClient

load_dotenv()
path = os.path.join(os.getenv("DATA_DIR", "."), "listener_session")
with TelegramClient(path, int(os.environ["API_ID"]), os.environ["API_HASH"]):
    pass
open(os.path.join(os.getenv("DATA_DIR", "."), "logged_in"), "w").close()
print("Logged in. Now restart the service.")
