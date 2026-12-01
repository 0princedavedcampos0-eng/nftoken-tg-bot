import os
from telethon.sync import TelegramClient
from telethon.sessions import StringSession


def main():
    api_id = int(input("Enter TG_API_ID (from https://my.telegram.org): ").strip())
    api_hash = input("Enter TG_API_HASH: ").strip()

    with TelegramClient(StringSession(), api_id, api_hash) as client:
        session_str = client.session.save()
        print("\nSet these in Railway Variables:")
        print(f"TG_API_ID={api_id}")
        print(f"TG_API_HASH={api_hash}")
        print(f"TG_SESSION_STRING={session_str}")


if __name__ == "__main__":
    main()
