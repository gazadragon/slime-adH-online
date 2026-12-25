"""
Relay server for the card game (online play).

What it does: a host phone asks for a lobby and gets a short code. A second phone sends
that code and is paired with the host. After that the server only passes messages between
the two. It keeps everything in memory: there is no database, and nothing is saved.

Run it (needs Python 3.9+):
    pip install websockets
    python3 relay_server.py

It listens on port 8765 (or the PORT environment variable, which most hosting sites set).
Put its address in the Relay Url field of the Lobby node, for example:
    ws://192.168.1.20:8765         a computer on your own Wi-Fi (for testing)
    wss://my-card-relay.example.com   a server on the internet
"""
import asyncio
import json
import os
import random

import websockets

CODE_CHARS = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"   # no 0/O or 1/I, which look alike
CODE_LENGTH = 5

rooms = {}   # code -> {"host": connection, "guest": connection or None}


def new_code():
    while True:
        code = "".join(random.choice(CODE_CHARS) for _ in range(CODE_LENGTH))
        if code not in rooms:
            return code


async def send(connection, message):
    try:
        await connection.send(json.dumps(message))
    except Exception:
        pass   # the other side is already gone


async def handler(connection):
    code = None
    role = None
    try:
        async for raw in connection:
            try:
                message = json.loads(raw)
            except ValueError:
                continue
            if not isinstance(message, dict):
                continue
            kind = message.get("type")

            if kind == "host" and code is None:
                code = new_code()
                role = "host"
                rooms[code] = {"host": connection, "guest": None}
                await send(connection, {"type": "hosted", "code": code})

            elif kind == "join" and code is None:
                wanted = str(message.get("code", "")).strip().upper()
                room = rooms.get(wanted)
                if room is None:
                    await send(connection, {"type": "error", "reason": "No lobby with that code was found."})
                elif room["guest"] is not None:
                    await send(connection, {"type": "error", "reason": "That lobby is already full."})
                else:
                    room["guest"] = connection
                    code = wanted
                    role = "guest"
                    await send(connection, {"type": "joined"})
                    await send(room["host"], {"type": "guest_joined"})

            elif kind == "msg" and code in rooms:
                room = rooms[code]
                other = room["guest"] if role == "host" else room["host"]
                if other is not None:
                    await send(other, message)   # passed on exactly as it came
    except websockets.ConnectionClosed:
        pass
    finally:
        room = rooms.get(code)
        if room is not None:
            if role == "host":
                guest = room["guest"]
                del rooms[code]                   # the lobby closes with its host
                if guest is not None:
                    await send(guest, {"type": "peer_left"})
            else:
                room["guest"] = None              # the lobby opens up again
                await send(room["host"], {"type": "peer_left"})


async def main():
    port = int(os.environ.get("PORT", "8765"))
    async with websockets.serve(handler, "0.0.0.0", port):
        print("Relay server running on port", port)
        await asyncio.Future()   # run forever


if __name__ == "__main__":
    asyncio.run(main())
