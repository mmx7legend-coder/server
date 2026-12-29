#!/usr/bin/env python3
"""السيرفر الوسيط للعب من خلال الإنترنت.
التشغيل:  pip install websockets  ثم  python relay_server.py
المنفذ من متغير البيئة PORT (الافتراضي 8911).
"""
import asyncio
import json
import os
import random

import websockets

MAX_PLAYERS = 4
MAX_ROOMS = 500
rooms = {}  # code -> {id: socket}


async def send(ws, data):
    try:
        await ws.send(data)
    except websockets.ConnectionClosed:
        pass


async def handler(ws, *_):
    code, me = None, 0
    try:
        first = await asyncio.wait_for(ws.recv(), 10)
        hello = json.loads(first)
        if not isinstance(hello, dict):
            return
        if hello.get("cmd") == "create":
            if len(rooms) >= MAX_ROOMS:
                await send(ws, json.dumps({"error": "full"}))
                return
            code = str(random.randint(1000, 9999))
            while code in rooms:
                code = str(random.randint(1000, 9999))
            rooms[code] = {1: ws}
            me = 1
        elif hello.get("cmd") == "join":
            wanted = str(hello.get("room", ""))
            room = rooms.get(wanted)
            if room is None:
                await send(ws, json.dumps({"error": "missing"}))
                return
            free = [i for i in range(2, MAX_PLAYERS + 1) if i not in room]
            if not free:
                await send(ws, json.dumps({"error": "full"}))
                return
            code, me = wanted, free[0]
            room[me] = ws
        else:
            return
        await send(ws, json.dumps({"welcome": me, "room": code}))
        if me != 1:
            host = rooms.get(code, {}).get(1)
            if host is None:
                return
            await send(host, json.dumps({"join": me}))

        async for packet in ws:
            if not isinstance(packet, bytes) or len(packet) < 2:
                continue
            room = rooms.get(code)
            if room is None:
                break
            if me == 1:  # من المستضيف: لواحد أو للكل
                target, data = packet[0], bytes([1]) + packet[1:]
                for pid, other in list(room.items()):
                    if pid != 1 and target in (0, pid):
                        await send(other, data)
            elif 1 in room:  # من لاعب: للمستضيف بس
                await send(room[1], bytes([me]) + packet[1:])
    except (asyncio.TimeoutError, json.JSONDecodeError, UnicodeDecodeError, websockets.ConnectionClosed):
        pass
    finally:
        room = rooms.get(code)
        if room is not None and room.get(me) is ws:
            del room[me]
            if me == 1:  # المستضيف خرج: الأوضة تتقفل
                del rooms[code]
                for other in list(room.values()):
                    await send(other, json.dumps({"error": "closed"}))
                    await other.close()
            elif 1 in room:
                await send(room[1], json.dumps({"leave": me}))


async def main():
    port = int(os.environ.get("PORT", "8911"))
    async with websockets.serve(handler, "0.0.0.0", port, max_size=65536):
        print("relay listening on", port, flush=True)
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())
