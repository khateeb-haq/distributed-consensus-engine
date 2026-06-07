import os
import asyncio
import aiohttp
import random
import logging

logging.basicConfig(level=logging.INFO)


async def find_leader(peers):
    async with aiohttp.ClientSession() as s:
        for p in peers:
            try:
                async with s.get(f"http://{p}/heartbeat", timeout=1) as r:
                    if r.status == 200:
                        data = await r.json()
                        return f"{p.split(':')[0]}:{8000+data['id']}"
            except Exception:
                continue
    return None


async def run():
    peers_env = os.environ.get('PEERS', '')
    peers = [p for p in peers_env.split(',') if p]
    async with aiohttp.ClientSession() as s:
        while True:
            # pick random peer and try to submit
            target = random.choice(peers)
            tx = f"tx-{random.randint(1,100000)}"
            try:
                async with s.post(f"http://{target}/submit", json={'tx': tx}, timeout=2) as r:
                    logging.info(f"submit {tx} -> {target} status={r.status}")
            except Exception as e:
                logging.debug(f"submit error: {e}")
            await asyncio.sleep(0.5)


if __name__ == '__main__':
    asyncio.run(run())
