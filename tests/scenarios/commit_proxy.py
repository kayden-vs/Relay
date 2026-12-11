"""Local PostgreSQL test link. Discard the first successful COMMIT reply."""
import asyncio
from contextlib import suppress
from pathlib import Path
import sys


async def main(listen, target, marker):
    armed = True

    async def connect(client, downstream):
        nonlocal armed
        backend, upstream = await asyncio.open_connection("127.0.0.1", target)

        async def forward_requests():
            while data := await client.read(65536):
                upstream.write(data)
                await upstream.drain()

        async def forward_responses():
            nonlocal armed
            while True:
                header = await backend.readexactly(5)
                length = int.from_bytes(header[1:], "big")
                if not 4 <= length <= 1 << 22:
                    raise ValueError("unexpected lab protocol frame")
                body = await backend.readexactly(length - 4)
                if armed and header[:1] == b"C" and body == b"COMMIT\0":
                    armed = False
                    Path(marker).touch()
                    return
                downstream.write(header + body)
                await downstream.drain()

        tasks = [asyncio.create_task(fn()) for fn in (forward_requests, forward_responses)]
        try:
            await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            downstream.close()
            upstream.close()

    server = await asyncio.start_server(connect, "127.0.0.1", listen)
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main(int(sys.argv[1]), int(sys.argv[2]), sys.argv[3]))
