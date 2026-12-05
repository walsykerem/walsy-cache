import asyncio
import json
import os
import urllib.error
import urllib.request

from fastapi import FastAPI

NAME = "fastapi"
PATH = "/k/lang-fastapi"


def url(path):
    return f"http://{os.environ.get('WALSY_ADDR', '127.0.0.1:8123')}{path}"


async def check():
    body = json.dumps({"value": NAME}).encode()
    put = urllib.request.Request(
        url(PATH),
        data=body,
        method="PUT",
        headers={"content-type": "application/json"},
    )
    with urllib.request.urlopen(put) as response:
        if not 200 <= response.status < 300:
            raise RuntimeError(f"put failed: {response.status}")

    with urllib.request.urlopen(url(PATH)) as response:
        if response.status != 200:
            raise RuntimeError(f"get failed: {response.status}")
        etag = response.headers.get("ETag")
        if not etag:
            raise RuntimeError("missing etag")

    conditional = urllib.request.Request(
        url(PATH), headers={"If-None-Match": etag}
    )
    try:
        with urllib.request.urlopen(conditional) as response:
            raise RuntimeError(f"conditional get failed: {response.status}")
    except urllib.error.HTTPError as error:
        if error.code != 304:
            raise


app = FastAPI()


@app.get("/")
async def root():
    await check()
    return {"ok": True}


if __name__ == "__main__":
    asyncio.run(check())
    print(f"{NAME} ok")
