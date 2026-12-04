import os
import socket


def endpoint():
    host, num = os.environ.get("WALSY_ADDR", "127.0.0.1:8123").rsplit(":", 1)
    return host, int(num)


def send(method, path, headers=None, body=None):
    host, num = endpoint()
    s = socket.create_connection((host, num), timeout=5)
    request = method + " " + path + " HTTP/1.1\r\n"
    request += "Host: local\r\n"
    request += "Connection: close\r\n"
    raw = body.encode() if body is not None else b""
    if body is not None:
        request += "Content-Type: application/json\r\n"
        request += "Content-Length: " + str(len(raw)) + "\r\n"
    for name, value in (headers or {}).items():
        request += name + ": " + str(value) + "\r\n"
    request += "\r\n"
    s.sendall(request.encode() + raw)
    chunks = []
    while True:
        part = s.recv(4096)
        if not part:
            break
        chunks.append(part)
    s.close()
    text = b"".join(chunks).decode("latin1")
    head, _, response_body = text.partition("\r\n\r\n")
    lines = head.split("\r\n")
    status = int(lines[0].split()[1])
    parsed = {}
    for line in lines[1:]:
        if ":" in line:
            name, value = line.split(":", 1)
            parsed[name.strip().lower()] = value.strip()
    return status, parsed, response_body


def main():
    path = "/k/lang-python"
    status, _, _ = send("PUT", path, body='{"value":"python"}')
    if status // 100 != 2:
        raise SystemExit("put failed: " + str(status))

    status, headers, _ = send("GET", path)
    if status != 200:
        raise SystemExit("get failed: " + str(status))
    etag = headers.get("etag")
    if not etag:
        raise SystemExit("missing etag")

    status, _, _ = send("GET", path, headers={"If-None-Match": etag})
    if status != 304:
        raise SystemExit("conditional get failed: " + str(status))

    print("python ok")


if __name__ == "__main__":
    main()
