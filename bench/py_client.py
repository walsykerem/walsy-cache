#!/usr/bin/env python3
"""Correctness checks and speed measurement with a stdlib-only walsy client."""
import json
import os
import socket
import statistics
import threading
import time

ADDR = os.environ.get("WALSY_ADDR", "127.0.0.1:8123")
SEQ = 1000
WORKERS = 32
SAMPLES = 100
BATCH_COMMANDS = 100
BATCH_REQUESTS = 10
SEQ_BATCH_REQUESTS = 100

CHECKS = {"passed": 0, "failed": 0}


def connect():
    host, number = ADDR.rsplit(":", 1)
    sock = socket.create_connection((host, int(number)))
    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    return sock


def post(sock, body):
    """One request on a kept-alive connection; returns the parsed reply."""
    sock.sendall(
        b"POST / HTTP/1.1\r\nHost: walsy\r\nContent-Type: application/json\r\n"
        b"Content-Length: " + str(len(body)).encode() + b"\r\n\r\n" + body
    )
    head = b""
    while b"\r\n\r\n" not in head:
        chunk = sock.recv(65536)
        if not chunk:
            raise RuntimeError("connection closed")
        head += chunk
    head, body = head.split(b"\r\n\r\n", 1)
    length = 0
    for line in head.split(b"\r\n"):
        if line.lower().startswith(b"content-length:"):
            length = int(line.split(b":", 1)[1])
    while len(body) < length:
        chunk = sock.recv(65536)
        if not chunk:
            raise RuntimeError("connection closed")
        body += chunk
    reply = json.loads(body[:length])
    if "error" in reply:
        raise RuntimeError(reply["error"])
    return reply["result"]


class Native:
    """Lean baseline: JSON bytes hand-assembled per call, one request per op."""

    def __init__(self):
        self.sock = connect()

    def do(self, *args):
        parts = []
        for item in args:
            if isinstance(item, str):
                parts.append('"' + item.replace("\\", "\\\\").replace('"', '\\"') + '"')
            else:
                parts.append(str(item))
        body = ("[" + ",".join(parts) + "]").encode()
        return post(self.sock, body)

    def close(self):
        self.sock.close()


class Client:
    """Protocol client: single commands and batches over one kept-alive socket."""

    def __init__(self):
        self.sock = connect()

    def call(self, *args):
        return post(self.sock, json.dumps(list(args)).encode())

    def batch(self, commands):
        return [entry["result"] for entry in post(self.sock, json.dumps(commands).encode())]

    def close(self):
        self.sock.close()


def expect(label, got, wanted):
    if got == wanted:
        CHECKS["passed"] += 1
    else:
        CHECKS["failed"] += 1
        print(f"FAIL {label}: wanted {wanted!r} got {got!r}")


def correctness(client):
    call = client.call

    expect("PING", call("PING"), "PONG")
    expect("ECHO", call("ECHO", "hi"), "hi")

    expect("SET", call("SET", "chk:s", "v"), "OK")
    expect("GET", call("GET", "chk:s"), "v")
    expect("INCR 1", call("INCR", "chk:n"), 1)
    expect("INCR 2", call("INCR", "chk:n"), 2)

    expect("MSET", call("MSET", "chk:m1", 1, "chk:m2", 2, "chk:m3", 3), "OK")
    expect("MGET", call("MGET", "chk:m1", "chk:m2", "chk:m3"), ["1", "2", "3"])

    expect("DEL 2", call("DEL", "chk:m1", "chk:m2"), 2)
    expect("DEL 2 again", call("DEL", "chk:m1", "chk:m2"), 0)
    expect("EXISTS 0", call("EXISTS", "chk:m1", "chk:m2"), 0)

    expect("APPEND", call("APPEND", "chk:a", "abc"), 3)
    expect("APPEND grow", call("APPEND", "chk:a", "de"), 5)
    expect("STRLEN", call("STRLEN", "chk:a"), 5)

    expect("LPUSH 3", call("LPUSH", "chk:l", "c", "b", "a"), 3)
    expect("LRANGE", call("LRANGE", "chk:l", 0, -1), ["a", "b", "c"])
    expect("LLEN", call("LLEN", "chk:l"), 3)

    expect("HSET 3", call("HSET", "chk:h", "f1", "1", "f2", "2", "f3", "3"), 3)
    expect("HGET", call("HGET", "chk:h", "f2"), "2")
    expect("HGETALL", call("HGETALL", "chk:h"), {"f1": "1", "f2": "2", "f3": "3"})
    expect("HDEL", call("HDEL", "chk:h", "f1"), 1)
    expect("HLEN", call("HLEN", "chk:h"), 2)

    expect("SADD 3", call("SADD", "chk:set", "a", "b", "c"), 3)
    expect("SCARD", call("SCARD", "chk:set"), 3)
    expect("SISMEMBER", call("SISMEMBER", "chk:set", "b"), 1)
    expect("SREM", call("SREM", "chk:set", "b"), 1)

    expect("ZADD 3", call("ZADD", "chk:z", 1, "one", 2, "two", 3, "three"), 3)
    expect("ZSCORE", call("ZSCORE", "chk:z", "two"), 2)
    expect(
        "ZRANGE WITHSCORES",
        call("ZRANGE", "chk:z", 0, -1, "WITHSCORES"),
        ["one", 1, "two", 2, "three", 3],
    )

    expect("SET EX 5", call("SET", "chk:t", "v", "EX", 5), "OK")
    expect("TTL in 1..5", 1 <= call("TTL", "chk:t") <= 5, True)
    expect("PERSIST", call("PERSIST", "chk:t"), 1)
    expect("TTL -1", call("TTL", "chk:t"), -1)

    expect(
        "batch",
        client.batch([["SET", "b1", "1"], ["GET", "b1"], ["INCR", "b1"]]),
        ["OK", "1", 2],
    )

    expect("TYPE string", call("TYPE", "b1"), "string")
    expect("TYPE none", call("TYPE", "chk:absent"), "none")
    expect("FLUSHALL", call("FLUSHALL"), "OK")
    expect("DBSIZE after flush", call("DBSIZE"), 0)


def cycle(cycle_id):
    return [
        ["SET", f"bench:{cycle_id}", cycle_id],
        ["GET", f"bench:{cycle_id}"],
        ["INCR", "counter"],
        ["HSET", f"h:{cycle_id}", "f", cycle_id],
        ["HGET", f"h:{cycle_id}", "f"],
    ]


def workload(ops):
    commands = []
    while len(commands) < ops:
        commands.extend(cycle(len(commands) // 5))
    return commands[:ops]


def summary(durations, ops, elapsed):
    ordered = sorted(durations)
    return {
        "seq_ops_per_s": ops / elapsed,
        "seq_mean_ms": statistics.fmean(ordered),
        "seq_p50_ms": ordered[len(ordered) // 2],
        "seq_p99_ms": ordered[min(len(ordered) - 1, int(len(ordered) * 0.99))],
    }


def measure_sequential(run):
    for command in workload(200):  # warm the connection and server path
        run(*command)
    commands = workload(SEQ)
    durations = []
    start = time.perf_counter()
    for command in commands:
        tick = time.perf_counter()
        run(*command)
        durations.append((time.perf_counter() - tick) * 1000)
    elapsed = time.perf_counter() - start
    return summary(durations, len(commands), elapsed)


def measure_concurrent(factory, run):
    """Each worker owns one kept-alive connection and runs SAMPLES ops."""
    total = WORKERS * SAMPLES
    batches = [workload(SAMPLES) for _ in range(WORKERS)]
    barrier = threading.Barrier(WORKERS)
    errors = []

    def work(index):
        try:
            connection = factory()
            try:
                barrier.wait()
                for command in batches[index]:
                    run(connection, *command)
            finally:
                connection.close()
        except Exception as error:  # noqa: BLE001 - re-raised after join
            errors.append(error)

    start = time.perf_counter()
    threads = [threading.Thread(target=work, args=(index,)) for index in range(WORKERS)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    elapsed = time.perf_counter() - start
    if errors:
        raise errors[0]
    return {"conc_ops_per_s": total / elapsed}


def measure_batch():
    """32 workers x 10 requests of 100 commands each."""
    total = WORKERS * BATCH_REQUESTS * BATCH_COMMANDS
    batches = [workload(BATCH_COMMANDS) for _ in range(BATCH_REQUESTS)]
    barrier = threading.Barrier(WORKERS)
    errors = []

    def work(_index):
        try:
            connection = Client()
            try:
                barrier.wait()
                for batch in batches:
                    connection.batch(batch)
            finally:
                connection.close()
        except Exception as error:  # noqa: BLE001 - re-raised after join
            errors.append(error)

    start = time.perf_counter()
    threads = [threading.Thread(target=work, args=(index,)) for index in range(WORKERS)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    elapsed = time.perf_counter() - start
    if errors:
        raise errors[0]
    return {"conc_ops_per_s": total / elapsed}


def measure_batch_sequential():
    """One connection, 100 requests of 100 commands each, one request at a time."""
    total = SEQ_BATCH_REQUESTS * BATCH_COMMANDS
    batches = [workload(BATCH_COMMANDS) for _ in range(SEQ_BATCH_REQUESTS)]
    connection = Client()
    durations = []
    try:
        connection.batch(batches[0])  # warm the connection and server path
        start = time.perf_counter()
        for batch in batches:
            tick = time.perf_counter()
            connection.batch(batch)
            durations.append((time.perf_counter() - tick) * 1000)
        elapsed = time.perf_counter() - start
    finally:
        connection.close()
    return summary(durations, total, elapsed)


def main():
    probe = Client()
    correctness(probe)
    probe.close()

    native = Native()
    native_seq = measure_sequential(native.do)
    native.close()

    client = Client()
    client_seq = measure_sequential(client.call)
    client.close()

    result = {
        "language": "Python",
        "checks": dict(CHECKS),
        "native": native_seq,
        "client": client_seq,
    }
    result["native"].update(measure_concurrent(Native, Native.do))
    result["client"].update(measure_concurrent(Client, Client.call))
    result["client_batch"] = measure_batch()
    result["client_batch"].update(measure_batch_sequential())

    probe = Client()
    correctness(probe)
    probe.close()
    result["checks"] = dict(CHECKS)

    os.makedirs("bench/results", exist_ok=True)
    with open("bench/results/python.json", "w", encoding="utf-8") as handle:
        json.dump(result, handle)
    print(json.dumps(result))


if __name__ == "__main__":
    main()
