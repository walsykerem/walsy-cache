#!/usr/bin/env python3
"""Correctness checks and speed measurement with the Python stdlib client."""
import http.client
import json
import os
import statistics
import threading
import time

ADDR = "127.0.0.1:8123"
SEQ = 1000
WORKERS = 32
PER_WORKER = 100


def connect():
    host, number = ADDR.rsplit(":", 1)
    return http.client.HTTPConnection(host, int(number))


def call(conn, *args):
    conn.request("POST", "/", json.dumps(list(args)), {"Content-Type": "application/json"})
    reply = conn.getresponse()
    payload = json.loads(reply.read())
    if reply.status != 200:
        raise RuntimeError(payload)
    return payload.get("result")


def report(name):
    if not os.path.isdir("bench/results"):
        os.makedirs("bench/results")
    with open(f"bench/results/{name}.json", "w", encoding="utf-8") as handle:
        json.dump(RESULT, handle)


def correctness():
    conn = connect()
    assert call(conn, "PING") == "PONG"
    assert call(conn, "SET", "a", 1) == "OK"
    assert call(conn, "GET", "a") == 1
    assert call(conn, "INCR", "a") == 2
    assert call(conn, "MSET", "b", 2, "c", 3) == "OK"
    assert call(conn, "MGET", "b", "c") == [2, 3]
    assert call(conn, "DEL", "b") == 1
    assert call(conn, "EXISTS", "b", "c") == 1
    assert call(conn, "GET", "missing") is None
    conn.close()


def sequential(conn):
    for index in range(SEQ):
        call(conn, "SET", f"k{index}", index)
    durations = []
    start = time.perf_counter()
    for index in range(SEQ):
        tick = time.perf_counter()
        value = call(conn, "GET", f"k{index}")
        durations.append((time.perf_counter() - tick) * 1000)
        assert value == index
    total = time.perf_counter() - start
    durations.sort()
    return {
        "seq_ops_per_s": SEQ / total,
        "seq_mean_ms": statistics.fmean(durations),
        "seq_p50_ms": durations[len(durations) // 2],
        "seq_p99_ms": durations[int(len(durations) * 0.99)],
    }


def concurrent():
    total = WORKERS * PER_WORKER
    start = time.perf_counter()

    def work():
        conn = connect()
        for index in range(PER_WORKER):
            call(conn, "GET", f"k{index}")
        conn.close()

    threads = [threading.Thread(target=work) for _ in range(WORKERS)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    elapsed = time.perf_counter() - start
    return {"conc_ops_per_s": total / elapsed}


RESULT = {"language": "Python"}

if __name__ == "__main__":
    correctness()
    conn = connect()
    for index in range(200):
        call(conn, "SET", f"k{index}", index)
    RESULT.update(sequential(conn))
    conn.close()
    RESULT.update(concurrent())
    report("python")
    correctness()
    print(json.dumps(RESULT))
