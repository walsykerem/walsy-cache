// Correctness checks and speed measurement with the Node.js core HTTP client.
// Two modes share the wire workload: native JSON encoding and a hand-built
// JSON encoder for the walsy protocol client. Batch mode sends 100 commands per
// request. Every worker owns one keep-alive socket.
import { Agent, request } from "node:http";
import { mkdirSync, writeFileSync } from "node:fs";
import { performance } from "node:perf_hooks";

const ADDR = `http://${process.env.WALSY_ADDR ?? "127.0.0.1:8123"}/`;
const SEQ = 1000;
const WORKERS = 32;
const PER_WORKER = 100;
const REQUESTS = 10;
const BATCH_COMMANDS = 100;
const CYCLES_PER_BATCH = BATCH_COMMANDS / 5;

type Encoder = (args: unknown[]) => string;
type Reply = { result?: unknown; error?: string };

function quote(text: string): string {
  let out = '"';
  for (let index = 0; index < text.length; index++) {
    const char = text[index];
    const code = text.charCodeAt(index);
    if (char === '"') out += '\\"';
    else if (char === "\\") out += "\\\\";
    else if (code < 0x20) out += `\\u${code.toString(16).padStart(4, "0")}`;
    else out += char;
  }
  return out + '"';
}

function encode(value: unknown): string {
  if (typeof value === "string") return quote(value);
  if (typeof value === "number" || typeof value === "boolean") return String(value);
  if (value === null || value === undefined) return "null";
  if (Array.isArray(value)) return `[${value.map(encode).join(",")}]`;
  return `{${Object.entries(value as Record<string, unknown>)
    .map(([name, item]) => `${quote(name)}:${encode(item)}`)
    .join(",")}}`;
}

function post(agent: Agent, body: string): Promise<string> {
  return new Promise((resolve, reject) => {
    const req = request(
      ADDR,
      {
        method: "POST",
        agent,
        headers: { "content-type": "application/json", "content-length": Buffer.byteLength(body) },
      },
      (res) => {
        let text = "";
        res.setEncoding("utf8");
        res.on("data", (chunk) => (text += chunk));
        res.on("end", () => {
          if (res.statusCode !== 200) reject(new Error(`status ${res.statusCode}`));
          else resolve(text);
        });
      },
    );
    req.on("error", reject);
    req.end(body);
  });
}

function decode(text: string): unknown {
  const payload = JSON.parse(text) as Reply;
  if (payload.error !== undefined) throw new Error(String(payload.error));
  return payload.result;
}

async function call(agent: Agent, encodeArgs: Encoder, ...args: unknown[]): Promise<unknown> {
  return decode(await post(agent, encodeArgs(args)));
}

function fresh(): Agent {
  return new Agent({ keepAlive: true, maxSockets: 1 });
}

// One request per command, every command serialized on one socket.
async function sequential(encodeArgs: Encoder): Promise<Record<string, number>> {
  const agent = fresh();
  const durations: number[] = [];
  let ops = 0;
  const start = performance.now();
  try {
    for (let index = 0; index < SEQ; index++) {
      for (const args of cycle(index)) {
        const tick = performance.now();
        await call(agent, encodeArgs, ...args);
        durations.push(performance.now() - tick);
        ops++;
      }
    }
  } finally {
    agent.destroy();
  }
  const elapsed = (performance.now() - start) / 1000;
  durations.sort((left, right) => left - right);
  const mean = durations.reduce((sum, value) => sum + value, 0) / durations.length;
  return {
    seq_ops_per_s: ops / elapsed,
    seq_mean_ms: mean,
    seq_p50_ms: percentile(durations, 0.5),
    seq_p99_ms: percentile(durations, 0.99),
  };
}

// One socket per worker, keep-alive, one request per command.
async function concurrent(encodeArgs: Encoder): Promise<number> {
  const total = WORKERS * PER_WORKER * 5;
  const start = performance.now();
  await Promise.all(
    Array.from({ length: WORKERS }, async () => {
      const agent = fresh();
      try {
        for (let index = 0; index < PER_WORKER; index++) {
          for (const args of cycle(index)) await call(agent, encodeArgs, ...args);
        }
      } finally {
        agent.destroy();
      }
    }),
  );
  return total / ((performance.now() - start) / 1000);
}

// 100 commands per request, one request at a time on one socket.
async function batchSequential(): Promise<Record<string, number>> {
  const requests = 100;
  const total = requests * BATCH_COMMANDS;
  const agent = fresh();
  const durations: number[] = [];
  const start = performance.now();
  try {
    for (let round = 0; round < requests; round++) {
      const commands: unknown[][] = [];
      for (let step = 0; step < CYCLES_PER_BATCH; step++) commands.push(...cycle(round * CYCLES_PER_BATCH + step));
      const tick = performance.now();
      const payload = JSON.parse(await post(agent, encode(commands))) as Reply;
      if (!Array.isArray(payload.result) || payload.result.length !== BATCH_COMMANDS) {
        throw new Error("unexpected batch reply");
      }
      durations.push(performance.now() - tick);
    }
  } finally {
    agent.destroy();
  }
  const elapsed = (performance.now() - start) / 1000;
  durations.sort((left, right) => left - right);
  return {
    seq_ops_per_s: total / elapsed,
    seq_mean_ms: durations.reduce((sum, value) => sum + value, 0) / durations.length,
    seq_p50_ms: percentile(durations, 0.5),
    seq_p99_ms: percentile(durations, 0.99),
  };
}

// 100 commands per request, one socket per worker.
async function batch(): Promise<number> {
  const total = WORKERS * REQUESTS * BATCH_COMMANDS;
  const start = performance.now();
  await Promise.all(
    Array.from({ length: WORKERS }, async (_, worker) => {
      const agent = fresh();
      try {
        for (let round = 0; round < REQUESTS; round++) {
          const commands: unknown[][] = [];
          const base = (worker * REQUESTS + round) * CYCLES_PER_BATCH;
          for (let step = 0; step < CYCLES_PER_BATCH; step++) {
            commands.push(...cycle(base + step));
          }
          const payload = JSON.parse(await post(agent, encode(commands))) as Reply;
          if (!Array.isArray(payload.result) || payload.result.length !== BATCH_COMMANDS) {
            throw new Error("unexpected batch reply");
          }
        }
      } finally {
        agent.destroy();
      }
    }),
  );
  return total / ((performance.now() - start) / 1000);
}

function cycle(index: number): unknown[][] {
  return [
    ["SET", `bench:${index}`, index],
    ["GET", `bench:${index}`],
    ["INCR", "counter"],
    ["HSET", `h:${index}`, "f", index],
    ["HGET", `h:${index}`, "f"],
  ];
}

function percentile(sorted: number[], fraction: number): number {
  return sorted[Math.min(sorted.length - 1, Math.floor(sorted.length * fraction))];
}

const equal = (expected: unknown) => (value: unknown) =>
  JSON.stringify(value) === JSON.stringify(expected);

let passed = 0;
let failed = 0;

async function check(label: string, run: () => Promise<unknown>, accept: (value: unknown) => boolean): Promise<void> {
  try {
    const value = await run();
    if (!accept(value)) throw new Error(`got ${JSON.stringify(value)}`);
    passed++;
  } catch (error) {
    failed++;
    console.log(`FAIL ${label}: ${error instanceof Error ? error.message : String(error)}`);
  }
}

async function correctness(agent: Agent, callArgs: Encoder): Promise<void> {
  const doCall = (...args: unknown[]) => () => call(agent, callArgs, ...args);
  const eq = equal;
  await check("ping", doCall("PING"), eq("PONG"));
  await check("set", doCall("SET", "a", 1), eq("OK"));
  await check("get", doCall("GET", "a"), eq("1"));
  await check("incr first", doCall("INCR", "c1"), eq(1));
  await check("incr second", doCall("INCR", "c1"), eq(2));
  await check("mset", doCall("MSET", "m1", 1, "m2", 2, "m3", 3), eq("OK"));
  await check("mget", doCall("MGET", "m1", "m2", "m3"), eq(["1", "2", "3"]));
  await check("del", doCall("DEL", "m1", "m2"), eq(2));
  await check("exists", doCall("EXISTS", "m1", "m2"), eq(0));
  await check("append", doCall("APPEND", "ap", "xy"), eq(2));
  await check("append again", doCall("APPEND", "ap", "z"), eq(3));
  await check("strlen", doCall("STRLEN", "ap"), eq(3));
  await check("lpush", doCall("LPUSH", "l", "a", "b", "c"), eq(3));
  await check("lrange", doCall("LRANGE", "l", 0, -1), eq(["c", "b", "a"]));
  await check("llen", doCall("LLEN", "l"), eq(3));
  await check("hset", doCall("HSET", "h", "f1", 1, "f2", 2, "f3", 3), eq(3));
  await check("hget", doCall("HGET", "h", "f1"), eq(1));
  await check("hgetall", doCall("HGETALL", "h"), eq({ f1: 1, f2: 2, f3: 3 }));
  await check("hdel", doCall("HDEL", "h", "f1"), eq(1));
  await check("hlen", doCall("HLEN", "h"), eq(2));
  await check("sadd", doCall("SADD", "s", "a", "b", "c"), eq(3));
  await check("scard", doCall("SCARD", "s"), eq(3));
  await check("sismember", doCall("SISMEMBER", "s", "a"), eq(1));
  await check("srem", doCall("SREM", "s", "a"), eq(1));
  await check("zadd", doCall("ZADD", "z", 1, "one", 2, "two", 3, "three"), eq(3));
  await check("zscore", doCall("ZSCORE", "z", "one"), eq(1));
  await check("zrange", doCall("ZRANGE", "z", 0, -1, "WITHSCORES"), eq(["one", 1, "two", 2, "three", 3]));
  await check("set ex", doCall("SET", "ex", "v", "EX", 5), eq("OK"));
  await check("ttl", doCall("TTL", "ex"), (value) => typeof value === "number" && value > 0 && value <= 5);
  await check("persist", doCall("PERSIST", "ex"), eq(1));
  await check("ttl after persist", doCall("TTL", "ex"), eq(-1));
  const batchCheck = async () => {
    const payload = JSON.parse(
      await post(agent, callArgs([["SET", "b1", "1"], ["GET", "b1"], ["INCR", "b1"]])),
    ) as Reply;
    const entries = payload.result as Array<{ result?: unknown }>;
    return entries.map((entry) => entry.result);
  };
  await check("batch", batchCheck, eq(["OK", "1", 2]));
  await check("type", doCall("TYPE", "ex"), eq("string"));
  await check("flushall", doCall("FLUSHALL"), eq("OK"));
}

async function main(): Promise<void> {
  const checkAgent = fresh();
  try {
    await call(checkAgent, encode, "FLUSHALL");
    await correctness(checkAgent, encode);
  } finally {
    checkAgent.destroy();
  }

  const result = {
    language: "TypeScript",
    checks: { passed, failed },
    native: {
      ...(await sequential((args) => JSON.stringify(args))),
      conc_ops_per_s: await concurrent((args) => JSON.stringify(args)),
    },
    client: {
      ...(await sequential(encode)),
      conc_ops_per_s: await concurrent(encode),
    },
    client_batch: { conc_ops_per_s: await batch(), ...(await batchSequential()) },
  };

  mkdirSync("bench/results", { recursive: true });
  const text = JSON.stringify(result);
  writeFileSync("bench/results/typescript.json", text);
  console.log(text);
}

await main();
