// Correctness checks and speed measurement with the Node.js core HTTP client.
import { Agent, request } from "node:http";
import { mkdirSync, writeFileSync } from "node:fs";

const ADDR = "http://127.0.0.1:8123/";
const SEQ = 1000;
const WORKERS = 32;
const PER_WORKER = 100;
const agent = new Agent({ keepAlive: true, maxSockets: 64 });

type Reply = { result?: unknown; error?: string };

function call(...args: unknown[]): Promise<unknown> {
  return new Promise((resolve, reject) => {
    const body = JSON.stringify(args);
    const req = request(
      ADDR,
      {
        method: "POST",
        agent,
        headers: { "Content-Type": "application/json", "Content-Length": Buffer.byteLength(body) },
      },
      (res) => {
        const chunks: Buffer[] = [];
        res.on("data", (chunk: Buffer) => chunks.push(chunk));
        res.on("end", () => {
          const payload = JSON.parse(Buffer.concat(chunks).toString()) as Reply;
          if ((res.statusCode ?? 0) !== 200) reject(new Error(payload.error ?? "request failed"));
          else resolve(payload.result);
        });
      },
    );
    req.on("error", reject);
    req.end(body);
  });
}

function assertEqual(actual: unknown, expected: unknown, label: string): void {
  if (JSON.stringify(actual) !== JSON.stringify(expected)) {
    throw new Error(`${label}: expected ${JSON.stringify(expected)} got ${JSON.stringify(actual)}`);
  }
}

async function correctness(): Promise<void> {
  assertEqual(await call("PING"), "PONG", "ping");
  assertEqual(await call("SET", "a", 1), "OK", "set");
  assertEqual(await call("GET", "a"), 1, "get");
  assertEqual(await call("INCR", "a"), 2, "incr");
  assertEqual(await call("MSET", "b", 2, "c", 3), "OK", "mset");
  assertEqual(await call("MGET", "b", "c"), [2, 3], "mget");
  assertEqual(await call("DEL", "b"), 1, "del");
  assertEqual(await call("EXISTS", "b", "c"), 1, "exists");
  assertEqual(await call("GET", "missing"), null, "missing");
}

function percentile(sorted: number[], fraction: number): number {
  return sorted[Math.floor(sorted.length * fraction)];
}

async function sequential(): Promise<Record<string, number>> {
  for (let index = 0; index < SEQ; index++) await call("SET", `k${index}`, index);
  const durations: number[] = [];
  const start = performance.now();
  for (let index = 0; index < SEQ; index++) {
    const tick = performance.now();
    const value = await call("GET", `k${index}`);
    durations.push(performance.now() - tick);
    if (value !== index) throw new Error("read mismatch");
  }
  const elapsed = (performance.now() - start) / 1000;
  durations.sort((left, right) => left - right);
  const mean = durations.reduce((sum, value) => sum + value, 0) / durations.length;
  return {
    seq_ops_per_s: SEQ / elapsed,
    seq_mean_ms: mean,
    seq_p50_ms: percentile(durations, 0.5),
    seq_p99_ms: percentile(durations, 0.99),
  };
}

async function concurrent(): Promise<Record<string, number>> {
  const total = WORKERS * PER_WORKER;
  const start = performance.now();
  const workers = Array.from({ length: WORKERS }, async () => {
    for (let index = 0; index < PER_WORKER; index++) await call("GET", `k${index}`);
  });
  await Promise.all(workers);
  const elapsed = (performance.now() - start) / 1000;
  return { conc_ops_per_s: total / elapsed };
}

const result: Record<string, unknown> = { language: "TypeScript" };

await correctness();
for (let index = 0; index < 200; index++) await call("SET", `k${index}`, index);
Object.assign(result, await sequential(), await concurrent());
mkdirSync("bench/results", { recursive: true });
writeFileSync("bench/results/typescript.json", JSON.stringify(result));
await correctness();
agent.destroy();
console.log(JSON.stringify(result));
