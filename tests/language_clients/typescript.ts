import http from "http";

interface Result {
  status: number;
  headers: http.IncomingHttpHeaders;
  body: string;
}

function endpoint(): string {
  return process.env.WALSY_ADDR || "127.0.0.1:8123";
}

function send(method: string, path: string, headers?: http.OutgoingHttpHeaders, body?: string): Promise<Result> {
  return new Promise((resolve, reject) => {
    const req = http.request(
      new URL("http://" + endpoint() + path),
      { method: method, headers: headers || {} },
      (res) => {
        let data = "";
        res.on("data", (chunk) => { data += chunk; });
        res.on("end", () => resolve({ status: res.statusCode || 0, headers: res.headers, body: data }));
      }
    );
    req.on("error", reject);
    if (body) req.write(body);
    req.end();
  });
}

(async (): Promise<void> => {
  const path = "/k/lang-typescript";
  const put = await send("PUT", path, { "Content-Type": "application/json" }, JSON.stringify({ value: "typescript" }));
  if (Math.floor(put.status / 100) !== 2) throw new Error("put failed: " + put.status);

  const got = await send("GET", path);
  if (got.status !== 200) throw new Error("get failed: " + got.status);
  const etag = got.headers.etag;
  if (!etag) throw new Error("missing etag");

  const cond = await send("GET", path, { "If-None-Match": etag });
  if (cond.status !== 304) throw new Error("conditional get failed: " + cond.status);

  console.log("typescript ok");
})().catch((error: unknown) => {
  console.error(error);
  process.exit(1);
});
