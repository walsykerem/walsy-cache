const NAME = "deno";
const PATH = "/k/lang-deno";
const url = (path) => `http://${globalThis.Deno?.env?.get("WALSY_ADDR") ?? globalThis.process?.env?.WALSY_ADDR ?? "127.0.0.1:8123"}${path}`;

export async function check() {
  const put = await fetch(url(PATH), {
    method: "PUT",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ value: NAME }),
  });
  if (Math.floor(put.status / 100) !== 2) throw new Error(`put failed: ${put.status}`);

  const got = await fetch(url(PATH));
  if (got.status !== 200) throw new Error(`get failed: ${got.status}`);
  const etag = got.headers.get("etag");
  if (!etag) throw new Error("missing etag");

  const cond = await fetch(url(PATH), { headers: { "If-None-Match": etag } });
  if (cond.status !== 304) throw new Error(`conditional get failed: ${cond.status}`);
}

if (import.meta.main) {
  check()
    .then(() => console.log(`${NAME} ok`))
    .catch((error) => {
      console.error(error);
      if (globalThis.Deno) Deno.exit(1);
      else process.exit(1);
    });
}
