const NAME = "cloudflare_workers";
const PATH = "/k/lang-cloudflare-workers";
const url = (env) => `http://${env?.WALSY_ADDR ?? globalThis.process?.env?.WALSY_ADDR ?? "127.0.0.1:8123"}${PATH}`;

export async function check(env) {
  const put = await fetch(url(env), {
    method: "PUT",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ value: NAME }),
  });
  if (Math.floor(put.status / 100) !== 2) throw new Error(`put failed: ${put.status}`);

  const got = await fetch(url(env));
  if (got.status !== 200) throw new Error(`get failed: ${got.status}`);
  const etag = got.headers.get("etag");
  if (!etag) throw new Error("missing etag");

  const cond = await fetch(url(env), { headers: { "If-None-Match": etag } });
  if (cond.status !== 304) throw new Error(`conditional get failed: ${cond.status}`);
}

export default {
  async fetch(request, env, ctx) {
    try {
      await check(env);
      console.log(`${NAME} ok`);
      return new Response(`${NAME} ok\n`, { status: 200 });
    } catch (error) {
      return new Response(String(error), { status: 500 });
    }
  },
};
