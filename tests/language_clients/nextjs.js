const NAME = "nextjs";
const PATH = "/k/lang-nextjs";
const url = (path) => `http://${process.env.WALSY_ADDR || "127.0.0.1:8123"}${path}`;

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

export default async function handler(req, res) {
  try {
    await check();
    console.log(`${NAME} ok`);
    res.status(200).json({ ok: true });
  } catch (error) {
    res.status(500).json({ error: String(error) });
  }
}

if (import.meta.main) {
  check()
    .then(() => console.log(`${NAME} ok`))
    .catch((error) => { console.error(error); process.exit(1); });
}
