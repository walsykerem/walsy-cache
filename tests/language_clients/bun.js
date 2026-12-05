const NAME = "bun";
const PATH = "/k/lang-bun";
const url = (path) => `http://${process.env.WALSY_ADDR || "127.0.0.1:8123"}${path}`;

async function check() {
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

module.exports = { check };

if (require.main === module) {
  check()
    .then(() => console.log(`${NAME} ok`))
    .catch((error) => { console.error(error); process.exit(1); });
}
