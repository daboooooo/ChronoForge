/* REST/SSE 封装（POST 头部约定见 ui/DESIGN.md §9.2：application/json + X-CF-UI） */
async function get(path) {
  const resp = await fetch(path, { headers: { "X-CF-UI": "1" } });
  if (!resp.ok) {
    let detail = "";
    try { detail = (await resp.json()).error ?? ""; } catch { /* 忽略非 JSON 错误体 */ }
    throw new Error(`GET ${path} → ${resp.status} ${detail}`);
  }
  return resp.json();
}

async function post(path, body = {}) {
  const resp = await fetch(path, {
    method: "POST",
    headers: { "Content-Type": "application/json", "X-CF-UI": "1" },
    body: JSON.stringify(body),
  });
  const data = await resp.json().catch(() => ({}));
  if (!resp.ok) {
    const detail = data.detail ?? data.error ?? "";
    const err = new Error(`POST ${path} → ${resp.status} ${detail}`);
    err.status = resp.status;
    throw err;
  }
  return data;
}

export const api = { get, post };
