/* REST/SSE 封装（M1 仅 GET；POST 头部约定见 ui/DESIGN.md §9.2，M2 启用） */
async function get(path) {
  const resp = await fetch(path, { headers: { "X-CF-UI": "1" } });
  if (!resp.ok) {
    let detail = "";
    try { detail = (await resp.json()).error ?? ""; } catch { /* 忽略非 JSON 错误体 */ }
    throw new Error(`GET ${path} → ${resp.status} ${detail}`);
  }
  return resp.json();
}

export const api = { get };
