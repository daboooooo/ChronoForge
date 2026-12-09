/* P6 可视化站点入口（M4）：iframe 嵌入 /viz/ + 刷新数据（viz_refresh 任务）+ 直达链接 */

import { api } from "../api.js?v=m4r2";
import { h } from "../components.js?v=m4r2";

export async function render(root) {
  const frame = h("iframe", { src: "/viz/", style: "height:calc(100vh - 160px)", title: "USD 流动性可视化站点" });
  const status = h("span", { class: "dim", text: "" });
  const reloadBtn = h("button", { class: "rf", text: "⟳ 重新载入", style: "display:none" });

  root.append(
    h("div", { class: "hd" }, [
      h("h1", { text: "viz · 可视化站点" }),
      status,
      h("span", { class: "sp" }),
      reloadBtn,
      h("a", { href: "/viz/", target: "_blank" }, ["新窗口打开 ↗"]),
      h("button", { class: "rf", text: "⟳ 刷新数据", onclick: () => refresh() }),
    ]),
    frame,
  );

  reloadBtn.addEventListener("click", () => {
    frame.src = frame.src; // 重新载入 iframe
    reloadBtn.style.display = "none";
  });

  async function refresh() {
    status.textContent = "触发 viz_refresh…";
    let runId;
    try {
      const res = await api.post("/api/tasks", { task_id: "viz_refresh" });
      runId = res.task_run_id;
    } catch (e) {
      status.textContent = `触发失败: ${e.message}`;
      return;
    }
    for (let i = 0; i < 60; i++) {
      await new Promise((r) => setTimeout(r, 3000));
      try {
        const d = await api.get(`/api/tasks/${runId}`);
        if (["success", "failed", "timeout", "cancelled", "interrupted"].includes(d.state)) {
          if (d.state === "success") {
            status.textContent = "✓ 数据已刷新";
            reloadBtn.style.display = "";
          } else {
            status.textContent = `任务 ${d.state}（exit ${d.exit_code ?? "—"}）`;
          }
          return;
        }
        status.textContent = `刷新中…（${i * 3}s）`;
      } catch { /* 轮询失败继续 */ }
    }
    status.textContent = "轮询超时，可到任务中心查看";
  }
}
