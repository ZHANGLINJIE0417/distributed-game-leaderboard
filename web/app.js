"use strict";

const byId = id => document.getElementById(id);
const labModes = [byId("mode1"), byId("mode2")];
const timeline = [...byId("timeline").children];
const replicaTemplate = byId("replica-template");
const gameNodeButtons = [...byId("game-nodes").querySelectorAll("button")];
const gameState = {actions: [], selected: "R1", result: null, busy: false};
const labState = {quorum: 1, snapshot: null, busy: false, results: new Map()};
const stageTitles = ["运行前预测", "网络分区已注入", "链路恢复，补齐积分", "新增 10 分已确认", "R1 已丢盘", "三台榜单已恢复"];
const stepActions = ["注入网络分区", "恢复网络", "再写入 +10 分", "让 R1 丢盘", "重建 R1 并恢复", "重新开始"];

function node(tag, label, className) {
  const result = document.createElement(tag);
  result.textContent = label;
  if (className) result.className = className;
  return result;
}

async function post(route, payload) {
  let response;
  try {
    response = await fetch(route, {
      method: "POST",
      headers: {"Content-Type": "application/json"},
      body: JSON.stringify(payload)
    });
  } catch {
    throw new Error("无法连接本地模拟器。请检查启动窗口是否还在运行。");
  }
  const result = await response.json();
  if (!response.ok) throw new Error(result.error || "实验运行失败。");
  return result;
}

function showPanel(game) {
  if (!game && !labState.snapshot && !labState.busy) loadLab(1, 0);
  if (game && !gameState.result && !gameState.busy) loadGame([]);
  byId("game-panel").hidden = !game;
  byId("lab-panel").hidden = game;
  byId("show-game").setAttribute("aria-pressed", String(game));
  byId("show-lab").setAttribute("aria-pressed", String(!game));
}
byId("show-game").addEventListener("click", () => showPanel(true));
byId("show-lab").addEventListener("click", () => showPanel(false));

function setGameButtons() {
  const state = gameState;
  byId("submit-score").disabled = state.busy || !state.result || state.actions.length >= 60;
  byId("sync").disabled = state.busy || !state.result || state.result.synced || state.actions.length >= 60;
  byId("reset-game").disabled = state.busy;
}

function renderGame() {
  const result = gameState.result;
  if (!result) return;
  const board = result.replicas.find(replica => replica.name === gameState.selected);
  const body = byId("players");
  body.replaceChildren(...board.ranking.map(([player, score], index) => {
    const row = document.createElement("tr");
    row.append(node("td", String(index + 1).padStart(2, "0")), node("td", player), node("td", String(score)));
    return row;
  }));
  byId("leaders").replaceChildren(...result.replicas.map(replica => {
    const [player, score] = replica.ranking[0];
    const row = node("div", "", "leader-row");
    row.append(node("span", replica.name), node("span", player), node("b", score + " 分"));
    return row;
  }));
  const badge = byId("game-network");
  badge.textContent = result.synced ? "三台榜单一致" : "副本待追平";
  badge.dataset.state = result.synced ? "normal" : "split";
  byId("game-time").textContent = result.ms;
  for (const button of gameNodeButtons) {
    button.setAttribute("aria-pressed", String(button.dataset.node === gameState.selected));
  }
}

async function loadGame(actions, update, selected) {
  if (gameState.busy) return;
  gameState.busy = true;
  setGameButtons();
  const message = byId("game-message");
  message.dataset.error = "false";
  try {
    gameState.result = await post("/api/board", {actions});
    gameState.actions = actions;
    if (selected) gameState.selected = selected;
    renderGame();
    message.textContent = actions.length === 60
      ? "已达到本轮 60 步。可重置榜单再演示。"
      : update || "初始榜单已同步，可以给玩家加分。";
  } catch (error) {
    message.textContent = error.message;
    message.dataset.error = "true";
  } finally {
    gameState.busy = false;
    setGameButtons();
  }
}
for (const button of gameNodeButtons) {
  button.addEventListener("click", () => {
    gameState.selected = button.dataset.node;
    renderGame();
  });
}
byId("score-form").addEventListener("submit", event => {
  event.preventDefault();
  const player = byId("player").value;
  const points = byId("points").valueAsNumber;
  const ingress = byId("ingress").value;
  const next = {kind: "score", player, points, ingress};
  loadGame([...gameState.actions, next], ingress + " 已落盘，" + player + " +" + points + " 分。其他副本随后补齐。", ingress);
});
byId("sync").addEventListener("click", () =>
  loadGame([...gameState.actions, {kind: "sync"}], "三台副本已经补齐同一批积分事件。"));
byId("reset-game").addEventListener("click", () => loadGame([], null, "R1"));

function stageDetail(snapshot) {
  const {quorum, step, trace, replicas} = snapshot;
  const event = (type, request, name) => trace.find(row =>
    row.event === type && row.request === request && (!name || row.node === name));
  const stored = name => replicas.find(replica => replica.name === name).ranking?.[0]?.[1];
  switch (step) {
    case 0:
      return quorum === 1
        ? "预测：孤立 R1 可以自己确认。唯一保存新积分的副本若丢盘，这笔分会丢失。"
        : "预测：孤立 R1 等不到第二份确认，会超时。已获两份确认的积分可从存活副本恢复。";
    case 1: {
      const west = event("response_received", "west", "R1")?.status ||
        (event("client_timeout", "west", "R1") ? "TIMEOUT" : "—");
      const east = event("response_received", "east", "R2")?.status;
      const right = event("response_received", "top", "R2").ranking[0][1];
      return "R1 写入 " + west + "，R2 写入 " + east + "。右区合并读到 " + right + " 分。";
    }
    case 2:
      return "网络恢复，R1 和 R2/R3 交换缺失的事件，三台现在都读到 " + stored("R1") + " 分。";
    case 3: {
      const voters = event("write_quorum_met", "disk-loss-write").replicas.join("、");
      return "客户端收到 OK。入口确认集合为 " + voters + "。下一步让 R1 丢盘。";
    }
    case 4:
      return "R1 下线，R2、R3 仍能合并读到 " + stored("R2") + " 分。接下来重建 R1。";
    default:
      return "R1 重建完成。三台榜单均为 " + stored("R1") + " 分，模拟器断言通过。";
  }
}

function setLabButtons() {
  byId("advance").disabled = labState.busy || !labState.snapshot;
  byId("restart").disabled = labState.busy;
  byId("inspect").disabled = labState.busy || !labState.snapshot;
  for (const button of labModes) button.disabled = labState.busy;
}

function renderReplicas(snapshot) {
  const split = snapshot.step === 1 || snapshot.step === 4;
  byId("replicas").replaceChildren(...snapshot.replicas.map(replica => {
    const content = replicaTemplate.content.cloneNode(true);
    const card = content.querySelector(".replica");
    const label = content.querySelector(".node-state");
    const ranking = content.querySelector(".ranking");
    content.querySelector("h3").textContent = replica.name;
    if (!replica.alive) {
      card.dataset.state = "down";
      label.textContent = "丢盘下线";
      ranking.append(node("p", "本地榜单不可读", "empty"));
    } else {
      const isolated = split && replica.name === "R1";
      card.dataset.state = isolated ? "isolated" : "up";
      label.textContent = isolated ? "隔离区" : split ? "右区在线" : "在线";
      if (replica.ranking.length) {
        const [player, score] = replica.ranking[0];
        const row = node("div", "", "rank");
        const points = node("b", String(score), "score");
        points.append(node("span", "分", "unit"));
        row.append(node("span", "01", "position"), node("span", player, "player"), points);
        ranking.append(row);
      } else {
        ranking.append(node("p", "暂无积分", "empty"));
      }
    }
    return content;
  }));
  const network = byId("connection");
  network.dataset.state = split ? "split" : "normal";
  network.textContent = split ? "R1 与 R2/R3 隔离" : "链路连通";
}

const evidenceByStep = [
  [],
  [
    [row => row.request === "west" && ["client_timeout", "response_received"].includes(row.event), row => "R1 写入 " + (row.status || "TIMEOUT")],
    [row => row.event === "read_quorum_met" && row.node === "R2", row => "R2 读确认来自 " + row.replicas.join("、")],
    [row => row.event === "response_received" && row.request === "top" && row.node === "R2", row => "右区返回 " + row.ranking[0][1] + " 分"]
  ],
  [
    [row => row.event === "heal", () => "恢复双向链路"],
    [row => row.event === "response_received" && row.request === "top" && row.node === "R1", row => "R1 读到 " + row.ranking[0][1] + " 分"]
  ],
  [
    [row => row.request === "disk-loss-write" && row.event === "write_quorum_met", row => "收到 " + row.replicas.join("、") + " 的落盘确认"],
    [row => row.request === "disk-loss-write" && row.event === "response_received", row => "客户端收到 " + row.status]
  ],
  [
    [row => row.event === "disk_loss", row => row.node + " 丢盘"],
    [row => row.event === "response_received" && row.node === "R2" && row.request === "top", row => "R2 读到 " + row.ranking[0][1] + " 分"]
  ],
  [
    [row => row.event === "start" && row.node === "R1", () => "R1 用空库重启"],
    [row => row.event === "response_received" && row.request === "top" && row.node === "R1", row => "R1 读到 " + row.ranking[0][1] + " 分"],
    [row => row.event === "response_received" && row.request === "top" && row.node === "R3", row => "R3 读到相同的 " + row.ranking[0][1] + " 分"]
  ],
];

function renderEvidence(snapshot) {
  const rows = evidenceByStep[snapshot.step].map(([matches, label]) => {
    const row = [...snapshot.trace].reverse().find(matches);
    if (!row) return null;
    const item = document.createElement("li");
    item.append(node("span", "seq " + row.seq, "seq"), node("span", label(row)));
    return item;
  }).filter(Boolean);
  byId("events").replaceChildren(...(rows.length ? rows : [node("li", "执行第一步后，这里会显示对应的日志编号。", "empty")]));
}

function renderLab(snapshot) {
  byId("stage-name").textContent = stageTitles[snapshot.step];
  byId("stage-detail").textContent = stageDetail(snapshot);
  byId("advance").textContent = stepActions[snapshot.step];
  byId("sim-time").textContent = snapshot.ms;
  for (const [i, item] of timeline.entries()) {
    if (i === snapshot.step) item.setAttribute("aria-current", "step");
    else item.removeAttribute("aria-current");
    item.dataset.complete = String(i < snapshot.step);
  }
  labModes.forEach((button, index) => button.setAttribute("aria-pressed", String(index + 1 === snapshot.quorum)));
  renderReplicas(snapshot);
  renderEvidence(snapshot);
  if (snapshot.step === 5) {
    labState.results.set(snapshot.quorum, snapshot.replicas[0].ranking[0][1]);
  }
  for (const i of [1, 2]) {
    byId("result" + i).textContent = labState.results.has(i) ? labState.results.get(i) + " 分" : "—";
  }
  byId("comparison").textContent = labState.results.size === 2
    ? "同样丢失 R1 的磁盘，写 2 多保住一份确认，丢盘后仍能找回那 10 分。"
    : "完成两组实验后，在这里对照最终积分。";
}

async function loadLab(quorum, step) {
  if (labState.busy) return;
  labState.busy = true;
  setLabButtons();
  byId("run-error").hidden = true;
  try {
    const result = await post("/api/experiment", {quorum, step});
    labState.snapshot = result;
    labState.quorum = quorum;
    renderLab(result);
  } catch (error) {
    byId("run-error").textContent = error.message;
    byId("run-error").hidden = false;
  } finally {
    labState.busy = false;
    setLabButtons();
  }
}
labModes.forEach((button, index) => button.addEventListener("click", () => loadLab(index + 1, 0)));
byId("restart").addEventListener("click", () => loadLab(labState.quorum, 0));
byId("advance").addEventListener("click", () => {
  const step = labState.snapshot.step;
  loadLab(labState.quorum, step === 5 ? 0 : step + 1);
});

const jsonl = trace => trace.map(row => JSON.stringify(row)).join("\n") + "\n";
byId("inspect").addEventListener("click", () => {
  const snapshot = labState.snapshot;
  byId("trace-info").textContent = "写 " + snapshot.quorum + " · " + snapshot.trace.length + " 条事件";
  byId("raw-trace").textContent = jsonl(snapshot.trace);
  byId("trace-dialog").showModal();
});
byId("close-trace").addEventListener("click", () => byId("trace-dialog").close());
byId("download").addEventListener("click", () => {
  const snapshot = labState.snapshot;
  const url = URL.createObjectURL(new Blob([jsonl(snapshot.trace)], {type: "application/x-ndjson"}));
  const link = document.createElement("a");
  link.href = url;
  link.download = "quorum-w" + snapshot.quorum + ".jsonl";
  link.click();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
});

loadGame([]);
