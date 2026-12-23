import fs from "node:fs";
import net from "node:net";
import path from "node:path";
import process from "node:process";
import test from "node:test";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { fileURLToPath } from "node:url";

import { buildEnv, installFakeCodex } from "./fake-codex-fixture.mjs";
import { initGitRepo, makeTempDir, run } from "./helpers.mjs";
import { parseBrokerEndpoint } from "../plugins/codex/scripts/lib/broker-endpoint.mjs";
import {
  ensureBrokerSession,
  loadBrokerSession,
  saveBrokerSession,
  sendBrokerShutdown
} from "../plugins/codex/scripts/lib/broker-lifecycle.mjs";
import { terminateProcessTree } from "../plugins/codex/scripts/lib/process.mjs";

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const COMPANION = path.join(ROOT, "plugins", "codex", "scripts", "codex-companion.mjs");

function setUp(behavior, { files = 1 } = {}) {
  const binDir = makeTempDir();
  installFakeCodex(binDir, behavior);
  const cwd = makeTempDir();
  initGitRepo(cwd);
  fs.writeFileSync(path.join(cwd, "a.txt"), "one\n");
  run("git", ["add", "."], { cwd });
  run("git", ["commit", "-m", "init"], { cwd });
  // The adversarial prompt holds the diff of up to two files. With more, Codex has to read it.
  for (let index = 0; index < files; index += 1) {
    fs.writeFileSync(path.join(cwd, ["a.txt", "b.txt", "c.txt"][index]), "two\n");
  }
  const readState = () => {
    try {
      return JSON.parse(fs.readFileSync(path.join(binDir, "fake-codex-state.json"), "utf8"));
    } catch {
      return {}; // The fake is writing it.
    }
  };
  return { cwd, env: buildEnv(binDir), readState };
}

async function waitFor(predicate, timeoutMs = 20000) {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    if (await predicate()) {
      return true;
    }
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  return false;
}

async function shutDown(cwd) {
  const session = loadBrokerSession(cwd);
  if (session) {
    await sendBrokerShutdown(session.endpoint);
  }
}

// Speaks to the broker directly, so a test can hold a turn open or leave at an exact moment.
function connect(endpoint) {
  const socket = net.createConnection({ path: parseBrokerEndpoint(endpoint).path });
  const waiting = new Map();
  let buffer = "";
  let nextId = 1;
  socket.setEncoding("utf8");
  socket.on("data", (chunk) => {
    buffer += chunk;
    const lines = buffer.split("\n");
    buffer = lines.pop();
    for (const line of lines.filter(Boolean)) {
      const message = JSON.parse(line);
      waiting.get(message.id)?.(message);
    }
  });
  const send = (method, params) => {
    const id = nextId++;
    const reply = new Promise((resolve) => waiting.set(id, resolve));
    socket.write(`${JSON.stringify({ id, method, params })}\n`);
    return reply;
  };
  return { socket, send };
}

for (const command of ["review", "adversarial-review"]) {
  test(`${command} fails when Codex could not run any command`, async () => {
    const { cwd, env } = setUp("commands-blocked", { files: 3 });
    try {
      const result = run(process.execPath, [COMPANION, command], { cwd, env });
      assert.equal(result.status, 1, result.stderr);
      assert.match(result.stdout, /^Review blocked:/);
      assert.match(result.stdout, /Reason: sandbox setup failed/);

      const json = run(process.execPath, [COMPANION, "status", "--all", "--json"], { cwd, env });
      assert.match(json.stdout, /"status": "failed"/);
      const stored = run(process.execPath, [COMPANION, "result"], { cwd, env });
      assert.match(stored.stdout, /^Review blocked:/);
    } finally {
      await shutDown(cwd);
    }
  });

  test(`${command} succeeds when a command ran, even with a nonzero exit code`, async () => {
    const { cwd, env } = setUp("commands-mixed");
    try {
      const result = run(process.execPath, [COMPANION, command], { cwd, env });
      assert.equal(result.status, 0, result.stderr);
      assert.doesNotMatch(result.stdout, /Review blocked/);
    } finally {
      await shutDown(cwd);
    }
  });

  test(`killing a running ${command} interrupts its turn`, async () => {
    const { cwd, env, readState } = setUp("interruptible-slow-task");
    const session = await ensureBrokerSession(cwd, { env });
    assert.ok(session);
    try {
      const child = spawn(process.execPath, [COMPANION, command], {
        cwd,
        env,
        stdio: ["ignore", "ignore", "pipe"],
        detached: process.platform !== "win32"
      });
      let progress = "";
      child.stderr.on("data", (chunk) => (progress += chunk));
      const threadId = await waitFor(() => /Thread ready/.test(progress) && readState().nextTurnId > 1);
      assert.ok(threadId, progress);

      assert.equal(terminateProcessTree(child.pid).delivered, true);

      // The slow turn finishes by itself after 5 s, so this has to come from the broker.
      assert.equal(await waitFor(() => /^turn_1(_running)?$/.test(readState().lastInterrupt?.turnId), 4500), true);
    } finally {
      await shutDown(cwd);
    }
  });
}

test("a blocked adversarial review still counts when its prompt held the diff", async () => {
  const { cwd, env } = setUp("commands-blocked");
  try {
    const result = run(process.execPath, [COMPANION, "adversarial-review"], { cwd, env });
    assert.equal(result.status, 0, result.stderr);
    assert.match(result.stdout, /^Limited review:/);

    const json = run(process.execPath, [COMPANION, "adversarial-review", "--json"], { cwd, env });
    assert.equal(JSON.parse(json.stdout).limitedReason, "sandbox setup failed");
  } finally {
    await shutDown(cwd);
  }
});

test("a blocked adversarial review fails when the prompt left out a large new file", async () => {
  const { cwd, env } = setUp("commands-blocked", { files: 0 });
  fs.writeFileSync(path.join(cwd, "big.js"), "// line\n".repeat(4000));
  try {
    const result = run(process.execPath, [COMPANION, "adversarial-review"], { cwd, env });
    assert.equal(result.status, 1, result.stderr);
    assert.match(result.stdout, /^Review blocked:/);
  } finally {
    await shutDown(cwd);
  }
});

test("a client that resumes an abandoned thread keeps its turn", async () => {
  const { cwd, env, readState } = setUp("interruptible-slow-task");
  const session = await ensureBrokerSession(cwd, { env });
  const first = connect(session.endpoint);
  const second = connect(session.endpoint);
  try {
    const { result } = await first.send("thread/start", { cwd });
    await first.send("review/start", { threadId: result.thread.id, target: { type: "uncommittedChanges" } });
    first.socket.destroy();
    await new Promise((resolve) => setTimeout(resolve, 300));
    const reply = await second.send("turn/start", { threadId: result.thread.id, input: [{ type: "text", text: "hi" }] });
    assert.ok(reply.result, JSON.stringify(reply));

    await new Promise((resolve) => setTimeout(resolve, 3500));
    assert.equal(readState().lastInterrupt, null);
  } finally {
    second.socket.destroy();
    await shutDown(cwd);
  }
});

for (const [moment, behavior] of [
  ["before review/start replies", "interruptible-late-reply"],
  ["well before Codex announces the running turn", "interruptible-late-start"]
]) test(`a client that leaves ${moment} has its turn interrupted`, async () => {
  const { cwd, env, readState } = setUp(behavior);
  const session = await ensureBrokerSession(cwd, { env });
  try {
    const client = connect(session.endpoint);
    const { result } = await client.send("thread/start", { cwd });
    client.send("review/start", { threadId: result.thread.id, target: { type: "uncommittedChanges" } });
    await waitFor(() => readState().nextTurnId > 1);
    client.socket.destroy();

    assert.equal(await waitFor(() => readState().lastInterrupt?.turnId === "turn_1_running", 8000), true);
  } finally {
    await shutDown(cwd);
  }
});

test("a broker shut down while a turn waits to be interrupted cleans up", async () => {
  const { cwd, env } = setUp("interruptible-slow-task");
  const session = await ensureBrokerSession(cwd, { env });
  const client = connect(session.endpoint);
  const { result } = await client.send("thread/start", { cwd });
  await client.send("review/start", { threadId: result.thread.id, target: { type: "uncommittedChanges" } });
  client.socket.destroy();
  await new Promise((resolve) => setTimeout(resolve, 200));

  assert.equal(await sendBrokerShutdown(session.endpoint), "acknowledged");
  assert.equal(await waitFor(() => !fs.existsSync(session.sessionDir)), true);
  assert.equal(loadBrokerSession(cwd), null);
});

test("setup reports the login while the shared broker is busy", async () => {
  const { cwd, env } = setUp("interruptible-slow-task");
  const session = await ensureBrokerSession(cwd, { env });
  const client = connect(session.endpoint);
  try {
    const { result } = await client.send("thread/start", { cwd });
    await client.send("review/start", { threadId: result.thread.id, target: { type: "uncommittedChanges" } });

    const setup = run(process.execPath, [COMPANION, "setup", "--json"], { cwd, env });
    assert.equal(JSON.parse(setup.stdout).auth.loggedIn, true, setup.stdout);
  } finally {
    client.socket.destroy();
    await shutDown(cwd);
  }
});

test("setup reports the login when the recorded broker is gone", () => {
  const { cwd, env } = setUp("review-ok");
  const endpoint = process.platform === "win32" ? "pipe:\\\\.\\pipe\\codex-test-gone" : `unix:${path.join(cwd, "gone.sock")}`;
  saveBrokerSession(cwd, { endpoint });

  const setup = run(process.execPath, [COMPANION, "setup", "--json"], { cwd, env });
  assert.equal(JSON.parse(setup.stdout).auth.loggedIn, true, setup.stdout);
});

test("a client that leaves after its turn completes causes no interrupt", async () => {
  const { cwd, env, readState } = setUp("review-ok");
  const session = await ensureBrokerSession(cwd, { env });
  try {
    const client = connect(session.endpoint);
    const { result } = await client.send("thread/start", { cwd });
    await client.send("turn/start", { threadId: result.thread.id, input: [{ type: "text", text: "hi" }] });
    client.socket.destroy();

    await new Promise((resolve) => setTimeout(resolve, 3000));
    assert.equal(readState().lastInterrupt, null);
  } finally {
    await shutDown(cwd);
  }
});
