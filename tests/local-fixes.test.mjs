import fs from "node:fs";
import path from "node:path";
import process from "node:process";
import test from "node:test";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { fileURLToPath } from "node:url";

import { buildEnv, installFakeCodex } from "./fake-codex-fixture.mjs";
import { makeTempDir, run, writeExecutable } from "./helpers.mjs";
import {
  ensureBrokerSession,
  loadBrokerSession,
  saveBrokerSession,
  sendBrokerShutdown
} from "../plugins/codex/scripts/lib/broker-lifecycle.mjs";
import { terminateProcessTree } from "../plugins/codex/scripts/lib/process.mjs";

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const SESSION_HOOK = path.join(ROOT, "plugins", "codex", "scripts", "session-lifecycle-hook.mjs");

function isAlive(pid) {
  try {
    process.kill(pid, 0);
    return true;
  } catch {
    return false;
  }
}

async function waitFor(predicate, timeoutMs = 20000) {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    if (predicate()) {
      return true;
    }
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  return false;
}

function brokerEnv(idleMs) {
  const binDir = makeTempDir();
  installFakeCodex(binDir);
  return { ...buildEnv(binDir), CODEX_COMPANION_BROKER_IDLE_MS: String(idleMs) };
}

test("repeated session starts do not grow the env file and keep other lines", () => {
  const envFile = path.join(makeTempDir(), "env.sh");
  fs.writeFileSync(envFile, "export OTHER=1", "utf8");
  const start = (sessionId) =>
    run(process.execPath, [SESSION_HOOK, "SessionStart"], {
      env: { ...process.env, CLAUDE_ENV_FILE: envFile, CLAUDE_PLUGIN_DATA: "" },
      input: JSON.stringify({ session_id: sessionId })
    });
  const lines = () => fs.readFileSync(envFile, "utf8").trim().split("\n");

  start("a");
  start("a");
  start("a");
  assert.deepEqual(lines(), ["export OTHER=1", "export CODEX_COMPANION_SESSION_ID='a'"]);

  // Going back to an earlier value must still win when the file is sourced.
  start("b");
  start("a");
  assert.equal(lines().length, 4);
  assert.equal(lines().at(-1), "export CODEX_COMPANION_SESSION_ID='a'");
});

test("terminateProcessTree kills a real process when SHELL is bash", async () => {
  const child = spawn(process.execPath, ["-e", "setInterval(() => {}, 1000)"], {
    stdio: "ignore",
    detached: process.platform !== "win32"
  });
  const previous = process.env.SHELL;
  if (process.platform === "win32") {
    process.env.SHELL = "C:\\Program Files\\Git\\bin\\bash.exe";
  }
  try {
    assert.equal(terminateProcessTree(child.pid).delivered, true);
    assert.equal(await waitFor(() => !isAlive(child.pid)), true);
  } finally {
    if (previous === undefined) delete process.env.SHELL;
    else process.env.SHELL = previous;
  }
});

test("a broker that misses the start deadline is killed", async () => {
  const dir = makeTempDir();
  const script = path.join(dir, "never-listens.mjs");
  const pidOut = path.join(dir, "pid");
  writeExecutable(
    script,
    `import fs from "node:fs"; fs.writeFileSync(${JSON.stringify(pidOut)}, String(process.pid)); setInterval(() => {}, 1000);`
  );

  assert.equal(await ensureBrokerSession(dir, { scriptPath: script, timeoutMs: 2000 }), null);

  const pid = Number(fs.readFileSync(pidOut, "utf8"));
  assert.equal(await waitFor(() => !isAlive(pid)), true);
});

test("a broker that exits during startup is not waited for", async () => {
  const dir = makeTempDir();
  const script = path.join(dir, "exits.mjs");
  writeExecutable(script, "process.exit(1);");
  const started = Date.now();

  assert.equal(await ensureBrokerSession(dir, { scriptPath: script }), null);
  assert.ok(Date.now() - started < 8000);
});

test("an idle broker exits and removes its session files", async () => {
  const cwd = makeTempDir();
  const session = await ensureBrokerSession(cwd, { env: brokerEnv(1500) });
  assert.ok(session);

  assert.equal(await waitFor(() => !isAlive(session.pid)), true);
  assert.equal(loadBrokerSession(cwd), null);
  assert.equal(fs.existsSync(session.sessionDir), false);
});

test("an exiting broker keeps a newer broker's record", async () => {
  const cwd = makeTempDir();
  const session = await ensureBrokerSession(cwd, { env: brokerEnv(1500) });
  const newer = { endpoint: "pipe:someone-else" };
  saveBrokerSession(cwd, newer);

  assert.equal(await waitFor(() => !isAlive(session.pid)), true);
  assert.deepEqual(loadBrokerSession(cwd), newer);
});

test("broker shutdown reports acknowledged, then unreachable", async () => {
  const cwd = makeTempDir();
  const session = await ensureBrokerSession(cwd, { env: brokerEnv(60000) });

  assert.equal(await sendBrokerShutdown(session.endpoint), "acknowledged");
  assert.equal(await waitFor(() => !isAlive(session.pid)), true);
  assert.equal(await sendBrokerShutdown(session.endpoint), "unreachable");
});

test("a broker whose app-server dies exits", { skip: process.platform !== "win32" }, async () => {
  const cwd = makeTempDir();
  const session = await ensureBrokerSession(cwd, { env: brokerEnv(60000) });
  const children = run("powershell.exe", [
    "-NoProfile",
    "-Command",
    `(Get-CimInstance Win32_Process -Filter 'ParentProcessId=${session.pid}' | Where-Object Name -ne 'conhost.exe').ProcessId`
  ], { shell: false });
  const pids = children.stdout.split(/\s+/).filter(Boolean).map(Number);
  assert.ok(pids.length > 0);

  for (const pid of pids) {
    terminateProcessTree(pid);
  }

  assert.equal(await waitFor(() => !isAlive(session.pid)), true);
});

test("a broker whose app-server is still reporting work does not idle out", async () => {
  const cwd = makeTempDir();
  const env = brokerEnv(1500);
  const binDir = env.PATH.split(path.delimiter)[0];
  fs.appendFileSync(
    path.join(binDir, "codex"),
    `\nif (process.argv.includes("app-server")) setInterval(() => process.stdout.write('{"method":"test/progress","params":{}}\\n'), 300);\n`
  );
  const session = await ensureBrokerSession(cwd, { env });
  assert.ok(session);

  try {
    await new Promise((resolve) => setTimeout(resolve, 5000));
    assert.equal(isAlive(session.pid), true);
  } finally {
    await sendBrokerShutdown(session.endpoint);
  }
});
