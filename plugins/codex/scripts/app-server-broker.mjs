#!/usr/bin/env node

import fs from "node:fs";
import net from "node:net";
import path from "node:path";
import process from "node:process";

import { parseArgs } from "./lib/args.mjs";
import { BROKER_BUSY_RPC_CODE, CodexAppServerClient } from "./lib/app-server.mjs";
import { parseBrokerEndpoint } from "./lib/broker-endpoint.mjs";
import { clearBrokerSession, loadBrokerSession, teardownBrokerSession } from "./lib/broker-lifecycle.mjs";
import { terminateProcessTree } from "./lib/process.mjs";

const STREAMING_METHODS = new Set(["turn/start", "review/start", "thread/compact/start"]);
const DEFAULT_IDLE_TIMEOUT_MS = 15 * 60 * 1000;
const SHUTDOWN_DEADLINE_MS = 5000;
const STARTUP_DEADLINE_MS = 60 * 1000;
// A client may leave as soon as it has the final answer, just before the turn completes.
const ABANDONED_TURN_GRACE_MS = 2000;

function buildStreamThreadIds(method, params, result) {
  const threadIds = new Set();
  if (params?.threadId) {
    threadIds.add(params.threadId);
  }
  if (method === "review/start" && result?.reviewThreadId) {
    threadIds.add(result.reviewThreadId);
  }
  return threadIds;
}

function buildStreamTurn(params, result) {
  return { threadId: result?.reviewThreadId ?? params?.threadId ?? null, turnId: result?.turn?.id ?? null };
}

function buildJsonRpcError(code, message, data) {
  return data === undefined ? { code, message } : { code, message, data };
}

function send(socket, message) {
  if (socket.destroyed) {
    return;
  }
  socket.write(`${JSON.stringify(message)}\n`);
}

function isInterruptRequest(message) {
  return message?.method === "turn/interrupt";
}

function writePidFile(pidFile) {
  if (!pidFile) {
    return;
  }
  fs.mkdirSync(path.dirname(pidFile), { recursive: true });
  fs.writeFileSync(pidFile, `${process.pid}\n`, "utf8");
}

async function main() {
  const [subcommand, ...argv] = process.argv.slice(2);
  if (subcommand !== "serve") {
    throw new Error("Usage: node scripts/app-server-broker.mjs serve --endpoint <value> [--cwd <path>] [--pid-file <path>]");
  }

  const { options } = parseArgs(argv, {
    valueOptions: ["cwd", "pid-file", "endpoint"]
  });

  if (!options.endpoint) {
    throw new Error("Missing required --endpoint.");
  }

  const cwd = options.cwd ? path.resolve(process.cwd(), options.cwd) : process.cwd();
  const endpoint = String(options.endpoint);
  const listenTarget = parseBrokerEndpoint(endpoint);
  const pidFile = options["pid-file"] ? path.resolve(options["pid-file"]) : null;
  writePidFile(pidFile);

  // The spawner kills a slow start, but it may itself be gone by then.
  const startupDeadline = setTimeout(() => terminateProcessTree(process.pid), STARTUP_DEADLINE_MS);
  const appClient = await CodexAppServerClient.connect(cwd, { disableBroker: true });
  clearTimeout(startupDeadline);
  let activeRequestSocket = null;
  let activeStreamSocket = null;
  let activeStreamThreadIds = null;
  let activeStreamTurn = null;
  // A native review runs under a different turn ID from the one review/start returns,
  // and Codex only interrupts the ID it announced in turn/started.
  const runningTurnIds = new Map();
  let turnsCompletedDuringRequest = new Set();
  // Turns whose client left, by thread, kept until they end or a new client takes the thread over.
  const abandonedTurns = new Map();
  const sockets = new Set();

  // The client was killed or timed out. Nobody is left to read the turn, so stop it.
  function abandonTurn({ threadId, turnId }) {
    if (!threadId || !turnId || shutdownPromise || activeStreamTurn?.threadId === threadId) {
      return;
    }
    const turn = { threadId, turnId, graceOver: false };
    turn.timer = setTimeout(() => {
      turn.graceOver = true;
      interruptAbandonedTurn(threadId);
    }, ABANDONED_TURN_GRACE_MS);
    abandonedTurns.set(threadId, turn);
  }

  function interruptAbandonedTurn(threadId) {
    const turn = abandonedTurns.get(threadId);
    if (!turn?.graceOver) {
      return;
    }
    // Codex refuses this if it has not announced the running turn yet. trackTurn then tries again.
    appClient
      .request("turn/interrupt", { threadId, turnId: runningTurnIds.get(threadId) ?? turn.turnId })
      .catch(() => {});
  }

  function forgetAbandonedTurn(threadId) {
    const turn = abandonedTurns.get(threadId) ?? null;
    clearTimeout(turn?.timer);
    abandonedTurns.delete(threadId);
    return turn;
  }

  function trackTurn(message) {
    const threadId = message.params?.threadId;
    if (message.method === "turn/started") {
      runningTurnIds.set(threadId, message.params.turn?.id);
      interruptAbandonedTurn(threadId);
    } else if (message.method === "turn/completed") {
      runningTurnIds.delete(threadId);
      turnsCompletedDuringRequest.add(message.params.turn?.id);
      forgetAbandonedTurn(threadId);
    }
  }

  function clearSocketOwnership(socket) {
    if (activeRequestSocket === socket) {
      activeRequestSocket = null;
    }
    if (activeStreamSocket === socket) {
      const turn = activeStreamTurn;
      activeStreamSocket = null;
      activeStreamThreadIds = null;
      activeStreamTurn = null;
      abandonTurn(turn);
    }
  }

  function routeNotification(message) {
    const target = activeRequestSocket ?? activeStreamSocket;
    if (!target) {
      return;
    }
    send(target, message);
    if (message.method === "turn/completed" && activeStreamSocket === target) {
      const threadId = message.params?.threadId ?? null;
      if (!threadId || !activeStreamThreadIds || activeStreamThreadIds.has(threadId)) {
        activeStreamSocket = null;
        activeStreamThreadIds = null;
        activeStreamTurn = null;
        if (activeRequestSocket === target) {
          activeRequestSocket = null;
        }
      }
    }
  }

  // SessionEnd never fires for a killed session or another workspace, so the broker
  // also exits on its own once nobody has been connected for a while.
  const idleTimeoutMs = Number(process.env.CODEX_COMPANION_BROKER_IDLE_MS) || DEFAULT_IDLE_TIMEOUT_MS;
  let idleTimer = null;
  let shutdownPromise = null;

  function armIdleTimer() {
    clearTimeout(idleTimer);
    if (sockets.size === 0 && !shutdownPromise) {
      idleTimer = setTimeout(async () => {
        await shutdown(server);
        process.exit(0);
      }, idleTimeoutMs);
    }
  }

  function removeOwnFiles() {
    if (loadBrokerSession(cwd)?.endpoint === endpoint) {
      clearBrokerSession(cwd);
    }
    // Only a session directory made by createBrokerSessionDir holds our log.
    const sessionDir = pidFile ? path.dirname(pidFile) : null;
    const ownsDir = sessionDir && path.basename(sessionDir).startsWith("cxc-");
    teardownBrokerSession({ endpoint, pidFile, logFile: ownsDir ? path.join(sessionDir, "broker.log") : null, sessionDir });
  }

  function shutdown(server) {
    shutdownPromise ??= (async () => {
      clearTimeout(idleTimer);
      // A closed app-server client throws on any further request.
      for (const threadId of [...abandonedTurns.keys()]) {
        forgetAbandonedTurn(threadId);
      }
      const deadline = setTimeout(() => {
        try {
          terminateProcessTree(appClient.proc?.pid ?? Number.NaN);
        } finally {
          process.exit(1);
        }
      }, SHUTDOWN_DEADLINE_MS);
      // Stop accepting first, so no client can connect to a broker that is exiting.
      const closed = new Promise((resolve) => server.close(resolve));
      for (const socket of sockets) {
        socket.end();
      }
      await appClient.close().catch(() => {});
      await closed;
      removeOwnFiles();
      clearTimeout(deadline);
    })();
    return shutdownPromise;
  }

  appClient.setNotificationHandler((message) => {
    // A turn can outlive the client that started it: a working app-server is not idle.
    armIdleTimer();
    trackTurn(message);
    routeNotification(message);
  });

  const server = net.createServer((socket) => {
    sockets.add(socket);
    clearTimeout(idleTimer);
    socket.setEncoding("utf8");
    let buffer = "";

    socket.on("data", async (chunk) => {
      buffer += chunk;
      let newlineIndex = buffer.indexOf("\n");
      while (newlineIndex !== -1) {
        const line = buffer.slice(0, newlineIndex);
        buffer = buffer.slice(newlineIndex + 1);
        newlineIndex = buffer.indexOf("\n");

        if (!line.trim()) {
          continue;
        }

        let message;
        try {
          message = JSON.parse(line);
        } catch (error) {
          send(socket, {
            id: null,
            error: buildJsonRpcError(-32700, `Invalid JSON: ${error.message}`)
          });
          continue;
        }

        if (message.id !== undefined && message.method === "initialize") {
          send(socket, {
            id: message.id,
            result: {
              userAgent: "codex-companion-broker"
            }
          });
          continue;
        }

        if (message.method === "initialized" && message.id === undefined) {
          continue;
        }

        if (message.id !== undefined && message.method === "broker/shutdown") {
          send(socket, { id: message.id, result: {} });
          await shutdown(server);
          process.exit(0);
        }

        if (message.id === undefined) {
          continue;
        }

        const allowInterruptDuringActiveStream =
          isInterruptRequest(message) && activeStreamSocket && activeStreamSocket !== socket && !activeRequestSocket;

        if (
          ((activeRequestSocket && activeRequestSocket !== socket) || (activeStreamSocket && activeStreamSocket !== socket)) &&
          !allowInterruptDuringActiveStream
        ) {
          send(socket, {
            id: message.id,
            error: buildJsonRpcError(BROKER_BUSY_RPC_CODE, "Shared Codex broker is busy.")
          });
          continue;
        }

        if (allowInterruptDuringActiveStream) {
          try {
            const result = await appClient.request(message.method, message.params ?? {});
            send(socket, { id: message.id, result });
          } catch (error) {
            send(socket, {
              id: message.id,
              error: buildJsonRpcError(error.rpcCode ?? -32000, error.message)
            });
          }
          continue;
        }

        const isStreaming = STREAMING_METHODS.has(message.method);
        activeRequestSocket = socket;
        turnsCompletedDuringRequest = new Set();
        const takenOver = isStreaming ? forgetAbandonedTurn(message.params?.threadId) : null;

        try {
          const result = await appClient.request(message.method, message.params ?? {});
          send(socket, { id: message.id, result });
          if (isStreaming) {
            const turn = buildStreamTurn(message.params, result);
            if (turnsCompletedDuringRequest.has(turn.turnId)) {
              // Both arrived in one read, and the client already has the completion.
            } else if (sockets.has(socket)) {
              activeStreamSocket = socket;
              activeStreamThreadIds = buildStreamThreadIds(message.method, message.params ?? {}, result);
              activeStreamTurn = turn;
            } else {
              abandonTurn(turn);
            }
          }
          if (activeRequestSocket === socket) {
            activeRequestSocket = null;
          }
        } catch (error) {
          if (takenOver && !turnsCompletedDuringRequest.has(takenOver.turnId)) {
            abandonTurn(takenOver);
          }
          send(socket, {
            id: message.id,
            error: buildJsonRpcError(error.rpcCode ?? -32000, error.message)
          });
          if (activeRequestSocket === socket) {
            activeRequestSocket = null;
          }
          if (activeStreamSocket === socket && !isStreaming) {
            activeStreamSocket = null;
          }
        }
      }
    });

    socket.on("close", () => {
      sockets.delete(socket);
      clearSocketOwnership(socket);
      armIdleTimer();
    });

    socket.on("error", () => {
      sockets.delete(socket);
      clearSocketOwnership(socket);
      armIdleTimer();
    });
  });

  process.on("SIGTERM", async () => {
    await shutdown(server);
    process.exit(0);
  });

  process.on("SIGINT", async () => {
    await shutdown(server);
    process.exit(0);
  });

  server.listen(listenTarget.path, armIdleTimer);

  // A broker whose app-server died would accept requests it can never answer.
  // Not exitPromise: that also resolves on one unparseable line from a live app-server.
  appClient.proc.once("exit", async () => {
    await shutdown(server);
    process.exit(0);
  });
}

main().catch((error) => {
  process.stderr.write(`${error instanceof Error ? error.message : String(error)}\n`);
  process.exit(1);
});
