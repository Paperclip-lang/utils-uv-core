import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { createConnection } from "node:net";
import { dirname, resolve } from "node:path";
import { createInterface } from "node:readline";
import { test } from "node:test";

async function connect(port, t) {
  const socket = createConnection({ host: "127.0.0.1", port });
  t.after(() => socket.destroy());
  await once(socket, "connect");
  return socket;
}

async function expectEcho(socket, bytes) {
  const chunks = [];
  let length = 0;
  await new Promise((resolve, reject) => {
    function cleanUp() {
      socket.off("data", onData);
      socket.off("error", onError);
      socket.off("end", onEnd);
    }

    function onData(chunk) {
      chunks.push(chunk);
      length += chunk.length;
      if (length < bytes.length) return;
      cleanUp();
      resolve();
    }

    function onError(error) {
      cleanUp();
      reject(error);
    }

    function onEnd() {
      onError(new Error("TCP peer closed before delivering the echo"));
    }

    socket.on("data", onData);
    socket.once("error", onError);
    socket.once("end", onEnd);
    socket.write(bytes);
  });
  assert.deepEqual(Buffer.concat(chunks), bytes);
}

test("the echo loop serves a second client while the first connection is idle", { timeout: 15_000 }, async t => {
  const executable = resolve(process.env.UV_CORE_ECHO ?? (process.platform === "win32" ? "build/echo.exe" : "build/echo"));
  const server = spawn(executable, ["--two-clients"], { cwd: dirname(executable), stdio: ["ignore", "pipe", "pipe"] });
  const stopped = once(server, "close");
  let diagnostics = "";
  server.stderr.setEncoding("utf8").on("data", chunk => { diagnostics += chunk; });
  t.after(() => server.kill());
  const lines = createInterface({ input: server.stdout });
  const startup = await Promise.race([
    once(lines, "line").then(([line]) => Number(line)),
    stopped.then(() => undefined),
  ]);
  assert.ok(Number.isInteger(startup) && startup > 0 && startup <= 65535, diagnostics);

  const first = await connect(startup, t);
  await expectEcho(first, Buffer.from("first client is connected"));

  const second = await connect(startup, t);
  const binary = Buffer.alloc(70_000);
  for (let index = 0; index < binary.length; index++) binary[index] = index % 256;
  await expectEcho(second, binary);
  await expectEcho(first, Buffer.from("first client is still connected"));

  first.end();
  second.end();
  assert.deepEqual(await stopped, [0, null], diagnostics);
});
