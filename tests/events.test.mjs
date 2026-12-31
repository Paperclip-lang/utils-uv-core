import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { resolve } from "node:path";
import { test } from "node:test";

const suffix = process.platform === "win32" ? ".exe" : "";
const executable = resolve(process.env.PAPER_UV_EVENTS_BIN ?? `build/events-test${suffix}`);

test("EventEmitter dispatches in order, fires once, and removes by subscription", () => {
  const output = execFileSync(executable, { encoding: "utf8", timeout: 5000 }).replaceAll("\r\n", "\n");
  assert.deepEqual(output.trimEnd().split("\n"), [
    "false",
    "false", "true", "false", "3",
    "7", "10", "only once", "last", "true",
    "false",
    "8", "20", "last", "true",
    "0", "false",
    "end", "true", "false",
    "0", "0",
  ]);
});
