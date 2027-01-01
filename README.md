# @utils/uv-core

This package provides one libuv event loop that Paper modules can share. An application creates a `UvContext` and passes it to the modules using the loop. The bridge exposes TCP listeners and byte-oriented reads and writes. It builds against [libuv 1.53.0](https://github.com/libuv/libuv/releases/tag/v1.53.0).

## EventEmitter

Import `EventEmitter` and `Event` from `@utils/uv-core/events`. The emitter is implemented in Paper and can be used without creating a `UvContext`.

```paper
import { bytes } from "std:bytes";
import { Event, EventEmitter } from "@utils/uv-core/events";

function main(): void {
    const emitter = new EventEmitter();
    const subscription = emitter.on("data", (event: Event) => {
        print(bytes.toString(event.bytes));
    });
    emitter.once("end", () => { print("done"); });

    emitter.emit("data", new Event(bytes.fromString("hello"), 0));
    emitter.off("data", subscription);
    emitter.emit("end");
}
```

- `on(name, callback)` and `once(name, callback)` return a subscription ID. Use `off(name, id)` on the same emitter to remove that specific registration. The same callback can be registered more than once.
- `emit(name, event?)` calls synchronous listeners in registration order and returns whether it invoked any listeners. An unhandled `error` event returns `false`. A `once` subscription is deactivated before its callback runs.
- `listenerCount(name)`, `removeAllListeners(name)` and `removeAllListeners()` inspect and manage active subscriptions.
- Listeners can take an `Event` with `bytes` and `status`, or no arguments. Use an owned closure with `move` to capture a managed value. The emitter invokes callbacks on the calling thread. Call it from a libuv event adapter once it has awaited an operation.

Run the standalone example with `paper run examples/events.paper`. Build the regression fixture with `paper build tests/events.paper -O2 -o build/events-test` (use an `.exe` suffix on Windows), then run `node --test tests/events.test.mjs`.

## Stream

`@utils/uv-core/stream` provides an evented, byte-oriented `Stream` base. Transport adapters such as [`@network/uv/socket`](https://github.com/Paperclip-lang/network-uv) supply a `StreamWriter` and emit events on their executor. The stream inherits the emitter subscription methods and exposes `write`, `end`, `pause`, `resume` and `destroy`. Use `stream.writer()` to capture a write/control handle in a callback. Keep the stream itself with its event pump.

`write(data)` returns `true` while a producer can continue. A return of `false` means the producer must stop and wait for `drain` or `error`. `writeStatus(data)` distinguishes accepted-but-backpressured writes (`0`) from rejected writes (negative status). `end(data?)` finishes the write side after queued bytes are sent. Stream events carry the same `Event` as the emitter.

## Prebuilt libraries

The package includes the shared bridge and static archives under [`prebuilt/`](prebuilt). Choose `windows-x64` for LLVM-MinGW with UCRT or `linux-x64` for glibc 2.28 and newer.

For dynamic linking, copy `paper_uv_core.so` from the target directory to the application's working directory. For a single application executable, pass `libpaper_uv_core_static.a` and `libuv.a` from the same directory to the [static build](https://github.com/Paperclip-lang/network-uv#build-one-executable).

## Build and run

Use Paper 0.6.0 or newer, Git, CMake 3.20 or newer, and a C11 toolchain. The first CMake build fetches the pinned libuv source. The bridge is named `paper_uv_core.so` on both platforms. On Windows the file is a DLL. The current Paper FFI resolves the bridge relative to the program's working directory.

The bridge links libuv statically. Applications load the shared bridge and its exported functions, so they need only one bridge for all packages sharing a context. Stage a locally built bridge and licenses with `cmake --install build --component bridge --prefix build/runtime`.

For an application with the bridge built into its executable, stage the static archives with `cmake --install build --component static --prefix build/static`. A Paper compiler with `--static-ffi` can link those archives using the same Paper sources. See the [network example build instructions](https://github.com/Paperclip-lang/network-uv#build-one-executable).

Build with Ninja on Linux.

```sh
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build
paper build examples/echo.paper -O2 -o build/echo
(cd build && ./echo)
```

On Windows, use Ninja and LLVM-MinGW. Set `PAPER_CLANG` to the absolute path of `x86_64-w64-mingw32-clang.exe` before building.

```powershell
cmake -S . -B build -G Ninja "-DCMAKE_C_COMPILER=$env:PAPER_CLANG" -DCMAKE_BUILD_TYPE=Release
cmake --build build
paper build examples/echo.paper -O2 -o build/echo.exe
Push-Location build
try { .\echo.exe } finally { Pop-Location }
```

The server prints its assigned port and echoes raw bytes sent to `127.0.0.1` on that port. Run `node --test tests/echo.test.mjs` after building to exercise two clients. The test keeps the first connection open and idle, sends binary data larger than a single read through the second connection, then uses the first connection again. The server closes its context and exits after both clients disconnect in test mode.

The echo example also calls the platform's C library function `fflush(NULL)` to flush the printed port when stdout is a pipe. The Windows and Linux declarations refer to the same function in their respective system C libraries.

## Context and TCP lifecycle

- Check `openStatus()` after creating a `UvContext`. Negative values returned by operations are libuv status codes.
- `wait()` runs one loop iteration and can wait for I/O when the event queue is empty. `poll()` runs without waiting. Drain events with `nextEvent()` until `event.kind == 0`. A negative `event.status` with kind zero signals a context error.
- `listenTcp(0)` returns a loopback listener handle. The optional second argument selects an IPv4 address, IPv6 address or hostname. Hostnames resolve synchronously at bind time. Use `tcpPort(listener)` to read the assigned port. An accept event carries the new connection handle in `event.handle`.
- `readTcp(handle)` arms one read of up to 16 KiB. A data event owns its bytes. `writeTcp(handle, bytes)` accepts 1–16 KiB and copies them into the bridge until the write completes. Wait for the corresponding event before starting the next read or write on that connection.
- Use `closeTcp(handle)` after an end event or connection error. Explicitly call `close()` when the application is finished with the context. It closes the remaining sockets and drains their close callbacks. Copies of the Paper context refer to the same loop and become unusable after it closes.

The echo example drives libuv and dispatches Paper events on one OS thread. The context belongs to the thread that created it.

## Async bridge

`@utils/uv-core/async` uses the external-operation ABI in Paper 0.6.0. The original loop API remains available to Paper 0.5.0. The runtime drives the loop directly when waiting for I/O and wakes it for Paper timers and worker completions. All pending operations in an executor must use the same `UvContext`. Use the executor to drive that context while it has pending async operations.

The async bridge permits one operation per TCP handle at a time. Cancelling a pending accept releases its waiter while leaving the listener open. Cancelling a pending read or write closes the connection. An accept result closes its connection if dropped before `takeConnection()`. Move an accept result to transfer it to another function.


`await awaitConnect(context, move host, port)` starts asynchronous DNS resolution and a TCP dial. On success, use `event.takeConnection()` to take the connected handle. Keep the same `UvContext` alive for the lifetime of the handle.
