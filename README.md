# jolt-exec — in-guest exec daemon for jolt-microvm

An in-guest exec daemon for [jolt-microvm](https://github.com/racklr-dev/jolt-microvm):
compile it to a standalone native binary, bake it into a (glibc) guest rootfs,
boot it as the entrypoint, and run commands over a forwarded TCP port — no SSH
handshake per call.

## Requirements

- [jolt](https://github.com/jolt-lang/jolt) 0.8.32+ (to build the daemon and
  run the tests)
- A glibc guest for the daemon binary (distroless/debian images work; alpine
  musl does not)

## Build

```bash
jolt build -m jolt.exec.daemon -o exec-daemon
```

`jolt build` produces a self-contained native binary (~29MB, glibc). Bake it
into the guest rootfs and boot it directly (no shell needed).

## Usage

The daemon speaks one newline-delimited JSON request per TCP connection, one
JSON response, then close:

```json
{"cmd": "echo hi", "cwd": "/", "timeout_ms": 30000}
{"argv": ["/usr/bin/python3", "-c", "print(1)"], "timeout_ms": 30000}
```

`cmd` is shell form (needs `/bin/sh`); `argv` is direct exec (distroless-safe).
Response: `{"stdout": "...", "stderr": "...", "exit": 0}`.

Client (from jolt):

```clojure
(require '[jolt.exec.client :as c])
(c/sh 8787 "echo hi")                        ; shell form
(c/run 8787 ["/usr/bin/python3" "-c" "print(1)"])  ; direct form
```

## Streaming (multiplexed)

The daemon also speaks a multiplexed streaming protocol on the same listener:
the first line of a connection carrying `"stream":true` turns that connection
into a session carrying **N concurrent streams**, each tagged with a
`stream_id` from the start (no protocol break needed when warm-vsock sessions
land downstream).

Control lines (host → guest):

```json
{"stream":true,"stream_id":"s1","cmd":["/bin/sh","-c","cat"]}
{"stream":true,"stream_id":"s1","stdin-b64":"aGk="}
{"stream":true,"stream_id":"s1","eof":true}
{"stream":true,"stream_id":"s1","kill":true}
```

Event lines (guest → host), flushed per event:

```json
{"type":"start","stream_id":"s1","pid":123}
{"type":"stdout","stream_id":"s1","data":"hi\n"}
{"type":"stderr","stream_id":"s1","data":"warn\n"}
{"type":"exit","stream_id":"s1","exit":0}
```

Guest-side stdin chunks travel base64-encoded (`stdin-b64`); the daemon
decodes with a pure-Clojure base64 (the jolt `java.util.Base64` shim's
`.decode` is broken). The exit event is always flushed after every data event
of that stream, so `wait-exit` followed by draining the queues is
race-free. Connection close tears down every stream on that connection.

Client:

```clojure
(require '[jolt.exec.client :as c])
(let [sess (c/open-session 8787)
      h (c/open-stream sess ["/bin/sh" "-c" "cat"])]
  ((:write-stdin! h) "hello\n")
  ((:eof! h))
  ((:wait-exit h))            ; exit code
  (c/close-session! sess))

;; one-shot convenience:
(c/stream! sess ["/bin/sh" "-c" "echo hi"])  ;=> {:stdout "hi\n" :stderr "" :exit 0}
```

## API

| Function | Args | Returns | Errors |
|---|---|---|---|
| `sh` | `port cmd & {:keys [cwd timeout-ms]}` | `{:stdout :stderr :exit}` | throws on connect/timeout |
| `run` | `port argv & {:keys [cwd timeout-ms]}` | `{:stdout :stderr :exit}` | throws on connect/timeout |
| `open-session` | `[host port]` / `[port]` | session handle | throws on connect |
| `open-stream` | `session cmd & {:keys [cwd on-stdout on-stderr on-exit]}` | stream handle | throws if session closed |
| `stream!` | `session cmd & {:keys [cwd]}` | `{:stdout :stderr :exit}` | — |
| `close-session!` | `session` | nil | — |

The daemon's `-main` listens on a port (default 8080). SSH multiplexing cut
warm exec to ~60ms; this daemon cuts it further (~17ms measured host-side),
and connections run concurrently in one VM.

## Status

beta — the client/daemon round-trip is tested (`test/client_test.clj`,
`test/latency_test.clj`) and the multiplexed streaming protocol is tested
(`test/stream_test.clj`: concurrency, byte fidelity, stdin round-trip, exit
codes, kill, incremental delivery, close-wakes-reader). It is the base for
high-throughput sandboxed exec and for a broker fan-out, which are not yet
implemented here.

## License

EPL-2.0

## Learn more

- [jolt-lang](https://github.com/jolt-lang/jolt) — the language and toolchain
- [jolt-microvm](https://github.com/racklr-dev/jolt-microvm) — the consumer that boots this daemon
- [jolt build](https://github.com/jolt-lang/jolt) — the native-image build used to compile the daemon
