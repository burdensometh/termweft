# TermWeft

TermWeft runs programs inside Linux pseudoterminals and records each run for local observers. It uses the kernel terminal for stdin, stdout, stderr, terminal dimensions and process-group signaling. Independent clients can read a run live, inspect the recording, or replay a sealed copy after restarting the service.

## Start a service and a sample program

Use Linux with Go 1.24 and a mounted /dev/pts. The build uses the Go standard library. A normal user can run the service, clients and sample programs from one checkout.

    go build -o ./termweft ./cmd/termweft
    export TW_BIN="$PWD/termweft"
    export TW_HOME="$(mktemp -d /tmp/tw.XXXXXX)"
    export TERMWEFT_SOCKET="$TW_HOME/control.sock"
    "$TW_BIN" serve -archives "$TW_HOME/archives" &
    TW_PID=$!
    until "$TW_BIN" ctl ping; do sleep 0.1; done

    "$TW_BIN" ctl start -name bench -mode raw -rows 16 -cols 56 -- "$TW_BIN" fixture board -label bench
    "$TW_BIN" ctl send -line bench 'window first'
    "$TW_BIN" ctl resize -rows 22 -cols 72 bench
    "$TW_BIN" ctl send -line bench 'window second'
    "$TW_BIN" ctl term bench
    "$TW_BIN" ctl events bench
    "$TW_BIN" ctl search bench 'SIZE second'

Start another client with “ctl watch bench” to see the event stream, or use “attach bench” to write the raw PTY bytes to stdout. Add “attach -input bench” to forward lines from stdin. A second observer can attach without taking input ownership from anyone. Pass “-from” an event sequence or use “-tail” to begin at the live edge.

    "$TW_BIN" ctl send -line bench quit
    "$TW_BIN" ctl wait bench
    "$TW_BIN" ctl export -as bench-final bench
    "$TW_BIN" archive -dir "$TW_HOME/archives" info bench-final
    "$TW_BIN" archive -dir "$TW_HOME/archives" extract bench-final
    "$TW_BIN" ctl events -archived bench-final
    kill "$TW_PID"
    wait "$TW_PID"

The socket parent directory must belong to the current user and have mode 0700. An owner of the socket can run commands as that same account. Keep the service private. Configure global defaults with “serve -config examples/service.json”, and override the archive location with “-archives”. This setting defaults to the archives directory next to the socket.

## Application samples

The included board reads a small line protocol over its real PTY. Start it in raw mode to see application output without kernel echo or CR-LF conversion. Cooked mode enables the kernel line discipline, and quiet mode retains line editing while disabling terminal echo.

| Line | PTY activity |
| --- | --- |
| window TAG | Application reads stdout's current dimensions with ioctl and prints the tag and dimensions. Changed dimensions also trigger separate WINCH output. |
| attrs | Application reads its actual terminal attributes. |
| say TEXT | Application writes an identifiable response. |
| write BASE64 | Application writes the decoded bytes without a line terminator. |
| split | Application emits a wide UTF-8 character and terminal controls in several separate writes. |
| burst ROWS WIDTH | Application writes numbered rows with a fixed-width payload and emits a final count. |
| screen main/alt/edit/return | Application draws or edits the main and alternate screen buffers. |
| quit | Application writes its final line and exits. |

“fixture pulse” emits numbered output at a fixed interval, then exits. “fixture drain” starts a finite descendant that inherits the terminal, exits the leader with the given status after readiness, and lets the descendant write a delayed tail. “fixture storyboard” draws a sequence of screens over the PTY and exits. For example, “ctl start -name drain -- "$TW_BIN" fixture drain -delay 1400 -code 7” makes the wait and drain order observable.

## Recording and replay

Events receive absolute sequence numbers starting at 1. The first available sequence can advance when the per-run retention budget is full. Raw output bytes use a separate absolute offset, starting at 0, and only output events advance it. “events” returns the next event cursor. “bytes” returns a byte clip and the next offset. An older position returns “history_gap” with both retained floors. The first available event is the default when no sequence is supplied.

“screen” previews the current end of a recording with common VT cursor moves, erases and alternate-buffer switching. A truncated prefix marks the preview partial. “search” scans raw recorded bytes and returns absolute intervals and event sequences. “timeline” groups recorded events by time and reports marks, sizes and the final result when retained. “seek” finds the first retained event at or after a timestamp. Screen previews and timelines operate on a fixed view of the retained history.

“export” creates a checksummed snapshot of the current retained capture, even while its program is running. Archive IDs use lowercase ASCII, digits, underscores and hyphens. Archived replay is explicitly selected with “-archived” for Unix requests or read directly with the “archive” command. A default export uses the session ID. “forget” releases the finished session from the active registry. Existing archived recordings remain on disk.

## Cold storage

Finished runs can move out of resident memory into a separate private cold directory, while keeping the same session ID and (when unique) name. Move one explicitly with “ctl cold NAME”, or configure the service to sweep finished runs there automatically. The cold copy uses the same checksummed .twrec format as an archive: it is written to a staging file, synced, published without replacing an existing file, and reopened with its digest, identity, sequence and offset continuity verified before the resident journal is released. If any step fails, the hot record stays in place and remains the source of truth.

Read-only requests need no extra flag and behave identically on either tier — “events”, “bytes”, “search”, “screen”, “timeline”, “seek”, “account”, “compare”, “play”, “output” and “watch” all keep the original absolute event sequences and byte offsets, and a cold “watch” replays the sealed bytes in order and then ends. Mutations return an `in_cold_storage` error. “status” and “list” report a “tier” of `hot` or `cold`. On restart the service re-indexes the cold directory and loads each recording's payload lazily on first read, so old cursors still resume and the final exit result remains visible. “ctl cold-audit” validates the cold directory independently and “forget” on a cold run deletes its file.

Configure the directory with `serve -cold DIR` or the `cold_dir` setting, and automatic relocation with `cold_after_ms` (idle delay after a run finishes) and `cold_sweep_ms` (sweep interval). When only `cold_after_ms` is set, the directory defaults to `cold/` next to the socket. The cold directory must differ from the archive directory.

“watch-many -tail NAME NAME” follows several terminals from one connection and identifies every frame by session ID. Each member joins independently. “play -speed 2 -from SEQ -before SEQ ID” plays a fixed interval twice as fast with a cap on individual pauses. “output -offset BYTE -byte-end BYTE ID” streams a stable output interval in byte chunks and gives a SHA-256 receipt. Use “compare -preview ID OTHER” to compare two current recordings at their common raw offsets and inspect different screen rows. “screen -limit LINES ID” keeps up to 256 recent lines scrolled out of the main screen.

“overview” summarizes current and finished runs. “metrics ID” reports counts and timings for that run's actual PTY calls and observer mailboxes. “account ID” reads event sizes and output timing from the retained snapshot, with support for sealed recordings. “archive -dir DIR audit” validates every sealed file independently. “archive -dir DIR -target BACKUP copy ID” exports a validated copy to a second private directory, with the option to use a new ID via “-as”.

Optional profiles in the service configuration define default mode, dimensions, working directory, executable, environment and per-session retention. “ctl profiles” lists the profile descriptions and environment keys. “ctl start -name NAME -profile PROFILE” uses the configured command, or a command following “--” overrides it. Inline run settings take precedence over profile defaults.

See [the local protocol](docs/protocol.md) for direct socket operations. Synthetic workloads in the samples do not require a real display terminal. Both local streams and detached replay can be exercised by Python's standard Unix socket client.

## Verification

    go test ./...
    go vet ./...
