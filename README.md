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

“watch-many -tail NAME NAME” follows several terminals from one connection and identifies every frame by session ID. Each member joins independently. “play -speed 2 -from SEQ -before SEQ ID” plays a fixed interval twice as fast with a cap on individual pauses. “output -offset BYTE -byte-end BYTE ID” streams a stable output interval in byte chunks and gives a SHA-256 receipt. Use “compare -preview ID OTHER” to compare two current recordings at their common raw offsets and inspect different screen rows. “screen -limit LINES ID” keeps up to 256 recent lines scrolled out of the main screen.

“overview” summarizes current and finished runs. “metrics ID” reports counts and timings for that run's actual PTY calls and observer mailboxes. “account ID” reads event sizes and output timing from the retained snapshot, with support for sealed recordings. “archive -dir DIR audit” validates every sealed file independently. “archive -dir DIR -target BACKUP copy ID” exports a validated copy to a second private directory, with the option to use a new ID via “-as”.

## Keeping marker ranges for review

Place two operator marks around the passage you want to keep (`ctl mark bench START`, run the workload, `ctl mark bench END`; each reply carries the mark's absolute `seq`). Then pin the inclusive interval:

    "$TW_BIN" ctl pin -from <START_SEQ> -to <END_SEQ> -name incident-42 bench

The pin stores an independent copy of every event and output byte in the interval. Once the ordinary retention budget rolls the surrounding history out of the window, the same absolute coordinates still answer `ctl events bench -from <START_SEQ>` and `ctl bytes bench -offset <FROM_BYTE>`, and `ctl search` still finds text inside the pin; live output keeps scrolling and the event cursor keeps advancing. `ctl pins bench` lists ranges and the union capacity usage, `ctl pin-get bench <PIN_ID>` returns the full range, and `ctl unpin bench <PIN_ID>` releases it.

Each session has a pin capacity measured in the same event-cost units as its retention budget. It defaults to the session `-retention` budget and can be overridden with `ctl start ... -pin-limit N` (or the `pin_limit` service/profile setting). Adding a range whose union footprint would exceed the capacity is rejected with `pin_capacity`; the operation is atomic, so previously pinned ranges remain complete and readable. Overlapping ranges are merged by sequence: shared events and bytes count once (`overlap_cost`/`overlap_bytes` in the `pins`/`pin` usage). The JSON protocol accepts the same feature under the `pin`, `keep`, `mark-range`, `bookmark`, `hold` and `reserve` operation families. Pins live for the session; `export`/archives still capture the contiguous retained snapshot.

Optional profiles in the service configuration define default mode, dimensions, working directory, executable, environment and per-session retention. “ctl profiles” lists the profile descriptions and environment keys. “ctl start -name NAME -profile PROFILE” uses the configured command, or a command following “--” overrides it. Inline run settings take precedence over profile defaults.

See [the local protocol](docs/protocol.md) for direct socket operations. Synthetic workloads in the samples do not require a real display terminal. Both local streams and detached replay can be exercised by Python's standard Unix socket client.

## Verification

    go test ./...
    go vet ./...
