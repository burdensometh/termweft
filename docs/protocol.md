# Local transport

Use an AF_UNIX stream connection to the service's private socket. Send one UTF-8 JSON object terminated by a newline. Read one newline-delimited reply, or a stream of replies for “watch”. Keep the connection open while receiving a watch. The transport rejects unknown request fields. The cap on a request line is 256 KiB.

For one-shot replies, “ok” and “kind” describe the reply, “result” contains the business result, and “error” contains a stable machine-readable code and a message. Examples below use the form passed to “termweft rpc” on stdin or sent over the socket. A flag or key omitted from an operation uses the documented default, where applicable.

| Operation | Request keys besides op | Result |
| --- | --- | --- |
| ping | | Protocol revision and actual transport type |
| start | name, argv, dir, env, rows, cols, mode, retention | Live run metadata with its generated ID and process ID |
| list | | Run metadata in label order |
| status, forget, term | id | Metadata, removed finished metadata, or actual terminal attributes |
| send | id, data | Accepted byte count, recorded input event and any write error |
| resize | id, rows, cols | Resize event published after ioctl succeeds |
| mark | id, message | Operator annotation event |
| pin | id, from, to, name, from_seq, to_seq, start, end, mark_from, mark_to | Retained range between two mark events, its coordinates and union capacity usage |
| pins | id | Retained range summaries and union usage |
| pin-get | id, pin_id | One retained range including its immutable events |
| unpin | id, pin_id | Release one retained range (by id or unique name) |
| signal | id, signal, foreground | Signal event after delivery to the run group or foreground group |
| retain | id, retention | Event describing the new per-run retention budget |
| wait | id, timeout_ms | Terminal status after the PTY drains and the program is reaped |
| export | id, archive | Archive header and content digest |
| archives | | IDs, sizes and modification times |
| archive-info | id | Archive header and digest |
| events | id, archived, from, limit | Absolute event page and the next sequence |
| bytes | id, archived, offset, limit | Output byte clip and its next position |
| search | id, archived, data, offset, limit | Raw byte matches |
| screen | id, archived | Final screen preview from the retained view |
| timeline | id, archived, interval_ms | Counts, marks, window events and time buckets |
| seek | id, archived, at | First retained event at or after an RFC3339 timestamp |
| watch | id, from, tail | Attached, event and end messages |
| watch-many | members (each with id, from or tail) | Member attachment results, multiplexed frames and a final end |
| play | id, archived, from, before, speed, interval_ms | Fixed event interval, scheduled frames and continuation receipt |
| output | id, archived, offset, byte_end | Fixed raw interval, base64 chunks and receipt with SHA-256 |
| compare | id, archived, against, against_archived, offset, limit, include_screen | Byte differences at common offsets and optional screen comparison |
| metrics | id | Actual PTY I/O counters and live observation statistics |
| account | id, archived | Distribution of output reads and gaps over recording |
| overview, profiles, audit | | Current run totals, launch profile descriptions or archive findings |

Data fields are standard base64. For instance, “data” may be “c2F5IGhlbGxvCg==” to send “say hello” followed by a newline to the board. An input event discloses the accepted byte count and position, without recording the actual bytes independently of the terminal output. If the terminal itself echoes them, those bytes are part of the output.

For a watcher the attached message contains the generated session ID and the event range that was current when it joined. Events arrive in increasing sequence order. The “end” reply includes a reason, an absolute continuation position and current retained bounds. A connection may close before an end reply if its socket stops accepting data. A new watcher can use the last event it consumed plus one, while that position is retained.

A response reporting “history_gap” carries the current bounds. A response reporting “ahead_of_recording” indicates a cursor greater than the next position. A cursor exactly at the next position is valid and produces an empty page. The “discarded” count is the number of events removed from the start. Check “byte_floor” separately for byte clips.

For “watch-many”, up to 16 members are allowed. The initial reply contains either a resolved identity and starting position or an operation error for each member. Individual streams end independently. The “play” end cursor and output “byte_end” are exclusive. The output stream receipt verifies the concatenated decoded chunks. For “screen”, the optional limit requests that many lines of scrollback in addition to the visible screen.

## Marker ranges (pins)

A `mark` event assigns an absolute event sequence and a raw byte coordinate. The `pin` operation retains the complete inclusive interval between two mark events (`from`/`to` sequence numbers; the `from_seq`/`to_seq`, `start_seq`/`end_seq`, `start`/`end` and `before` keys are accepted aliases, and `mark_from`/`mark_to` resolve exact mark messages). The optional `name` labels the range; the generated `id` (`pin-…`) is used by `pin-get` and `unpin`. The create result promotes the pin fields (`id`, `from_seq`, `to_seq`, `from_offset`, `to_offset`, `events`, `cost`, `bytes`) and adds `usage`:

- `capacity` is the union budget in the same event-cost units as the per-run retention budget (`112 + len(data) + len(message)` per event). A run’s pin capacity is the explicit `pin_limit`/`pin_capacity` start key (or the service/profile `pin_limit`) and otherwise falls back to the run’s `retention` budget.
- `used` and `bytes` count the union of the covered event sequences and output bytes. Overlapping ranges share one copy: adding a range whose sequences are already covered contributes zero incremental cost, and `overlap_cost`/`overlap_bytes` report the shared footprint.
- Admission is atomic. If `used + incremental > capacity`, the reply is an error with code `pin_capacity` (the typed detail names capacity, used and increment); no pin is stored and every earlier pin stays fully readable. A range whose interval includes sequences already rolled away outside a retained range fails with `invalid_pin_range`; unknown pins return `pin_not_found`.

Pinned event copies are independent of the rolling journal, so ordinary retention trimming keeps evicting the window while new output keeps advancing. Live `events`, `bytes` and `search` requests merge the pinned islands with the retained window without rewriting coordinates: a pinned sequence or byte offset is served at its original position even when it lies below the reported `bounds.first`/`byte_floor`. A cursor below the ordinary floor that does not exactly name a pinned sequence still returns `history_gap` with the current bounds. `pins` lists summaries and usage; `pin-get` returns the full event payload; `unpin` releases a range and frees only the union events no other pin covers. The wire operations `keep`, `keep-range`, `mark-range`, `bookmark`, `hold`, `reserve` and their list/get/remove variants are accepted as aliases of the same operations. Pins are session-scoped memory; sealed archives contain the contiguous exported snapshot as before.

The current archive uses one header line, indicated event records, and a SHA-256 footer over the header and events. Disk publication creates a private staging file, synchronizes it, and publishes it under its final name without replacing an existing record. Archive reads validate the digest, identities, sequence and offset continuity, bounds and counts.
