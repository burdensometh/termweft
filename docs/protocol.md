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
| resize | id, rows, cols, expected_generation, request_id | Resize verdict with the window generation and the recorded resize event |
| generations | id, archived | Window generations and the event/byte intervals attributed to each |
| mark | id, message | Operator annotation event |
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

## Window generations

Each run opens at window generation 1, reported by “start” and “status”. Every resize that actually changes the dimensions increments the generation under the same lock that records PTY output, so an output event can never straddle a resize boundary. Output, started and resize events carry their `generation`; a resize event also carries `from_size` and the new `size`. Repeating a resize with the dimensions already in force succeeds without an event or a new generation.

“resize” accepts two optional concurrency keys:

- `expected_generation`: apply the change only while this generation is still current. A stale value fails with `generation_conflict`; the error’s `current` object names the winning generation and size so the caller can refresh and retry. Two operators submitting different sizes against the same old generation therefore produce exactly one committed resize.
- `request_id`: idempotency key using lowercase letters, digits, “-” and “_”, at most 64 bytes. A retry carrying the same key returns the first verdict (`replayed: true`) without another ioctl or journal event. A conflicting verdict recorded under that key is returned unchanged as well.

“generations” returns one span per retained generation: its size, the absolute event interval `from_seq`/`before_seq`, the absolute output interval `from_byte`/`before_byte`, and the count of output events. Control events such as marks carry no generation and are attributed by their sequence position between two spans. Spans are expressed in absolute coordinates, so output captured next to a resize stays attributable after retention trims the prefix; `generation_floor` in the bounds names the oldest generation still represented.


For a watcher the attached message contains the generated session ID and the event range that was current when it joined. Events arrive in increasing sequence order. The “end” reply includes a reason, an absolute continuation position and current retained bounds. A connection may close before an end reply if its socket stops accepting data. A new watcher can use the last event it consumed plus one, while that position is retained.

A response reporting “history_gap” carries the current bounds. A response reporting “ahead_of_recording” indicates a cursor greater than the next position. A cursor exactly at the next position is valid and produces an empty page. The “discarded” count is the number of events removed from the start. Check “byte_floor” separately for byte clips.

For “watch-many”, up to 16 members are allowed. The initial reply contains either a resolved identity and starting position or an operation error for each member. Individual streams end independently. The “play” end cursor and output “byte_end” are exclusive. The output stream receipt verifies the concatenated decoded chunks. For “screen”, the optional limit requests that many lines of scrollback in addition to the visible screen.

The current archive uses one header line, indicated event records, and a SHA-256 footer over the header and events. Disk publication creates a private staging file, synchronizes it, and publishes it under its final name without replacing an existing record. Archive reads validate the digest, identities, sequence and offset continuity, bounds and counts.
