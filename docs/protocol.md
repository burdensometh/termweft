# Local transport

Use an AF_UNIX stream connection to the service's private socket. Send one UTF-8 JSON object terminated by a newline. Read one newline-delimited reply, or a stream of replies for “watch”. Keep the connection open while receiving a watch. The transport rejects unknown request fields. The cap on a request line is 256 KiB.

For one-shot replies, “ok” and “kind” describe the reply, “result” contains the business result, and “error” contains a stable machine-readable code and a message. Examples below use the form passed to “termweft rpc” on stdin or sent over the socket. A flag or key omitted from an operation uses the documented default, where applicable.

| Operation | Request keys besides op | Result |
| --- | --- | --- |
| ping | | Protocol revision and actual transport type |
| start | name, argv, dir, env, rows, cols, mode, retention | Live run metadata with its generated ID and process ID |
| list | | Run metadata in label order |
| status, forget, term | id | Metadata, removed finished metadata, or actual terminal attributes |
| cold | id | Relocate a finished run into cold storage and return its metadata |
| cold-audit | | Validate every cold recording independently |
| send | id, data | Accepted byte count, recorded input event and any write error |
| resize | id, rows, cols | Resize event published after ioctl succeeds |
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

For a watcher the attached message contains the generated session ID and the event range that was current when it joined. Events arrive in increasing sequence order. The “end” reply includes a reason, an absolute continuation position and current retained bounds. A connection may close before an end reply if its socket stops accepting data. A new watcher can use the last event it consumed plus one, while that position is retained.

A response reporting “history_gap” carries the current bounds. A response reporting “ahead_of_recording” indicates a cursor greater than the next position. A cursor exactly at the next position is valid and produces an empty page. The “discarded” count is the number of events removed from the start. Check “byte_floor” separately for byte clips.

For “watch-many”, up to 16 members are allowed. The initial reply contains either a resolved identity and starting position or an operation error for each member. Individual streams end independently. The “play” end cursor and output “byte_end” are exclusive. The output stream receipt verifies the concatenated decoded chunks. For “screen”, the optional limit requests that many lines of scrollback in addition to the visible screen.

The current archive uses one header line, indicated event records, and a SHA-256 footer over the header and events. Disk publication creates a private staging file, synchronizes it, and publishes it under its final name without replacing an existing record. Archive reads validate the digest, identities, sequence and offset continuity, bounds and counts.

## Cold storage

A finished run can be released from the resident registry into a separate private cold directory with “cold”, or automatically once it has been idle past `cold_after_ms`. The cold file uses the same checksummed .twrec format as an archive, so “archive -dir COLD_DIR audit” and the “cold-audit” operation validate it independently. The hot journal is retained and fully readable until the cold file has been written, reopened and verified; if relocation fails, the resident run is untouched. After a successful move the run keeps the same ID and (when unique) the same name.

Run metadata carries a “tier” of “hot” or “cold”. All read-only operations — events, bytes, search, screen, timeline, seek, account, compare, play, output and watch — work on either tier without an extra flag and keep the original absolute event sequences and byte offsets. A cold “watch” replays the sealed view in order and ends with reason “finished”. Mutating operations (send, resize, mark, signal, term, retain) return “in_cold_storage”. “forget” on a cold run also deletes its cold file.

On start-up the service re-indexes every cold recording, so identifiers and old cursors still resolve after a restart; event payloads are loaded lazily on the first read rather than all held in memory. A label reused by a later run always resolves to the resident (hot) run; when two sealed cold runs share a label, that label is ambiguous and both remain addressable by their generated IDs.
