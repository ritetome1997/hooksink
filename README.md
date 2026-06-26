# hooksink

`hooksink` takes JSON webhook payloads on stdin and appends them to size-capped
segment files. One static Go binary, no dependencies, so it can sit behind any
RPC provider that retries delivery until it gets a 2xx.

## Quick start

```sh
go build -o hooksink .
curl -sS https://rpc.internal/hooks/newHeads | ./hooksink --dir inbox --max-bytes 1048576
```

Each call prints one JSON line describing where the record landed:

```json
{"segment":"segment-000001.jsonl","offset":0,"bytes":214,"rotated":false}
```

The next payload reuses that segment until the file would pass the cap. At that
point `hooksink` opens `segment-000002.jsonl` and reports `"rotated":true`.

## How it works

- stdin is read to EOF and must contain one valid JSON value
- every record is wrapped in an envelope: id, source, received_at, bytes, payload
- id is the first 8 bytes of sha256(received_at + payload), hex encoded
- segments are named segment-NNNNNN.jsonl and opened with O_APPEND
- rotation is decided before the write, so a record never spans two files
- a record larger than --max-bytes is rejected instead of truncated

## Options

| Flag | Default | Meaning |
| --- | --- | --- |
| --dir | inbox | directory for segment files, created when missing |
| --max-bytes | 1048576 | rotate once a segment would grow past this size |
| --source | generic | label stored with every record |
| --stats | false | print segment counts instead of reading stdin |

Exit codes: 0 on success, 1 on I/O failure, 2 on bad flags or invalid payload.

## Inspecting an inbox

```sh
./hooksink --dir inbox --stats
```

```json
{"dir":"inbox","max_bytes":1048576,"segments":[{"name":"segment-000001.jsonl","bytes":214,"records":1}],"total_bytes":214,"total_records":1}
```

## Output format

The write result is a single object: segment (file name), offset (byte position
before the append), bytes (record length including the newline), rotated (true
when this write opened a fresh segment).

## Development and tests

```sh
go vet ./...
go test ./...
```

The suite covers rotation boundaries, invalid payloads, stats counting, and the
stdin path through `run`.

## Limits

- no compression, no retention pruning, no cross-process file locking
- one writer per directory is assumed; two processes can interleave segments
- payloads are stored verbatim, so anything sensitive stays on disk

License: MIT, see LICENSE.
