#!/bin/bash

set -u

wsm="./arrow-ipc-ints2stats.wasm"

iarrow="./in.arrow.ipc.stream.dat"

run_wasi() {
	cat /dev/stdin |
		wasmtime \
			run \
			"${wsm}"
}

csv2ipc() {
	imports=""
	imports="${imports}import functools;"
	imports="${imports}import sys;"
	imports="${imports}import pyarrow as pa;"
	imports="${imports}import pyarrow.csv as pc;"

	cat /dev/stdin |
		python3 -c "${imports}"'functools.reduce(
      lambda state,f: f(state),
      [
        functools.partial(
          pc.open_csv,
          convert_options=pc.ConvertOptions(
            column_types={
              "id": pa.int32(),
              "timestamp": pa.int64(),
              "severity": pa.string(),
              "body": pa.string(),
            },
          ),
          read_options=pc.ReadOptions(
            block_size=256,
          ),
        ),
        lambda rdr: (
          pa.ipc.new_stream(sys.stdout.buffer, rdr.schema),
          rdr,
        ),
        lambda pair: map(
          pair[0].write_batch,
          pair[1],
        ),
        lambda writes: sum(1 for _ in writes),
        lambda _: sys.stdout.buffer.flush(),
      ],
      sys.stdin.buffer,
    )'
}

icsv() {
	echo id,timestamp,severity,body
	echo 1,333,INFO,apt update done
	echo 2,634,WARN,apt update failure
	seq 3 65 | awk -v OFS=, '{
    print $1, 3776, "INFO", "dummy"
  }'
}

geninput() {
	echo creating the input arrow ipc stream...
	icsv |
		csv2ipc |
		dd bs=1048576 of="${iarrow}" status=none
}

test -f "${iarrow}" || geninput

test -f "${iarrow}" || exec env i="${iarrow}" sh -c '
  echo sample input data ${i} missing.
  exit 1
'

echo original ipc
cat "${iarrow}" | arrow-cat
echo

echo stats
cat "${iarrow}" | run_wasi
echo
