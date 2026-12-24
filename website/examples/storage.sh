# Starts and stops its own brokers. Stop the running broker on any exit, failures included.
broker=''
trap '[ -z "$broker" ] || { kill "$broker" 2>/dev/null; wait "$broker" 2>/dev/null; }' EXIT
trap 'exit 1' INT TERM HUP

# #region docs
export XQUEUE_HOST=127.0.0.1
export XQUEUE_STORAGE_DRIVER=sqlite
export XQUEUE_DATA_PATH=./data/xqueue.db

ready() { # wait up to 5 seconds for the broker
  for _ in $(seq 50); do xqueue healthcheck >/dev/null 2>&1 && return; sleep 0.1; done
  return 1
}

xqueue start & broker=$!
ready
xqueue push invoices '{"total":42}' --name invoice

# SIGTERM shuts down cleanly and flushes pending writes.
kill "$broker"; wait "$broker"

xqueue start & broker=$!
ready
count=$(xqueue queue count invoices | grep -o '"count": [0-9]*' | cut -d' ' -f2)
echo "waiting after restart: $count"
kill "$broker"
# #endregion
