# Starts its own broker. Stop it on any exit, failures included.
broker=''
trap '[ -z "$broker" ] || { kill "$broker" 2>/dev/null; wait "$broker" 2>/dev/null; }' EXIT
trap 'exit 1' INT TERM HUP

# #region docs
# Listen on loopback only and require a token.
XQUEUE_HOST=127.0.0.1 AUTH_TOKENS=change-me xqueue start & broker=$!
for _ in $(seq 50); do xqueue healthcheck >/dev/null 2>&1 && break; sleep 0.1; done

curl -s -o /dev/null -w 'without token: %{http_code}\n' \
  http://localhost:6790/queues
curl -s -o /dev/null -w 'with token: %{http_code}\n' \
  -H 'Authorization: Bearer change-me' http://localhost:6790/queues

# The CLI sends its token over TCP.
xqueue --token change-me queue list
kill "$broker"
# #endregion
