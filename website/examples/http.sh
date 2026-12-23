# #region docs
# Push a job with an ID of your choice
curl -s http://localhost:6790/queues/emails/jobs \
  -H 'Content-Type: application/json' \
  -d '{"name":"welcome","jobId":"welcome-1","data":{"to":"user@example.com"}}'

# Pull it
curl -s http://localhost:6790/queues/emails/jobs

# Acknowledge it with a result
curl -s http://localhost:6790/jobs/welcome-1/ack \
  -H 'Content-Type: application/json' \
  -d '{"result":{"sent":true}}'
# #endregion
