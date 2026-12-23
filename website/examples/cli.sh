# #region docs
# Push a job with an ID of your choice, then check its state.
xqueue push reports '{"month":"2026-11"}' --name monthly --job-id report-nov
xqueue job state report-nov

# While the queue is paused, pull returns no job.
xqueue queue pause reports
xqueue pull reports --timeout 100
xqueue queue resume reports

# Take the job, finish it, and read it back.
xqueue pull reports
xqueue ack report-nov --result '{"rows":12}'
xqueue job state report-nov
xqueue queue counts reports
# #endregion
