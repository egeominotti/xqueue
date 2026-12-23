# #region docs
# Every day at 02:00, add a job to the "reports" queue.
xqueue cron add nightly --queue reports --schedule "0 2 * * *"
xqueue cron list
xqueue cron delete nightly
# #endregion
