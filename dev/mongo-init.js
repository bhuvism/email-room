// Runs once, when the database is first created.
const app = db.getSiblingDB('emailroom').application_configurations;

app.insertOne({
  usage: 'imap_service',
  isactive: true,
  configuration: {
    cron_schedule_expr: '30 2,10,18 * * *', // required, but the sync now runs outside the service
    otp_keywords_strong: ['otp', 'one time password', 'verification code'],
    otp_keywords_medium: ['code', 'verify'],
    otp_sender_hints: ['noreply', 'no-reply'],
    otp_score_threshold: 5,
    otp_code_min_len: 4,
    otp_code_max_len: 8,
    otp_code_pattern: '\\b\\d{4,8}\\b',
    initial_fetch_window_minutes: 60,
    reconnect_backoff_seconds: 10,
    sqs_publish_timeout_seconds: 30,
    uid_cache_ttl_minutes: 60,
    idle_poll_interval_seconds: 60,
    cron_sync_max_concurrency: 5,
    push_to_downstream_queue: true,
  },
});

// The mailboxes to read. None by default: see the README to add one.
app.insertOne({ usage: 'email_accounts', isactive: true, configuration: { accounts: [] } });
