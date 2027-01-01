# Emailroom

Reads mailboxes, saves every email, and stores the attachments.

## 1. Run it locally

You need Go 1.25 or newer and Docker.

```bash
cp .env.example .env
docker compose -f dev/docker-compose.yml up -d --wait
```

Add a mailbox to read (for Gmail, use an app password):

```bash
docker compose -f dev/docker-compose.yml exec mongo mongosh emailroom --eval '
db.application_configurations.updateOne({ usage: "email_accounts" }, { $push: { "configuration.accounts": {
  hospital_id: 1, email_config_id: 1, email_address: "you@example.com", email_password: "app-password",
  email_provider: "gmail", server_host: "imap.gmail.com", integration_type: "IMAP", connection_limit: 15
} } })'
```

`connection_limit` is how many connections the provider allows for one mailbox: 15 for Gmail, at least 3.
The two services divide it between them, so together they never open more.

Start each service in its own terminal:

```bash
go run ./cmd/email-reader
```

```bash
PORT=8081 go run ./cmd/attachment-reader
```

Check them at http://localhost:8080/services/email-reader/health and
http://localhost:8081/services/email-attachment/health.

Ask Claude to run it without any hassle.

## 2. How it works, end to end

```text
WHICH MAILBOXES
MongoDB "application_configurations"
  │  1. Holds the list of mailboxes (usage: "email_accounts")
  ▼
email-reader --sync-once (three times a day, or at startup if Redis is empty)
  │  2. Copies the list to Redis
  ▼
Redis
  │  3. Every minute, each running copy of email-reader claims free mailboxes,
  │     so no mailbox is read twice
  ▼
READ THE EMAIL
email-reader ◄──► Mail server (IMAP, or Microsoft Graph)
  │  4. Keeps a connection open and is told when mail arrives. It uses only its share of
  │     the mailbox's connection_limit; the rest is for step 9
  │  5. Fetches the headers, the text and a list of attachments, not the files
  │  6. Marks one-time-password emails
  ├──► MongoDB "emails"            7. Saves the email, and with it the message for step 8
  └──► Worker (private address)    8. Only if it has attachments: sends its ID and where each
         │                            attachment is in the email. A message that could not be
         │                            sent is sent again a few minutes later
         ▼
STORE THE ATTACHMENTS: one workflow per email (cloudflare/store-workflow.ts)
  │  It has the ID of the email, so an email sent twice is handled once. Every step that is
  │  done stays done, and one that fails is tried again for about two hours
  │
  ├──► attachment-reader           9. "Store the attachments of this email"
  │      ├──► Mail server             Fetches each in small pieces, once the mailbox has a free
  │      │                            connection and there is memory for them
  │      ├──► S3 or Cloudflare R2     Streams it to attachments/<email id>/<file id>/<name>.
  │      │                            The file id never changes, so trying again adds no copies
  │      └──► MongoDB "emails"        Adds each file's name, checksum and location
  │
  │ 10. Starts the next workflow, and is done. A slow analysis never delays storing
  ▼
ANALYSE THEM: a second workflow per email (cloudflare/analysis-workflow.ts)
  ├──► document-intelligence      11. "Read this file", for each file; answers at once with a job ID
  │    (separate project,         12. "Is it done?", every 30 to 60 seconds,
  │     over a private link)          asleep in between
  │
  └──► attachment-reader          13. Saves each result, or why there is none
         └──► MongoDB "email_ai_results"

ON CLOUDFLARE (cloudflare/)
Timer, every minute ──► Worker
    14. Keeps email-reader running, and stops attachment-reader
         after five quiet minutes. A workflow starts it again when it needs it
```

**Without Cloudflare**, as in section 1, two SQS queues take the place of the workflows: email-reader
sends to `email-metadata`, and attachment-reader sends `{ mongo_id }` to `processed-email` when the
files are stored. The settings decide: `HANDOFF_URL` makes email-reader send over HTTP, and without
`SQS_INPUT_QUEUE_URL` attachment-reader only waits for calls.
