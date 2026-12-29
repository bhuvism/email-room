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
  email_provider: "gmail", server_host: "imap.gmail.com", integration_type: "IMAP", connection_limit: 5
} } })'
```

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
  │  4. Keeps a connection open and is told when mail arrives
  │  5. Fetches the headers, the text and a list of attachments, not the files
  │  6. Marks one-time-password emails
  ├──► MongoDB "emails"            7. Saves the email
  └──► SQS "email-metadata"        8. Only if it has attachments: sends its ID and
         │                            where each attachment is in the email
         ▼
STORE THE ATTACHMENTS
attachment-reader
  │  9. Takes a message when there is enough memory for its attachments
  ├──► Mail server                10. Fetches each attachment in small pieces
  ├──► S3 or Cloudflare R2        11. Streams it to attachments/<email id>/<file id>/<name>
  ├──► MongoDB "emails"           12. Adds each file's name, checksum and location
  └──► SQS "processed-email"      13. Only if files were stored: sends { mongo_id }
         │                            On an error the message is tried again, up to 5 times
         ▼
document-intelligence (separate project)
    14. Sorts the attachments into documents and copies out what they say

ON CLOUDFLARE (cloudflare/)
Timer, every minute ──► Worker
    15. Runs email-reader for the first 15 minutes of every hour, and attachment-reader
         only while its queue has work
```
