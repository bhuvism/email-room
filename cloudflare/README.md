# Email ingestion on Cloudflare Containers

One Worker (`email-ingestion`) runs `email-reader` and `attachment-reader` as containers
built from the Dockerfiles in the repository root. Needs Workers Paid and Docker.

## Before the first deploy
- A hosted Redis reachable from the internet, with eviction off.
- A MongoDB that accepts connections from Cloudflare (no fixed outbound IP).
- The `document-intelligence` Worker, deployed first. Its `ANALYZE_BUCKETS` must include the bucket
  in `S3_BUCKET`, and its R2 key must be able to read that bucket.
- Stop any local copies of the services: with a different Redis they would read
  the same mailboxes and queues and process mail twice.

## Deploy
    npm install
    cp .env.production.example .env.production   # fill in
    npm run deploy
    npm run secrets
    npm run logs

## How it behaves
- Each email with attachments gets two workflows, both named after its `mongo_id`:
  `email-ingestion-emails` stores the attachments, then starts `email-ingestion-analysis`. See them in
  the dashboard under Workflows, or with `npx wrangler workflows instances list <name>`. Every step can
  safely run twice, so one that failed can be restarted there. Restarting only the second analyses the
  stored files again, without the mailbox.
- At most 20 emails are stored and 100 analysed at the same time (`wrangler.jsonc`); more wait their turn.
- A file that cannot be read is saved with its error and does not stop the others. When the AI's daily
  allowance is used up, the file waits for the next day, up to three times.
- `email-reader` always runs, so new mail is read within about a minute.
- A cron runs every minute. It starts `email-reader` if it is not running, and stops
  `attachment-reader` after five quiet minutes, so idle time is not billed. A changed image or
  setting stops the old container with SIGTERM and starts a new one.
- A second cron runs `email-reader --sync-once` at 00:00, 08:00 and 16:00 IST.
- At most one container per service. There is no public URL.
- Container disks are temporary; nothing is kept on them.
- A new setting name must be added to the lists in `index.ts`.

## Moving from SQS to workflows
`HANDOFF` in `wrangler.jsonc` says where email-reader sends emails: `workflow` or `sqs`. The queues are
still read as long as their settings exist, so nothing that is waiting in them gets lost.
1. Add the bucket to `ANALYZE_BUCKETS` in document-intelligence and deploy it.
2. Deploy this Worker with `HANDOFF` set to `workflow`. To go back, set it to `sqs` and deploy again.
3. When real emails have worked for a while and both queues are empty, switch the queue off in
   document-intelligence (`QUEUE_ENABLED`), then delete the settings here, and then the queues:

       npx wrangler secret delete SQS_QUEUE_URL
       npx wrangler secret delete SQS_INPUT_QUEUE_URL
       npx wrangler secret delete SQS_OUTPUT_QUEUE_URL
       npx wrangler secret delete AWS_ACCESS_KEY_ID
       npx wrangler secret delete AWS_SECRET_ACCESS_KEY
