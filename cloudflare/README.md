# Email ingestion on Cloudflare Containers

One Worker (`email-ingestion`) runs `email-reader` and `attachment-reader` as containers
built from the Dockerfiles in the repository root. Needs Workers Paid and Docker.

## Before the first deploy
- A hosted Redis reachable from the internet, with eviction off.
- A MongoDB that accepts connections from Cloudflare (no fixed outbound IP).
- Stop any local copies of the services: with a different Redis they would read
  the same mailboxes and queues and process mail twice.

## Deploy
    npm install
    cp .env.production.example .env.production   # fill in
    npm run deploy
    npm run secrets
    npm run logs

## How it behaves
- A cron runs every minute. It keeps `email-reader` up, starts `attachment-reader`
  when messages are waiting, and stops it after five quiet minutes, so idle time
  is not billed. A changed image or
  setting stops the old container with SIGTERM and starts a new one.
- A second cron runs `email-reader --sync-once` at 00:00, 08:00 and 16:00 IST.
- At most one container per service. There is no public URL.
- Container disks are temporary; nothing is kept on them.
- A new setting name must be added to the lists in `index.ts`.
