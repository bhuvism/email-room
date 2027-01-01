# Load test

Can email-reader and attachment-reader keep up when a lot of mail arrives, without losing
or doubling anything? It runs on one machine and needs only Go and Docker. No real mailbox,
no Cloudflare account and no document-intelligence are involved.

```bash
RATE=500 MAILBOXES=50 load-test/run.sh
```

```text
world (a fake Gmail) ──► email-reader ──► world (stands in for the store workflow)
                              │                        │
                              ▼                        ▼
                           MongoDB ◄────────── attachment-reader ──► world (a fake R2)
```

By default, both services run in containers as small as on Cloudflare: 500 MB and a quarter
of a processor. At the end, `world` compares what it sent with what was saved, and says PASSED
or what FAILED.

| Setting | Default | |
|---|---|---|
| `RATE`, `SECONDS_LONG` | 100, 45 | emails a minute, and for how long |
| `MAILBOXES`, `CONNECTION_LIMIT` | 50, 15 | how many mailboxes, and connections allowed for each |
| `FILE_KB` | 100 | size of each attachment |
| `LOGIN_MS`, `COMMAND_MS`, `UPLOAD_MS` | 800, 200, 300 | how slow the mail server and R2 are: guesses, not measured |
| `MAX_PROCESSORS`, `MAX_CONCURRENT`, `STORE_AT_ONCE` | as in `cloudflare/wrangler.jsonc` | emails read, stored, and in the workflow at once |
| `CPUS`, `MEMORY_MB` | 0.25, 500 | size of each service's container |
| `BREAK`, `BREAK_AFTER`, `DOWN_SECONDS` | none, 15, 15 | what fails, after how many seconds, and for how long |
| `NAME` | `emailroom-load` | give each test its own to run several at once |
| `LOGS` | | a folder to keep the services' logs in |

## When something fails

```bash
BREAK=attachment-reader RATE=500 load-test/run.sh
```

`BREAK` is `email-reader` or `attachment-reader` (killed without a warning, then started again),
`mongo` or `redis` (stops answering), `mail` (drops all connections and accepts none) or `storage`
(refuses uploads). The test passes if nothing is lost, damaged or doubled, and all mail sent until
then is stored within five minutes after it is back.

After `email-reader` was killed, mail waits for a minute or two: its claims on the mailboxes have
to run out first.

## What it can't show

It can't show how Cloudflare itself behaves: its slower processors, the time between
services, and the real workflow engine.
