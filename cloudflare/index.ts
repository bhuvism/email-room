/**
 * Runs email ingestion on Cloudflare Containers. No request ever wakes these
 * services, so cron triggers do: email-reader runs for the first 15 minutes of
 * every hour (sleep-gate.ts), attachment-reader runs only while its queue has
 * work, and the mailbox sync runs three times a day.
 */
import { DurableObject } from 'cloudflare:workers';
import { decide, queueDepth } from './queue-gate.ts';
import { isAwake } from './sleep-gate.ts';

const KEEP_ALIVE = '* * * * *';
const INACTIVITY_MS = 6 * 60 * 60 * 1000; // the platform maximum; renewed by every cron run
const SIGTERM = 15;

const SHARED = [
  'ENV', 'REDIS_URL', 'MONGO_URI', 'MONGO_DB_NAME', 'MONGO_MAX_POOL_SIZE',
  'AWS_REGION', 'AWS_ACCESS_KEY_ID', 'AWS_SECRET_ACCESS_KEY', 'GOMEMLIMIT',
] as const;

const EMAIL_READER = [...SHARED, 'SQS_QUEUE_URL', 'MAX_WORKERS', 'MAX_PROCESSORS', 'MAX_BODY_BYTES'] as const;

const ATTACHMENT_READER = [
  ...SHARED,
  'SQS_INPUT_QUEUE_URL', 'SQS_OUTPUT_QUEUE_URL', 'SQS_MAX_MESSAGES', 'SQS_WAIT_TIME_SECONDS',
  'SQS_VISIBILITY_TIMEOUT', 'MAX_CONCURRENT', 'ATTACHMENT_BYTE_BUDGET_MB', 'LARGE_MESSAGE_THRESHOLD_MB',
  'LARGE_LANES', 'S3_BUCKET', 'S3_PREFIX', 'S3_REGION', 'S3_ENDPOINT', 'S3_KMS_KEY_ID',
  'S3_ACCESS_KEY_ID', 'S3_SECRET_ACCESS_KEY',
] as const;

type Setting = (typeof EMAIL_READER)[number] | (typeof ATTACHMENT_READER)[number];

type Env = {
  EMAIL_READER: DurableObjectNamespace<EmailReader>;
  ATTACHMENT_READER: DurableObjectNamespace<AttachmentReader>;
} & Partial<Record<Setting, string>>;

interface Service {
  name: string;
  keys: readonly Setting[];
  port: number;
  instance: 'lite' | 'basic' | { vcpu: number; memoryMib: number; diskMb: number };
  /** Replaces the image's entrypoint, for one-off jobs. */
  entrypoint?: string[];
}

class ServiceHost extends DurableObject<Env> {
  private watching = false;
  private stopping = false;

  /** Runs the container while its queue has work, and stops it after a quiet spell. */
  async runForQueue(service: Service, url: string | undefined): Promise<void> {
    const container = this.ctx.container!;
    const depth = await queueDepth({
      url: url ?? '', region: this.env.AWS_REGION ?? '',
      accessKeyId: this.env.AWS_ACCESS_KEY_ID ?? '', secretAccessKey: this.env.AWS_SECRET_ACCESS_KEY ?? '',
    }).catch((err: Error) => {
      console.error(`${service.name}: ${err.message}`);
      return null;
    });
    const before = (await this.ctx.storage.get<number>('idle-since')) ?? null;
    const { action, idleSince } = decide({ running: container.running, depth, idleSince: before, now: Date.now() });
    if (idleSince !== before) await this.ctx.storage.put('idle-since', idleSince);

    if (action === 'stop') this.stop(service, 'queue empty');
    else if (action === 'start' || container.running) await this.keepRunning(service);
  }

  /** Runs the container while it should be awake. Asleep it costs nothing, and reads nothing. */
  async runWhenAwake(service: Service): Promise<void> {
    if (isAwake(Date.now())) await this.keepRunning(service);
    else if (this.ctx.container!.running) this.stop(service, 'going to sleep');
  }

  /** Starts the container if it is down, and replaces it if the image or a setting changed. */
  async keepRunning(service: Service): Promise<void> {
    const container = this.ctx.container!;
    if (container.running) {
      if ((await this.ctx.storage.get('started-with')) === (await this.fingerprint(service))) {
        await container.setInactivityTimeout(INACTIVITY_MS);
        this.watch(service);
      } else {
        this.stop(service, 'image or settings changed'); // a later tick starts the new one
      }
      return;
    }
    await this.start(service);
  }

  /** Starts a job that exits by itself. Does nothing if the last one is still running. */
  async runOnce(service: Service): Promise<void> {
    if (!this.ctx.container!.running) await this.start(service);
  }

  /** SIGTERM lets the service shut down cleanly. */
  private stop(service: Service, reason: string): void {
    console.log(`${service.name}: ${reason}, stopping`);
    this.watch(service);
    this.stopping = true;
    this.ctx.container!.signal(SIGTERM);
  }

  private async start(service: Service): Promise<void> {
    const container = this.ctx.container!;
    const env: Record<string, string> = { PORT: String(service.port) };
    for (const key of service.keys) if (this.env[key]) env[key] = this.env[key]!;

    this.watching = false;
    this.stopping = false;
    // enableInternet: IMAP, Redis and MongoDB are plain TCP, which is blocked without it.
    container.start({
      image: container.images.base,
      instance: service.instance,
      entrypoint: service.entrypoint,
      enableInternet: true,
      env,
    });
    await this.ctx.storage.put('started-with', await this.fingerprint(service));
    console.log(`${service.name}: started`);
    await container.setInactivityTimeout(INACTIVITY_MS);
    this.watch(service);
  }

  private watch(service: Service): void {
    if (this.watching) return;
    this.watching = true;
    this.ctx.waitUntil(
      this.ctx.container!
        .monitor()
        .then(() => console.log(`${service.name}: exited`))
        .catch((err: Error) =>
          this.stopping ? console.log(`${service.name}: stopped`) : console.error(`${service.name}: failed: ${err.message}`),
        )
        .finally(() => (this.watching = false)),
    );
  }

  /** A hash only: secret values are never written to storage. */
  private async fingerprint(service: Service): Promise<string> {
    const parts = [this.ctx.container!.images.base, ...service.keys.map((key) => this.env[key] ?? '')];
    const digest = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(JSON.stringify(parts)));
    return [...new Uint8Array(digest)].map((b) => b.toString(16).padStart(2, '0')).join('');
  }
}

export class EmailReader extends ServiceHost {}
export class AttachmentReader extends ServiceHost {}

// Keep GOMEMLIMIT in wrangler.jsonc at about 75% of memoryMib. Changing it is also
// what restarts running containers: a size change alone does not.
const HALF_GB = { vcpu: 0.25, memoryMib: 500, diskMb: 2000 };

const emailReader: Service = { name: 'email-reader', keys: EMAIL_READER, port: 8080, instance: HALF_GB };
const attachmentReader: Service = { name: 'attachment-reader', keys: ATTACHMENT_READER, port: 8081, instance: HALF_GB };
const mailboxSync: Service = {
  ...emailReader,
  name: 'email-reader-sync',
  instance: 'lite',
  entrypoint: ['/bin/email-reader', '--sync-once'],
};

export default {
  async scheduled(event: ScheduledController, env: Env): Promise<void> {
    if (event.cron !== KEEP_ALIVE) {
      await env.EMAIL_READER.getByName('sync').runOnce(mailboxSync);
      return;
    }
    // Settled, so that one service failing to start does not hold back the other.
    const results = await Promise.allSettled([
      env.EMAIL_READER.getByName('main').runWhenAwake(emailReader),
      env.ATTACHMENT_READER.getByName('main').runForQueue(attachmentReader, env.SQS_INPUT_QUEUE_URL),
    ]);
    for (const r of results) if (r.status === 'rejected') console.error(String(r.reason));
  },
} satisfies ExportedHandler<Env>;
