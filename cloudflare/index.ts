/**
 * Runs email ingestion on Cloudflare Containers. email-reader always runs: a cron trigger
 * checks every minute that it does. Another runs the mailbox sync three times a day.
 * email-reader hands each email with attachments to a workflow that stores them
 * (store-workflow.ts), and that starts another to analyse them (analysis-workflow.ts).
 * Their calls start attachment-reader when it is needed.
 */
import { DurableObject, WorkerEntrypoint, WorkflowEntrypoint, type WorkflowEvent, type WorkflowStep } from 'cloudflare:workers';
import { analyseEmail, type Analysis } from './analysis-workflow.ts';
import { decide, queueDepth } from './queue-gate.ts';
import { services, startOnce } from './services.ts';
import { STORE_TIMEOUT_MS, storeEmail, type Email } from './store-workflow.ts';
import type { Steps } from './workflow-steps.ts';

const KEEP_ALIVE = '* * * * *';
const INACTIVITY_MS = 6 * 60 * 60 * 1000; // the platform maximum; renewed by every cron run
const SIGTERM = 15;
const START_TIMEOUT_MS = 2 * 60 * 1000;
/** Inside a container only: an address set aside for documentation, so it can never be a real server. */
const DOOR_ADDRESS = '192.0.2.1:80';

const SHARED = [
  'ENV', 'REDIS_URL', 'MONGO_URI', 'MONGO_DB_NAME', 'MONGO_MAX_POOL_SIZE',
  'AWS_REGION', 'AWS_ACCESS_KEY_ID', 'AWS_SECRET_ACCESS_KEY', 'GOMEMLIMIT',
] as const;

const EMAIL_READER = [...SHARED, 'HANDOFF', 'SQS_QUEUE_URL', 'MAX_WORKERS', 'MAX_PROCESSORS', 'MAX_BODY_BYTES'] as const;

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
  EMAILS: Workflow<Email>;
  ANALYSIS: Workflow<Analysis>;
  INTELLIGENCE: Fetcher;
} & Partial<Record<Setting, string>>;

interface Service {
  name: string;
  keys: readonly Setting[];
  port: number;
  health: string;
  /** Whether it hands emails on. */
  door?: boolean;
  instance: 'lite' | 'basic' | { vcpu: number; memoryMib: number; diskMb: number };
  /** Replaces the image's entrypoint, for one-off jobs. */
  entrypoint?: string[];
}

class ServiceHost extends DurableObject<Env> {
  private watching = false;
  private stopping = false;
  private starting?: Promise<void>;
  private doorOpen = false;
  /** Calls the container is working on. */
  private calls = 0;

  /** Passes a call to the container, starting it first if needed. */
  protected async call(service: Service, path: string, request: Request): Promise<Response> {
    this.calls++;
    try {
      const body = await request.arrayBuffer();
      await this.waitUntilReady(service);
      const res = await this.ctx.container!.getTcpPort(service.port).fetch(`http://container${path}`, {
        method: request.method, headers: { 'Content-Type': 'application/json' }, body, signal: AbortSignal.timeout(STORE_TIMEOUT_MS),
      });
      return new Response(res.status === 204 ? null : await res.arrayBuffer(), { status: res.status, headers: { 'Content-Type': 'application/json' } });
    } catch (err) {
      console.error(`${service.name}: ${path}: ${(err as Error).message}`);
      return Response.json({ error: 'unavailable' }, { status: 503 });
    } finally {
      this.calls--;
      await this.ctx.storage.put('idle-since', null);
    }
  }

  private async waitUntilReady(service: Service): Promise<void> {
    const deadline = Date.now() + START_TIMEOUT_MS;
    while (Date.now() < deadline) {
      // One that is shutting down has to exit before it can be started again.
      if (!(this.stopping && this.ctx.container!.running)) {
        await this.keepRunning(service);
        if (!this.stopping && (await this.isHealthy(service))) return;
      }
      await new Promise((resolve) => setTimeout(resolve, 1000));
    }
    throw new Error('container did not become ready');
  }

  private async isHealthy({ port, health }: Service): Promise<boolean> {
    try {
      const res = await this.ctx.container!.getTcpPort(port).fetch(`http://container${health}`, { signal: AbortSignal.timeout(5000) });
      await res.body?.cancel();
      return res.ok;
    } catch {
      return false;
    }
  }

  /** Runs the container while it has calls or its queue has work, and stops it after a quiet spell. */
  async runForWork(service: Service, url: string | undefined): Promise<void> {
    const container = this.ctx.container!;
    const queued = !url ? 0 : await queueDepth({
      url, region: this.env.AWS_REGION ?? '',
      accessKeyId: this.env.AWS_ACCESS_KEY_ID ?? '', secretAccessKey: this.env.AWS_SECRET_ACCESS_KEY ?? '',
    }).catch((err: Error) => {
      console.error(`${service.name}: ${err.message}`);
      return null;
    });
    const before = (await this.ctx.storage.get<number>('idle-since')) ?? null;
    const depth = queued === null ? null : queued + this.calls;
    const { action, idleSince } = decide({ running: container.running, depth, idleSince: before, now: Date.now() });
    if (idleSince !== before) await this.ctx.storage.put('idle-since', idleSince);

    if (action === 'stop' && this.calls === 0) this.stop(service, 'no more work'); // a call may have come in just now
    else if (action === 'start' || container.running) await this.keepRunning(service);
  }

  /** Makes sure the container runs. Shared by callers that overlap, so the container is never started twice. */
  keepRunning(service: Service): Promise<void> {
    return (this.starting ??= this.startOrRenew(service).finally(() => (this.starting = undefined)));
  }

  /** Starts the container if it is down, and replaces it if the image or a setting changed. */
  private async startOrRenew(service: Service): Promise<void> {
    const container = this.ctx.container!;
    if (container.running) {
      if ((await this.ctx.storage.get('started-with')) === (await this.fingerprint(service))) {
        await container.setInactivityTimeout(INACTIVITY_MS);
        await this.openDoor(service);
        this.watch(service);
      } else if (!this.stopping) {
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
    if (service.door && this.env.HANDOFF === 'workflow') env.HANDOFF_URL = `http://${DOOR_ADDRESS}/`;
    for (const key of service.keys) if (this.env[key]) env[key] = this.env[key]!;

    this.watching = false;
    this.stopping = false;
    this.doorOpen = false;
    // enableInternet: IMAP, Redis and MongoDB are plain TCP, which is blocked without it.
    container.start({
      image: container.images.base,
      instance: service.instance,
      entrypoint: service.entrypoint,
      enableInternet: true,
      env,
    });
    await this.openDoor(service);
    await this.ctx.storage.put('started-with', await this.fingerprint(service));
    console.log(`${service.name}: started`);
    await container.setInactivityTimeout(INACTIVITY_MS);
    this.watch(service);
  }

  /** Lets the container hand emails to EmailDoor. Done again if this object was restarted meanwhile. */
  private async openDoor(service: Service): Promise<void> {
    if (!service.door || this.doorOpen) return;
    await this.ctx.container!.interceptOutboundHttp(DOOR_ADDRESS, (this.ctx.exports as unknown as { EmailDoor: Fetcher }).EmailDoor);
    this.doorOpen = true;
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

export class AttachmentReader extends ServiceHost {
  /** Only a workflow calls this. */
  override fetch(request: Request): Promise<Response> {
    return this.call(attachmentReader, `/services/email-attachment/api/v1${new URL(request.url).pathname}`, request);
  }
}

/**
 * What answers when email-reader calls DOOR_ADDRESS: it starts one workflow per email. The
 * workflow has the ID of the email, so an email that is sent twice is still handled once.
 * Nothing outside the container can reach this.
 */
export class EmailDoor extends WorkerEntrypoint<Env> {
  override async fetch(request: Request): Promise<Response> {
    const email = await request.json<Email>().catch(() => null);
    if (typeof email?.mongo_id !== 'string' || !/^[0-9a-f]{24}$/.test(email.mongo_id)) return Response.json({ error: 'bad_request' }, { status: 400 });
    try {
      await startOnce(this.env.EMAILS, email.mongo_id, email);
    } catch (err) {
      console.error(`email ${email.mongo_id}: ${(err as Error).message}`);
      return Response.json({ error: 'unavailable' }, { status: 503 });
    }
    return Response.json({ workflow: email.mongo_id }, { status: 202 });
  }
}

const servicesOf = (env: Env) => services(env.ATTACHMENT_READER.getByName('main'), env.INTELLIGENCE);

export class EmailWorkflow extends WorkflowEntrypoint<Env, Email> {
  override async run(event: Readonly<WorkflowEvent<Email>>, step: WorkflowStep): Promise<void> {
    const passOn = (id: string, files: Analysis['files']) => startOnce(this.env.ANALYSIS, id, { mongo_id: id, files });
    await storeEmail(event.payload, { ...servicesOf(this.env), passOn }, step as unknown as Steps);
  }
}

export class AnalysisWorkflow extends WorkflowEntrypoint<Env, Analysis> {
  override async run(event: Readonly<WorkflowEvent<Analysis>>, step: WorkflowStep): Promise<void> {
    await analyseEmail(event.payload, servicesOf(this.env), step as unknown as Steps);
  }
}

// Keep GOMEMLIMIT in wrangler.jsonc at about 75% of memoryMib. Changing it is also
// what restarts running containers: a size change alone does not.
const HALF_GB = { vcpu: 0.25, memoryMib: 500, diskMb: 2000 };

const emailReader: Service = { name: 'email-reader', keys: EMAIL_READER, port: 8080, health: '/services/email-reader/health', door: true, instance: HALF_GB };
const attachmentReader: Service = { name: 'attachment-reader', keys: ATTACHMENT_READER, port: 8081, health: '/services/email-attachment/health', instance: HALF_GB };
const mailboxSync: Service = {
  ...emailReader,
  name: 'email-reader-sync',
  door: false, // it only copies the list of mailboxes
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
      env.EMAIL_READER.getByName('main').keepRunning(emailReader),
      env.ATTACHMENT_READER.getByName('main').runForWork(attachmentReader, env.SQS_INPUT_QUEUE_URL),
    ]);
    for (const r of results) if (r.status === 'rejected') console.error(String(r.reason));
  },
} satisfies ExportedHandler<Env>;
