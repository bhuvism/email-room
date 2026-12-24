/**
 * Decides when a queue-driven container should run. Containers are billed for
 * memory while they run, busy or not, so an idle one is stopped.
 */
import { AwsClient } from 'aws4fetch';

export const IDLE_MS = 5 * 60 * 1000;

export interface QueueAccess { url: string; region: string; accessKeyId: string; secretAccessKey: string }

/** Messages waiting, delayed or being handled right now. */
export async function queueDepth(q: QueueAccess, send?: typeof fetch): Promise<number> {
  const aws = new AwsClient({
    accessKeyId: q.accessKeyId, secretAccessKey: q.secretAccessKey, region: q.region, service: 'sqs', retries: 2,
  });
  const names = ['ApproximateNumberOfMessages', 'ApproximateNumberOfMessagesNotVisible', 'ApproximateNumberOfMessagesDelayed'];
  const request = await aws.sign(new URL(q.url).origin, {
    method: 'POST',
    headers: { 'Content-Type': 'application/x-amz-json-1.0', 'X-Amz-Target': 'AmazonSQS.GetQueueAttributes' },
    body: JSON.stringify({ QueueUrl: q.url, AttributeNames: names }),
    signal: AbortSignal.timeout(10_000),
  });
  const res = await (send ?? fetch)(request);
  if (!res.ok) throw new Error(`queue check failed: HTTP ${res.status}`);
  const { Attributes = {} } = (await res.json()) as { Attributes?: Record<string, string> };
  const counts = names.map((name) => Number(Attributes[name]));
  if (counts.some(Number.isNaN)) throw new Error('queue check failed: unexpected reply');
  return counts.reduce((sum, n) => sum + n, 0);
}

export interface Decision { action: 'start' | 'stop' | 'none'; idleSince: number | null }

/**
 * `depth` is null when the queue could not be checked. That counts as work:
 * running for nothing costs a little, leaving messages unread is worse.
 */
export function decide(s: { running: boolean; depth: number | null; idleSince: number | null; now: number }): Decision {
  if (s.depth !== 0) return { action: s.running ? 'none' : 'start', idleSince: null };
  if (!s.running) return { action: 'none', idleSince: null };
  const idleSince = s.idleSince ?? s.now;
  return { action: s.now - idleSince >= IDLE_MS ? 'stop' : 'none', idleSince };
}
