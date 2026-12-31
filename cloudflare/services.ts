import type { Email, Stored, StoredFile, World } from './email-workflow.ts';

type Service = Pick<Fetcher, 'fetch'>;
const JOBS = 'https://document-intelligence/jobs';

/** The real services behind a workflow. */
export function services(attachmentReader: Service, intelligence: Service): World {
  const tell = (path: string, body: unknown) =>
    attachmentReader.fetch(`http://attachment-reader/emails/${path}`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) });

  const saveError = async (email: string, file: string, error: string): Promise<void> => {
    const res = await tell('result', { mongo_id: email, file_id: file, error });
    if (!res.ok) throw await problem('attachment-reader', res);
  };

  return {
    async store(email: Email): Promise<Stored> {
      const res = await tell('store', email);
      if (res.status >= 400 && res.status < 500) return { ok: false, reason: (await problem('attachment-reader', res)).message };
      if (!res.ok) throw await problem('attachment-reader', res);
      const { send_on, files } = await res.json<{ send_on: boolean; files: StoredFile[] }>();
      return { ok: true, sendOn: send_on, files };
    },

    async send({ bucket, key }) {
      const res = await intelligence.fetch(`${JOBS}/object`, { method: 'POST', body: JSON.stringify({ bucket, key }) });
      if (!res.ok) throw await problem('document-intelligence', res);
      return (await res.json<{ job: string }>()).job;
    },

    async state(job) {
      const res = await intelligence.fetch(`${JOBS}/${job}`);
      if (res.status === 404) return 'job_not_found';
      if (!res.ok) throw await problem('document-intelligence', res);
      const { state, error } = await res.json<{ state: string; error?: string }>();
      if (state === 'failed') return error ?? 'failed';
      return state === 'done' ? 'done' : 'busy';
    },

    async saveResult(email, file, job) {
      const res = await intelligence.fetch(`${JOBS}/${job}`);
      if (!res.ok) throw await problem('document-intelligence', res);
      const { result } = await res.json<{ result?: unknown }>();
      const saved = await tell('result', { mongo_id: email, file_id: file, result });
      // The database cannot hold it, and it would be the same next time.
      if (saved.status >= 400 && saved.status < 500) await saveError(email, file, 'bad_result');
      else if (!saved.ok) throw await problem('attachment-reader', saved);
    },

    async forget(jobs) {
      await Promise.all(jobs.map(async (job) => {
        const res = await intelligence.fetch(`${JOBS}/${job}`, { method: 'DELETE' });
        if (!res.ok && res.status !== 404) throw await problem('document-intelligence', res); // 404: already gone
      }));
    },

    saveError,

    async saveFailure(email, reason) {
      const res = await tell('failed', { mongo_id: email, reason });
      if (!res.ok) throw await problem('attachment-reader', res);
    },
  };
}

async function problem(service: string, res: Response): Promise<Error> {
  const { error = 'unknown' } = await res.json<{ error?: string }>().catch(() => ({ error: 'unknown' }));
  return new Error(`${service}: HTTP ${res.status} ${error}`);
}
