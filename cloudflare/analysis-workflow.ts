/**
 * Has document-intelligence read the stored attachments of one email, and saves the results. It
 * starts when store-workflow.ts is done and does not need the mailbox, so it can be run again at
 * any time. Every step can safely run twice.
 */
import { MINUTE, SECOND, STEP, type StoredFile, type Steps } from './workflow-steps.ts';

export interface Analysis { mongo_id: string; files: StoredFile[] }

/** What this workflow needs. Throwing means: worth trying again. */
export interface AnalysisWorld {
  /** Hands a file to document-intelligence and returns the ID of the job. */
  send(file: StoredFile): Promise<string>;
  /** "busy", "done", or why the job failed. */
  state(job: string): Promise<string>;
  /** Copies the result of a job to the database. */
  saveResult(email: string, file: string, job: string): Promise<void>;
  /** Deletes jobs whose results are saved. What is left goes by itself after a day. */
  forget(jobs: string[]): Promise<void>;
  saveError(email: string, file: string, error: string): Promise<void>;
}

const DAY = 24 * 60 * MINUTE;

/** Trying again cannot help with these. */
const FINAL = new Set(['unreadable', 'too_many_pages', 'not_found', 'too_large', 'empty', 'bad_request', 'bucket_not_allowed', 'storage_access_denied']);
const SENDS = 2;
const DAYS_OF_QUOTA = 3;
/** About five hours. */
const MAX_ASKS = 310;

/** Nobody is waiting in front of a screen, and every question costs a step. */
export const pause = (ask: number): number => (ask <= 20 ? 30 * SECOND : MINUTE);

interface Open { file: StoredFile; job: string; sends: number; days: number }

export async function analyseEmail({ mongo_id: id, files }: Analysis, world: AnalysisWorld, step: Steps, now = Date.now): Promise<void> {
  const problems: string[] = [];
  const finished: string[] = [];
  /** One file that cannot be finished does not stop the others. */
  const finish = (file: StoredFile, save: () => Promise<void>): Promise<void> =>
    step.do(`save ${file.id}`, STEP, save).catch((err: Error) => void problems.push(`${file.id}: ${err.message}`));

  const send = async (batch: (Pick<Open, 'file' | 'sends' | 'days'>)[]): Promise<Open[]> => {
    const sent = await Promise.all(batch.map(async (f): Promise<Open | null> => {
      try {
        const job = await step.do(`send ${f.file.id}, day ${f.days + 1}, try ${f.sends + 1}`, STEP, () => world.send(f.file));
        return { ...f, job, sends: f.sends + 1 };
      } catch (err) {
        console.error(`email ${id}, file ${f.file.id} not sent: ${(err as Error).message}`);
        await finish(f.file, () => world.saveError(id, f.file.id, 'not_sent'));
        return null;
      }
    }));
    return sent.filter((f) => f !== null);
  };

  let open = await send(files.map((file) => ({ file, sends: 0, days: 0 })));
  let tomorrow: Open[] = [];
  for (let ask = 1; open.length > 0 && ask <= MAX_ASKS; ask++) {
    await step.sleep(`wait ${ask}`, pause(ask));
    const asked = open;
    // No answer counts as busy: when the service is down for hours, the files wait for it.
    const states = await step.do(`ask ${ask}`, STEP, () => Promise.all(asked.map((f) => world.state(f.job).catch((err: Error) => {
      console.error(`email ${id}, job ${f.job}: ${err.message}`);
      return 'busy';
    })))).catch(() => asked.map(() => 'busy'));

    open = asked.filter((_, n) => states[n] === 'busy');
    const again: Open[] = [];
    await Promise.all(asked.map(async (f, n) => {
      const state = states[n]!;
      if (state === 'busy') return;
      if (state === 'done') {
        finished.push(f.job);
        return finish(f.file, () => world.saveResult(id, f.file.id, f.job));
      }
      console.error(`email ${id}, file ${f.file.id}, job ${f.job}: ${state}`);
      if (state === 'quota' && f.days < DAYS_OF_QUOTA) tomorrow.push(f);
      else if (!FINAL.has(state) && state !== 'quota' && f.sends < SENDS) again.push(f);
      else return finish(f.file, () => world.saveError(id, f.file.id, state));
    }));
    open.push(...(await send(again)));

    // The AI's daily allowance is used up. It is renewed at midnight UTC.
    if (open.length === 0 && tomorrow.length > 0) {
      await step.sleep(`wait for a new day after ${ask}`, DAY - (now() % DAY) + MINUTE);
      open = await send(tomorrow.map((f) => ({ ...f, sends: 0, days: f.days + 1 })));
      tomorrow = [];
    }
  }
  await Promise.all([...open, ...tomorrow].map((f) => finish(f.file, () => world.saveError(id, f.file.id, 'no_answer'))));
  if (problems.length > 0) throw new Error(`not saved: ${problems.join('; ')}`); // the jobs stay, so there is a day to look
  // A step of its own: if saving deleted the job too, it could not be repeated.
  if (finished.length > 0) await step.do('forget the jobs', STEP, () => world.forget(finished)).catch(() => {});
}
