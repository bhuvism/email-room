/**
 * Stores the attachments of one email, then passes them on. It is kept apart from the analysis,
 * so that a slow or broken analysis never delays this: an email can be deleted from its mailbox
 * at any time, and then its attachments are gone.
 *
 * As a workflow it survives crashes and deploys: a step that is done is never done again, and one
 * that fails is tried again by itself. Every step can safely run twice.
 */
import { MINUTE, PATIENT, STEP, type StepSettings, type StoredFile, type Steps } from './workflow-steps.ts';

/** What email-reader sends (SQSEmailMessage in internal/shared/models). Only its ID matters here. */
export interface Email { mongo_id: string; [more: string]: unknown }
export type Stored = { ok: true; sendOn: boolean; files: StoredFile[] } | { ok: false; reason: string };

/** What this workflow needs. Throwing means: worth trying again. */
export interface StoreWorld {
  store(email: Email): Promise<Stored>;
  /** Starts what comes after storing. Another service that needs the files would be started here too. */
  passOn(email: string, files: StoredFile[]): Promise<void>;
  saveFailure(email: string, reason: string): Promise<void>;
}

export const STORE_TIMEOUT_MS = 30 * MINUTE;
const STORE_STEP: StepSettings = { retries: PATIENT, timeout: STORE_TIMEOUT_MS };

export async function storeEmail(email: Email, world: StoreWorld, step: Steps): Promise<void> {
  const id = email.mongo_id;
  const fail = async (reason: string): Promise<never> => {
    await step.do('note the failure', STEP, () => world.saveFailure(id, reason));
    throw new Error(reason);
  };

  const stored = await step.do('store attachments', STORE_STEP, () => world.store(email))
    .catch((err: Error): Stored => ({ ok: false, reason: err.message }));
  if (!stored.ok) return fail(`attachments not stored: ${stored.reason}`);
  if (!stored.sendOn || stored.files.length === 0) return;

  const problem = await step.do('start the analysis', STEP, () => world.passOn(id, stored.files)).then(() => null, (err: Error) => err.message);
  if (problem !== null) await fail(`attachments stored, analysis not started: ${problem}`);
}
