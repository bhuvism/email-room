/** The parts of a workflow's step that are used here. */
export interface Steps {
  do<T>(name: string, settings: StepSettings, work: () => Promise<T>): Promise<T>;
  sleep(name: string, ms: number): Promise<void>;
}
export interface StepSettings { retries: { limit: number; delay: number; backoff: 'exponential' }; timeout: number }

export const SECOND = 1000;
export const MINUTE = 60 * SECOND;

/** Eight tries again within about two hours: long enough for a mail server or a service to come back. */
export const PATIENT = { limit: 8, delay: 30 * SECOND, backoff: 'exponential' } as const;
export const STEP: StepSettings = { retries: PATIENT, timeout: 2 * MINUTE };

/** An attachment in R2. Its ID never changes. */
export interface StoredFile { id: string; bucket: string; key: string }
