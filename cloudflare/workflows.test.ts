import assert from 'node:assert/strict';
import test from 'node:test';
import { analyseEmail, type AnalysisWorld } from './analysis-workflow.ts';
import { services, startOnce } from './services.ts';
import { storeEmail, type Stored, type StoreWorld } from './store-workflow.ts';

const file = (id: string) => ({ id, bucket: 'b', key: `k/${id}` });
const stored = (...ids: string[]): Stored => ({ ok: true, sendOn: true, files: ids.map(file) });

/** Stands in for a workflow's step, and notes what it was asked. */
function steps() {
  const names: string[] = [];
  const sleeps: number[] = [];
  const step = {
    // A real step stores its result, so it has to survive being written down.
    do: async <T,>(name: string, _: unknown, work: () => Promise<T>): Promise<T> => { names.push(name); const r = await work(); return r === undefined ? r : JSON.parse(JSON.stringify(r)) as T; },
    sleep: async (name: string, ms: number) => { names.push(name); sleeps.push(ms); },
  };
  const finish = async (run: Promise<void>): Promise<string | null> => {
    const error = await run.then(() => null, (err: Error) => err.message);
    assert.equal(new Set(names).size, names.length, `two steps have the same name: ${names}`);
    return error;
  };
  return { step, names, sleeps, finish };
}

async function store(first: Stored | Error, broken: Partial<StoreWorld> = {}) {
  const log: string[] = [];
  const { step, names, finish } = steps();
  const world: StoreWorld = {
    store: async () => { if (first instanceof Error) throw first; return first; },
    passOn: async (email, files) => void log.push(`pass on ${email} ${files.map((f) => f.id)}`),
    saveFailure: async (_, reason) => void log.push(`failure ${reason}`),
    ...broken,
  };
  return { error: await finish(storeEmail({ mongo_id: 'm1' }, world, step)), log, names };
}

/** Analyses one email. `states` lists what each question about a file is answered. */
async function analyse(ids: string[], states: Record<string, string[]> = {}, broken: Partial<AnalysisWorld> = {}) {
  const log: string[] = [];
  const forgotten: string[] = [];
  const { step, names, sleeps, finish } = steps();
  let jobs = 0;
  const world: AnalysisWorld = {
    send: async (f) => { log.push(`send ${f.id}`); return `${f.id}#${++jobs}`; },
    state: async (job) => states[job.split('#')[0]!]?.shift() ?? 'done',
    saveResult: async (_, f, job) => void log.push(`result ${f} of ${job}`),
    forget: async (list) => void forgotten.push(...list),
    saveError: async (_, f, error) => void log.push(`error ${f} ${error}`),
    ...broken,
  };
  return { error: await finish(analyseEmail({ mongo_id: 'm1', files: ids.map(file) }, world, step, () => 0)), log, sleeps, names, forgotten };
}

test('stored files are passed on', async () => {
  assert.deepEqual(await store(stored('a', 'b')), { error: null, log: ['pass on m1 a,b'], names: ['store attachments', 'start the analysis'] });
});

test('without files, or with sending on switched off, nothing is passed on', async () => {
  assert.deepEqual((await store(stored())).names, ['store attachments']);
  assert.deepEqual((await store({ ok: true, sendOn: false, files: [file('a')] })).log, []);
});

test('an email that cannot be stored or passed on is marked and shows as failed', async () => {
  for (const first of [new Error('mail server down'), { ok: false, reason: 'mail server down' } as const]) {
    const reason = 'attachments not stored: mail server down';
    assert.deepEqual(await store(first), { error: reason, log: [`failure ${reason}`], names: ['store attachments', 'note the failure'] });
  }
  const { log, error } = await store(stored('a'), { passOn: async () => { throw new Error('down'); } });
  assert.deepEqual([log, error], [['failure attachments stored, analysis not started: down'], 'attachments stored, analysis not started: down']);
});

test('a workflow that exists already is not started again', async () => {
  const answer = (code?: number) => ({ createBatch: async () => ({ created: [], errors: code ? [{ index: 0, code, message: 'why' }] : [] }) }) as unknown as Workflow<object>;
  await startOnce(answer(), 'm1', {});
  await startOnce(answer(10405), 'm1', {});
  await assert.rejects(startOnce(answer(10001), 'm1', {}), /10001 why/);
});

test('every file is sent, waited for and saved once', async () => {
  const { log, error, names, forgotten } = await analyse(['a', 'b'], { a: ['busy', 'done'] });
  assert.deepEqual([forgotten, names.at(-1)], [['b#2', 'a#1'], 'forget the jobs']);
  assert.equal(error, null);
  assert.deepEqual(log, ['send a', 'send b', 'result b of b#2', 'result a of a#1']);
  assert.equal(names.filter((n) => n.startsWith('ask')).length, 2); // one step for all files together
});

test('a file that cannot be read is recorded and not sent again', async () => {
  assert.deepEqual((await analyse(['a', 'b'], { a: ['unreadable'] })).log, ['send a', 'send b', 'error a unreadable', 'result b of b#2']);
});

test('a job that failed for another reason is sent once more', async () => {
  assert.deepEqual((await analyse(['a'], { a: ['failed', 'done'] })).log, ['send a', 'send a', 'result a of a#2']);
  assert.deepEqual((await analyse(['a'], { a: ['failed', 'job_not_found'] })).log, ['send a', 'send a', 'error a job_not_found']);
});

test('when the daily allowance is used up, the file waits for the next day', async () => {
  const { log, sleeps } = await analyse(['a', 'b'], { a: ['quota', 'done'], b: ['busy', 'done'] });
  assert.deepEqual(log, ['send a', 'send b', 'result b of b#2', 'send a', 'result a of a#3']);
  assert.ok(sleeps.includes(24 * 60 * 60_000 + 60_000));
  assert.equal((await analyse(['a'], { a: Array(9).fill('quota') })).log.at(-1), 'error a quota');
});

test('a service that does not answer is asked again later, for that file only', async () => {
  let asks = 0;
  const { log, error } = await analyse(['a', 'b'], {}, { state: async (job) => { if (job === 'a#1' && ++asks < 50) throw new Error('down'); return 'done'; } });
  assert.deepEqual([log, error], [['send a', 'send b', 'result b of b#2', 'result a of a#1'], null]);
});

test('it stops asking in the end', async () => {
  const { log, error } = await analyse(['a'], { a: Array(1000).fill('busy') });
  assert.deepEqual([log, error], [['send a', 'error a no_answer'], null]);
});

test('one file that cannot be sent or saved does not stop the others', async () => {
  const unsent = await analyse(['a', 'b'], {}, { send: async (f) => { if (f.id === 'a') throw new Error('down'); return 'b#1'; } });
  assert.deepEqual([unsent.log, unsent.error], [['error a not_sent', 'result b of b#1'], null]);
  const done: string[] = [];
  const unsaved = await analyse(['a', 'b'], {}, { saveResult: async (_, f) => { if (f === 'a') throw new Error('no database'); done.push(f); } });
  assert.deepEqual(done, ['b']);
  assert.match(unsaved.error!, /a: no database/);
  assert.deepEqual(unsaved.forgotten, []); // so the result can still be fetched
});

test('the services are called as they expect', async () => {
  const calls: string[] = [];
  const service = (name: string, answer: (path: string, method: string) => Response) => ({
    fetch: async (url: RequestInfo | URL, init?: RequestInit) => {
      const path = new URL(String(url)).pathname, method = init?.method ?? 'GET';
      calls.push(`${name} ${method} ${path} ${init?.body ?? ''}`.trim());
      return answer(path, method);
    },
  }) as unknown as Fetcher;
  let status = 204;
  const reader = service('reader', (path) => (path === '/emails/store' ? Response.json({ send_on: true, files: [file('a')] }) : status === 204 ? new Response(null, { status }) : Response.json({ error: 'bad_result' }, { status })));
  const ai = service('ai', (path, method) => (method === 'POST' ? Response.json({ job: 'j1', state: 'waiting' }, { status: 202 }) : method === 'DELETE' ? new Response(null, { status: 204 }) : path === '/jobs/gone' ? Response.json({ error: 'not_found' }, { status: 404 }) : Response.json({ state: 'done', result: { pageCount: 1 } })));
  const world = services(reader, ai);

  assert.deepEqual(await world.store({ mongo_id: 'm1' }), stored('a'));
  assert.equal(await world.send(file('a')), 'j1');
  assert.equal(await world.state('j1'), 'done');
  assert.equal(await world.state('gone'), 'job_not_found');
  await world.saveResult('m1', 'a', 'j1');
  await world.forget(['j1']);
  assert.deepEqual(calls.splice(0), [
    'reader POST /emails/store {"mongo_id":"m1"}', 'ai POST /jobs/object {"bucket":"b","key":"k/a"}', 'ai GET /jobs/j1', 'ai GET /jobs/gone',
    'ai GET /jobs/j1', 'reader POST /emails/result {"mongo_id":"m1","file_id":"a","result":{"pageCount":1}}', 'ai DELETE /jobs/j1',
  ]);

  status = 422; // the result cannot be stored, and neither can the error here
  await assert.rejects(world.saveResult('m1', 'a', 'j1'), /bad_result/);
  assert.ok(calls.includes('reader POST /emails/result {"mongo_id":"m1","file_id":"a","error":"bad_result"}'));
});
