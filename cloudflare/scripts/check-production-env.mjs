// Stops a secrets upload that would deploy a broken service. Prints no values.
import { existsSync, readFileSync } from 'node:fs';
import { parseEnv } from 'node:util';

const file = '.env.production';
if (!existsSync(file)) fail(`${file} not found; copy ${file}.example`);
const env = parseEnv(readFileSync(file, 'utf8'));
const keys = Object.keys(parseEnv(readFileSync(`${file}.example`, 'utf8')));
const empty = keys.filter((k) => !env[k]);
if (empty.length) fail(`empty in ${file}: ${empty.join(', ')}`);
for (const key of ['REDIS_URL', 'MONGO_URI']) {
  if (/localhost|127\.0\.0\.1|\[::1\]/.test(env[key])) fail(`${key} points at this machine`);
}
if (env.SQS_ENDPOINT) fail('SQS_ENDPOINT is for LocalStack only; remove it');
if (/\.upstash\.io/.test(env.REDIS_URL) && !env.REDIS_URL.startsWith('rediss://')) {
  fail('REDIS_URL must start with rediss:// (Upstash only accepts TLS)');
}
if (!env.REDIS_URL.startsWith('rediss://')) console.warn('warning: REDIS_URL is not TLS (rediss://)');
console.log(`${file} looks complete`);

function fail(message) {
  console.error(message);
  process.exit(1);
}
