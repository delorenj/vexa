import assert from 'node:assert/strict';
import {
  TranscriptionClient,
  TranscriptionHttpError,
  isTranscriptionUnavailableError,
} from './transcription-client';

type AsyncTest = () => Promise<void>;
const tests: Array<[string, AsyncTest]> = [];

function test(name: string, fn: AsyncTest): void {
  tests.push([name, fn]);
}

function jsonResponse(status = 200): Response {
  return new Response(JSON.stringify({
    text: status === 200 ? 'probe ok' : '',
    language: 'en',
    duration: 1,
    segments: [],
  }), {
    status,
    headers: { 'content-type': 'application/json' },
  });
}

async function expectUnavailable(promise: Promise<unknown>): Promise<void> {
  await assert.rejects(promise, error => {
    assert.ok(isTranscriptionUnavailableError(error));
    return true;
  });
}

test('HTTP 502 and 504 are transient request-attempt failures', async () => {
  const statuses = [502, 504];
  let fetchCalls = 0;
  const client = new TranscriptionClient({
    serviceUrl: 'http://asr.invalid',
    maxRetries: 0,
    circuitFailureThreshold: 2,
    fetchFn: (async () => {
      fetchCalls++;
      return jsonResponse(statuses.shift()!);
    }) as typeof fetch,
  });

  await expectUnavailable(client.transcribe(new Float32Array(8)));
  assert.equal(client.getCircuitState(), 'closed');
  assert.equal(client.getReadiness().transientFailureCount, 1);

  await expectUnavailable(client.transcribe(new Float32Array(8)));
  assert.equal(client.getCircuitState(), 'open');
  assert.equal(fetchCalls, 2);
});

test('breaker opens on attempt threshold and open calls neither fetch nor sleep', async () => {
  let fetchCalls = 0;
  const sleeps: number[] = [];
  const client = new TranscriptionClient({
    serviceUrl: 'http://asr.invalid',
    maxRetries: 8,
    retryDelayMs: 5,
    circuitFailureThreshold: 3,
    fetchFn: (async () => {
      fetchCalls++;
      return jsonResponse(503);
    }) as typeof fetch,
    sleep: async delay => { sleeps.push(delay); },
  });

  await expectUnavailable(client.transcribe(new Float32Array(8)));
  assert.equal(fetchCalls, 3, 'threshold counts individual request attempts');
  assert.deepEqual(sleeps, [5, 10]);
  assert.equal(client.getCircuitState(), 'open');

  await expectUnavailable(client.transcribe(new Float32Array(8)));
  assert.equal(fetchCalls, 3, 'open call must not fetch');
  assert.deepEqual(sleeps, [5, 10], 'open call must not sleep');
});

test('exactly one half-open probe runs and success closes the breaker', async () => {
  let now = 1000;
  let fetchCalls = 0;
  let resolveProbe: ((response: Response) => void) | null = null;
  const client = new TranscriptionClient({
    serviceUrl: 'http://asr.invalid',
    maxRetries: 0,
    circuitFailureThreshold: 1,
    circuitCooldownMs: 500,
    now: () => now,
    fetchFn: (async () => {
      fetchCalls++;
      if (fetchCalls === 1) return jsonResponse(503);
      return new Promise<Response>(resolve => { resolveProbe = resolve; });
    }) as typeof fetch,
  });

  await expectUnavailable(client.transcribe(new Float32Array(8)));
  now += 500;
  const probe = client.transcribe(new Float32Array(8));
  assert.equal(client.getCircuitState(), 'half_open');
  assert.equal(fetchCalls, 2);

  await expectUnavailable(client.transcribe(new Float32Array(8)));
  assert.equal(fetchCalls, 2, 'second half-open caller cannot fetch');

  assert.ok(resolveProbe);
  (resolveProbe as unknown as (response: Response) => void)(jsonResponse(200));
  const result = await probe;
  assert.equal(result.text, 'probe ok');
  assert.equal(client.getCircuitState(), 'closed');
  assert.equal(client.getReadiness().transientFailureCount, 0);
});

test('a transient half-open probe failure reopens for a fresh cooldown', async () => {
  let now = 2000;
  let fetchCalls = 0;
  const client = new TranscriptionClient({
    serviceUrl: 'http://asr.invalid',
    maxRetries: 5,
    circuitFailureThreshold: 1,
    circuitCooldownMs: 1000,
    now: () => now,
    fetchFn: (async () => {
      fetchCalls++;
      return jsonResponse(503);
    }) as typeof fetch,
  });

  await expectUnavailable(client.transcribe(new Float32Array(8)));
  const firstRetryAt = client.getReadiness().retryAt!;
  now = firstRetryAt;
  await expectUnavailable(client.transcribe(new Float32Array(8)));
  assert.equal(fetchCalls, 2, 'half-open probe gets one attempt regardless of maxRetries');
  assert.equal(client.getCircuitState(), 'open');
  assert.equal(client.getReadiness().retryAt, now + 1000);
  assert.ok(client.getReadiness().retryAt! > firstRetryAt);
});

test('network errors are transient but ordinary 4xx does not activate fallback', async () => {
  let stateChanges = 0;
  const networkClient = new TranscriptionClient({
    serviceUrl: 'http://asr.invalid',
    maxRetries: 0,
    circuitFailureThreshold: 1,
    fetchFn: (async () => { throw new Error('sensitive low-level network detail'); }) as typeof fetch,
  });
  await assert.rejects(networkClient.transcribe(new Float32Array(8)), error => {
    assert.ok(isTranscriptionUnavailableError(error));
    assert.doesNotMatch(error.message, /sensitive low-level network detail/);
    return true;
  });
  assert.equal(networkClient.getCircuitState(), 'open');

  const badRequestClient = new TranscriptionClient({
    serviceUrl: 'http://asr.invalid',
    maxRetries: 3,
    circuitFailureThreshold: 1,
    fetchFn: (async () => jsonResponse(400)) as typeof fetch,
  });
  badRequestClient.onCircuitStateChange(() => { stateChanges++; });

  await assert.rejects(
    badRequestClient.transcribe(new Float32Array(8)),
    error => error instanceof TranscriptionHttpError && error.statusCode === 400,
  );
  assert.equal(badRequestClient.getCircuitState(), 'closed');
  assert.equal(badRequestClient.getReadiness().transientFailureCount, 0);
  assert.equal(stateChanges, 0, 'non-transient 4xx cannot enable outage fallback');
});

test('reachable 4xx resets prior transient failures instead of opening on non-consecutive errors', async () => {
  const statuses = [503, 400, 503];
  const client = new TranscriptionClient({
    serviceUrl: 'http://asr.invalid',
    maxRetries: 0,
    circuitFailureThreshold: 2,
    fetchFn: (async () => jsonResponse(statuses.shift()!)) as typeof fetch,
  });

  await expectUnavailable(client.transcribe(new Float32Array(8)));
  assert.equal(client.getReadiness().transientFailureCount, 1);
  await assert.rejects(
    client.transcribe(new Float32Array(8)),
    error => error instanceof TranscriptionHttpError && error.statusCode === 400,
  );
  assert.equal(client.getReadiness().transientFailureCount, 0);
  await expectUnavailable(client.transcribe(new Float32Array(8)));
  assert.equal(client.getCircuitState(), 'closed');
  assert.equal(client.getReadiness().transientFailureCount, 1);
});

test('malformed successful responses count as transient availability failures', async () => {
  const client = new TranscriptionClient({
    serviceUrl: 'http://asr.invalid',
    maxRetries: 0,
    circuitFailureThreshold: 1,
    fetchFn: (async () => new Response('{not-json', { status: 200 })) as typeof fetch,
  });

  await expectUnavailable(client.transcribe(new Float32Array(8)));
  assert.equal(client.getCircuitState(), 'open');
});

async function main(): Promise<void> {
  let passed = 0;
  for (const [name, fn] of tests) {
    try {
      await fn();
      console.log(`PASS ${name}`);
      passed++;
    } catch (error) {
      console.error(`FAIL ${name}`);
      throw error;
    }
  }
  console.log(`TranscriptionClient: ${passed}/${tests.length} passed`);
}

void main().catch(error => {
  console.error(error);
  process.exitCode = 1;
});
