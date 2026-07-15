import assert from 'node:assert/strict';
import type { TranscriptionSegment } from './segment-publisher';
import { SpeakerStreamManager } from './speaker-streams';
import {
  TranscriptionClient,
  isTranscriptionUnavailableError,
} from './transcription-client';
import {
  TeamsCaptionFallback,
  TeamsCaptionFallbackBinding,
  publishSessionEndAfterCaptionCleanup,
} from './teams-caption-fallback';

type AsyncTest = () => Promise<void>;
const tests: Array<[string, AsyncTest]> = [];

function test(name: string, fn: AsyncTest): void {
  tests.push([name, fn]);
}

class FakeClock {
  nowMs = 0;
  private nextId = 1;
  private timers = new Map<number, { at: number; callback: (...args: unknown[]) => void; args: unknown[] }>();

  readonly setTimeoutFn = ((callback: (...args: unknown[]) => void, delay = 0, ...args: unknown[]) => {
    const id = this.nextId++;
    this.timers.set(id, { at: this.nowMs + delay, callback, args });
    return id as unknown as ReturnType<typeof setTimeout>;
  }) as typeof setTimeout;

  readonly clearTimeoutFn = ((handle: ReturnType<typeof setTimeout>) => {
    this.timers.delete(handle as unknown as number);
  }) as typeof clearTimeout;

  advance(ms: number): void {
    const target = this.nowMs + ms;
    while (true) {
      const due = [...this.timers.entries()]
        .filter(([, timer]) => timer.at <= target)
        .sort((a, b) => a[1].at - b[1].at || a[0] - b[0])[0];
      if (!due) break;
      const [id, timer] = due;
      this.timers.delete(id);
      this.nowMs = timer.at;
      timer.callback(...timer.args);
    }
    this.nowMs = target;
  }

  pendingTimers(): number {
    return this.timers.size;
  }
}

class FakePublisher {
  readonly segments: TranscriptionSegment[] = [];
  readonly events: string[] = [];

  async publishTranscript(_speaker: string, confirmed: TranscriptionSegment[], _pending: TranscriptionSegment[]): Promise<void> {
    this.segments.push(...confirmed);
    this.events.push(...confirmed.map(segment => `transcript:${segment.segment_id}`));
  }
}

function createFallback(clock: FakeClock, publisher: FakePublisher, idleTimeoutMs = 2000): TeamsCaptionFallback {
  return new TeamsCaptionFallback({
    sessionUid: 'session-123',
    sessionStartMs: () => 10000,
    publisher,
    idleTimeoutMs,
    language: 'auto',
    now: () => clock.nowMs,
    setTimeoutFn: clock.setTimeoutFn,
    clearTimeoutFn: clock.clearTimeoutFn,
  });
}

function successResponse(): Response {
  return new Response(JSON.stringify({
    text: 'overlapping whisper text',
    language: 'en',
    duration: 2,
    segments: [{ start: 0, end: 2, text: 'overlapping whisper text' }],
  }), { status: 200, headers: { 'content-type': 'application/json' } });
}

async function submit(manager: SpeakerStreamManager, speakerId: string): Promise<void> {
  await (manager as unknown as { trySubmit(id: string): Promise<void> }).trySubmit(speakerId);
}

test('deduplicates exact repeats, replaces prefix growth, and finalizes on speaker change', async () => {
  const clock = new FakeClock();
  const publisher = new FakePublisher();
  const fallback = createFallback(clock, publisher);

  assert.equal(fallback.handleCaption('Alice', 'healthy text', 10100), false);
  fallback.setEnabled(true);
  assert.equal(fallback.handleCaption('Alice', 'hello', 10100), true);
  assert.equal(fallback.handleCaption('Alice', 'hello', 10150), false);
  assert.equal(fallback.handleCaption('Alice', 'hello world', 10200), true);
  assert.equal(fallback.handleCaption('Bob', 'good morning', 10300), true);
  await fallback.waitForIdle();

  assert.equal(publisher.segments.length, 1);
  const alice = publisher.segments[0];
  assert.equal(alice.speaker, 'Alice');
  assert.equal(alice.text, 'hello world');
  assert.equal(alice.caption_text, 'hello world');
  assert.equal(alice.source, 'caption');
  assert.equal(alice.speaker_source, 'caption');
  assert.equal(alice.completed, true);
  assert.equal(alice.language, 'und');
  assert.equal(alice.start, 0.1);
  assert.equal(alice.end, 0.2);
  assert.match(alice.segment_id!, /^caption:session-123:/);

  clock.advance(2000);
  await fallback.waitForIdle();
  assert.equal(publisher.segments.length, 2, 'Bob finalized on idle');
  assert.notEqual(publisher.segments[0].segment_id, publisher.segments[1].segment_id);
  await fallback.cleanup();
});

test('exact polling repeats do not postpone fake-timer idle finalization', async () => {
  const clock = new FakeClock();
  const publisher = new FakePublisher();
  const fallback = createFallback(clock, publisher, 1000);
  fallback.setEnabled(true);
  fallback.handleCaption('Alice', 'unchanged', 10000);
  clock.advance(900);
  fallback.handleCaption('Alice', 'unchanged', 10900);
  clock.advance(100);
  await fallback.waitForIdle();
  assert.equal(publisher.segments.length, 1);
  assert.equal(publisher.segments[0].text, 'unchanged');
  assert.ok(
    publisher.segments[0].end - publisher.segments[0].start >= 0.001,
    'collector-persistable captions must never be zero length',
  );
  await fallback.cleanup();
});

test('seeds only a healthy-mode caption mapped to the failed ASR audio window', async () => {
  const clock = new FakeClock();
  clock.nowMs = 11000;
  const publisher = new FakePublisher();
  const fallback = createFallback(clock, publisher, 1000);

  assert.equal(fallback.handleCaption('Alice', 'before request window', 10100), false);
  assert.equal(fallback.handleCaption('Bob', 'failed request caption', 10500), false);
  fallback.setEnabled(true);
  assert.equal(
    fallback.recoverFailedAsrCaption('Alice', 10200, 11000),
    false,
    'stale healthy caption is not replayed',
  );
  assert.equal(fallback.recoverFailedAsrCaption('Bob', 10200, 11000), true);
  clock.advance(1000);
  await fallback.waitForIdle();

  assert.equal(publisher.segments.length, 1);
  assert.equal(publisher.segments[0].speaker, 'Bob');
  assert.equal(publisher.segments[0].text, 'failed request caption');
  assert.ok(publisher.segments[0].end > publisher.segments[0].start);
  await fallback.cleanup();
});

test('explicit flush finalizes the active utterance without waiting for idle', async () => {
  const clock = new FakeClock();
  const publisher = new FakePublisher();
  const fallback = createFallback(clock, publisher, 5000);
  fallback.setEnabled(true);
  fallback.handleCaption('Dana', 'flush me now', 10400);
  await fallback.flush();
  assert.equal(publisher.segments.length, 1);
  assert.equal(publisher.segments[0].text, 'flush me now');
  assert.equal(clock.pendingTimers(), 0);
  await fallback.cleanup();
});

test('cleanup flushes before session_end, cancels timers, and disables future publication', async () => {
  const clock = new FakeClock();
  const publisher = new FakePublisher();
  const fallback = createFallback(clock, publisher);
  fallback.setEnabled(true);
  fallback.handleCaption('Carol', 'pending at cleanup', 10500);

  await publishSessionEndAfterCaptionCleanup(null, fallback, async () => {
    publisher.events.push('session_end');
  });

  assert.deepEqual(publisher.events, [
    'transcript:caption:session-123:000000',
    'session_end',
  ]);
  assert.equal(clock.pendingTimers(), 0);
  assert.equal(fallback.handleCaption('Carol', 'must not leak', 11000), false);
  assert.equal(publisher.segments.length, 1);
});

test('breaker binding publishes one coalesced outage caption and suppresses overlapping recovery audio', async () => {
  const clock = new FakeClock();
  clock.nowMs = 10000;
  const publisher = new FakePublisher();
  let fetchCalls = 0;
  const client = new TranscriptionClient({
    serviceUrl: 'http://asr.invalid',
    maxRetries: 0,
    circuitFailureThreshold: 1,
    circuitCooldownMs: 1000,
    now: () => clock.nowMs,
    fetchFn: (async () => {
      fetchCalls++;
      return fetchCalls === 1
        ? new Response('', { status: 503 })
        : successResponse();
    }) as typeof fetch,
  });
  const manager = new SpeakerStreamManager({
    sampleRate: 10,
    minAudioDuration: 1,
    submitInterval: 3600,
    outageRetentionDurationSec: 2,
    now: () => clock.nowMs,
    canSubmit: () => client.getReadiness().canAttempt,
  });
  const fallback = new TeamsCaptionFallback({
    sessionUid: 'integration-session',
    sessionStartMs: () => 10000,
    publisher,
    idleTimeoutMs: 2000,
    now: () => clock.nowMs,
    setTimeoutFn: clock.setTimeoutFn,
    clearTimeoutFn: clock.clearTimeoutFn,
  });
  const binding = new TeamsCaptionFallbackBinding({
    transcriptionClient: client,
    speakerManager: manager,
    fallback,
  });
  manager.addSpeaker('teams-Alice', 'Alice');
  let acceptedAudioResults = 0;
  manager.onSegmentReady = async (speakerId, _speakerName, audio, context) => {
    try {
      const result = await client.transcribe(audio);
      const lastSegment = result.segments[result.segments.length - 1];
      if (manager.handleTranscriptionResult(
        speakerId,
        result.text,
        lastSegment?.end,
        result.segments,
        context,
      )) {
        acceptedAudioResults++;
      }
    } catch (error) {
      if (isTranscriptionUnavailableError(error)) {
        manager.handleTranscriptionUnavailable(speakerId, context);
        return;
      }
      manager.handleTranscriptionResult(speakerId, '', undefined, undefined, context);
    }
  };

  manager.feedAudio('teams-Alice', new Float32Array(20));
  await submit(manager, 'teams-Alice');
  assert.equal(client.getCircuitState(), 'open');
  assert.equal(binding.isFallbackActive(), true);
  assert.equal(manager.getBufferStats('teams-Alice')?.totalSamples, 0, 'outage boundary reset pre-caption audio');

  fallback.handleCaption('Alice', 'hello', 10100);
  fallback.handleCaption('Alice', 'hello', 10150);
  fallback.handleCaption('Alice', 'hello from Teams', 10200);

  // Buffer audio only for the availability probe. Recovery resets it before
  // the successful response can enter the Whisper publication path.
  manager.feedAudio('teams-Alice', new Float32Array(20));
  clock.advance(1000);
  await submit(manager, 'teams-Alice');
  await fallback.waitForIdle();

  assert.equal(client.getCircuitState(), 'closed');
  assert.equal(binding.isFallbackActive(), false);
  assert.equal(fetchCalls, 2);
  assert.equal(acceptedAudioResults, 0, 'overlapping half-open Whisper result was stale after recovery reset');
  assert.equal(publisher.segments.length, 1);
  assert.equal(publisher.segments[0].text, 'hello from Teams');
  assert.equal(publisher.segments[0].source, 'caption');

  fallback.handleCaption('Alice', 'healthy callback ignored', 12000);
  await fallback.waitForIdle();
  assert.equal(publisher.segments.length, 1, 'healthy ASR mode publishes no native captions');

  await binding.cleanup();
  manager.removeAll();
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
  console.log(`TeamsCaptionFallback: ${passed}/${tests.length} passed`);
}

void main().catch(error => {
  console.error(error);
  process.exitCode = 1;
});
