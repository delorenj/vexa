import assert from 'node:assert/strict';
import {
  SpeakerOutageTrimEvent,
  SpeakerStreamManager,
  SpeakerSubmissionContext,
} from './speaker-streams';

type AsyncTest = () => Promise<void>;
const tests: Array<[string, AsyncTest]> = [];

function test(name: string, fn: AsyncTest): void {
  tests.push([name, fn]);
}

function samples(length: number, value: number): Float32Array {
  return new Float32Array(length).fill(value);
}

async function submit(manager: SpeakerStreamManager, speakerId: string): Promise<void> {
  await (manager as unknown as { trySubmit(id: string): Promise<void> }).trySubmit(speakerId);
}

test('outage release retains newest bounded window and reports deliberate trimming', async () => {
  let ready = true;
  const trims: SpeakerOutageTrimEvent[] = [];
  const submissions: Float32Array[] = [];
  const manager = new SpeakerStreamManager({
    sampleRate: 10,
    minAudioDuration: 1,
    submitInterval: 3600,
    maxBufferDuration: 30,
    outageRetentionDurationSec: 2,
    canSubmit: () => ready,
    onOutageTrim: event => trims.push(event),
  });
  manager.addSpeaker('teams-Alice', 'Alice');
  for (let value = 1; value <= 5; value++) {
    manager.feedAudio('teams-Alice', samples(10, value));
  }
  manager.onSegmentReady = async (speakerId, _speakerName, audio, context) => {
    submissions.push(audio);
    manager.handleTranscriptionUnavailable(speakerId, context);
  };

  await submit(manager, 'teams-Alice');
  assert.equal(manager.getBufferStats('teams-Alice')?.totalSamples, 20);
  assert.equal(manager.getBufferStats('teams-Alice')?.inFlight, false);
  assert.equal(trims.length, 1);
  assert.equal(trims[0].droppedSamples, 30);
  assert.equal(trims[0].retainedSamples, 20);

  // While open, new audio remains bounded without invoking the callback.
  ready = false;
  manager.feedAudio('teams-Alice', samples(10, 6));
  manager.feedAudio('teams-Alice', samples(10, 7));
  await submit(manager, 'teams-Alice');
  assert.equal(submissions.length, 1);
  assert.equal(manager.getBufferStats('teams-Alice')?.totalSamples, 20);
  assert.equal(trims.length, 2);
  assert.equal(trims[1].reason, 'circuit_unavailable');

  // Cooldown/half-open readiness lets the retained tail be submitted again.
  let halfOpenContext: SpeakerSubmissionContext | null = null;
  ready = true;
  manager.onSegmentReady = async (_speakerId, _speakerName, audio, context) => {
    submissions.push(audio);
    halfOpenContext = context;
  };
  await submit(manager, 'teams-Alice');
  assert.equal(submissions.length, 2);
  assert.equal(submissions[1].length, 20);
  assert.equal(submissions[1][0], 6, 'oldest retained sample was deliberately dropped');
  assert.equal(submissions[1][19], 7);
  assert.ok(halfOpenContext);

  manager.handleTranscriptionUnavailable('teams-Alice', halfOpenContext);
  manager.removeAll();
});

test('open readiness bypasses idle/hard-cap clearing and keeps a bounded tail', async () => {
  const manager = new SpeakerStreamManager({
    sampleRate: 10,
    minAudioDuration: 1,
    submitInterval: 3600,
    maxBufferDuration: 2,
    outageRetentionDurationSec: 3,
    canSubmit: () => false,
  });
  manager.addSpeaker('s1', 'Alice');
  manager.feedAudio('s1', samples(30, 1));
  await submit(manager, 's1');
  assert.equal(manager.getBufferStats('s1')?.totalSamples, 30, 'hard cap did not silently reset outage audio');
  manager.feedAudio('s1', samples(20, 2));
  await submit(manager, 's1');
  assert.equal(manager.getBufferStats('s1')?.totalSamples, 30, 'newest retention window stays bounded');
  manager.removeAll();
});

test('stale pre-reset response cannot release or revive a new Teams generation', async () => {
  const manager = new SpeakerStreamManager({
    sampleRate: 10,
    minAudioDuration: 1,
    submitInterval: 3600,
    outageRetentionDurationSec: 2,
  });
  manager.addSpeaker('teams-Alice', 'Alice');
  manager.feedAudio('teams-Alice', samples(20, 1));

  let oldContext: SpeakerSubmissionContext | null = null;
  manager.onSegmentReady = async (_id, _name, _audio, context) => { oldContext = context; };
  await submit(manager, 'teams-Alice');
  assert.ok(oldContext);

  manager.resetSpeaker('teams-Alice', 'caption_fallback_start');
  manager.feedAudio('teams-Alice', samples(20, 2));
  let newContext: SpeakerSubmissionContext | null = null;
  manager.onSegmentReady = async (_id, _name, _audio, context) => { newContext = context; };
  await submit(manager, 'teams-Alice');
  assert.ok(newContext);
  assert.equal(manager.getBufferStats('teams-Alice')?.inFlight, true);

  let confirmed = 0;
  manager.onSegmentConfirmed = () => { confirmed++; };
  const accepted = manager.handleTranscriptionResult(
    'teams-Alice',
    'stale outage transcript',
    undefined,
    undefined,
    oldContext,
  );
  assert.equal(accepted, false);
  assert.equal(confirmed, 0);
  assert.equal(manager.getBufferStats('teams-Alice')?.totalSamples, 20);
  assert.equal(manager.getBufferStats('teams-Alice')?.inFlight, true, 'stale response did not release the new request');
  assert.equal(
    manager.getBufferStats('teams-Alice')?.activeSubmissionId,
    (newContext as unknown as SpeakerSubmissionContext).submissionId,
  );

  manager.handleTranscriptionUnavailable('teams-Alice', newContext);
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
  console.log(`SpeakerStreamManager outage handling: ${passed}/${tests.length} passed`);
}

void main().catch(error => {
  console.error(error);
  process.exitCode = 1;
});
