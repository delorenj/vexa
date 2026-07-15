import assert from 'node:assert/strict';
import {
  SegmentPublisher,
  TranscriptionSegment,
  normalizeTranscriptionSegment,
} from './segment-publisher';

class FakeRedisClient {
  readonly xadds: Array<{ key: string; fields: Record<string, string> }> = [];
  readonly publishes: Array<{ channel: string; payload: string }> = [];
  readonly sets: Array<{ key: string; value: string }> = [];
  readonly deletes: string[] = [];

  async xAdd(key: string, _id: string, fields: Record<string, string>): Promise<string> {
    this.xadds.push({ key, fields });
    return '1-0';
  }

  async publish(channel: string, payload: string): Promise<number> {
    this.publishes.push({ channel, payload });
    return 1;
  }

  async set(key: string, value: string): Promise<string> {
    this.sets.push({ key, value });
    return 'OK';
  }

  async del(key: string): Promise<number> {
    this.deletes.push(key);
    return 1;
  }
}

const captionSegment: TranscriptionSegment = {
  speaker: 'Alice',
  text: 'caption text',
  start: 1.25,
  end: 2.5,
  language: 'en',
  completed: true,
  segment_id: 'caption:session-123:000001',
  absolute_start_time: '2026-07-15T14:00:01.250Z',
  absolute_end_time: '2026-07-15T14:00:02.500Z',
  source: 'caption',
  caption_text: 'caption text',
  speaker_source: 'caption',
};

function assertSourceMetadata(value: Record<string, unknown>): void {
  assert.equal(value.segment_id, captionSegment.segment_id);
  assert.equal(value.source, 'caption');
  assert.equal(value.caption_text, 'caption text');
  assert.equal(value.speaker_source, 'caption');
}

async function main(): Promise<void> {
  const normalized = normalizeTranscriptionSegment(captionSegment);
  assertSourceMetadata(normalized);

  const publisher = new SegmentPublisher({
    redisUrl: 'redis://unused.invalid',
    meetingId: '42',
    token: 'test-token-not-logged',
    sessionUid: 'session-123',
    platform: 'teams',
  });
  const fake = new FakeRedisClient();
  const internals = publisher as unknown as { client: FakeRedisClient; connected: boolean };
  internals.client = fake;
  internals.connected = true;

  await publisher.publishSegment(captionSegment);
  const segmentXadd = JSON.parse(fake.xadds[0].fields.payload);
  assertSourceMetadata(segmentXadd.segments[0]);
  const flatPublish = JSON.parse(fake.publishes[0].payload);
  assertSourceMetadata(flatPublish);

  const pendingSegment: TranscriptionSegment = {
    ...captionSegment,
    text: 'pending caption refinement',
    caption_text: 'pending caption refinement',
    completed: false,
    segment_id: 'caption:session-123:000002',
  };
  await publisher.publishTranscript('Alice', [captionSegment], [pendingSegment]);

  const transcriptXadd = JSON.parse(fake.xadds[1].fields.payload);
  assertSourceMetadata(transcriptXadd.segments[0]);

  const pendingSnapshot = JSON.parse(fake.sets[0].value);
  assert.equal(pendingSnapshot.length, 1);
  assert.equal(pendingSnapshot[0].source, 'caption');
  assert.equal(pendingSnapshot[0].caption_text, 'pending caption refinement');
  assert.equal(pendingSnapshot[0].speaker_source, 'caption');

  const mutable = fake.publishes
    .filter(entry => entry.channel === 'tc:meeting:42:mutable')
    .map(entry => JSON.parse(entry.payload))[0];
  assertSourceMetadata(mutable.confirmed[0]);
  assert.equal(mutable.pending[0].source, 'caption');
  assert.equal(mutable.pending[0].caption_text, 'pending caption refinement');
  assert.equal(mutable.pending[0].speaker_source, 'caption');

  console.log('SegmentPublisher metadata maps: PASS');
}

void main().catch(error => {
  console.error(error);
  process.exitCode = 1;
});
