import { log } from '../utils';
import type { TranscriptionSegment } from './segment-publisher';
import type {
  TranscriptionCircuitStateChange,
  TranscriptionClient,
} from './transcription-client';
import type { SpeakerStreamManager } from './speaker-streams';

interface CaptionPublisher {
  publishTranscript(
    speaker: string,
    confirmed: TranscriptionSegment[],
    pending: TranscriptionSegment[],
  ): Promise<void>;
}

interface ActiveCaptionUtterance {
  id: string;
  speaker: string;
  text: string;
  startMs: number;
  endMs: number;
}

interface RecentCaption {
  speaker: string;
  text: string;
  timestampMs: number;
}

export interface TeamsCaptionFallbackConfig {
  sessionUid: string;
  sessionStartMs: () => number;
  publisher: CaptionPublisher;
  /** Idle time after the last meaningful caption update. Default: 2000ms */
  idleTimeoutMs?: number;
  /** Explicit language or a resolver evaluated when an utterance finalizes. */
  language?: string | (() => string | null | undefined) | null;
  now?: () => number;
  setTimeoutFn?: typeof setTimeout;
  clearTimeoutFn?: typeof clearTimeout;
}

/**
 * Coalesces Teams' mutable caption DOM into durable, finalized utterances.
 * It is deliberately disabled while normal ASR is healthy.
 */
export class TeamsCaptionFallback {
  private readonly sessionUid: string;
  private readonly sessionStartMs: () => number;
  private readonly publisher: CaptionPublisher;
  private readonly idleTimeoutMs: number;
  private readonly language: TeamsCaptionFallbackConfig['language'];
  private readonly now: () => number;
  private readonly setTimeoutFn: typeof setTimeout;
  private readonly clearTimeoutFn: typeof clearTimeout;
  private active: ActiveCaptionUtterance | null = null;
  private idleTimer: ReturnType<typeof setTimeout> | null = null;
  private publishQueue: Promise<void> = Promise.resolve();
  private enabled = false;
  private cleanedUp = false;
  private sequence = 0;
  private recentBySpeaker = new Map<string, RecentCaption>();

  constructor(config: TeamsCaptionFallbackConfig) {
    this.sessionUid = config.sessionUid;
    this.sessionStartMs = config.sessionStartMs;
    this.publisher = config.publisher;
    this.idleTimeoutMs = Math.max(0, config.idleTimeoutMs ?? 2000);
    this.language = config.language;
    this.now = config.now ?? Date.now;
    this.setTimeoutFn = config.setTimeoutFn ?? setTimeout;
    this.clearTimeoutFn = config.clearTimeoutFn ?? clearTimeout;
  }

  isEnabled(): boolean {
    return this.enabled && !this.cleanedUp;
  }

  setEnabled(enabled: boolean): void {
    if (this.cleanedUp || this.enabled === enabled) return;
    this.enabled = enabled;
    if (!enabled) {
      this.finalizeActive('asr_recovered');
    }
  }

  /**
   * Returns true only when a meaningful update was accepted while fallback was
   * active. Exact repeats and stale prefix-shrinks return false.
   */
  handleCaption(speaker: string, captionText: string, timestampMs: number): boolean {
    const normalizedSpeaker = speaker.trim();
    const normalizedText = captionText.replace(/\s+/g, ' ').trim();
    if (!normalizedSpeaker || !normalizedText) return false;
    const safeTimestamp = Number.isFinite(timestampMs) ? timestampMs : this.now();
    const recentKey = normalizedSpeaker.toLowerCase();
    const previousRecent = this.recentBySpeaker.get(recentKey);
    if (!previousRecent || previousRecent.text !== normalizedText) {
      this.recentBySpeaker.set(recentKey, {
        speaker: normalizedSpeaker,
        text: normalizedText,
        timestampMs: safeTimestamp,
      });
    }

    if (!this.isEnabled()) return false;

    if (!this.active) {
      this.startUtterance(normalizedSpeaker, normalizedText, safeTimestamp);
      return true;
    }

    if (this.active.speaker !== normalizedSpeaker) {
      this.finalizeActive('speaker_change');
      this.startUtterance(normalizedSpeaker, normalizedText, safeTimestamp);
      return true;
    }

    if (this.active.text === normalizedText) {
      // Polling the same DOM value must not keep the utterance alive forever.
      return false;
    }

    if (normalizedText.startsWith(this.active.text)) {
      this.active.text = normalizedText;
      this.active.endMs = Math.max(this.active.endMs, safeTimestamp);
      this.scheduleIdleFinalization();
      return true;
    }

    if (this.active.text.startsWith(normalizedText)) {
      // Teams can briefly render an older, shorter value during DOM recycling.
      return false;
    }

    // Same speaker, non-prefix text is a new utterance rather than a mutation.
    this.finalizeActive('text_replaced');
    this.startUtterance(normalizedSpeaker, normalizedText, safeTimestamp);
    return true;
  }

  /**
   * Recover the latest native caption only when it falls inside the exact
   * unconfirmed audio request that failed. This closes the breaker-transition
   * gap without replaying unrelated captions from healthy ASR traffic.
   */
  recoverFailedAsrCaption(
    speaker: string,
    audioStartMs: number,
    submittedAtMs: number,
  ): boolean {
    if (!this.isEnabled() || this.active) return false;
    const recent = this.recentBySpeaker.get(speaker.trim().toLowerCase());
    if (!recent) return false;
    if (recent.timestampMs < audioStartMs || recent.timestampMs > submittedAtMs) return false;
    this.startUtterance(recent.speaker, recent.text, recent.timestampMs);
    return true;
  }

  async flush(): Promise<void> {
    this.finalizeActive('explicit_flush');
    await this.publishQueue;
  }

  async waitForIdle(): Promise<void> {
    await this.publishQueue;
  }

  async cleanup(): Promise<void> {
    if (!this.cleanedUp) {
      this.enabled = false;
      this.finalizeActive('cleanup');
      this.cancelIdleTimer();
      this.cleanedUp = true;
    }
    await this.publishQueue;
    this.active = null;
    this.recentBySpeaker.clear();
  }

  private startUtterance(speaker: string, text: string, timestampMs: number): void {
    this.active = {
      id: `caption:${this.sessionUid}:${String(this.sequence++).padStart(6, '0')}`,
      speaker,
      text,
      startMs: timestampMs,
      endMs: timestampMs,
    };
    this.scheduleIdleFinalization();
  }

  private scheduleIdleFinalization(): void {
    this.cancelIdleTimer();
    this.idleTimer = this.setTimeoutFn(() => {
      this.idleTimer = null;
      this.finalizeActive('idle_timeout');
    }, this.idleTimeoutMs);
  }

  private cancelIdleTimer(): void {
    if (this.idleTimer !== null) {
      this.clearTimeoutFn(this.idleTimer);
      this.idleTimer = null;
    }
  }

  private finalizeActive(reason: 'speaker_change' | 'text_replaced' | 'idle_timeout' | 'explicit_flush' | 'asr_recovered' | 'cleanup'): void {
    const utterance = this.active;
    if (!utterance) return;
    this.active = null;
    this.cancelIdleTimer();

    const sessionStartMs = this.sessionStartMs();
    const startMs = Math.max(sessionStartMs, utterance.startMs);
    // The collector intentionally rejects segments shorter than 1ms. A single
    // caption DOM event otherwise has identical start/end timestamps, so use
    // finalization time and retain a small floor that is safely persistable.
    const endMs = Math.max(startMs + 10, utterance.endMs, this.now());
    const segment: TranscriptionSegment = {
      speaker: utterance.speaker,
      text: utterance.text,
      start: (startMs - sessionStartMs) / 1000,
      end: (endMs - sessionStartMs) / 1000,
      language: this.safeLanguage(),
      completed: true,
      segment_id: utterance.id,
      absolute_start_time: new Date(startMs).toISOString(),
      absolute_end_time: new Date(endMs).toISOString(),
      source: 'caption',
      caption_text: utterance.text,
      speaker_source: 'caption',
    };

    this.publishQueue = this.publishQueue
      .then(() => this.publisher.publishTranscript(utterance.speaker, [segment], []))
      .then(() => {
        log(`[TeamsCaptionFallback] Published ${utterance.id} for "${utterance.speaker}" (${reason})`);
      })
      .catch((error: unknown) => {
        const message = error instanceof Error ? error.message : 'unknown publisher error';
        log(`[TeamsCaptionFallback] Failed to publish ${utterance.id}: ${message}`);
      });
  }

  private safeLanguage(): string {
    const raw = typeof this.language === 'function' ? this.language() : this.language;
    // meeting-api accepts an empty language for auto/unknown, but rejects
    // ISO-639's "und" pseudo-code. Keep caption fallback schema-valid.
    if (!raw || raw.toLowerCase() === 'auto') return '';
    const normalized = raw.trim();
    return /^[a-z]{2,3}(?:-[a-z0-9]{2,8})*$/i.test(normalized)
      ? normalized.toLowerCase()
      : '';
  }
}

export interface TeamsCaptionFallbackBindingConfig {
  transcriptionClient: TranscriptionClient;
  speakerManager: SpeakerStreamManager;
  fallback: TeamsCaptionFallback;
  speakerIdPrefix?: string;
}

/** Connects breaker transitions to fallback mode and audio reset boundaries. */
export class TeamsCaptionFallbackBinding {
  private readonly transcriptionClient: TranscriptionClient;
  private readonly speakerManager: SpeakerStreamManager;
  private readonly fallback: TeamsCaptionFallback;
  private readonly speakerIdPrefix: string;
  private readonly unsubscribe: () => void;
  private unavailable: boolean;
  private cleanedUp = false;

  constructor(config: TeamsCaptionFallbackBindingConfig) {
    this.transcriptionClient = config.transcriptionClient;
    this.speakerManager = config.speakerManager;
    this.fallback = config.fallback;
    this.speakerIdPrefix = config.speakerIdPrefix ?? 'teams-';
    this.unavailable = this.transcriptionClient.getCircuitState() !== 'closed';
    this.fallback.setEnabled(this.unavailable);
    this.unsubscribe = this.transcriptionClient.onCircuitStateChange(change => this.handleStateChange(change));
  }

  isFallbackActive(): boolean {
    return this.fallback.isEnabled();
  }

  async cleanup(): Promise<void> {
    if (!this.cleanedUp) {
      this.cleanedUp = true;
      this.unsubscribe();
    }
    await this.fallback.cleanup();
  }

  private handleStateChange(change: TranscriptionCircuitStateChange): void {
    const unavailable = change.current.state !== 'closed';
    if (unavailable === this.unavailable) return;
    this.unavailable = unavailable;

    // setEnabled(false) detaches the open-interval utterance synchronously;
    // resetSpeakers invalidates any overlapping in-flight Whisper response.
    this.fallback.setEnabled(unavailable);
    const boundary = unavailable ? 'teams_caption_fallback_start' : 'teams_caption_fallback_end';
    const resetCount = this.speakerManager.resetSpeakers(
      speakerId => speakerId.startsWith(this.speakerIdPrefix),
      boundary,
    );
    log(`[TeamsCaptionFallback] ${unavailable ? 'Enabled' : 'Disabled'} on ASR ${change.current.state}; reset ${resetCount} Teams buffer(s)`);
  }
}

/** Expresses and tests the required cleanup ordering at the session boundary. */
export async function publishSessionEndAfterCaptionCleanup(
  binding: TeamsCaptionFallbackBinding | null,
  fallback: TeamsCaptionFallback | null,
  publishSessionEnd: () => Promise<void>,
): Promise<void> {
  if (binding) {
    await binding.cleanup();
  } else if (fallback) {
    await fallback.cleanup();
  }
  await publishSessionEnd();
}
