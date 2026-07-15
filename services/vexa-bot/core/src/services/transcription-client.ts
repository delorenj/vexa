import { log } from '../utils';

export type TranscriptionCircuitState = 'closed' | 'open' | 'half_open';

export interface TranscriptionCircuitReadiness {
  state: TranscriptionCircuitState;
  /** True only when normal ASR traffic is allowed. */
  available: boolean;
  /** True when a caller may issue normal traffic or claim the single cooldown probe. */
  canAttempt: boolean;
  transientFailureCount: number;
  failureThreshold: number;
  probeInFlight: boolean;
  openedAt?: number;
  retryAt?: number;
}

export interface TranscriptionCircuitStateChange {
  previous: TranscriptionCircuitReadiness;
  current: TranscriptionCircuitReadiness;
  reason: 'failure_threshold' | 'cooldown_elapsed' | 'probe_succeeded' | 'probe_failed' | 'probe_reachable';
  timestamp: number;
}

export type TranscriptionCircuitObserver = (change: TranscriptionCircuitStateChange) => void;

export class TranscriptionUnavailableError extends Error {
  readonly code = 'TRANSCRIPTION_UNAVAILABLE';

  constructor(
    readonly reason: 'circuit_open' | 'transient_failure',
    readonly readiness: TranscriptionCircuitReadiness,
  ) {
    super(reason === 'circuit_open'
      ? `Transcription temporarily unavailable (circuit ${readiness.state})`
      : 'Transcription temporarily unavailable after a transient request failure');
    this.name = 'TranscriptionUnavailableError';
  }
}

export function isTranscriptionUnavailableError(error: unknown): error is TranscriptionUnavailableError {
  return error instanceof TranscriptionUnavailableError;
}

export class TranscriptionHttpError extends Error {
  constructor(readonly statusCode: number) {
    super(`Transcription service returned HTTP ${statusCode}`);
    this.name = 'TranscriptionHttpError';
  }
}

class TranscriptionNetworkError extends Error {
  constructor() {
    super('Transcription service network request failed');
    this.name = 'TranscriptionNetworkError';
  }
}

class TranscriptionResponseError extends Error {
  constructor() {
    super('Transcription service returned an invalid response');
    this.name = 'TranscriptionResponseError';
  }
}

export interface TranscriptionWord {
  word: string;
  start: number;
  end: number;
  probability: number;
}

export interface TranscriptionSegment {
  start: number;
  end: number;
  text: string;
  avg_logprob?: number;
  no_speech_prob?: number;
  compression_ratio?: number;
  words?: TranscriptionWord[];
}

export interface TranscriptionResult {
  text: string;
  language: string;
  language_probability?: number;
  duration: number;
  segments: TranscriptionSegment[];
}

export interface TranscriptionClientConfig {
  /** Base URL of transcription-service, e.g. "http://localhost:8083" */
  serviceUrl: string;
  /** Optional bearer token for authentication */
  apiToken?: string;
  /** Max retry attempts for transient failures. Default: 3 */
  maxRetries?: number;
  /** Base delay between retries in ms. Default: 1000 */
  retryDelayMs?: number;
  /** Sample rate of input audio. Default: 16000 */
  sampleRate?: number;
  /** Max speech segment duration in seconds. Whisper forces a segment split at this length.
   *  Lower values = more frequent confirmations = faster output. Default: server default (15s) */
  maxSpeechDurationSec?: number;
  /** Minimum silence duration (ms) for VAD to split segments. Lower = more splits at natural pauses.
   *  Default: server default (160ms). Use ~100ms for more granular segments. */
  minSilenceDurationMs?: number;
  /** Consecutive transient request-attempt failures before opening. Default: 4 */
  circuitFailureThreshold?: number;
  /** Cooldown before one half-open probe is allowed. Default: 30000 */
  circuitCooldownMs?: number;
  /** Request timeout. Default: 30000 */
  requestTimeoutMs?: number;
  /** Injectable fetch implementation for deterministic tests. */
  fetchFn?: typeof fetch;
  /** Injectable clock for deterministic breaker tests. */
  now?: () => number;
  /** Injectable retry sleeper for deterministic breaker tests. */
  sleep?: (delayMs: number) => Promise<void>;
  /** Optional initial state-change observer. More may subscribe later. */
  onCircuitStateChange?: TranscriptionCircuitObserver;
}

interface CircuitPermit {
  kind: 'closed' | 'half_open';
  epoch: number;
}

/**
 * HTTP client for the transcription-service.
 * Converts Float32Array audio to WAV, sends as multipart form,
 * and returns transcription results.
 */
export class TranscriptionClient {
  private serviceUrl: string;
  private apiToken: string | undefined;
  private maxRetries: number;
  private retryDelayMs: number;
  private sampleRate: number;
  private maxSpeechDurationSec: number | undefined;
  private minSilenceDurationMs: number | undefined;
  private circuitFailureThreshold: number;
  private circuitCooldownMs: number;
  private requestTimeoutMs: number;
  private fetchFn: typeof fetch;
  private now: () => number;
  private sleep: (delayMs: number) => Promise<void>;
  private circuitState: TranscriptionCircuitState = 'closed';
  private transientFailureCount = 0;
  private openedAt: number | undefined;
  private retryAt: number | undefined;
  private probeInFlight = false;
  private circuitEpoch = 0;
  private observers = new Set<TranscriptionCircuitObserver>();

  constructor(config: TranscriptionClientConfig) {
    // Ensure serviceUrl ends with the transcriptions endpoint
    this.serviceUrl = config.serviceUrl.replace(/\/+$/, '');
    if (!this.serviceUrl.endsWith('/v1/audio/transcriptions')) {
      this.serviceUrl += '/v1/audio/transcriptions';
    }
    this.apiToken = config.apiToken;
    this.maxRetries = Math.max(0, Math.floor(config.maxRetries ?? 3));
    this.retryDelayMs = Math.max(0, config.retryDelayMs ?? 1000);
    this.sampleRate = config.sampleRate ?? 16000;
    this.maxSpeechDurationSec = config.maxSpeechDurationSec;
    this.minSilenceDurationMs = config.minSilenceDurationMs;
    this.circuitFailureThreshold = Math.max(1, Math.floor(config.circuitFailureThreshold ?? 4));
    this.circuitCooldownMs = Math.max(0, config.circuitCooldownMs ?? 30000);
    this.requestTimeoutMs = Math.max(1, config.requestTimeoutMs ?? 30000);
    this.fetchFn = config.fetchFn ?? fetch;
    this.now = config.now ?? Date.now;
    this.sleep = config.sleep ?? ((delayMs: number) => new Promise(resolve => setTimeout(resolve, delayMs)));
    if (config.onCircuitStateChange) this.observers.add(config.onCircuitStateChange);
  }

  getCircuitState(): TranscriptionCircuitState {
    return this.circuitState;
  }

  getReadiness(): TranscriptionCircuitReadiness {
    const now = this.now();
    const cooldownElapsed = this.circuitState === 'open'
      && this.retryAt !== undefined
      && now >= this.retryAt;
    return {
      state: this.circuitState,
      available: this.circuitState === 'closed',
      canAttempt: this.circuitState === 'closed' || cooldownElapsed,
      transientFailureCount: this.transientFailureCount,
      failureThreshold: this.circuitFailureThreshold,
      probeInFlight: this.probeInFlight,
      ...(this.openedAt !== undefined && { openedAt: this.openedAt }),
      ...(this.retryAt !== undefined && { retryAt: this.retryAt }),
    };
  }

  onCircuitStateChange(observer: TranscriptionCircuitObserver): () => void {
    this.observers.add(observer);
    return () => this.observers.delete(observer);
  }

  /**
   * Transcribe a Float32Array audio buffer.
   * Converts to WAV, POSTs to transcription-service, returns parsed result.
   * Retries on transient failures (503, network errors).
   */
  async transcribe(audioData: Float32Array, language?: string, prompt?: string): Promise<TranscriptionResult> {
    const permit = this.acquirePermit();
    const wavBuffer = this.float32ToWav(audioData);
    const maxAttempts = permit.kind === 'half_open' ? 1 : this.maxRetries + 1;

    for (let attempt = 0; attempt < maxAttempts; attempt++) {
      if (attempt > 0 && (
        permit.kind !== 'closed'
        || this.circuitState !== 'closed'
        || permit.epoch !== this.circuitEpoch
      )) {
        throw new TranscriptionUnavailableError('circuit_open', this.getReadiness());
      }
      try {
        const result = await this.sendRequest(wavBuffer, language, prompt);
        this.recordSuccess(permit);
        return result;
      } catch (error: unknown) {
        const err = error instanceof Error ? error : new Error('Unknown transcription error');
        const isTransient = this.isTransientError(err);
        const isLastAttempt = attempt === maxAttempts - 1;

        if (!isTransient) {
          // A non-transient HTTP response proves the service is reachable. It is
          // an ordinary request/quality failure, not an ASR outage signal.
          if (permit.kind === 'half_open') {
            this.closeCircuit('probe_reachable');
          } else if (this.circuitState === 'closed' && permit.epoch === this.circuitEpoch) {
            this.transientFailureCount = 0;
          }
          log(`[TranscriptionClient] Non-transient transcription failure: ${err.message}`);
          throw err;
        }

        const circuitError = this.recordTransientFailure(permit);
        if (circuitError) throw circuitError;

        if (!isLastAttempt) {
          const delay = this.retryDelayMs * Math.pow(2, attempt);
          log(`[TranscriptionClient] Transient error (attempt ${attempt + 1}/${maxAttempts}): ${err.message}. Retrying in ${delay}ms...`);
          await this.sleep(delay);
          continue;
        }

        log(`[TranscriptionClient] Transcription unavailable after ${attempt + 1} transient attempt(s)`);
        throw new TranscriptionUnavailableError('transient_failure', this.getReadiness());
      }
    }

    // Should never reach here, but TypeScript needs it
    throw new Error('Transcription failed: exhausted retries');
  }

  private acquirePermit(): CircuitPermit {
    if (this.circuitState === 'closed') {
      return { kind: 'closed', epoch: this.circuitEpoch };
    }

    if (this.circuitState === 'open' && this.retryAt !== undefined && this.now() >= this.retryAt) {
      const previous = this.getReadiness();
      this.circuitState = 'half_open';
      this.probeInFlight = true;
      this.emitStateChange(previous, 'cooldown_elapsed');
      return { kind: 'half_open', epoch: this.circuitEpoch };
    }

    throw new TranscriptionUnavailableError('circuit_open', this.getReadiness());
  }

  private isTransientError(error: Error): boolean {
    if (error instanceof TranscriptionNetworkError) return true;
    if (error instanceof TranscriptionResponseError) return true;
    if (error instanceof TranscriptionHttpError) {
      return [429, 500, 502, 503, 504].includes(error.statusCode);
    }
    return false;
  }

  private recordTransientFailure(permit: CircuitPermit): TranscriptionUnavailableError | null {
    if (permit.kind === 'half_open') {
      if (this.circuitState === 'half_open' && permit.epoch === this.circuitEpoch) {
        this.transientFailureCount++;
        this.openCircuit('probe_failed');
      }
      return new TranscriptionUnavailableError('circuit_open', this.getReadiness());
    }

    // Another concurrent request may already have opened the circuit. Late
    // results from the old epoch cannot alter the new breaker state.
    if (this.circuitState !== 'closed' || permit.epoch !== this.circuitEpoch) {
      return new TranscriptionUnavailableError('circuit_open', this.getReadiness());
    }

    this.transientFailureCount++;
    if (this.transientFailureCount >= this.circuitFailureThreshold) {
      this.openCircuit('failure_threshold');
      return new TranscriptionUnavailableError('circuit_open', this.getReadiness());
    }
    return null;
  }

  private recordSuccess(permit: CircuitPermit): void {
    if (permit.kind === 'half_open') {
      if (this.circuitState === 'half_open' && permit.epoch === this.circuitEpoch) {
        this.closeCircuit('probe_succeeded');
      }
      return;
    }

    if (this.circuitState === 'closed' && permit.epoch === this.circuitEpoch) {
      this.transientFailureCount = 0;
    }
  }

  private openCircuit(reason: 'failure_threshold' | 'probe_failed'): void {
    const previous = this.getReadiness();
    const now = this.now();
    this.circuitState = 'open';
    this.openedAt = now;
    this.retryAt = now + this.circuitCooldownMs;
    this.probeInFlight = false;
    this.circuitEpoch++;
    this.emitStateChange(previous, reason);
    log(`[TranscriptionClient] Circuit open after ${this.transientFailureCount} transient attempt failure(s); next probe in ${this.circuitCooldownMs}ms`);
  }

  private closeCircuit(reason: 'probe_succeeded' | 'probe_reachable'): void {
    const previous = this.getReadiness();
    this.circuitState = 'closed';
    this.transientFailureCount = 0;
    this.openedAt = undefined;
    this.retryAt = undefined;
    this.probeInFlight = false;
    this.circuitEpoch++;
    this.emitStateChange(previous, reason);
    log('[TranscriptionClient] Circuit closed after successful availability probe');
  }

  private emitStateChange(
    previous: TranscriptionCircuitReadiness,
    reason: TranscriptionCircuitStateChange['reason'],
  ): void {
    const change: TranscriptionCircuitStateChange = {
      previous,
      current: this.getReadiness(),
      reason,
      timestamp: this.now(),
    };
    for (const observer of this.observers) {
      try {
        observer(change);
      } catch (error: unknown) {
        const message = error instanceof Error ? error.message : 'unknown observer error';
        log(`[TranscriptionClient] Circuit observer failed: ${message}`);
      }
    }
  }

  /**
   * Send the WAV buffer to the transcription-service as multipart form data.
   */
  private async sendRequest(wavBuffer: Buffer, language?: string, prompt?: string): Promise<TranscriptionResult> {
    // Build multipart form data manually (no external dependency needed)
    const boundary = `----FormBoundary${this.now().toString(36)}`;

    const parts: Buffer[] = [];

    // File part
    parts.push(Buffer.from(
      `--${boundary}\r\n` +
      `Content-Disposition: form-data; name="file"; filename="audio.wav"\r\n` +
      `Content-Type: audio/wav\r\n\r\n`
    ));
    parts.push(wavBuffer);
    parts.push(Buffer.from('\r\n'));

    // Model part (required by OpenAI-compatible API)
    parts.push(Buffer.from(
      `--${boundary}\r\n` +
      `Content-Disposition: form-data; name="model"\r\n\r\n` +
      `whisper-1\r\n`
    ));

    // Response format part
    parts.push(Buffer.from(
      `--${boundary}\r\n` +
      `Content-Disposition: form-data; name="response_format"\r\n\r\n` +
      `verbose_json\r\n`
    ));

    // Language part (if specified)
    if (language) {
      parts.push(Buffer.from(
        `--${boundary}\r\n` +
        `Content-Disposition: form-data; name="language"\r\n\r\n` +
        `${language}\r\n`
      ));
    }

    // Request word-level timestamps
    parts.push(Buffer.from(
      `--${boundary}\r\n` +
      `Content-Disposition: form-data; name="timestamp_granularities"\r\n\r\n` +
      `word\r\n`
    ));

    // Max speech segment duration (controls how often Whisper splits segments)
    if (this.maxSpeechDurationSec !== undefined) {
      parts.push(Buffer.from(
        `--${boundary}\r\n` +
        `Content-Disposition: form-data; name="max_speech_duration_s"\r\n\r\n` +
        `${this.maxSpeechDurationSec}\r\n`
      ));
    }

    // Min silence duration for VAD segment splitting (lower = more splits at natural pauses)
    if (this.minSilenceDurationMs !== undefined) {
      parts.push(Buffer.from(
        `--${boundary}\r\n` +
        `Content-Disposition: form-data; name="min_silence_duration_ms"\r\n\r\n` +
        `${this.minSilenceDurationMs}\r\n`
      ));
    }

    // Prompt: previous confirmed text as context for streaming continuity
    if (prompt) {
      parts.push(Buffer.from(
        `--${boundary}\r\n` +
        `Content-Disposition: form-data; name="prompt"\r\n\r\n` +
        `${prompt}\r\n`
      ));
    }

    // End boundary
    parts.push(Buffer.from(`--${boundary}--\r\n`));

    const body = Buffer.concat(parts);

    const headers: Record<string, string> = {
      'Content-Type': `multipart/form-data; boundary=${boundary}`,
    };
    if (this.apiToken) {
      headers['Authorization'] = `Bearer ${this.apiToken}`;
    }

    const controller = new AbortController();
    const timeoutId = setTimeout(() => controller.abort(), this.requestTimeoutMs);

    try {
      let response: Response;
      try {
        response = await this.fetchFn(this.serviceUrl, {
          method: 'POST',
          headers,
          body,
          signal: controller.signal,
        });
      } catch {
        throw new TranscriptionNetworkError();
      }

      if (!response.ok) {
        // Deliberately do not read or log the response body: upstream bodies can
        // contain request details and are not needed for breaker classification.
        throw new TranscriptionHttpError(response.status);
      }

      let data: any;
      try {
        data = await response.json();
      } catch {
        throw new TranscriptionResponseError();
      }
      if (!data || typeof data !== 'object' || Array.isArray(data)) {
        throw new TranscriptionResponseError();
      }

      return {
        text: data.text || '',
        language: data.language || language || 'unknown',
        language_probability: data.language_probability ?? 0,
        duration: data.duration || 0,
        segments: (data.segments || []).map((s: any) => ({
          start: s.start || 0,
          end: s.end || 0,
          text: s.text || '',
          avg_logprob: s.avg_logprob,
          no_speech_prob: s.no_speech_prob,
          compression_ratio: s.compression_ratio,
          words: s.words,
        })),
      };
    } finally {
      clearTimeout(timeoutId);
    }
  }

  /**
   * Convert Float32Array audio samples to a WAV file buffer.
   * Output: 16-bit PCM, mono, at this.sampleRate (default 16kHz).
   */
  private float32ToWav(samples: Float32Array): Buffer {
    const numChannels = 1;
    const bitsPerSample = 16;
    const bytesPerSample = bitsPerSample / 8;
    const dataSize = samples.length * bytesPerSample;
    const headerSize = 44;
    const buffer = Buffer.alloc(headerSize + dataSize);

    // RIFF header
    buffer.write('RIFF', 0);
    buffer.writeUInt32LE(36 + dataSize, 4);
    buffer.write('WAVE', 8);

    // fmt sub-chunk
    buffer.write('fmt ', 12);
    buffer.writeUInt32LE(16, 16);              // Sub-chunk size
    buffer.writeUInt16LE(1, 20);               // PCM format
    buffer.writeUInt16LE(numChannels, 22);     // Mono
    buffer.writeUInt32LE(this.sampleRate, 24);  // Sample rate
    buffer.writeUInt32LE(this.sampleRate * numChannels * bytesPerSample, 28); // Byte rate
    buffer.writeUInt16LE(numChannels * bytesPerSample, 32); // Block align
    buffer.writeUInt16LE(bitsPerSample, 34);   // Bits per sample

    // data sub-chunk
    buffer.write('data', 36);
    buffer.writeUInt32LE(dataSize, 40);

    // Convert Float32 [-1, 1] to Int16
    let offset = headerSize;
    for (let i = 0; i < samples.length; i++) {
      let sample = samples[i];
      // Clamp to [-1, 1]
      sample = Math.max(-1, Math.min(1, sample));
      // Convert to 16-bit integer
      const int16 = sample < 0 ? sample * 0x8000 : sample * 0x7FFF;
      buffer.writeInt16LE(Math.round(int16), offset);
      offset += 2;
    }

    return buffer;
  }
}
