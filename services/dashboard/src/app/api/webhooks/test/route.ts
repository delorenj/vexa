import { NextRequest, NextResponse } from "next/server";
import { cookies } from "next/headers";
import crypto from "crypto";
import { getAuthenticatedUserId } from "@/lib/auth-utils";

const getAdminConfig = () => {
  const VEXA_ADMIN_API_URL = process.env.VEXA_ADMIN_API_URL || "";
  const VEXA_ADMIN_API_KEY = process.env.VEXA_ADMIN_API_KEY || "";
  return { VEXA_ADMIN_API_URL, VEXA_ADMIN_API_KEY };
};

const WEBHOOK_API_VERSION = "2026-03-01";

// Event types that the test button can simulate. Must match the
// event types the meeting-api dispatcher emits (see
// services/meeting-api/meeting_api/webhooks.py).
const SUPPORTED_EVENT_TYPES = new Set([
  "meeting.completed",
  "meeting.started",
  "bot.failed",
  "meeting.status_change",
]);

// Map event_type -> the meeting.status that would have triggered it.
// Matches STATUS_TO_EVENT in webhooks.py (inverse).
const EVENT_TO_STATUS: Record<string, string> = {
  "meeting.completed": "completed",
  "meeting.started": "active",
  "bot.failed": "failed",
  "meeting.status_change": "active",
};

type MeetingRecord = {
  id?: number;
  user_id?: number;
  platform?: string;
  native_meeting_id?: string;
  constructed_meeting_url?: string | null;
  status?: string;
  start_time?: string | null;
  end_time?: string | null;
  created_at?: string | null;
  updated_at?: string | null;
  data?: Record<string, unknown> | null;
};

// Mirrors clean_meeting_data() in webhook_delivery.py — strips internal keys
// that aren't part of the public webhook contract.
const INTERNAL_DATA_KEYS = new Set([
  "webhook_url",
  "webhook_secret",
  "webhook_events",
  "webhook_delivery",
  "webhook_deliveries",
]);

function cleanMeetingData(
  data: Record<string, unknown> | null | undefined
): Record<string, unknown> {
  if (!data) return {};
  const out: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(data)) {
    if (!INTERNAL_DATA_KEYS.has(k)) out[k] = v;
  }
  return out;
}

// Mirrors _build_meeting_event_data() in webhooks.py:82-104. The shape of
// data.meeting in webhook payloads MUST match what the gateway sends, or
// downstream consumers (n8n, Zapier, custom code) that branch on real
// events will break when they try the same expressions against test events.
function buildMeetingEventData(m: MeetingRecord): Record<string, unknown> {
  const data = m.data || {};
  return {
    id: m.id,
    user_id: m.user_id,
    platform: m.platform,
    native_meeting_id: m.native_meeting_id,
    constructed_meeting_url: m.constructed_meeting_url ?? null,
    status: m.status,
    completion_reason: (data as Record<string, unknown>).completion_reason ?? null,
    failure_stage: (data as Record<string, unknown>).failure_stage ?? null,
    start_time: m.start_time ?? null,
    end_time: m.end_time ?? null,
    data: cleanMeetingData(data as Record<string, unknown>),
    created_at: m.created_at ?? null,
    updated_at: m.updated_at ?? null,
  };
}

function syntheticMeeting(
  eventType: string,
  userIdNum: number
): Record<string, unknown> {
  const status = EVENT_TO_STATUS[eventType] || "completed";
  const now = new Date().toISOString();
  const startedAt = new Date(Date.now() - 30 * 60 * 1000).toISOString();
  return {
    id: 0,
    user_id: userIdNum,
    platform: "google_meet",
    native_meeting_id: "test-meeting-123",
    constructed_meeting_url: "https://meet.google.com/test-meeting-123",
    status,
    completion_reason: status === "completed" ? "test_completion" : null,
    failure_stage: status === "failed" ? "test_failure" : null,
    start_time: status === "active" || status === "completed" ? startedAt : null,
    end_time: status === "completed" ? now : null,
    data: { test: true, name: "Test Webhook Meeting" },
    created_at: startedAt,
    updated_at: now,
  };
}

async function fetchMostRecentMeeting(
  token: string | undefined
): Promise<MeetingRecord | null> {
  if (!token) return null;
  const VEXA_API_URL = process.env.VEXA_API_URL || "http://localhost:18056";
  try {
    const res = await fetch(`${VEXA_API_URL}/meetings`, {
      headers: { "X-API-Key": token },
      cache: "no-store",
    });
    if (!res.ok) return null;
    const body = await res.json();
    const meetings: MeetingRecord[] = body.meetings || [];
    if (meetings.length === 0) return null;
    const ordered = [...meetings].sort((a, b) => {
      const ta = new Date(a.updated_at || a.created_at || 0).getTime();
      const tb = new Date(b.updated_at || b.created_at || 0).getTime();
      return tb - ta;
    });
    return ordered[0] || null;
  } catch {
    return null;
  }
}

async function logDelivery(
  userId: string,
  delivery: Record<string, unknown>
) {
  const { VEXA_ADMIN_API_URL, VEXA_ADMIN_API_KEY } = getAdminConfig();
  if (!VEXA_ADMIN_API_KEY || !userId) return;

  try {
    const userRes = await fetch(`${VEXA_ADMIN_API_URL}/admin/users/${userId}`, {
      headers: { "X-Admin-API-Key": VEXA_ADMIN_API_KEY },
      cache: "no-store",
    });
    if (!userRes.ok) return;

    const userData = await userRes.json();
    const currentData = userData.data || {};
    const deliveries: Array<Record<string, unknown>> =
      currentData.webhook_deliveries || [];

    deliveries.unshift(delivery);
    if (deliveries.length > 100) deliveries.length = 100;

    await fetch(`${VEXA_ADMIN_API_URL}/admin/users/${userId}`, {
      method: "PATCH",
      headers: {
        "Content-Type": "application/json",
        "X-Admin-API-Key": VEXA_ADMIN_API_KEY,
      },
      body: JSON.stringify({
        data: { ...currentData, webhook_deliveries: deliveries },
      }),
    });
  } catch {}
}

/**
 * POST /api/webhooks/test — send a test webhook to the configured endpoint
 *
 * Body: { url: string, event_type?: string }
 *
 * The payload shape MUST mirror the production envelope built by
 * meeting-api/webhooks.py so users can write n8n/Zapier expressions
 * against the test event and have them work in production. See
 * _build_meeting_event_data() and send_*_webhook() in webhooks.py.
 */
export async function POST(request: NextRequest) {
  const { VEXA_ADMIN_API_URL, VEXA_ADMIN_API_KEY } = getAdminConfig();

  const userId = await getAuthenticatedUserId();
  if (!userId) {
    return NextResponse.json(
      { success: false, error: "Not authenticated" },
      { status: 401 }
    );
  }

  try {
    const body = await request.json();
    const url = body.url;
    const requestedEventType =
      typeof body.event_type === "string" && body.event_type
        ? body.event_type
        : "meeting.completed";

    if (!url) {
      return NextResponse.json(
        { success: false, error: "No webhook URL provided" },
        { status: 400 }
      );
    }
    if (!SUPPORTED_EVENT_TYPES.has(requestedEventType)) {
      return NextResponse.json(
        {
          success: false,
          error: `Unsupported event_type. Allowed: ${[...SUPPORTED_EVENT_TYPES].join(", ")}`,
        },
        { status: 400 }
      );
    }

    // Try to use the user's most recent meeting so the n8n GET /meetings/{id}
    // lookup that consumers typically do next will return real data.
    const cookieStore = await cookies();
    const vexaToken = cookieStore.get("vexa-token")?.value;
    const recentMeeting = await fetchMostRecentMeeting(vexaToken);

    const userIdNum = Number(userId);
    const meetingRecord: MeetingRecord = recentMeeting
      ? {
          ...recentMeeting,
          // Override status to match the requested event so the payload is
          // self-consistent (e.g. meeting.started + status="active").
          status: EVENT_TO_STATUS[requestedEventType] || recentMeeting.status,
          data: { ...(recentMeeting.data || {}), test: true },
        }
      : (syntheticMeeting(requestedEventType, userIdNum) as MeetingRecord);

    const eventData: Record<string, unknown> = {
      meeting: buildMeetingEventData(meetingRecord),
    };

    // Status-bearing events include a status_change object in production
    // when triggered by a real transition. Synthesize one so consumers
    // testing meeting.status_change branches see the same fields they will
    // in production. (meeting.completed payloads don't include status_change.)
    if (requestedEventType !== "meeting.completed") {
      eventData.status_change = {
        from: "requested",
        to: EVENT_TO_STATUS[requestedEventType] || "active",
        reason: "test",
        timestamp: new Date().toISOString(),
        transition_source: "dashboard_test_button",
      };
    }

    const eventId = `evt_${crypto.randomUUID().replace(/-/g, "")}`;
    const testPayload = {
      event_id: eventId,
      event_type: requestedEventType,
      api_version: WEBHOOK_API_VERSION,
      created_at: new Date().toISOString(),
      data: eventData,
    };

    const payloadStr = JSON.stringify(testPayload);

    // HMAC-SHA256 over "{timestamp}.{payload}" — matches production signer.
    let signature = "";
    let timestamp = "";
    if (VEXA_ADMIN_API_KEY && userId) {
      try {
        const userRes = await fetch(
          `${VEXA_ADMIN_API_URL}/admin/users/${userId}`,
          {
            headers: { "X-Admin-API-Key": VEXA_ADMIN_API_KEY },
            cache: "no-store",
          }
        );
        if (userRes.ok) {
          const userData = await userRes.json();
          const secret = userData.data?.webhook_secret;
          if (secret) {
            timestamp = Math.floor(Date.now() / 1000).toString();
            const signedContent = `${timestamp}.${payloadStr}`;
            signature = crypto
              .createHmac("sha256", secret)
              .update(signedContent)
              .digest("hex");
          }
        }
      } catch {}
    }

    const startTime = Date.now();
    const headers: Record<string, string> = {
      "Content-Type": "application/json",
      "User-Agent": "Vexa-Webhook/1.0",
    };
    if (signature) {
      headers["X-Webhook-Signature"] = `sha256=${signature}`;
      headers["X-Webhook-Timestamp"] = timestamp;
    }

    const meetingIdForLog = String(meetingRecord.id ?? 0);
    const meetingNameForLog =
      (meetingRecord.data as Record<string, unknown>)?.name as string ||
      meetingRecord.native_meeting_id ||
      "Test Webhook";

    let webhookRes: Response;
    let timeMs: number;
    let errorMsg = "";

    try {
      webhookRes = await fetch(url, {
        method: "POST",
        headers,
        body: payloadStr,
        signal: AbortSignal.timeout(10000),
      });
      timeMs = Date.now() - startTime;
    } catch (fetchError) {
      timeMs = Date.now() - startTime;
      errorMsg = (fetchError as Error).message;
      if (errorMsg.includes("timeout")) errorMsg = "Webhook timed out (10s)";

      await logDelivery(userId, {
        id: crypto.randomUUID(),
        event: requestedEventType,
        meeting_id: meetingIdForLog,
        meeting_name: meetingNameForLog,
        status: "failed",
        attempts: 1,
        max_attempts: 1,
        response_status: null,
        response_time_ms: timeMs,
        endpoint_url: url,
        created_at: new Date().toISOString(),
        last_attempt_at: new Date().toISOString(),
      });

      return NextResponse.json(
        { success: false, error: errorMsg },
        { status: 500 }
      );
    }

    await logDelivery(userId, {
      id: crypto.randomUUID(),
      event: requestedEventType,
      meeting_id: meetingIdForLog,
      meeting_name: meetingNameForLog,
      status: webhookRes.ok ? "delivered" : "failed",
      attempts: 1,
      max_attempts: 1,
      response_status: webhookRes.status,
      response_time_ms: timeMs,
      endpoint_url: url,
      created_at: new Date().toISOString(),
      last_attempt_at: new Date().toISOString(),
    });

    return NextResponse.json({
      success: webhookRes.ok,
      status: webhookRes.status,
      time_ms: timeMs,
      event_type: requestedEventType,
      used_real_meeting: !!recentMeeting,
      ...(!webhookRes.ok && { error: `HTTP ${webhookRes.status}` }),
    });
  } catch (error) {
    const msg = (error as Error).message;
    return NextResponse.json(
      {
        success: false,
        error: msg.includes("timeout") ? "Webhook timed out (10s)" : msg,
      },
      { status: 500 }
    );
  }
}
