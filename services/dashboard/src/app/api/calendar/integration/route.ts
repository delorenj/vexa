import { NextRequest, NextResponse } from "next/server";
import { getAuthenticatedUserId } from "@/lib/auth-utils";
import { getUserById, updateUser } from "@/lib/vexa-admin-api";

type GoogleCalendarBlock = {
  oauth?: {
    refresh_token?: string;
    access_token?: string;
    expires_at?: number;
    scope?: string;
  };
  preferences?: {
    auto_join?: boolean;
    lead_time_minutes?: number;
  };
};

function extractGoogleCalendar(data: unknown): GoogleCalendarBlock {
  if (!data || typeof data !== "object") return {};
  const gc = (data as Record<string, unknown>).google_calendar;
  if (!gc || typeof gc !== "object") return {};
  return gc as GoogleCalendarBlock;
}

export async function GET() {
  const userId = await getAuthenticatedUserId();
  if (!userId) {
    return NextResponse.json({ error: "Not authenticated" }, { status: 401 });
  }

  const userResult = await getUserById(userId);
  if (!userResult.success || !userResult.data) {
    return NextResponse.json(
      { error: userResult.error?.message || "Failed to load user" },
      { status: 500 }
    );
  }

  const gc = extractGoogleCalendar(userResult.data.data);
  const connected = Boolean(gc.oauth?.refresh_token);
  const prefs = gc.preferences || {};

  return NextResponse.json({
    connected,
    preferences: connected
      ? {
          auto_join: prefs.auto_join ?? true,
          lead_time_minutes: prefs.lead_time_minutes ?? 2,
        }
      : null,
  });
}

export async function PATCH(req: NextRequest) {
  const userId = await getAuthenticatedUserId();
  if (!userId) {
    return NextResponse.json({ error: "Not authenticated" }, { status: 401 });
  }

  const body = (await req.json().catch(() => ({}))) as {
    auto_join?: boolean;
    lead_time_minutes?: number;
  };

  const userResult = await getUserById(userId);
  if (!userResult.success || !userResult.data) {
    return NextResponse.json(
      { error: userResult.error?.message || "Failed to load user" },
      { status: 500 }
    );
  }

  const existingData =
    userResult.data.data && typeof userResult.data.data === "object"
      ? (userResult.data.data as Record<string, unknown>)
      : {};
  const existingGc = extractGoogleCalendar(existingData);
  if (!existingGc.oauth?.refresh_token) {
    return NextResponse.json({ error: "Calendar not connected" }, { status: 400 });
  }

  const nextPrefs = {
    auto_join: typeof body.auto_join === "boolean" ? body.auto_join : (existingGc.preferences?.auto_join ?? true),
    lead_time_minutes:
      typeof body.lead_time_minutes === "number" && body.lead_time_minutes >= 0
        ? body.lead_time_minutes
        : (existingGc.preferences?.lead_time_minutes ?? 2),
  };

  const updatedData: Record<string, unknown> = {
    ...existingData,
    google_calendar: {
      ...existingGc,
      preferences: nextPrefs,
    },
  };

  const patchResult = await updateUser(userId, { data: updatedData });
  if (!patchResult.success) {
    return NextResponse.json(
      { error: patchResult.error?.message || "Failed to update preferences" },
      { status: 500 }
    );
  }

  return NextResponse.json({ success: true, preferences: nextPrefs });
}

export async function DELETE() {
  const userId = await getAuthenticatedUserId();
  if (!userId) {
    return NextResponse.json({ error: "Not authenticated" }, { status: 401 });
  }

  const userResult = await getUserById(userId);
  if (!userResult.success || !userResult.data) {
    return NextResponse.json(
      { error: userResult.error?.message || "Failed to load user" },
      { status: 500 }
    );
  }

  const existingData =
    userResult.data.data && typeof userResult.data.data === "object"
      ? { ...(userResult.data.data as Record<string, unknown>) }
      : {};
  delete existingData.google_calendar;

  const patchResult = await updateUser(userId, { data: existingData });
  if (!patchResult.success) {
    return NextResponse.json(
      { error: patchResult.error?.message || "Failed to disconnect" },
      { status: 500 }
    );
  }

  return NextResponse.json({ success: true });
}
