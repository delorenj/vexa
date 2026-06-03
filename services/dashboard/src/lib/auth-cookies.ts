/**
 * Centralized auth cookie names.
 *
 * Defaults match the names baked into production builds (vexa-token /
 * vexa-user-info) so existing sessions survive a redeploy. Override per
 * environment via VEXA_AUTH_COOKIE_NAME / VEXA_USER_INFO_COOKIE_NAME.
 */

export function getAuthCookieName(): string {
  return process.env.VEXA_AUTH_COOKIE_NAME || "vexa-token";
}

export function getUserInfoCookieName(): string {
  return process.env.VEXA_USER_INFO_COOKIE_NAME || "vexa-user-info";
}
