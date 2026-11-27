import { API_BASE as BASE } from "./base";
import { describeFailure } from "./settings";
import { request } from "./client";

export interface BrowserSession {
  session_id: string;
  created_at: string;
  expires_at: string;
  current: boolean;
}

export async function listOwnSessions(): Promise<BrowserSession[]> {
  const response = await request(`${BASE}/auth/sessions`);
  if (!response.ok) throw new Error(await describeFailure(response, "Couldn't load your sessions."));
  return (await response.json()).sessions;
}

export async function revokeOwnSession(id: string): Promise<void> {
  const response = await request(`${BASE}/auth/sessions/${encodeURIComponent(id)}/revoke`, {
    method: "POST",
  });
  if (!response.ok) throw new Error(await describeFailure(response, "Couldn't end this session."));
}
