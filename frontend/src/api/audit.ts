import { API_BASE as BASE } from "./base";
import { request } from "./client";

export interface AuditEntry {
  username: string;
  action: string;
  target_type: string;
  target_id: string;
  details: string | null;
  created_at: string;
}

export async function listAuditLog(): Promise<AuditEntry[]> {
  const response = await request(`${BASE}/audit`);
  if (!response.ok) throw new Error("Couldn't load the audit log.");
  return response.json();
}
