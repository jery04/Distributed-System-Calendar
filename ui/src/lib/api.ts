/**
 * Api script.
 * Provides implementation and supporting behavior for the project.
 */
import type { Envelope, CommandResponse, SyncPage } from "../types/protocol";  // Imports implementation dependencies

// The reference deployment exposes three stateless APIs. The Vite dev/preview
// proxy serves them under /api/1..3 (same origin), so the UI can fail over
// without CORS changes. A deployment behind another reverse proxy can override
// the comma-separated list at build time with VITE_API_BASES.
const CONFIGURED_API_BASES = String(import.meta.env.VITE_API_BASES ?? "")
  .split(",")
  .map((base) => base.trim().replace(/\/+$/, ""))
  .filter(Boolean);
const API_BASES = CONFIGURED_API_BASES.length > 0
  ? CONFIGURED_API_BASES
  : ["/api/1", "/api/2", "/api/3"];
const REQUEST_TIMEOUT_MS = 8000;
let activeApiIndex = 0;

/**

 * Describe what fetchWithTimeout function does.

 */

async function fetchWithTimeout(base: string, path: string, init: RequestInit): Promise<Response> {
  const controller = new AbortController();
  const timer = window.setTimeout(() => controller.abort(), REQUEST_TIMEOUT_MS);
  try {
    return await fetch(`${base}${path}`, { ...init, signal: controller.signal });
  } finally {
    window.clearTimeout(timer);
  }
}

/**

 * Describe what apiFetch function does.

 */

async function apiFetch(path: string, init: RequestInit = {}): Promise<Response> {
  let lastResponse: Response | undefined;
  let lastError: unknown;
  for (let offset = 0; offset < API_BASES.length; offset += 1) {
    const index = (activeApiIndex + offset) % API_BASES.length;
    try {
      const response = await fetchWithTimeout(API_BASES[index], path, init);
      if (response.status >= 500) {
        lastResponse = response;
        continue;
      }
      activeApiIndex = index;
      return response;
    } catch (error) {
      lastError = error;
    }
  }
  // If every API answered, return the last server response so callers can
  // surface its structured detail (for example a cluster-wide 503).
  if (lastResponse) return lastResponse;
  throw lastError instanceof Error
    ? lastError
    : new Error("No se pudo conectar con ninguna API.");
}

export interface AuthSession {
  user_id: string;
  access_token: string;
  token_type: "bearer";
}

/**

 * Describe what ApiError class does.

 */

export class ApiError extends Error {
  status: number;

  constructor(status: number, message: string) {
    super(message);
    this.name = "ApiError";
    this.status = status;
  }
}

/**

 * Describe what readJson function does.

 */

async function readJson(response: Response): Promise<unknown> {
  try {
    return await response.json();
  } catch {
    return undefined;
  }
}

/**

 * Describe what authRequest function does.

 */

async function authRequest(path: string, user_id: string, password: string): Promise<AuthSession> {
  const response = await apiFetch(`/v1/auth/${path}`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ user_id, password })
  });
  const data = await readJson(response) as
    | {
        detail?: { reason?: string };
        access_token?: unknown;
        user_id?: unknown;
      }
    | undefined;
  if (!response.ok) {
    const reason = data?.detail?.reason;
    const messages: Record<string, string> = {
      invalid_user_id: "Usa un identificador de 3 a 32 caracteres: letras, números, punto, guion o guion bajo.",
      weak_password: "La contraseña debe tener al menos 8 caracteres.",
      user_id_taken: "Ese identificador ya está en uso.",
      invalid_credentials: "Identificador o contraseña incorrectos.",
      authentication_not_configured: "El backend todavía no está configurado para autenticar usuarios."
    };
    throw new Error(messages[reason ?? ""] ?? `No se pudo completar la autenticación (HTTP ${response.status}).`);
  }
  if (!data || typeof data.access_token !== "string" || typeof data.user_id !== "string") {
    throw new Error("El backend devolvió una respuesta inesperada.");
  }
  return { user_id: data.user_id, access_token: data.access_token, token_type: "bearer" };
}

/**

 * Describe what register function does.

 */

export function register(user_id: string, password: string): Promise<AuthSession> {
  return authRequest("register", user_id, password);
}

/**

 * Describe what login function does.

 */

export function login(user_id: string, password: string): Promise<AuthSession> {
  return authRequest("login", user_id, password);
}

/**

 * Describe what validateSession function does.

 */

export async function validateSession(token: string): Promise<string> {
  const response = await apiFetch(`/v1/auth/me`, {
    headers: authHeaders(token)
  });
  if (!response.ok) {
    if (response.status === 401 || response.status === 403) {
      throw new ApiError(response.status, "Tu sesión venció. Inicia sesión de nuevo.");
    }
    // Keep the stored session during a transient outage or leader election:
    // the UI can continue from its local projection and retry later.
    throw new ApiError(response.status, `No se pudo validar la sesión (HTTP ${response.status}).`);
  }
  const data = await readJson(response) as { user_id?: unknown } | undefined;
  if (!data || typeof data.user_id !== "string") {
    throw new Error("El backend devolvió una respuesta inesperada.");
  }
  return data.user_id;
}

/**

 * Describe what validateUser function does.

 */

export async function validateUser(user_id: string, token: string): Promise<boolean> {
  const response = await apiFetch(`/v1/users/validate`, {
    method: "POST",
    headers: { ...authHeaders(token), "Content-Type": "application/json" },
    body: JSON.stringify({ user_id })
  });
  const data = await readJson(response) as { exists?: unknown; detail?: { reason?: string } } | undefined;
  if (!response.ok) {
    throw new Error(data?.detail?.reason ?? `No se pudo verificar el usuario (HTTP ${response.status}).`);
  }
  if (!data || typeof data.exists !== "boolean") {
    throw new Error("El backend devolvió una respuesta inesperada.");
  }
  return data.exists;
}

/**

 * Describe what searchUsers function does.

 */

export async function searchUsers(query: string, token: string): Promise<string[]> {
  const params = new URLSearchParams({ q: query });
  const response = await apiFetch(`/v1/users/search?${params}`, {
    headers: authHeaders(token)
  });
  const data = await readJson(response) as { users?: unknown } | undefined;
  if (!response.ok) {
    throw new Error(`No se pudo buscar usuarios (HTTP ${response.status})`);
  }
  if (!data || !Array.isArray(data.users) || !data.users.every((user) => typeof user === "string")) {
    throw new Error("El backend devolvió una respuesta inesperada.");
  }
  return data.users;
}

/**

 * Describe what authHeaders function does.

 */

function authHeaders(token: string): HeadersInit {
  if (!token.trim()) throw new Error("Configura el token Bearer de este usuario");
  return { Authorization: `Bearer ${token.trim()}` };
}

/**

 * Describe what registerDeviceKey function does.

 */

export async function registerDeviceKey(token: string, keyId: string, publicKey: string): Promise<void> {
  const response = await apiFetch(`/v1/keys`, {
    method: "POST",
    headers: { ...authHeaders(token), "Content-Type": "application/json" },
    body: JSON.stringify({ key_id: keyId, public_key: publicKey })
  });
  if (!response.ok) {
    const data = await readJson(response) as { detail?: { reason?: string } } | undefined;
    throw new Error(data?.detail?.reason ?? `No se pudo registrar la clave del dispositivo (HTTP ${response.status}).`);
  }
}

/**

 * Describe what applyCommand function does.

 */

export async function applyCommand(command: Envelope, token: string): Promise<CommandResponse> {
  const response = await apiFetch(`/v1/commands`, {
    method: "POST",
    headers: { ...authHeaders(token), "Content-Type": "application/json" },
    body: JSON.stringify(command)
  });
  const data = await readJson(response);
  if (!response.ok) {
    if (!data || typeof data !== "object") {
      // Throwing keeps the outbox item retryable instead of parking it as a
      // permanent rejection when a proxy returns a non-JSON error page.
      throw new Error(`El backend devolvió una respuesta no JSON (HTTP ${response.status}).`);
    }
    const detail = (data as { detail?: unknown }).detail;
    const normalized = (
      detail !== null && typeof detail === "object" ? detail : data
    ) as Record<string, unknown>;
    return {
      ...normalized,
      detail: normalized,
      code: response.status
    } as CommandResponse;
  }
  if (!data || typeof data !== "object") {
    throw new Error("El backend devolvió una respuesta inesperada.");
  }
  return data as CommandResponse;
}

/**

 * Describe what sync function does.

 */

export async function sync(
  token: string,
  since = 0,
  limit = 100,
  includeSnapshot = true
): Promise<SyncPage> {
  const params = new URLSearchParams({
    since: String(since),
    limit: String(limit),
    include_snapshot: String(includeSnapshot)
  });
  const response = await apiFetch(`/v1/sync?${params}`, {
    headers: authHeaders(token)
  });
  if (!response.ok) throw new Error(`Sync failed: ${response.status}`);
  return await response.json() as SyncPage;
}

/**

 * Describe what availability function does.

 */

export async function availability(
  users: string[],
  token: string,
  start?: string,
  end?: string,
  excludeUid?: string
) {
  const params = new URLSearchParams();
  if (users.length) params.set("users", users.join(","));
  if (start) params.set("start", start);
  if (end) params.set("end", end);
  if (excludeUid) params.set("exclude_uid", excludeUid);
  const response = await apiFetch(`/v1/availability?${params}`, {
    headers: authHeaders(token)
  });
  if (!response.ok) throw new Error(`Availability failed: ${response.status}`);
  return await response.json() as { users: Record<string, "busy" | "available">; as_of: number };
}

/**

 * Describe what getStatus function does.

 */

export async function getStatus(token: string) {
  const [statusResponse, healthResponse] = await Promise.all([
    apiFetch(`/v1/status`, { headers: authHeaders(token) }),
    apiFetch(`/health`)
  ]);
  if (!statusResponse.ok || !healthResponse.ok) throw new Error("Backend unavailable");
  return {
    status: await statusResponse.json(),
    health: await healthResponse.json()
  };
}
