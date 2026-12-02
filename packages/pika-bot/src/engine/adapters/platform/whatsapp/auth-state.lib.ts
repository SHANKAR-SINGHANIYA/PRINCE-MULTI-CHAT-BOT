import { randomUUID } from 'node:crypto';
import { rm } from 'node:fs/promises';
import { join } from 'node:path';
import QRCode from 'qrcode';
import { deleteMongoWhatsAppAuthState } from './mongo-auth-state.lib.js';

const TTL_MS = 5 * 60_000;
const PAIRING_REQUEST_TIMEOUT_MS = 15_000;

export class WhatsAppPairingRequestTimeoutError extends Error {
  constructor() {
    super('WhatsApp pairing request timed out. Wait for the QR to refresh, then try again.');
    this.name = 'WhatsAppPairingRequestTimeoutError';
  }
}

export type WhatsAppAuthStatus = 'waiting' | 'qr' | 'pairing' | 'linked' | 'logged-out' | 'error';
interface Attempt {
  id: string;
  userId: string;
  sessionId: string;
  status: WhatsAppAuthStatus;
  qr?: string;
  pairingCode?: string;
  error?: string;
  expiresAt: number;
  requestPairingCode?: (phone: string) => Promise<string>;
}

const attempts = new Map<string, Attempt>();
const bySession = new Map<string, string>();
const updateVersions = new WeakMap<Attempt, number>();

function sessionKey(userId: string, sessionId: string): string {
  return `${userId}:whatsapp:${sessionId}`;
}
function prune(): void {
  const now = Date.now();
  for (const [id, attempt] of attempts) {
    if (attempt.expiresAt <= now) {
      if (attempt.requestPairingCode || attempt.status === 'linked') {
        attempt.expiresAt = now + TTL_MS;
        continue;
      }
      attempts.delete(id);
      if (bySession.get(sessionKey(attempt.userId, attempt.sessionId)) === id) bySession.delete(sessionKey(attempt.userId, attempt.sessionId));
    }
  }
}
export function ensureWhatsAppLoginAttempt(userId: string, sessionId: string): Attempt {
  prune();
  const existing = bySession.get(sessionKey(userId, sessionId));
  if (existing && attempts.has(existing)) return attempts.get(existing)!;
  const attempt: Attempt = { id: randomUUID(), userId, sessionId, status: 'waiting', expiresAt: Date.now() + TTL_MS };
  attempts.set(attempt.id, attempt);
  bySession.set(sessionKey(userId, sessionId), attempt.id);
  return attempt;
}
export function updateWhatsAppAttempt(
  userId: string,
  sessionId: string,
  update: {
    status?: WhatsAppAuthStatus;
    error?: string | undefined;
    requestPairingCode?: Attempt['requestPairingCode'] | undefined;
    pairingCode?: string | undefined;
    qr?: string | undefined;
  },
): void {
  const attempt = ensureWhatsAppLoginAttempt(userId, sessionId);
  const version = (updateVersions.get(attempt) ?? 0) + 1;
  updateVersions.set(attempt, version);
  const { qr, ...fields } = update;
  if (update.status === 'waiting' && !('error' in update)) delete attempt.error;
  if (update.status === 'linked' || update.status === 'logged-out' || update.status === 'error') {
    delete attempt.qr;
    delete attempt.pairingCode;
  }
  if ('qr' in update) delete attempt.qr;
  Object.assign(attempt, fields, { expiresAt: Date.now() + TTL_MS });
  if (qr) {
    void QRCode.toDataURL(qr, { margin: 1 }).then((dataUrl) => {
      if (attempts.get(attempt.id) !== attempt || updateVersions.get(attempt) !== version) return;
      attempt.qr = dataUrl;
      attempt.status = 'qr';
      delete attempt.error;
    }).catch(() => {
      if (attempts.get(attempt.id) !== attempt || updateVersions.get(attempt) !== version) return;
      attempt.status = 'error';
      attempt.error = 'Could not generate the WhatsApp QR code. Please restart the link.';
    });
  }
}
export function getWhatsAppAttempt(userId: string, sessionId: string, id: string): Attempt | null {
  prune();
  const attempt = attempts.get(id);
  return attempt && attempt.userId === userId && attempt.sessionId === sessionId ? attempt : null;
}
export async function requestWhatsAppPairingCode(userId: string, sessionId: string, id: string, phone: string): Promise<string> {
  const attempt = getWhatsAppAttempt(userId, sessionId, id);
  if (!attempt?.requestPairingCode) throw new Error('WhatsApp session is not ready for pairing code');
  if (!/^\+[1-9]\d{7,14}$/.test(phone)) throw new Error('Phone number must be in E.164 format');
  const handler = attempt.requestPairingCode;
  let timeout: ReturnType<typeof setTimeout> | undefined;
  const code = await Promise.race([
    handler(phone.replace(/\D/g, '')),
    new Promise<never>((_, reject) => {
      timeout = setTimeout(() => reject(new WhatsAppPairingRequestTimeoutError()), PAIRING_REQUEST_TIMEOUT_MS);
    }),
  ]).finally(() => {
    if (timeout) clearTimeout(timeout);
  });
  if (getWhatsAppAttempt(userId, sessionId, id) !== attempt || attempt.requestPairingCode !== handler) {
    throw new Error('WhatsApp connection changed. Wait for a new QR and try again.');
  }
  updateWhatsAppAttempt(userId, sessionId, { status: 'pairing', pairingCode: code, qr: undefined, error: undefined });
  return code;
}
export function registerWhatsAppSocket(userId: string, sessionId: string, requestPairingCode: (phone: string) => Promise<string>): void {
  const attempt = ensureWhatsAppLoginAttempt(userId, sessionId);
  attempt.requestPairingCode = requestPairingCode;
}
export function unregisterWhatsAppSocket(
  userId: string,
  sessionId: string,
  requestPairingCode: (phone: string) => Promise<string>,
): void {
  const id = bySession.get(sessionKey(userId, sessionId));
  if (!id) return;
  const attempt = attempts.get(id);
  if (attempt?.requestPairingCode === requestPairingCode) {
    delete attempt.requestPairingCode;
  }
}
export function clearWhatsAppAuthState(userId: string, sessionId: string): void {
  const id = bySession.get(sessionKey(userId, sessionId));
  if (id) attempts.delete(id);
  bySession.delete(sessionKey(userId, sessionId));
}
export async function deleteWhatsAppAuthDirectory(userId: string, sessionId: string): Promise<void> {
  if (process.env['DATABASE_TYPE'] === 'mongodb') {
    await deleteMongoWhatsAppAuthState(userId, sessionId);
    return;
  }
  await rm(join(process.env['WHATSAPP_AUTH_DIR'] ?? 'data/whatsapp-auth', userId, sessionId), { recursive: true, force: true });
}
export function publicWhatsAppAttempt(attempt: Attempt): {
  attemptId: string; status: WhatsAppAuthStatus; qr?: string; pairingCode?: string; error?: string; expiresAt: number;
} {
  return {
    attemptId: attempt.id,
    status: attempt.status,
    ...(attempt.qr ? { qr: attempt.qr } : {}),
    ...(attempt.pairingCode ? { pairingCode: attempt.pairingCode } : {}),
    ...(attempt.error ? { error: attempt.error } : {}),
    expiresAt: attempt.expiresAt,
  };
}
