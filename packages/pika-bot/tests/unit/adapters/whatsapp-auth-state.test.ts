import { describe, expect, it, vi } from 'vitest';
import QRCode from 'qrcode';
vi.mock('qrcode', () => ({
  default: { toDataURL: vi.fn().mockResolvedValue('data:image/png;base64,encoded') },
}));
vi.mock('@/engine/adapters/platform/whatsapp/mongo-auth-state.lib.js', () => ({
  deleteMongoWhatsAppAuthState: vi.fn(),
}));
import {
  ensureWhatsAppLoginAttempt,
  getWhatsAppAttempt,
  publicWhatsAppAttempt,
  registerWhatsAppSocket,
  requestWhatsAppPairingCode,
  unregisterWhatsAppSocket,
  updateWhatsAppAttempt,
  WhatsAppPairingRequestTimeoutError,
} from '@/engine/adapters/platform/whatsapp/auth-state.lib.js';

describe('WhatsApp transient login attempts', () => {
  it('scopes attempts to the authenticated owner and opaque attempt id', () => {
    const attempt = ensureWhatsAppLoginAttempt('owner-a', 'session-a');
    expect(getWhatsAppAttempt('owner-a', 'session-a', attempt.id)?.id).toBe(attempt.id);
    expect(getWhatsAppAttempt('owner-b', 'session-a', attempt.id)).toBeNull();
    expect(publicWhatsAppAttempt(attempt)).not.toHaveProperty('requestPairingCode');
  });

  it('expires attempts after the five minute TTL', () => {
    vi.useFakeTimers();
    const attempt = ensureWhatsAppLoginAttempt('ttl-owner', 'ttl-session');
    vi.advanceTimersByTime(5 * 60_000 + 1);
    expect(getWhatsAppAttempt('ttl-owner', 'ttl-session', attempt.id)).toBeNull();
    vi.useRealTimers();
  });

  it('keeps an active socket available after the attempt TTL', () => {
    vi.useFakeTimers();
    const attempt = ensureWhatsAppLoginAttempt('active-owner', 'active-session');
    registerWhatsAppSocket('active-owner', 'active-session', async () => 'code');
    vi.advanceTimersByTime(5 * 60_000 + 1);
    expect(getWhatsAppAttempt('active-owner', 'active-session', attempt.id)).toBe(attempt);
    vi.useRealTimers();
  });

  it('keeps the linked status available after the attempt TTL', () => {
    vi.useFakeTimers();
    const attempt = ensureWhatsAppLoginAttempt('linked-ttl-owner', 'linked-ttl-session');
    updateWhatsAppAttempt('linked-ttl-owner', 'linked-ttl-session', { status: 'linked' });
    vi.advanceTimersByTime(5 * 60_000 + 1);
    expect(getWhatsAppAttempt('linked-ttl-owner', 'linked-ttl-session', attempt.id)?.status).toBe('linked');
    vi.useRealTimers();
  });

  it('publishes an encoded QR only after conversion', async () => {
    const attempt = ensureWhatsAppLoginAttempt('qr-owner', 'qr-session');
    updateWhatsAppAttempt('qr-owner', 'qr-session', { qr: 'raw-whatsapp-qr' });
    expect(attempt.qr).toBeUndefined();
    await vi.waitFor(() => expect(attempt.status).toBe('qr'));
    expect(attempt.qr).toBe('data:image/png;base64,encoded');
  });

  it('does not restore a QR after the connection has linked', async () => {
    let resolveQr!: (value: string) => void;
    vi.mocked(QRCode.toDataURL).mockImplementationOnce(() => new Promise<string>((resolve) => { resolveQr = resolve; }) as never);
    const attempt = ensureWhatsAppLoginAttempt('linked-owner', 'linked-session');
    updateWhatsAppAttempt('linked-owner', 'linked-session', { qr: 'raw-whatsapp-qr' });
    updateWhatsAppAttempt('linked-owner', 'linked-session', { status: 'linked' });
    resolveQr('data:image/png;base64,late');
    await Promise.resolve();
    expect(attempt.status).toBe('linked');
    expect(attempt.qr).toBeUndefined();
  });

  it('rejects a pairing code returned by a disconnected socket', async () => {
    let resolveCode!: (value: string) => void;
    const handler = () => new Promise<string>((resolve) => { resolveCode = resolve; });
    const attempt = ensureWhatsAppLoginAttempt('race-owner', 'race-session');
    registerWhatsAppSocket('race-owner', 'race-session', handler);
    const request = requestWhatsAppPairingCode('race-owner', 'race-session', attempt.id, '+15551234567');
    unregisterWhatsAppSocket('race-owner', 'race-session', handler);
    resolveCode('12345678');
    await expect(request).rejects.toThrow('WhatsApp connection changed');
    expect(attempt.pairingCode).toBeUndefined();
  });

  it('does not call a socket after it has been unregistered', async () => {
    const handler = vi.fn(async () => 'unused');
    const attempt = ensureWhatsAppLoginAttempt('closed-owner', 'closed-session');
    registerWhatsAppSocket('closed-owner', 'closed-session', handler);
    unregisterWhatsAppSocket('closed-owner', 'closed-session', handler);

    await expect(
      requestWhatsAppPairingCode('closed-owner', 'closed-session', attempt.id, '+15551234567'),
    ).rejects.toThrow('WhatsApp session is not ready for pairing code');
    expect(handler).not.toHaveBeenCalled();
  });

  it('times out when WhatsApp does not return a pairing code', async () => {
    vi.useFakeTimers();
    const handler = vi.fn(() => new Promise<string>(() => {}));
    const attempt = ensureWhatsAppLoginAttempt('timeout-owner', 'timeout-session');
    registerWhatsAppSocket('timeout-owner', 'timeout-session', handler);

    const request = requestWhatsAppPairingCode(
      'timeout-owner',
      'timeout-session',
      attempt.id,
      '+15551234567',
    );
    const assertion = expect(request).rejects.toBeInstanceOf(WhatsAppPairingRequestTimeoutError);
    await vi.advanceTimersByTimeAsync(15_000);
    await assertion;
    vi.useRealTimers();
  });
});
