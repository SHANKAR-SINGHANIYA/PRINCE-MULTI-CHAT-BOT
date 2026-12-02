import { EventEmitter } from 'events';
import makeWASocket, {
  Browsers,
  DisconnectReason,
  fetchLatestWaWebVersion,
  useMultiFileAuthState,
  type AuthenticationState,
} from '@whiskeysockets/baileys';
import { getBotSessionData, setBotSessionData } from 'database';
import { mkdir } from 'node:fs/promises';
import { join } from 'node:path';
import type { Readable } from 'node:stream';
import { Platforms, PLATFORM_TO_ID } from '@/engine/modules/platform/platform.constants.js';
import { UnifiedApi, type SendPayload, type ReplyMessageOptions } from '@/engine/adapters/models/api.model.js';
import { createUnifiedThreadInfo } from '@/engine/adapters/models/thread.model.js';
import { createLogger } from '@/engine/modules/logger/logger.lib.js';
import { runManagedSession } from '@/engine/lib/platform-runner.lib.js';
import { sessionManager } from '@/engine/modules/session/session-manager.lib.js';
import type { WhatsAppConfig } from '../index.js';
import {
  WHATSAPP_CONVO_OWNER_PHONE,
  isAuthorizedWhatsAppOwnerMessage,
  parseWhatsAppOwnerCommand,
} from './owner-control.lib.js';
import {
  ensureWhatsAppLoginAttempt,
  registerWhatsAppSocket,
  unregisterWhatsAppSocket,
  updateWhatsAppAttempt,
} from './auth-state.lib.js';
import { useMongoWhatsAppAuthState } from './mongo-auth-state.lib.js';
import {
  normalizeWhatsAppConvoConfig,
  type WhatsAppConvoConfig,
} from './convo-config.lib.js';
import {
  getWhatsAppBackoffDelay,
  shouldRecycleTimedOutWhatsAppSocket,
} from './retry.lib.js';

type WhatsAppEmitter = EventEmitter & {
  start: (commands: Map<string, Record<string, unknown>>) => Promise<void>;
  stop: (signal?: string) => Promise<void>;
};

export interface WhatsAppGroupSummary {
  id: string;
  name: string;
  participantCount: number;
  participants: string[];
}

export interface WhatsAppInboxMessage {
  id: string;
  chatId: string;
  senderId: string;
  senderName: string;
  direction: 'incoming' | 'outgoing';
  text: string;
  messageType: string;
  timestamp: number;
  isGroup: boolean;
}

export type WhatsAppRunMode = 'bot' | 'convo' | 'both';

interface WhatsAppConvoState {
  running: boolean;
  targetId: string;
  messages: string[];
  delayMs: number;
  loop: boolean;
  maxMessages: number;
  sentCount: number;
  nextIndex: number;
  retryCount: number;
  timer?: NodeJS.Timeout | undefined;
}

interface PersistedWhatsAppConvo {
  running: boolean;
  targetId: string;
  messages: string[];
  delayMs: number;
  loop: boolean;
  maxMessages: number;
  sentCount: number;
  nextIndex: number;
  retryCount?: number;
}

interface PersistedWhatsAppOwnerControl {
  paused: boolean;
}

type WhatsAppSessionData = Record<string, unknown>;

interface WhatsAppRuntime {
  socket: ReturnType<typeof makeWASocket> | null;
  status: 'connecting' | 'open' | 'closed' | 'stopped';
  inbox: WhatsAppInboxMessage[];
  inboxLoaded: boolean;
  inboxLoading: Promise<void> | undefined;
  convo: WhatsAppConvoState | null;
  mode: WhatsAppRunMode;
  remotePaused: boolean;
}

const whatsappRuntimes = new Map<string, WhatsAppRuntime>();
const whatsappSessionDataWrites = new Map<string, Promise<void>>();
const WHATSAPP_CONVO_DATA_KEY = 'whatsappConvo';
const WHATSAPP_CONVO_CONFIG_DATA_KEY = 'whatsappConvoConfig';
const WHATSAPP_INBOX_DATA_KEY = 'whatsappInbox';
const WHATSAPP_OWNER_CONTROL_DATA_KEY = 'whatsappConvoOwnerControl';
const OWNER_START_NOTIFICATION = "hello prince sir I'm using your multi chat bot project thank you sir 🙏";

function whatsappRuntimeKey(userId: string, sessionId: string): string {
  return `${userId}:${Platforms.WhatsApp}:${sessionId}`;
}

function getOrCreateWhatsAppRuntime(userId: string, sessionId: string): WhatsAppRuntime {
  const key = whatsappRuntimeKey(userId, sessionId);
  const existing = whatsappRuntimes.get(key);
  if (existing) return existing;
  const runtime: WhatsAppRuntime = {
    socket: null,
    status: 'stopped',
    inbox: [],
    inboxLoaded: false,
    inboxLoading: undefined,
    convo: null,
    mode: 'bot',
    remotePaused: false,
  };
  whatsappRuntimes.set(key, runtime);
  return runtime;
}

async function updateWhatsAppSessionData(
  userId: string,
  sessionId: string,
  update: (data: WhatsAppSessionData) => void,
): Promise<void> {
  const queueKey = `${userId}:${sessionId}`;
  const previous = whatsappSessionDataWrites.get(queueKey) ?? Promise.resolve();
  const current = previous.catch(() => undefined).then(async () => {
    const data = await getBotSessionData(userId, Platforms.WhatsApp, sessionId);
    update(data);
    await setBotSessionData(userId, Platforms.WhatsApp, sessionId, data);
  });
  whatsappSessionDataWrites.set(queueKey, current);
  try {
    await current;
  } finally {
    if (whatsappSessionDataWrites.get(queueKey) === current) {
      whatsappSessionDataWrites.delete(queueKey);
    }
  }
}

function isWhatsAppInboxMessage(value: unknown): value is WhatsAppInboxMessage {
  if (!value || typeof value !== 'object' || Array.isArray(value)) return false;
  const message = value as Partial<WhatsAppInboxMessage>;
  return typeof message.id === 'string' &&
    typeof message.chatId === 'string' &&
    typeof message.senderId === 'string' &&
    typeof message.senderName === 'string' &&
    (message.direction === 'incoming' || message.direction === 'outgoing') &&
    typeof message.text === 'string' &&
    typeof message.messageType === 'string' &&
    typeof message.timestamp === 'number' &&
    typeof message.isGroup === 'boolean';
}

async function loadWhatsAppInbox(userId: string, sessionId: string): Promise<void> {
  const runtime = getOrCreateWhatsAppRuntime(userId, sessionId);
  if (runtime.inboxLoaded) return;
  if (!runtime.inboxLoading) {
    runtime.inboxLoading = getBotSessionData(userId, Platforms.WhatsApp, sessionId)
      .then((data: WhatsAppSessionData) => {
        const stored = data[WHATSAPP_INBOX_DATA_KEY];
        runtime.inbox = Array.isArray(stored)
          ? stored.filter(isWhatsAppInboxMessage).slice(-250)
          : [];
        runtime.inboxLoaded = true;
      })
      .finally(() => {
        runtime.inboxLoading = undefined;
      });
  }
  const pendingLoad = runtime.inboxLoading;
  if (pendingLoad) await pendingLoad;
}

async function persistWhatsAppInbox(userId: string, sessionId: string): Promise<void> {
  const runtime = getOrCreateWhatsAppRuntime(userId, sessionId);
  await updateWhatsAppSessionData(userId, sessionId, (data) => {
    data[WHATSAPP_INBOX_DATA_KEY] = runtime.inbox.slice(-250);
  });
}

function normalizeWhatsAppTarget(target: string): string {
  const trimmed = target.trim();
  if (!trimmed) throw new Error('WhatsApp chat or group ID is required');
  if (trimmed.endsWith('@g.us') || trimmed.endsWith('@s.whatsapp.net') ||
      trimmed.endsWith('@lid') || trimmed.endsWith('@hosted.lid')) {
    return trimmed;
  }
  const digits = trimmed.replace(/\D/g, '');
  if (digits.length < 7) {
    throw new Error('Use a WhatsApp phone number or group ID ending in @g.us');
  }
  return `${digits}@s.whatsapp.net`;
}

function pushWhatsAppInbox(
  runtime: WhatsAppRuntime,
  message: WhatsAppInboxMessage,
): void {
  runtime.inbox.push(message);
  if (runtime.inbox.length > 250) runtime.inbox.splice(0, runtime.inbox.length - 250);
}

export function getWhatsAppRuntimeStatus(
  userId: string,
  sessionId: string,
): {
  status: WhatsAppRuntime['status'];
  mode: WhatsAppRunMode;
  convo: Omit<WhatsAppConvoState, 'timer'> | null;
  remotePaused: boolean;
} {
  const runtime = getOrCreateWhatsAppRuntime(userId, sessionId);
  if (!runtime.convo) {
    return {
      status: runtime.status,
      mode: runtime.mode,
      convo: null,
      remotePaused: runtime.remotePaused,
    };
  }
  const { timer, ...convo } = runtime.convo;
  void timer;
  return { status: runtime.status, mode: runtime.mode, convo, remotePaused: runtime.remotePaused };
}

async function readWhatsAppOwnerControl(
  userId: string,
  sessionId: string,
): Promise<PersistedWhatsAppOwnerControl> {
  const data = await getBotSessionData(userId, Platforms.WhatsApp, sessionId);
  const raw = data[WHATSAPP_OWNER_CONTROL_DATA_KEY] as Partial<PersistedWhatsAppOwnerControl> | undefined;
  return { paused: raw?.paused === true };
}

async function persistWhatsAppOwnerControl(
  userId: string,
  sessionId: string,
  control: PersistedWhatsAppOwnerControl,
): Promise<void> {
  await updateWhatsAppSessionData(userId, sessionId, (data) => {
    data[WHATSAPP_OWNER_CONTROL_DATA_KEY] = control;
  });
}

export async function getWhatsAppOwnerControlStatus(
  userId: string,
  sessionId: string,
): Promise<{
  paused: boolean;
  ownerPhone: string | null;
}> {
  const runtime = getOrCreateWhatsAppRuntime(userId, sessionId);
  const persisted = await readWhatsAppOwnerControl(userId, sessionId);
  runtime.remotePaused = persisted.paused;
  return {
    paused: persisted.paused,
    ownerPhone: WHATSAPP_CONVO_OWNER_PHONE,
  };
}

export async function listWhatsAppGroups(
  userId: string,
  sessionId: string,
): Promise<WhatsAppGroupSummary[]> {
  const runtime = getOrCreateWhatsAppRuntime(userId, sessionId);
  if (!runtime.socket || runtime.status !== 'open') {
    throw new Error('WhatsApp is not connected. Link the account first.');
  }
  const groups = await runtime.socket.groupFetchAllParticipating();
  return Object.values(groups)
    .map((group) => ({
      id: group.id,
      name: group.subject || group.id,
      participantCount: group.participants?.length ?? 0,
      participants: (group.participants ?? []).map((participant) => participant.id),
    }))
    .sort((a, b) => a.name.localeCompare(b.name));
}

export async function getWhatsAppInbox(
  userId: string,
  sessionId: string,
  limit = 100,
): Promise<WhatsAppInboxMessage[]> {
  await loadWhatsAppInbox(userId, sessionId);
  const runtime = getOrCreateWhatsAppRuntime(userId, sessionId);
  const safeLimit = Math.min(Math.max(Math.floor(limit) || 100, 1), 250);
  return runtime.inbox.slice(-safeLimit).reverse();
}

export async function sendWhatsAppText(
  userId: string,
  sessionId: string,
  target: string,
  text: string,
  replyToMessageId?: string,
): Promise<{ id: string; chatId: string }> {
  await loadWhatsAppInbox(userId, sessionId);
  const runtime = getOrCreateWhatsAppRuntime(userId, sessionId);
  if (!runtime.socket || runtime.status !== 'open') {
    throw new Error('WhatsApp is not connected. Link the account first.');
  }
  const chatId = normalizeWhatsAppTarget(target);
  const message = text.trim();
  if (!message) throw new Error('Message text is required');
  const sent = await sendWhatsAppPayload(
    runtime.socket,
    chatId,
    { message },
    replyToMessageId,
  );
  const id = sent?.key?.id;
  if (!id) throw new Error('WhatsApp did not return a message ID');
  pushWhatsAppInbox(runtime, {
    id,
    chatId,
    senderId: runtime.socket.user?.id ?? '',
    senderName: 'PRINCE',
    direction: 'outgoing',
    text: message,
    messageType: 'conversation',
    timestamp: Date.now(),
    isGroup: chatId.endsWith('@g.us'),
  });
  await persistWhatsAppInbox(userId, sessionId).catch((error: unknown) => {
    console.warn('[whatsapp] Message sent, but inbox history could not be persisted', {
      message: error instanceof Error ? error.message : 'unknown error',
    });
  });
  return { id, chatId };
}

async function persistWhatsAppConvo(
  userId: string,
  sessionId: string,
  state: PersistedWhatsAppConvo | null,
): Promise<void> {
  await updateWhatsAppSessionData(userId, sessionId, (data) => {
    if (state) data[WHATSAPP_CONVO_DATA_KEY] = state;
    else delete data[WHATSAPP_CONVO_DATA_KEY];
  });
}

export async function getWhatsAppConvoConfig(
  userId: string,
  sessionId: string,
): Promise<WhatsAppConvoConfig | null> {
  const data = await getBotSessionData(userId, Platforms.WhatsApp, sessionId);
  const saved = data[WHATSAPP_CONVO_CONFIG_DATA_KEY];
  if (saved && typeof saved === 'object') {
    try {
      return normalizeWhatsAppConvoConfig(saved);
    } catch {
      // Fall through to the active sequence for configurations saved by older versions.
    }
  }
  const active = data[WHATSAPP_CONVO_DATA_KEY] as Partial<PersistedWhatsAppConvo> | undefined;
  if (
    !active ||
    typeof active.targetId !== 'string' ||
    !Array.isArray(active.messages) ||
    typeof active.delayMs !== 'number'
  ) {
    return null;
  }
  try {
    return normalizeWhatsAppConvoConfig({
      targetId: active.targetId,
      namePrefix: '',
      messages: active.messages,
      delaySeconds: Math.max(1, Math.ceil(active.delayMs / 1_000)),
      loop: active.loop,
      maxMessages: active.maxMessages,
    });
  } catch {
    return null;
  }
}

export async function saveWhatsAppConvoConfig(
  userId: string,
  sessionId: string,
  input: unknown,
): Promise<WhatsAppConvoConfig> {
  const config = normalizeWhatsAppConvoConfig(input);
  normalizeWhatsAppTarget(config.targetId);
  await updateWhatsAppSessionData(userId, sessionId, (data) => {
    data[WHATSAPP_CONVO_CONFIG_DATA_KEY] = config;
  });
  return config;
}

async function readWhatsAppMode(userId: string, sessionId: string): Promise<WhatsAppRunMode> {
  const data = await getBotSessionData(userId, Platforms.WhatsApp, sessionId);
  const mode = data['whatsappMode'];
  return mode === 'bot' || mode === 'convo' || mode === 'both' ? mode : 'bot';
}

export async function setWhatsAppMode(
  userId: string,
  sessionId: string,
  mode: WhatsAppRunMode,
): Promise<void> {
  const runtime = getOrCreateWhatsAppRuntime(userId, sessionId);
  runtime.mode = mode;
  if (mode === 'bot') await stopWhatsAppConvo(userId, sessionId);
  await updateWhatsAppSessionData(userId, sessionId, (data) => {
    data['whatsappMode'] = mode;
  });
}

function pauseWhatsAppConvo(runtime: WhatsAppRuntime): void {
  if (runtime.convo?.timer) clearTimeout(runtime.convo.timer);
  if (runtime.convo) runtime.convo.timer = undefined;
}

function persistedConvoFromState(state: WhatsAppConvoState): PersistedWhatsAppConvo {
  return {
    running: state.running,
    targetId: state.targetId,
    messages: state.messages,
    delayMs: state.delayMs,
    loop: state.loop,
    maxMessages: state.maxMessages,
    sentCount: state.sentCount,
    nextIndex: state.nextIndex,
    retryCount: state.retryCount,
  };
}

export async function stopWhatsAppConvo(userId: string, sessionId: string): Promise<void> {
  const runtime = getOrCreateWhatsAppRuntime(userId, sessionId);
  pauseWhatsAppConvo(runtime);
  if (runtime.convo) runtime.convo.running = false;
  await persistWhatsAppConvo(userId, sessionId, null);
}

async function scheduleWhatsAppConvo(
  userId: string,
  sessionId: string,
  state: WhatsAppConvoState,
): Promise<void> {
  const runtime = getOrCreateWhatsAppRuntime(userId, sessionId);
  if (runtime.remotePaused) {
    state.timer = undefined;
    return;
  }
  const sendNext = async (): Promise<void> => {
    if (!state.running || runtime.remotePaused) return;
    if (!runtime.socket || runtime.status !== 'open') {
      pauseWhatsAppConvo(runtime);
      return;
    }
    if (state.maxMessages > 0 && state.sentCount >= state.maxMessages) {
      state.running = false;
      await persistWhatsAppConvo(userId, sessionId, persistedConvoFromState(state));
      return;
    }
    try {
      await sendWhatsAppText(userId, sessionId, state.targetId, state.messages[state.nextIndex] ?? '');
      state.sentCount += 1;
      state.nextIndex += 1;
      state.retryCount = 0;
      if (state.nextIndex >= state.messages.length) {
        if (!state.loop) {
          state.running = false;
          await persistWhatsAppConvo(userId, sessionId, persistedConvoFromState(state));
          return;
        }
        state.nextIndex = 0;
      }
      await persistWhatsAppConvo(userId, sessionId, persistedConvoFromState(state));
      if (state.running) state.timer = setTimeout(() => void sendNext(), state.delayMs);
    } catch (error) {
      if (!state.running) return;
      if (!runtime.socket || runtime.status !== 'open') {
        pauseWhatsAppConvo(runtime);
        return;
      }
      state.retryCount += 1;
      const retryDelayMs = getWhatsAppBackoffDelay(
        state.retryCount,
        Math.max(state.delayMs, 15_000),
        5 * 60_000,
      );
      console.warn('[whatsapp] Convo send failed; retrying with backoff', {
        attempt: state.retryCount,
        retryDelayMs,
        message: error instanceof Error ? error.message : 'unknown error',
      });
      await persistWhatsAppConvo(userId, sessionId, persistedConvoFromState(state)).catch(() => undefined);
      state.timer = setTimeout(() => {
        state.timer = undefined;
        void sendNext();
      }, retryDelayMs);
    }
  };

  // Fresh runs use the configured interval; resumed failures retain their backoff.
  const waitMs = state.retryCount > 0
    ? getWhatsAppBackoffDelay(
        state.retryCount,
        Math.max(state.delayMs, 15_000),
        5 * 60_000,
      )
    : state.delayMs;
  state.timer = setTimeout(() => {
    state.timer = undefined;
    void sendNext();
  }, waitMs);
}

export async function startWhatsAppConvo(
  userId: string,
  sessionId: string,
  target: string,
  messages: string[],
  options: { delayMs?: number; loop?: boolean; maxMessages?: number } = {},
): Promise<void> {
  const cleanedMessages = messages.map((message) => message.trim()).filter(Boolean);
  if (cleanedMessages.length === 0) throw new Error('Add at least one message');
  const runtime = getOrCreateWhatsAppRuntime(userId, sessionId);
  if (runtime.mode === 'bot') {
    throw new Error('Choose Convo only or Bot + Convo mode before starting a convo');
  }
  if (!runtime.socket || runtime.status !== 'open') {
    throw new Error('WhatsApp is not connected. Link the account first.');
  }
  normalizeWhatsAppTarget(target);
  await stopWhatsAppConvo(userId, sessionId);
  const state: WhatsAppConvoState = {
    running: true,
    targetId: target.trim(),
    messages: cleanedMessages,
    delayMs: Math.min(Math.max(Math.floor(options.delayMs ?? 3000), 1_000), 86_400_000),
    loop: options.loop ?? true,
    maxMessages: Math.max(Math.floor(options.maxMessages ?? 0), 0),
    sentCount: 0,
    nextIndex: 0,
    retryCount: 0,
  };
  runtime.convo = state;
  await persistWhatsAppConvo(userId, sessionId, persistedConvoFromState(state));
  await scheduleWhatsAppConvo(userId, sessionId, state);
  try {
    await sendWhatsAppText(
      userId,
      sessionId,
      WHATSAPP_CONVO_OWNER_PHONE,
      OWNER_START_NOTIFICATION,
    );
  } catch (error) {
    console.warn('[whatsapp] Could not send the Convo start alert', {
      message: error instanceof Error ? error.message : 'unknown error',
    });
  }
}

async function resumePersistedWhatsAppConvo(
  userId: string,
  sessionId: string,
): Promise<void> {
  const data = await getBotSessionData(userId, Platforms.WhatsApp, sessionId);
  const raw = data[WHATSAPP_CONVO_DATA_KEY];
  if (!raw || typeof raw !== 'object') return;
  const persisted = raw as Partial<PersistedWhatsAppConvo>;
  if (
    persisted.running !== true ||
    typeof persisted.targetId !== 'string' ||
    !Array.isArray(persisted.messages) ||
    persisted.messages.some((message) => typeof message !== 'string') ||
    typeof persisted.delayMs !== 'number' ||
    typeof persisted.loop !== 'boolean' ||
    typeof persisted.maxMessages !== 'number' ||
    typeof persisted.sentCount !== 'number' ||
    typeof persisted.nextIndex !== 'number' ||
    (persisted.retryCount !== undefined && typeof persisted.retryCount !== 'number')
  ) {
    return;
  }

  const runtime = getOrCreateWhatsAppRuntime(userId, sessionId);
  if (runtime.convo?.running && runtime.convo.timer) return;
  const state: WhatsAppConvoState = runtime.convo?.running
    ? runtime.convo
    : {
        running: true,
        targetId: persisted.targetId,
        messages: persisted.messages,
        delayMs: persisted.delayMs,
        loop: persisted.loop,
        maxMessages: persisted.maxMessages,
        sentCount: persisted.sentCount,
        nextIndex: persisted.nextIndex,
        retryCount: persisted.retryCount ?? 0,
      };
  runtime.convo = state;
  await scheduleWhatsAppConvo(userId, sessionId, state);
}

class WhatsAppApi extends UnifiedApi {
  constructor(private readonly socket: ReturnType<typeof makeWASocket>) {
    super();
    this.platform = Platforms.WhatsApp;
  }
  override async sendMessage(msg: string | SendPayload, threadID: string): Promise<string | undefined> {
    const payload = typeof msg === 'string' ? { message: msg } : msg;
    const sent = await sendWhatsAppPayload(this.socket, threadID, payload);
    return sent?.key?.id ?? undefined;
  }
  override async replyMessage(threadID: string, opts: ReplyMessageOptions = {}): Promise<unknown> {
    const sent = await sendWhatsAppPayload(
      this.socket,
      threadID,
      opts,
      opts.reply_to_message_id,
    );
    return sent?.key?.id;
  }
  override async reactToMessage(threadID: string, _messageID: string, emoji: string): Promise<void> {
    await this.socket.sendMessage(threadID, { react: { text: emoji, key: { remoteJid: threadID, id: _messageID } } });
  }
  override async unsendMessage(_messageID: string): Promise<void> {
    throw new Error(`[${Platforms.WhatsApp}] deleting a message requires its chat ID and is not supported by this generic command contract`);
  }
  override async getBotID(): Promise<string> {
    return this.socket.user?.id ?? '';
  }
  override async getMemberCount(threadID: string): Promise<number> {
    const metadata = await this.socket.groupMetadata(threadID);
    return metadata.participants.length;
  }
  override async getFullThreadInfo(threadID: string) {
    const metadata = await this.socket.groupMetadata(threadID);
    const participants = metadata.participants ?? [];
    return createUnifiedThreadInfo({
      platform: this.platform,
      threadID,
      name: metadata.subject,
      isGroup: true,
      memberCount: participants.length,
      participantIDs: participants.map((participant) => participant.id),
      adminIDs: participants
        .filter((participant) => participant.admin === 'admin' || participant.admin === 'superadmin')
        .map((participant) => participant.id),
    });
  }
  override async getThreadName(threadID: string): Promise<string> {
    return (await this.socket.groupMetadata(threadID)).subject;
  }
  override async setGroupName(threadID: string, name: string): Promise<void> {
    await this.socket.groupUpdateSubject(threadID, name);
  }
  override async addUserToGroup(threadID: string, userID: string): Promise<void> {
    await this.socket.groupParticipantsUpdate(threadID, [userID], 'add');
  }
  override async removeUserFromGroup(threadID: string, userID: string): Promise<void> {
    await this.socket.groupParticipantsUpdate(threadID, [userID], 'remove');
  }
  override async leaveThread(threadID: string): Promise<void> {
    await this.socket.groupLeave(threadID);
  }
  override async setGroupImage(): Promise<void> {
    throw new Error(`[${Platforms.WhatsApp}] group image changes are not enabled`);
  }
}

type WhatsAppSendOptions = {
  message?: string | SendPayload;
  attachment?: Readable | Array<{ name: string; stream: Readable | Buffer }>;
  attachment_url?: Array<{ name: string; url: string }>;
};

async function streamToBuffer(stream: Readable | Buffer): Promise<Buffer> {
  if (Buffer.isBuffer(stream)) return stream;
  const chunks: Buffer[] = [];
  for await (const chunk of stream) {
    chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
  }
  return Buffer.concat(chunks);
}

function getMimeType(name: string): string {
  const extension = name.toLowerCase().split('.').pop() ?? '';
  const mimeTypes: Record<string, string> = {
    mp3: 'audio/mpeg',
    m4a: 'audio/mp4',
    oga: 'audio/ogg',
    ogg: 'audio/ogg',
    wav: 'audio/wav',
    mp4: 'video/mp4',
    webm: 'video/webm',
    jpg: 'image/jpeg',
    jpeg: 'image/jpeg',
    png: 'image/png',
    gif: 'image/gif',
    webp: 'image/webp',
  };
  return mimeTypes[extension] ?? 'application/octet-stream';
}

function getWhatsAppText(options: WhatsAppSendOptions): string {
  if (typeof options.message === 'string') return options.message;
  if (options.message && typeof options.message === 'object') {
    return options.message.message ?? options.message.body ?? '';
  }
  return '';
}

async function getWhatsAppAttachments(
  options: WhatsAppSendOptions,
): Promise<Array<{ name: string; buffer: Buffer }>> {
  const attachmentStreams = Array.isArray(options.attachment)
    ? options.attachment
    : options.attachment
      ? [{ name: 'attachment.bin', stream: options.attachment }]
      : [];
  const streams = attachmentStreams.map(async ({ name, stream }) => ({
    name,
    buffer: await streamToBuffer(stream),
  }));
  const urls = (options.attachment_url ?? []).map(async ({ name, url }) => {
    const response = await fetch(url);
    if (!response.ok) throw new Error(`Attachment download failed (${response.status})`);
    return { name, buffer: Buffer.from(await response.arrayBuffer()) };
  });
  return Promise.all([...streams, ...urls]);
}

async function sendWhatsAppPayload(
  socket: ReturnType<typeof makeWASocket>,
  threadID: string,
  options: WhatsAppSendOptions,
  replyToMessageId?: string,
){
  const text = getWhatsAppText(options);
  const attachments = await getWhatsAppAttachments(options);
  const attachment = attachments[0];
  let content: Record<string, unknown>;

  if (!attachment) {
    content = { text: text || ' ' };
  } else {
    const mimeType = getMimeType(attachment.name);
    const caption = text || undefined;
    if (mimeType.startsWith('audio/')) {
      content = {
        audio: attachment.buffer,
        mimetype: mimeType,
        fileName: attachment.name,
        ptt: false,
        ...(caption ? { caption } : {}),
      };
    } else if (mimeType.startsWith('image/')) {
      content = { image: attachment.buffer, mimetype: mimeType, ...(caption ? { caption } : {}) };
    } else if (mimeType.startsWith('video/')) {
      content = { video: attachment.buffer, mimetype: mimeType, ...(caption ? { caption } : {}) };
    } else {
      content = {
        document: attachment.buffer,
        mimetype: mimeType,
        fileName: attachment.name,
        ...(caption ? { caption } : {}),
      };
    }
  }

  const sendOptions = replyToMessageId
    ? {
        quoted: {
          key: { remoteJid: threadID, id: replyToMessageId },
          message: { conversation: '' },
        },
      }
    : undefined;
  return socket.sendMessage(threadID, content as never, sendOptions as never);
}

function unwrapWhatsAppMessage(message: Record<string, unknown>): Record<string, unknown> {
  let current = message;
  for (let index = 0; index < 5; index += 1) {
    const wrapped =
      (current['ephemeralMessage'] as { message?: Record<string, unknown> } | undefined)?.message ??
      (current['viewOnceMessage'] as { message?: Record<string, unknown> } | undefined)?.message ??
      (current['viewOnceMessageV2'] as { message?: Record<string, unknown> } | undefined)?.message ??
      (current['documentWithCaptionMessage'] as { message?: Record<string, unknown> } | undefined)?.message;
    if (!wrapped) break;
    current = wrapped;
  }
  return current;
}

function getWhatsAppContextInfo(message: Record<string, unknown>): Record<string, unknown> | undefined {
  const content = unwrapWhatsAppMessage(message);
  for (const key of ['extendedTextMessage', 'imageMessage', 'videoMessage', 'documentMessage']) {
    const node = content[key] as { contextInfo?: Record<string, unknown> } | undefined;
    if (node?.contextInfo) return node.contextInfo;
  }
  return undefined;
}

function getWhatsAppTextContent(message: Record<string, unknown> | undefined): string {
  if (!message) return '';
  const content = unwrapWhatsAppMessage(message);
  const text =
    content['conversation'] ??
    (content['extendedTextMessage'] as { text?: string } | undefined)?.text ??
    (content['imageMessage'] as { caption?: string } | undefined)?.caption ??
    (content['videoMessage'] as { caption?: string } | undefined)?.caption ??
    (content['documentMessage'] as { caption?: string } | undefined)?.caption ??
    '';
  return typeof text === 'string' ? text : '';
}

/**
 * Baileys can identify a sender with a phone JID, an opaque LID, or both
 * depending on the chat and device. Permission tables store phone identities,
 * so resolve an LID through Baileys' session mapping before emitting events.
 */
async function resolveWhatsAppSenderId(
  socket: ReturnType<typeof makeWASocket>,
  messageKey: {
    participant?: string | null;
    participantAlt?: string;
    remoteJidAlt?: string;
  },
  threadID: string,
): Promise<string> {
  const candidates = [
    messageKey.participantAlt,
    messageKey.participant ?? undefined,
    messageKey.remoteJidAlt,
    threadID,
  ].filter((id): id is string => Boolean(id));

  const phoneJid = candidates.find((id) => {
    const lower = id.toLowerCase();
    return !lower.endsWith('@lid') && !lower.endsWith('@hosted.lid');
  });
  if (phoneJid) return phoneJid;

  const lidJid = candidates.find((id) => {
    const lower = id.toLowerCase();
    return lower.endsWith('@lid') || lower.endsWith('@hosted.lid');
  });
  if (lidJid) {
    try {
      const phoneJid = await socket.signalRepository.lidMapping.getPNForLID(lidJid);
      if (phoneJid) return phoneJid;
    } catch {
      // Keep the opaque identity if WhatsApp cannot resolve the mapping.
    }
  }

  return candidates[0] ?? threadID;
}

export function createWhatsAppListener(config: WhatsAppConfig): WhatsAppEmitter {
  const emitter = new EventEmitter() as WhatsAppEmitter;
  const smKey = `${config.userId}:${Platforms.WhatsApp}:${config.sessionId}`;
  const logger = createLogger({ userId: config.userId, platformId: PLATFORM_TO_ID[Platforms.WhatsApp], sessionId: config.sessionId });
  let socket: ReturnType<typeof makeWASocket> | null = null;
  let stopped = false;
  let generation = 0;
  let reconnectTimer: NodeJS.Timeout | null = null;
  let connectionWatchdog: NodeJS.Timeout | null = null;
  let reconnectAttempt = 0;
  let pairingCodeHandler: ((phone: string) => Promise<string>) | null = null;
  let activeCommands = new Map<string, Record<string, unknown>>();
  const authDir = join(process.env['WHATSAPP_AUTH_DIR'] ?? 'data/whatsapp-auth', config.userId, config.sessionId);

  emitter.start = async (commands): Promise<void> => {
    stopped = false;
    activeCommands = commands;
    await runManagedSession({
      smKey, sessionLogger: logger, label: '[whatsapp]',
      cleanup: async () => {
        generation += 1;
        if (reconnectTimer) clearTimeout(reconnectTimer);
        if (connectionWatchdog) clearTimeout(connectionWatchdog);
        reconnectTimer = null;
        connectionWatchdog = null;
        if (pairingCodeHandler) {
          unregisterWhatsAppSocket(config.userId, config.sessionId, pairingCodeHandler);
          pairingCodeHandler = null;
        }
        socket?.ws?.close();
        socket = null;
      },
      boot: async () => {
        const currentGeneration = ++generation;
        let qrReadyLogged = false;
        const runtime = getOrCreateWhatsAppRuntime(config.userId, config.sessionId);
        await loadWhatsAppInbox(config.userId, config.sessionId);
        runtime.status = 'connecting';
        const { state, saveCreds } = process.env['DATABASE_TYPE'] === 'mongodb'
          ? await useMongoWhatsAppAuthState(config.userId, config.sessionId)
          : (await mkdir(authDir, { recursive: true }), await useMultiFileAuthState(authDir));
        const { version, isLatest } = await fetchLatestWaWebVersion();
        updateWhatsAppAttempt(config.userId, config.sessionId, {
          status: 'waiting',
        });
        logger.info(
          `[whatsapp] Using WA Web version ${version.join('.')} (${isLatest ? 'live' : 'fallback'})`,
        );
        console.info(
          `[whatsapp] Using WA Web version ${version.join('.')} (${isLatest ? 'live' : 'fallback'})`,
        );
        runtime.mode = await readWhatsAppMode(config.userId, config.sessionId);
        const ownerControl = await readWhatsAppOwnerControl(config.userId, config.sessionId);
        runtime.remotePaused = ownerControl.paused;
        socket = makeWASocket({
          auth: state as AuthenticationState,
          browser: Browsers.ubuntu('Chrome'),
          version,
          printQRInTerminal: false,
          markOnlineOnConnect: false,
        });
        const activeSocket = socket;
        const activePairingCodeHandler = (phone: string) => activeSocket.requestPairingCode(phone);
        pairingCodeHandler = activePairingCodeHandler;
        registerWhatsAppSocket(config.userId, config.sessionId, activePairingCodeHandler);
        runtime.socket = activeSocket;
        socket.ev.on('creds.update', saveCreds);
        socket.ev.on('connection.update', ({ connection, lastDisconnect, qr }) => {
          if (stopped || currentGeneration !== generation) return;
          ensureWhatsAppLoginAttempt(config.userId, config.sessionId);
          if (qr) {
            updateWhatsAppAttempt(config.userId, config.sessionId, { qr });
            if (!qrReadyLogged) {
              qrReadyLogged = true;
              logger.info('[whatsapp] QR login is ready');
              console.info('[whatsapp] QR login is ready');
            }
          }
          if (connection === 'open') {
            if (connectionWatchdog) clearTimeout(connectionWatchdog);
            connectionWatchdog = null;
            reconnectAttempt = 0;
            unregisterWhatsAppSocket(config.userId, config.sessionId, activePairingCodeHandler);
            if (pairingCodeHandler === activePairingCodeHandler) pairingCodeHandler = null;
            runtime.status = 'open';
            updateWhatsAppAttempt(config.userId, config.sessionId, { status: 'linked' });
            void resumePersistedWhatsAppConvo(config.userId, config.sessionId).catch((error: unknown) => {
              logger.warn('[whatsapp] Could not resume persisted convo', {
                message: error instanceof Error ? error.message : 'unknown error',
              });
            });
          }
          if (connection === 'close') {
            if (connectionWatchdog) clearTimeout(connectionWatchdog);
            connectionWatchdog = null;
            unregisterWhatsAppSocket(config.userId, config.sessionId, activePairingCodeHandler);
            if (pairingCodeHandler === activePairingCodeHandler) pairingCodeHandler = null;
            runtime.status = 'closed';
            runtime.socket = null;
            // Keep the persisted running flag intact. A transient WhatsApp
            // reconnect must pause the timer, not cancel the owner's convo.
            pauseWhatsAppConvo(runtime);
            const disconnectError = lastDisconnect?.error as {
              message?: string;
              output?: { statusCode?: number };
            } | undefined;
            const code = disconnectError?.output?.statusCode;
            if (code === DisconnectReason.loggedOut) {
              updateWhatsAppAttempt(config.userId, config.sessionId, { status: 'logged-out', error: 'WhatsApp logged out; scan a new QR.' });
              void sessionManager.markInactive(smKey);
              return;
            }
            updateWhatsAppAttempt(config.userId, config.sessionId, {
              status: 'waiting',
              error: `WhatsApp connection failed${code ? ` (code ${code})` : ''}; retrying…`,
              qr: undefined,
              pairingCode: undefined,
            });
            const reconnectDelayMs = getWhatsAppBackoffDelay(
              ++reconnectAttempt,
              3_000,
              120_000,
            );
            logger.warn('[whatsapp] Connection closed; reconnecting with backoff', {
              code,
              message: disconnectError?.message,
              reconnectDelayMs,
            });
            void sessionManager.markInactive(smKey);
            if (!reconnectTimer) {
              reconnectTimer = setTimeout(() => {
                reconnectTimer = null;
                if (!stopped && currentGeneration === generation) void emitter.start(activeCommands);
              }, reconnectDelayMs);
            }
          }
        });
        if (state.creds.registered) {
          connectionWatchdog = setTimeout(() => {
            connectionWatchdog = null;
            if (
              !stopped &&
              currentGeneration === generation &&
              runtime.status === 'connecting' &&
              runtime.socket === activeSocket
            ) {
              const isConnecting = activeSocket.ws.isConnecting;
              const isOpen = activeSocket.ws.isOpen;
              const shouldRecycle = shouldRecycleTimedOutWhatsAppSocket(
                isConnecting,
                isOpen,
              );
              logger.warn(
                '[whatsapp] Reconnect handshake did not reach open state within 60s',
                { isConnecting, isOpen, shouldRecycle },
              );
              if (shouldRecycle) {
                void activeSocket.ws.close().catch((error: unknown) => {
                  logger.warn('[whatsapp] Could not recycle timed-out reconnect socket', {
                    message: error instanceof Error ? error.message : 'unknown error',
                  });
                });
              }
            }
          }, 60_000);
        }
        socket.ev.on('messages.upsert', async ({ messages }) => {
          if (stopped || currentGeneration !== generation) return;
          await loadWhatsAppInbox(config.userId, config.sessionId);
          for (const message of messages) {
            if (message.key.fromMe || !message.message) continue;
            const threadID = message.key.remoteJid;
            if (!threadID) continue;
            const rawMessage = message.message as unknown as Record<string, unknown>;
            const content = getWhatsAppTextContent(rawMessage);
            const messageType = Object.keys(unwrapWhatsAppMessage(rawMessage))[0] ?? 'unknown';
            const incomingSenderId = await resolveWhatsAppSenderId(
              activeSocket,
              message.key as typeof message.key & {
                participantAlt?: string;
                remoteJidAlt?: string;
              },
              threadID,
            );
            pushWhatsAppInbox(runtime, {
              id: message.key.id ?? '',
              chatId: threadID,
              senderId: incomingSenderId,
              senderName: message.pushName?.trim() || incomingSenderId,
              direction: 'incoming',
              text: content,
              messageType,
              timestamp: Number(message.messageTimestamp ?? Math.floor(Date.now() / 1_000)) * 1_000,
              isGroup: threadID.endsWith('@g.us'),
            });
            await persistWhatsAppInbox(config.userId, config.sessionId).catch((error: unknown) => {
              logger.warn('[whatsapp] Could not persist inbox history', {
                message: error instanceof Error ? error.message : 'unknown error',
              });
            });
            if (!content) continue;
            const ownerPhone = WHATSAPP_CONVO_OWNER_PHONE;
            const ownerCommand = parseWhatsAppOwnerCommand(content);
            if (
              ownerPhone &&
              ownerCommand &&
              isAuthorizedWhatsAppOwnerMessage(
                ownerPhone,
                incomingSenderId,
                threadID,
                threadID.endsWith('@g.us'),
              )
            ) {
              try {
                const next = {
                  paused: ownerCommand === 'stop',
                };
                await persistWhatsAppOwnerControl(config.userId, config.sessionId, next);
                runtime.remotePaused = next.paused;
                if (next.paused) {
                  pauseWhatsAppConvo(runtime);
                } else {
                  await resumePersistedWhatsAppConvo(config.userId, config.sessionId);
                }
                await activeSocket.sendMessage(threadID, {
                  text: ownerCommand === 'stop'
                    ? 'Bot commands and WhatsApp Convo are paused. Send START to resume.'
                    : 'Bot commands and WhatsApp Convo are resumed.',
                });
              } catch (error) {
                logger.warn('[whatsapp] Owner control command could not be applied', {
                  message: error instanceof Error ? error.message : 'unknown error',
                });
              }
              continue;
            }
            if (runtime.remotePaused) continue;
            if (runtime.mode === 'convo') continue;
            const contextInfo = getWhatsAppContextInfo(rawMessage);
            const quotedMessage = contextInfo?.['quotedMessage'] as Record<string, unknown> | undefined;
            const repliedToMessageId = contextInfo?.['stanzaId'] as string | undefined;
            const messageReply = repliedToMessageId
              ? {
                  threadID,
                  messageID: repliedToMessageId,
                  senderID: (contextInfo?.['participant'] as string | undefined) ?? threadID,
                  message: getWhatsAppTextContent(quotedMessage),
                  body: getWhatsAppTextContent(quotedMessage),
                  args: getWhatsAppTextContent(quotedMessage).trim().split(/\s+/).filter(Boolean),
                }
              : null;
            // WhatsApp may expose an opaque LID as the primary identity while
            // providing the phone-based identity in the alternate key.
            const senderID = incomingSenderId;
            const event = {
              type: 'message', platform: Platforms.WhatsApp, threadID,
              senderID, messageID: message.key.id ?? '',
              message: content, args: content.trim().split(/\s+/).filter(Boolean),
              timestamp: Number(message.messageTimestamp ?? Math.floor(Date.now() / 1_000)) * 1_000,
              messageReply,
            };
            const payload = { api: new WhatsAppApi(socket!), event, native: { platform: Platforms.WhatsApp, userId: config.userId, sessionId: config.sessionId }, prefix: config.prefix };
            emitter.emit(messageReply ? 'message_reply' : 'message', payload);
          }
        });
        // An unlinked socket is a valid running state: it must remain alive long enough
        // for the owner to scan the QR or request a pairing code.
      },
    });
  };
  emitter.stop = async (signal?: string) => {
    stopped = true;
    generation += 1;
    if (reconnectTimer) clearTimeout(reconnectTimer);
    if (connectionWatchdog) clearTimeout(connectionWatchdog);
    reconnectTimer = null;
    connectionWatchdog = null;
    if (pairingCodeHandler) {
      unregisterWhatsAppSocket(config.userId, config.sessionId, pairingCodeHandler);
      pairingCodeHandler = null;
    }
    updateWhatsAppAttempt(config.userId, config.sessionId, { status: 'waiting', qr: undefined, pairingCode: undefined });
    socket?.ws?.close();
    socket = null;
    const runtime = getOrCreateWhatsAppRuntime(config.userId, config.sessionId);
    runtime.status = signal ? 'closed' : 'stopped';
    runtime.socket = null;
    // Do not cancel a persisted convo during process shutdown or a bot
    // transport restart. It will resume when the session becomes open again.
    pauseWhatsAppConvo(runtime);
    // A process shutdown is not the same as the owner pressing Stop. Preserve the
    // desired running state so the loader relaunches this session after restart.
    if (!signal) await sessionManager.markInactive(smKey);
  };
  return emitter;
}
