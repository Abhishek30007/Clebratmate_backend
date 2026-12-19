const twilio = require('twilio');
const axios = require('axios');
const NotificationLog = require('../models/NotificationLog');
const Wish = require('../models/Wish');

const DELIVERY_STATUS_RANK = {
  pending: 0,
  dispatching: 0,
  unknown: 0.5,
  queued: 1,
  accepted: 1,
  sending: 2,
  sent: 3,
  delivered: 4,
  read: 5,
  failed: 6,
  undelivered: 6,
  canceled: 6,
};

function isConfiguredToken(val, placeholderPrefix = 'your_') {
  return Boolean(val && !String(val).trim().startsWith(placeholderPrefix));
}

function isKapsoConfigured() {
  return (
    isConfiguredToken(process.env.KAPSO_API_KEY) &&
    isConfiguredToken(process.env.KAPSO_PHONE_NUMBER_ID)
  );
}

function isTwilioConfigured() {
  return (
    isConfiguredToken(process.env.TWILIO_ACCOUNT_SID) &&
    isConfiguredToken(process.env.TWILIO_AUTH_TOKEN) &&
    isConfiguredToken(process.env.TWILIO_WHATSAPP_NUMBER || process.env.TWILIO_PHONE_NUMBER)
  );
}

function normalizeWhatsAppAddress(number) {
  const raw = String(number || '').trim();
  if (!raw) return '';
  return raw.startsWith('whatsapp:') ? raw : `whatsapp:${raw}`;
}

/**
 * Resolves the public Twilio status callback URL from environment variables.
 * Optionally appends ?logId=<id> to avoid webhook-before-save race conditions.
 * @param {string} [logId]
 * @returns {string|null}
 */
function getStatusCallbackUrl(logId = '') {
  let base = null;
  if (process.env.TWILIO_STATUS_CALLBACK_URL) {
    base = process.env.TWILIO_STATUS_CALLBACK_URL.trim();
  } else if (process.env.PUBLIC_BASE_URL) {
    base = `${process.env.PUBLIC_BASE_URL.trim().replace(/\/+$/, '')}/api/whatsapp/status-callback`;
  }
  if (!base) return null;
  if (!logId) return base;
  const separator = base.includes('?') ? '&' : '?';
  return `${base}${separator}logId=${encodeURIComponent(String(logId))}`;
}

function isTimeoutError(err) {
  if (!err) return false;
  const msg = String(err.message || '').toLowerCase();
  return (
    err.code === 'ECONNABORTED' ||
    err.code === 'ETIMEDOUT' ||
    err.isTimeout === true ||
    msg.includes('timeout') ||
    msg.includes('timed out')
  );
}

function withTimeout(promise, timeoutMs, label = 'External API request') {
  if (!timeoutMs || timeoutMs <= 0) return promise;
  let timer = null;
  const timeoutPromise = new Promise((_, reject) => {
    timer = setTimeout(() => {
      const err = new Error(`${label} timed out after ${timeoutMs}ms`);
      err.code = 'ETIMEDOUT';
      err.isTimeout = true;
      reject(err);
    }, timeoutMs);
  });
  return Promise.race([promise, timeoutPromise]).finally(() => {
    if (timer) clearTimeout(timer);
  });
}

/**
 * Maps a raw Twilio delivery status string to NotificationLog.status.
 * @param {string} deliveryStatus
 * @param {boolean} hasStatusCallback
 * @returns {'Pending'|'Sent'|'Delivered'|'Read'|'Failed'}
 */
function mapTwilioStatusToLogStatus(deliveryStatus, hasStatusCallback = Boolean(getStatusCallbackUrl())) {
  const normalized = String(deliveryStatus || '').trim().toLowerCase();
  if (['failed', 'undelivered', 'canceled'].includes(normalized)) return 'Failed';
  if (normalized === 'read') return 'Read';
  if (normalized === 'delivered') return 'Delivered';
  if (normalized === 'sent') return 'Sent';
  // When queued/accepted/sending: wait in Pending if webhook callbacks are active, else preserve Sent
  return hasStatusCallback ? 'Pending' : 'Sent';
}

/**
 * Sends a WhatsApp message via Twilio Programmable Messaging API.
 * @param {string} toPhoneNumber - Recipient's phone number in E.164 (e.g. +919876543210).
 * @param {string} messageText - The body content of the message.
 * @param {object} [options] - Optional overrides (e.g. statusCallback).
 * @returns {Promise<object>} The Twilio message response object.
 */
async function sendTwilioWhatsAppMessage(toPhoneNumber, messageText, options = {}) {
  const accountSid = process.env.TWILIO_ACCOUNT_SID;
  const authToken = process.env.TWILIO_AUTH_TOKEN;
  // Twilio WhatsApp sender format is usually "whatsapp:+14155238886" (sandbox) or customized sender
  const fromNumber = process.env.TWILIO_WHATSAPP_NUMBER || process.env.TWILIO_PHONE_NUMBER;

  if (!accountSid || !authToken || !fromNumber) {
    throw new Error('Twilio WhatsApp credentials (TWILIO_ACCOUNT_SID, TWILIO_AUTH_TOKEN, TWILIO_WHATSAPP_NUMBER or TWILIO_PHONE_NUMBER) are not configured.');
  }

  const client = twilio(accountSid, authToken);

  const cleanFrom = fromNumber.startsWith('whatsapp:') ? fromNumber : `whatsapp:${fromNumber}`;
  const cleanTo = toPhoneNumber.startsWith('whatsapp:') ? toPhoneNumber : `whatsapp:${toPhoneNumber}`;
  const statusCallback = options.statusCallback || getStatusCallbackUrl(options.logId || '');
  const timeoutMs = options.timeoutMs || 15000;

  const createPayload = {
    from: cleanFrom,
    to: cleanTo,
    body: messageText,
  };
  if (statusCallback) {
    createPayload.statusCallback = statusCallback;
  }

  console.log(`[Twilio WhatsApp] Dispatching message from ${cleanFrom} to ${cleanTo}...`);
  const message = await withTimeout(
    client.messages.create(createPayload),
    timeoutMs,
    'Twilio WhatsApp API'
  );

  console.log(`[Twilio WhatsApp] Sent successfully! SID: ${message.sid}, Status: ${message.status}`);
  return {
    provider: 'twilio',
    sid: message.sid,
    status: message.status,
    to: message.to,
    from: message.from,
    dateCreated: message.dateCreated,
    hasStatusCallback: Boolean(statusCallback),
  };
}

/**
 * Sends a WhatsApp message using the Wappfly API (Alternative/Fallback gateway).
 * @param {string} toPhoneNumber - Recipient's phone number (e.g., +919876543210).
 * @param {string} messageText - The body content of the message.
 * @returns {Promise<object>} The API response data.
 */
async function sendWappflyWhatsAppMessage(toPhoneNumber, messageText) {
  const apiToken = process.env.WAPPFLY_API_TOKEN;
  if (!apiToken) {
    throw new Error('Wappfly API token is not configured. Please set WAPPFLY_API_TOKEN in your environment.');
  }

  const cleanNumber = toPhoneNumber.replace(/\D/g, '');
  const formattedPhoneNumber = `${cleanNumber}@s.whatsapp.net`;

  const url = 'https://wappfly.com/api/messages/send';
  const headers = {
    'X-API-Token': apiToken,
    'Content-Type': 'application/json',
  };
  const data = {
    to: formattedPhoneNumber,
    text: messageText,
  };

  const response = await axios.post(url, data, { headers, timeout: 15000 });
  return {
    provider: 'wappfly',
    ...(typeof response.data === 'object' && response.data !== null ? response.data : { raw: response.data }),
  };
}

/**
 * Sends a WhatsApp message using Kapso's Meta-compatible Cloud API proxy.
 * @param {string} toPhoneNumber - Recipient's phone number (e.g., +919876543210).
 * @param {string} messageText - The body content of the message.
 * @param {object} [options] - Optional overrides (timeoutMs, templateName, templateLanguage, templateComponents).
 * @returns {Promise<object>}
 */
async function sendKapsoWhatsAppMessage(toPhoneNumber, messageText, options = {}) {
  const apiKey = process.env.KAPSO_API_KEY;
  const phoneNumberId = process.env.KAPSO_PHONE_NUMBER_ID;
  const apiVersion = (process.env.KAPSO_API_VERSION || 'v24.0').trim();

  if (!isConfiguredToken(apiKey) || !isConfiguredToken(phoneNumberId)) {
    throw new Error('Kapso credentials (KAPSO_API_KEY, KAPSO_PHONE_NUMBER_ID) are not configured.');
  }

  const cleanTo = String(toPhoneNumber || '').replace(/\D/g, '');
  if (!cleanTo) {
    throw new Error('Invalid recipient phone number for Kapso WhatsApp.');
  }

  const url = `https://api.kapso.ai/meta/whatsapp/${apiVersion}/${phoneNumberId}/messages`;
  const headers = {
    'X-API-Key': apiKey.trim(),
    'Content-Type': 'application/json',
  };

  let payload;
  if (options.templateName) {
    payload = {
      messaging_product: 'whatsapp',
      recipient_type: 'individual',
      to: cleanTo,
      type: 'template',
      template: {
        name: options.templateName,
        language: { code: options.templateLanguage || 'en_US' },
        ...(options.templateComponents ? { components: options.templateComponents } : {}),
      },
    };
  } else {
    payload = {
      messaging_product: 'whatsapp',
      recipient_type: 'individual',
      to: cleanTo,
      type: 'text',
      text: {
        body: messageText,
      },
    };
  }

  console.log(`[Kapso WhatsApp] Dispatching message via phone_number_id ${phoneNumberId} to ${cleanTo}...`);
  try {
    const response = await axios.post(url, payload, {
      headers,
      timeout: options.timeoutMs || 15000,
    });
    const messageId = response.data?.messages?.[0]?.id || '';
    console.log(`[Kapso WhatsApp] Accepted! Message ID: ${messageId || 'n/a'}`);
    return {
      provider: 'kapso',
      messageId,
      status: 'accepted',
      to: cleanTo,
      hasStatusCallback: isConfiguredToken(process.env.KAPSO_WEBHOOK_SECRET),
      raw: response.data,
    };
  } catch (err) {
    if (isTimeoutError(err)) {
      err.isTimeout = true;
      throw err;
    }
    const rawErr = err.response?.data?.error;
    const apiErr =
      (typeof rawErr === 'string' ? rawErr : rawErr?.message) ||
      err.response?.data?.message ||
      err.message;
    const nextSteps = err.response?.data?.next_steps;
    const status = err.response?.status;
    const fullMsg = nextSteps ? `${apiErr} (${nextSteps})` : apiErr;
    const wrapped = new Error(status ? `Kapso HTTP ${status}: ${fullMsg}` : `Kapso error: ${fullMsg}`);
    wrapped.code = err.code;
    wrapped.statusCode = status;
    wrapped.responseData = err.response?.data;
    throw wrapped;
  }
}

/**
 * Unified WhatsApp dispatcher.
 * Priority: Kapso (if configured) -> Twilio (if configured) -> Wappfly (if configured).
 * Never falls back on timeouts (since the primary provider may have already accepted the message).
 * Preserves failure details from every attempted provider when all fallbacks fail.
 * @param {string} toPhoneNumber - Recipient's phone number.
 * @param {string} messageText - The body content of the message.
 * @param {object} [options] - Optional overrides forwarded to providers.
 * @returns {Promise<object>}
 */
async function sendWhatsAppMessage(toPhoneNumber, messageText, options = {}) {
  if (!toPhoneNumber || typeof toPhoneNumber !== 'string') {
    throw new Error('Recipient phone number must be a non-empty string.');
  }
  if (!messageText || typeof messageText !== 'string') {
    throw new Error('Message text must be a non-empty string.');
  }

  const providers = [];
  if (isKapsoConfigured()) {
    providers.push({
      name: 'Kapso',
      send: () => sendKapsoWhatsAppMessage(toPhoneNumber, messageText, options),
    });
  }
  if (isTwilioConfigured()) {
    providers.push({
      name: 'Twilio',
      send: () => sendTwilioWhatsAppMessage(toPhoneNumber, messageText, options),
    });
  }
  if (isConfiguredToken(process.env.WAPPFLY_API_TOKEN)) {
    providers.push({
      name: 'Wappfly',
      send: () => sendWappflyWhatsAppMessage(toPhoneNumber, messageText),
    });
  }

  if (!providers.length) {
    throw new Error('No WhatsApp provider is configured (Kapso, Twilio, or Wappfly).');
  }

  const providerErrors = [];

  for (let i = 0; i < providers.length; i += 1) {
    const provider = providers[i];
    try {
      return await provider.send();
    } catch (err) {
      providerErrors.push({
        provider: provider.name,
        message: err.message,
        statusCode: err.statusCode || err.response?.status || null,
        code: err.code || null,
      });

      // Never fall back after a timeout — the provider may have already accepted the message
      if (isTimeoutError(err)) {
        err.providerErrors = providerErrors;
        throw err;
      }

      if (i < providers.length - 1) {
        const nextProvider = providers[i + 1].name;
        console.warn(
          `[WhatsApp Service] ${provider.name} dispatch failed, trying ${nextProvider} fallback... ${err.message}`
        );
      }
    }
  }

  if (providerErrors.length === 1) {
    const singleErr = new Error(providerErrors[0].message);
    singleErr.statusCode = providerErrors[0].statusCode;
    singleErr.code = providerErrors[0].code;
    singleErr.providerErrors = providerErrors;
    throw singleErr;
  }

  const combined = providerErrors.map((e) => `${e.provider}: ${e.message}`).join(' | ');
  const aggregateErr = new Error(`All WhatsApp providers failed — ${combined}`);
  aggregateErr.providerErrors = providerErrors;
  throw aggregateErr;
}

/**
 * Updates and saves a NotificationLog document with the provider API response.
 * Re-reads the DB document first so a fast statusCallback webhook (2 -> 1)
 * that arrived before this save is never regressed back to queued/sent.
 * @param {import('mongoose').Document} log
 * @param {object} apiResponse
 * @param {object} [extraMetadata]
 */
async function applySendSuccessToLog(log, apiResponse, extraMetadata = null) {
  const target = (log?._id ? await NotificationLog.findById(log._id) : null) || log;

  if (apiResponse?.sid) {
    const incomingRaw = String(apiResponse.status || 'queued').trim().toLowerCase();
    const currentRaw = String(target.deliveryStatus || 'pending').trim().toLowerCase();
    const incomingRank = DELIVERY_STATUS_RANK[incomingRaw] ?? 1;
    const currentRank = DELIVERY_STATUS_RANK[currentRaw] ?? 0;

    // Protect against regressing a status already updated by a fast webhook for THIS SID,
    // while still allowing a fresh accepted SID to overwrite a prior pre-SID failure.
    const sameSidAlreadySaved = Boolean(target.twilioSid && target.twilioSid === apiResponse.sid);
    const shouldApplyStatus = !sameSidAlreadySaved || incomingRank >= currentRank;

    target.provider = 'twilio';
    if (!target.twilioSid) {
      target.twilioSid = apiResponse.sid;
    }
    if (!target.providerMessageId) {
      target.providerMessageId = apiResponse.sid;
    }
    if (shouldApplyStatus) {
      target.deliveryStatus = incomingRaw;
      target.status = mapTwilioStatusToLogStatus(incomingRaw, apiResponse.hasStatusCallback);
      if (target.status !== 'Failed') {
        target.errorCode = '';
        target.errorDetails = '';
      }
    }
  } else if (apiResponse?.provider === 'kapso') {
    const incomingRaw = String(apiResponse.status || 'accepted').trim().toLowerCase();
    const currentRaw = String(target.deliveryStatus || 'pending').trim().toLowerCase();
    const incomingRank = DELIVERY_STATUS_RANK[incomingRaw] ?? 1;
    const currentRank = DELIVERY_STATUS_RANK[currentRaw] ?? 0;
    const incomingId = String(apiResponse.messageId || '').trim();
    const sameIdAlreadySaved = Boolean(target.providerMessageId && incomingId && target.providerMessageId === incomingId);
    const shouldApplyStatus = !sameIdAlreadySaved || incomingRank >= currentRank;

    target.provider = 'kapso';
    if (incomingId && !target.providerMessageId) {
      target.providerMessageId = incomingId;
    }
    if (shouldApplyStatus) {
      target.deliveryStatus = incomingRaw;
      target.status = mapTwilioStatusToLogStatus(incomingRaw, Boolean(apiResponse.hasStatusCallback));
      if (target.status !== 'Failed') {
        target.errorCode = '';
        target.errorDetails = '';
      }
    }
  } else {
    target.provider = apiResponse?.provider || target.provider || 'wappfly';
    const currentRaw = String(target.deliveryStatus || 'pending').trim().toLowerCase();
    const currentRank = DELIVERY_STATUS_RANK[currentRaw] ?? 0;
    const isPriorPreSidFailure = !target.twilioSid && !target.providerMessageId && ['failed', 'undelivered', 'canceled'].includes(currentRaw);
    if (isPriorPreSidFailure || DELIVERY_STATUS_RANK.sent >= currentRank) {
      target.deliveryStatus = 'sent';
      target.status = 'Sent';
      target.errorCode = '';
      target.errorDetails = '';
    }
  }
  if (extraMetadata) {
    target.metadata = { ...(target.metadata || {}), ...extraMetadata };
  }
  await target.save();
  return target;
}

/**
 * Records an ambiguous timeout outcome without marking the log Failed,
 * preventing blind retries/fallbacks from creating duplicate sends.
 * @param {import('mongoose').Document} log
 * @param {Error} err
 * @param {object} [extraMetadata]
 */
async function markLogOutcomeUnknown(log, err, extraMetadata = null) {
  const target = (log?._id ? await NotificationLog.findById(log._id) : null) || log;
  const currentRaw = String(target.deliveryStatus || 'pending').trim().toLowerCase();
  const currentRank = DELIVERY_STATUS_RANK[currentRaw] ?? 0;

  // If a fast webhook already confirmed a provider ID/status, do not overwrite it with unknown
  if (target.twilioSid || target.providerMessageId || currentRank >= DELIVERY_STATUS_RANK.queued) {
    return target;
  }

  target.status = 'Pending';
  target.deliveryStatus = 'unknown';
  target.errorCode = '';
  target.errorDetails = `Provider request timed out; outcome unknown (not auto-retried to prevent duplicate send). Run Sync Twilio Status to reconcile. Detail: ${err?.message || 'Timeout'}`;
  if (extraMetadata) {
    target.metadata = { ...(target.metadata || {}), ...extraMetadata };
  }
  await target.save();
  return target;
}

/**
 * Idempotently applies a Twilio StatusCallback event (2 -> 1) to NotificationLog and linked records.
 * @param {object} params
 * @param {string} params.messageSid
 * @param {string} params.messageStatus
 * @param {string} [params.errorCode]
 * @param {string} [params.errorMessage]
 * @returns {Promise<object>}
 */
async function applyTwilioWebhookUpdate({ messageSid, messageStatus, errorCode = '', errorMessage = '', logId = '' }) {
  const sid = String(messageSid || '').trim();
  const normalizedStatus = String(messageStatus || '').trim().toLowerCase();

  if (!sid || !normalizedStatus) {
    return { matched: false, updated: false, reason: 'missing_sid_or_status' };
  }

  let log = await NotificationLog.findOne({ twilioSid: sid });
  if (!log && logId) {
    try {
      log = await NotificationLog.findById(String(logId).trim());
      if (log && !log.twilioSid) {
        log.twilioSid = sid;
      }
    } catch (lookupErr) {
      // Ignore invalid ObjectId format
    }
  }
  if (!log) {
    return { matched: false, updated: false, reason: 'log_not_found' };
  }

  const currentStatus = String(log.deliveryStatus || 'pending').trim().toLowerCase();
  const currentRank = DELIVERY_STATUS_RANK[currentStatus] ?? 0;
  const incomingRank = DELIVERY_STATUS_RANK[normalizedStatus];

  if (incomingRank === undefined) {
    return { matched: true, updated: false, reason: 'unknown_status', log };
  }

  // Ignore duplicate retries or out-of-order stale callbacks (e.g., "sent" arriving after "delivered")
  if (incomingRank < currentRank || (incomingRank === currentRank && currentStatus === normalizedStatus)) {
    return { matched: true, updated: false, reason: 'duplicate_or_stale', log };
  }

  log.deliveryStatus = normalizedStatus;
  log.status = mapTwilioStatusToLogStatus(normalizedStatus, true);
  log.lastWebhookAt = new Date();

  const isFailure = ['failed', 'undelivered', 'canceled'].includes(normalizedStatus);
  if (isFailure) {
    if (errorCode) {
      log.errorCode = String(errorCode);
    }
    const detailParts = [];
    if (errorCode) detailParts.push(`Twilio Error ${errorCode}`);
    detailParts.push(errorMessage || `WhatsApp delivery ${normalizedStatus}`);
    log.errorDetails = detailParts.join(': ');
  }

  await log.save();

  if (log.wishId) {
    if (isFailure) {
      await Wish.findByIdAndUpdate(log.wishId, { status: 'FAILED', claimedJobId: null });
    } else if (['queued', 'accepted', 'sending', 'sent', 'delivered', 'read'].includes(normalizedStatus)) {
      await Wish.findOneAndUpdate(
        { _id: log.wishId, status: 'PROCESSING' },
        { $set: { status: 'FIRED', claimedJobId: null } }
      );
    }
  }

  return { matched: true, updated: true, log };
}

/**
 * Idempotently applies a Kapso webhook delivery status event to NotificationLog and Wish.
 */
async function applyKapsoWebhookUpdate({ messageId, messageStatus, errorCode = '', errorMessage = '' }) {
  const id = String(messageId || '').trim();
  const normalizedStatus = String(messageStatus || '').trim().toLowerCase();

  if (!id || !normalizedStatus) {
    return { matched: false, updated: false, reason: 'missing_id_or_status' };
  }

  const log = await NotificationLog.findOne({ providerMessageId: id });
  if (!log) {
    return { matched: false, updated: false, reason: 'log_not_found' };
  }

  const currentStatus = String(log.deliveryStatus || 'pending').trim().toLowerCase();
  const currentRank = DELIVERY_STATUS_RANK[currentStatus] ?? 0;
  const incomingRank = DELIVERY_STATUS_RANK[normalizedStatus];

  if (incomingRank === undefined) {
    return { matched: true, updated: false, reason: 'unknown_status', log };
  }

  if (incomingRank < currentRank || (incomingRank === currentRank && currentStatus === normalizedStatus)) {
    return { matched: true, updated: false, reason: 'duplicate_or_stale', log };
  }

  log.provider = 'kapso';
  log.deliveryStatus = normalizedStatus;
  log.status = mapTwilioStatusToLogStatus(normalizedStatus, true);
  log.lastWebhookAt = new Date();

  const isFailure = ['failed', 'undelivered', 'canceled'].includes(normalizedStatus);
  if (isFailure) {
    if (errorCode) log.errorCode = String(errorCode);
    const detailParts = [];
    if (errorCode) detailParts.push(`Kapso Error ${errorCode}`);
    detailParts.push(errorMessage || `WhatsApp delivery ${normalizedStatus}`);
    log.errorDetails = detailParts.join(': ');
  } else {
    log.errorCode = '';
    log.errorDetails = '';
  }

  await log.save();

  if (log.wishId) {
    if (isFailure) {
      await Wish.findByIdAndUpdate(log.wishId, { status: 'FAILED', claimedJobId: null });
    } else if (['queued', 'accepted', 'sending', 'sent', 'delivered', 'read'].includes(normalizedStatus)) {
      await Wish.findOneAndUpdate(
        { _id: log.wishId, status: 'PROCESSING' },
        { $set: { status: 'FIRED', claimedJobId: null } }
      );
    }
  }

  return { matched: true, updated: true, log };
}

/**
 * Pull-reconciliation helper:
 * 1. Queries Twilio REST API for recent non-terminal logs that already have a SID
 *    in case a statusCallback webhook (2 -> 1) was missed during downtime.
 * 2. Performs best-effort SID discovery for timed-out ("unknown") logs with no SID
 *    by matching exactly one unassigned Twilio message in a narrow time window.
 * @param {object} [options]
 * @param {number} [options.limit=50]
 * @returns {Promise<{checked: number, updated: number, discovered: number, errors: number}>}
 */
async function syncPendingTwilioStatuses({ limit = 50 } = {}) {
  const accountSid = process.env.TWILIO_ACCOUNT_SID;
  const authToken = process.env.TWILIO_AUTH_TOKEN;

  if (!accountSid || !authToken) {
    throw new Error('Twilio credentials (TWILIO_ACCOUNT_SID, TWILIO_AUTH_TOKEN) are not configured.');
  }

  const client = twilio(accountSid, authToken);
  const pendingLogs = await NotificationLog.find({
    twilioSid: { $ne: '' },
    status: { $in: ['Pending', 'Sent'] },
    provider: { $nin: ['kapso', 'wappfly'] },
    dispatchType: { $nin: ['BullMQ Worker (Wappfly WhatsApp)', 'BullMQ Worker (Kapso WhatsApp)'] },
  })
    .sort({ timestamp: -1 })
    .limit(limit);

  let updated = 0;
  let discovered = 0;
  let errors = 0;

  for (const log of pendingLogs) {
    try {
      const msg = await client.messages(log.twilioSid).fetch();
      const result = await applyTwilioWebhookUpdate({
        messageSid: msg.sid,
        messageStatus: msg.status,
        errorCode: msg.errorCode ? String(msg.errorCode) : '',
        errorMessage: msg.errorMessage || '',
      });
      if (result.updated) updated += 1;
    } catch (err) {
      errors += 1;
      console.warn(`[Twilio Sync] Failed to fetch status for SID ${log.twilioSid}:`, err.message);
    }
  }

  // Pass 2: Best-effort SID discovery for ambiguous timeout ("unknown") logs
  const remaining = Math.max(limit - pendingLogs.length, 0);
  const fromNumber = process.env.TWILIO_WHATSAPP_NUMBER || process.env.TWILIO_PHONE_NUMBER;
  const cleanFrom = normalizeWhatsAppAddress(fromNumber);

  let unknownChecked = 0;
  if (remaining > 0 && cleanFrom) {
    const unknownLogs = await NotificationLog.find({
      twilioSid: '',
      providerMessageId: '',
      status: 'Pending',
      deliveryStatus: 'unknown',
      phoneNumber: { $ne: '' },
      provider: { $nin: ['kapso', 'wappfly'] },
      dispatchType: { $nin: ['BullMQ Worker (Wappfly WhatsApp)', 'BullMQ Worker (Kapso WhatsApp)'] },
    })
      .sort({ timestamp: -1 })
      .limit(remaining);

    unknownChecked = unknownLogs.length;

    for (const log of unknownLogs) {
      try {
        const cleanTo = normalizeWhatsAppAddress(log.phoneNumber);
        const anchorMs = new Date(log.createdAt || log.timestamp || Date.now()).getTime();
        const windowStart = new Date(anchorMs - 2 * 60 * 1000);
        const windowEndMs = anchorMs + 5 * 60 * 1000;

        const candidates = await client.messages.list({
          from: cleanFrom,
          to: cleanTo,
          dateSentAfter: windowStart,
          limit: 20,
        });

        const matching = [];
        for (const candidate of candidates) {
          const sentMs = new Date(candidate.dateCreated || candidate.dateSent || 0).getTime();
          if (sentMs < windowStart.getTime() || sentMs > windowEndMs) continue;
          if (String(candidate.body || '') !== String(log.message || '')) continue;
          const alreadyLinked = await NotificationLog.exists({ twilioSid: candidate.sid });
          if (!alreadyLinked) {
            matching.push(candidate);
          }
        }

        if (matching.length === 1) {
          const match = matching[0];
          const result = await applyTwilioWebhookUpdate({
            messageSid: match.sid,
            messageStatus: match.status,
            errorCode: match.errorCode ? String(match.errorCode) : '',
            errorMessage: match.errorMessage || '',
            logId: log._id.toString(),
          });
          if (result.updated) {
            discovered += 1;
            updated += 1;
          }
        } else if (matching.length > 1) {
          console.warn(
            `[Twilio Sync] Ambiguous discovery for log ${log._id}: found ${matching.length} matching unassigned Twilio messages; leaving for manual review.`
          );
        }
      } catch (err) {
        errors += 1;
        console.warn(`[Twilio Sync] Failed to reconcile unknown log ${log._id}:`, err.message);
      }
    }
  }

  return { checked: pendingLogs.length + unknownChecked, updated, discovered, errors };
}

module.exports = {
  DELIVERY_STATUS_RANK,
  isConfiguredToken,
  isKapsoConfigured,
  isTwilioConfigured,
  normalizeWhatsAppAddress,
  getStatusCallbackUrl,
  isTimeoutError,
  mapTwilioStatusToLogStatus,
  sendWhatsAppMessage,
  sendKapsoWhatsAppMessage,
  sendTwilioWhatsAppMessage,
  sendWappflyWhatsAppMessage,
  applySendSuccessToLog,
  markLogOutcomeUnknown,
  applyTwilioWebhookUpdate,
  applyKapsoWebhookUpdate,
  syncPendingTwilioStatuses,
};
