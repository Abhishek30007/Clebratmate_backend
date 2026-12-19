const express = require('express');
const crypto = require('crypto');
const twilio = require('twilio');
const router = express.Router();
const {
  isConfiguredToken,
  sendWhatsAppMessage,
  applySendSuccessToLog,
  markLogOutcomeUnknown,
  isTimeoutError,
  applyTwilioWebhookUpdate,
  applyKapsoWebhookUpdate,
  syncPendingTwilioStatuses,
  getStatusCallbackUrl,
} = require('../services/whatsappService');
const NotificationLog = require('../models/NotificationLog');

function verifyKapsoSignature(req) {
  const secret = process.env.KAPSO_WEBHOOK_SECRET;
  if (!isConfiguredToken(secret)) {
    return true;
  }
  const signature = req.get('x-webhook-signature');
  if (typeof signature !== 'string' || !req.rawBody) {
    return false;
  }
  const expected = crypto.createHmac('sha256', secret.trim()).update(req.rawBody).digest('hex');
  const a = Buffer.from(expected, 'utf8');
  const b = Buffer.from(signature.trim(), 'utf8');
  return a.length === b.length && crypto.timingSafeEqual(a, b);
}

/**
 * Validates Twilio X-Twilio-Signature when enabled or present on incoming webhooks.
 */
function verifyTwilioSignature(req) {
  const authToken = process.env.TWILIO_AUTH_TOKEN;
  const mustVerify = process.env.TWILIO_VALIDATE_WEBHOOK === 'true';
  const signature = req.get('x-twilio-signature');

  if (!signature) {
    return !mustVerify;
  }
  if (!authToken) {
    return !mustVerify;
  }

  const forwardedProto = req.get('x-forwarded-proto');
  const protocol = forwardedProto ? forwardedProto.split(',')[0].trim() : req.protocol;
  const requestUrl = `${protocol}://${req.get('host')}${req.originalUrl}`;

  if (twilio.validateRequest(authToken, signature, requestUrl, req.body || {})) {
    return true;
  }

  const configuredUrl = getStatusCallbackUrl();
  if (configuredUrl && twilio.validateRequest(authToken, signature, configuredUrl, req.body || {})) {
    return true;
  }

  return false;
}

/**
 * @route   POST /api/whatsapp/send-test
 * @desc    Send a test WhatsApp message manually and log its status
 * @access  Public (or protected if auth is configured, but matches other routes in the app)
 */
router.post('/send-test', async (req, res) => {
  // Support multiple request parameter variations (toPhoneNumber / phoneNumber / to) & (messageText / message / text)
  const toPhoneNumber = req.body.toPhoneNumber || req.body.phoneNumber || req.body.to;
  const messageText = req.body.messageText || req.body.message || req.body.text;

  if (!toPhoneNumber || !messageText) {
    return res.status(400).json({
      success: false,
      message: 'Both recipient phone number (toPhoneNumber) and message content (messageText) are required.',
    });
  }

  // Pre-create the log entry as Pending
  const log = await NotificationLog.create({
    recipient: `WhatsApp Target (${toPhoneNumber})`,
    phoneNumber: toPhoneNumber,
    channel: 'WhatsApp',
    message: messageText,
    status: 'Pending',
    dispatchType: 'Manual Test',
  });

  try {
    console.log(`[WhatsApp Route] Dispatching test WhatsApp to: ${toPhoneNumber}`);
    const apiResponse = await sendWhatsAppMessage(toPhoneNumber, messageText, {
      logId: log._id.toString(),
    });

    await applySendSuccessToLog(log, apiResponse);

    return res.status(200).json({
      success: true,
      message: `WhatsApp test message successfully sent to ${toPhoneNumber}`,
      data: apiResponse,
    });
  } catch (error) {
    if (isTimeoutError(error)) {
      await markLogOutcomeUnknown(log, error);
      return res.status(202).json({
        success: false,
        outcomeUnknown: true,
        message: 'WhatsApp request timed out; outcome is unknown. It was not retried or fallen back to avoid duplicates. Use Sync Twilio Status to reconcile.',
      });
    }

    // Update log entry to Failed with error details
    log.status = 'Failed';
    log.deliveryStatus = 'failed';
    log.errorDetails = error.message;
    await log.save();

    console.error('[WhatsApp Route Error]:', error.message);
    return res.status(500).json({
      success: false,
      message: error.message || 'Failed to dispatch manual WhatsApp test message.',
      error: error.responseData || error.message,
    });
  }
});

/**
 * @route   POST /api/whatsapp/status-callback
 * @desc    Twilio StatusCallback webhook (2 -> 1) to update message delivery status in MongoDB
 * @access  Public (Validated via X-Twilio-Signature when enabled/present)
 */
router.post('/status-callback', async (req, res) => {
  try {
    if (!verifyTwilioSignature(req)) {
      console.warn('[Twilio Webhook] Rejected request with invalid X-Twilio-Signature.');
      return res.status(403).json({ success: false, message: 'Invalid Twilio signature.' });
    }

    const messageSid = req.body.MessageSid || req.body.SmsSid;
    const messageStatus = req.body.MessageStatus || req.body.SmsStatus;
    const errorCode = req.body.ErrorCode || '';
    const errorMessage = req.body.ErrorMessage || '';
    const logId = req.query.logId || '';

    if (!messageSid || !messageStatus) {
      return res.status(400).json({
        success: false,
        message: 'MessageSid and MessageStatus are required.',
      });
    }

    const result = await applyTwilioWebhookUpdate({
      messageSid,
      messageStatus,
      errorCode,
      errorMessage,
      logId,
    });

    console.log(
      `[Twilio Webhook] SID=${messageSid} Status=${messageStatus} Matched=${result.matched} Updated=${result.updated}`
    );

    // Always return 200 OK quickly so Twilio does not unnecessarily retry matched/unknown SIDs
    return res.status(200).json({
      received: true,
      matched: result.matched,
      updated: result.updated,
      status: result.log?.status || null,
      deliveryStatus: result.log?.deliveryStatus || null,
    });
  } catch (error) {
    console.error('[Twilio Webhook Error]:', error.message);
    return res.status(500).json({ success: false, message: 'Failed to process Twilio status callback.' });
  }
});

/**
 * @route   POST /api/whatsapp/kapso-webhook
 * @desc    Kapso webhook receiver for whatsapp.message.{sent,delivered,read,failed}
 * @access  Public (HMAC-SHA256 verified when KAPSO_WEBHOOK_SECRET is set)
 */
router.post('/kapso-webhook', async (req, res) => {
  try {
    if (!verifyKapsoSignature(req)) {
      console.warn('[Kapso Webhook] Rejected request with invalid X-Webhook-Signature.');
      return res.status(401).json({ success: false, message: 'Invalid Kapso webhook signature.' });
    }

    const eventType = String(req.get('x-webhook-event') || req.body?.event || '').trim().toLowerCase();
    const statusMap = {
      'whatsapp.message.sent': 'sent',
      'whatsapp.message.delivered': 'delivered',
      'whatsapp.message.read': 'read',
      'whatsapp.message.failed': 'failed',
    };

    const mappedStatus = statusMap[eventType] || String(req.body?.message?.kapso?.status || '').trim().toLowerCase();
    const messageId = req.body?.message?.id || req.body?.statuses?.[0]?.id || '';
    const errObj = req.body?.message?.errors?.[0] || req.body?.statuses?.[0]?.errors?.[0] || null;

    if (!messageId || !mappedStatus) {
      return res.status(200).json({ received: true, ignored: true, event: eventType || null });
    }

    const result = await applyKapsoWebhookUpdate({
      messageId,
      messageStatus: mappedStatus,
      errorCode: errObj?.code ? String(errObj.code) : '',
      errorMessage: errObj?.title || errObj?.message || '',
    });

    console.log(
      `[Kapso Webhook] Event=${eventType} ID=${messageId} Status=${mappedStatus} Matched=${result.matched} Updated=${result.updated}`
    );

    return res.status(200).json({
      received: true,
      matched: result.matched,
      updated: result.updated,
      status: result.log?.status || null,
      deliveryStatus: result.log?.deliveryStatus || null,
    });
  } catch (error) {
    console.error('[Kapso Webhook Error]:', error.message);
    return res.status(500).json({ success: false, message: 'Failed to process Kapso webhook.' });
  }
});

/**
 * @route   POST /api/whatsapp/sync-statuses
 * @desc    Pull latest delivery statuses from Twilio REST API for non-terminal logs
 * @access  Public
 */
router.post('/sync-statuses', async (req, res) => {
  try {
    const limit = Math.min(Math.max(Number(req.body?.limit || req.query?.limit || 50), 1), 200);
    const summary = await syncPendingTwilioStatuses({ limit });
    return res.status(200).json({ success: true, ...summary });
  } catch (error) {
    console.error('[Twilio Sync Error]:', error.message);
    return res.status(500).json({ success: false, message: error.message });
  }
});

module.exports = router;
