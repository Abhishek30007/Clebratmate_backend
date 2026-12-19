const express = require('express');
const twilio = require('twilio');
const router = express.Router();
const {
  sendWhatsAppMessage,
  applySendSuccessToLog,
  markLogOutcomeUnknown,
  isTimeoutError,
  applyTwilioWebhookUpdate,
  syncPendingTwilioStatuses,
  getStatusCallbackUrl,
} = require('../services/whatsappService');
const NotificationLog = require('../models/NotificationLog');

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
