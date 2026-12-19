const express = require('express');
const router  = express.Router();
const NotificationLog = require('../models/NotificationLog');
const Wish = require('../models/Wish');
const {
  sendWhatsAppMessage,
  applySendSuccessToLog,
  markLogOutcomeUnknown,
  isTimeoutError,
} = require('../services/whatsappService');

// @route   GET /api/logs
// @desc    Fetch paginated wish/delivery history logs
router.get('/', async (req, res) => {
  try {
    const { status, channel, page = 1, limit = 50 } = req.query;
    const filter = {};
    if (status  && status  !== 'All') filter.status  = status;
    if (channel && channel !== 'All') filter.channel = channel;

    const [logs, total] = await Promise.all([
      NotificationLog.find(filter)
        .sort({ timestamp: -1 })
        .skip((page - 1) * limit)
        .limit(Number(limit))
        .lean(),
      NotificationLog.countDocuments(filter),
    ]);

    res.json({ success: true, logs, total, page: Number(page), limit: Number(limit) });
  } catch (err) {
    console.error('[Logs GET Error]:', err);
    res.status(500).json({ success: false, message: 'Failed to retrieve history logs.' });
  }
});

// @route   DELETE /api/logs
// @desc    Clear all logs (admin utility)
router.delete('/', async (req, res) => {
  try {
    await NotificationLog.deleteMany({});
    res.json({ success: true, message: 'All logs cleared successfully.' });
  } catch (err) {
    res.status(500).json({ success: false, message: 'Failed to clear logs.' });
  }
});

// @route   POST /api/logs/:id/retry
// @desc    Retry a failed or pending alert
router.post('/:id/retry', async (req, res) => {
  try {
    const log = await NotificationLog.findById(req.params.id);
    if (!log) return res.status(404).json({ success: false, message: 'Log entry not found.' });

    if (['Sent', 'Delivered', 'Read'].includes(log.status)) {
      return res.status(400).json({ success: false, message: `This message is already ${log.status}. Cannot retry.` });
    }

    // Never re-send a row that already has a provider message ID / Twilio SID unless it is terminally Failed
    const existingProviderId = log.twilioSid || log.providerMessageId;
    if (existingProviderId && log.status !== 'Failed') {
      return res.status(409).json({
        success: false,
        message: `This message was already accepted by the provider (ID: ${existingProviderId}, status: ${log.deliveryStatus}). It will not be re-sent. Wait for the webhook or click Sync Twilio Status.`,
      });
    }

    // Never blindly retry a timed-out request whose outcome is unknown
    if (log.deliveryStatus === 'unknown') {
      return res.status(409).json({
        success: false,
        message: 'Previous send timed out with unknown outcome. Reconcile before retrying to prevent duplicate messages.',
      });
    }

    // Archive any previously failed provider ID / SID before creating a deliberate retry attempt
    const previousSids = Array.isArray(log.metadata?.previousSids) ? [...log.metadata.previousSids] : [];
    const previousProviderMessageIds = Array.isArray(log.metadata?.previousProviderMessageIds)
      ? [...log.metadata.previousProviderMessageIds]
      : [];
    const shouldClearFailedSid = log.status === 'Failed' && Boolean(log.twilioSid);
    const shouldClearFailedProviderId = log.status === 'Failed' && Boolean(log.providerMessageId);
    if (shouldClearFailedSid) {
      previousSids.push(log.twilioSid);
    }
    if (shouldClearFailedProviderId) {
      previousProviderMessageIds.push(log.providerMessageId);
    }

    const updateFields = {
      status: 'Pending',
      deliveryStatus: 'dispatching',
      errorCode: '',
      errorDetails: '',
      timestamp: new Date(),
    };
    if (shouldClearFailedSid || shouldClearFailedProviderId) {
      if (shouldClearFailedSid) updateFields.twilioSid = '';
      if (shouldClearFailedProviderId) updateFields.providerMessageId = '';
      updateFields.metadata = {
        ...(log.metadata || {}),
        ...(shouldClearFailedSid ? { previousSids } : {}),
        ...(shouldClearFailedProviderId ? { previousProviderMessageIds } : {}),
      };
    }

    // Atomic claim prevents concurrent double-clicks from dispatching twice
    const claimedLog = await NotificationLog.findOneAndUpdate(
      {
        _id: log._id,
        status: { $in: ['Pending', 'Failed'] },
        deliveryStatus: { $in: ['pending', 'failed', 'undelivered', 'canceled'] },
        $or: [{ status: 'Failed' }, { twilioSid: '', providerMessageId: '' }],
      },
      { $set: updateFields },
      { returnDocument: 'after' }
    );

    if (!claimedLog) {
      return res.status(409).json({
        success: false,
        message: 'This message is already being dispatched or has a confirmed Twilio SID. Refresh logs and try Sync Twilio Status.',
      });
    }

    try {
      const apiResponse = await sendWhatsAppMessage(claimedLog.phoneNumber, claimedLog.message, {
        logId: claimedLog._id.toString(),
      });
      const updated = await applySendSuccessToLog(claimedLog, apiResponse);
      if (updated.wishId) {
        await Wish.findByIdAndUpdate(updated.wishId, { status: 'FIRED', claimedJobId: null });
      }
      return res.json({
        success: updated.status !== 'Failed',
        status: updated.status,
        deliveryStatus: updated.deliveryStatus,
        message: `Retry successful! Message dispatched via ${updated.channel} (${updated.status}).`,
      });
    } catch (sendErr) {
      if (isTimeoutError(sendErr)) {
        const unknownLog = await markLogOutcomeUnknown(claimedLog, sendErr);
        return res.status(202).json({
          success: false,
          outcomeUnknown: true,
          status: unknownLog.status,
          deliveryStatus: unknownLog.deliveryStatus,
          message: 'Retry request timed out; outcome is unknown. It will not be auto-retried. Use Sync Twilio Status to reconcile.',
        });
      }

      claimedLog.status         = 'Failed';
      claimedLog.deliveryStatus = 'failed';
      claimedLog.errorDetails   = sendErr.message;
      claimedLog.timestamp      = new Date();
      await claimedLog.save();

      return res.json({
        success: false,
        status: claimedLog.status,
        deliveryStatus: claimedLog.deliveryStatus,
        message: `Retry failed: ${claimedLog.errorDetails}`,
      });
    }
  } catch (err) {
    console.error('[Retry Error]:', err);
    res.status(500).json({ success: false, message: 'Server error during retry.' });
  }
});

module.exports = router;
