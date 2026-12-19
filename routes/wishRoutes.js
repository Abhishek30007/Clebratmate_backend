const express = require('express');
const router = express.Router();
const Wish = require('../models/Wish');
const NotificationLog = require('../models/NotificationLog');
const {
  sendWhatsAppMessage,
  applySendSuccessToLog,
  markLogOutcomeUnknown,
  isTimeoutError,
} = require('../services/whatsappService');
const { publishIngestEvent } = require('../jobs/notificationQueue');

// @route   GET /api/wishes
// @desc    Retrieve all scheduled wishes sorted by scheduledDate
router.get('/', async (req, res) => {
  try {
    const wishes = await Wish.find().sort({ scheduledDate: 1 });
    res.json(wishes);
  } catch (error) {
    console.error('[GET /api/wishes Error]:', error);
    res.status(500).json({ message: 'Server error retrieving wishes list.' });
  }
});

// @route   POST /api/wishes
// @desc    Create a new scheduled wish and queue it in BullMQ
router.post('/', async (req, res) => {
  const { contactName, phoneNumber, email, category, scheduledDate, scheduledTime, generatedMessage, language, channels } = req.body;
  try {
    const newWish = new Wish({
      contactName,
      phoneNumber,
      email,
      category,
      scheduledDate,
      scheduledTime,
      generatedMessage,
      language,
      channels,
    });
    const savedWish = await newWish.save();

    // Hand off scheduling event to worker.js via Redis ingest queue
    try {
      await publishIngestEvent({
        entityType: 'wish',
        action: 'schedule',
        entityId: savedWish._id,
        scheduleVersion: savedWish.scheduleVersion,
      });
    } catch (queueErr) {
      console.warn('[Redis Ingest Warning] Could not enqueue wish ingest event:', queueErr.message);
    }

    res.status(201).json(savedWish);
  } catch (error) {
    console.error('[POST /api/wishes Error]:', error);
    if (error.name === 'ValidationError') {
      const messages = Object.values(error.errors).map(val => val.message);
      return res.status(400).json({ message: messages.join(', ') });
    }
    res.status(500).json({ message: 'Server error saving wish.' });
  }
});

// @route   PUT /api/wishes/:id
// @desc    Update an existing scheduled wish and update queue
router.put('/:id', async (req, res) => {
  const { contactName, phoneNumber, email, category, scheduledDate, scheduledTime, generatedMessage, language, channels, status } = req.body;
  try {
    const wish = await Wish.findById(req.params.id);
    if (!wish) return res.status(404).json({ message: 'Scheduled wish not found' });

    if (contactName !== undefined) wish.contactName = contactName;
    if (phoneNumber !== undefined) wish.phoneNumber = phoneNumber;
    if (email !== undefined) wish.email = email;
    if (category !== undefined) wish.category = category;
    if (scheduledDate !== undefined) wish.scheduledDate = scheduledDate;
    if (scheduledTime !== undefined) wish.scheduledTime = scheduledTime;
    if (generatedMessage !== undefined) wish.generatedMessage = generatedMessage;
    if (language !== undefined) wish.language = language;
    if (channels !== undefined) wish.channels = channels;
    if (status !== undefined) wish.status = status;
    wish.scheduleVersion = (wish.scheduleVersion || 1) + 1;
    wish.claimedJobId = null;

    const updatedWish = await wish.save();

    // Hand off reschedule/cancel event to worker.js via Redis
    try {
      await publishIngestEvent({
        entityType: 'wish',
        action: updatedWish.status === 'PENDING' ? 'schedule' : 'cancel',
        entityId: updatedWish._id,
        scheduleVersion: updatedWish.scheduleVersion,
      });
    } catch (queueErr) {
      console.warn('[Redis Ingest Warning] Could not publish wish update event:', queueErr.message);
    }

    res.json(updatedWish);
  } catch (error) {
    console.error('[PUT /api/wishes/:id Error]:', error);
    if (error.name === 'ValidationError') {
      const messages = Object.values(error.errors).map(val => val.message);
      return res.status(400).json({ message: messages.join(', ') });
    }
    res.status(500).json({ message: 'Server error updating wish.' });
  }
});

// @route   DELETE /api/wishes/:id
// @desc    Delete a scheduled wish and remove from BullMQ
router.delete('/:id', async (req, res) => {
  try {
    const wish = await Wish.findById(req.params.id);
    if (!wish) return res.status(404).json({ message: 'Scheduled wish not found' });

    const wishId = wish._id;
    const scheduleVersion = wish.scheduleVersion || 1;
    await wish.deleteOne();

    // Notify worker.js via Redis to cancel scheduled dispatch (non-fatal if Redis is offline)
    try {
      await publishIngestEvent({
        entityType: 'wish',
        action: 'cancel',
        entityId: wishId,
        scheduleVersion,
      });
    } catch (queueErr) {
      console.warn('[Redis Ingest Warning] Could not publish wish cancel event:', queueErr.message);
    }
    res.json({ message: 'Scheduled wish successfully deleted' });
  } catch (error) {
    console.error('[DELETE /api/wishes/:id Error]:', error);
    res.status(500).json({ message: 'Server error deleting wish.' });
  }
});

// @route   POST /api/wishes/:id/test-whatsapp
// @desc    Trigger manual test WhatsApp message for a wish
router.post('/:id/test-whatsapp', async (req, res) => {
  try {
    const wish = await Wish.findById(req.params.id);
    if (!wish) return res.status(404).json({ success: false, message: 'Scheduled wish not found' });

    console.log(`[Manual WhatsApp] Dispatching test to ${wish.phoneNumber}`);

    const log = await NotificationLog.create({
      recipient: `${wish.contactName} (${wish.phoneNumber})`,
      phoneNumber: wish.phoneNumber,
      channel: 'WhatsApp',
      message: wish.generatedMessage,
      status: 'Pending',
      dispatchType: 'Manual Test',
      wishId: wish._id,
    });

    try {
      const apiResponse = await sendWhatsAppMessage(wish.phoneNumber, wish.generatedMessage, {
        logId: log._id.toString(),
      });
      await applySendSuccessToLog(log, apiResponse);
      res.json({ success: true, message: `WhatsApp test successfully sent to ${wish.phoneNumber}`, data: apiResponse });
    } catch (apiError) {
      if (isTimeoutError(apiError)) {
        await markLogOutcomeUnknown(log, apiError);
        return res.status(202).json({
          success: false,
          outcomeUnknown: true,
          message: 'WhatsApp test request timed out; outcome is unknown. It was not retried or fallen back to avoid duplicates. Use Sync Twilio Status to reconcile.',
        });
      }
      log.status = 'Failed';
      log.deliveryStatus = 'failed';
      log.errorDetails = apiError.message;
      await log.save();
      throw apiError;
    }
  } catch (error) {
    console.error('[Manual WhatsApp Error]:', error.message);
    res.status(500).json({ success: false, message: error.message || 'Failed to dispatch manual WhatsApp test.' });
  }
});

module.exports = router;
