const mongoose = require('mongoose');

const notificationLogSchema = new mongoose.Schema({
  channel: {
    type: String,
    enum: ['SMS', 'Email', 'Voice', 'WhatsApp'],
    required: true,
  },
  recipient: {
    type: String,
    required: true,
    trim: true,
  },
  message: {
    type: String,
    required: true,
  },
  status: {
    type: String,
    enum: ['Pending', 'Sent', 'Delivered', 'Read', 'Failed'],
    default: 'Pending',
  },
  twilioSid: {
    type: String,
    default: '',
    trim: true,
  },
  provider: {
    type: String,
    enum: ['twilio', 'kapso', 'wappfly', ''],
    default: '',
  },
  providerMessageId: {
    type: String,
    default: '',
    trim: true,
  },
  deliveryStatus: {
    type: String,
    default: 'pending',
    trim: true,
  },
  errorCode: {
    type: String,
    default: '',
  },
  lastWebhookAt: {
    type: Date,
    default: null,
  },
  wishId: {
    type: mongoose.Schema.Types.ObjectId,
    ref: 'Wish',
    default: null,
  },
  metadata: {
    type: mongoose.Schema.Types.Mixed,
    default: null,
  },
  dispatchType: {
    type: String,
    enum: [
      'Automated Cron',
      'Manual Test',
      'BullMQ Worker (Twilio WhatsApp)',
      'BullMQ Worker (Kapso WhatsApp)',
      'BullMQ Worker (Wappfly WhatsApp)',
      'BullMQ Worker',
    ],
    required: true,
  },
  timestamp: {
    type: Date,
    default: Date.now,
  },
  errorDetails: {
    type: String,
    default: '',
  },
  phoneNumber: {
    type: String,
    default: '',
  },
  email: {
    type: String,
    default: '',
  }
}, {
  timestamps: true,
});

notificationLogSchema.index({ status: 1, timestamp: -1 });
notificationLogSchema.index({ twilioSid: 1 }, { sparse: true });
notificationLogSchema.index({ providerMessageId: 1 }, { sparse: true });

module.exports = mongoose.model('NotificationLog', notificationLogSchema);
