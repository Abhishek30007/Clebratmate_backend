const mongoose = require('mongoose');

const wishSchema = new mongoose.Schema({
  contactName: {
    type: String,
    required: [true, 'Contact name is required'],
    trim: true,
  },
  phoneNumber: {
    type: String,
    required: [true, 'Phone number is required'],
    trim: true,
    // Validation regex for E.164 phone numbers (e.g. +91XXXXXXXXXX)
    match: [/^\+[1-9]\d{1,14}$/, 'Please provide a valid E.164 phone number (e.g. +919876543210)'],
  },
  email: {
    type: String,
    trim: true,
    default: '',
  },
  category: {
    type: String,
    required: [true, 'Event category is required'],
    trim: true, // e.g. Birthday, Anniversary, Graduation, Promotion
  },
  scheduledDate: {
    type: Date,
    required: [true, 'Scheduled date is required'],
  },
  scheduledTime: {
    type: String,
    required: [true, 'Scheduled time is required'],
    // HH:mm 24-hour format validation regex
    match: [/^([01]\d|2[0-3]):[0-5]\d$/, 'Please provide scheduled time in HH:mm 24-hour format'],
  },
  generatedMessage: {
    type: String,
    required: [true, 'Generated message is required'],
  },
  language: {
    type: String,
    trim: true,
    default: 'English',
  },
  channels: {
    whatsapp: {
      type: Boolean,
      default: true,
    },
  },
  status: {
    type: String,
    enum: ['PENDING', 'PROCESSING', 'FIRED', 'FAILED'],
    default: 'PENDING',
  },
  scheduleVersion: {
    type: Number,
    default: 1,
  },
  claimedJobId: {
    type: String,
    default: null,
  },
}, {
  timestamps: true,
});

wishSchema.index({ scheduledDate: 1 });
wishSchema.index({ status: 1, scheduledDate: 1 });

module.exports = mongoose.model('Wish', wishSchema);
