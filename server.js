require('dotenv').config();
const express = require('express');
const cors    = require('cors');
const connectDB      = require('./config/db');
const wishRoutes     = require('./routes/wishRoutes');
const aiRoutes       = require('./routes/aiRoutes');
const cardRoutes     = require('./routes/cardRoutes');
const logRoutes      = require('./routes/logRoutes');
const whatsappRoutes = require('./routes/whatsappRoutes');
const importRoutes = require('./routes/importRoutes');
const { getStatusCallbackUrl, isKapsoConfigured, isConfiguredToken } = require('./services/whatsappService');
const { getRedisClient } = require('./config/redis');
const { getAICacheStats, SUPPORTED_LANGUAGES } = require('./services/aiService');

const app = express();

// Middlewares
app.use(cors());
app.use(express.json({
  verify: (req, res, buf) => {
    req.rawBody = buf;
  },
}));
app.use(express.urlencoded({ extended: false })); // Required for Twilio webhook payloads

// API Routes
app.use('/api/wishes',   wishRoutes);
app.use('/api/contacts', wishRoutes); // Alias for compatibility
app.use('/api/ai',       aiRoutes);
app.use('/api/card',     cardRoutes);
app.use('/api/logs',     logRoutes);
app.use('/api/whatsapp', whatsappRoutes);
app.use('/api/import',   importRoutes);

// Basic health check endpoint
app.get('/api/health', async (req, res) => {
  let redisStatus = 'disconnected';
  try {
    const client = getRedisClient();
    if (client.status === 'wait') {
      await client.connect();
    }
    const pong = await client.ping();
    if (pong === 'PONG') redisStatus = 'connected';
  } catch (err) {
    redisStatus = `error: ${err.message}`;
  }

  const aiCache = await getAICacheStats();

  res.json({
    status: 'healthy',
    timestamp: new Date(),
    uptime: process.uptime(),
    scheduler: 'BullMQ + Redis (worker.js)',
    redis: redisStatus,
    aiCache,
    supportedLanguages: SUPPORTED_LANGUAGES,
    features: ['WhatsApp', 'AI Wishes (5+ Languages + Redis Cache)', 'Greeting Cards', 'Wish History', 'Bulk CSV Import'],
    integrations: {
      kapso: {
        configured: isKapsoConfigured(),
        phoneNumberId: isKapsoConfigured() ? process.env.KAPSO_PHONE_NUMBER_ID : 'Not set',
        webhookSecretConfigured: isConfiguredToken(process.env.KAPSO_WEBHOOK_SECRET),
      },
      twilio: {
        configured: !!(process.env.TWILIO_ACCOUNT_SID && process.env.TWILIO_AUTH_TOKEN && (process.env.TWILIO_WHATSAPP_NUMBER || process.env.TWILIO_PHONE_NUMBER)),
        phoneNumber: process.env.TWILIO_WHATSAPP_NUMBER || process.env.TWILIO_PHONE_NUMBER || 'Not set',
        statusCallbackConfigured: Boolean(getStatusCallbackUrl()),
      },
      wappfly: {
        configured: !!process.env.WAPPFLY_API_TOKEN,
        token: process.env.WAPPFLY_API_TOKEN ? 'Configured' : 'Not set'
      }
    }
  });
});

const PORT = process.env.PORT || 5000;

connectDB().then(() => {
  app.listen(PORT, () => {
    console.log(`[Server] CelebrateMate API Producer running on port ${PORT}`);
    console.log(`[Server] Scheduler Mode: Redis + BullMQ (handled by worker.js; node-cron disabled)`);
    if (isKapsoConfigured()) {
      console.log(`[Server] Primary WhatsApp Provider: Kapso (phone_number_id: ${process.env.KAPSO_PHONE_NUMBER_ID})`);
      if (!isConfiguredToken(process.env.KAPSO_WEBHOOK_SECRET)) {
        console.warn('[Server Warning] KAPSO_WEBHOOK_SECRET is not set. Configure a Kapso webhook pointing to /api/whatsapp/kapso-webhook for live delivered/read receipts.');
      }
    } else if (!getStatusCallbackUrl()) {
      console.warn(
        '[Server Warning] Neither TWILIO_STATUS_CALLBACK_URL nor PUBLIC_BASE_URL is set. Twilio statusCallback webhooks are disabled; delivery updates will rely on the 5-minute pull reconciler only.'
      );
    }
  });
}).catch(err => {
  console.error('[Server Error] Database connection failed:', err);
  process.exit(1);
});
