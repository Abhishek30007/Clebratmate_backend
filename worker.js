require('dotenv').config();
const mongoose = require('mongoose');
const { Worker } = require('bullmq');
const connectDB = require('./config/db');
const { redisConnection } = require('./config/redis');
const {
  INGEST_QUEUE_NAME,
  DISPATCH_QUEUE_NAME,
  RECONCILE_QUEUE_NAME,
  ingestQueue,
  dispatchQueue,
  reconcileQueue,
  scheduleDispatchInRedis,
  cancelDispatchInRedis,
  getScheduledTimestamp,
} = require('./jobs/notificationQueue');
const Wish = require('./models/Wish');
const NotificationLog = require('./models/NotificationLog');
const {
  isConfiguredToken,
  isKapsoConfigured,
  isTwilioConfigured,
  getStatusCallbackUrl,
  sendWhatsAppMessage,
  applySendSuccessToLog,
  markLogOutcomeUnknown,
  syncPendingTwilioStatuses,
  isTimeoutError,
} = require('./services/whatsappService');

console.log('====================================================');
console.log('   CelebrateMate Distributed Worker & Scheduler     ');
console.log('====================================================');

function getModelByType(entityType) {
  if (entityType === 'wish') return Wish;
  return null;
}

function buildPayloadFromDoc(entityType, doc) {
  return {
    recipientLabel: `${doc.contactName} (${doc.phoneNumber})`,
    phoneNumber: doc.phoneNumber,
    messageText: doc.generatedMessage,
    channels: doc.channels,
    linkField: { wishId: doc._id },
  };
}

/**
 * On worker startup:
 * 1. Ensures any upcoming (or recently due within 15 min) PENDING Wish in MongoDB
 *    has a corresponding scheduled job in Redis.
 * 2. Recovers Wish documents left stuck in PROCESSING after a hard worker crash
 *    WITHOUT re-sending any wish that already has a SID, sent status, or unknown timeout.
 */
async function recoverPendingEvents() {
  const MAX_PAST_GRACE_MS = 15 * 60 * 1000;
  let scheduledCount = 0;
  let skippedExpired = 0;
  let recoveredProcessing = 0;
  let finalizedProcessing = 0;
  let leftUnknown = 0;

  const isWithinGraceOrFuture = (doc) => {
    const targetMs = getScheduledTimestamp(doc.scheduledDate, doc.scheduledTime);
    if (targetMs === null) return false;
    return Date.now() - targetMs <= MAX_PAST_GRACE_MS;
  };

  // Recover stuck PROCESSING wishes before syncing PENDING ones
  const processingWishes = await Wish.find({ status: 'PROCESSING' });
  for (const wish of processingWishes) {
    // 1. If its BullMQ job is still active/waiting/delayed/prioritized, leave it alone
    if (wish.claimedJobId) {
      try {
        const existingJob = await dispatchQueue.getJob(wish.claimedJobId);
        if (existingJob) {
          const state = await existingJob.getState();
          if (['active', 'waiting', 'delayed', 'prioritized'].includes(state)) {
            continue;
          }
        }
      } catch (jobErr) {
        // Proceed conservatively to DB log inspection
      }
    }

    // 2. Inspect linked NotificationLogs to avoid any duplicate send
    const logs = await NotificationLog.find({ wishId: wish._id }).sort({ timestamp: -1 });
    const hasConfirmedSend = logs.some(
      (l) =>
        ['Sent', 'Delivered', 'Read'].includes(l.status) ||
        ((Boolean(l.twilioSid) || Boolean(l.providerMessageId)) && l.status === 'Pending')
    );
    if (hasConfirmedSend) {
      await Wish.findOneAndUpdate(
        { _id: wish._id, status: 'PROCESSING', claimedJobId: wish.claimedJobId },
        { $set: { status: 'FIRED', claimedJobId: null } }
      );
      finalizedProcessing += 1;
      continue;
    }

    const hasInFlightOrUnknown = logs.some(
      (l) =>
        l.status === 'Pending' &&
        (l.deliveryStatus === 'unknown' || l.deliveryStatus === 'dispatching')
    );
    if (hasInFlightOrUnknown) {
      leftUnknown += 1;
      continue;
    }

    // 3. Safe to reset back to PENDING (worker crashed before Twilio call or only non-timeout failure occurred)
    const resetDoc = await Wish.findOneAndUpdate(
      { _id: wish._id, status: 'PROCESSING', claimedJobId: wish.claimedJobId },
      { $set: { status: 'PENDING', claimedJobId: null } },
      { returnDocument: 'after' }
    );
    if (resetDoc && isWithinGraceOrFuture(resetDoc)) {
      await scheduleDispatchInRedis('wish', resetDoc);
      recoveredProcessing += 1;
    }
  }

  const pendingWishes = await Wish.find({ status: 'PENDING' });
  for (const wish of pendingWishes) {
    if (!isWithinGraceOrFuture(wish)) {
      skippedExpired += 1;
      continue;
    }
    await scheduleDispatchInRedis('wish', wish);
    scheduledCount += 1;
  }

  console.log(
    `[Worker Recovery] Synced ${scheduledCount} pending wish(es) into Redis (skipped ${skippedExpired} expired; PROCESSING recovery: ${recoveredProcessing} re-queued, ${finalizedProcessing} finalized as FIRED, ${leftUnknown} awaiting reconcile).`
  );
}

connectDB()
  .then(async () => {
    console.log('[Worker] Connected to MongoDB.');

    // 1. Ingest Worker: receives raw events from server.js and schedules/cancels in Redis
    const ingestWorker = new Worker(
      INGEST_QUEUE_NAME,
      async (job) => {
        const { entityType, action, entityId, scheduleVersion } = job.data;
        const Model = getModelByType(entityType);
        if (!Model || !entityId) {
          return { ignored: true, reason: 'invalid_event' };
        }

        if (action === 'cancel') {
          const removed = await cancelDispatchInRedis(entityType, entityId, scheduleVersion || 10);
          console.log(`[Ingest Worker] Cancelled ${entityType} ${entityId} (removed ${removed} Redis job(s)).`);
          return { cancelled: true, removed };
        }

        if (action === 'schedule') {
          const doc = await Model.findById(entityId);
          if (!doc) {
            return { ignored: true, reason: 'document_not_found' };
          }
          if (doc.status !== 'PENDING') {
            return { ignored: true, reason: `status_is_${doc.status}` };
          }
          await scheduleDispatchInRedis(entityType, doc);
          return { scheduled: true, entityType, entityId, scheduleVersion: doc.scheduleVersion || 1 };
        }

        return { ignored: true, reason: 'unknown_action' };
      },
      {
        connection: redisConnection,
        concurrency: 10,
      }
    );

    // 2. Dispatch Worker: executes due WhatsApp notifications with atomic claim & idempotency
    const dispatchWorker = new Worker(
      DISPATCH_QUEUE_NAME,
      async (job) => {
        const {
          entityType,
          entityId,
          scheduleVersion = 1,
          logId: existingLogId,
          twilioSid: alreadySentSid,
          providerMessageId: alreadySentProviderId,
          provider: alreadySentProvider,
        } = job.data;
        const alreadyAcceptedId = alreadySentSid || alreadySentProviderId;
        const Model = getModelByType(entityType);
        if (!Model || !entityId) {
          return { skipped: true, reason: 'invalid_dispatch_payload' };
        }

        console.log(
          `\n[Dispatch Worker] Processing ${entityType}:${entityId} (Job ${job.id}, Attempt ${job.attemptsMade + 1}/${job.opts?.attempts || 1})`
        );

        // Fast-path if Twilio already accepted the message on an earlier attempt and only DB finalize failed
        const versionFilter =
          scheduleVersion === 1
            ? { $or: [{ scheduleVersion: 1 }, { scheduleVersion: { $exists: false } }] }
            : { scheduleVersion };

        if (alreadyAcceptedId) {
          if (existingLogId) {
            const existingLog = await NotificationLog.findById(existingLogId);
            if (existingLog && !existingLog.twilioSid && !existingLog.providerMessageId) {
              const recoveryRes = alreadySentProvider === 'kapso'
                ? {
                    provider: 'kapso',
                    messageId: alreadyAcceptedId,
                    status: existingLog.deliveryStatus || 'accepted',
                    hasStatusCallback: isConfiguredToken(process.env.KAPSO_WEBHOOK_SECRET),
                  }
                : {
                    sid: alreadyAcceptedId,
                    status: existingLog.deliveryStatus || 'queued',
                    hasStatusCallback: Boolean(getStatusCallbackUrl()),
                  };
              await applySendSuccessToLog(existingLog, recoveryRes);
            }
          }
          await Model.findOneAndUpdate(
            {
              _id: entityId,
              $and: [
                versionFilter,
                { status: { $in: ['PENDING', 'PROCESSING'] } },
              ],
            },
            { $set: { status: 'FIRED', claimedJobId: null } }
          );
          console.log(`[Dispatch Worker] Finalized already-dispatched ${entityType}:${entityId} (ID: ${alreadyAcceptedId}).`);
          return { success: true, recoveredFromDbBlip: true };
        }

        // Atomic claim prevents duplicate execution across concurrent workers or retries
        const claimed = await Model.findOneAndUpdate(
          {
            _id: entityId,
            $and: [
              versionFilter,
              {
                $or: [
                  { status: 'PENDING' },
                  { status: 'PROCESSING', claimedJobId: job.id },
                ],
              },
            ],
          },
          { $set: { status: 'PROCESSING', claimedJobId: job.id } },
          { returnDocument: 'after' }
        );

        if (!claimed) {
          console.log(`[Dispatch Worker] Skipping ${entityType}:${entityId} (already claimed, deleted, or stale version).`);
          return { skipped: true, reason: 'already_claimed_or_stale' };
        }

        const payload = buildPayloadFromDoc(entityType, claimed);
        if (payload.channels?.whatsapp === false) {
          await Model.findByIdAndUpdate(entityId, { status: 'FIRED', claimedJobId: null });
          return { success: true, whatsappDisabled: true };
        }

        const defaultDispatchType = isKapsoConfigured()
          ? 'BullMQ Worker (Kapso WhatsApp)'
          : isTwilioConfigured()
          ? 'BullMQ Worker (Twilio WhatsApp)'
          : 'BullMQ Worker (Wappfly WhatsApp)';

        // Reuse one NotificationLog across retries
        let log = existingLogId ? await NotificationLog.findById(existingLogId) : null;
        if (!log) {
          log = await NotificationLog.create({
            recipient: payload.recipientLabel,
            phoneNumber: payload.phoneNumber,
            channel: 'WhatsApp',
            message: payload.messageText,
            status: 'Pending',
            deliveryStatus: 'dispatching',
            dispatchType: defaultDispatchType,
            ...payload.linkField,
          });
          await job.updateData({ ...job.data, logId: log._id.toString() });
        } else if (log.twilioSid || log.providerMessageId) {
          // Safeguard: never re-send if a provider ID/SID was already written to DB
          await Model.findOneAndUpdate(
            { _id: entityId, $and: [versionFilter, { status: { $in: ['PENDING', 'PROCESSING'] } }] },
            { $set: { status: 'FIRED', claimedJobId: null } }
          );
          return { success: true, alreadyHasId: true, id: log.twilioSid || log.providerMessageId };
        } else if (log.deliveryStatus === 'unknown') {
          // Safeguard: never auto-resend a timed-out request with unknown outcome
          return { success: false, outcomeUnknown: true, entityType, entityId };
        } else {
          log.status = 'Pending';
          log.deliveryStatus = 'dispatching';
          log.errorCode = '';
          log.errorDetails = '';
          await log.save();
        }

        try {
          const sendRes = await sendWhatsAppMessage(payload.phoneNumber, payload.messageText, {
            logId: log._id.toString(),
            timeoutMs: 15000,
          });

          // Persist provider ID in BullMQ job data before DB save so retries never resend
          const persistedId = sendRes.sid || sendRes.messageId || '';
          await job.updateData({
            ...job.data,
            logId: log._id.toString(),
            provider: sendRes.provider || '',
            ...(sendRes.sid ? { twilioSid: sendRes.sid } : {}),
            ...(persistedId ? { providerMessageId: persistedId } : {}),
          });

          const dispatchTypeByProvider = {
            kapso: 'BullMQ Worker (Kapso WhatsApp)',
            twilio: 'BullMQ Worker (Twilio WhatsApp)',
            wappfly: 'BullMQ Worker (Wappfly WhatsApp)',
          };
          if (dispatchTypeByProvider[sendRes.provider]) {
            log.dispatchType = dispatchTypeByProvider[sendRes.provider];
            await log.save();
          }

          await applySendSuccessToLog(log, sendRes, {
            ...(sendRes.sid ? { twilioSid: sendRes.sid } : {}),
            ...(sendRes.messageId ? { providerMessageId: sendRes.messageId } : {}),
            attempt: job.attemptsMade + 1,
            entityType,
          });
        } catch (sendErr) {
          console.warn(`[Dispatch Worker] WhatsApp dispatch failed for ${entityType}:${entityId}: ${sendErr.message}`);

          // Ambiguous timeout: provider MAY have already accepted the message.
          // Do NOT retry blindly and do NOT fall back — park as "unknown" to prevent duplicates.
          if (isTimeoutError(sendErr)) {
            await markLogOutcomeUnknown(log, sendErr, {
              attempt: job.attemptsMade + 1,
              entityType,
              timedOutAt: new Date().toISOString(),
            });
            console.warn(
              `[Dispatch Worker] ${entityType}:${entityId} timed out with unknown outcome; parked for reconciliation (no auto-retry).`
            );
            return { success: false, outcomeUnknown: true, entityType, entityId };
          }

          log.status = 'Failed';
          log.deliveryStatus = 'failed';
          log.errorDetails = sendErr.message;
          await log.save();
          throw sendErr;
        }

        await Model.findByIdAndUpdate(entityId, { status: 'FIRED', claimedJobId: null });
        console.log(`[Dispatch Worker] ${entityType}:${entityId} marked as FIRED.`);
        return { success: true, entityType, entityId };
      },
      {
        connection: redisConnection,
        concurrency: 5,
        lockDuration: 60000, // 60s lock > 15s external API timeout
      }
    );

    // 3. Reconciliation Worker: BullMQ Job Scheduler replacing node-cron for missed 2->1 webhooks
    const reconcileWorker = new Worker(
      RECONCILE_QUEUE_NAME,
      async () => {
        if (
          !isConfiguredToken(process.env.TWILIO_ACCOUNT_SID) ||
          !isConfiguredToken(process.env.TWILIO_AUTH_TOKEN)
        ) {
          return { skipped: true, reason: 'twilio_not_configured' };
        }
        const summary = await syncPendingTwilioStatuses({ limit: 50 });
        if (summary.updated > 0 || summary.discovered > 0) {
          console.log(
            `[Reconcile Worker] Synced ${summary.updated}/${summary.checked} Twilio log(s) (${summary.discovered} SID(s) discovered).`
          );
        }
        return summary;
      },
      {
        connection: redisConnection,
        concurrency: 1,
      }
    );

    await reconcileQueue.upsertJobScheduler(
      'twilio-status-reconciliation',
      { every: 5 * 60 * 1000 },
      { name: 'reconcile-twilio-statuses', data: {} }
    );

    // Run startup recovery for any PENDING or stuck PROCESSING DB records missing from Redis
    if (isKapsoConfigured()) {
      console.log(`[Worker] Primary WhatsApp Provider: Kapso (phone_number_id: ${process.env.KAPSO_PHONE_NUMBER_ID})`);
    } else if (!getStatusCallbackUrl()) {
      console.warn(
        '[Worker Warning] Neither TWILIO_STATUS_CALLBACK_URL nor PUBLIC_BASE_URL is set. Status updates rely on the 5-minute pull reconciler.'
      );
    }
    await recoverPendingEvents();

    // Lifecycle logging
    ingestWorker.on('ready', () => {
      console.log(`[Worker] Ingest Worker ready on "${INGEST_QUEUE_NAME}".`);
    });
    dispatchWorker.on('ready', () => {
      console.log(`[Worker] Dispatch Worker ready on "${DISPATCH_QUEUE_NAME}".`);
    });
    reconcileWorker.on('ready', () => {
      console.log(`[Worker] Reconcile Worker ready on "${RECONCILE_QUEUE_NAME}".`);
    });

    dispatchWorker.on('completed', (job) => {
      console.log(`[Dispatch Worker] Completed job ${job.id}`);
    });

    dispatchWorker.on('failed', async (job, err) => {
      const maxAttempts = job?.opts?.attempts || 1;
      console.error(
        `[Dispatch Worker] Failed job ${job?.id} (attempt ${job?.attemptsMade}/${maxAttempts}): ${err.message}`
      );
      if (job && job.attemptsMade >= maxAttempts && job.data?.entityId && job.data?.entityType) {
        const Model = getModelByType(job.data.entityType);
        if (Model) {
          try {
            await Model.findOneAndUpdate(
              { _id: job.data.entityId, claimedJobId: job.id },
              { $set: { status: 'FAILED', claimedJobId: null } }
            );
            console.log(
              `[Dispatch Worker] ${job.data.entityType}:${job.data.entityId} permanently marked FAILED after max retries.`
            );
          } catch (dbErr) {
            console.error('[Dispatch Worker] Error marking FAILED:', dbErr.message);
          }
        }
      }
    });

    const onWorkerError = (name) => (err) => {
      console.error(`[${name} Error]:`, err);
    };
    ingestWorker.on('error', onWorkerError('Ingest Worker'));
    dispatchWorker.on('error', onWorkerError('Dispatch Worker'));
    reconcileWorker.on('error', onWorkerError('Reconcile Worker'));

    const shutdown = async () => {
      console.log('\n[Worker] Gracefully shutting down BullMQ workers and queues...');
      await Promise.allSettled([
        ingestWorker.close(),
        dispatchWorker.close(),
        reconcileWorker.close(),
        ingestQueue.close(),
        dispatchQueue.close(),
        reconcileQueue.close(),
      ]);
      await mongoose.disconnect().catch(() => {});
      process.exit(0);
    };

    process.on('SIGINT', shutdown);
    process.on('SIGTERM', shutdown);
  })
  .catch((err) => {
    console.error('[Worker Error] Failed to initialize:', err);
    process.exit(1);
  });
