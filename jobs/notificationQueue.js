const { Queue } = require('bullmq');
const { redisConnection } = require('../config/redis');

const INGEST_QUEUE_NAME = 'event-ingest-queue';
const DISPATCH_QUEUE_NAME = 'notification-dispatch-queue';
const RECONCILE_QUEUE_NAME = 'twilio-reconcile-queue';

const defaultQueueOptions = {
  connection: redisConnection,
  defaultJobOptions: {
    attempts: 3,
    backoff: {
      type: 'exponential',
      delay: 2000, // 2s, 4s, 8s
    },
    removeOnComplete: {
      count: 1000,
    },
    removeOnFail: {
      count: 500,
    },
  },
};

const ingestQueue = new Queue(INGEST_QUEUE_NAME, {
  connection: redisConnection,
  defaultJobOptions: {
    attempts: 5,
    backoff: {
      type: 'exponential',
      delay: 1000,
    },
    removeOnComplete: { count: 1000 },
    removeOnFail: { count: 500 },
  },
});

const dispatchQueue = new Queue(DISPATCH_QUEUE_NAME, defaultQueueOptions);

const reconcileQueue = new Queue(RECONCILE_QUEUE_NAME, {
  connection: redisConnection,
  defaultJobOptions: {
    removeOnComplete: { count: 50 },
    removeOnFail: { count: 50 },
  },
});

/**
 * Computes delay in milliseconds for a scheduledDate + "HH:mm" scheduledTime.
 * Uses UTC calendar date components from `scheduledDate` (since HTML <input type="date">
 * parses as UTC midnight ISO strings) and applies server local time or SCHEDULE_TZ_OFFSET_MINUTES.
 *
 * @param {string|Date} dateInput
 * @param {string} timeStr - "HH:mm" 24-hour string
 * @returns {number} Delay in ms (minimum 0)
 */
function getScheduledTimestamp(dateInput, timeStr) {
  if (!dateInput || !timeStr) return null;

  const parsedDate = new Date(dateInput);
  if (Number.isNaN(parsedDate.getTime())) return null;

  const [hours, minutes] = String(timeStr).split(':').map(Number);
  if (Number.isNaN(hours) || Number.isNaN(minutes)) return null;

  const year = parsedDate.getUTCFullYear();
  const month = parsedDate.getUTCMonth();
  const day = parsedDate.getUTCDate();

  const tzOffsetEnv = process.env.SCHEDULE_TZ_OFFSET_MINUTES;
  if (tzOffsetEnv !== undefined && tzOffsetEnv !== '' && !Number.isNaN(Number(tzOffsetEnv))) {
    const offsetMs = Number(tzOffsetEnv) * 60 * 1000;
    return Date.UTC(year, month, day, hours, minutes, 0, 0) - offsetMs;
  }
  return new Date(year, month, day, hours, minutes, 0, 0).getTime();
}

function calculateJobDelay(dateInput, timeStr) {
  const targetTimestamp = getScheduledTimestamp(dateInput, timeStr);
  if (targetTimestamp === null) return 0;
  const delay = targetTimestamp - Date.now();
  return delay > 0 ? delay : 0;
}

/**
 * Builds a versioned BullMQ jobId so rescheduling never collides with an active job lock.
 */
function buildDispatchJobId(entityType, entityId, scheduleVersion = 1) {
  return `${entityType}-${entityId}-v${scheduleVersion}`;
}

const INGEST_PUBLISH_TIMEOUT_MS = parseInt(process.env.INGEST_PUBLISH_TIMEOUT_MS || '2000', 10);

function withQueueTimeout(promise, timeoutMs = INGEST_PUBLISH_TIMEOUT_MS, label = 'Redis queue operation') {
  let timer = null;
  const timeoutPromise = new Promise((_, reject) => {
    timer = setTimeout(() => {
      reject(new Error(`${label} timed out after ${timeoutMs}ms (Redis may be offline)`));
    }, timeoutMs);
  });
  return Promise.race([promise, timeoutPromise]).finally(() => {
    if (timer) clearTimeout(timer);
  });
}

/**
 * Called by server.js routes to hand off an input event to worker.js via Redis.
 * server.js does NOT compute delays or schedule delayed jobs itself.
 */
async function publishIngestEvent({ entityType, action, entityId, scheduleVersion = 1 }) {
  const idStr = entityId.toString();
  const ingestJobId = `ingest-${entityType}-${idStr}-${action}-v${scheduleVersion}-${Date.now()}`;
  return withQueueTimeout(
    ingestQueue.add(
      'ingest-event',
      {
        entityType,
        action,
        entityId: idStr,
        scheduleVersion,
      },
      {
        jobId: ingestJobId,
      }
    ),
    INGEST_PUBLISH_TIMEOUT_MS,
    'ingestQueue.add'
  );
}

/**
 * Batch enqueue helper for bulk imports (e.g., 500+ CSV contacts) using BullMQ addBulk.
 */
async function publishIngestEventsBulk(events = []) {
  if (!events.length) return [];
  const now = Date.now();
  const jobs = events.map(({ entityType, action, entityId, scheduleVersion = 1 }, idx) => {
    const idStr = entityId.toString();
    return {
      name: 'ingest-event',
      data: {
        entityType,
        action,
        entityId: idStr,
        scheduleVersion,
      },
      opts: {
        jobId: `ingest-${entityType}-${idStr}-${action}-v${scheduleVersion}-${now}-${idx}`,
      },
    };
  });
  return withQueueTimeout(
    ingestQueue.addBulk(jobs),
    INGEST_PUBLISH_TIMEOUT_MS,
    'ingestQueue.addBulk'
  );
}

/**
 * Called inside worker.js to remove any queued/delayed dispatch jobs for an entity.
 */
async function cancelDispatchInRedis(entityType, entityId, maxVersion = 10) {
  const idStr = entityId.toString();
  const prefix = `${entityType}-${idStr}-v`;

  // Check delayed and waiting jobs by prefix
  const jobs = await dispatchQueue.getJobs(['delayed', 'waiting', 'paused']);
  let removed = 0;

  for (const job of jobs) {
    if (job?.id && String(job.id).startsWith(prefix)) {
      try {
        await job.remove();
        removed += 1;
      } catch (err) {
        console.warn(`[Redis Scheduler] Could not remove job ${job.id}:`, err.message);
      }
    }
  }

  // Fallback: direct version lookups for recent versions
  for (let v = 1; v <= Math.max(maxVersion, 1); v += 1) {
    const job = await dispatchQueue.getJob(buildDispatchJobId(entityType, idStr, v));
    if (job) {
      const state = await job.getState();
      if (state === 'delayed' || state === 'waiting' || state === 'paused') {
        try {
          await job.remove();
          removed += 1;
        } catch (err) {
          // Ignore locked/active jobs
        }
      }
    }
  }

  return removed;
}

/**
 * Called inside worker.js (by Ingest Worker or Startup Recovery) to schedule a delayed job in Redis.
 */
async function scheduleDispatchInRedis(entityType, doc) {
  if (!doc || !doc._id) return null;
  const entityId = doc._id.toString();
  const scheduleVersion = doc.scheduleVersion || 1;
  const delay = calculateJobDelay(doc.scheduledDate, doc.scheduledTime);
  const jobId = buildDispatchJobId(entityType, entityId, scheduleVersion);

  // Clean up any stale pending/delayed versions for this entity before adding the new one
  await cancelDispatchInRedis(entityType, entityId, scheduleVersion);

  // If exact same version already exists in delayed/waiting, replace it cleanly
  const existing = await dispatchQueue.getJob(jobId);
  if (existing) {
    const state = await existing.getState();
    if (state === 'delayed' || state === 'waiting') {
      await existing.remove();
    } else if (state === 'active') {
      console.log(`[Redis Scheduler] Job ${jobId} is already active; skipping duplicate enqueue.`);
      return existing;
    }
  }

  const job = await dispatchQueue.add(
    'dispatch-notification',
    {
      entityType,
      entityId,
      scheduleVersion,
    },
    {
      jobId,
      delay,
    }
  );

  console.log(
    `[Redis Scheduler] Scheduled ${entityType} job "${jobId}" in Redis (delay: ${Math.round(delay / 1000)}s)`
  );
  return job;
}

module.exports = {
  INGEST_QUEUE_NAME,
  DISPATCH_QUEUE_NAME,
  RECONCILE_QUEUE_NAME,
  ingestQueue,
  dispatchQueue,
  reconcileQueue,
  getScheduledTimestamp,
  calculateJobDelay,
  buildDispatchJobId,
  publishIngestEvent,
  publishIngestEventsBulk,
  cancelDispatchInRedis,
  scheduleDispatchInRedis,
};
