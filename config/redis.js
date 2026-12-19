const { Redis } = require('ioredis');

// Reusable Redis connection configuration for BullMQ (requires maxRetriesPerRequest: null)
const redisConnection = {
  host: process.env.REDIS_HOST || '127.0.0.1',
  port: parseInt(process.env.REDIS_PORT || '6379', 10),
  password: process.env.REDIS_PASSWORD || undefined,
  maxRetriesPerRequest: null, // Required by BullMQ
  enableReadyCheck: false,
};

// Fast-fail Redis configuration for non-BullMQ cache & health operations
const cacheRedisOptions = {
  host: redisConnection.host,
  port: redisConnection.port,
  password: redisConnection.password,
  maxRetriesPerRequest: 1,
  connectTimeout: 2000,
  lazyConnect: true,
  retryStrategy(times) {
    if (times > 3) return null;
    return Math.min(times * 200, 1000);
  },
};

let sharedCacheClient = null;

function createRedisClient() {
  return new Redis(redisConnection);
}

/**
 * Returns a shared, fast-fail ioredis client for AI caching and health checks.
 */
function getRedisClient() {
  if (!sharedCacheClient) {
    sharedCacheClient = new Redis(cacheRedisOptions);
    sharedCacheClient.on('error', (err) => {
      console.warn('[Redis Cache Client] Connection warning:', err.message);
    });
  }
  return sharedCacheClient;
}

async function closeSharedRedisClient() {
  if (sharedCacheClient) {
    const client = sharedCacheClient;
    sharedCacheClient = null;
    await client.quit().catch(() => {});
  }
}

module.exports = {
  redisConnection,
  createRedisClient,
  getRedisClient,
  closeSharedRedisClient,
};
