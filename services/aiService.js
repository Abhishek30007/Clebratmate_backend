const { GoogleGenerativeAI } = require('@google/generative-ai');
const { getRedisClient } = require('../config/redis');

const TONES = {
  Emotional:    'Write it in a heartfelt, warm, and deeply emotional tone. Make it feel personal and touching.',
  Funny:        'Write it in a light-hearted, funny, and witty tone. Include a clever pun or a gentle joke.',
  Professional: 'Write it in a polished, professional, and respectful tone suitable for a workplace or formal context.',
  Short:        'Write it as a very short, punchy, and memorable message — maximum 2 sentences.',
};

const SUPPORTED_LANGUAGES = [
  'English',
  'Hindi',
  'Spanish',
  'French',
  'German',
  'Portuguese',
  'Bengali',
  'Tamil',
];

const AI_CACHE_TTL_SECONDS = parseInt(process.env.AI_CACHE_TTL_SECONDS || '86400', 10); // 24 hours
const CACHE_PREFIX = 'ai:wish:v1';
const HITS_KEY = 'ai:metrics:cache_hits';
const MISSES_KEY = 'ai:metrics:cache_misses';

function normalizeLanguage(language) {
  if (!language || typeof language !== 'string') return 'English';
  const match = SUPPORTED_LANGUAGES.find(
    (lang) => lang.toLowerCase() === language.trim().toLowerCase()
  );
  return match || 'English';
}

function normalizeKeyPart(val) {
  return String(val || '')
    .trim()
    .toLowerCase()
    .replace(/\s+/g, '_');
}

function buildTemplateCacheKey(language, eventType, relationship, tone) {
  return [
    CACHE_PREFIX,
    normalizeKeyPart(language),
    normalizeKeyPart(eventType),
    normalizeKeyPart(relationship),
    normalizeKeyPart(tone),
  ].join(':');
}

function personalizeTemplate(template, name) {
  const cleanName = String(name || '').trim();
  if (!template.includes('{{NAME}}')) {
    return template;
  }
  return template.replace(/\{\{NAME\}\}/g, cleanName);
}

async function ensureRedisReady(redis) {
  if (redis.status === 'wait') {
    await redis.connect();
  }
}

/**
 * Generate a personalized AI wish using the Gemini API with Redis template caching.
 * Caches by (language, eventType, relationship, tone) using a {{NAME}} placeholder so
 * different recipient names still benefit from sub-5ms Redis cache hits.
 *
 * @param {string} name                 - Recipient's first name.
 * @param {string} eventType            - e.g. Birthday, Anniversary, Graduation.
 * @param {string} relationship         - e.g. Best Friend, Parent, Partner, Professional.
 * @param {string} [tone='Emotional']   - Emotional | Funny | Professional | Short.
 * @param {string} [language='English'] - One of SUPPORTED_LANGUAGES.
 * @param {object} [options={}]         - { bypassCache?: boolean }
 * @returns {Promise<{wish: string, cached: boolean, language: string, tone: string, latencyMs: number}>}
 */
async function generateWish(
  name,
  eventType,
  relationship,
  tone = 'Emotional',
  language = 'English',
  options = {}
) {
  const startedAt = Date.now();
  const selectedTone = TONES[tone] ? tone : 'Emotional';
  const selectedLanguage = normalizeLanguage(language);
  const bypassCache = Boolean(options.bypassCache);
  const cacheKey = buildTemplateCacheKey(selectedLanguage, eventType, relationship, selectedTone);

  let redis = null;
  try {
    redis = getRedisClient();
    await ensureRedisReady(redis);
  } catch (redisInitErr) {
    console.warn('[AI Cache] Redis unavailable, proceeding with live Gemini call:', redisInitErr.message);
    redis = null;
  }

  // 1. Check Redis cache first unless explicitly bypassed
  if (redis && !bypassCache) {
    try {
      const cachedTemplate = await redis.get(cacheKey);
      if (cachedTemplate) {
        await redis.incr(HITS_KEY).catch(() => {});
        const personalizedWish = personalizeTemplate(cachedTemplate, name);
        const latencyMs = Date.now() - startedAt;
        console.log(
          `[AI Cache HIT] ${selectedLanguage} ${selectedTone} wish for "${name}" (${eventType}) served in ${latencyMs}ms`
        );
        return {
          wish: personalizedWish,
          cached: true,
          language: selectedLanguage,
          tone: selectedTone,
          latencyMs,
        };
      }
    } catch (cacheReadErr) {
      console.warn('[AI Cache] Redis read failed, falling back to Gemini:', cacheReadErr.message);
    }
  }

  // 2. Cache miss -> call Google Gemini API
  const apiKey = process.env.GEMINI_API_KEY;
  if (!apiKey) {
    throw new Error('GEMINI_API_KEY is not set in .env. Please add it to enable AI wishes.');
  }

  if (redis) {
    await redis.incr(MISSES_KEY).catch(() => {});
  }

  const toneInstruction = TONES[selectedTone];

  const prompt = `You are CelebrateMate, an expert at writing personalized celebration messages.
Write a unique, genuine greeting message for a recipient whose placeholder name is "{{NAME}}" on their ${eventType}.
Their relationship to the sender is: ${relationship}.
Language requirement: Write the entire greeting naturally in ${selectedLanguage}.
${toneInstruction}
Rules:
- Use the exact placeholder {{NAME}} where the recipient's name belongs (at least once), and do NOT translate, alter, or remove {{NAME}}.
- Do NOT include salutations like "Dear" or sign-offs like "Sincerely".
- Do NOT use any other placeholder brackets like [Your Name].
- Write 2-4 sentences max (unless tone is Short — then 1-2).
- Output ONLY the message text in ${selectedLanguage}. No explanation, no labels.`;

  // Pass apiVersion:'v1' — the SDK defaults to v1beta which rejects these models.
  const genAI = new GoogleGenerativeAI(apiKey);
  const model = genAI.getGenerativeModel(
    { model: 'gemini-2.5-flash' },
    { apiVersion: 'v1' }
  );

  const result = await model.generateContent(prompt);
  const rawTemplate = result.response.text().trim();

  // Ensure {{NAME}} is present before caching as a reusable template
  let templateToCache = rawTemplate;
  if (!templateToCache.includes('{{NAME}}')) {
    const cleanName = String(name || '').trim();
    if (cleanName && templateToCache.toLowerCase().includes(cleanName.toLowerCase())) {
      const escaped = cleanName.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
      templateToCache = templateToCache.replace(new RegExp(escaped, 'gi'), '{{NAME}}');
    } else {
      templateToCache = `{{NAME}}, ${templateToCache}`;
    }
  }

  // 3. Store template in Redis with TTL for subsequent requests
  if (redis && templateToCache) {
    try {
      await redis.set(cacheKey, templateToCache, 'EX', AI_CACHE_TTL_SECONDS);
    } catch (cacheWriteErr) {
      console.warn('[AI Cache] Redis write failed:', cacheWriteErr.message);
    }
  }

  const personalizedWish = personalizeTemplate(templateToCache, name);
  const latencyMs = Date.now() - startedAt;

  console.log(
    `[AI Service] Generated ${selectedLanguage} ${selectedTone} wish for "${name}" (${eventType}) in ${latencyMs}ms (cached in Redis)`
  );

  return {
    wish: personalizedWish,
    cached: false,
    language: selectedLanguage,
    tone: selectedTone,
    latencyMs,
  };
}

async function countCachedTemplates(redis) {
  let cursor = '0';
  let count = 0;
  do {
    const [nextCursor, keys] = await redis.scan(cursor, 'MATCH', `${CACHE_PREFIX}:*`, 'COUNT', 100);
    cursor = nextCursor;
    count += keys.length;
  } while (cursor !== '0');
  return count;
}

/**
 * Returns Redis AI cache statistics for observability & health checks.
 */
async function getAICacheStats() {
  try {
    const redis = getRedisClient();
    await ensureRedisReady(redis);
    const [hitsRaw, missesRaw, cachedTemplates] = await Promise.all([
      redis.get(HITS_KEY),
      redis.get(MISSES_KEY),
      countCachedTemplates(redis),
    ]);
    const hits = parseInt(hitsRaw || '0', 10);
    const misses = parseInt(missesRaw || '0', 10);
    const total = hits + misses;
    return {
      connected: true,
      hits,
      misses,
      hitRatePercent: total > 0 ? Number(((hits / total) * 100).toFixed(1)) : 0,
      cachedTemplates,
      ttlSeconds: AI_CACHE_TTL_SECONDS,
    };
  } catch (err) {
    return {
      connected: false,
      hits: 0,
      misses: 0,
      hitRatePercent: 0,
      cachedTemplates: 0,
      ttlSeconds: AI_CACHE_TTL_SECONDS,
      error: err.message,
    };
  }
}

module.exports = {
  generateWish,
  getAICacheStats,
  TONES,
  SUPPORTED_LANGUAGES,
  normalizeLanguage,
};
