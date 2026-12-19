const express = require('express');
const router = express.Router();
const {
  generateWish,
  getAICacheStats,
  TONES,
  SUPPORTED_LANGUAGES,
  normalizeLanguage,
} = require('../services/aiService');

// @route   GET /api/ai/languages
// @desc    Return supported greeting languages (5+ languages)
router.get('/languages', (req, res) => {
  res.json({ success: true, languages: SUPPORTED_LANGUAGES });
});

// @route   GET /api/ai/cache-stats
// @desc    Return Redis AI cache hits, misses, and TTL metadata
router.get('/cache-stats', async (req, res) => {
  const stats = await getAICacheStats();
  res.json({ success: true, ...stats });
});

// @route   POST /api/ai/generate-wish
// @desc    Generate a personalized multilingual AI wish using Gemini + Redis cache
router.post('/generate-wish', async (req, res) => {
  const { name, eventType, relationship, tone, language, bypassCache } = req.body;

  if (!name || !eventType || !relationship) {
    return res.status(400).json({
      success: false,
      message: 'name, eventType, and relationship are required.',
    });
  }

  const validTones = Object.keys(TONES);
  const selectedTone = validTones.includes(tone) ? tone : 'Emotional';
  const selectedLanguage = normalizeLanguage(language);

  try {
    const result = await generateWish(name, eventType, relationship, selectedTone, selectedLanguage, {
      bypassCache: Boolean(bypassCache),
    });
    res.json({
      success: true,
      wish: result.wish,
      tone: result.tone,
      language: result.language,
      cached: result.cached,
      latencyMs: result.latencyMs,
    });
  } catch (err) {
    console.error('[AI Route Error]:', err.message);
    const status = err.message.includes('GEMINI_API_KEY') ? 503 : 500;
    res.status(status).json({ success: false, message: err.message });
  }
});

module.exports = router;
