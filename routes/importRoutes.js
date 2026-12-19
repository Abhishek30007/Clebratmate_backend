const express = require('express');
const fs      = require('fs');
const path    = require('path');
const multer  = require('multer');
const router  = express.Router();
const Wish = require('../models/Wish');
const { publishIngestEventsBulk } = require('../jobs/notificationQueue');
const { normalizeLanguage } = require('../services/aiService');

// Use memory storage for CSV parsing
const upload = multer({
  storage: multer.memoryStorage(),
  limits: { fileSize: 5 * 1024 * 1024 }, // 5 MB limit
  fileFilter: (req, file, cb) => {
    if (file.mimetype === 'text/csv' || file.originalname.endsWith('.csv')) {
      cb(null, true);
    } else {
      cb(new Error('Only .csv files are accepted.'));
    }
  },
});

/**
 * Splits a single CSV line into trimmed fields, supporting quoted commas
 * and RFC 4180 escaped double-quotes ("").
 */
function splitCSVLine(line) {
  const values = [];
  let insideQuotes = false;
  let currentVal = '';

  for (let i = 0; i < line.length; i += 1) {
    const char = line[i];
    if (char === '"') {
      if (insideQuotes && line[i + 1] === '"') {
        currentVal += '"';
        i += 1; // Skip escaped quote
      } else {
        insideQuotes = !insideQuotes;
      }
    } else if (char === ',' && !insideQuotes) {
      values.push(currentVal.trim());
      currentVal = '';
    } else {
      currentVal += char;
    }
  }
  values.push(currentVal.trim());
  return values;
}

/**
 * Robust CSV parser that strips UTF-8 BOM (Excel exports), normalizes line endings,
 * and parses quoted commas and escaped double-quotes.
 */
function parseCSV(text) {
  const cleaned = String(text || '').replace(/^\uFEFF/, '');
  const lines = cleaned.replace(/\r\n/g, '\n').replace(/\r/g, '\n').split('\n').filter(l => l.trim().length > 0);
  if (lines.length < 2) return [];

  const headers = splitCSVLine(lines[0]).map(h => h.toLowerCase());

  return lines.slice(1).map(line => {
    const values = splitCSVLine(line);
    return headers.reduce((obj, h, i) => {
      obj[h] = values[i] !== undefined ? values[i] : '';
      return obj;
    }, {});
  });
}

// @route   POST /api/import/csv
// @desc    Bulk import contacts from CSV and automatically schedule WhatsApp wishes
router.post('/csv', upload.single('file'), async (req, res) => {
  if (!req.file) {
    return res.status(400).json({ success: false, message: 'No CSV file uploaded.' });
  }

  const text = req.file.buffer.toString('utf-8');
  const rows = parseCSV(text);

  if (rows.length === 0) {
    return res.status(400).json({ success: false, message: 'CSV file is empty or has no data rows.' });
  }

  const results = { imported: 0, skipped: 0, duplicates: 0, errors: [] };
  const seenInUpload = new Set();

  // Process rows in batches of 50 with bulk Redis enqueue for 500+ events scale
  const BATCH_SIZE = 50;
  for (let i = 0; i < rows.length; i += BATCH_SIZE) {
    const batch = rows.slice(i, i + BATCH_SIZE);
    const createdWishes = [];

    await Promise.all(batch.map(async (row, idx) => {
      const lineNum = i + idx + 2; // Row number in file
      try {
        // Flexible field mappings
        const name        = (row.name || row.fullname || row['full name'] || row.contactname || row['contact name'] || '').trim();
        let phoneNumber   = (row.phonenumber || row.phone || row['phone number'] || row.mobile || '').trim();
        const category    = (row.category || row.eventtype || row.event || row['event type'] || 'Birthday').trim();
        const dateStr     = (row.date || row.eventdate || row['event date'] || row.scheduleddate || row['scheduled date'] || '').trim();
        const timeStr     = (row.time || row.notificationtime || row['notification time'] || row.scheduledtime || row['scheduled time'] || '09:00').trim();
        const customMsg   = (row.message || row.generatedmessage || row['generated message'] || row.notes || row.note || '').trim();
        const language    = normalizeLanguage(row.language || row.lang || 'English');

        if (!name || !phoneNumber || !dateStr) {
          results.skipped++;
          results.errors.push(`Row ${lineNum}: Missing required fields (Name, Phone Number, or Date).`);
          return;
        }

        // Clean & format E.164 phone number
        phoneNumber = phoneNumber.replace(/[^\d+]/g, '');
        if (!phoneNumber.startsWith('+')) {
          phoneNumber = '+' + phoneNumber;
        }

        if (!/^\+[1-9]\d{1,14}$/.test(phoneNumber)) {
          results.skipped++;
          results.errors.push(`Row ${lineNum} (${name}): Invalid E.164 phone number "${phoneNumber}".`);
          return;
        }

        // Validate date
        const parsedDate = new Date(dateStr);
        if (isNaN(parsedDate.getTime())) {
          results.skipped++;
          results.errors.push(`Row ${lineNum} (${name}): Invalid scheduled date "${dateStr}".`);
          return;
        }

        // Validate or normalize time in HH:mm
        const timePattern = /^([01]\d|2[0-3]):[0-5]\d$/;
        const normalizedTime = timePattern.test(timeStr) ? timeStr : '09:00';

        // Deduplicate within the same CSV upload and against existing PENDING wishes
        const dateKey = parsedDate.toISOString().slice(0, 10);
        const dedupKey = `${phoneNumber}|${dateKey}|${normalizedTime}|${category.toLowerCase()}`;
        if (seenInUpload.has(dedupKey)) {
          results.skipped++;
          results.duplicates++;
          results.errors.push(`Row ${lineNum} (${name}): Duplicate entry in uploaded CSV (${phoneNumber} on ${dateKey} ${normalizedTime}).`);
          return;
        }
        seenInUpload.add(dedupKey);

        const existingWish = await Wish.exists({
          phoneNumber,
          scheduledDate: parsedDate,
          scheduledTime: normalizedTime,
          category,
          status: 'PENDING',
        });
        if (existingWish) {
          results.skipped++;
          results.duplicates++;
          results.errors.push(`Row ${lineNum} (${name}): Duplicate of existing PENDING wish (${phoneNumber} on ${dateKey} ${normalizedTime}).`);
          return;
        }

        // Auto-generate message if blank
        const finalMessage = customMsg || `Happy ${category}, ${name}! Wishing you joy, health, and great celebration on this special day! 🎉`;

        // Create wish in MongoDB
        const newWish = await Wish.create({
          contactName: name,
          phoneNumber,
          category,
          scheduledDate: parsedDate,
          scheduledTime: normalizedTime,
          generatedMessage: finalMessage,
          language,
          channels: {
            whatsapp: true,
          },
          status: 'PENDING',
        });

        createdWishes.push(newWish);
        results.imported++;
      } catch (err) {
        results.skipped++;
        results.errors.push(`Row ${lineNum}: ${err.message}`);
      }
    }));

    // Push batch of ingest events into Redis in one BullMQ addBulk call
    if (createdWishes.length > 0) {
      try {
        await publishIngestEventsBulk(
          createdWishes.map((w) => ({
            entityType: 'wish',
            action: 'schedule',
            entityId: w._id,
            scheduleVersion: w.scheduleVersion,
          }))
        );
      } catch (queueErr) {
        console.warn(`[Bulk Import] Could not publish Redis ingest batch:`, queueErr.message);
      }
    }
  }

  const status = results.imported > 0 ? 200 : 422;
  res.status(status).json({ success: results.imported > 0, ...results });
});

// @route   GET /api/import/sample
// @desc    Download sample CSV template (50 test contacts) for bulk contact imports
router.get('/sample', (req, res) => {
  const samplePath = path.join(__dirname, '..', 'data', 'sample_bulk_50_contacts.csv');
  if (!fs.existsSync(samplePath)) {
    return res.status(404).json({ success: false, message: 'Sample CSV file not found.' });
  }

  res.set('Content-Type', 'text/csv; charset=utf-8');
  res.set('Content-Disposition', 'attachment; filename="celebratemate-bulk-contacts.csv"');
  res.sendFile(samplePath);
});

module.exports = router;
