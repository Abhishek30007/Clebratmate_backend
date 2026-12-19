# CelebrateMate — High-Level Design (HLD)

## 1. System Overview & Goals

**CelebrateMate** is a distributed, event-driven celebration scheduling and WhatsApp delivery platform built for 500+ scheduled events. It lets users compose personalized AI-assisted celebration messages in **8 languages** (accelerated by a **Redis response cache**), schedule individual or bulk CSV wishes, preview PNG greeting cards, and track end-to-end delivery statuses (`Pending` → `Sent` → `Delivered` → `Read` / `Failed`).

### Core Architectural Principle: Strict Producer / Consumer Separation
- **`backend/server.js` (API Producer & Webhook Receiver):** Handles incoming HTTP traffic, validates payloads, persists state to MongoDB, serves/caches multilingual Gemini AI wishes via Redis, and publishes lightweight ingest events to BullMQ. It performs **no `node-cron` polling** and **no delayed job scheduling**.
- **`backend/worker.js` (Isolated Distributed Scheduler & Executor):** Owns all Redis delayed scheduling, BullMQ queue consumption, automatic retries with exponential backoff, external gateway dispatch (Twilio WhatsApp with Wappfly non-timeout fallback), startup recovery, and periodic Twilio status reconciliation.

---

## 2. High-Level Architecture

```mermaid
flowchart LR
    UI["Frontend SPA (React 19 + Vite)"] -->|"REST API (JSON / CSV)"| API["API Producer (backend/server.js)"]

    API -->|"Read / Write Wish & Logs"| DB[("MongoDB")]
    API -->|"Cache Lookup / Store (ai:wish:v1:*)"| RedisCache[("Redis: AI Cache & Metrics")]
    RedisCache -.->|"Cache Miss / Bypass"| Gemini["Google Gemini 2.5 Flash (8 Languages)"]
    API -->|"Publish schedule / cancel / addBulk"| IngestQ[("Redis: event-ingest-queue")]

    subgraph WorkerProcess["Isolated Worker Service (backend/worker.js)"]
        IngestW["Ingest Worker (concurrency: 10)"] -->|"Calculate delay & enqueue versioned job"| DispatchQ[("Redis: notification-dispatch-queue")]
        DispatchW["Dispatch Worker (concurrency: 5, lockDuration: 60s)"]
        ReconcileW["Reconcile Worker (every 5 min)"]
        Recovery["Startup Recovery (15m grace window)"] -->|"Sync missed PENDING wishes"| DispatchQ
    end

    IngestQ --> IngestW
    DispatchQ --> DispatchW

    DispatchW -->|"Atomic claim + log updates"| DB
    DispatchW -->|"Primary: WhatsApp API (15s timeout)"| Twilio["Twilio Programmable Messaging"]
    DispatchW -->|"Fallback on non-timeout failure"| Wappfly["Wappfly API"]
    ReconcileW -->|"Poll non-terminal SIDs"| Twilio

    Twilio -->|"2 -> 1 StatusCallback Webhook (?logId=)"| API
```

---

## 3. Component Breakdown

| Layer | Responsibility | Key Files |
| :--- | :--- | :--- |
| **Frontend (`frontend/`)** | Four-tab workspace (`Wishes`, `AI Writer`, `Bulk CSV`, `Delivery Log`), 4-step wish composer with 8-language selector, Redis cache latency badge + `New Variation` button, CSV client preview via PapaParse, live API/Redis health status, and tabular delivery audit log. | `src/App.jsx`, `src/components/WishesScheduler.jsx`, `src/components/AIWishGenerator.jsx`, `src/components/BulkImport.jsx`, `src/components/HistoryLogs.jsx` |
| **API Producer (`backend/server.js`)** | Express 5 REST server on port `5000`. Validates requests, writes to MongoDB, emits Redis ingest events (`schedule` / `cancel` / `addBulk`), serves multilingual AI wishes (with Redis caching) and PNG cards, and handles Twilio `status-callback` webhooks. | `server.js`, `routes/wishRoutes.js`, `routes/importRoutes.js`, `routes/aiRoutes.js`, `routes/cardRoutes.js`, `routes/whatsappRoutes.js`, `routes/logRoutes.js` |
| **AI & Redis Cache (`backend/services/aiService.js`)** | Multilingual Gemini `2.5-flash` prompt builder (8 languages: English, Hindi, Spanish, French, German, Portuguese, Bengali, Tamil) with `{{NAME}}` template caching in Redis (`24h` TTL), hit/miss counters, `SCAN`-based stats, and graceful fallback if Redis is offline. | `services/aiService.js`, `config/redis.js` |
| **Queue Topology (`backend/jobs/`)** | Defines 3 BullMQ queues backed by Redis (`ioredis`) plus timezone-safe delay calculation, `publishIngestEventsBulk` (`addBulk`), and versioned `jobId` cancellation/scheduling helpers. | `jobs/notificationQueue.js`, `jobs/wishQueue.js`, `config/redis.js` |
| **Worker Engine (`backend/worker.js`)** | Runs `ingestWorker` (concurrency `10`), `dispatchWorker` (concurrency `5`, `lockDuration: 60000ms`), `reconcileWorker` (BullMQ Job Scheduler every 5 min), and startup recovery. | `worker.js` |
| **Messaging & Cards (`backend/services/`)** | Wraps Twilio WhatsApp (`15s` timeout + `?logId=` callback param) and Wappfly fallback, idempotent webhook rank updates, pull reconciliation, and Canvas PNG card rendering. | `services/whatsappService.js`, `services/cardService.js` |
| **Persistence (`backend/models/`)** | Indexed MongoDB schemas via Mongoose (`Wish`, `NotificationLog`). | `models/Wish.js`, `models/NotificationLog.js`, `config/db.js` |

---

## 4. End-to-End Scheduling & Delivery Flow

```mermaid
sequenceDiagram
    autonumber
    participant Client as React Frontend
    participant API as server.js (API)
    participant RedisCache as Redis (AI Cache)
    participant Gemini as Google Gemini API
    participant DB as MongoDB
    participant RedisQ as Redis (BullMQ)
    participant Worker as worker.js
    participant Twilio as Twilio / WhatsApp

    opt AI Multilingual Wish Drafting
        Client->>API: POST /api/ai/generate-wish (language, tone, eventType, relationship, name)
        API->>RedisCache: GET ai:wish:v1:<lang>:<event>:<rel>:<tone>
        alt Cache Hit
            RedisCache-->>API: Cached {{NAME}} template (<5ms)
            API-->>Client: Personalized wish (cached: true)
        else Cache Miss
            API->>Gemini: generateContent(prompt with {{NAME}})
            Gemini-->>API: Template text
            API->>RedisCache: SET ... EX 86400
            API-->>Client: Personalized wish (cached: false)
        end
    end

    Client->>API: POST /api/wishes (or /api/import/csv)
    API->>DB: Save Wish (status=PENDING, scheduleVersion=1)
    API->>RedisQ: Add job(s) to event-ingest-queue
    API-->>Client: 201 Created / 200 Imported

    RedisQ->>Worker: Ingest Worker picks event
    Worker->>DB: Fetch Wish & compute delay
    Worker->>RedisQ: Schedule delayed job "wish-<id>-v1" in notification-dispatch-queue

    Note over RedisQ,Worker: Delay expires at scheduled time
    RedisQ->>Worker: Dispatch Worker picks "wish-<id>-v1"
    Worker->>DB: Atomic claim (PENDING -> PROCESSING, claimedJobId=job.id)
    Worker->>DB: Create NotificationLog (status=Pending)
    Worker->>Twilio: messages.create(..., statusCallback="...?logId=<logId>")
    Twilio-->>Worker: 201 Created (SID, status=queued)
    Worker->>RedisQ: Persist twilioSid in job.data (job.updateData)
    Worker->>DB: Save twilioSid on NotificationLog & mark Wish=FIRED

    Twilio->>API: POST /api/whatsapp/status-callback?logId=<logId> (sent/delivered/read)
    API->>DB: Idempotent rank update on NotificationLog
    API-->>Twilio: 200 OK
```

---

## 5. Dual Role of Redis in CelebrateMate

1. **Fast-Fail AI Response Cache (`getRedisClient()` in `config/redis.js`):**
   - Uses `maxRetriesPerRequest: 1` and `connectTimeout: 2000ms` so HTTP requests never hang if Redis is temporarily down.
   - Keys templates by `ai:wish:v1:<language>:<eventType>:<relationship>:<tone>` with `{{NAME}}` substitution (`EX 86400`), reducing repeated external Gemini calls from `~800-2000ms` to `<5ms` (~30%+ average latency reduction).
   - Tracks `ai:metrics:cache_hits` and `ai:metrics:cache_misses`, inspected via non-blocking `SCAN` in `getAICacheStats()`.

2. **BullMQ Distributed Queue & Scheduler (`redisConnection` with `maxRetriesPerRequest: null`):**
   - **`event-ingest-queue`:** Producer `server.js` (`publishIngestEvent`, `publishIngestEventsBulk`); Consumer `ingestWorker` (concurrency `10`, `5` attempts, exponential backoff starting at `1s`).
   - **`notification-dispatch-queue`:** Producer `ingestWorker` & `recoverPendingEvents()`; Consumer `dispatchWorker` (concurrency `5`, `lockDuration: 60000ms`, `3` attempts, exponential backoff `2s → 4s → 8s`). Uses versioned IDs `wish-${wishId}-v${scheduleVersion}`.
   - **`twilio-reconcile-queue`:** Repeating BullMQ Job Scheduler (`every: 300000ms`), consumed by `reconcileWorker` (concurrency `1`) to pull-reconcile non-terminal Twilio SIDs.

---

## 6. Data Models & State Transitions

### `Wish` (`models/Wish.js`)
- **Fields:** `contactName`, `phoneNumber` (E.164 regex `^\+[1-9]\d{1,14}$`), `email`, `category`, `scheduledDate`, `scheduledTime` (`HH:mm` 24-hour), `generatedMessage`, `language` (default `'English'`), `channels.whatsapp`, `status`, `scheduleVersion`, `claimedJobId`.
- **Indexes:** `{ scheduledDate: 1 }`, `{ status: 1, scheduledDate: 1 }` for fast 500+ event listing and startup recovery.
- **Lifecycle:** `PENDING` → `PROCESSING` → `FIRED` (or `FAILED` after retries exhaust / terminal Twilio failure webhook; manual retry from `HistoryLogs` restores `FIRED` on success).

### `NotificationLog` (`models/NotificationLog.js`)
- **Fields:** `channel` (`WhatsApp`), `recipient`, `phoneNumber`, `message`, `status` (`Pending | Sent | Delivered | Read | Failed`), `twilioSid` (sparse index), `deliveryStatus`, `errorCode`, `errorDetails`, `lastWebhookAt`, `wishId`, `dispatchType`, `metadata`, `timestamp`.
- **Indexes:** `{ status: 1, timestamp: -1 }`, `{ twilioSid: 1 }` (sparse).
- **Webhook Rank Guard (`DELIVERY_STATUS_RANK`):**
  `pending (0)` < `queued/accepted (1)` < `sending (2)` < `sent (3)` < `delivered (4)` < `read (5)` < `failed/undelivered/canceled (6)`.
  Incoming callbacks with a lower rank or identical status are ignored as stale/duplicate.

---

## 7. API Surface (`backend/server.js`)

| Route Group | Endpoints | Purpose |
| :--- | :--- | :--- |
| **Health** | `GET /api/health` | Reports API uptime, `scheduler` mode, live Redis `PING`, `aiCache` stats, `supportedLanguages`, and Twilio/Wappfly config flags. |
| **Wishes** | `GET /api/wishes`, `POST /api/wishes`, `PUT /api/wishes/:id`, `DELETE /api/wishes/:id`, `POST /api/wishes/:id/test-whatsapp` | CRUD + Redis ingest handoff (`/api/contacts` mounted as compatibility alias) and manual WhatsApp test dispatch. |
| **Bulk Import** | `POST /api/import/csv`, `GET /api/import/sample` | Parses uploaded `.csv` in batches of 50, validates E.164 numbers & optional `language`, creates `Wish` docs, and publishes ingest batches via `ingestQueue.addBulk`. |
| **AI & Cards** | `POST /api/ai/generate-wish`, `GET /api/ai/languages`, `GET /api/ai/cache-stats`, `GET /api/card/generate` | Generates personalized wishes in 8 languages via Gemini (`gemini-2.5-flash`) with Redis caching, exposes cache stats, and streams PNG greeting cards via `canvas`. |
| **WhatsApp & Webhooks** | `POST /api/whatsapp/send-test`, `POST /api/whatsapp/status-callback`, `POST /api/whatsapp/sync-statuses` | Manual dispatch, Twilio `2 → 1` callback handler (with optional `X-Twilio-Signature` check), and manual pull sync. |
| **Delivery Logs** | `GET /api/logs`, `DELETE /api/logs`, `POST /api/logs/:id/retry` | Paginated/filtered audit log queries, log clearing, and manual retry for `Failed`/`Pending` records (syncing linked `Wish` status on success). |

---

## 8. Reliability, Edge Cases & Failure Handling

| Scenario | Protection Implemented |
| :--- | :--- |
| **Duplicate Dispatch Across Workers / Retries** | Atomic MongoDB `findOneAndUpdate` claims `PENDING` (or matching `PROCESSING` with `claimedJobId === job.id`) and verifies `scheduleVersion`. |
| **Hung External API > BullMQ Lock** | External calls enforce a `15s` timeout (`withTimeout` / `axios` timeout), strictly below `dispatchWorker` `lockDuration` (`60s`). |
| **Duplicate Messages on Timeout + Fallback** | On timeout errors (`isTimeoutError`), `worker.js` does **not** fall back to Wappfly because Twilio may have already queued the message; fallback runs only on non-timeout errors when `WAPPFLY_API_TOKEN` is configured. |
| **MongoDB Failure After Twilio Accepts** | `twilioSid` is immediately saved in BullMQ `job.updateData()` before MongoDB writes; retries detect `alreadySentSid` and finalize the DB without re-calling Twilio. |
| **Webhook Arrives Before `twilioSid` Saved** | `statusCallback` appends `?logId=<NotificationLog._id>`, allowing `applyTwilioWebhookUpdate` to fall back to `findById(logId)` if `findOne({ twilioSid })` misses. |
| **Rescheduling an Active Job** | `PUT /api/wishes/:id` increments `scheduleVersion`, generating a new `jobId` (`wish-<id>-v<n>`), avoiding BullMQ active-job deduplication drops. |
| **Worker Crash / Redis Restart** | `recoverPendingEvents()` on worker boot re-queues upcoming/recent (`<= 15m` past-due) `PENDING` wishes while skipping stale historical records. |
| **Redis Down During AI Generation** | `aiService.js` uses a fast-fail `ioredis` client (`maxRetriesPerRequest: 1`, `connectTimeout: 2s`) and gracefully falls back to live Gemini API calls. |
| **Timezone / Midnight Offset Drift** | `getScheduledTimestamp()` extracts UTC calendar date parts (`YYYY-MM-DD`) and combines them with `HH:mm` in server local time or `SCHEDULE_TZ_OFFSET_MINUTES`. |

---

## 9. Tech Stack & Runtime Topology

- **Frontend:** React 19, Vite 8, Axios, PapaParse, Lucide Icons (`http://localhost:3000`)
- **Backend API & Worker:** Node.js 22, Express 5, BullMQ 6, `ioredis` 6, Mongoose 9, Twilio SDK 6, `@google/generative-ai`, `canvas`, `multer` (`http://127.0.0.1:5000`)
- **Backing Stores:** MongoDB (`MONGO_URI`) and Redis 7-compatible broker (Memurai Developer / Redis `127.0.0.1:6379`)
