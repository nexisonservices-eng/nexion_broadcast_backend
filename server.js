// server.js - Main backend server
require('dotenv').config();
const express = require('express');
const http = require('http');
const cors = require('cors');
const WebSocket = require('ws');
const jwt = require('jsonwebtoken');

// Database connection
const connectDB = require('./config/database');
const mongoose = require('mongoose');
connectDB();

// Services
const broadcastService = require('./services/broadcastService');
const missedCallAutomationService = require('./services/missedCallAutomationService');
const templateController = require('./controllers/templateController');
const metaAdsService = require('./services/metaAdsService');
const whatsappService = require('./services/whatsappService');
const { upsertConversationSummary } = require('./services/conversationSummaryService');

// Models
const Contact = require('./models/Contact');
const Template = require('./models/Template');
const Conversation = require('./models/Conversation');
const Message = require('./models/Message');
const Broadcast = require('./models/Broadcast');
const Deal = require('./models/Deal');
const CrmAutomationRun = require('./models/CrmAutomationRun');
const MetaAdsTransaction = require('./models/MetaAdsTransaction');
const MetaAdsWallet = require('./models/MetaAdsWallet');
const LeadScoringConfig = require('./models/LeadScoringConfig');
const GoogleCalendarConnection = require('./models/GoogleCalendarConnection');
const Campaign = require('./models/campaign');
const { ContactDocument } = require('./models/ContactDocument');
const WhatsAppConsentLog = require('./models/WhatsAppConsentLog');
const ConsentExportJob = require('./models/ConsentExportJob');
const CsvImportJob = require('./models/CsvImportJob');
const InboundWebhookEvent = require('./models/InboundWebhookEvent');
const NexaAssistGlobalSetting = require('./models/NexaAssistGlobalSetting');

// Middleware / config / helpers
const auth = require('./middleware/auth');
const requireWhatsAppCredentials = require('./middleware/requireWhatsAppCredentials');
const requirePlanFeature = require('./middleware/planGuard');
const whatsappConfig = require('./config/whatsapp');
const { validateMetaAdsEnv } = require('./config/metaAdsConfig');
const {
  resolveUserIdByPhoneNumberId,
  resolveWhatsAppUserMappingByPhoneNumberId,
  getWhatsAppCredentialsForUser,
  getWhatsAppCredentialsByUserId
} = require('./services/userWhatsAppCredentialsService');
const { getMetaConfigByAppId } = require('./services/userMetaCredentialsService');
const {
  getLeadScoringSettings,
  updateLeadScoringSettings,
  applyReadScoreForMessage,
  applyIncomingMessageScore
} = require('./services/leadScoringService');
const { isDebugLoggingEnabled, validateSecurityEnv, requireJwtSecret } = require('./utils/securityConfig');
const { invalidateInboxConversation } = require('./utils/teamInboxCache');

// Routes
const bulkRoutes = require('./routes/bulk');
const templateRoutes = require('./routes/templates');
const broadcastRoutes = require('./routes/broadcasts');
const conversationRoutes = require('./routes/conversations');
const messageRoutes = require('./routes/messages');
const contactRoutes = require('./routes/contacts');
const publicOptInRoutes = require('./routes/publicOptIn');
const consentLogsRoutes = require('./routes/consentLogs');
const audienceSegmentsRoutes = require('./routes/audienceSegments');
const missedCallRoutes = require('./routes/missedCalls');
const metaLeadRoutes = require('./routes/metaLeadRoutes');
const metaAdsRoutes = require('./routes/metaAds');
const insightsRoutes = require('./routes/insights');
const whatsappWorkflowRoutes = require('./routes/whatsappWorkflows');
const ivrRoutes = require('./routes/ivr');
const crmRoutes = require('./routes/crm');
const googleCalendarRoutes = require('./routes/googleCalendar');
const campaignRoutes = require('./routes/campaignroutes');
const superAdminCustomerTargetingRoutes = require('./routes/superAdminCustomerTargeting');
const usageRoutes = require('./routes/usage');
const internalCleanupRoutes = require('./routes/internalCleanup');
const internalIvrRoutes = require('./routes/internalIvr');
const nexaAssistSettingsRoutes = require('./routes/nexaAssistSettings');
const { registerWhatsAppWebhookRoutes } = require('./routes/whatsappWebhookRoutes');
const { registerLegacyCoreRoutes } = require('./routes/legacyCoreRoutes');
const { createWebSocketHub } = require('./realtime/websocketHub');
const { startAppScheduler } = require('./jobs/appScheduler');

const app = express();
app.set("trust proxy", 1);
const server = http.createServer(app);
const wss = new WebSocket.Server({ server, maxPayload: 256 * 1024 });
const HEARTBEAT_INTERVAL_MS = Number(process.env.WS_HEARTBEAT_INTERVAL_MS || 30000);
const SHUTDOWN_TIMEOUT_MS = Number(process.env.SHUTDOWN_TIMEOUT_MS || 10000);
const ENABLE_LEGACY_CORE_ROUTES =
  String(process.env.ENABLE_LEGACY_CORE_ROUTES || 'false').trim().toLowerCase() === 'true';
const ENABLE_DEBUG_LOGS = isDebugLoggingEnabled();
const securityEnvValidation = validateSecurityEnv();
let heartbeatInterval = null;
let isShuttingDown = false;

if (securityEnvValidation.warnings.length) {
  console.warn('Security configuration warnings:', securityEnvValidation.warnings.join(' '));
}
if (securityEnvValidation.errors.length) {
  console.error('Security configuration errors:', securityEnvValidation.errors.join(' '));
  process.exit(1);
}

const sendHealthResponse = (req, res) => {
  res.status(200).json({ status: 'ok' });
};

app.get('/', sendHealthResponse);
app.get('/health', sendHealthResponse);

// Middleware
const toTrimmed = (value) => String(value || '').trim();

const normalizeOriginValue = (value) => {
  const raw = toTrimmed(value);
  if (!raw) return '';
  try {
    return new URL(raw).origin;
  } catch {
    return '';
  }
};

const isLocalOrigin = (origin) => {
  try {
    const { hostname } = new URL(origin);
    return /^(localhost|127\.0\.0\.1)$/i.test(hostname);
  } catch {
    return false;
  }
};

const isTrustedDomainOrigin = (origin) => {
  try {
    const { hostname } = new URL(origin);
    if (!hostname) return false;
    const normalizedHost = hostname.toLowerCase();
    return (
      normalizedHost === 'technovahub.in' ||
      normalizedHost.endsWith('.technovahub.in') ||
      normalizedHost.endsWith('.vercel.app')
    );
  } catch {
    return false;
  }
};

const allowedOrigins = [
  process.env.FRONTEND_URL,
  'https://www.technovahub.in',
  'https://technovahub.in',
  'https://technovo-automation-afplwwbfj-technovas-projects-37226de2.vercel.app',
  'https://technovo-automation-m9n8fz6sl-technovas-projects-37226de2.vercel.app',
  'https://technovo-automation.vercel.app',
  'https://localhost:5173',
  'https://127.0.0.1:5173',
  'https://localhost:5174',
  'https://127.0.0.1:5174',
  'https://localhost:5175',
  'https://127.0.0.1:5175',
  'http://localhost:5173',
  'http://127.0.0.1:5173',
  'http://127.0.0.1:53918',
  'http://localhost:53918',
  'http://localhost:60932',
  'http://localhost:5174',
  'http://localhost:5175',
  'http://127.0.0.1:5174',
  'http://127.0.0.1:5175'
]
  .map(normalizeOriginValue)
  .filter(Boolean);

const corsOptions = {
  origin: (origin, callback) => {
    if (!origin) return callback(null, true);

    const normalizedRequestOrigin = normalizeOriginValue(origin);
    if (!normalizedRequestOrigin) {
      console.log(`CORS blocked (invalid origin): ${origin}`);
      return callback(new Error(`CORS blocked: ${origin}`));
    }

    if (
      allowedOrigins.includes(normalizedRequestOrigin) ||
      isTrustedDomainOrigin(normalizedRequestOrigin) ||
      isLocalOrigin(normalizedRequestOrigin)
    ) {
      return callback(null, true);
    }
    console.log(`CORS blocked: ${normalizedRequestOrigin}`);
    return callback(new Error(`CORS blocked: ${normalizedRequestOrigin}`));
  },
  credentials: true,
  methods: ['GET', 'POST', 'PUT', 'PATCH', 'DELETE', 'OPTIONS'],
  allowedHeaders: [
    'Content-Type',
    'Authorization',
    'X-Requested-With',
    'ngrok-skip-browser-warning',
    'x-opt-in-public-key',
    'x-request-id'
  ],
  preflightContinue: false,
  optionsSuccessStatus: 204
};

app.use(cors(corsOptions));
app.options('*', cors(corsOptions));

app.use(
  express.json({
    limit: '10mb',
    verify: (req, res, buf) => {
      req.rawBody = buf;
    }
  })
);

app.use(express.urlencoded({ extended: true, limit: '10mb' }));

app.get('/healthz', (req, res) => {
  const dbReady = mongoose.connection.readyState === 1;
  res.status(dbReady ? 200 : 503).json({
    ok: dbReady,
    service: 'whatsapp-backend',
    uptimeSeconds: Math.round(process.uptime()),
    dbReady,
    // WebSocketServer does not expose a client-style `readyState`; the HTTP
    // server being bound and the ws client registry being initialized show
    // that the upgrade endpoint is available.
    websocketReady: Boolean(server.listening && wss?.clients instanceof Set)
  });
});

app.get('/readyz', (req, res) => {
  const dbReady = mongoose.connection.readyState === 1;
  res.status(dbReady ? 200 : 503).json({
    ok: dbReady,
    dbReady
  });
});

// Backward-compatible redirect for older Meta OAuth callback URLs.
app.get('/auth/meta/callback', (req, res) => {
  const query = req.url.includes('?') ? req.url.slice(req.url.indexOf('?')) : '';
  res.redirect(`/api/meta-ads/oauth/callback${query}`);
});

const metaEnvValidation = validateMetaAdsEnv();
if (metaEnvValidation.warnings.length) {
  console.warn('Meta Ads configuration warnings:', metaEnvValidation.warnings.join(' '));
}

// Core API routes
app.use('/api/bulk', bulkRoutes);
app.use('/api/templates', templateRoutes);
app.use('/api/broadcasts', broadcastRoutes);
app.use('/api/agent-activity', require('./routes/agentActivity'));
app.use('/api/conversations', conversationRoutes);
app.use('/api/messages', messageRoutes);
app.use('/api/contacts', contactRoutes);
app.use('/api/public', publicOptInRoutes);
app.use('/api/consent', consentLogsRoutes);
app.use('/api/audience-segments', audienceSegmentsRoutes);
app.use('/api/missedcalls', missedCallRoutes);
app.use('/api/meta-leads', metaLeadRoutes);
app.use('/api/meta-ads', metaAdsRoutes);
app.use('/api/insights', insightsRoutes);
app.use('/api/whatsapp/workflows', whatsappWorkflowRoutes);
app.use('/api/ivr', ivrRoutes);
app.use('/api/crm', crmRoutes);
app.use('/api/google-calendar', googleCalendarRoutes);
app.use('/api/campaigns', campaignRoutes);
app.use('/api/super-admin/customer-targeting', superAdminCustomerTargetingRoutes);
app.use('/api/usage', usageRoutes);
app.use('/internal/cleanup', internalCleanupRoutes);
app.use('/internal/ivr', internalIvrRoutes);
app.use('/api/nexa-assist', nexaAssistSettingsRoutes);

// Compatibility endpoints used by older frontend modules when legacy core routes are disabled.
app.get('/api/version', (req, res) => {
  res.json({
    service: 'whatsapp-backend',
    version: 'bulk_direct_meta_v2',
    timestamp: new Date().toISOString(),
    features: ['campaigns', 'broadcasts', 'meta-ads', 'websocket', 'lead-scoring', 'crm', 'google-calendar']
  });
});

app.get('/api/lead-scoring/settings', auth, async (req, res) => {
  try {
    const token = String(req.headers.authorization || '').startsWith('Bearer ')
      ? String(req.headers.authorization || '').split(' ')[1]
      : '';
    const decoded = token
      ? (() => {
          try {
            return jwt.verify(token, requireJwtSecret('lead scoring settings lookup'));
          } catch {
            return null;
          }
        })()
      : null;
    const resolvedUserId = req.user.id || decoded?.userId || decoded?.id || '';
    const resolvedCompanyId = req.companyId || decoded?.companyId || null;
    const settings = await getLeadScoringSettings({
      userId: resolvedUserId,
      companyId: resolvedCompanyId
    });
    return res.json({
      success: true,
      data: settings
    });
  } catch (error) {
    return res.status(500).json({ success: false, error: error.message });
  }
});

app.put('/api/lead-scoring/settings', auth, async (req, res) => {
  try {
    const token = String(req.headers.authorization || '').startsWith('Bearer ')
      ? String(req.headers.authorization || '').split(' ')[1]
      : '';
    const decoded = token
      ? (() => {
          try {
            return jwt.verify(token, requireJwtSecret('lead scoring settings update'));
          } catch {
            return null;
          }
        })()
      : null;
    const resolvedUserId = req.user.id || decoded?.userId || decoded?.id || '';
    const resolvedCompanyId = req.companyId || decoded?.companyId || null;
    if (!resolvedUserId) {
      return res.status(401).json({
        success: false,
        error: 'Unable to resolve user identity for lead scoring settings update'
      });
    }
    const updated = await updateLeadScoringSettings({
      userId: resolvedUserId,
      companyId: resolvedCompanyId,
      updatedBy: resolvedUserId,
      payload: req.body || {}
    });
    return res.json({
      success: true,
      data: updated
    });
  } catch (error) {
    return res.status(500).json({ success: false, error: error.message });
  }
});

app.put('/api/conversations/:id/read', auth, async (req, res) => {
  try {
    await Message.updateMany(
      {
        conversationId: req.params.id,
        userId: req.user.id,
        companyId: req.companyId,
        sender: 'contact',
        status: 'received'
      },
      { status: 'read' }
    );

    const conversation = await Conversation.findOneAndUpdate(
      { _id: req.params.id, userId: req.user.id, companyId: req.companyId },
      { unreadCount: 0 },
      { new: true }
    ).lean();

    if (!conversation) {
      return res.status(404).json({ success: false, error: 'Conversation not found' });
    }

    await upsertConversationSummary({
      ...conversation,
      unreadCount: 0
    });
    await invalidateInboxConversation({
      companyId: req.companyId || '',
      userId: req.user.id || '',
      conversationId: conversation._id
    });

    return res.json({ success: true, data: conversation });
  } catch (error) {
    return res.status(500).json({ success: false, error: error.message });
  }
});

app.get('/api/analytics', auth, async (req, res) => {
  try {
    const last7Days = new Date();
    last7Days.setDate(last7Days.getDate() - 7);

    const [totalConversations, activeConversations, sentMessages, receivedMessages] = await Promise.all([
      Conversation.countDocuments({ userId: req.user.id, companyId: req.companyId }),
      Conversation.countDocuments({ userId: req.user.id, companyId: req.companyId, status: 'active' }),
      Message.countDocuments({
        userId: req.user.id,
        companyId: req.companyId,
        sender: 'agent',
        timestamp: { $gte: last7Days }
      }),
      Message.countDocuments({
        userId: req.user.id,
        companyId: req.companyId,
        sender: 'contact',
        timestamp: { $gte: last7Days }
      })
    ]);

    return res.json({
      success: true,
      data: {
        totalConversations,
        activeConversations,
        sentMessages,
        receivedMessages
      }
    });
  } catch (error) {
    return res.status(500).json({ success: false, error: error.message });
  }
});

// WebSocket hub
const websocketHub = createWebSocketHub({ wss });
app.locals.broadcast = websocketHub.broadcast;
app.locals.sendToUser = websocketHub.sendToUser;

wss.on('connection', (ws) => {
  ws.isAlive = true;

  ws.on('pong', () => {
    ws.isAlive = true;
  });
});

heartbeatInterval = setInterval(() => {
  wss.clients.forEach((ws) => {
    if (ws.isAlive === false) {
      try {
        ws.terminate();
      } catch (error) {
        console.error('Failed to terminate stale WebSocket client:', error.message);
      }
      return;
    }

    ws.isAlive = false;
    try {
      ws.ping();
    } catch (error) {
      console.error('Failed to ping WebSocket client:', error.message);
    }
  });
}, HEARTBEAT_INTERVAL_MS);
if (typeof heartbeatInterval.unref === 'function') {
  heartbeatInterval.unref();
}

// WhatsApp webhook endpoints
registerWhatsAppWebhookRoutes(app, {
  whatsappConfig,
  ENABLE_DEBUG_LOGS,
  resolveUserIdByPhoneNumberId,
  resolveWhatsAppUserMappingByPhoneNumberId,
  getWhatsAppCredentialsByUserId,
  resolveMetaConfigByAppId: getMetaConfigByAppId,
  getLeadScoringSettings,
  applyIncomingMessageScore,
  applyReadScoreForMessage,
  Contact,
  Conversation,
  Message,
  Broadcast,
  emitRealtimeEvent: websocketHub.emitRealtimeEvent
});

// Legacy app-level API endpoints are opt-in during migration only.
if (ENABLE_LEGACY_CORE_ROUTES) {
  registerLegacyCoreRoutes(app, {
    auth,
    requirePlanFeature,
    requireWhatsAppCredentials,
    whatsappService,
    getLeadScoringSettings,
    updateLeadScoringSettings,
    Contact,
    Conversation,
    Message,
    Broadcast,
    broadcastService,
    getWhatsAppCredentialsForUser,
    mongoose,
    ENABLE_DEBUG_LOGS,
    emitRealtimeEvent: websocketHub.emitRealtimeEvent
  });
}

const PORT = process.env.PORT || 3001;
const shutdown = async (signal, error) => {
  if (isShuttingDown) return;
  isShuttingDown = true;

  if (error) {
    console.error(`Shutdown triggered by ${signal}:`, error);
  } else {
    console.log(`Shutdown triggered by ${signal}`);
  }

  if (heartbeatInterval) {
    clearInterval(heartbeatInterval);
    heartbeatInterval = null;
  }

  try {
    wss.clients.forEach((ws) => {
      try {
        ws.close(1001, 'Server shutting down');
      } catch (closeError) {
        console.error('Failed to close WebSocket client:', closeError.message);
      }
    });
    wss.close();
  } catch (closeError) {
    console.error('Failed to close WebSocket server:', closeError.message);
  }

  const exitTimer = setTimeout(() => {
    console.error('Forced shutdown after timeout.');
    process.exit(1);
  }, SHUTDOWN_TIMEOUT_MS);
  if (typeof exitTimer.unref === 'function') {
    exitTimer.unref();
  }

  try {
    await new Promise((resolve) => {
      server.close(() => resolve());
    });
  } catch (closeError) {
    console.error('Failed to close HTTP server cleanly:', closeError.message);
  }

  try {
    if (mongoose.connection.readyState !== 0) {
      await mongoose.connection.close(false);
    }
  } catch (dbError) {
    console.error('Failed to close MongoDB connection cleanly:', dbError.message);
  }

  clearTimeout(exitTimer);
  process.exit(error ? 1 : 0);
};

server.on('error', (error) => {
  console.error('HTTP server error:', error);
  if (error?.code === 'EADDRINUSE') {
    console.error(`Port ${PORT} is already in use. Stop the duplicate process before restarting the backend.`);
  }
});

process.on('unhandledRejection', (reason) => {
  console.error('Unhandled promise rejection:', reason);
});

process.on('uncaughtException', (error) => {
  console.error('Uncaught exception:', error);
  void shutdown('uncaughtException', error);
});

process.on('SIGTERM', () => {
  void shutdown('SIGTERM');
});

process.on('SIGINT', () => {
  void shutdown('SIGINT');
});

server.listen(PORT, async () => {
  console.log(`Server running on port ${PORT}`);
  console.log('WebSocket server ready');
  console.log(`Frontend URL: ${process.env.FRONTEND_URL || 'http://localhost:5173'}`);
  console.log(`Campaign Management API: http://localhost:${PORT}/api/campaigns`);
  console.log(`Legacy Core Routes: ${ENABLE_LEGACY_CORE_ROUTES ? 'enabled' : 'disabled'}`);

  try {
    await Promise.all([
      Broadcast.createIndexes(),
      Contact.syncIndexes(),
      Template.syncIndexes(),
      Conversation.syncIndexes(),
      Message.syncIndexes(),
      Deal.syncIndexes(),
      CrmAutomationRun.syncIndexes(),
      MetaAdsWallet.syncIndexes(),
      MetaAdsTransaction.syncIndexes(),
      LeadScoringConfig.syncIndexes(),
      GoogleCalendarConnection.syncIndexes(),
      Campaign.syncIndexes(),
      ContactDocument.syncIndexes(),
      WhatsAppConsentLog.syncIndexes(),
      ConsentExportJob.syncIndexes(),
      CsvImportJob.syncIndexes(),
      InboundWebhookEvent.syncIndexes(),
      NexaAssistGlobalSetting.syncIndexes()
    ]);
    console.log('MongoDB indexes checked for all configured models.');
  } catch (indexError) {
    console.error('Failed to sync MongoDB indexes:', indexError.message);
  }

  startAppScheduler({
    app,
    mongoose,
    broadcastService,
    missedCallAutomationService,
    templateController,
    metaAdsService
  });

  console.log('Skipping global template sync on startup: credentials are user-scoped and fetched per request.');
});
