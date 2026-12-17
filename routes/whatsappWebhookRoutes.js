const crypto = require('crypto');
const {
  resolveInboxStorageUsername,
  downloadAndStoreIncomingWhatsAppMedia
} = require('../services/inboxMediaService');
const {
  applyContactOptIn,
  applyContactOptOut,
  detectWhatsAppOptOutKeyword
} = require('../services/whatsappOutreach/policy');
const {
  buildPhoneCandidates,
  normalizePhoneDigits
} = require('../services/whatsappOutreach/conversationResolver');
const {
  buildConversationPhoneLookupFilter,
} = require('../utils/conversationIdentity');
const {
  buildConversationAssignmentPatch,
  collectConversationParticipantUserIds
} = require('../utils/conversationAssignment');
const {
  buildContactPhoneLookupFilter,
  buildContactIdentityScopeFilter,
  mergeFilters
} = require('../utils/contactIdentity');
const { logConsentEvent } = require('../services/whatsappConsentLogService');
const broadcastService = require('../services/broadcastService');
const { resolveMetaConfigFromHierarchy } = require('../services/metaAuthService');
const { invalidateInboxConversation } = require('../utils/teamInboxCache');
const {
  syncConversationSummaryFromConversation,
  upsertConversationSummaries
} = require('../services/conversationSummaryService');
const ConversationSummary = require('../models/ConversationSummary');
const {
  resolveRelatedConversationIds
} = require('../utils/conversationThreadLookup');
const {
  recordConversationInboundUnread
} = require('../utils/conversationReadStateCache');
const {
  forwardIvrNotificationStatus
} = require('../services/ivrNotificationStatusBridge');
const BroadcastDispatch = require('../models/BroadcastDispatch');
const {
  claimInboundMessage,
  markProcessed,
  markFailed
} = require('../services/inboundWebhookIdempotencyService');
const conversationAutomationStateService = require('../services/conversationAutomationStateService');
const conversationAutomationLeaseService = require('../services/conversationAutomationLeaseService');
const nexaAssistGlobalSettingsService = require('../services/nexaAssistGlobalSettingsService');
const { createNexaAssistKnowledgeAdapter } = require('../services/nexaAssistKnowledgeAdapter');
const { createAutomationExecutionService } = require('../services/nexaAssistAutomationExecutionService');
const whatsappService = require('../services/whatsappService');
const NEXA_ASSIST_TYPING_REFRESH_MS = 18_000;
const NEXA_ASSIST_TYPING_CLEANUP_TIMEOUT_MS = 250;
const isWhatsAppStatusDebugEnabled = () =>
  String(process.env.WHATSAPP_STATUS_DEBUG || '').trim().toLowerCase() === 'true';

const META_SIGNATURE_PREFIX = 'sha256=';

const safeAutomationErrorMetadata = (error) => ({
  errorName: String(error?.name || 'Error').slice(0, 80),
  ...(String(error?.code || '').trim()
    ? { errorCode: String(error.code).replace(/[^a-zA-Z0-9_.:-]/g, '').slice(0, 120) }
    : {})
});

const logNexaAssistAutomationError = ({ stage, error, inboundMessageId, companyId }) => {
  console.error('[NexaAssist] automation stage failed', {
    stage,
    inboundMessageId: String(inboundMessageId || ''),
    companyId: String(companyId || ''),
    ...safeAutomationErrorMetadata(error)
  });
};

const verifyMetaSignature = (req, secret) => {
  const signature = req?.headers?.['x-hub-signature-256'];
  const rawBody = req?.rawBody;
  const normalizedSecret = String(secret || '').trim();
  if (
    typeof signature !== 'string' ||
    !signature.startsWith(META_SIGNATURE_PREFIX) ||
    !normalizedSecret ||
    !Buffer.isBuffer(rawBody)
  ) {
    return false;
  }

  const suppliedDigest = signature.slice(META_SIGNATURE_PREFIX.length);
  if (!/^[a-f0-9]{64}$/i.test(suppliedDigest)) return false;

  const expectedDigest = crypto
    .createHmac('sha256', normalizedSecret)
    .update(rawBody)
    .digest();
  const actualDigest = Buffer.from(suppliedDigest, 'hex');
  return actualDigest.length === expectedDigest.length &&
    crypto.timingSafeEqual(actualDigest, expectedDigest);
};

const maskStatusRecipient = (value) => {
  const digits = String(value || '').replace(/\D/g, '');
  return digits ? `***${digits.slice(-4)}` : null;
};

const truncateMediaDebugValue = (value, max = 120) => {
  const raw = String(value || '').trim();
  if (!raw) return '';
  return raw.length > max ? `${raw.slice(0, max - 3)}...` : raw;
};

const emitMediaDebugLog = ({
  stage,
  level = 'info',
  requestId,
  userId,
  companyId,
  from,
  messageId,
  mediaType,
  mediaId,
  mimeType,
  fileName,
  storedAttachment,
  error,
  message,
  extra = {}
} = {}) => {
  const payload = {
    ts: new Date().toISOString(),
    event: 'media_pipeline',
    stage: truncateMediaDebugValue(stage || 'unknown', 80),
    requestId: truncateMediaDebugValue(requestId || '', 80) || null,
    message: truncateMediaDebugValue(message || '', 240) || null,
    userId: truncateMediaDebugValue(userId || '', 40) || null,
    companyId: truncateMediaDebugValue(companyId || '', 40) || null,
    from: truncateMediaDebugValue(from || '', 40) || null,
    messageId: truncateMediaDebugValue(messageId || '', 80) || null,
    mediaType: truncateMediaDebugValue(mediaType || '', 32) || null,
    mediaId: truncateMediaDebugValue(mediaId || '', 80) || null,
    mimeType: truncateMediaDebugValue(mimeType || '', 80) || null,
    fileName: truncateMediaDebugValue(fileName || '', 120) || null,
    storedAttachment: storedAttachment
      ? {
          publicId: truncateMediaDebugValue(storedAttachment?.publicId || '', 180),
          resourceType: truncateMediaDebugValue(storedAttachment?.resourceType || '', 24),
          fileCategory: truncateMediaDebugValue(storedAttachment?.fileCategory || '', 24),
          bytes: Number(storedAttachment?.bytes || 0) || 0
        }
      : null,
    error: error
      ? {
          message: truncateMediaDebugValue(
            error?.message || error?.response?.data?.error?.message || '',
            240
          ),
          status: Number(error?.status || error?.response?.status || 0) || null,
          code: truncateMediaDebugValue(error?.code || error?.response?.data?.error?.code || '', 48),
          upstreamMessage: truncateMediaDebugValue(
            error?.response?.data?.error?.message ||
              error?.response?.data?.error?.error_user_msg ||
              error?.response?.data?.message ||
              '',
            240
          )
        }
      : null,
    ...extra
  };

  const serialized = JSON.stringify(payload);
  if (level === 'error') {
    console.error(`[MEDIA_PIPELINE] ${serialized}`);
    return payload;
  }
  if (level === 'warn') {
    console.warn(`[MEDIA_PIPELINE] ${serialized}`);
    return payload;
  }
  console.info(`[MEDIA_PIPELINE] ${serialized}`);
  return payload;
};

const resolveBroadcastIdForStatusMessage = async (message = null) => {
  const directBroadcastId = String(message?.broadcastId || '').trim();
  if (directBroadcastId) {
    return directBroadcastId;
  }

  const broadcastDispatchKey = String(message?.broadcastDispatchKey || '').trim();
  const whatsappMessageId = String(message?.whatsappMessageId || '').trim();

  if (!broadcastDispatchKey && !whatsappMessageId) {
    return '';
  }

  const dispatchQuery = [];
  if (broadcastDispatchKey) {
    dispatchQuery.push({ broadcastDispatchKey });
  }
  if (whatsappMessageId) {
    dispatchQuery.push({ whatsappMessageId });
  }
  if (String(message?._id || '').trim()) {
    dispatchQuery.push({ messageId: message._id });
  }

  const dispatch = await BroadcastDispatch.findOne({
    $or: dispatchQuery,
  })
    .select('broadcastId')
    .lean();

  return String(dispatch?.broadcastId || '').trim();
};

const normalizeStatusTimestamp = (value = null) => {
  const parsed = Number(value || 0);
  if (Number.isFinite(parsed) && parsed > 0) {
    return new Date(parsed * 1000);
  }
  return new Date();
};

const chooseMonotonicStatus = (currentStatus = '', nextStatus = '') => {
  const current = String(currentStatus || '').trim().toLowerCase();
  const next = String(nextStatus || '').trim().toLowerCase();

  if (!next) return current;
  if (!current) return next;
  if (current === next) return current;
  if (current === 'read' || current === 'failed') return current;
  if (next === 'read') return 'read';
  if (next === 'delivered') {
    if (current === 'sent' || current === 'pending' || current === 'sending') {
      return 'delivered';
    }
    return current;
  }
  if (next === 'failed') {
    return current === 'read' || current === 'delivered' ? current : 'failed';
  }
  if (next === 'sent') {
    return current || 'sent';
  }
  return next;
};

const registerWhatsAppWebhookRoutes = (app, deps) => {
  const {
    whatsappConfig,
    ENABLE_DEBUG_LOGS,
    resolveUserIdByPhoneNumberId,
    resolveWhatsAppUserMappingByPhoneNumberId,
    getWhatsAppCredentialsByUserId,
    getLeadScoringSettings,
    applyIncomingMessageScore,
    applyReadScoreForMessage,
    Contact,
    Conversation,
    Message,
    Broadcast,
    emitRealtimeEvent,
    automationStateService = conversationAutomationStateService,
    automationLeaseService = conversationAutomationLeaseService,
    globalAutomationSettingsService = nexaAssistGlobalSettingsService,
    knowledgeAdapter = createNexaAssistKnowledgeAdapter(),
    automationExecutor = createAutomationExecutionService({ LeaseService: automationLeaseService }),
    nativeTypingService = whatsappService,
    nativeTypingRefreshMs = NEXA_ASSIST_TYPING_REFRESH_MS
  } = deps;
  const resolveMetaConfig = deps.resolveMetaConfigFromHierarchy || resolveMetaConfigFromHierarchy;
  const resolveMetaConfigByAppId = deps.resolveMetaConfigByAppId || (async () => null);
  const processWebhookPayloadOverride = typeof deps.processWebhookPayload === 'function'
    ? deps.processWebhookPayload
    : null;

  const prepareAutomationDecision = async ({ conversation, normalizedType, text, messageId, companyId, userId, phoneNumberId, credentials, contact, publishRealtimeEvent, nexAssistAuthContext }) => {
    const base = {
      conversationId: String(conversation?._id || ''),
      companyId: String(companyId || ''),
      inboundMessageId: String(messageId || ''),
      automationGeneration: null,
      leaseToken: null,
      eligible: false,
      retrievalStatus: 'skipped',
      answerCandidate: null,
      evidence: [],
      confidence: 'none',
      safeFallbackReason: null
    };
    if (String(normalizedType || '').toLowerCase() !== 'text' || !String(text || '').trim()) {
      return { ...base, safeFallbackReason: 'unsupported_or_empty_inbound_message' };
    }
    if (
      nexAssistAuthContext?.trusted !== true ||
      String(nexAssistAuthContext.userId || '') !== String(userId || '') ||
      String(nexAssistAuthContext.phoneNumberId || '') !== String(phoneNumberId || '')
    ) {
      return { ...base, safeFallbackReason: 'webhook_authentication_context_untrusted' };
    }

    let state;
    try {
      state = await automationStateService.getAutomationState({
        conversationId: conversation._id,
        companyId
      });
    } catch (_error) {
      return { ...base, safeFallbackReason: 'automation_state_unavailable' };
    }
    if (!state) return { ...base, safeFallbackReason: 'conversation_not_found_for_company' };
    if (state.automationStatus !== 'active') {
      return { ...base, automationGeneration: state.automationGeneration, safeFallbackReason: `automation_${state.automationStatus || 'disabled'}` };
    }

    let globallyEnabled = false;
    try {
      globallyEnabled = await globalAutomationSettingsService.isGlobalAutoMessageEnabled({ companyId });
    } catch (_error) {
      globallyEnabled = false;
    }
    if (!globallyEnabled) {
      return { ...base, automationGeneration: state.automationGeneration, safeFallbackReason: 'company_automatic_replies_disabled' };
    }

    let lease;
    try {
      lease = await automationLeaseService.acquireAutomationLease({
        conversationId: conversation._id,
        companyId,
        automationGeneration: state.automationGeneration
      });
    } catch (_error) {
      return { ...base, automationGeneration: state.automationGeneration, safeFallbackReason: 'automation_lease_unavailable' };
    }
    if (!lease) return { ...base, automationGeneration: state.automationGeneration, safeFallbackReason: 'automation_lease_unavailable' };

    const result = {
      ...base,
      automationGeneration: lease.automationGeneration,
      leaseToken: lease.leaseToken,
      eligible: true,
      retrievalStatus: 'pending'
    };
    let typingStarted = false;
    let typingTerminalStatus = 'failed';
    let nativeTypingTimer = null;
    let nativeTypingStopped = false;
    let nativeTypingInFlight = null;
    let nativeTypingAbortController = null;
    const sendNativeTyping = async () => {
      if (nativeTypingStopped || nativeTypingInFlight) return;
      const abortController = new AbortController();
      nativeTypingAbortController = abortController;
      const request = (async () => {
        try {
          const outcome = await nativeTypingService.sendTypingIndicator(messageId, credentials, {
            signal: abortController.signal
          });
          if (!outcome?.success && !(nativeTypingStopped && outcome?.cancelled)) {
            console.warn('[NexaAssist] WhatsApp typing indicator unavailable', {
              companyId: String(companyId || ''),
              inboundMessageId: String(messageId || ''),
              errorCode: String(outcome?.errorCode || 'WHATSAPP_TYPING_REQUEST_FAILED')
            });
          }
        } catch (error) {
          if (nativeTypingStopped && (error?.code === 'ERR_CANCELED' || error?.name === 'AbortError' || error?.name === 'CanceledError')) {
            return;
          }
          console.warn('[NexaAssist] WhatsApp typing indicator unavailable', {
            companyId: String(companyId || ''),
            inboundMessageId: String(messageId || ''),
            errorName: String(error?.name || 'Error').slice(0, 80)
          });
        } finally {
          if (nativeTypingInFlight === request) nativeTypingInFlight = null;
          if (nativeTypingAbortController === abortController) nativeTypingAbortController = null;
        }
      })();
      nativeTypingInFlight = request;
      await request;
    };
    const startNativeTyping = () => {
      void sendNativeTyping();
      nativeTypingTimer = setInterval(() => {
        void sendNativeTyping();
      }, nativeTypingRefreshMs);
      if (typeof nativeTypingTimer.unref === 'function') nativeTypingTimer.unref();
    };
    const stopNativeTyping = async () => {
      nativeTypingStopped = true;
      if (nativeTypingTimer) {
        clearInterval(nativeTypingTimer);
        nativeTypingTimer = null;
      }
      if (nativeTypingAbortController) nativeTypingAbortController.abort();
      const inFlight = nativeTypingInFlight;
      if (!inFlight) return;
      await Promise.race([
        inFlight,
        new Promise(resolve => setTimeout(resolve, NEXA_ASSIST_TYPING_CLEANUP_TIMEOUT_MS))
      ]);
    };
    const publishNexaAssistTyping = async ({ isTyping, status }) => {
      if (typeof publishRealtimeEvent !== 'function') return;
      const conversationId = String(conversation?._id || '');
      const inboundMessageId = String(messageId || '');
      const eventId = `nexa-assist:${conversationId}:${inboundMessageId}:${isTyping ? 'started' : status}`;
      try {
        await publishRealtimeEvent({
          type: 'nexa_assist_typing',
          source: 'nexa_assist',
          userId: 'nexa-assist',
          displayName: 'Nexa Assist',
          companyId: String(companyId || ''),
          conversationId,
          inboundMessageId,
          automationGeneration: lease.automationGeneration,
          eventId,
          isTyping,
          status,
          updatedAt: new Date().toISOString()
        });
      } catch (error) {
        // Realtime presentation must never change automation delivery behavior.
        logNexaAssistAutomationError({
          stage: 'finalization',
          error,
          inboundMessageId: messageId,
          companyId
        });
      }
    };
    let stage = 'lease';
    let retrievalFailed = false;
    let grounded = false;
    try {
      const validBeforeRetrieval = await automationLeaseService.validateAutomationLease({
        conversationId: conversation._id,
        companyId,
        automationGeneration: lease.automationGeneration,
        leaseToken: lease.leaseToken
      });
      if (!validBeforeRetrieval) return { ...result, eligible: false, retrievalStatus: 'skipped', safeFallbackReason: 'stale_automation_lease' };

      typingStarted = true;
      await publishNexaAssistTyping({ isTyping: true, status: 'started' });
      startNativeTyping();

      let retrieved;
      let fallbackReason = '';
      try {
        stage = 'retrieval';
        retrieved = await knowledgeAdapter.retrieve({
          companyId,
          userId,
          phoneNumberId,
          question: text
        });
      } catch (retrievalError) {
        retrievalFailed = true;
        fallbackReason = 'knowledge_service_unavailable';
        logNexaAssistAutomationError({
          stage: 'retrieval',
          error: retrievalError,
          inboundMessageId: messageId,
          companyId
        });
        console.warn('[NexaAssist] Knowledge retrieval failed; using customer fallback', {
          companyId: String(companyId || ''),
          conversationId: String(conversation?._id || ''),
          inboundMessageId: String(messageId || ''),
          reason: fallbackReason
        });
      }
      stage = 'lease';
      const validAfterRetrieval = await automationLeaseService.validateAutomationLease({
        conversationId: conversation._id,
        companyId,
        automationGeneration: lease.automationGeneration,
        leaseToken: lease.leaseToken
      });
      if (!validAfterRetrieval) {
        typingTerminalStatus = 'cancelled';
        return { ...result, eligible: false, retrievalStatus: 'skipped', safeFallbackReason: 'automation_generation_changed' };
      }

      stage = 'retrieval';
      const evidence = Array.isArray(retrieved?.evidence) ? retrieved.evidence : [];
      const answer = String(retrieved?.answer || '').trim();
      grounded = String(retrieved?.status || '').toLowerCase() === 'answered' && answer && evidence.length > 0;
      if (!grounded && !fallbackReason) {
        fallbackReason = String(retrieved?.reason || 'insufficient_grounded_knowledge').trim() || 'insufficient_grounded_knowledge';
        console.info('[NexaAssist] Grounded answer unavailable; using customer fallback', {
          companyId: String(companyId || ''),
          conversationId: String(conversation?._id || ''),
          inboundMessageId: String(messageId || ''),
          reason: fallbackReason
        });
      }
      let execution = null;
      if (automationExecutor && (grounded || fallbackReason)) {
        stage = 'executor';
        execution = await automationExecutor.execute({
          companyId,
          userId,
          phoneNumberId,
          credentials,
          conversation,
          contact,
          to: contact?.phone || contact?.phoneDigits || conversation?.contactPhone,
          inboundMessageId: messageId,
          automationGeneration: lease.automationGeneration,
          leaseToken: lease.leaseToken,
          answer: grounded ? answer : '',
          evidence: grounded ? evidence : [],
          confidence: grounded ? retrieved.confidence : 'none',
          useFallback: !grounded,
          fallbackReason: grounded ? '' : fallbackReason,
          publishRealtimeEvent
        });
        if (
          grounded &&
          String(execution?.status || '').toLowerCase() === 'skipped' &&
          String(execution?.reason || '').trim() === 'grounded_answer_required'
        ) {
          fallbackReason = 'generated_answer_validation_failed';
          console.info('[NexaAssist] Generated answer validation failed; using customer fallback', {
            companyId: String(companyId || ''),
            conversationId: String(conversation?._id || ''),
            inboundMessageId: String(messageId || ''),
            reason: fallbackReason
          });
          execution = await automationExecutor.execute({
            companyId,
            userId,
            phoneNumberId,
            credentials,
            conversation,
            contact,
            to: contact?.phone || contact?.phoneDigits || conversation?.contactPhone,
            inboundMessageId: messageId,
            automationGeneration: lease.automationGeneration,
            leaseToken: lease.leaseToken,
            answer: '',
            evidence: [],
            confidence: 'none',
            useFallback: true,
            fallbackReason,
            publishRealtimeEvent
          });
        }
      }
      stage = 'finalization';
      const executionStatus = String(execution?.status || '').toLowerCase();
      typingTerminalStatus = ['failed', 'ambiguous'].includes(executionStatus)
        ? 'failed'
        : executionStatus === 'skipped' ? 'cancelled' : 'completed';
      return {
        ...result,
        retrievalStatus: grounded ? 'answered' : retrievalFailed ? 'unavailable' : 'no_answer',
        answerCandidate: grounded ? answer : null,
        evidence: grounded ? evidence : [],
        confidence: grounded ? retrieved.confidence || 'low' : 'none',
        safeFallbackReason: grounded ? null : fallbackReason,
        fallbackUsed: !grounded && Boolean(fallbackReason),
        execution
      };
    } catch (error) {
      typingTerminalStatus = 'failed';
      logNexaAssistAutomationError({
        stage,
        error,
        inboundMessageId: messageId,
        companyId
      });
      if (stage === 'executor') {
        return {
          ...result,
          eligible: false,
          retrievalStatus: retrievalFailed ? 'unavailable' : grounded ? 'answered' : 'no_answer',
          safeFallbackReason: 'executor_exception',
          execution: { status: 'failed', reason: 'executor_exception' }
        };
      }
      if (stage === 'finalization') {
        return {
          ...result,
          eligible: false,
          retrievalStatus: retrievalFailed ? 'unavailable' : grounded ? 'answered' : 'no_answer',
          safeFallbackReason: 'finalization_exception',
          execution: { status: 'failed', reason: 'finalization_exception' }
        };
      }
      return {
        ...result,
        eligible: false,
        retrievalStatus: stage === 'retrieval' ? 'unavailable' : 'skipped',
        safeFallbackReason: stage === 'retrieval' ? 'knowledge_service_unavailable' : 'automation_lease_unavailable'
      };
    } finally {
      await stopNativeTyping();
      if (typingStarted) {
        await publishNexaAssistTyping({ isTyping: false, status: typingTerminalStatus });
      }
      try {
        await automationLeaseService.releaseAutomationLease({
          conversationId: conversation._id,
          companyId,
          automationGeneration: lease.automationGeneration,
          leaseToken: lease.leaseToken
        });
      } catch (releaseError) {
        logNexaAssistAutomationError({
          stage: 'lease',
          error: releaseError,
          inboundMessageId: messageId,
          companyId
        });
      }
    }
  };

  const handleWebhookVerification = (req, res) => {
    const mode = req.query['hub.mode'];
    const token = req.query['hub.verify_token'];
    const challenge = req.query['hub.challenge'];

    console.log('Webhook verification request:', {
      mode,
      hasToken: Boolean(token),
      challengeLength: String(challenge || '').length
    });

    if (mode === 'subscribe' && token === whatsappConfig.WEBHOOK_VERIFY_TOKEN) {
      console.log('Webhook verified successfully');
      res.status(200).send(challenge);
    } else {
      console.log('Webhook verification failed');
      res.sendStatus(403);
    }
  };

  app.get('/webhook', handleWebhookVerification);
  app.get('/webhooks/whatsapp', handleWebhookVerification);

  const getWebhookPhoneNumberIds = (body) => {
    const ids = [];
    for (const entry of Array.isArray(body?.entry) ? body.entry : []) {
      for (const change of Array.isArray(entry?.changes) ? entry.changes : []) {
        const value = change?.value || {};
        const hasSupportedPayload = Array.isArray(value.messages) || Array.isArray(value.statuses);
        const hasPhoneNumberId = Object.prototype.hasOwnProperty.call(value?.metadata || {}, 'phone_number_id');
        if (!hasPhoneNumberId) {
          if (hasSupportedPayload) return { ids: [], invalid: true };
          continue;
        }
        const phoneNumberId = String(value?.metadata?.phone_number_id || '').trim();
        if (!phoneNumberId) return { ids: [], invalid: true };
        ids.push(phoneNumberId);
      }
    }
    return { ids: [...new Set(ids)], invalid: false };
  };

  const validateClientWebhookPayload = async (req, metaAppId) => {
    const normalizedAppId = String(metaAppId || '').trim();
    if (!normalizedAppId) return { ok: false, reason: 'missing_meta_app_id' };
    const metaConfig = await resolveMetaConfigByAppId(normalizedAppId);
    const storedAppId = String(metaConfig?.metaAppId || '').trim();
    const secret = String(metaConfig?.appSecret || '').trim();
    const trustedPhoneNumberId = String(metaConfig?.phoneNumberId || '').trim();
    if (!metaConfig?.userId || storedAppId !== normalizedAppId || !secret || !trustedPhoneNumberId) {
      return { ok: false, reason: 'client_credentials_unavailable' };
    }

    const phoneIds = getWebhookPhoneNumberIds(req.body);
    if (phoneIds.invalid || !phoneIds.ids.length || phoneIds.ids.some((id) => id !== trustedPhoneNumberId)) {
      return { ok: false, reason: 'phone_number_client_mismatch' };
    }
    if (typeof resolveWhatsAppUserMappingByPhoneNumberId === 'function') {
      const mapping = await resolveWhatsAppUserMappingByPhoneNumberId(trustedPhoneNumberId, { forceRefresh: true });
      if (!mapping?.userId || Number(mapping.duplicateCount || 0) !== 1 || String(mapping.userId) !== String(metaConfig.userId)) {
        return { ok: false, reason: 'ambiguous_phone_number_mapping' };
      }
    }
    if (!verifyMetaSignature(req, secret)) return { ok: false, reason: 'invalid_signature' };
    return {
      ok: true,
      source: 'client_meta_app',
      metaConfig,
      nexAssistAuthContext: {
        trusted: true,
        source: 'client_meta_app',
        userId: String(metaConfig.userId),
        phoneNumberId: trustedPhoneNumberId,
        metaAppId: normalizedAppId
      }
    };
  };

  const handleClientWebhookVerification = async (req, res) => {
    const metaAppId = String(req.params.metaAppId || '').trim();
    try {
      const metaConfig = await resolveMetaConfigByAppId(metaAppId);
      if (!metaConfig?.userId || String(metaConfig.metaAppId || '').trim() !== metaAppId || !String(metaConfig.appSecret || '').trim()) {
        return res.sendStatus(403);
      }
      return handleWebhookVerification(req, res);
    } catch (_error) {
      return res.sendStatus(403);
    }
  };

  app.get('/webhooks/whatsapp/:metaAppId', handleClientWebhookVerification);

  app.post('/webhooks/whatsapp/:metaAppId', async (req, res) => {
    const metaAppId = String(req.params.metaAppId || '').trim();
    logWebhookArrival(req, `/webhooks/whatsapp/${metaAppId || ':metaAppId'}`);
    try {
      const validation = await validateClientWebhookPayload(req, metaAppId);
      if (!validation.ok) {
        console.warn('[WhatsAppWebhook] Client route rejected', {
          reason: validation.reason,
          signaturePresent: Boolean(req.headers?.['x-hub-signature-256']),
          rawBodyAvailable: Boolean(req.rawBody)
        });
        return res.sendStatus(401);
      }

      res.sendStatus(200);
      dispatchWebhookPayload(req.body, validation.nexAssistAuthContext).catch((error) => {
        console.error('Webhook error (async):', error);
      });
      return undefined;
    } catch (error) {
      console.warn('[WhatsAppWebhook] Client route credential validation failed', {
        reason: error?.message || 'credential lookup failed'
      });
      return res.sendStatus(401);
    }
  });

  const resolveWebhookAppSecret = async (req) => {
    const fallbackSecret = process.env.WHATSAPP_APP_SECRET || process.env.META_APP_SECRET || '';
    const entries = Array.isArray(req.body?.entry) ? req.body.entry : [];

    for (const entry of entries) {
      for (const change of Array.isArray(entry?.changes) ? entry.changes : []) {
        const phoneNumberId = String(change?.value?.metadata?.phone_number_id || '').trim();
        if (!phoneNumberId) continue;

        try {
          const userId = await resolveUserIdByPhoneNumberId(phoneNumberId);
          if (!userId) continue;
          const metaConfig = await resolveMetaConfig({ userId });
          const appSecret = String(metaConfig?.appSecret || '').trim();
          if (appSecret) {
            let trustedForNexaAssist = true;
            if (typeof resolveWhatsAppUserMappingByPhoneNumberId === 'function') {
              const mapping = await resolveWhatsAppUserMappingByPhoneNumberId(phoneNumberId, { forceRefresh: true });
              trustedForNexaAssist = Boolean(
                mapping?.userId &&
                Number(mapping.duplicateCount || 0) === 1 &&
                String(mapping.userId) === String(userId)
              );
            }
            return {
              secret: appSecret,
              source: 'super_admin',
              nexAssistAuthContext: {
                trusted: trustedForNexaAssist,
                source: 'super_admin',
                userId: String(userId),
                phoneNumberId
              }
            };
          }
        } catch (error) {
          console.warn('[WhatsAppWebhook] Could not load Meta App Secret from Super Admin', {
            phoneNumberId,
            error: error?.message || 'Credential lookup failed'
          });
        }
      }
    }

    return {
      secret: String(fallbackSecret).trim(),
      source: fallbackSecret ? 'backend_environment' : 'missing',
      nexAssistAuthContext: {
        trusted: false,
        source: fallbackSecret ? 'backend_environment' : 'missing'
      }
    };
  };

  const toTitleCase = (value = '') =>
    String(value || '')
      .trim()
      .replace(/[_-]+/g, ' ')
      .replace(/\b\w/g, (char) => char.toUpperCase());

  const firstNonEmpty = (...values) => {
    for (const value of values) {
      const normalized = String(value || '').trim();
      if (normalized) return normalized;
    }
    return '';
  };

  const resolveConversationChannel = ({ broadcast = null } = {}) => {
    if (broadcast?._id) return 'broadcast_reply';
    return 'whatsapp';
  };

  const normalizeKeywordText = (value = '') =>
    String(value || '')
      .trim()
      .toLowerCase()
      .replace(/\s+/g, ' ');

  const getExactKeywordMatches = ({ text = '', keywordRules = [] }) => {
    const normalizedText = normalizeKeywordText(text);
    if (!normalizedText) return [];

    return (Array.isArray(keywordRules) ? keywordRules : []).filter((rule) => {
      const keyword = normalizeKeywordText(rule?.keyword || '');
      return Boolean(keyword) && keyword === normalizedText;
    });
  };

  const applyKeywordOptInToContact = async ({
    contact,
    userId,
    companyId,
    messageText,
    whatsappMessageId,
    optInScope,
    matchedKeyword
  }) => {
    if (!contact) return null;

    applyContactOptIn(contact, { source: 'keyword_reply' });
    contact.whatsappOptInScope = String(optInScope || 'marketing').trim().toLowerCase() || 'marketing';
    contact.whatsappOptInTextSnapshot = String(messageText || '').trim();
    contact.whatsappOptInProofType = 'keyword_reply';
    contact.whatsappOptInProofId = String(whatsappMessageId || '').trim();
    contact.whatsappOptInProofUrl = '';
    contact.whatsappOptInCapturedBy = 'whatsapp_webhook';
    contact.whatsappOptInPageUrl = '';
    contact.whatsappOptInIp = '';
    contact.whatsappOptInUserAgent = '';
    contact.whatsappOptInMetadata = {
      source: 'keyword_reply',
      matchedKeyword: String(matchedKeyword || '').trim()
    };
    await contact.save();

    await logConsentEvent({
      contact,
      action: 'opt_in',
      payload: {
        source: 'keyword_reply',
        scope: contact.whatsappOptInScope,
        consentText: contact.whatsappOptInTextSnapshot,
        proofType: contact.whatsappOptInProofType,
        proofId: contact.whatsappOptInProofId,
        capturedBy: contact.whatsappOptInCapturedBy,
        metadata: contact.whatsappOptInMetadata
      }
    });

    return contact;
  };

  const summarizeNfmReply = (responseJson) => {
    if (!responseJson) return '';
    try {
      const parsed =
        typeof responseJson === 'string' ? JSON.parse(responseJson) : responseJson;
      if (!parsed || typeof parsed !== 'object') return '';
      const values = Object.values(parsed)
        .map((value) => String(value ?? '').trim())
        .filter(Boolean);
      return values.slice(0, 3).join(' | ');
    } catch (_error) {
      return String(responseJson || '').trim();
    }
  };

  const extractIncomingMessagePayload = (messageData = {}) => {
    const rootMessageData = messageData && typeof messageData === 'object' ? messageData : {};
    const candidateQueue = [{ value: rootMessageData, depth: 0 }];
    const candidates = [];
    const visited = new Set();
    const nestedMessageKeys = ['message', 'payload', 'data', 'content'];
    while (candidateQueue.length) {
      const candidate = candidateQueue.shift();
      const value = candidate?.value;
      if (!value || typeof value !== 'object' || visited.has(value) || candidate.depth > 4) continue;
      visited.add(value);
      candidates.push(candidate);
      nestedMessageKeys.forEach((key) => {
        const child = value[key];
        if (child && typeof child === 'object' && !Array.isArray(child)) {
          candidateQueue.push({ value: child, depth: candidate.depth + 1 });
        }
      });
      if (Array.isArray(value.messages)) {
        value.messages.slice(0, 3).forEach((child) => {
          if (child && typeof child === 'object') candidateQueue.push({ value: child, depth: candidate.depth + 1 });
        });
      }
    }

    const mediaTypes = new Set(['image', 'video', 'audio', 'document', 'sticker']);
    const supportedTypes = new Set([
      'text', 'button', 'interactive', 'image', 'video', 'audio', 'document', 'sticker',
      'reaction', 'location', 'contacts', 'order', 'system', 'template_button', 'template_button_reply'
    ]);
    const aliases = {
      button_reply: 'interactive',
      list_reply: 'interactive',
      interactive_button_reply: 'interactive',
      interactive_list_reply: 'interactive',
      template_button: 'button',
      template_button_reply: 'button'
    };
    const payloadFieldNames = [
      'text', 'button', 'button_reply', 'list_reply', 'interactive', 'image', 'video', 'audio',
      'document', 'sticker', 'reaction', 'location', 'contacts', 'order', 'system',
      'template_button', 'template_button_reply'
    ];
    const candidateInfo = candidates.map((candidate) => {
      const value = candidate.value;
      const declaredType = String(value?.type || value?.messageType || value?.message_type || '').trim().toLowerCase();
      const canonicalType = aliases[declaredType] || declaredType;
      const payloadFieldsPresent = payloadFieldNames.filter((field) =>
        Object.prototype.hasOwnProperty.call(value, field) && value[field] != null
      );
      const inferredField = payloadFieldsPresent.find((field) => supportedTypes.has(aliases[field] || field));
      const normalizedType = supportedTypes.has(canonicalType)
        ? canonicalType
        : inferredField
          ? aliases[inferredField] || inferredField
          : '';
      const score = (normalizedType ? 5 : 0) + (payloadFieldsPresent.length ? 3 : 0) + (declaredType ? 1 : 0);
      return { ...candidate, declaredType, normalizedType, payloadFieldsPresent, score };
    });
    candidateInfo.sort((left, right) => right.score - left.score || left.depth - right.depth);
    const resolvedCandidate = candidateInfo[0] || { value: rootMessageData, declaredType: '', normalizedType: '', payloadFieldsPresent: [] };
    messageData = resolvedCandidate.value || rootMessageData;
    const rootDeclaredType = String(
      rootMessageData?.type || rootMessageData?.messageType || rootMessageData?.message_type || ''
    ).trim().toLowerCase();
    const originalType = rootDeclaredType && (supportedTypes.has(aliases[rootDeclaredType] || rootDeclaredType) || rootDeclaredType === 'unsupported')
      ? rootDeclaredType
      : resolvedCandidate.declaredType || rootDeclaredType;
    const type = resolvedCandidate.normalizedType || 'unknown';
    if (type === 'interactive' && !messageData?.interactive) {
      if (messageData?.button_reply) messageData = { ...messageData, interactive: { button_reply: messageData.button_reply } };
      else if (messageData?.list_reply) messageData = { ...messageData, interactive: { list_reply: messageData.list_reply } };
    }
    if (type === 'button' && !messageData?.button) {
      const buttonPayload = messageData?.template_button_reply || messageData?.template_button || messageData?.button_reply;
      if (buttonPayload) messageData = { ...messageData, button: buttonPayload };
    }
    const reactionTargetMessageId = firstNonEmpty(messageData?.reaction?.message_id);

    let text = '';
    let scoringText = '';
    let mediaType = null;
    let mediaCaption = '';
    let reactionEmoji = '';
    let contentPayload = {};
    const whatsappContextMessageId = firstNonEmpty(
      reactionTargetMessageId,
      messageData?.context?.id
    );
    const interactionMeta = {
      interactionType: '',
      interactionId: '',
      interactionTitle: ''
    };
    const fallbackReplyText = firstNonEmpty(
      messageData?.button?.text,
      messageData?.button?.payload,
      messageData?.interactive?.button_reply?.title,
      messageData?.interactive?.button_reply?.id,
      messageData?.interactive?.list_reply?.title,
      messageData?.interactive?.list_reply?.description,
      messageData?.interactive?.list_reply?.id,
      summarizeNfmReply(messageData?.interactive?.nfm_reply?.response_json),
      messageData?.referral?.headline,
      messageData?.referral?.body
    );

    if (type === 'text') {
      text = String(messageData?.text?.body || '').trim();
      scoringText = text;
      contentPayload = { text: { body: text } };
    } else if (type === 'button') {
      interactionMeta.interactionType = 'button';
      interactionMeta.interactionId = firstNonEmpty(messageData?.button?.payload);
      interactionMeta.interactionTitle = firstNonEmpty(
        messageData?.button?.text,
        messageData?.button?.payload
      );
      text = String(messageData?.button?.text || messageData?.button?.payload || '').trim();
      scoringText = text;
      contentPayload = { button: { text: interactionMeta.interactionTitle, payload: interactionMeta.interactionId } };
    } else if (type === 'interactive') {
      const buttonReply = messageData?.interactive?.button_reply || null;
      const listReply = messageData?.interactive?.list_reply || null;
      const nfmReply = messageData?.interactive?.nfm_reply || null;
      const nfmReplyText = summarizeNfmReply(
        messageData?.interactive?.nfm_reply?.response_json
      );

      if (buttonReply) {
        interactionMeta.interactionType = 'interactive_button_reply';
        interactionMeta.interactionId = firstNonEmpty(buttonReply?.id);
        interactionMeta.interactionTitle = firstNonEmpty(buttonReply?.title, buttonReply?.id);
      } else if (listReply) {
        interactionMeta.interactionType = 'interactive_list_reply';
        interactionMeta.interactionId = firstNonEmpty(listReply?.id);
        interactionMeta.interactionTitle = firstNonEmpty(
          listReply?.title,
          listReply?.description,
          listReply?.id
        );
      } else if (nfmReply) {
        interactionMeta.interactionType = 'interactive_nfm_reply';
        interactionMeta.interactionId = firstNonEmpty(nfmReply?.name);
        interactionMeta.interactionTitle = firstNonEmpty(
          summarizeNfmReply(nfmReply?.response_json),
          nfmReply?.name
        );
      }

      text = String(
        buttonReply?.title ||
          listReply?.title ||
          listReply?.description ||
          buttonReply?.id ||
          listReply?.id ||
          nfmReplyText ||
          ''
      ).trim();
      scoringText = text;
      contentPayload = {
        interactive: buttonReply
          ? { button_reply: { id: buttonReply.id || '', title: buttonReply.title || '' } }
          : listReply
            ? { list_reply: { id: listReply.id || '', title: listReply.title || '', description: listReply.description || '' } }
            : nfmReply
              ? { nfm_reply: { name: nfmReply.name || '', response_json: nfmReply.response_json || '' } }
              : {}
      };
    } else if (mediaTypes.has(type)) {
      mediaType = type;
      mediaCaption = String(messageData?.[type]?.caption || '').trim();
      text = mediaCaption || `[${toTitleCase(type)}]`;
      scoringText = mediaCaption;
      contentPayload = {
        [type]: {
          id: String(messageData?.[type]?.id || '').trim(),
          caption: mediaCaption,
          mime_type: String(messageData?.[type]?.mime_type || '').trim(),
          filename: String(messageData?.[type]?.filename || '').trim(),
          voice: Boolean(messageData?.[type]?.voice)
        }
      };
    } else if (type === 'reaction') {
      reactionEmoji = String(messageData?.reaction?.emoji || '').trim();
      text = reactionEmoji ? `Reacted with ${reactionEmoji}` : '[Reaction removed]';
      contentPayload = { reaction: { emoji: reactionEmoji, message_id: reactionTargetMessageId } };
    } else if (type === 'location') {
      const location = messageData?.location || {};
      const name = String(location?.name || '').trim();
      const address = String(location?.address || '').trim();
      const latitude = Number(location?.latitude);
      const longitude = Number(location?.longitude);
      const coordinates = Number.isFinite(latitude) && Number.isFinite(longitude)
        ? `${latitude}, ${longitude}`
        : '';
      text = [name, address, coordinates ? `Location: ${coordinates}` : '']
        .filter(Boolean).join(' - ') || '[Location]';
      interactionMeta.interactionType = 'location';
      interactionMeta.interactionTitle = name || address || coordinates || 'Location';
      interactionMeta.interactionId = coordinates
        ? `https://www.google.com/maps?q=${encodeURIComponent(`${latitude},${longitude}`)}`
        : '';
      contentPayload = { location: { latitude: Number.isFinite(latitude) ? latitude : null, longitude: Number.isFinite(longitude) ? longitude : null, name, address } };
    } else if (type === 'contacts') {
      const contacts = Array.isArray(messageData?.contacts) ? messageData.contacts : [];
      text = contacts.map((contact) => {
        const name = String(contact?.name?.formatted_name || contact?.name?.first_name || '').trim();
        const phones = (Array.isArray(contact?.phones) ? contact.phones : [])
          .map((phone) => String(phone?.phone || phone?.wa_id || '').trim()).filter(Boolean);
        return [name || 'Contact', ...phones].join(' — ');
      }).filter(Boolean).join('\n') || '[Contact card]';
      interactionMeta.interactionType = 'contacts';
      contentPayload = {
        contacts: contacts.map((contact) => ({
          name: {
            formatted_name: String(contact?.name?.formatted_name || '').trim(),
            first_name: String(contact?.name?.first_name || '').trim(),
            last_name: String(contact?.name?.last_name || '').trim()
          },
          phones: (Array.isArray(contact?.phones) ? contact.phones : []).map((phone) => ({
            phone: String(phone?.phone || '').trim(),
            wa_id: String(phone?.wa_id || '').trim(),
            type: String(phone?.type || '').trim()
          }))
        }))
      };
    } else if (type === 'order') {
      const order = messageData?.order || {};
      const productLines = (Array.isArray(order?.product_items) ? order.product_items : [])
        .map((item) => {
          const name = String(item?.product_retailer_id || item?.name || 'Item').trim();
          const quantity = Number(item?.quantity || 0);
          const price = item?.item_price != null ? ` — ${item?.currency || ''} ${item.item_price}`.trim() : '';
          return `${name}${quantity > 0 ? ` × ${quantity}` : ''}${price}`;
        });
      text = ['Order', ...productLines].join('\n');
      interactionMeta.interactionType = 'order';
      interactionMeta.interactionId = String(order?.catalog_id || '').trim();
      contentPayload = { order: { catalog_id: String(order?.catalog_id || '').trim(), product_items: productLines } };
    } else if (type === 'system') {
      const system = messageData?.system || {};
      text = [system?.body, system?.type]
        .map((value) => String(value || '').trim()).filter(Boolean).join(' — ') || '[WhatsApp system message]';
      interactionMeta.interactionType = 'system';
      contentPayload = { system: { type: String(system?.type || '').trim(), body: String(system?.body || '').trim() } };
    }

    if (!text && fallbackReplyText) {
      text = fallbackReplyText;
      scoringText = scoringText || fallbackReplyText;
    }

    if (!text) {
      const fallbackType = originalType && originalType !== 'unsupported' ? originalType : type;
      text = fallbackType ? `[${toTitleCase(fallbackType)} message]` : '[Unknown WhatsApp message]';
    }

    return {
      text,
      scoringText,
      mediaType,
      mediaCaption,
      reactionEmoji,
      rawMessageType: originalType || '',
      normalizedType: type,
      payloadFieldsPresent: resolvedCandidate.payloadFieldsPresent || [],
      messageId: firstNonEmpty(messageData?.id, rootMessageData?.id),
      timestamp: firstNonEmpty(messageData?.timestamp, rootMessageData?.timestamp),
      from: firstNonEmpty(messageData?.from, rootMessageData?.from),
      whatsappContextMessageId: whatsappContextMessageId || '',
      interactionType: interactionMeta.interactionType,
      interactionId: interactionMeta.interactionId,
      interactionTitle: interactionMeta.interactionTitle,
      contentPayload
    };
  };

  const handleIncomingMessage = async (messageData, value, userId, companyId, phoneNumberId, credentials, nexAssistAuthContext = null) => {
    let inboundClaim = null;
    const claimIdentity = {
      companyId,
      userId,
      phoneNumberId,
      whatsappMessageId: messageData?.id
    };
    try {
      console.log('Processing incoming message...');

      const extracted = extractIncomingMessagePayload(messageData);
      const from = firstNonEmpty(messageData?.from, extracted.from);
      const normalizedFrom = normalizePhoneDigits(from);
      const phoneCandidates = buildPhoneCandidates(from);
      const {
        text,
        scoringText,
        mediaType,
        mediaCaption,
        reactionEmoji,
        rawMessageType,
        normalizedType,
        payloadFieldsPresent,
        contentPayload,
        messageId: extractedMessageId,
        timestamp: extractedTimestamp,
        whatsappContextMessageId,
        interactionType,
        interactionId,
        interactionTitle
      } = extracted;
      const messageId = firstNonEmpty(messageData?.id, extractedMessageId);
      if (!messageId) {
        const missingMessageIdError = new Error('Incoming WhatsApp message has no message ID');
        missingMessageIdError.code = 'INBOUND_MESSAGE_ID_MISSING';
        throw missingMessageIdError;
      }
      claimIdentity.whatsappMessageId = messageId;
      inboundClaim = await claimInboundMessage(claimIdentity);
      if (!inboundClaim.claimed) {
        console.info('[WhatsAppInbound] duplicate_or_recovery_skipped', {
          messageId,
          companyId: String(companyId || ''),
          phoneNumberId: String(phoneNumberId || ''),
          reason: inboundClaim.reason
        });
        return;
      }
      const incomingMediaPayload = mediaType
        ? contentPayload?.[mediaType] || messageData?.[mediaType] || {}
        : {};
      const incomingMediaId = String(incomingMediaPayload?.id || '').trim();
      const incomingMimeType = String(incomingMediaPayload?.mime_type || '').trim();
      const normalizedWebhookType = String(normalizedType || 'unknown').toLowerCase();
      const typeDiagnosticsEnabled = String(process.env.TEAM_INBOX_MESSAGE_TYPE_DIAGNOSTICS || '').trim() === '1';
      if (typeDiagnosticsEnabled || String(rawMessageType || '').toLowerCase() !== normalizedWebhookType) {
        console.info('[WhatsAppInbound] message_type_normalized', {
          messageDiagnosticId: crypto.createHash('sha256').update(String(messageId || '')).digest('hex').slice(0, 12),
          originalType: String(rawMessageType || '').slice(0, 80) || null,
          normalizedType: normalizedWebhookType,
          payloadFieldsPresent: Array.isArray(payloadFieldsPresent) ? payloadFieldsPresent : []
        });
      }
      const knownMessageTypes = new Set([
        'text', 'button', 'interactive', 'image', 'video', 'audio', 'document', 'sticker',
        'location', 'contacts', 'reaction', 'order', 'system', 'unknown'
      ]);
      if (!knownMessageTypes.has(normalizedWebhookType)) {
        console.warn('[WhatsAppInbound] unknown_message_type', JSON.stringify({
          event: 'unknown_whatsapp_message_type',
          originalMessageType: String(rawMessageType || '').slice(0, 80) || null,
          normalizedType: normalizedWebhookType,
          messageDiagnosticId: crypto.createHash('sha256').update(String(messageId || '')).digest('hex').slice(0, 12),
          payloadFieldsPresent: Array.isArray(payloadFieldsPresent) ? payloadFieldsPresent : []
        }));
      }
      const incomingMediaFileName = String(
        incomingMediaPayload?.filename || `${mediaType || 'attachment'}-${messageId || Date.now()}`
      ).trim();

      if (mediaType && incomingMediaId) {
        emitMediaDebugLog({
          stage: 'inbound_media_detected',
          requestId: messageId,
          userId,
          companyId,
          from,
          messageId,
          mediaType,
          mediaId: incomingMediaId,
          mimeType: incomingMimeType,
          fileName: incomingMediaFileName,
          message: 'Inbound WhatsApp media detected'
        });
      }

      let storedIncomingAttachment = null;
      if (mediaType && incomingMediaId) {
        try {
          const userCredentials = await getWhatsAppCredentialsByUserId(userId);
          const storageUsername = resolveInboxStorageUsername({
            username: userCredentials?.username,
            email: userCredentials?.email,
            userId
          });

          storedIncomingAttachment = await downloadAndStoreIncomingWhatsAppMedia({
            mediaId: incomingMediaId,
            credentials: userCredentials,
            username: storageUsername,
            companyContext: {
              companyId,
              companyName: userCredentials?.companyName || '',
              companySlug: userCredentials?.companySlug || '',
              cloudinaryFolderRoot: userCredentials?.cloudinaryFolderRoot || ''
            },
            userId,
            sender: from,
            recipient: userId,
            fallbackMimeType: incomingMimeType,
            fallbackFileName: incomingMediaFileName
          });

          emitMediaDebugLog({
            stage: 'inbound_media_store_success',
            requestId: messageId,
            userId,
            companyId,
            from,
            messageId,
            mediaType,
            mediaId: incomingMediaId,
            mimeType: incomingMimeType,
            fileName: incomingMediaFileName,
            storedAttachment: storedIncomingAttachment,
            message: 'Inbound WhatsApp media stored in Cloudinary'
          });
        } catch (incomingMediaError) {
          emitMediaDebugLog({
            stage: 'inbound_media_store_failed',
            level: 'error',
            requestId: messageId,
            userId,
            companyId,
            from,
            messageId,
            mediaType,
            mediaId: incomingMediaId,
            mimeType: incomingMimeType,
            fileName: incomingMediaFileName,
            error: incomingMediaError,
            message: 'Failed to persist inbound WhatsApp media'
          });
          console.error(
            `Failed to persist incoming ${mediaType} media for user ${userId}:`,
            incomingMediaError?.message || incomingMediaError
          );
        }
      }

      let replyToMessageId = null;
      if (whatsappContextMessageId) {
        const referencedMessage =
          (await Message.findOne({
            userId,
            companyId,
            phoneNumberId,
            whatsappMessageId: whatsappContextMessageId
          })
            .select('_id')
            .lean());

        if (referencedMessage?._id) {
          replyToMessageId = referencedMessage._id;
        }
      }

      const inboundActivityAt = new Date();
      const serviceWindowClosesAt = new Date(inboundActivityAt.getTime() + 24 * 60 * 60 * 1000);

      let contact = await Contact.findOne(
        mergeFilters(
          buildContactIdentityScopeFilter({ companyId, userId }),
          buildContactPhoneLookupFilter(from) || { phone: { $in: phoneCandidates } }
        )
      ).sort({ createdAt: 1, updatedAt: 1 });
      const leadScoringSettings =
        typeof getLeadScoringSettings === 'function'
          ? await getLeadScoringSettings({ userId, companyId })
          : { optInKeywordRules: [], whatsappOptInScope: 'marketing' };
      const optInKeywordRules = Array.isArray(leadScoringSettings?.whatsappOptInKeywordRules)
        ? leadScoringSettings.whatsappOptInKeywordRules
        : [];
      const optInScope =
        String(leadScoringSettings?.whatsappOptInScope || 'marketing').trim().toLowerCase() ||
        'marketing';
      const matchedOptInKeywords = getExactKeywordMatches({
        text,
        keywordRules: optInKeywordRules
      });
      const matchedOptInKeyword = matchedOptInKeywords[0]?.keyword || '';
      const shouldApplyKeywordOptIn =
        !detectWhatsAppOptOutKeyword(text) && Boolean(matchedOptInKeyword);
      if (!contact) {
        contact = await Contact.create({
          userId,
          companyId,
          phone: normalizedFrom || from,
          name: value.contacts?.[0]?.profile?.name || from,
          sourceType: 'incoming_message',
          lastContact: inboundActivityAt,
          lastContactAt: inboundActivityAt,
          lastInboundMessageAt: inboundActivityAt,
          serviceWindowClosesAt
        });
        if (detectWhatsAppOptOutKeyword(text)) {
          applyContactOptOut(contact, { source: 'keyword' });
          await contact.save();
          await logConsentEvent({
            contact,
            action: 'opt_out',
            payload: {
              source: 'keyword'
            }
          });
        }
        if (shouldApplyKeywordOptIn) {
          await applyKeywordOptInToContact({
            contact,
            userId,
            companyId,
            messageText: text,
            whatsappMessageId: messageId,
            optInScope,
            matchedKeyword: matchedOptInKeyword
          });
        }
      } else {
        if (normalizedFrom && contact.phone !== normalizedFrom) {
          contact.phone = normalizedFrom;
        }
        contact.lastContact = inboundActivityAt;
        contact.lastContactAt = inboundActivityAt;
        contact.lastInboundMessageAt = inboundActivityAt;
        contact.serviceWindowClosesAt = serviceWindowClosesAt;
        if (detectWhatsAppOptOutKeyword(text)) {
          applyContactOptOut(contact, { source: 'keyword' });
        }
        await contact.save();
        if (detectWhatsAppOptOutKeyword(text)) {
          await logConsentEvent({
            contact,
            action: 'opt_out',
            payload: {
              source: 'keyword'
            }
          });
        }
        if (shouldApplyKeywordOptIn) {
          await applyKeywordOptInToContact({
            contact,
            userId,
            companyId,
            messageText: text,
            whatsappMessageId: messageId,
            optInScope,
            matchedKeyword: matchedOptInKeyword
          });
        }
      }

      const isReactionMessage = String(rawMessageType || '').trim().toLowerCase() === 'reaction';

      const conversationLookupFilter = buildConversationPhoneLookupFilter(from);
      let conversation = await Conversation.findOne({
        companyId,
        status: { $in: ['active', 'pending'] },
        ...(conversationLookupFilter || { contactPhone: from })
      }).sort({ createdAt: 1, updatedAt: 1, lastMessageTime: 1, _id: 1 });
      if (!conversation) {
        // A customer reply should return to the agent-owned broadcast thread,
        // even when that thread was resolved or archived before the reply.
        conversation = await Conversation.findOne({
          companyId,
          broadcastOwnerId: { $exists: true, $ne: null },
          ...(conversationLookupFilter || { contactPhone: from })
        }).sort({ lastMessageTime: -1, updatedAt: -1, _id: -1 });
      }
      if (!conversation) {
        conversation = await Conversation.findOne({
          companyId,
          ...(conversationLookupFilter || { contactPhone: from })
        }).sort({ lastMessageTime: -1, updatedAt: -1, _id: -1 });
      }
      if (!conversation) {
        const assignmentPatch = buildConversationAssignmentPatch({
          contact,
          actorUserId: userId,
          preferActorForOwnerless: false,
          allowActorFallback: false
        });
        conversation = await Conversation.create({
          userId,
          companyId,
          contactId: contact._id,
          contactPhone: from,
          contactName: contact.name,
          channel: 'whatsapp',
          ...assignmentPatch,
          lastMessageTime: inboundActivityAt,
          lastMessage: text,
          lastMessageMediaType: String(mediaType || '').trim(),
          lastMessageAttachmentName:
            String(mediaType || '').trim().toLowerCase() === 'document'
              ? String(storedIncomingAttachment?.originalFileName || '').trim()
              : '',
          lastMessageAttachmentPages:
            String(mediaType || '').trim().toLowerCase() === 'document'
              ? Number(storedIncomingAttachment?.pages || 0) || null
              : null,
          lastMessageFrom: 'contact',
          unreadCount: 1
        });
      } else {
        const assignmentPatch = buildConversationAssignmentPatch({
          conversation,
          contact,
          actorUserId: userId,
          preferActorForOwnerless: false,
          allowActorFallback: false
        });
        if (contact?._id) {
          conversation.contactId = contact._id;
        }
        if (contact?.name && !String(conversation.contactName || '').trim()) {
          conversation.contactName = contact.name;
        }
        conversation.status = 'active';
        conversation.resolvedAt = null;
        Object.assign(conversation, assignmentPatch);
        if (!isReactionMessage) {
          conversation.lastMessageTime = inboundActivityAt;
          conversation.lastMessage = text;
          conversation.lastMessageMediaType = String(mediaType || '').trim();
          conversation.lastMessageAttachmentName =
            String(mediaType || '').trim().toLowerCase() === 'document'
              ? String(storedIncomingAttachment?.originalFileName || '').trim()
              : '';
          conversation.lastMessageAttachmentPages =
            String(mediaType || '').trim().toLowerCase() === 'document'
              ? Number(storedIncomingAttachment?.pages || 0) || null
              : null;
          conversation.lastMessageFrom = 'contact';
          const currentUnread = Number(conversation.unreadCount);
          conversation.unreadCount = Number.isFinite(currentUnread)
            ? Math.max(0, currentUnread) + 1
            : 1;
        }
        await conversation.save();
      }
      await syncConversationSummaryFromConversation(conversation);

      const message = await Message.create({
        userId,
        companyId,
        conversationId: conversation._id,
        sender: 'contact',
        senderName: contact.name,
        text,
        mediaUrl: storedIncomingAttachment?.secureUrl || undefined,
        mediaType,
        mediaCaption: mediaCaption || undefined,
        mediaId: incomingMediaId || undefined,
        mimeType: incomingMimeType || storedIncomingAttachment?.mimeType || undefined,
        attachment: storedIncomingAttachment || undefined,
        rawMessageType: rawMessageType || undefined,
        contentPayload: Object.keys(contentPayload || {}).length ? contentPayload : undefined,
        reactionEmoji: reactionEmoji || undefined,
        whatsappContextMessageId: whatsappContextMessageId || undefined,
        interactionType: interactionType || undefined,
        interactionId: interactionId || undefined,
        interactionTitle: interactionTitle || undefined,
        replyTo: replyToMessageId || undefined,
        whatsappMessageId: messageId,
        phoneNumberId: String(phoneNumberId || '').trim() || undefined,
        status: 'received',
        whatsappTimestamp: Number.isFinite(Number(extractedTimestamp))
          ? new Date(Number(extractedTimestamp) * 1000)
          : new Date(),
        timestamp: new Date()
      });
      console.info('[WhatsAppInbound] message_saved', JSON.stringify({
        messageId: String(message?._id || ''),
        conversationId: String(conversation?._id || ''),
        userId: String(userId || ''),
        companyId: String(companyId || ''),
        broadcastOwnerId: String(conversation?.broadcastOwnerId || ''),
        status: String(conversation?.status || '')
      }));
      await message.populate('replyTo', '_id text sender senderRole senderName senderId whatsappMessageId mediaType mediaCaption timestamp');

      let relatedConversationIds = [String(conversation._id)];
      try {
        relatedConversationIds = await resolveRelatedConversationIds({
          Conversation,
          ConversationSummary,
          req: {
            companyId,
            user: {
              id: userId,
              companyId,
              role: 'admin'
            }
          },
          conversation,
          includeAllIdentityMatches: true
        });
      } catch (lookupError) {
        if (ENABLE_DEBUG_LOGS) {
          console.warn('Failed to resolve related inbound conversations:', lookupError?.message || lookupError);
        }
      }
      relatedConversationIds = Array.from(
        new Set([String(conversation._id), ...relatedConversationIds].map((id) => String(id || '').trim()).filter(Boolean))
      );

      if (!isReactionMessage && relatedConversationIds.length > 1) {
        const inboundThreadUpdate = {
          lastMessageTime: inboundActivityAt,
          lastMessage: text,
          lastMessageMediaType: String(mediaType || '').trim(),
          lastMessageAttachmentName:
            String(mediaType || '').trim().toLowerCase() === 'document'
              ? String(storedIncomingAttachment?.originalFileName || '').trim()
              : '',
          lastMessageAttachmentPages:
            String(mediaType || '').trim().toLowerCase() === 'document'
              ? Number(storedIncomingAttachment?.pages || 0) || null
              : null,
          lastMessageFrom: 'contact'
        };
        await Conversation.updateMany(
          {
            _id: { $in: relatedConversationIds },
            ...(companyId ? { companyId } : {})
          },
          { $set: inboundThreadUpdate }
        );
        const updatedThreadConversations = await Conversation.find({
          _id: { $in: relatedConversationIds },
          ...(companyId ? { companyId } : {})
        }).lean();
        if (updatedThreadConversations.length) {
          await upsertConversationSummaries(updatedThreadConversations);
        }
      }

      await recordConversationInboundUnread({
        userId,
        companyId,
        conversationId: conversation._id,
        messageId: message._id,
        messageAt: inboundActivityAt,
        unreadCount: Number(conversation.unreadCount || 1)
      });
      await Promise.all(
        collectConversationParticipantUserIds(conversation, userId).flatMap((participantUserId) =>
          relatedConversationIds.map((relatedConversationId) =>
            invalidateInboxConversation({
              userId: participantUserId,
              companyId,
              conversationId: relatedConversationId
            })
          )
        )
      );

      emitRealtimeEvent(userId, {
        type: 'crm_changed',
        contactId: String(contact._id),
        conversationId: String(conversation._id),
        relatedConversationIds,
        reason: 'whatsapp_inbound_message',
        lastInboundMessageAt: inboundActivityAt.toISOString(),
        serviceWindowClosesAt: serviceWindowClosesAt.toISOString()
      });

      let incomingScoreResult = null;
      try {
        incomingScoreResult = await applyIncomingMessageScore({
          messageId: message._id, userId, companyId, text: scoringText
        });
      } catch (scoreError) {
        console.error('[WhatsAppInbound] Lead scoring failed; continuing inbox delivery:', scoreError);
      }

      if (incomingScoreResult?.contact) {
        emitRealtimeEvent(userId, {
          type: 'lead_score_updated',
          contactId: String(incomingScoreResult.contact._id),
          conversationId: String(conversation._id),
          leadScore: Number(incomingScoreResult.contact.leadScore || 0),
          breakdown: incomingScoreResult.contact.leadScoreBreakdown || {},
          scoringDetail: incomingScoreResult.detail || null
        });
      }

      if (shouldApplyKeywordOptIn) {
        emitRealtimeEvent(userId, {
          type: 'crm_changed',
          contactId: String(contact._id),
          conversationId: String(conversation._id),
          reason: 'whatsapp_keyword_opt_in'
        });
      }

      try {
        const broadcast = await Broadcast.findOne({
          ...(companyId ? { companyId } : { createdById: userId }),
          'recipients.phone': { $in: phoneCandidates },
          status: { $in: ['sending', 'completed', 'completed_with_errors'] },
          startedAt: { $exists: true, $lte: inboundActivityAt }
        }).sort({ startedAt: -1 });

        if (broadcast) {
          const broadcastCreatorId = String(broadcast.createdById || '').trim();
          const creatorRole = String(broadcast.createdByWorkspaceRole || '').trim().toLowerCase();
          const broadcastOwnerId = ['agent', 'user'].includes(creatorRole)
            ? broadcast.createdById
            : null;
          const previousReplies = await Message.countDocuments({
            conversationId: conversation._id,
            sender: 'contact',
            timestamp: {
              $gte: broadcast.startedAt,
              $lte: new Date()
            }
          });

          if (previousReplies === 1) {
            await Broadcast.updateOne(
              { _id: broadcast._id },
              { $inc: { 'stats.replied': 1 } }
            );

            const updatedBroadcast = await Broadcast.findById(broadcast._id);

            const statsUpdate = {
              type: 'broadcast_stats_updated',
              broadcastId: broadcast._id.toString(),
              stats: {
                ...updatedBroadcast.stats,
                repliedPercentage: updatedBroadcast.repliedPercentage,
                repliedPercentageOfTotal: updatedBroadcast.repliedPercentageOfTotal
              }
            };
            emitRealtimeEvent(userId, statsUpdate);
            if (broadcastCreatorId && broadcastCreatorId !== String(userId)) {
              emitRealtimeEvent(broadcastCreatorId, statsUpdate);
            }

            console.log(
              `Updated replied count for broadcast "${broadcast.name}": ${updatedBroadcast.stats.replied} (${updatedBroadcast.repliedPercentage}% of sent)`
            );
          }

          let conversationChanged = false;
          if (String(conversation.channel || '').trim() !== 'broadcast_reply') {
            conversation.channel = resolveConversationChannel({ broadcast });
            conversationChanged = true;
          }
          if (broadcastCreatorId && String(conversation.createdBy || '') !== broadcastCreatorId) {
            conversation.createdBy = broadcast.createdById;
            conversationChanged = true;
          }
          if (String(conversation.broadcastOwnerId || '') !== String(broadcastOwnerId || '')) {
            conversation.broadcastOwnerId = broadcastOwnerId;
            conversationChanged = true;
          }
          if (conversationChanged) {
            await conversation.save();
            await syncConversationSummaryFromConversation(conversation);
            await Promise.all([...new Set([String(userId), broadcastCreatorId].filter(Boolean))].map((participantUserId) =>
              invalidateInboxConversation({
                userId: participantUserId,
                companyId,
                conversationId: conversation._id
              })
            ));
          }

        }

      } catch (broadcastError) {
        console.error('[WhatsAppInbound] Broadcast reply attribution failed; continuing inbox delivery:', broadcastError);
      }

      const inboundMessageEvent = {
        type: 'new_message',
        conversation: conversation.toObject(),
        relatedConversationIds,
        message: message.toObject()
      };
      const eventRecipients = new Set([
        ...collectConversationParticipantUserIds(conversation, userId).map(String),
        String(userId || '').trim(),
        String(conversation?.broadcastOwnerId || '').trim(),
        String(conversation?.createdBy || '').trim()
      ].filter(Boolean));
      for (const recipientUserId of eventRecipients) {
        emitRealtimeEvent(recipientUserId, inboundMessageEvent);
      }

      const automationDecision = await prepareAutomationDecision({
        conversation,
        normalizedType,
        text,
        messageId,
        companyId,
        userId,
        phoneNumberId,
        credentials,
        nexAssistAuthContext,
        contact,
        publishRealtimeEvent: (payload) => Promise.allSettled(
          [...eventRecipients].map((recipientUserId) => emitRealtimeEvent(recipientUserId, payload))
        )
      });
      console.info('[NexaAssist] automation decision', {
        companyId: String(automationDecision?.companyId || companyId || ''),
        conversationId: String(automationDecision?.conversationId || conversation?._id || ''),
        inboundMessageId: String(automationDecision?.inboundMessageId || messageId || ''),
        eligible: automationDecision?.eligible === true,
        retrievalStatus: automationDecision?.retrievalStatus || 'skipped',
        safeFallbackReason: automationDecision?.safeFallbackReason || null,
        executionStatus: automationDecision?.execution?.status || null,
        executionReason: automationDecision?.execution?.reason || null
      });
      await markProcessed({ identity: claimIdentity, claimToken: inboundClaim.claimToken });
      console.log('Message processing complete');
      return automationDecision;
    } catch (error) {
      if (inboundClaim?.claimed) {
        try {
          await markFailed({
            identity: claimIdentity,
            claimToken: inboundClaim.claimToken,
            errorCode: error?.code || 'INBOUND_PROCESSING_FAILED'
          });
        } catch (claimError) {
          console.error('[WhatsAppInbound] Failed to record idempotency failure:', claimError?.message || claimError);
        }
      }
      console.error('Error in handleIncomingMessage:', error);
      throw error;
    }
  };

  const saveStatusProcessingIssue = async (message, issue) => {
    try {
      const broadcastId = await resolveBroadcastIdForStatusMessage(message);
      if (!broadcastId) return;
      const broadcast = await Broadcast.findById(broadcastId);
      if (!broadcast) return;
      if (!issue && !broadcast.statusProcessingIssue) return;
      await Broadcast.updateOne(
        { _id: broadcastId },
        { $set: { statusProcessingIssue: issue } }
      );
      for (const recipient of new Set([message?.userId, broadcast.createdById].filter(Boolean).map(String))) {
        emitRealtimeEvent(recipient, { type: 'broadcast_updated', broadcastId });
      }
    } catch (error) {
      console.error('[WhatsAppWebhook] Could not save status processing diagnostic:', error);
    }
  };

  const handleMessageStatus = async (statusData, userId, companyId, phoneNumberId) => {
    let diagnosticMessage = null;
    let bridgeIssue = null;
    let statsSyncFailed = false;
    try {
      const messageId = firstNonEmpty(
        statusData.id,
        statusData.messageSid,
        statusData.MessageSid,
        statusData.message_id,
        statusData.providerMessageId,
      );
      const status = String(
        statusData.status ||
          statusData.MessageStatus ||
          statusData.message_status ||
          ''
      ).trim().toLowerCase();
      const recipient = firstNonEmpty(
        statusData.recipient_id,
        statusData.To,
        statusData.to,
      );
      const debugEnabled = isWhatsAppStatusDebugEnabled();
      if (debugEnabled) {
        console.log('[WhatsApp Status Debug] Incoming status payload', {
          messageId: messageId || null,
          status: status || null,
          recipient: recipient || null,
          userId: userId || null,
          companyId: companyId || null,
          rawKeys: Object.keys(statusData || {})
        });
      }
      const statusErrorParts = [
        statusData?.errors?.[0]?.message,
        statusData?.errors?.[0]?.error_data?.message,
        statusData?.errors?.[0]?.error_data?.details,
        statusData?.errors?.[0]?.title,
        statusData?.errors?.[0]?.code ? `code ${statusData.errors[0].code}` : '',
        statusData?.errors?.[0]?.error_data?.code ? `code ${statusData.errors[0].error_data.code}` : ''
      ]
        .map((value) => String(value || '').trim())
        .filter(Boolean);
      const statusError =
        statusErrorParts.length > 0 ? statusErrorParts.join(' • ') : '';

      // Log every provider receipt before local message lookup/repair. This lets
      // us distinguish a missing Meta callback from a receipt that failed to
      // match a local broadcast message.
      console.info('[WHATSAPP_STATUS_RECEIVED]', JSON.stringify({
        ts: new Date().toISOString(),
        wamid: messageId || null,
        status: status || null,
        recipient: maskStatusRecipient(recipient),
        errorCode: statusData?.errors?.[0]?.code || statusData?.errors?.[0]?.error_data?.code || null,
        error: statusError || null,
        userResolved: Boolean(userId),
        companyResolved: Boolean(companyId)
      }));

      try {
        const bridgeResult = await forwardIvrNotificationStatus(statusData);
        if (bridgeResult?.success === false && !bridgeResult.skipped) {
          bridgeIssue = {
            severity: 'warning', code: 'IVR_STATUS_FORWARDING_FAILED',
            message: 'IVR status forwarding failed. WhatsApp status processing continued. Check the IVR service URL and availability.',
            receiptStatus: String(statusData.status || '').toLowerCase(), occurredAt: new Date()
          };
        }
      } catch (bridgeError) {
        bridgeIssue = {
          severity: 'warning',
          code: 'IVR_STATUS_FORWARDING_FAILED',
          message: 'IVR status forwarding failed. WhatsApp status processing continued. Check the IVR service URL and availability.',
          receiptStatus: String(statusData.status || '').toLowerCase(),
          occurredAt: new Date()
        };
        console.warn('[WhatsAppWebhook] IVR status forwarding failed; continuing message status update', {
          messageId,
          error: bridgeError?.message || String(bridgeError)
        });
      }

      let message = null;
      if (companyId && phoneNumberId && messageId) {
        message = await Message.findOne({
          whatsappMessageId: messageId,
          companyId,
          phoneNumberId
        });
        diagnosticMessage = message;
      }
      if (!message) {
        console.warn('[WHATSAPP_STATUS_UNMATCHED]', JSON.stringify({
          ts: new Date().toISOString(),
          wamid: messageId || null,
          status: status || null,
          recipient: maskStatusRecipient(recipient),
          accountScopedLookup: Boolean(companyId && phoneNumberId),
          repairAttempted: false,
          reason: !companyId || !phoneNumberId ? 'missing_account_identity' : 'account_scoped_message_not_found'
        }));
        return;
      }

      const oldStatus = message.status;
      diagnosticMessage = message;
      const nextStatus = chooseMonotonicStatus(oldStatus, status);
      const matchedBroadcastId =
        String(message?.broadcastId || '').trim() ||
        (await resolveBroadcastIdForStatusMessage(message));
      if (debugEnabled) {
        console.log('[WhatsApp Status Debug] Message resolved', {
          messageId,
          resolvedMessageId: String(message?._id || ''),
          resolvedBroadcastId: matchedBroadcastId || null,
          currentStatus: String(message?.status || '').trim() || null,
          nextStatus,
          broadcastDispatchKey: String(message?.broadcastDispatchKey || '').trim() || null,
          whatsappMessageId: String(message?.whatsappMessageId || '').trim() || null
        });
      }
      console.info('[WHATSAPP_STATUS_MATCHED]', JSON.stringify({
        ts: new Date().toISOString(),
        wamid: messageId || null,
        status: status || null,
        recipient: maskStatusRecipient(recipient),
        matchedBroadcastId: matchedBroadcastId || null,
        localMessageId: String(message?._id || '').trim() || null,
        conversationId: String(message?.conversationId || '').trim() || null,
        broadcastDispatchKey: String(message?.broadcastDispatchKey || '').trim() || null,
        previousStatus: String(message?.status || '').trim() || null,
        nextStatus,
        error: statusError || null
      }));

      const effectiveUserId = message.userId || userId;
      const effectiveCompanyId = message.companyId || companyId;
      const mediaPipelineRequestId = String(message.mediaPipelineRequestId || '').trim();
      if (mediaPipelineRequestId) {
        emitMediaDebugLog({
          stage: 'outbound_media_status_resolved',
          requestId: mediaPipelineRequestId,
          userId: effectiveUserId,
          companyId: effectiveCompanyId,
          from: recipient,
          messageId,
          message: 'Resolved outbound media status back to message pipeline id'
        });
      }

      const statusAt = normalizeStatusTimestamp(statusData.timestamp);
      const updateData = {
        status: nextStatus,
        updatedAt: new Date(),
        lastStatusAt: statusAt
      };

      if (!message.sentAt && ['sent', 'delivered', 'read', 'failed'].includes(nextStatus)) {
        updateData.sentAt = statusAt;
      }

      if (nextStatus === 'delivered' || nextStatus === 'read') {
        if (!message.deliveredAt) {
          updateData.deliveredAt = statusAt;
        }
      }

      if (nextStatus === 'read' && !message.readAt) {
        updateData.readAt = statusAt;
      }

      if (nextStatus === 'failed') {
        if (!message.failedAt) {
          updateData.failedAt = statusAt;
        }
        updateData.errorMessage = statusError;
        updateData.lastFailureReason = statusError;
        if (statusData?.errors?.[0]?.code || statusData?.errors?.[0]?.error_data?.code) {
          updateData.errorCode = String(
            statusData?.errors?.[0]?.code ||
              statusData?.errors?.[0]?.error_data?.code ||
              ''
          ).trim();
          updateData.lastFailureCode = updateData.errorCode;
        }
      }

      const updatedMessage = await Message.findOneAndUpdate(
        { _id: message._id },
        updateData,
        { new: true }
      );

      if (!updatedMessage) {
        return;
      }

      let resolvedBroadcastId = String(updatedMessage.broadcastId || '').trim();
      if (!resolvedBroadcastId) {
        resolvedBroadcastId = await resolveBroadcastIdForStatusMessage(updatedMessage);
        if (resolvedBroadcastId) {
          await Message.updateOne(
            { _id: updatedMessage._id },
            { $set: { broadcastId: resolvedBroadcastId, updatedAt: new Date() } }
          );
          updatedMessage.broadcastId = resolvedBroadcastId;
        }
      }
      console.log('Resolved broadcast ID:', resolvedBroadcastId || null);

      const dispatchQuery = [];
      if (String(updatedMessage.broadcastDispatchKey || '').trim()) {
        dispatchQuery.push({
          broadcastDispatchKey: String(updatedMessage.broadcastDispatchKey || '').trim()
        });
      }
      if (String(updatedMessage.whatsappMessageId || '').trim()) {
        dispatchQuery.push({
          whatsappMessageId: String(updatedMessage.whatsappMessageId || '').trim()
        });
      }
      if (String(updatedMessage._id || '').trim()) {
        dispatchQuery.push({
          messageId: updatedMessage._id
        });
      }

      if (dispatchQuery.length > 0) {
        const dispatchRecord = await BroadcastDispatch.findOne({
          $or: dispatchQuery
        }).sort({ updatedAt: -1, _id: -1 });

        if (dispatchRecord) {
          const dispatchUpdate = {
            status: nextStatus,
            updatedAt: new Date(),
            lastStatusAt: statusAt
          };

          if (resolvedBroadcastId && !String(dispatchRecord.broadcastId || '').trim()) {
            dispatchUpdate.broadcastId = resolvedBroadcastId;
          }

          if (!dispatchRecord.sentAt && ['sent', 'delivered', 'read', 'failed'].includes(nextStatus)) {
            dispatchUpdate.sentAt = statusAt;
          }

          if (nextStatus === 'delivered' || nextStatus === 'read') {
            if (!dispatchRecord.deliveredAt) {
              dispatchUpdate.deliveredAt = statusAt;
            }
          }

          if (nextStatus === 'read' && !dispatchRecord.readAt) {
            dispatchUpdate.readAt = statusAt;
          }

          if (nextStatus === 'failed') {
            if (!dispatchRecord.failedAt) {
              dispatchUpdate.failedAt = statusAt;
            }
            dispatchUpdate.errorMessage = statusError;
            dispatchUpdate.lastFailureReason = statusError;
            dispatchUpdate.lastFailureCode = String(
              statusData?.errors?.[0]?.code ||
                statusData?.errors?.[0]?.error_data?.code ||
                ''
            ).trim();
          }

          if (
            dispatchRecord.status !== dispatchUpdate.status ||
            String(dispatchRecord.broadcastId || '').trim() !== String(dispatchUpdate.broadcastId || dispatchRecord.broadcastId || '').trim() ||
            dispatchUpdate.sentAt ||
            dispatchUpdate.deliveredAt ||
            dispatchUpdate.readAt ||
            dispatchUpdate.failedAt ||
            dispatchUpdate.errorMessage
          ) {
            await BroadcastDispatch.updateOne(
              { _id: dispatchRecord._id },
              { $set: dispatchUpdate }
            );
          }
        }
      }

      if (updatedMessage.sender === 'agent') {
        try {
          await Conversation.updateOne(
            { _id: updatedMessage.conversationId },
            {
              lastMessageStatus: status,
              lastMessageFrom: 'agent',
              lastMessageWhatsappMessageId: updatedMessage.whatsappMessageId || messageId || ''
            }
          );
          await syncConversationSummaryFromConversation({
            _id: updatedMessage.conversationId,
            userId: updatedMessage.userId,
            companyId: updatedMessage.companyId,
            lastMessageStatus: status,
            lastMessageFrom: 'agent',
            lastMessageWhatsappMessageId:
              updatedMessage.whatsappMessageId || messageId || ''
          });
        } catch (conversationStatusError) {
          console.error('Error updating conversation lastMessageStatus:', conversationStatusError);
        }
      }
      await invalidateInboxConversation({
        userId: effectiveUserId,
        companyId: effectiveCompanyId,
        conversationId: updatedMessage.conversationId
      });

      let syncedBroadcast = null;
      if (resolvedBroadcastId) {
        try {
          const synced = await broadcastService.syncBroadcastStats(resolvedBroadcastId);
          if (!synced?.success) {
            throw new Error(
              synced?.error || 'Broadcast statistics reconciliation failed',
            );
          }
          if (synced?.success) syncedBroadcast = synced.data;
        } catch (syncError) {
          console.error('Error syncing broadcast stats from webhook:', syncError);
          statsSyncFailed = true;
          throw syncError;
        }
      }

      emitRealtimeEvent(effectiveUserId, {
        type: 'message_status',
        messageId,
        status: nextStatus,
        errorMessage: updatedMessage.errorMessage || '',
        errorCode: updatedMessage.errorCode || '',
        errorDetails: statusError || '',
        conversationId: message.conversationId,
        broadcastId: resolvedBroadcastId || null,
        previousStatus: oldStatus,
        mediaPipelineRequestId: mediaPipelineRequestId || null
      });

      // The reconciliation already counts this saved status; do not increment it again.
      if (syncedBroadcast?.stats) {
        const statsEvent = {
          type: 'broadcast_stats_updated',
          broadcastId: resolvedBroadcastId,
          stats: syncedBroadcast.stats,
          statusChange: `${oldStatus} -> ${nextStatus}`
        };
        const recipients = new Set([
          String(effectiveUserId || ''),
          String(syncedBroadcast.broadcast?.createdById || '')
        ].filter(Boolean));
        for (const recipientUserId of recipients) emitRealtimeEvent(recipientUserId, statsEvent);
      }

      await saveStatusProcessingIssue(message, bridgeIssue);

      if (nextStatus === 'read' && oldStatus !== 'read') {
        const readScoreResult = await applyReadScoreForMessage({
          messageId: updatedMessage._id,
          userId: effectiveUserId,
          companyId: effectiveCompanyId
        });

        if (readScoreResult?.contact) {
          emitRealtimeEvent(effectiveUserId, {
            type: 'lead_score_updated',
            contactId: String(readScoreResult.contact._id),
            conversationId: String(updatedMessage.conversationId),
            leadScore: Number(readScoreResult.contact.leadScore || 0),
            breakdown: readScoreResult.contact.leadScoreBreakdown || {},
            scoringDetail: {
              event: 'message_read',
              points: readScoreResult.points
            }
          });
        }
      }


    } catch (error) {
      console.error('Error handling message status:', error);
      if (diagnosticMessage) {
        await saveStatusProcessingIssue(diagnosticMessage, {
          severity: 'error', code: statsSyncFailed ? 'BROADCAST_STATS_SYNC_FAILED' : 'WHATSAPP_STATUS_PROCESSING_FAILED',
          message: statsSyncFailed
            ? `The message status was saved, but campaign totals could not be updated: ${error?.message || 'Broadcast statistics reconciliation failed'}`
            : error instanceof TypeError && /Cannot read properties of (null|undefined) \(reading '[a-zA-Z]+'\)/.test(error.message)
            ? `Status processing failed: ${error.message}. Check backend configuration.`
            : 'WhatsApp sent a status receipt, but the backend could not finish processing it. Check backend configuration and database connectivity.',
          receiptStatus: String(statusData.status || '').toLowerCase(), occurredAt: new Date()
        });
      }
    }
  };

  const processWebhookPayload = async (data, authContext = null) => {
    if (data.object !== 'whatsapp_business_account') {
      console.warn('[WhatsAppWebhook] Ignored unexpected webhook object', {
        object: String(data?.object || '')
      });
      return;
    }
    console.info('[WhatsAppWebhook] Payload received', {
      entries: Array.isArray(data.entry) ? data.entry.length : 0
    });
    for (const entry of data.entry || []) {
      for (const change of entry.changes || []) {
        const value = change?.value || {};
        const messageList = Array.isArray(value.messages) ? value.messages : [];
        const statusList = Array.isArray(value.statuses) ? value.statuses : [];
        if (!messageList.length && !statusList.length) {
          continue;
        }

        const phoneNumberId = value?.metadata?.phone_number_id;
        const userId = await resolveUserIdByPhoneNumberId(phoneNumberId);
        const credentials = userId
          ? await getWhatsAppCredentialsByUserId(userId)
          : null;
        const companyId = credentials?.companyId || null;
        const trustedPhoneNumberId = String(credentials?.phoneNumberId || '').trim();
        console.info('[WhatsAppWebhook] Change mapped', {
          phoneNumberId: String(phoneNumberId || ''),
          trustedPhoneNumberId: trustedPhoneNumberId || null,
          messages: messageList.length,
          statuses: statusList.length,
          userResolved: Boolean(userId),
          companyResolved: Boolean(companyId)
        });

        if ((messageList.length || statusList.length) && (!userId || !companyId)) {
          console.error('[WhatsAppWebhook] Cannot process change: phone number is not mapped to a workspace', {
            phoneNumberId: String(phoneNumberId || ''),
            userResolved: Boolean(userId),
            companyResolved: Boolean(companyId)
          });
        }

        for (const messageData of messageList) {
          if (messageData && userId && companyId) {
            try {
              await handleIncomingMessage(
                messageData,
                value,
                userId,
                companyId,
                trustedPhoneNumberId,
                credentials,
                authContext
              );
              console.info('[WhatsAppWebhook] Inbound message processed', {
                messageId: String(messageData.id || ''),
                userId: String(userId),
                companyId: String(companyId)
              });
            } catch (error) {
              console.error('[WhatsAppWebhook] Inbound message failed', {
                messageId: String(messageData.id || ''),
                userId: String(userId), companyId: String(companyId),
                error: error?.message || String(error)
              });
            }
          }
        }

        for (const statusData of statusList) {
          await handleMessageStatus(statusData, userId || null, companyId || null, trustedPhoneNumberId || null);
        }
      }
    }
  };

  const dispatchWebhookPayload = (data, authContext = null) =>
    (processWebhookPayloadOverride || processWebhookPayload)(data, authContext);

  const logWebhookArrival = (req, path) => {
    console.info('[WhatsAppWebhook] POST received', {
      path,
      object: String(req.body?.object || ''),
      entries: Array.isArray(req.body?.entry) ? req.body.entry.length : 0,
      signaturePresent: Boolean(req.headers?.['x-hub-signature-256']),
      rawBodyAvailable: Boolean(req.rawBody)
    });
  };

  app.post('/webhooks/whatsapp', async (req, res) => {
    logWebhookArrival(req, '/webhooks/whatsapp');
    const { secret, source, nexAssistAuthContext } = await resolveWebhookAppSecret(req);
    if (!verifyMetaSignature(req, secret)) {
      console.warn('[WhatsAppWebhook] POST rejected: invalid Meta signature', {
        signaturePresent: Boolean(req.headers['x-hub-signature-256']),
        appSecretConfigured: Boolean(secret),
        appSecretSource: source,
        rawBodyAvailable: Boolean(req.rawBody),
        contentType: String(req.headers['content-type'] || '')
      });
      return res.sendStatus(401);
    }

    console.info('[WhatsAppWebhook] Signed POST accepted');
    // Acknowledge immediately so Meta retries are avoided on slow downstream processing.
    res.sendStatus(200);

    dispatchWebhookPayload(req.body, nexAssistAuthContext).catch((error) => {
      console.error('Webhook error (async):', error);
    });
  });

  app.post('/webhook', async (req, res) => {
    logWebhookArrival(req, '/webhook');
    // Keep this compatibility endpoint, but apply the same signature
    // validation as the canonical endpoint before reading or processing data.
    try {
      const { secret, source, nexAssistAuthContext } = await resolveWebhookAppSecret(req);
      if (!verifyMetaSignature(req, secret)) {
        console.warn('[WhatsAppWebhook] Compatibility POST rejected: invalid Meta signature', {
          signaturePresent: Boolean(req.headers?.['x-hub-signature-256']),
          appSecretConfigured: Boolean(secret),
          appSecretSource: source,
          rawBodyAvailable: Boolean(req.rawBody),
          contentType: String(req.headers?.['content-type'] || '')
        });
        return res.sendStatus(401);
      }

      const data = req.body;
      console.log('Webhook received:', {
        object: data?.object || 'unknown',
        entries: Array.isArray(data?.entry) ? data.entry.length : 0
      });

      // Acknowledge immediately to keep webhook sender latency low.
      res.sendStatus(200);

      dispatchWebhookPayload(data, nexAssistAuthContext).catch((error) => {
        console.error('Webhook error (async):', error);
      });
      return undefined;
    } catch (error) {
      console.error('[WhatsAppWebhook] Compatibility signature validation failed:', error?.message || error);
      return res.sendStatus(401);
    }
  });
  return {
    processWebhookPayload,
    prepareAutomationDecision,
    normalizeIncomingMessagePayload: extractIncomingMessagePayload
  };
};

module.exports = {
  registerWhatsAppWebhookRoutes,
  verifyMetaSignature
};
