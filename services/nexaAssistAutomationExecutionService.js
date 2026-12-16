const Message = require('../models/Message');
const Conversation = require('../models/Conversation');
const Contact = require('../models/Contact');
const whatsappOutboundApplicationService = require('./whatsappOutboundApplicationService');
const leaseService = require('./conversationAutomationLeaseService');
const attemptService = require('./automationSendAttemptService');
const globalSettingsService = require('./nexaAssistGlobalSettingsService');
const { getWhatsAppMessagingPolicy } = require('./whatsappOutreach/policy');

const MAX_AUTOMATED_ANSWER_LENGTH = 4096;
const CUSTOMER_FALLBACK_MESSAGE = 'Thank you for your message! Our team will connect with you within 24 hours to assist you. 😊';
const DEFAULT_RENEWAL_INTERVAL_MS = Math.floor(leaseService.DEFAULT_LEASE_TTL_MS / 3);
const MAX_RENEWAL_INTERVAL_MS = Math.floor(leaseService.DEFAULT_LEASE_TTL_MS / 2);
const DEFAULT_AUTOMATION_PROVIDER_TIMEOUT_MS = leaseService.DEFAULT_LEASE_TTL_MS - 5_000;

class AutomationExecutionError extends Error {
  constructor(code, message, status = 400) {
    super(message);
    this.name = 'AutomationExecutionError';
    this.code = code;
    this.status = status;
  }
}

const enabled = (env = process.env) => String(env.NEXA_ASSIST_AUTOMATED_SENDING_ENABLED || '').trim().toLowerCase() === 'true';
const dryRun = (env = process.env) => String(env.NEXA_ASSIST_AUTOMATED_SENDING_DRY_RUN || '').trim().toLowerCase() === 'true';

const createAutomationExecutionService = ({
  OutboundService = whatsappOutboundApplicationService,
  LeaseService = leaseService,
  AttemptService = attemptService,
  GlobalSettingsService = globalSettingsService,
  MessageModel = Message,
  ConversationModel = Conversation,
  ContactModel = Contact,
  env = process.env
} = {}) => ({
  async execute({
    companyId,
    userId,
    phoneNumberId,
    credentials,
    conversation,
    to,
    inboundMessageId,
    automationGeneration,
    leaseToken,
    answer,
    evidence,
    confidence = 'low',
    useFallback = false,
    fallbackReason = '',
    publishRealtimeEvent
  } = {}) {
    const normalizedCompanyId = String(companyId || '').trim();
    const normalizedUserId = String(userId || '').trim();
    const normalizedPhoneNumberId = String(phoneNumberId || '').trim();
    const normalizedConversationId = String(conversation?._id || '').trim();
    const normalizedInboundMessageId = String(inboundMessageId || '').trim();
    const normalizedAnswer = useFallback ? CUSTOMER_FALLBACK_MESSAGE : String(answer || '').trim();
    if (!enabled(env)) return { status: 'skipped', reason: 'automated_sending_master_switch_disabled' };
    if (!normalizedCompanyId || !normalizedUserId || !normalizedPhoneNumberId || !normalizedConversationId || !normalizedInboundMessageId) {
      return { status: 'skipped', reason: 'trusted_execution_context_missing' };
    }
    if (!normalizedAnswer || normalizedAnswer.length > MAX_AUTOMATED_ANSWER_LENGTH || (!useFallback && (!Array.isArray(evidence) || evidence.length === 0))) {
      return { status: 'skipped', reason: 'grounded_answer_required' };
    }
    if (String(conversation?.companyId || '') !== normalizedCompanyId || String(conversation?.userId || '') !== normalizedUserId) {
      return { status: 'skipped', reason: 'conversation_identity_mismatch' };
    }
    if (String(credentials?.phoneNumberId || '').trim() !== normalizedPhoneNumberId) {
      return { status: 'skipped', reason: 'whatsapp_account_identity_mismatch' };
    }

    if (!(await GlobalSettingsService.isGlobalAutoMessageEnabled({ companyId: normalizedCompanyId }))) {
      return { status: 'skipped', reason: 'company_automatic_replies_disabled' };
    }

    const validLease = await LeaseService.validateAutomationLease({
      conversationId: normalizedConversationId,
      companyId: normalizedCompanyId,
      automationGeneration,
      leaseToken
    });
    if (!validLease) return { status: 'skipped', reason: 'stale_or_expired_automation_lease' };

    const contact = await ContactModel.findOne({ _id: conversation.contactId, companyId: normalizedCompanyId });
    if (!contact) return { status: 'skipped', reason: 'contact_not_found_for_company' };
    const policy = getWhatsAppMessagingPolicy(contact, {
      conversationLastInboundMessageAt: conversation.lastMessageTime || null
    });
    if (!policy.freeformAllowed) return { status: 'skipped', reason: policy.optedOut ? 'contact_opted_out' : 'whatsapp_service_window_closed', policy };

    const attemptIdentity = { companyId: normalizedCompanyId, phoneNumberId: normalizedPhoneNumberId, inboundMessageId: normalizedInboundMessageId };
    const claim = await AttemptService.claim({
      ...attemptIdentity,
      conversationId: normalizedConversationId,
      automationGeneration
    });
    if (!claim.claimed) return { status: 'skipped', reason: `send_attempt_${claim.reason}` };

    // Recheck after the idempotency claim so disabling the company setting
    // cannot leave already-prepared work at the provider boundary.
    if (!(await GlobalSettingsService.isGlobalAutoMessageEnabled({ companyId: normalizedCompanyId }))) {
      await AttemptService.markFailed({ identity: attemptIdentity, claimToken: claim.claimToken, errorCode: 'GLOBAL_AUTO_MESSAGE_DISABLED' });
      return { status: 'skipped', reason: 'company_automatic_replies_disabled' };
    }

    if (dryRun(env)) {
      let previewMessage;
      try {
        previewMessage = await MessageModel.create({
          userId: normalizedUserId,
          companyId: normalizedCompanyId,
          conversationId: normalizedConversationId,
          sender: 'bot',
          senderRole: 'bot',
          senderName: 'Nexa Assist',
          text: normalizedAnswer,
          phoneNumberId: normalizedPhoneNumberId,
          whatsappContextMessageId: normalizedInboundMessageId,
          status: 'pending',
          timestamp: new Date(),
          contentPayload: {
            source: 'nexa_assist',
            confidence: String(confidence || 'low'),
            ...(useFallback ? { fallback: true, fallbackReason: String(fallbackReason || 'recoverable_answer_generation_failure').slice(0, 120) } : {}),
            dryRun: true,
            deliveryStatus: 'preview_not_sent'
          }
        });
      } catch (_error) {
        await AttemptService.markFailed({ identity: attemptIdentity, claimToken: claim.claimToken, errorCode: 'DRY_RUN_PREVIEW_PERSISTENCE_FAILED' });
        return { status: 'failed', reason: 'dry_run_preview_persistence_failed' };
      }

      // The attempt remains terminal for this inbound message, while the
      // explicit preview metadata makes clear that no provider delivery took
      // place. A webhook retry therefore cannot create another preview.
      await AttemptService.markFailed({ identity: attemptIdentity, claimToken: claim.claimToken, errorCode: 'DRY_RUN_PREVIEW' });
      try {
        await ConversationModel.updateOne(
          { _id: normalizedConversationId, companyId: normalizedCompanyId },
          {
            $set: {
              lastMessageTime: previewMessage.timestamp,
              lastMessage: normalizedAnswer,
              lastMessageFrom: 'agent',
              lastMessageWhatsappMessageId: '',
              lastMessageStatus: 'preview_not_sent'
            }
          }
        );
      } catch (_error) {
        return { status: 'preview_persisted_partial', reason: 'conversation_preview_update_failed', message: previewMessage, providerMessageId: null };
      }
      if (typeof publishRealtimeEvent === 'function') {
        publishRealtimeEvent({ type: 'new_message', conversationId: normalizedConversationId, message: previewMessage.toObject ? previewMessage.toObject() : previewMessage });
      }
      return { status: 'previewed', reason: 'dry_run_preview', decision: 'would_send', message: previewMessage, providerMessageId: null };
    }

    if (typeof LeaseService.renewAutomationLease !== 'function') {
      await AttemptService.markFailed({ identity: attemptIdentity, claimToken: claim.claimToken, errorCode: 'LEASE_RENEWAL_UNAVAILABLE' });
      return { status: 'skipped', reason: 'lease_renewal_unavailable' };
    }

    const configuredRenewalInterval = Number(env.NEXA_ASSIST_AUTOMATION_LEASE_RENEWAL_MS);
    const renewalIntervalMs = Number.isFinite(configuredRenewalInterval) && configuredRenewalInterval > 0
      ? Math.max(100, Math.min(Math.floor(configuredRenewalInterval), MAX_RENEWAL_INTERVAL_MS))
      : DEFAULT_RENEWAL_INTERVAL_MS;
    const configuredProviderTimeout = Number(env.NEXA_ASSIST_AUTOMATION_PROVIDER_TIMEOUT_MS);
    const providerTimeoutMs = Number.isFinite(configuredProviderTimeout) && configuredProviderTimeout > 0
      ? Math.max(100, Math.min(Math.floor(configuredProviderTimeout), DEFAULT_AUTOMATION_PROVIDER_TIMEOUT_MS))
      : DEFAULT_AUTOMATION_PROVIDER_TIMEOUT_MS;
    let renewalFailed = false;
    let renewalInFlight = false;
    const renewalTimer = setInterval(async () => {
      if (renewalInFlight || renewalFailed) return;
      renewalInFlight = true;
      try {
        const renewed = await LeaseService.renewAutomationLease({
          conversationId: normalizedConversationId,
          companyId: normalizedCompanyId,
          automationGeneration,
          leaseToken
        });
        if (!renewed) renewalFailed = true;
      } catch (_error) {
        renewalFailed = true;
      } finally {
        renewalInFlight = false;
      }
    }, renewalIntervalMs);
    if (typeof renewalTimer.unref === 'function') renewalTimer.unref();

    let providerResult;
    try {
      // This is the last application-level gate before the provider call.
      // A disabled setting always wins over conversation-level active state.
      if (!(await GlobalSettingsService.isGlobalAutoMessageEnabled({ companyId: normalizedCompanyId }))) {
        clearInterval(renewalTimer);
        await AttemptService.markFailed({ identity: attemptIdentity, claimToken: claim.claimToken, errorCode: 'GLOBAL_AUTO_MESSAGE_DISABLED' });
        return { status: 'skipped', reason: 'company_automatic_replies_disabled' };
      }
      providerResult = await OutboundService.sendAutomationTextMessage({
        context: { companyId: normalizedCompanyId, conversationId: normalizedConversationId },
        to,
        text: normalizedAnswer,
        credentials,
        options: { timeout: providerTimeoutMs, whatsappContextMessageId: normalizedInboundMessageId },
        automationAuthorization: { leaseToken, generation: Number(automationGeneration) }
      });
    } catch (_error) {
      clearInterval(renewalTimer);
      if (renewalFailed) {
        await AttemptService.markAmbiguous({ identity: attemptIdentity, claimToken: claim.claimToken, errorCode: 'LEASE_LOST_DURING_PROVIDER_CALL' });
        return { status: 'ambiguous', reason: 'lease_lost_during_provider_call' };
      }
      await AttemptService.markFailed({ identity: attemptIdentity, claimToken: claim.claimToken, errorCode: 'AUTOMATION_PROVIDER_EXCEPTION' });
      return { status: 'failed', reason: 'provider_exception' };
    }
    clearInterval(renewalTimer);
    if (!providerResult?.success) {
      if (renewalFailed) {
        await AttemptService.markAmbiguous({ identity: attemptIdentity, claimToken: claim.claimToken, errorCode: 'LEASE_LOST_DURING_PROVIDER_CALL' });
        return { status: 'ambiguous', reason: 'lease_lost_during_provider_call' };
      }
      await AttemptService.markFailed({ identity: attemptIdentity, claimToken: claim.claimToken, errorCode: 'AUTOMATION_PROVIDER_REJECTED' });
      return { status: 'failed', reason: 'provider_rejected' };
    }

    const providerMessageId = String(providerResult?.data?.messages?.[0]?.id || providerResult?.data?.messageId || '').trim();
    const leaseStillValid = await LeaseService.validateAutomationLease({
      conversationId: normalizedConversationId,
      companyId: normalizedCompanyId,
      automationGeneration,
      leaseToken
    });
    if (renewalFailed || !leaseStillValid) {
      await AttemptService.markAmbiguous({ identity: attemptIdentity, claimToken: claim.claimToken, providerMessageId, errorCode: renewalFailed ? 'LEASE_LOST_DURING_PROVIDER_CALL' : 'LEASE_CHANGED_AFTER_PROVIDER_SUCCESS' });
      return { status: 'ambiguous', reason: renewalFailed ? 'lease_lost_during_provider_call' : 'lease_changed_after_provider_success', providerMessageId: providerMessageId || null };
    }

    let message;
    try {
      message = await MessageModel.create({
        userId: normalizedUserId,
        companyId: normalizedCompanyId,
        conversationId: normalizedConversationId,
        sender: 'bot',
        senderRole: 'bot',
        senderName: 'Nexa Assist',
        text: normalizedAnswer,
        whatsappMessageId: providerMessageId || undefined,
        phoneNumberId: normalizedPhoneNumberId,
        whatsappContextMessageId: normalizedInboundMessageId,
        status: 'sent',
        sentAt: new Date(),
        timestamp: new Date(),
        contentPayload: {
          source: 'nexa_assist',
          confidence: String(confidence || 'low'),
          ...(useFallback ? { fallback: true, fallbackReason: String(fallbackReason || 'recoverable_answer_generation_failure').slice(0, 120) } : {})
        }
      });
    } catch (_error) {
      await AttemptService.markAmbiguous({ identity: attemptIdentity, claimToken: claim.claimToken, providerMessageId, errorCode: 'MESSAGE_PERSISTENCE_AFTER_PROVIDER_SUCCESS' });
      return { status: 'ambiguous', reason: 'message_persistence_after_provider_success', providerMessageId: providerMessageId || null };
    }

    await AttemptService.markSent({ identity: attemptIdentity, claimToken: claim.claimToken, providerMessageId });
    try {
      await ConversationModel.updateOne(
        { _id: normalizedConversationId, companyId: normalizedCompanyId },
        { $set: { lastMessageTime: message.timestamp, lastMessage: normalizedAnswer, lastMessageFrom: 'agent', lastMessageWhatsappMessageId: providerMessageId, lastMessageStatus: 'sent' } }
      );
    } catch (_error) {
      return { status: 'sent_persisted_partial', message, providerMessageId: providerMessageId || null };
    }
    if (typeof publishRealtimeEvent === 'function') {
      publishRealtimeEvent({ type: 'new_message', conversationId: normalizedConversationId, message: message.toObject ? message.toObject() : message });
    }
    return { status: 'sent', message, providerMessageId: providerMessageId || null };
  }
});

const service = createAutomationExecutionService();
service.createAutomationExecutionService = createAutomationExecutionService;
service.MAX_AUTOMATED_ANSWER_LENGTH = MAX_AUTOMATED_ANSWER_LENGTH;
service.CUSTOMER_FALLBACK_MESSAGE = CUSTOMER_FALLBACK_MESSAGE;
createAutomationExecutionService.CUSTOMER_FALLBACK_MESSAGE = CUSTOMER_FALLBACK_MESSAGE;
module.exports = service;
