const conversationAutomationStateService = require('./conversationAutomationStateService');
const whatsappService = require('./whatsappService');

const normalizeContext = (context = {}) => ({
  userId: String(context.userId || '').trim(),
  companyId: String(context.companyId || '').trim(),
  conversationId: String(context.conversationId || context.conversation?._id || '').trim(),
  conversation: context.conversation || null,
  publishAutomationUpdate: context.publishAutomationUpdate
});

const buildContextError = (message, status = 403) => {
  const error = new Error(message);
  error.status = status;
  return error;
};

const emitAutomationUpdated = (context, state) => {
  if (typeof context.publishAutomationUpdate !== 'function') return;
  context.publishAutomationUpdate({
    type: 'conversation_automation_updated',
    scope: 'crm',
    timestamp: new Date().toISOString(),
    companyId: context.companyId,
    conversationId: context.conversationId,
    automationStatus: state?.automationStatus || 'disabled',
    automationPausedAt: state?.automationPausedAt || null,
    automationPausedBy: state?.automationPausedBy ? String(state.automationPausedBy) : null,
    automationPauseReason: state?.automationPauseReason || null,
    automationGeneration: Number(state?.automationGeneration || 0)
  });
};

const prepareHumanOutbound = async ({
  context: rawContext,
  stateService = conversationAutomationStateService
} = {}) => {
  const context = normalizeContext(rawContext);
  if (!context.userId || !context.companyId || !context.conversationId) {
    throw buildContextError('A valid authenticated user, company, and conversation are required');
  }
  if (context.conversation?.companyId && String(context.conversation.companyId).trim() !== context.companyId) {
    throw buildContextError('Conversation is outside the authenticated company');
  }

  const currentState = await stateService.getAutomationState({
    conversationId: context.conversationId,
    companyId: context.companyId
  });
  if (!currentState) throw buildContextError('Conversation not found for authenticated company', 404);
  if (currentState.automationStatus !== 'active') return { state: currentState, changed: false };

  const pausedState = await stateService.pauseAutomationIfActive({
    conversationId: context.conversationId,
    companyId: context.companyId,
    userId: context.userId,
    pauseReason: 'Human agent takeover',
    requireNoActiveLease: true
  });
  if (pausedState) {
    emitAutomationUpdated(context, pausedState);
    return { state: pausedState, changed: true };
  }

  const afterRaceState = await stateService.getAutomationState({
    conversationId: context.conversationId,
    companyId: context.companyId
  });
  if (!afterRaceState) throw buildContextError('Conversation no longer belongs to authenticated company', 409);
  if (afterRaceState.automationStatus === 'active') {
    throw buildContextError('Unable to confirm human takeover before outbound send', 409);
  }
  return { state: afterRaceState, changed: false };
};

const createService = ({ provider = whatsappService } = {}) => ({
  prepareHumanOutbound,
  async sendTextMessage({ context, to, text, credentials, options = {}, takeoverPrepared = false, stateService } = {}) {
    if (!takeoverPrepared) await prepareHumanOutbound({ context, ...(stateService ? { stateService } : {}) });
    return provider.sendTextMessage(to, text, credentials, options);
  },
  async sendAutomationTextMessage({ context, to, text, credentials, options = {}, automationAuthorization } = {}) {
    if (!automationAuthorization?.leaseToken || !Number.isSafeInteger(Number(automationAuthorization?.generation))) {
      throw buildContextError('Valid automation authorization is required', 403);
    }
    return provider.sendTextMessage(to, text, credentials, options);
  },
  async sendMediaMessage({ context, to, mediaType, mediaUrl, caption, credentials, options = {}, takeoverPrepared = false, stateService } = {}) {
    if (!takeoverPrepared) await prepareHumanOutbound({ context, ...(stateService ? { stateService } : {}) });
    return provider.sendMediaMessage(to, mediaType, mediaUrl, caption, credentials, options);
  },
  async sendReactionMessage({ context, to, targetMessageId, emoji, credentials, takeoverPrepared = false, stateService } = {}) {
    if (!takeoverPrepared) await prepareHumanOutbound({ context, ...(stateService ? { stateService } : {}) });
    return provider.sendReactionMessage(to, targetMessageId, emoji, credentials);
  },
  async sendTemplateMessage({ context, to, templateName, language, variables, credentials, includeNamespace, components, takeoverPrepared = false, stateService } = {}) {
    if (!takeoverPrepared) await prepareHumanOutbound({ context, ...(stateService ? { stateService } : {}) });
    return provider.sendTemplateMessage(to, templateName, language, variables, credentials, includeNamespace, components);
  },
  async uploadMediaAsset(file, credentials, options) {
    return provider.uploadMediaAsset(file, credentials, options);
  }
});

const service = createService();
service.createService = createService;
service.prepareHumanOutbound = prepareHumanOutbound;

module.exports = service;
