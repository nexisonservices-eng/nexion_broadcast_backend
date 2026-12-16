const mongoose = require('mongoose');
const Conversation = require('../models/Conversation');

const AUTOMATION_STATUSES = new Set(['disabled', 'active', 'paused']);
const MAX_PAUSE_REASON_LENGTH = 200;

class ConversationAutomationStateError extends Error {
  constructor(code, message, status = 400) {
    super(message);
    this.name = 'ConversationAutomationStateError';
    this.code = code;
    this.status = status;
  }
}

const normalizeRequiredObjectId = (value, fieldName) => {
  const normalized = String(value || '').trim();
  if (!normalized || !mongoose.Types.ObjectId.isValid(normalized)) {
    throw new ConversationAutomationStateError(
      `INVALID_${String(fieldName || '').toUpperCase()}`,
      `${fieldName} must be a valid ObjectId`,
    );
  }
  return normalized;
};

const normalizeOptionalUserId = (value) => {
  if (value === undefined || value === null || String(value).trim() === '') return null;
  return normalizeRequiredObjectId(value, 'userId');
};

const normalizePauseReason = (value) => {
  if (value === undefined || value === null || String(value).trim() === '') return null;
  if (typeof value !== 'string') {
    throw new ConversationAutomationStateError(
      'INVALID_PAUSE_REASON',
      'pauseReason must be a string',
    );
  }
  const normalized = value.trim();
  if (normalized.length > MAX_PAUSE_REASON_LENGTH) {
    throw new ConversationAutomationStateError(
      'INVALID_PAUSE_REASON',
      `pauseReason must be ${MAX_PAUSE_REASON_LENGTH} characters or fewer`,
    );
  }
  return normalized || null;
};

const stateProjection = (conversation) => {
  if (!conversation) return null;
  return {
    conversationId: conversation._id,
    companyId: conversation.companyId,
    automationStatus: conversation.automationStatus || 'disabled',
    automationPausedAt: conversation.automationPausedAt || null,
    automationPausedBy: conversation.automationPausedBy || null,
    automationPauseReason: conversation.automationPauseReason || null,
    automationGeneration: Number(conversation.automationGeneration || 0),
  };
};

const findConversation = async (ConversationModel, filter) => {
  const query = ConversationModel.findOne(filter);
  return typeof query?.lean === 'function' ? query.lean() : query;
};

const updateConversation = async (ConversationModel, filter, update) => {
  const query = ConversationModel.findOneAndUpdate(filter, update, {
    new: true,
    runValidators: true,
  });
  return typeof query?.lean === 'function' ? query.lean() : query;
};

const getContext = ({ conversationId, companyId, ConversationModel = Conversation } = {}) => ({
  ConversationModel,
  conversationId: normalizeRequiredObjectId(conversationId, 'conversationId'),
  companyId: normalizeRequiredObjectId(companyId, 'companyId'),
});

const getAutomationState = async (options = {}) => {
  const { ConversationModel, conversationId, companyId } = getContext(options);
  const conversation = await findConversation(ConversationModel, {
    _id: conversationId,
    companyId,
  });
  return stateProjection(conversation);
};

const transitionAutomationState = async ({
  status,
  conversationId,
  companyId,
  userId,
  pauseReason,
  requiredCurrentStatus,
  requireNoActiveLease = false,
  ConversationModel = Conversation,
} = {}) => {
  if (!AUTOMATION_STATUSES.has(status)) {
    throw new ConversationAutomationStateError('INVALID_AUTOMATION_STATUS', 'Invalid automation status');
  }

  const context = getContext({ conversationId, companyId, ConversationModel });
  const normalizedUserId = status === 'paused' ? normalizeOptionalUserId(userId) : null;
  const normalizedReason = status === 'paused' ? normalizePauseReason(pauseReason) : null;
  const update = {
    $set: {
      automationStatus: status,
      automationPausedAt: status === 'paused' ? new Date() : null,
      automationPausedBy: normalizedUserId,
      automationPauseReason: normalizedReason,
      automationLeaseToken: null,
      automationLeaseExpiresAt: null,
      automationLeaseGeneration: null,
    },
    $inc: { automationGeneration: 1 },
  };

  const filter = {
    _id: context.conversationId,
    companyId: context.companyId,
    ...(requiredCurrentStatus ? { automationStatus: requiredCurrentStatus } : {}),
    ...(requireNoActiveLease ? {
      $or: [
        { automationLeaseToken: null },
        { automationLeaseToken: { $exists: false } },
        { automationLeaseExpiresAt: null },
        { automationLeaseExpiresAt: { $exists: false } },
        { automationLeaseExpiresAt: { $lte: new Date() } }
      ]
    } : {})
  };
  const conversation = await updateConversation(ConversationModel, filter, update);

  return stateProjection(conversation);
};

const pauseAutomation = (options = {}) =>
  transitionAutomationState({ ...options, status: 'paused' });

const pauseAutomationIfActive = (options = {}) =>
  transitionAutomationState({ ...options, status: 'paused', requiredCurrentStatus: 'active' });

const resumeAutomation = (options = {}) =>
  transitionAutomationState({ ...options, status: 'active' });

const disableAutomation = (options = {}) =>
  transitionAutomationState({ ...options, status: 'disabled' });

module.exports = {
  AUTOMATION_STATUSES,
  MAX_PAUSE_REASON_LENGTH,
  ConversationAutomationStateError,
  getAutomationState,
  pauseAutomation,
  pauseAutomationIfActive,
  resumeAutomation,
  disableAutomation,
};
