const crypto = require('crypto');
const mongoose = require('mongoose');
const Conversation = require('../models/Conversation');

const DEFAULT_LEASE_TTL_MS = 30_000;
const MIN_LEASE_TTL_MS = 1_000;
const MAX_LEASE_TTL_MS = 5 * 60_000;

class ConversationAutomationLeaseError extends Error {
  constructor(code, message, status = 400) {
    super(message);
    this.name = 'ConversationAutomationLeaseError';
    this.code = code;
    this.status = status;
  }
}

const normalizeObjectId = (value, fieldName) => {
  const normalized = String(value || '').trim();
  if (!normalized || !mongoose.Types.ObjectId.isValid(normalized)) {
    throw new ConversationAutomationLeaseError(
      `INVALID_${String(fieldName).toUpperCase()}`,
      `${fieldName} must be a valid ObjectId`
    );
  }
  return normalized;
};

const normalizeGeneration = (value) => {
  const generation = Number(value);
  if (!Number.isSafeInteger(generation) || generation < 0) {
    throw new ConversationAutomationLeaseError(
      'INVALID_AUTOMATION_GENERATION',
      'automationGeneration must be a non-negative integer'
    );
  }
  return generation;
};

const normalizeTtl = (value) => {
  if (value === undefined || value === null || value === '') return DEFAULT_LEASE_TTL_MS;
  const ttl = Number(value);
  if (!Number.isFinite(ttl) || ttl < MIN_LEASE_TTL_MS || ttl > MAX_LEASE_TTL_MS) {
    throw new ConversationAutomationLeaseError(
      'INVALID_LEASE_TTL',
      `leaseTtlMs must be between ${MIN_LEASE_TTL_MS} and ${MAX_LEASE_TTL_MS}`
    );
  }
  return Math.floor(ttl);
};

const getContext = ({ conversationId, companyId, automationGeneration, ConversationModel = Conversation } = {}) => ({
  ConversationModel,
  conversationId: normalizeObjectId(conversationId, 'conversationId'),
  companyId: normalizeObjectId(companyId, 'companyId'),
  automationGeneration: normalizeGeneration(automationGeneration)
});

const execute = async (ConversationModel, filter, update) => {
  const query = ConversationModel.findOneAndUpdate(filter, update, {
    new: true,
    runValidators: true
  });
  return typeof query?.lean === 'function' ? query.lean() : query;
};

const leaseProjection = (conversation, token = null) => {
  if (!conversation) return null;
  return {
    conversationId: conversation._id,
    companyId: conversation.companyId,
    leaseToken: token || conversation.automationLeaseToken,
    leaseExpiresAt: conversation.automationLeaseExpiresAt || null,
    automationGeneration: Number(conversation.automationGeneration || 0),
    automationLeaseGeneration: Number(conversation.automationLeaseGeneration ?? -1)
  };
};

const acquireAutomationLease = async ({
  conversationId,
  companyId,
  automationGeneration,
  leaseTtlMs,
  ConversationModel = Conversation,
  now = new Date(),
  tokenFactory = () => crypto.randomUUID()
} = {}) => {
  const context = getContext({ conversationId, companyId, automationGeneration, ConversationModel });
  const ttl = normalizeTtl(leaseTtlMs);
  const token = String(tokenFactory() || '').trim();
  if (!token) throw new ConversationAutomationLeaseError('LEASE_TOKEN_FAILURE', 'Unable to create lease token', 500);
  const expiresAt = new Date(now.getTime() + ttl);

  const conversation = await execute(context.ConversationModel, {
    _id: context.conversationId,
    companyId: context.companyId,
    automationStatus: 'active',
    automationGeneration: context.automationGeneration,
    $or: [
      { automationLeaseToken: null },
      { automationLeaseToken: { $exists: false } },
      { automationLeaseExpiresAt: null },
      { automationLeaseExpiresAt: { $exists: false } },
      { automationLeaseExpiresAt: { $lte: now } }
    ]
  }, {
    $set: {
      automationLeaseToken: token,
      automationLeaseExpiresAt: expiresAt,
      automationLeaseGeneration: context.automationGeneration
    }
  });

  return leaseProjection(conversation, conversation ? token : null);
};

const validateAutomationLease = async ({
  conversationId,
  companyId,
  automationGeneration,
  leaseToken,
  ConversationModel = Conversation,
  now = new Date()
} = {}) => {
  const context = getContext({ conversationId, companyId, automationGeneration, ConversationModel });
  const normalizedToken = String(leaseToken || '').trim();
  if (!normalizedToken) throw new ConversationAutomationLeaseError('INVALID_LEASE_TOKEN', 'leaseToken is required');
  const conversation = await (async () => {
    const query = context.ConversationModel.findOne({
      _id: context.conversationId,
      companyId: context.companyId,
      automationStatus: 'active',
      automationGeneration: context.automationGeneration,
      automationLeaseGeneration: context.automationGeneration,
      automationLeaseToken: normalizedToken,
      automationLeaseExpiresAt: { $gt: now }
    });
    return typeof query?.lean === 'function' ? query.lean() : query;
  })();
  return Boolean(conversation);
};

const releaseAutomationLease = async ({
  conversationId,
  companyId,
  automationGeneration,
  leaseToken,
  ConversationModel = Conversation
} = {}) => {
  const context = getContext({ conversationId, companyId, automationGeneration, ConversationModel });
  const normalizedToken = String(leaseToken || '').trim();
  if (!normalizedToken) throw new ConversationAutomationLeaseError('INVALID_LEASE_TOKEN', 'leaseToken is required');
  const conversation = await execute(context.ConversationModel, {
    _id: context.conversationId,
    companyId: context.companyId,
    automationGeneration: context.automationGeneration,
    automationLeaseGeneration: context.automationGeneration,
    automationLeaseToken: normalizedToken
  }, {
    $set: {
      automationLeaseToken: null,
      automationLeaseExpiresAt: null,
      automationLeaseGeneration: null
    }
  });
  return Boolean(conversation);
};

const renewAutomationLease = async ({
  conversationId,
  companyId,
  automationGeneration,
  leaseToken,
  leaseTtlMs,
  ConversationModel = Conversation,
  now = new Date()
} = {}) => {
  const context = getContext({ conversationId, companyId, automationGeneration, ConversationModel });
  const ttl = normalizeTtl(leaseTtlMs);
  const normalizedToken = String(leaseToken || '').trim();
  if (!normalizedToken) {
    throw new ConversationAutomationLeaseError('INVALID_LEASE_TOKEN', 'leaseToken is required');
  }

  const result = await context.ConversationModel.updateOne(
    {
      _id: context.conversationId,
      companyId: context.companyId,
      automationStatus: 'active',
      automationGeneration: context.automationGeneration,
      automationLeaseGeneration: context.automationGeneration,
      automationLeaseToken: normalizedToken,
      automationLeaseExpiresAt: { $gt: now }
    },
    { $set: { automationLeaseExpiresAt: new Date(now.getTime() + ttl) } }
  );
  return Number(result?.modifiedCount || result?.nModified || 0) > 0;
};

module.exports = {
  DEFAULT_LEASE_TTL_MS,
  MIN_LEASE_TTL_MS,
  MAX_LEASE_TTL_MS,
  ConversationAutomationLeaseError,
  acquireAutomationLease,
  validateAutomationLease,
  releaseAutomationLease,
  renewAutomationLease
};
