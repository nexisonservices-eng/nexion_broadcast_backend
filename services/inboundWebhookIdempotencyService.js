const crypto = require('crypto');
const mongoose = require('mongoose');
const InboundWebhookEvent = require('../models/InboundWebhookEvent');
const Message = require('../models/Message');

const DEFAULT_LEASE_MS = 2 * 60 * 1000;

class InboundWebhookClaimError extends Error {
  constructor(message, code = 'INBOUND_IDEMPOTENCY_UNAVAILABLE') {
    super(message);
    this.name = 'InboundWebhookClaimError';
    this.code = code;
  }
}

const normalizeObjectId = (value, fieldName) => {
  const normalized = String(value || '').trim();
  if (!mongoose.Types.ObjectId.isValid(normalized)) {
    throw new InboundWebhookClaimError(`Invalid ${fieldName}`, 'INVALID_IDEMPOTENCY_IDENTITY');
  }
  return new mongoose.Types.ObjectId(normalized);
};

const normalizeIdentity = ({ companyId, userId, phoneNumberId, whatsappMessageId }) => {
  const normalizedPhoneNumberId = String(phoneNumberId || '').trim();
  const normalizedMessageId = String(whatsappMessageId || '').trim();
  if (!normalizedPhoneNumberId || !normalizedMessageId) {
    throw new InboundWebhookClaimError(
      'Inbound webhook identity is incomplete',
      'INVALID_IDEMPOTENCY_IDENTITY'
    );
  }
  return {
    companyId: normalizeObjectId(companyId, 'companyId'),
    userId: normalizeObjectId(userId, 'userId'),
    phoneNumberId: normalizedPhoneNumberId,
    whatsappMessageId: normalizedMessageId
  };
};

const getLeaseMs = () => {
  const configured = Number(process.env.WHATSAPP_INBOUND_IDEMPOTENCY_LEASE_MS);
  return Number.isFinite(configured) && configured >= 30_000 && configured <= 30 * 60 * 1000
    ? configured
    : DEFAULT_LEASE_MS;
};

const identityFilter = ({ companyId, phoneNumberId, whatsappMessageId }) => ({
  companyId,
  phoneNumberId,
  whatsappMessageId
});

const claimInboundMessage = async ({
  companyId,
  userId,
  phoneNumberId,
  whatsappMessageId,
  EventModel = InboundWebhookEvent,
  MessageModel = Message
} = {}) => {
  const identity = normalizeIdentity({ companyId, userId, phoneNumberId, whatsappMessageId });
  const filter = identityFilter(identity);

  // Only an account-tagged Message is a confirmed match. Legacy or other-
  // account records are handled as conflicts below because the Message model
  // still has a global whatsappMessageId unique index.
  const existingMessage = await MessageModel.findOne({
    companyId: identity.companyId,
    phoneNumberId: identity.phoneNumberId,
    whatsappMessageId: identity.whatsappMessageId
  }).select('_id').lean();
  if (existingMessage) {
    await EventModel.updateOne(
      { ...filter, status: { $ne: 'processed' } },
      {
        $set: {
          status: 'processed',
          processedAt: new Date(),
          failedAt: null,
          lastErrorCode: ''
        },
        $setOnInsert: {
          companyId: identity.companyId,
          userId: identity.userId,
          phoneNumberId: identity.phoneNumberId,
          whatsappMessageId: identity.whatsappMessageId,
          claimedAt: new Date(),
          processingStartedAt: new Date(),
          leaseExpiresAt: new Date()
        }
      },
      { upsert: true }
    ).catch((error) => {
      // Reconciliation is best effort; the existing Message is still the
      // authoritative duplicate barrier for this delivery.
      if (error?.code !== 11000) throw error;
    });
    return { claimed: false, reason: 'message_already_exists' };
  }

  const conflictingMessage = await MessageModel.findOne({
    companyId: identity.companyId,
    whatsappMessageId: identity.whatsappMessageId,
    phoneNumberId: { $ne: identity.phoneNumberId }
  }).select('_id').lean();
  if (conflictingMessage) {
    return {
      claimed: false,
      reason: 'message_account_conflict',
      reconciliationRequired: true
    };
  }

  const now = new Date();
  const leaseExpiresAt = new Date(now.getTime() + getLeaseMs());
  const claimToken = crypto.randomUUID();
  try {
    const event = await EventModel.create({
      ...identity,
      status: 'processing',
      attemptCount: 1,
      claimedAt: now,
      processingStartedAt: now,
      leaseExpiresAt,
      claimToken
    });
    return { claimed: true, claimToken, event };
  } catch (error) {
    if (error?.code !== 11000) {
      throw new InboundWebhookClaimError(
        'Could not acquire inbound webhook claim',
        'INBOUND_IDEMPOTENCY_CLAIM_FAILED'
      );
    }
  }

  const existing = await EventModel.findOne(filter).select('+claimToken').lean();
  if (!existing) {
    throw new InboundWebhookClaimError(
      'Inbound webhook claim disappeared during acquisition',
      'INBOUND_IDEMPOTENCY_CLAIM_FAILED'
    );
  }
  if (existing.status === 'processed') return { claimed: false, reason: 'already_processed' };
  if (existing.status === 'processing' && new Date(existing.leaseExpiresAt).getTime() > Date.now()) {
    return { claimed: false, reason: 'active_claim' };
  }
  if (existing.status === 'failed') return { claimed: false, reason: 'failed_requires_reconciliation' };

  // An expired lease does not prove that the previous worker stopped. Since
  // the message is absent, replaying the whole workflow could duplicate
  // contact/conversation side effects. Leave it for reconciliation instead.
  const marked = await EventModel.updateOne(
    { ...filter, status: 'processing', leaseExpiresAt: { $lte: new Date() } },
    { $set: { status: 'failed', failedAt: new Date(), lastErrorCode: 'STALE_CLAIM_REQUIRES_RECONCILIATION' } }
  );
  if (marked.modifiedCount) return { claimed: false, reason: 'stale_requires_reconciliation' };
  return { claimed: false, reason: 'active_claim' };
};

const transitionClaim = async ({ identity, claimToken, status, errorCode = '', EventModel = InboundWebhookEvent } = {}) => {
  const normalized = normalizeIdentity({ ...identity });
  const token = String(claimToken || '').trim();
  if (!token) throw new InboundWebhookClaimError('Missing claim token', 'INVALID_CLAIM_TOKEN');
  const now = new Date();
  const update = status === 'processed'
    ? { $set: { status, processedAt: now, failedAt: null, lastErrorCode: '' } }
    : { $set: { status: 'failed', failedAt: now, lastErrorCode: String(errorCode || 'INBOUND_PROCESSING_FAILED').slice(0, 120) } };
  const result = await EventModel.updateOne(
    { ...identityFilter(normalized), status: 'processing', claimToken: token },
    update
  );
  if (!result.modifiedCount) {
    throw new InboundWebhookClaimError('Inbound webhook claim is no longer owned', 'CLAIM_OWNERSHIP_LOST');
  }
  return true;
};

const markProcessed = (args) => transitionClaim({ ...args, status: 'processed' });
const markFailed = ({ errorCode, ...args }) => transitionClaim({ ...args, status: 'failed', errorCode });

const extendLease = async ({ identity, claimToken, EventModel = InboundWebhookEvent } = {}) => {
  const normalized = normalizeIdentity({ ...identity });
  const result = await EventModel.updateOne(
    { ...identityFilter(normalized), status: 'processing', claimToken: String(claimToken || '').trim() },
    { $set: { leaseExpiresAt: new Date(Date.now() + getLeaseMs()) } }
  );
  if (!result.modifiedCount) throw new InboundWebhookClaimError('Inbound webhook claim is no longer owned', 'CLAIM_OWNERSHIP_LOST');
  return true;
};

module.exports = {
  claimInboundMessage,
  markProcessed,
  markFailed,
  extendLease,
  InboundWebhookClaimError,
  DEFAULT_LEASE_MS
};
