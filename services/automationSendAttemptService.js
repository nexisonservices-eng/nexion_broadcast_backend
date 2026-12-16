const crypto = require('crypto');
const AutomationSendAttempt = require('../models/AutomationSendAttempt');

const UNIQUE_IDENTITY_INDEX_NAME = 'automation_send_identity_unique';
const UNIQUE_IDENTITY_FIELDS = ['companyId', 'phoneNumberId', 'inboundMessageId'];

const identity = ({ companyId, phoneNumberId, inboundMessageId }) => ({ companyId, phoneNumberId, inboundMessageId });

const hasUniqueIdentityIndex = async (AttemptModel = AutomationSendAttempt) => {
  if (!AttemptModel?.collection || typeof AttemptModel.collection.indexes !== 'function') return false;
  let indexes;
  try {
    indexes = await AttemptModel.collection.indexes();
  } catch (_error) {
    return false;
  }
  return indexes.some((index) => {
    if (index?.unique !== true || index?.name !== UNIQUE_IDENTITY_INDEX_NAME) return false;
    const fields = Object.keys(index.key || {});
    return fields.length === UNIQUE_IDENTITY_FIELDS.length &&
      UNIQUE_IDENTITY_FIELDS.every((field, position) => fields[position] === field && index.key[field] === 1);
  });
};

const claim = async ({ companyId, phoneNumberId, conversationId, inboundMessageId, automationGeneration, AttemptModel = AutomationSendAttempt } = {}) => {
  const filter = identity({ companyId, phoneNumberId, inboundMessageId });
  if (!(await hasUniqueIdentityIndex(AttemptModel))) {
    return { claimed: false, reason: 'unique_index_unavailable', attempt: null };
  }
  const claimToken = crypto.randomUUID();
  try {
    const attempt = await AttemptModel.create({ ...filter, conversationId, automationGeneration, claimToken, status: 'processing' });
    return { claimed: true, claimToken, attempt };
  } catch (error) {
    if (error?.code !== 11000) throw error;
  }
  const existingQuery = AttemptModel.findOne(filter).select('+claimToken');
  const existing = typeof existingQuery?.lean === 'function' ? await existingQuery.lean() : await existingQuery;
  return { claimed: false, reason: existing?.status || 'existing_attempt', attempt: existing || null };
};

const transition = async ({ identity: rawIdentity, claimToken, status, providerMessageId = '', errorCode = '', AttemptModel = AutomationSendAttempt } = {}) => {
  const result = await AttemptModel.updateOne(
    { ...rawIdentity, status: 'processing', claimToken: String(claimToken || '') },
    { $set: { status, providerMessageId: String(providerMessageId || ''), lastErrorCode: String(errorCode || '').slice(0, 120), updatedAt: new Date() } }
  );
  return Boolean(result?.modifiedCount);
};

module.exports = {
  UNIQUE_IDENTITY_INDEX_NAME,
  UNIQUE_IDENTITY_FIELDS,
  hasUniqueIdentityIndex,
  claim,
  markSent: (args) => transition({ ...args, status: 'sent' }),
  markFailed: (args) => transition({ ...args, status: 'failed' }),
  markAmbiguous: (args) => transition({ ...args, status: 'ambiguous' })
};
