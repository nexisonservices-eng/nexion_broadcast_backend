const mongoose = require('mongoose');

const AutomationSendAttemptSchema = new mongoose.Schema({
  companyId: { type: mongoose.Schema.Types.ObjectId, ref: 'company', required: true, index: true },
  phoneNumberId: { type: String, required: true, trim: true, index: true },
  conversationId: { type: mongoose.Schema.Types.ObjectId, ref: 'Conversation', required: true, index: true },
  inboundMessageId: { type: String, required: true, trim: true },
  status: { type: String, enum: ['processing', 'sent', 'failed', 'ambiguous'], required: true, default: 'processing', index: true },
  claimToken: { type: String, required: true, select: false },
  automationGeneration: { type: Number, required: true },
  providerMessageId: { type: String, default: '' },
  lastErrorCode: { type: String, default: '' },
  createdAt: { type: Date, default: Date.now },
  updatedAt: { type: Date, default: Date.now }
}, { collection: 'nexa_assist_automation_send_attempts' });

AutomationSendAttemptSchema.index(
  { companyId: 1, phoneNumberId: 1, inboundMessageId: 1 },
  { unique: true, name: 'automation_send_identity_unique' }
);

module.exports = mongoose.models.AutomationSendAttempt || mongoose.model('AutomationSendAttempt', AutomationSendAttemptSchema);
