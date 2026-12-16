const mongoose = require('mongoose');

const InboundWebhookEventSchema = new mongoose.Schema(
  {
    companyId: {
      type: mongoose.Schema.Types.ObjectId,
      ref: 'company',
      required: true,
      index: true
    },
    userId: {
      type: mongoose.Schema.Types.ObjectId,
      ref: 'User',
      required: true,
      index: true
    },
    phoneNumberId: { type: String, required: true, trim: true, index: true },
    whatsappMessageId: { type: String, required: true, trim: true },
    status: {
      type: String,
      enum: ['processing', 'processed', 'failed'],
      required: true,
      default: 'processing',
      index: true
    },
    attemptCount: { type: Number, required: true, default: 1, min: 1 },
    claimedAt: { type: Date, required: true, default: Date.now },
    processingStartedAt: { type: Date, required: true, default: Date.now },
    processedAt: { type: Date, default: null },
    failedAt: { type: Date, default: null },
    lastErrorCode: { type: String, default: '' },
    leaseExpiresAt: { type: Date, required: true, index: true },
    claimToken: { type: String, required: true, select: false }
  },
  { timestamps: true, collection: 'inbound_webhook_events' }
);

InboundWebhookEventSchema.index(
  { companyId: 1, phoneNumberId: 1, whatsappMessageId: 1 },
  { unique: true, name: 'inbound_webhook_identity_unique' }
);
InboundWebhookEventSchema.index({ status: 1, leaseExpiresAt: 1 });

module.exports = mongoose.models.InboundWebhookEvent ||
  mongoose.model('InboundWebhookEvent', InboundWebhookEventSchema);
