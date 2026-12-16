const mongoose = require('mongoose');

const MessageSchema = new mongoose.Schema({
  userId: { type: mongoose.Schema.Types.ObjectId, ref: 'User', required: true, index: true },
  companyId: { type: mongoose.Schema.Types.ObjectId, ref: 'company', index: true },
  conversationId: { 
    type: mongoose.Schema.Types.ObjectId, 
    ref: 'Conversation', 
    required: true,
    index: true
  },
  sender: { type: String, enum: ['contact', 'agent', 'bot', 'system'], required: true },
  senderRole: { type: String, enum: ['admin', 'agent', 'bot', 'system', 'contact'], default: 'agent' },
  senderName: String,
  senderId: { type: mongoose.Schema.Types.ObjectId, ref: 'User' },
  text: String,
  attachments: { type: [mongoose.Schema.Types.Mixed], default: [] },
  mediaUrl: String,
  mediaType: { type: String, enum: ['image', 'video', 'audio', 'document', 'sticker'] },
  mediaCaption: String,
  mediaId: String,
  mimeType: String,
  mediaPipelineRequestId: { type: String, index: true },
  attachment: {
    storageProvider: { type: String, default: 'cloudinary' },
    direction: { type: String, enum: ['sent', 'received'], default: 'sent' },
    username: String,
    folder: String,
    publicId: String,
    resourceType: { type: String, enum: ['image', 'video', 'raw', 'auto'], default: 'image' },
    fileCategory: { type: String, enum: ['image', 'audio', 'document'], default: undefined },
    mimeType: String,
    originalFileName: String,
    extension: String,
    bytes: { type: Number, default: 0 },
    width: { type: Number, default: null },
    height: { type: Number, default: null },
    pages: { type: Number, default: null },
    secureUrl: String,
    sender: String,
    recipient: String,
    uploadedAt: { type: Date, default: Date.now },
    deletedAt: { type: Date, default: null },
    deletedBy: { type: mongoose.Schema.Types.ObjectId, ref: 'User', default: null }
  },
  status: { 
    type: String, 
    enum: ['sent', 'delivered', 'read', 'failed', 'received', 'pending'], 
    default: 'sent',
    index: true
  },
  sentAt: { type: Date, default: null },
  deliveredAt: { type: Date, default: null },
  readAt: { type: Date, default: null },
  failedAt: { type: Date, default: null },
  lastStatusAt: { type: Date, default: null },
  lastFailureReason: { type: String, default: '' },
  lastFailureCode: { type: String, default: '' },
  deliveredTo: [{ type: mongoose.Schema.Types.ObjectId, ref: 'User' }],
  readBy: [{ type: mongoose.Schema.Types.ObjectId, ref: 'User' }],
  whatsappMessageId: { type: String, unique: true, sparse: true },
  phoneNumberId: { type: String, default: null },
  whatsappTimestamp: Date,
  createdAt: { type: Date, default: Date.now, index: true },
  errorMessage: String,
  errorCode: String,
  broadcastId: { type: mongoose.Schema.Types.ObjectId, ref: 'Broadcast', index: true },
  broadcastDispatchKey: { type: String, unique: true, sparse: true, index: true },
  rawMessageType: String,
  contentPayload: { type: mongoose.Schema.Types.Mixed, default: undefined },
  reactionEmoji: String,
  whatsappContextMessageId: { type: String, index: true },
  interactionType: String,
  interactionId: String,
  interactionTitle: String,
  timestamp: { type: Date, default: Date.now, index: true },
  isForwarded: { type: Boolean, default: false },
  forwardedFrom: String,
  replyTo: { type: mongoose.Schema.Types.ObjectId, ref: 'Message' },
  leadScoring: {
    readScoreApplied: { type: Boolean, default: false },
    readScoreAdded: { type: Number, default: 0 },
    replyScoreApplied: { type: Boolean, default: false },
    replyScoreAdded: { type: Number, default: 0 },
    keywordScoreApplied: { type: Boolean, default: false },
    keywordScoreAdded: { type: Number, default: 0 },
    keywordMatches: [
      {
        keyword: { type: String },
        score: { type: Number, default: 0 }
      }
    ],
    lastScoredAt: Date
  }
});

MessageSchema.index({ companyId: 1, userId: 1, conversationId: 1, timestamp: -1, _id: -1 });
MessageSchema.index({ companyId: 1, userId: 1, conversationId: 1, sender: 1, status: 1, timestamp: -1, _id: -1 });
MessageSchema.index({ companyId: 1, userId: 1, whatsappMessageId: 1 }, { unique: true, sparse: true });
MessageSchema.index({ companyId: 1, userId: 1, mediaPipelineRequestId: 1 }, { sparse: true });
MessageSchema.index({ companyId: 1, broadcastId: 1, status: 1 });
MessageSchema.index({ companyId: 1, userId: 1, 'attachment.publicId': 1 });
MessageSchema.index({ companyId: 1, userId: 1, mediaType: 1, timestamp: -1 });
MessageSchema.index({ companyId: 1, broadcastId: 1, timestamp: -1, _id: -1 });
MessageSchema.index({ conversationId: 1, createdAt: -1 });
MessageSchema.index({ conversationId: 1, _id: -1 });
MessageSchema.index({ senderId: 1 });

module.exports = mongoose.model('Message', MessageSchema);
