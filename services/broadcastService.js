const Broadcast = require("../models/Broadcast");
const crypto = require("crypto");
const Message = require("../models/Message");
const { extractRecipientVariables } = require("../utils/broadcastRecipientVariables");
const { preserveBroadcastCreator } = require('../utils/broadcastCreator');
const Conversation = require("../models/Conversation");
const Contact = require("../models/Contact");
const BroadcastDispatch = require("../models/BroadcastDispatch");
const LeadActivity = require("../models/LeadActivity");
const Template = require("../models/Template");
const whatsappService = require("./whatsappService");
const User = require("../models/User");
const {
  syncConversationSummaryFromConversation,
} = require("./conversationSummaryService");
const { enqueueBroadcastSend } = require("../queues/broadcastQueue");
const { acquireRetryRun, getRetryRun, isRetryableBroadcastFailure } = require("./broadcastRetryRun");
const { claimBroadcastDispatch: claimDispatchRecord } = require("./broadcastDispatchClaim");
const { enqueueBroadcastInboxWrite } = require("../queues/broadcastInboxQueue");
const {
  getWhatsAppCredentialsForUser,
  getWhatsAppCredentialsByUserId,
  resolveWhatsAppUserMappingByPhoneNumberId,
} = require("./userWhatsAppCredentialsService");
const {
  buildPhoneCandidates,
  buildPhoneLookupFilters,
} = require("./whatsappOutreach/conversationResolver");
const {
  resolveAudienceRecipients,
} = require("./broadcastAudienceResolver");
const { buildContactSearchPlan } = require("../utils/contactSearchPlan");

const broadcastStatsSyncInFlight = new Map();
const {
  buildConversationPhoneLookupFilter,
} = require("../utils/conversationIdentity");
const {
  buildContactPhoneLookupFilter,
  buildContactIdentityScopeFilter,
  mergeFilters,
} = require("../utils/contactIdentity");
const {
  buildConversationAssignmentPatch,
  collectConversationParticipantUserIds,
} = require("../utils/conversationAssignment");
const {
  CACHE_TTL_SECONDS,
  getOrSetCachedJson,
  invalidateInboxConversation,
} = require("../utils/teamInboxCache");
const {
  toCleanString,
  validateTemplateOutboundSend,
  validateFreeformOutboundSend,
  applyMarketingTemplateSent,
} = require("./whatsappOutreach/policy");
const { resolveOutboundSenderMeta } = require("../utils/messageSenderMeta");
const { getTemplateHeaderType } = require("../utils/templateHeaderType");
const axios = require("axios");
const { createRedisConnection, isRedisDisabled } = require("../config/redis");
const mongoose = require("mongoose");

const broadcastRateLimiterRedis = createRedisConnection({
  maxRetriesPerRequest: 1,
  enableOfflineQueue: true,
});

const toQueryObjectId = (value) => {
  if (Array.isArray(value?.$in)) return { $in: value.$in.map(toQueryObjectId) };
  const normalized = String(value || "").trim();
  if (!normalized) return null;
  if (mongoose.Types.ObjectId.isValid(normalized)) {
    return new mongoose.Types.ObjectId(normalized);
  }
  return normalized;
};

const BROADCAST_RATE_LIMIT_MAX = Math.max(
  1,
  Number(process.env.BROADCAST_RATE_LIMIT_MAX || 25),
);
const BROADCAST_RATE_LIMIT_WINDOW_MS = Math.max(
  1000,
  Number(process.env.BROADCAST_RATE_LIMIT_WINDOW_MS || 60000),
);

const ADMIN_USAGE_ENDPOINT =
  process.env.ADMIN_USAGE_ENDPOINT || "/internal/usage/record";
const ADMIN_API_BASE_URLS = [
  process.env.ADMIN_API_BASE_URL,
  process.env.ADMIN_BACKEND_URL,
]
  .map((url) => (url || "").trim())
  .filter(Boolean)
  .filter((url, index, arr) => arr.indexOf(url) === index);
const ADMIN_INTERNAL_API_KEY = process.env.ADMIN_INTERNAL_API_KEY || "";

class BroadcastService {
  encodePaginationCursor(value = {}) {
    try {
      return Buffer.from(JSON.stringify(value || {}), "utf8").toString(
        "base64",
      );
    } catch (_error) {
      return "";
    }
  }

  decodePaginationCursor(cursor = "") {
    const normalized = String(cursor || "").trim();
    if (!normalized) return null;
    try {
      const json = Buffer.from(normalized, "base64").toString("utf8");
      const parsed = JSON.parse(json);
      return parsed && typeof parsed === "object" ? parsed : null;
    } catch (_error) {
      return null;
    }
  }

  emitBroadcastRealtimeEvent(broadcaster, payload) {
    if (typeof broadcaster !== "function") return;
    try {
      broadcaster(payload);
    } catch (error) {
      console.error("Broadcast realtime emit failed:", error?.message || error);
    }
  }

  async resolveBroadcastSenderMeta({ broadcast = null, userId = null } = {}) {
    const resolvedUserId = String(userId || broadcast?.createdById || "").trim();
    const fallbackUser = {
      id: resolvedUserId,
      _id: resolvedUserId,
      userId: resolvedUserId,
      name: String(broadcast?.createdBy || "").trim(),
      email: String(broadcast?.createdByEmail || "").trim(),
      role: "",
    };
    const persistedWorkspaceRole = String(
      broadcast?.createdByWorkspaceRole ||
        broadcast?.createdByCompanyRole ||
        broadcast?.createdByNormalizedRole ||
        "",
    ).trim();

    if (!resolvedUserId) {
      return resolveOutboundSenderMeta(
        persistedWorkspaceRole
          ? {
              ...fallbackUser,
              normalizedRole: persistedWorkspaceRole,
              companyRole: persistedWorkspaceRole,
              role: persistedWorkspaceRole,
            }
          : fallbackUser,
      );
    }

    if (persistedWorkspaceRole) {
      return resolveOutboundSenderMeta({
        ...fallbackUser,
        normalizedRole: persistedWorkspaceRole,
        companyRole: persistedWorkspaceRole,
        role: persistedWorkspaceRole,
      });
    }

    if (!this.broadcastSenderMetaCache) {
      this.broadcastSenderMetaCache = new Map();
    }
    if (this.broadcastSenderMetaCache.has(resolvedUserId)) {
      return this.broadcastSenderMetaCache.get(resolvedUserId);
    }

    try {
      const user = await User.findById(resolvedUserId)
        .select("_id name email role")
        .lean();
      const senderMeta = resolveOutboundSenderMeta(
        user
          ? {
              ...user,
              id: String(user._id || resolvedUserId),
              normalizedRole: persistedWorkspaceRole || user?.normalizedRole || "",
              companyRole: persistedWorkspaceRole || user?.companyRole || "",
            }
          : {
              ...fallbackUser,
              normalizedRole: persistedWorkspaceRole || "",
              companyRole: persistedWorkspaceRole || "",
            },
      );
      this.broadcastSenderMetaCache.set(resolvedUserId, senderMeta);
      return senderMeta;
    } catch (error) {
      console.warn(
        "Broadcast sender meta resolution failed:",
        error?.message || error,
      );
      const senderMeta = resolveOutboundSenderMeta(
        persistedWorkspaceRole
          ? {
              ...fallbackUser,
              normalizedRole: persistedWorkspaceRole,
              companyRole: persistedWorkspaceRole,
              role: persistedWorkspaceRole,
            }
          : fallbackUser,
      );
      this.broadcastSenderMetaCache.set(resolvedUserId, senderMeta);
      return senderMeta;
    }
  }

  async logBroadcastContactActivity({
    broadcast,
    contact,
    conversation,
    messageText = "",
    templateCategory = "",
  }) {
    try {
      if (!broadcast?._id || !contact?._id) return;

      const previewText = String(messageText || "").trim();
      await LeadActivity.create({
        userId: broadcast.createdById,
        companyId: broadcast.companyId || null,
        contactId: contact._id,
        conversationId: conversation?._id || null,
        type: "broadcast_sent",
        meta: {
          broadcastId: broadcast._id,
          broadcastName: toCleanString(broadcast?.name || ""),
          messageType:
            toCleanString(broadcast?.messageType || "text") || "text",
          templateName: toCleanString(broadcast?.templateName || ""),
          templateCategory: toCleanString(templateCategory || ""),
          messagePreview: previewText ? previewText.slice(0, 280) : "",
        },
        createdBy: String(broadcast.createdById || "").trim() || null,
      });
    } catch (error) {
      console.error(
        "Broadcast CRM activity log failed:",
        error?.message || error,
      );
    }
  }

  async resolveContactForRecipient({ userId, companyId, phone }) {
    if (!userId) return null;

    const phoneFilter = buildContactPhoneLookupFilter(phone) || buildPhoneLookupFilters(phone);
    if (!phoneFilter) return null;

    return Contact.findOne(
      mergeFilters(
        buildContactIdentityScopeFilter({ companyId, userId }),
        phoneFilter,
      ),
    ).sort({ createdAt: 1, updatedAt: 1 });
  }

  normalizeBroadcastRecipient(recipient = {}) {
    const rawRecipient =
      typeof recipient === "string" ? { phone: recipient } : recipient || {};
    const normalizedPhone = this.normalizePhoneNumber(rawRecipient?.phone || "");
    if (!normalizedPhone) return null;

    return {
      ...rawRecipient,
      phone: normalizedPhone,
      normalizedPhone,
      name: String(rawRecipient?.name || "").trim(),
      contactId: String(rawRecipient?.contactId || "").trim(),
      sourceType:
        String(rawRecipient?.sourceType || "").trim() ||
        String(rawRecipient?.type || "").trim() ||
        "imported",
      variables: this.normalizeRecipientTemplateVariables(
        extractRecipientVariables(rawRecipient),
      ),
      attributes:
        rawRecipient?.attributes && typeof rawRecipient.attributes === "object"
          ? rawRecipient.attributes
          : rawRecipient?.attributes || {},
    };
  }

  dedupeBroadcastRecipients(recipients = []) {
    const recipientMap = new Map();
    for (const recipient of Array.isArray(recipients) ? recipients : []) {
      const normalizedRecipient = this.normalizeBroadcastRecipient(recipient);
      if (!normalizedRecipient) continue;

      const key = normalizedRecipient.normalizedPhone;
      const existing = recipientMap.get(key);
      if (!existing) {
        recipientMap.set(key, normalizedRecipient);
        continue;
      }

      const mergedAttributes = {
        ...(existing.attributes && typeof existing.attributes === "object"
          ? existing.attributes
          : {}),
        ...(normalizedRecipient.attributes &&
        typeof normalizedRecipient.attributes === "object"
          ? normalizedRecipient.attributes
          : {}),
      };

      recipientMap.set(key, {
        ...existing,
        ...normalizedRecipient,
        name: normalizedRecipient.name || existing.name || "",
        contactId: normalizedRecipient.contactId || existing.contactId || "",
        sourceType: normalizedRecipient.sourceType || existing.sourceType || "imported",
        variables:
          Array.isArray(normalizedRecipient.variables) &&
          normalizedRecipient.variables.length > 0
            ? normalizedRecipient.variables
            : existing.variables || [],
        attributes: mergedAttributes,
      });
    }

    return Array.from(recipientMap.values());
  }

  async resolveBroadcastAudienceRecipients({
    broadcast,
    userId = null,
    companyId = null,
    recipientSubset = null,
  } = {}) {
    const campaignAudienceSource =
      broadcast?.audienceSource && typeof broadcast.audienceSource === "object"
        ? broadcast.audienceSource
        : {};
    const campaignAudienceSnapshot =
      broadcast?.audienceSnapshot &&
      typeof broadcast.audienceSnapshot === "object"
        ? broadcast.audienceSnapshot
        : {};
    const campaignBroadcastId = String(
      campaignAudienceSource?.campaignBroadcastId ||
        campaignAudienceSnapshot?.campaignBroadcastId ||
        campaignAudienceSnapshot?.sourceBroadcastId ||
        "",
    ).trim();

    if (
      String(campaignAudienceSource?.type || "")
        .trim()
        .toLowerCase() === "campaign" &&
      campaignBroadcastId
    ) {
      const baseBroadcast = await Broadcast.findOne({
        _id: campaignBroadcastId,
        ...(companyId || broadcast?.companyId
          ? { companyId: companyId || broadcast?.companyId }
          : {}),
      })
        .select("_id name companyId createdById recipientCount")
        .lean();

      if (!baseBroadcast) {
        return [];
      }

      const excludedPhones = new Set(
        [
          ...(Array.isArray(campaignAudienceSnapshot?.excludedPhones)
            ? campaignAudienceSnapshot.excludedPhones
            : []),
          ...(Array.isArray(campaignAudienceSnapshot?.excludedRecipientPhones)
            ? campaignAudienceSnapshot.excludedRecipientPhones
            : []),
        ]
          .map((phone) => this.normalizePhoneNumber(phone))
          .filter(Boolean),
      );

      const dispatchRecipients = await BroadcastDispatch.find({
        broadcastId: baseBroadcast._id,
        ...(companyId || baseBroadcast?.companyId
          ? { companyId: companyId || baseBroadcast.companyId }
          : {}),
      })
        .select(
          "recipientPhone recipientIndex messageText messageKind status sentAt failedAt whatsappMessageId chunkId chunkIndex",
        )
        .sort({ recipientIndex: 1, _id: 1 })
        .lean();

      const recipientMap = new Map();
      for (const dispatch of dispatchRecipients) {
        const phone = this.normalizePhoneNumber(dispatch?.recipientPhone || "");
        if (!phone || excludedPhones.has(phone)) {
          continue;
        }
        if (!recipientMap.has(phone)) {
          recipientMap.set(phone, {
            phone,
            name: "",
            contactId: "",
            sourceType: "campaign",
            variables: [],
            attributes: {
              dispatchId: String(dispatch?._id || ""),
              broadcastId: String(dispatch?.broadcastId || ""),
              recipientIndex: Number(dispatch?.recipientIndex || 0),
              status: String(dispatch?.status || ""),
              sentAt: dispatch?.sentAt || null,
            },
          });
        }
      }

      const additionalRecipients = Array.isArray(broadcast?.recipients)
        ? broadcast.recipients
        : [];
      for (const recipient of additionalRecipients) {
        const phone = this.normalizePhoneNumber(recipient?.phone || "");
        if (!phone || excludedPhones.has(phone)) {
          continue;
        }
        if (!recipientMap.has(phone)) {
          recipientMap.set(phone, {
            phone,
            name: String(recipient?.name || "").trim(),
            contactId: String(
              recipient?.contactId || recipient?.attributes?._id || "",
            ).trim(),
            sourceType:
              String(recipient?.sourceType || "campaign").trim() || "campaign",
            variables: Array.isArray(recipient?.variables)
              ? recipient.variables
              : [],
            attributes: recipient?.attributes || {},
          });
        }
      }

      return this.dedupeBroadcastRecipients(
        Array.from(recipientMap.values()).filter((recipient) =>
          Boolean(this.normalizePhoneNumber(recipient?.phone || "")),
        ),
      );
    }

    if (Array.isArray(recipientSubset) && recipientSubset.length > 0) {
      return this.dedupeBroadcastRecipients(recipientSubset);
    }

    const existingRecipients = Array.isArray(broadcast?.recipients)
      ? broadcast.recipients
      : [];
    if (existingRecipients.length > 0) {
      return this.dedupeBroadcastRecipients(existingRecipients);
    }

    const audienceSource =
      broadcast?.audienceSource && typeof broadcast.audienceSource === "object"
        ? broadcast.audienceSource
        : {};
    const audienceSnapshot =
      broadcast?.audienceSnapshot &&
      typeof broadcast.audienceSnapshot === "object"
        ? broadcast.audienceSnapshot
        : {};
    const importJobId = String(
      audienceSource?.importJobId || audienceSnapshot?.importJobId || "",
    ).trim();
    const contactIds = Array.from(
      new Set(
        [
          ...(Array.isArray(audienceSource?.contactIds)
            ? audienceSource.contactIds
            : []),
          ...(Array.isArray(audienceSnapshot?.contactIds)
            ? audienceSnapshot.contactIds
            : []),
        ]
          .map((id) => String(id || "").trim())
          .filter(Boolean),
      ),
    );

    const query = {
      userId: userId || broadcast?.createdById || null,
      ...(companyId || broadcast?.companyId
        ? { companyId: companyId || broadcast?.companyId }
        : {}),
    };

    if (importJobId) {
      query.importJobId = importJobId;
    } else if (contactIds.length > 0) {
      query._id = { $in: contactIds };
    } else {
      return [];
    }

    const contacts = await Contact.find(query)
      .select(
        "_id name phone phoneDigits sourceType tags importJobId whatsappOptInStatus whatsappOptInAt whatsappOptInSource whatsappOptInScope whatsappOptInTextSnapshot whatsappOptInProofType whatsappOptInProofId whatsappOptInProofUrl whatsappOptInCapturedBy whatsappOptInPageUrl whatsappOptInIp whatsappOptInUserAgent whatsappOptInMetadata",
      )
      .lean();

    return this.dedupeBroadcastRecipients(
      contacts
      .map((contact) => ({
        phone: this.normalizePhoneNumber(contact?.phone || ""),
        name: String(contact?.name || "").trim(),
        contactId: String(contact?._id || "").trim(),
        sourceType:
          String(contact?.sourceType || "imported").trim() || "imported",
        variables: [],
        attributes: contact,
      }))
      .filter((recipient) => Boolean(recipient.phone)),
    );
  }

  async resolveTemplateCategoryForBroadcast({ broadcast, credentials }) {
    const templateName = toCleanString(broadcast?.templateName || "");
    if (!templateName) return "";

    if (broadcast?.templateId) {
      const byId = await Template.findOne({
        _id: broadcast.templateId,
        userId: broadcast.createdById,
        companyId: broadcast.companyId,
      })
        .select("category")
        .lean();
      if (byId?.category) return toCleanString(byId.category).toLowerCase();
    }

    const byName = await Template.findOne({
      userId: broadcast.createdById,
      companyId: broadcast.companyId,
      name: templateName,
    })
      .select("category")
      .lean();
    if (byName?.category) return toCleanString(byName.category).toLowerCase();

    try {
      const listResult = await whatsappService.getTemplateList(
        credentials || null,
      );
      if (!listResult?.success) return "";
      const templates = listResult?.data?.data || [];
      const requested = templateName.toLowerCase();
      const match = templates.find(
        (tpl) =>
          String(tpl?.name || "")
            .trim()
            .toLowerCase() === requested,
      );
      return toCleanString(match?.category || "").toLowerCase();
    } catch (_error) {
      return "";
    }
  }

  async resolveTemplateHeaderTypeForBroadcast({ broadcast }) {
    if (!broadcast?.templateName) return null;

    const baseFilter = {
      userId: broadcast.createdById,
      companyId: broadcast.companyId,
    };
    let template = broadcast.templateId
      ? await Template.findOne({ ...baseFilter, _id: broadcast.templateId })
          .select('content.header metaComponents components')
          .lean()
      : null;
    if (!template) {
      template = await Template.findOne({
          ...baseFilter,
          name: broadcast.templateName,
          language: broadcast.language,
        })
          .select('content.header metaComponents components')
          .lean();
    }

    return template ? getTemplateHeaderType(template) : null;
  }

  async reportUsage(companyId, count = 1) {
    if (!companyId || !ADMIN_INTERNAL_API_KEY) return;
    for (const baseUrl of ADMIN_API_BASE_URLS) {
      try {
        await axios.post(
          `${baseUrl}${ADMIN_USAGE_ENDPOINT}`,
          {
            companyId,
            usageType: "whatsapp_message",
            count,
          },
          {
            headers: {
              "x-internal-api-key": ADMIN_INTERNAL_API_KEY,
            },
            timeout: 10000,
          },
        );
        return;
      } catch (error) {
        continue;
      }
    }
  }
  normalizePhoneNumber(phone) {
    const digits = String(phone || "").replace(/\D/g, "");
    if (!digits) return "";
    if (digits.length === 10) {
      return `91${digits}`;
    }
    if (digits.length === 11 && digits.startsWith("0")) {
      return `91${digits.slice(1)}`;
    }
    return digits;
  }

  async resolveBroadcastContact({ userId, companyId, phone }) {
    const phoneLookupFilter = buildContactPhoneLookupFilter(phone) || buildPhoneLookupFilters(phone);
    const fallbackPhone = String(phone || "").trim();
    if (!phoneLookupFilter && !fallbackPhone) return null;

    return Contact.findOne(
      mergeFilters(
        buildContactIdentityScopeFilter({ companyId, userId }),
        phoneLookupFilter || { phone: fallbackPhone },
      ),
    ).sort({ createdAt: 1, updatedAt: 1 });
  }

  async resolveBroadcastConversation({ companyId, phone, contactId = "" }) {
    const phoneLookupFilter = buildConversationPhoneLookupFilter(phone);
    const fallbackPhone = String(phone || "").trim();
    const identityClauses = [];
    const normalizedContactId = String(contactId || "").trim();

    if (normalizedContactId && mongoose.Types.ObjectId.isValid(normalizedContactId)) {
      identityClauses.push({ contactId: normalizedContactId });
    }
    if (phoneLookupFilter) {
      identityClauses.push(phoneLookupFilter);
    } else if (fallbackPhone) {
      identityClauses.push({ contactPhone: fallbackPhone });
    }

    if (!identityClauses.length) return null;

    return Conversation.findOne({
      companyId,
      status: { $in: ["active", "pending"] },
      $or: identityClauses,
    }).sort({ createdAt: 1, updatedAt: 1, lastMessageTime: 1, _id: 1 });
  }

  normalizeRetryPolicy(policy = {}) {
    const maxAttempts = Math.max(
      1,
      Math.min(5, Number(policy?.maxAttempts || 2)),
    );
    const backoffSeconds = Math.max(
      0,
      Math.min(300, Number(policy?.backoffSeconds || 4)),
    );
    const retryableCodes = Array.isArray(policy?.retryableCodes)
      ? policy.retryableCodes
          .map((code) => String(code || "").trim())
          .filter(Boolean)
      : [];

    return {
      enabled: policy?.enabled !== false,
      maxAttempts,
      backoffSeconds,
      retryableCodes,
    };
  }

  normalizeDeliveryPolicy(policy = {}) {
    const quietHours =
      policy?.quietHours && typeof policy.quietHours === "object"
        ? policy.quietHours
        : {};
    const startHour = Math.max(
      0,
      Math.min(23, Number(quietHours?.startHour ?? 22)),
    );
    const endHour = Math.max(0, Math.min(23, Number(quietHours?.endHour ?? 8)));
    const timezone = String(quietHours?.timezone || "UTC").trim() || "UTC";
    const action =
      String(quietHours?.action || "defer").toLowerCase() === "skip"
        ? "skip"
        : "defer";
    const batchSize = Math.max(
      1,
      Math.min(50, Number(policy?.batchSize || 50)),
    );
    const batchDelaySeconds = Math.max(
      0,
      Math.min(3600, Number(policy?.batchDelaySeconds ?? 5)),
    );

    return {
      quietHours: {
        enabled: Boolean(quietHours?.enabled),
        startHour,
        endHour,
        timezone,
        action,
      },
      batchSize: Number.isFinite(batchSize) ? Math.trunc(batchSize) : 50,
      batchDelaySeconds: Number.isFinite(batchDelaySeconds)
        ? Math.trunc(batchDelaySeconds)
        : 5,
    };
  }

  normalizeBroadcastBatchPolicy(policy = {}) {
    const batchSize = Math.max(
      1,
      Math.min(50, Number(policy?.batchSize || 50)),
    );
    const batchDelaySeconds = Math.max(
      0,
      Math.min(3600, Number(policy?.batchDelaySeconds ?? 5)),
    );
    return {
      batchSize: Number.isFinite(batchSize) ? Math.trunc(batchSize) : 50,
      batchDelaySeconds: Number.isFinite(batchDelaySeconds)
        ? Math.trunc(batchDelaySeconds)
        : 5,
    };
  }

  normalizeTemplateVariables(variables = []) {
    if (!Array.isArray(variables)) return [];

    return variables
      .map((value) => {
        if (typeof value === "string") {
          return value.trim();
        }

        if (value && typeof value === "object") {
          return String(
            value.text ??
              value.value ??
              value.body ??
              value.content ??
              value.parameter ??
              value.name ??
              "",
          ).trim();
        }

        return String(value ?? "").trim();
      })
      .filter(Boolean);
  }

  normalizeRecipientTemplateVariables(variables = []) {
    if (!Array.isArray(variables)) return [];
    return variables.map((value) => {
      if (typeof value === "string") return value.trim();
      if (value && typeof value === "object") {
        return String(
          value.text ??
            value.value ??
            value.body ??
            value.content ??
            value.parameter ??
            value.name ??
            "",
        ).trim();
      }
      return String(value ?? "").trim();
    });
  }

  extractTemplateVariableCount(templateText = "") {
    const matches = [...String(templateText || "").matchAll(/\{\{(\d+)\}\}/g)];
    if (matches.length === 0) return 0;

    return matches.reduce((maxValue, match) => {
      const numericValue = Number(match?.[1] || 0);
      return Number.isFinite(numericValue)
        ? Math.max(maxValue, numericValue)
        : maxValue;
    }, 0);
  }

  normalizeCompliancePolicy(policy = {}) {
    const phones = Array.isArray(policy?.suppressionListPhones)
      ? policy.suppressionListPhones
      : [];

    return {
      respectOptOut: policy?.respectOptOut !== false,
      suppressionListPhones: Array.from(
        new Set(
          phones
            .map((phone) => this.normalizePhoneNumber(phone))
            .filter(Boolean),
        ),
      ),
    };
  }

  normalizeBroadcastPolicies(broadcastData = {}) {
    const suppressionListPhonesFromRaw = String(
      broadcastData?.suppressionListRaw || "",
    )
      .split(/[\n,;\s]+/)
      .map((item) => this.normalizePhoneNumber(item))
      .filter(Boolean);

    const fallbackDeliveryPolicy = {
      quietHours: {
        enabled: Boolean(broadcastData?.quietHoursEnabled),
        startHour: broadcastData?.quietHoursStartHour,
        endHour: broadcastData?.quietHoursEndHour,
        timezone: broadcastData?.quietHoursTimezone,
        action: broadcastData?.quietHoursAction,
      },
    };

    const fallbackRetryPolicy = {
      enabled: broadcastData?.retryPolicyEnabled,
      maxAttempts: broadcastData?.retryMaxAttempts,
      backoffSeconds: broadcastData?.retryBackoffSeconds,
    };

    const fallbackCompliancePolicy = {
      respectOptOut: broadcastData?.respectOptOut,
      suppressionListPhones: Array.from(new Set(suppressionListPhonesFromRaw)),
    };

    return {
      ...broadcastData,
      retryPolicy: this.normalizeRetryPolicy({
        ...(fallbackRetryPolicy || {}),
        ...(broadcastData?.retryPolicy || {}),
      }),
      deliveryPolicy: this.normalizeDeliveryPolicy({
        ...(fallbackDeliveryPolicy || {}),
        ...(broadcastData?.deliveryPolicy || {}),
        batchSize:
          broadcastData?.deliveryPolicy?.batchSize ?? broadcastData?.batchSize,
        batchDelaySeconds:
          broadcastData?.deliveryPolicy?.batchDelaySeconds ??
          broadcastData?.batchDelaySeconds,
      }),
      compliancePolicy: this.normalizeCompliancePolicy({
        ...(fallbackCompliancePolicy || {}),
        ...(broadcastData?.compliancePolicy || {}),
      }),
      analytics: {
        suppressed: Number(broadcastData?.analytics?.suppressed || 0),
        deferred: Number(broadcastData?.analytics?.deferred || 0),
        retried: Number(broadcastData?.analytics?.retried || 0),
        failureCodeBreakdown:
          broadcastData?.analytics?.failureCodeBreakdown &&
          typeof broadcastData.analytics.failureCodeBreakdown === "object"
            ? broadcastData.analytics.failureCodeBreakdown
            : {},
      },
    };
  }

  getHourInTimezone(date, timezone) {
    try {
      const formatter = new Intl.DateTimeFormat("en-US", {
        hour: "numeric",
        hour12: false,
        timeZone: timezone || "UTC",
      });
      const parsed = Number(formatter.format(date));
      if (Number.isFinite(parsed)) return parsed;
      return date.getUTCHours();
    } catch (_error) {
      return date.getUTCHours();
    }
  }

  isWithinQuietHours(quietHours = {}, now = new Date()) {
    if (!quietHours?.enabled) return false;
    const startHour = Number(quietHours?.startHour);
    const endHour = Number(quietHours?.endHour);
    if (!Number.isFinite(startHour) || !Number.isFinite(endHour)) return false;
    if (startHour === endHour) return true;

    const currentHour = this.getHourInTimezone(
      now,
      quietHours?.timezone || "UTC",
    );
    if (startHour < endHour) {
      return currentHour >= startHour && currentHour < endHour;
    }
    return currentHour >= startHour || currentHour < endHour;
  }

  computeNextAllowedTime(quietHours = {}, now = new Date()) {
    if (!quietHours?.enabled) return now;
    const timezone = quietHours?.timezone || "UTC";
    const currentHour = this.getHourInTimezone(now, timezone);
    const endHour = Number(quietHours?.endHour);
    if (!Number.isFinite(endHour)) return now;
    const hourDiff = (endHour - currentHour + 24) % 24 || 24;
    const next = new Date(now.getTime() + hourDiff * 60 * 60 * 1000);
    next.setMinutes(0, 0, 0);
    return next;
  }

  async sendWithRetry(sendAction, retryPolicy = {}) {
    const normalizedPolicy = this.normalizeRetryPolicy(retryPolicy || {});
    const maxAttempts = normalizedPolicy.enabled
      ? normalizedPolicy.maxAttempts
      : 1;
    const backoffMs = normalizedPolicy.backoffSeconds * 1000;
    let attempts = 0;
    let lastMeta = { errorCode: "", errorMessage: "", retryable: false };
    let retriedCount = 0;

    while (attempts < maxAttempts) {
      attempts += 1;
      try {
        const result = await sendAction();
        if (result?.success) {
          return {
            success: true,
            result,
            attempts,
            retriedCount,
          };
        }

        const meta = this.classifySendError(result?.error || result);
        const retryableByCode =
          meta.errorCode !== "131048" && (meta.retryable ||
          (meta.errorCode &&
            normalizedPolicy.retryableCodes.includes(String(meta.errorCode))));
        lastMeta = { ...meta, retryable: retryableByCode };
        const canRetry =
          normalizedPolicy.enabled && retryableByCode && attempts < maxAttempts;
        if (!canRetry) break;

        retriedCount += 1;
        if (backoffMs > 0) {
          await new Promise((resolve) =>
            setTimeout(resolve, backoffMs * attempts),
          );
        }
      } catch (error) {
        const meta = this.classifySendError(error);
        const retryableByCode =
          meta.errorCode !== "131048" && (meta.retryable ||
          (meta.errorCode &&
            normalizedPolicy.retryableCodes.includes(String(meta.errorCode))));
        lastMeta = { ...meta, retryable: retryableByCode };
        const canRetry =
          normalizedPolicy.enabled && retryableByCode && attempts < maxAttempts;
        if (!canRetry) break;

        retriedCount += 1;
        if (backoffMs > 0) {
          await new Promise((resolve) =>
            setTimeout(resolve, backoffMs * attempts),
          );
        }
      }
    }

    return {
      success: false,
      attempts,
      retriedCount,
      errorMeta: lastMeta,
    };
  }

  getStatusScore(status) {
    const normalized = String(status || "").toLowerCase();
    if (normalized === "read") return 4;
    if (normalized === "delivered") return 3;
    if (normalized === "sent") return 2;
    if (normalized === "failed") return 1;
    return 0;
  }

  async buildRecipientStatusDetails(broadcast) {
    const recipients = Array.isArray(broadcast?.recipients)
      ? broadcast.recipients
      : [];
    const detailsByPhone = new Map();
    recipients.forEach((recipient) => {
      const rawPhone = recipient?.phone || recipient;
      const normalizedPhone = this.normalizePhoneNumber(rawPhone);
      if (!normalizedPhone) return;
      detailsByPhone.set(normalizedPhone, {
        phone: rawPhone,
        name: recipient?.name || "",
        sent: false,
        delivered: false,
        read: false,
        failed: false,
        replied: false,
        replyCount: 0,
        status: "pending",
        variables: Array.isArray(recipient?.variables) ? recipient.variables : [],
        attributes: recipient?.attributes && typeof recipient.attributes === "object" ? recipient.attributes : {},
        lastSentAt: null,
        lastStatusAt: null,
        lastReplyAt: null,
        lastReplyText: "",
        lastFailureReason: "",
        lastFailureCode: "",
      });
    });

    const startTime = new Date(
      broadcast.startedAt || broadcast.createdAt || Date.now(),
    );
    const completedAt = new Date(broadcast.completedAt || startTime);
    const endTime = new Date(completedAt);
    endTime.setDate(endTime.getDate() + 1);

    let outboundMessages = await Message.find({
      userId: broadcast.createdById,
      companyId: broadcast.companyId,
      sender: "agent",
      broadcastId: broadcast._id,
    })
      .select("conversationId status timestamp text")
      .sort({ timestamp: 1 })
      .lean();

    const conversationIds = Array.from(
      new Set(
        outboundMessages
          .map((message) => String(message.conversationId || ""))
          .filter(Boolean),
      ),
    );

    const conversations = conversationIds.length
      ? await Conversation.find({
          _id: { $in: conversationIds },
          companyId: broadcast.companyId,
        })
          .select("_id contactPhone contactName")
          .lean()
      : [];

    const conversationPhoneMap = new Map();
    conversations.forEach((conversation) => {
      conversationPhoneMap.set(String(conversation._id), {
        normalizedPhone: this.normalizePhoneNumber(conversation.contactPhone),
        rawPhone: conversation.contactPhone,
        contactName: conversation.contactName || "",
      });
    });

    outboundMessages.forEach((message) => {
      const conversationEntry = conversationPhoneMap.get(
        String(message.conversationId || ""),
      );
      const normalizedPhone = conversationEntry?.normalizedPhone;
      if (!normalizedPhone) return;

      if (!detailsByPhone.has(normalizedPhone)) {
        detailsByPhone.set(normalizedPhone, {
          phone: conversationEntry?.rawPhone || normalizedPhone,
          name: conversationEntry?.contactName || "",
          sent: false,
          delivered: false,
          read: false,
          failed: false,
          replied: false,
          replyCount: 0,
          status: "pending",
          lastSentAt: null,
          lastStatusAt: null,
          lastReplyAt: null,
          lastReplyText: "",
          lastFailureReason: "",
        });
      }

      const detail = detailsByPhone.get(normalizedPhone);
      const status = String(message.status || "sent").toLowerCase();
      const messageTime = message.timestamp
        ? new Date(message.timestamp)
        : null;

      detail.sent = true;
      if (
        !detail.lastSentAt ||
        (messageTime && messageTime > new Date(detail.lastSentAt))
      ) {
        detail.lastSentAt = messageTime;
      }

      if (!detail.name && conversationEntry?.contactName) {
        detail.name = conversationEntry.contactName;
      }
      if (!detail.phone && conversationEntry?.rawPhone) {
        detail.phone = conversationEntry.rawPhone;
      }

      if (status === "delivered" || status === "read") detail.delivered = true;
      if (status === "read") detail.read = true;
      if (status === "failed") detail.failed = true;

      const currentScore = this.getStatusScore(detail.status);
      const nextScore = this.getStatusScore(status);
      if (nextScore >= currentScore) {
        detail.status = status;
      }

      if (
        !detail.lastStatusAt ||
        (messageTime && messageTime > new Date(detail.lastStatusAt))
      ) {
        detail.lastStatusAt = messageTime;
      }
    });

    const firstSentTimeByConversation = new Map();
    outboundMessages.forEach((message) => {
      const key = String(message.conversationId || "");
      if (!key || !message.timestamp) return;
      const current = firstSentTimeByConversation.get(key);
      const candidate = new Date(message.timestamp);
      if (!current || candidate < current) {
        firstSentTimeByConversation.set(key, candidate);
      }
    });

    const incomingMessages = conversationIds.length
      ? await Message.find({
          sender: "contact",
          conversationId: { $in: conversationIds },
          timestamp: { $gte: startTime },
        })
          .select("conversationId text timestamp")
          .sort({ timestamp: 1 })
          .lean()
      : [];

    incomingMessages.forEach((message) => {
      const conversationId = String(message.conversationId || "");
      const conversationEntry = conversationPhoneMap.get(conversationId);
      const normalizedPhone = conversationEntry?.normalizedPhone;
      if (!normalizedPhone) return;

      if (!detailsByPhone.has(normalizedPhone)) {
        detailsByPhone.set(normalizedPhone, {
          phone: conversationEntry?.rawPhone || normalizedPhone,
          name: conversationEntry?.contactName || "",
          sent: false,
          delivered: false,
          read: false,
          failed: false,
          replied: false,
          replyCount: 0,
          status: "pending",
          lastSentAt: null,
          lastStatusAt: null,
          lastReplyAt: null,
          lastReplyText: "",
        });
      }

      const firstSentTime = firstSentTimeByConversation.get(conversationId);
      const replyTime = message.timestamp ? new Date(message.timestamp) : null;
      if (firstSentTime && replyTime && replyTime < firstSentTime) return;

      const detail = detailsByPhone.get(normalizedPhone);
      detail.replied = true;
      detail.replyCount += 1;
      detail.lastReplyAt = replyTime || detail.lastReplyAt;
      detail.lastReplyText = String(message.text || "").trim();
      detail.read = true;
      detail.delivered = true;
      if (this.getStatusScore(detail.status) < this.getStatusScore("read")) {
        detail.status = "read";
      }
    });

    const deliveryResults = Array.isArray(broadcast?.deliveryResults)
      ? broadcast.deliveryResults
      : [];
    deliveryResults.forEach((result) => {
      const normalizedPhone = this.normalizePhoneNumber(result?.phone || "");
      if (!normalizedPhone) return;

      if (!detailsByPhone.has(normalizedPhone)) {
        detailsByPhone.set(normalizedPhone, {
          phone: result?.phone || normalizedPhone,
          name: String(result?.name || "").trim(),
          sent: false,
          delivered: false,
          read: false,
          failed: false,
          replied: false,
          replyCount: 0,
          status: "pending",
          lastSentAt: null,
          lastStatusAt: null,
          lastReplyAt: null,
          lastReplyText: "",
          lastFailureReason: "",
        });
      }

      const detail = detailsByPhone.get(normalizedPhone);
      const status = String(result?.status || "").toLowerCase();
      const isFailed = result?.success === false && !result?.skipped;
      const isSkipped = Boolean(result?.skipped);

      if (isFailed) {
        detail.failed = true;
        detail.status = "failed";
        detail.lastFailureReason = String(
          result?.error || result?.reason || result?.policy?.error || "",
        ).trim();
        detail.lastFailureCode = String(
          result?.errorCode || result?.policy?.errorCode || "",
        ).trim();
        detail.lastStatusAt = detail.lastStatusAt || new Date();
      } else if (isSkipped) {
        detail.status = "pending";
        detail.lastFailureReason = String(result?.reason || "").trim();
        detail.lastFailureCode = String(
          result?.errorCode || result?.policy?.errorCode || "",
        ).trim();
      } else if (status === "sent" || result?.success === true) {
        detail.sent = true;
        if (!detail.status || detail.status === "pending") {
          detail.status = "sent";
        }
      }
    });

    // Final fallback: populate missing names from contacts table.
    const missingNamePhones = Array.from(detailsByPhone.entries())
      .filter(([, detail]) => !String(detail?.name || "").trim())
      .map(([normalizedPhone]) => normalizedPhone)
      .filter(Boolean);

    if (missingNamePhones.length > 0) {
      const contactPhoneRegex = missingNamePhones.map(
        (phone) => new RegExp(`${phone}$`),
      );
      const contacts = await Contact.find(
        mergeFilters(
          buildContactIdentityScopeFilter({
            companyId: broadcast.companyId,
            userId: broadcast.createdById,
          }),
          {
            $or: [
              { phone: { $in: missingNamePhones } },
              { phoneDigits: { $in: missingNamePhones } },
              ...contactPhoneRegex.flatMap((phoneRegex) => [
                { phone: phoneRegex },
                { phoneDigits: phoneRegex },
              ]),
            ],
          },
        ),
      )
        .select("phone name")
        .lean();

      const contactNameByPhone = new Map();
      contacts.forEach((contact) => {
        const normalized = this.normalizePhoneNumber(contact?.phone);
        const name = String(contact?.name || "").trim();
        if (normalized && name && !contactNameByPhone.has(normalized)) {
          contactNameByPhone.set(normalized, name);
        }
      });

      missingNamePhones.forEach((normalizedPhone) => {
        const detail = detailsByPhone.get(normalizedPhone);
        if (!detail) return;
        const fallbackName = contactNameByPhone.get(normalizedPhone);
        if (fallbackName) {
          detail.name = fallbackName;
        }
      });
    }

    const dispatches = await BroadcastDispatch.find({ broadcastId: broadcast._id })
      .select("recipientPhone status whatsappMessageId errorMessage lastFailureCode lastFailureReason retryCount lastAttemptAt sentAt attemptHistory")
      .sort({ recipientIndex: 1, _id: 1 })
      .lean();
    dispatches.forEach((dispatch) => {
      const detail = detailsByPhone.get(this.normalizePhoneNumber(dispatch.recipientPhone || ""));
      if (!detail) return;
      detail.dispatchKnown = true;
      detail.whatsappMessageId = dispatch.whatsappMessageId || "";
      detail.retryCount = Number(dispatch.retryCount || 0);
      detail.attemptHistory = Array.isArray(dispatch.attemptHistory) ? dispatch.attemptHistory : [];
      detail.lastAttemptAt = dispatch.lastAttemptAt || null;
      const dispatchStatus = String(dispatch.status || "").toLowerCase();
      if (["sent", "delivered", "read"].includes(dispatchStatus)) {
        detail.sent = true;
        if (this.getStatusScore(dispatchStatus) >= this.getStatusScore(detail.status)) detail.status = dispatchStatus;
      } else if (dispatchStatus === "failed") {
        detail.failed = true;
        if (!detail.sent && !detail.delivered && !detail.read) detail.status = "failed";
        detail.lastFailureReason = dispatch.lastFailureReason || dispatch.errorMessage || detail.lastFailureReason;
        detail.lastFailureCode = dispatch.lastFailureCode || detail.lastFailureCode;
      } else if (["pending", "sending"].includes(dispatchStatus)) {
        detail.status = dispatchStatus;
      }
    });

    return Array.from(detailsByPhone.values()).map((detail) => ({
      ...detail,
      lastSentAt: detail.lastSentAt || null,
      lastStatusAt: detail.lastStatusAt || null,
      lastReplyAt: detail.lastReplyAt || null,
    }));
  }

  buildRetryCandidateList(broadcast, recipientDetails = []) {
    const recipients = Array.isArray(broadcast?.recipients)
      ? broadcast.recipients
      : [];
    const detailsByNormalizedPhone = new Map();

    recipientDetails.forEach((detail) => {
      const normalized = this.normalizePhoneNumber(detail?.phone || "");
      if (!normalized) return;
      detailsByNormalizedPhone.set(normalized, detail);
    });

    const seen = new Set();
    const retryCandidates = [];

    recipients.forEach((recipient) => {
      const normalized = this.normalizePhoneNumber(
        recipient?.phone || recipient,
      );
      if (!normalized || seen.has(normalized)) return;
      seen.add(normalized);

      const detail = detailsByNormalizedPhone.get(normalized);
      const status = String(detail?.status || "").toLowerCase();
      // A missing status record is not proof that Meta rejected the message.
      // Only explicit pending rows, or known temporary failures, are safe.
      const failureCode = String(detail?.lastFailureCode || "").trim();
      const failureReason = String(detail?.lastFailureReason || "").trim();
      const retryableFailure = status === "failed" && isRetryableBroadcastFailure({
        errorCode: failureCode,
        reason: failureReason,
      });
      const shouldRetry = !detail?.sent && !detail?.delivered && !detail?.read && (
        (status === "pending" && detail?.dispatchKnown === true) || retryableFailure
      );

      if (!shouldRetry) return;

      retryCandidates.push({
        phone: recipient?.phone || recipient,
        name: recipient?.name || "",
        variables: Array.isArray(recipient?.variables)
          ? recipient.variables
          : [],
        attributes:
          recipient?.attributes && typeof recipient.attributes === "object"
            ? recipient.attributes
            : {},
        lastStatus: status || "pending",
      });
    });

    return retryCandidates;
  }

  async resolveCredentialsForBroadcast(broadcast, credentials = null) {
    if (credentials) return credentials;

    const authHeader = String(broadcast?.authHeaderSnapshot || "").trim();
    if (authHeader.startsWith("Bearer ")) {
      try {
        const fetched = await getWhatsAppCredentialsForUser({
          authHeader,
          userId: String(broadcast?.createdById || ""),
        });
        if (fetched) {
          return fetched;
        }
      } catch (error) {
        console.error(
          `Failed to fetch admin credentials for scheduled broadcast ${broadcast?._id}:`,
          error.message,
        );
      }
    }

    const snapshot = broadcast?.credentialsSnapshot || null;
    const accessToken = String(
      snapshot?.accessToken || snapshot?.whatsappToken || "",
    ).trim();
    const businessAccountId = String(
      snapshot?.businessAccountId || snapshot?.whatsappBusiness || "",
    ).trim();
    const phoneNumberId = String(
      snapshot?.phoneNumberId || snapshot?.whatsappId || "",
    ).trim();

    if (accessToken && businessAccountId && phoneNumberId) {
      return {
        accessToken,
        businessAccountId,
        phoneNumberId,
        whatsappToken: accessToken,
        whatsappBusiness: businessAccountId,
        whatsappId: phoneNumberId,
        twilioId: snapshot?.twilioId || null,
      };
    }

    const envAccessToken = String(
      process.env.WHATSAPP_ACCESS_TOKEN || "",
    ).trim();
    const envBusinessAccountId = String(
      process.env.WHATSAPP_BUSINESS_ACCOUNT_ID || "",
    ).trim();
    const envPhoneNumberId = String(
      process.env.WHATSAPP_PHONE_NUMBER_ID || "",
    ).trim();

    if (envAccessToken && envBusinessAccountId && envPhoneNumberId) {
      return {
        accessToken: envAccessToken,
        businessAccountId: envBusinessAccountId,
        phoneNumberId: envPhoneNumberId,
        whatsappToken: envAccessToken,
        whatsappBusiness: envBusinessAccountId,
        whatsappId: envPhoneNumberId,
        twilioId: null,
      };
    }

    return null;
  }

  resolveTrustedBroadcastPhoneNumberId(broadcast, credentials) {
    const phoneNumberId = String(credentials?.phoneNumberId || credentials?.whatsappId || '').trim();
    if (!phoneNumberId) return '';

    const snapshotPhoneNumberId = String(
      broadcast?.credentialsSnapshot?.phoneNumberId ||
      broadcast?.credentialsSnapshot?.whatsappId ||
      ''
    ).trim();
    if (snapshotPhoneNumberId === phoneNumberId) return phoneNumberId;

    const credentialSource = String(credentials?.credentialSource || '').trim().toLowerCase();
    if (credentialSource.includes('admin_user_credentials')) return phoneNumberId;

    // Global environment credentials are not sufficient proof of tenant/account
    // ownership for a broadcast, so leave the Message field unset.
    return '';
  }

  async resolveTemplatePreviewTextFromMeta(
    templateName,
    language,
    credentials,
  ) {
    try {
      const listResult = await whatsappService.getTemplateList(
        credentials || null,
      );
      if (!listResult?.success) return null;

      const templates = listResult?.data?.data || [];
      const requested = String(templateName || "")
        .trim()
        .toLowerCase();
      const requestedLanguage = String(language || "")
        .trim()
        .toLowerCase();

      const matchedTemplate = templates.find(
        (t) =>
          String(t.name || "")
            .trim()
            .toLowerCase() === requested &&
          String(t.language || "")
            .trim()
            .toLowerCase() === requestedLanguage &&
          String(t.status || "").trim().toUpperCase() === "APPROVED",
      );

      if (!matchedTemplate || !Array.isArray(matchedTemplate.components)) {
        return null;
      }

      const bodyComponent = matchedTemplate.components.find(
        (component) => String(component.type || "").toUpperCase() === "BODY",
      );
      const bodyText = bodyComponent?.text || "";
      if (!bodyText) return null;

      return String(bodyText);
    } catch (error) {
      console.error(
        "Failed to resolve template preview text from Meta:",
        error.message,
      );
      return null;
    }
  }

  // Process template variables - matching Python reference format
  processTemplateVariables(templateContent, variables, rowData = {}) {
    let processedContent = String(templateContent || "");
    if (!processedContent) return "";

    if (rowData && typeof rowData === "object") {
      Object.keys(rowData).forEach((columnName) => {
        if (columnName === "phone") return;
        const placeholder = new RegExp(`\\{${columnName}\\}`, "g");
        processedContent = processedContent.replace(
          placeholder,
          rowData[columnName] || "",
        );
      });
    }

    // Support both {{1}} and {var1} formats like Python reference
    variables.forEach((varValue, index) => {
      // Replace {{1}} format
      const placeholder1 = new RegExp(`\\{\\{${index + 1}\\}\\}`, "g");
      processedContent = processedContent.replace(placeholder1, varValue);

      // Replace {var1} format
      const placeholder2 = new RegExp(`\\{var${index + 1}\\}`, "g");
      processedContent = processedContent.replace(placeholder2, varValue);
    });

    return processedContent;
  }

  classifySendError(errorPayload) {
    const raw = String(
      errorPayload?.error?.message ||
        errorPayload?.message ||
        errorPayload ||
        "",
    );
    const codeMatch = raw.match(/\b(13[0-9]{4}|63[0-9]{3})\b/);
    const errorCode = codeMatch ? codeMatch[1] : "";
    if (errorCode === "131049") {
      return {
        errorCode,
        retryable: false,
        errorMessage: raw,
      };
    }
    const retryableCodes = new Set([
      "131056",
      "131016",
      "63018",
    ]);
    const retryable =
      (errorCode !== "131048" && retryableCodes.has(errorCode)) ||
      (errorCode !== "131048" &&
        /timeout|temporar|temporarily|rate limit|try again/i.test(raw));

    return {
      errorCode,
      retryable,
      errorMessage: raw,
    };
  }

  getBroadcastRateLimitScopeKey({ broadcast = null, credentials = null } = {}) {
    const phoneNumberId = String(
      credentials?.phoneNumberId ||
        credentials?.whatsappId ||
        broadcast?.credentialsSnapshot?.phoneNumberId ||
        broadcast?.credentialsSnapshot?.whatsappId ||
        "",
    ).trim();
    if (phoneNumberId) {
      return `phone:${phoneNumberId}`;
    }

    const businessAccountId = String(
      credentials?.businessAccountId ||
        credentials?.whatsappBusiness ||
        broadcast?.credentialsSnapshot?.businessAccountId ||
        broadcast?.credentialsSnapshot?.whatsappBusiness ||
        "",
    ).trim();
    if (businessAccountId) {
      return `waba:${businessAccountId}`;
    }

    return `broadcast:${String(broadcast?._id || broadcast?.id || "unknown").trim()}`;
  }

  async enforceBroadcastRateLimit({
    broadcast = null,
    credentials = null,
    weight = 1,
  } = {}) {
    if (isRedisDisabled) {
      return { limited: false };
    }

    const scopeKey = this.getBroadcastRateLimitScopeKey({
      broadcast,
      credentials,
    });
    const redisKey = `broadcast:rate:${scopeKey}`;
    const increment = Math.max(1, Number(weight) || 1);

    const count = await broadcastRateLimiterRedis.incrby(redisKey, increment);
    if (count === increment) {
      await broadcastRateLimiterRedis.expire(
        redisKey,
        Math.ceil(BROADCAST_RATE_LIMIT_WINDOW_MS / 1000),
      );
    }

    if (count > BROADCAST_RATE_LIMIT_MAX) {
      const ttlSeconds = await broadcastRateLimiterRedis.ttl(redisKey);
      const retryAfterMs = Math.max(
        BROADCAST_RATE_LIMIT_WINDOW_MS,
        Number(ttlSeconds) > 0
          ? Number(ttlSeconds) * 1000
          : BROADCAST_RATE_LIMIT_WINDOW_MS,
      );
      const error = new Error("Broadcast rate limited");
      error.rateLimited = true;
      error.retryAfterMs = retryAfterMs;
      error.scopeKey = scopeKey;
      error.rateLimitKey = redisKey;
      throw error;
    }

    return {
      limited: false,
      count,
      scopeKey,
      rateLimitKey: redisKey,
    };
  }

  async getBroadcastRateLimitSnapshot({
    broadcastId = null,
    credentials = null,
  } = {}) {
    if (isRedisDisabled) {
      return {
        enabled: false,
        count: 0,
        ttlMs: 0,
        max: BROADCAST_RATE_LIMIT_MAX,
        windowMs: BROADCAST_RATE_LIMIT_WINDOW_MS,
        scopeKey: null,
        rateLimitKey: null,
      };
    }

    let broadcast = null;
    if (broadcastId) {
      broadcast = await Broadcast.findById(broadcastId)
        .select("_id credentialsSnapshot createdById companyId")
        .lean();
    }

    const snapshotCredentials =
      credentials ||
      (broadcast?.credentialsSnapshot
        ? {
            phoneNumberId: broadcast.credentialsSnapshot.phoneNumberId,
            whatsappId: broadcast.credentialsSnapshot.whatsappId,
            businessAccountId: broadcast.credentialsSnapshot.businessAccountId,
            whatsappBusiness: broadcast.credentialsSnapshot.whatsappBusiness,
          }
        : null);

    const scopeKey = this.getBroadcastRateLimitScopeKey({
      broadcast,
      credentials: snapshotCredentials,
    });
    const rateLimitKey = `broadcast:rate:${scopeKey}`;

    const [countRaw, ttlSeconds] = await Promise.all([
      broadcastRateLimiterRedis.get(rateLimitKey),
      broadcastRateLimiterRedis.ttl(rateLimitKey),
    ]);

    return {
      enabled: true,
      count: Math.max(0, Number(countRaw || 0) || 0),
      ttlMs: Math.max(0, Number(ttlSeconds || 0) || 0) * 1000,
      max: BROADCAST_RATE_LIMIT_MAX,
      windowMs: BROADCAST_RATE_LIMIT_WINDOW_MS,
      scopeKey,
      rateLimitKey,
    };
  }

  normalizeBroadcastCredentialsSnapshot(credentials = null) {
    if (!credentials || typeof credentials !== "object") return null;

    const accessToken = String(
      credentials.accessToken || credentials.whatsappToken || "",
    ).trim();
    const businessAccountId = String(
      credentials.businessAccountId || credentials.whatsappBusiness || "",
    ).trim();
    const phoneNumberId = String(
      credentials.phoneNumberId || credentials.whatsappId || "",
    ).trim();

    if (!accessToken || !businessAccountId || !phoneNumberId) return null;

    return {
      accessToken,
      businessAccountId,
      phoneNumberId,
      whatsappToken: accessToken,
      whatsappBusiness: businessAccountId,
      whatsappId: phoneNumberId,
      twilioId: credentials.twilioId || null,
    };
  }

  async resolveVerifiedBroadcastCredentials(broadcastData = {}) {
    const companyId = String(broadcastData.companyId || "").trim();
    if (!companyId) {
      throw new Error("Broadcast company is required for WhatsApp credentials");
    }

    let credentials = broadcastData.credentials || null;
    if (!credentials && broadcastData.credentialsSnapshot) {
      credentials = broadcastData.credentialsSnapshot;
    }

    if (!credentials || !credentials.companyId) {
      const fetchedCredentials = await getWhatsAppCredentialsForUser({
        authHeader: broadcastData.authHeaderSnapshot || "",
        userId: String(broadcastData.createdById || "").trim() || null,
      });
      if (fetchedCredentials) credentials = fetchedCredentials;
    }

    const snapshot = this.normalizeBroadcastCredentialsSnapshot(credentials);
    const credentialCompanyId = String(credentials?.companyId || "").trim();
    if (!snapshot || !credentialCompanyId || credentialCompanyId !== companyId) {
      throw new Error("Verified WhatsApp credentials do not belong to the broadcast company");
    }

    return snapshot;
  }

  async resolveLegacyBroadcastWhatsAppIdentity(broadcast) {
    const companyId = String(broadcast?.companyId || "").trim();
    if (!companyId) {
      return { success: false, error: "Broadcast company is required for stats" };
    }

    const dispatches = await BroadcastDispatch.find({
      broadcastId: broadcast._id,
      companyId: broadcast.companyId,
    }).select("messageId whatsappMessageId userId").lean();
    if (!dispatches.length) {
      return {
        success: false,
        error: "Broadcast dispatch ownership evidence is unavailable for this legacy broadcast",
      };
    }
    const messageIds = dispatches
      .map((dispatch) => String(dispatch?.messageId || "").trim())
      .filter(Boolean);
    const whatsappMessageIds = dispatches
      .map((dispatch) => String(dispatch?.whatsappMessageId || "").trim())
      .filter(Boolean);
    const dispatchOwnerIds = new Set(
      dispatches.map((dispatch) => String(dispatch?.userId || "").trim()).filter(Boolean),
    );

    const messageFilters = [{ broadcastId: broadcast._id }];
    if (messageIds.length) messageFilters.push({ _id: { $in: messageIds } });
    if (whatsappMessageIds.length) {
      messageFilters.push({ whatsappMessageId: { $in: whatsappMessageIds } });
    }

    const candidates = await Message.aggregate([
      {
        $match: {
          companyId: broadcast.companyId,
          sender: "agent",
          phoneNumberId: { $nin: [null, ""] },
          $or: messageFilters,
        },
      },
      {
        $group: {
          _id: "$phoneNumberId",
          count: { $sum: 1 },
          latest: { $max: "$timestamp" },
          userIds: { $addToSet: "$userId" },
        },
      },
      { $sort: { count: -1, latest: -1 } },
    ]);

    const verified = [];
    for (const candidate of candidates) {
      const phoneNumberId = String(candidate?._id || "").trim();
      if (!phoneNumberId) continue;

      const mapping = await resolveWhatsAppUserMappingByPhoneNumberId(phoneNumberId);
      const mappedCompanyId = String(mapping?.companyId || "").trim();
      if (mappedCompanyId && mappedCompanyId !== companyId) continue;

      const ownerUserId = String(
        mapping?.userId ||
          candidate?.userIds?.find(Boolean) ||
          broadcast.createdById ||
          "",
      ).trim();
      const candidateOwnerIds = (candidate?.userIds || [])
        .map((userId) => String(userId || "").trim())
        .filter(Boolean);
      if (
        dispatchOwnerIds.size > 0 &&
        !candidateOwnerIds.some((userId) => dispatchOwnerIds.has(userId))
      ) {
        continue;
      }
      const credentials = ownerUserId
        ? await getWhatsAppCredentialsByUserId(ownerUserId)
        : null;
      const credentialCompanyId = String(credentials?.companyId || "").trim();
      const credentialPhoneNumberId = String(
        credentials?.phoneNumberId || credentials?.whatsappId || "",
      ).trim();
      if (credentials && (
        credentialCompanyId !== companyId ||
        credentialPhoneNumberId !== phoneNumberId
      )) continue;

      verified.push({
        phoneNumberId,
        businessAccountId: credentials
          ? String(
              credentials.businessAccountId || credentials.whatsappBusiness || "",
            ).trim()
          : "",
        count: Number(candidate.count || 0),
      });
    }

    if (verified.length !== 1) {
      return {
        success: false,
        error:
          verified.length > 1
            ? "Multiple verified WhatsApp accounts match this broadcast"
            : "Verified WhatsApp account identity is unavailable for this legacy broadcast",
      };
    }

    return { success: true, identity: verified[0] };
  }

  async createBroadcast(broadcastData, broadcaster = null) {
    try {
      broadcastData = this.normalizeBroadcastPolicies(broadcastData || {});
      broadcastData.credentialsSnapshot =
        await this.resolveVerifiedBroadcastCredentials(broadcastData);
      delete broadcastData.credentials;
      const audienceSource =
        broadcastData?.audienceSource &&
        typeof broadcastData.audienceSource === "object"
          ? broadcastData.audienceSource
          : {};
      const hasProvidedRecipients = Array.isArray(broadcastData.recipients);
      const providedRecipients = hasProvidedRecipients
        ? broadcastData.recipients
        : [];
      const hasAudienceSelection =
        Boolean(String(audienceSource?.mode || "").trim()) ||
        Boolean(String(audienceSource?.segmentId || "").trim()) ||
        Boolean(String(audienceSource?.broadcastId || "").trim()) ||
        Boolean(String(audienceSource?.importJobId || "").trim()) ||
        Boolean(Array.isArray(audienceSource?.contactIds) && audienceSource.contactIds.length);

      if (!hasProvidedRecipients || providedRecipients.length === 0) {
        if (hasAudienceSelection) {
          const resolvedAudience = await resolveAudienceRecipients({
            companyId: broadcastData.companyId || null,
            userId: broadcastData.createdById || null,
            mode: audienceSource.mode || "manual_contacts",
            segmentId: audienceSource.segmentId || "",
            broadcastId: audienceSource.broadcastId || "",
            importJobId: audienceSource.importJobId || "",
            contacts: Array.isArray(audienceSource.contacts)
              ? audienceSource.contacts
              : [],
            contactIds: Array.isArray(audienceSource.contactIds)
              ? audienceSource.contactIds
              : [],
            filters: {
              ...(broadcastData.audienceFilters &&
              typeof broadcastData.audienceFilters === "object"
                ? broadcastData.audienceFilters
                : {}),
              messageType: broadcastData.messageType || "template",
              templateCategory: broadcastData.templateCategory || "",
            },
          });

          broadcastData.recipients = resolvedAudience.recipients;
          broadcastData.recipientCount = resolvedAudience.recipients.length;
          broadcastData.audienceSnapshot = {
            mode: resolvedAudience.mode,
            sourceId: resolvedAudience.source
              ? String(resolvedAudience.source._id || resolvedAudience.source.id || "")
              : "",
            sourceName: resolvedAudience.source
              ? String(resolvedAudience.source.name || "")
              : String(audienceSource.label || ""),
            sourceType: String(audienceSource.mode || resolvedAudience.mode || ""),
            summary: resolvedAudience.summary,
            recipients: resolvedAudience.recipients,
            invalidRecipients: resolvedAudience.invalidRecipients,
            resolvedAt: new Date(),
          };
          broadcastData.audienceSource = {
            ...audienceSource,
            recipientCount: resolvedAudience.recipients.length,
            selectedContactCount: resolvedAudience.summary.selectedContactCount,
            hasContactIds: Array.isArray(audienceSource.contactIds)
              ? audienceSource.contactIds.length > 0
              : false,
          };
        } else {
          broadcastData.recipients = [];
          broadcastData.recipientCount = 0;
        }
      } else if (
        !broadcastData.audienceSnapshot ||
        typeof broadcastData.audienceSnapshot !== "object" ||
        !Array.isArray(broadcastData.audienceSnapshot.recipients)
      ) {
        broadcastData.audienceSnapshot = {
          mode: String(audienceSource.mode || "manual_contacts"),
          sourceId: String(
            audienceSource.segmentId ||
              audienceSource.broadcastId ||
              audienceSource.importJobId ||
              "",
          ),
          sourceName: String(audienceSource.label || ""),
          sourceType: String(audienceSource.mode || "manual_contacts"),
          summary: {
            selectedContactCount: broadcastData.recipients.length,
            validRecipientCount: broadcastData.recipients.length,
            invalidRecipientCount: 0,
          },
          recipients: broadcastData.recipients,
          invalidRecipients: [],
          resolvedAt: new Date(),
        };
        broadcastData.audienceSource = {
          ...audienceSource,
          recipientCount: broadcastData.recipients.length,
          selectedContactCount: broadcastData.recipients.length,
          hasContactIds: Array.isArray(audienceSource.contactIds)
            ? audienceSource.contactIds.length > 0
            : false,
        };
      }

      broadcastData.recipients = this.dedupeBroadcastRecipients(
        Array.isArray(broadcastData.recipients) ? broadcastData.recipients : [],
      );
      broadcastData.recipientCount = broadcastData.recipients.length;
      if (broadcastData.audienceSnapshot) {
        broadcastData.audienceSnapshot = {
          ...broadcastData.audienceSnapshot,
          recipients: broadcastData.recipients,
          summary: {
            ...(broadcastData.audienceSnapshot.summary || {}),
            selectedContactCount: broadcastData.recipients.length,
            validRecipientCount: broadcastData.recipients.length,
          },
        };
      }
      if (broadcastData.audienceSource) {
        broadcastData.audienceSource = {
          ...broadcastData.audienceSource,
          recipientCount: broadcastData.recipients.length,
        };
      }

      const templateVariables = this.normalizeTemplateVariables(
        broadcastData.variables || broadcastData.templateParameters || [],
      );
      if (templateVariables.length > 0) {
        broadcastData.variables = templateVariables;
      }
      delete broadcastData.templateParameters;
      // If scheduledAt is provided, set status to 'scheduled'
      if (broadcastData.scheduledAt) {
        broadcastData.status = "scheduled";
        // Handle timezone properly - datetime-local comes without timezone info
        // Parse it as local time and preserve it exactly
        const scheduledDate = new Date(broadcastData.scheduledAt);

        // Check if the parsed date is valid
        if (isNaN(scheduledDate.getTime())) {
          return { success: false, error: "Invalid scheduled time format" };
        }
        if (scheduledDate.getTime() <= Date.now()) {
          return {
            success: false,
            error: "Scheduled time must be in the future",
          };
        }

        console.log(
          "📅 Original scheduledAt input:",
          broadcastData.scheduledAt,
        );
        console.log("📅 Parsed Date object:", scheduledDate);
        console.log("📅 Date string (local):", scheduledDate.toString());
        console.log("📅 Date string (UTC):", scheduledDate.toUTCString());
        console.log(
          "🔧 Timezone offset minutes:",
          scheduledDate.getTimezoneOffset(),
        );

        // Store the date as-is without timezone manipulation
        // MongoDB will store it in UTC and the comparison will work correctly
        broadcastData.scheduledAt = scheduledDate;
      }

      // createdBy is assigned by the authenticated route, never the WhatsApp owner.
      broadcastData.createdByName = broadcastData.createdBy;
      const broadcast = await Broadcast.create(broadcastData);
      console.info('[BroadcastCreator] saved', JSON.stringify({
        broadcastId: String(broadcast._id),
        creatorId: String(broadcast.createdById || ''),
        creatorName: broadcast.createdByName || broadcast.createdBy || '',
        creatorRole: broadcast.createdByWorkspaceRole || '',
      }));
      console.log(
        "✅ Created broadcast with scheduledAt:",
        broadcast.scheduledAt,
      );
      this.emitBroadcastRealtimeEvent(broadcaster, {
        type: "broadcast_created",
        broadcast: broadcast.toObject ? broadcast.toObject() : broadcast,
      });
      return { success: true, data: broadcast };
    } catch (error) {
      console.error("❌ Error creating broadcast:", error);
      return { success: false, error: error.message };
    }
  }

  async duplicateBroadcastDraft(
    broadcastId,
    {
      createdById = null,
      createdBy = "",
      createdByEmail = "",
      createdByWorkspaceRole = "",
      name = "",
      broadcaster = null,
      credentials = null,
    } = {},
  ) {
    try {
      const source = await Broadcast.findById(broadcastId).lean();
      if (!source) {
        return { success: false, error: "Broadcast not found" };
      }

      const sourceSnapshot =
        source?.audienceSnapshot && typeof source.audienceSnapshot === "object"
          ? source.audienceSnapshot
          : {};
      const sourceAudience =
        source?.audienceSource && typeof source.audienceSource === "object"
          ? source.audienceSource
          : {};
      const sourceRecipients = Array.isArray(source?.recipients)
        ? source.recipients
        : Array.isArray(sourceSnapshot?.recipients)
          ? sourceSnapshot.recipients
          : [];

      let recipients = sourceRecipients;
      let audienceSnapshot = {
        ...sourceSnapshot,
        resolvedAt: new Date(),
        sourceBroadcastId: String(source._id || ""),
        sourceBroadcastName: String(source.name || ""),
      };

      if (!recipients.length) {
        const resolvedAudience = await resolveAudienceRecipients({
          companyId: source.companyId || null,
          userId: source.createdById || createdById || null,
          mode:
            String(sourceAudience.mode || sourceSnapshot?.mode || "past_broadcast")
              .trim()
              .toLowerCase() || "past_broadcast",
          segmentId: sourceAudience.segmentId || "",
          broadcastId: String(source._id || ""),
          importJobId: sourceAudience.importJobId || "",
          contacts: [],
          contactIds: Array.isArray(sourceAudience.contactIds)
            ? sourceAudience.contactIds
            : [],
          filters: {
            messageType: source.messageType || "template",
            templateCategory: source.templateCategory || "",
          },
        });
        recipients = resolvedAudience.recipients;
        audienceSnapshot = {
          ...resolvedAudience.source?.audienceSnapshot,
          ...audienceSnapshot,
          mode: resolvedAudience.mode,
          summary: resolvedAudience.summary,
          recipients: resolvedAudience.recipients,
          invalidRecipients: resolvedAudience.invalidRecipients,
        };
      }

      const cloneName = String(
        name || `${source.name || "Broadcast"} Copy`,
      ).trim();

      const payload = {
        name: cloneName,
        companyId: source.companyId || null,
        messageType: source.messageType || "text",
        message: source.message || "",
        templateName: source.templateName || "",
        templateCategory: source.templateCategory || "",
        templateContent: source.templateContent || "",
        language: source.language || "en_US",
        templateId: source.templateId || undefined,
        mediaUrl: source.mediaUrl || "",
        mediaType: source.mediaType || "",
        mediaFileName: source.mediaFileName || "",
        recipients,
        recipientCount: recipients.length,
        audienceSource: {
          ...sourceAudience,
          mode: String(
            sourceAudience.mode ||
              sourceSnapshot?.mode ||
              "past_broadcast",
          )
            .trim()
            .toLowerCase() || "past_broadcast",
          broadcastId: String(source._id || ""),
          label: String(source.name || ""),
          sourceName: String(source.name || ""),
          recipientCount: recipients.length,
          selectedContactCount:
            Number(sourceSnapshot?.summary?.selectedContactCount || recipients.length) ||
            recipients.length,
          hasContactIds: Array.isArray(sourceAudience.contactIds)
            ? sourceAudience.contactIds.length > 0
            : false,
        },
        audienceSnapshot: {
          ...audienceSnapshot,
          mode: String(
            audienceSnapshot?.mode ||
              sourceAudience.mode ||
              "past_broadcast",
          )
            .trim()
            .toLowerCase() || "past_broadcast",
          sourceId: String(source._id || ""),
          sourceName: String(source.name || ""),
          sourceType: "past_broadcast",
          summary: {
            ...(audienceSnapshot?.summary || {}),
            selectedContactCount: recipients.length,
            validRecipientCount: recipients.length,
            invalidRecipientCount: 0,
          },
          recipients,
          invalidRecipients: [],
          clonedFromBroadcastId: String(source._id || ""),
          clonedFromBroadcastName: String(source.name || ""),
          resolvedAt: new Date(),
        },
        deliveryPolicy: source.deliveryPolicy || {},
        retryPolicy: source.retryPolicy || {},
        compliancePolicy: source.compliancePolicy || {},
        variables: source.variables || undefined,
        createdBy,
        createdById,
        createdByEmail,
        createdByWorkspaceRole,
        authHeaderSnapshot: "",
        credentials,
        credentialsSnapshot: credentials
          ? {
              accessToken: credentials.accessToken || credentials.whatsappToken || null,
              businessAccountId: credentials.businessAccountId || credentials.whatsappBusiness || null,
              phoneNumberId: credentials.phoneNumberId || credentials.whatsappId || null,
              whatsappToken: credentials.whatsappToken || credentials.accessToken || null,
              whatsappBusiness: credentials.whatsappBusiness || credentials.businessAccountId || null,
              whatsappId: credentials.whatsappId || credentials.phoneNumberId || null,
              twilioId: credentials.twilioId || null,
            }
          : source.credentialsSnapshot || undefined,
      };

      const created = await this.createBroadcast(payload, broadcaster);
      if (!created?.success) {
        return created;
      }

      return {
        success: true,
        data: created.data,
      };
    } catch (error) {
      return { success: false, error: error.message };
    }
  }

  async createBroadcastDraftFromSegment(
    segmentId,
    {
      createdById = null,
      createdBy = "",
      createdByEmail = "",
      createdByWorkspaceRole = "",
      name = "",
      broadcaster = null,
      credentials = null,
    } = {},
  ) {
    try {
      const segment = await AudienceSegment.findById(segmentId).lean();
      if (!segment) {
        return { success: false, error: "Audience group not found" };
      }

      const segmentRecipients = Array.isArray(segment.contacts)
        ? segment.contacts
        : [];
      if (!segmentRecipients.length) {
        return {
          success: false,
          error: "Audience group has no contacts",
        };
      }

      const broadcastName = String(
        name || `${segment.name || "Group"} Broadcast`,
      ).trim();

      const audienceRecipients = segmentRecipients
        .map((contact) => ({
          phone: String(contact?.phone || "").trim(),
          name: String(contact?.name || "").trim(),
          contactId: String(contact?.contactId || "").trim(),
          sourceType:
            String(contact?.sourceType || "segment").trim() || "segment",
          whatsappOptInStatus:
            String(contact?.whatsappOptInStatus || "unknown").trim() ||
            "unknown",
          attributes: contact,
        }))
        .filter((recipient) => Boolean(recipient.phone));

      const payload = {
        name: broadcastName,
        companyId: segment.companyId || null,
        messageType: "template",
        message: "",
        templateName: "",
        templateCategory: "",
        templateContent: "",
        language: "en_US",
        recipients: audienceRecipients,
        recipientCount: audienceRecipients.length,
        audienceSource: {
          mode: "saved_group",
          segmentId: String(segment._id || ""),
          label: String(segment.name || ""),
          sourceName: String(segment.name || ""),
          recipientCount: audienceRecipients.length,
          selectedContactCount: audienceRecipients.length,
          hasContactIds: audienceRecipients.some((recipient) =>
            Boolean(String(recipient?.contactId || "").trim()),
          ),
        },
        audienceSnapshot: {
          mode: "saved_group",
          sourceId: String(segment._id || ""),
          sourceName: String(segment.name || ""),
          sourceType: "saved_group",
          summary: {
            selectedContactCount: audienceRecipients.length,
            validRecipientCount: audienceRecipients.length,
            invalidRecipientCount: 0,
          },
          recipients: audienceRecipients,
          invalidRecipients: [],
          resolvedAt: new Date(),
          sourceSegmentId: String(segment._id || ""),
          sourceSegmentName: String(segment.name || ""),
        },
        deliveryPolicy: {},
        retryPolicy: {},
        compliancePolicy: {},
        createdBy,
        createdById,
        createdByEmail,
        createdByWorkspaceRole,
        authHeaderSnapshot: "",
        credentials,
        credentialsSnapshot: credentials
          ? {
              accessToken: credentials.accessToken || credentials.whatsappToken || null,
              businessAccountId:
                credentials.businessAccountId || credentials.whatsappBusiness || null,
              phoneNumberId: credentials.phoneNumberId || credentials.whatsappId || null,
              whatsappToken: credentials.whatsappToken || credentials.accessToken || null,
              whatsappBusiness:
                credentials.whatsappBusiness || credentials.businessAccountId || null,
              whatsappId: credentials.whatsappId || credentials.phoneNumberId || null,
              twilioId: credentials.twilioId || null,
            }
          : undefined,
      };

      const created = await this.createBroadcast(payload, broadcaster);
      if (!created?.success) {
        return created;
      }

      return {
        success: true,
        data: created.data,
      };
    } catch (error) {
      return { success: false, error: error.message };
    }
  }

  async updateBroadcastDraft(
    broadcastId,
    updateData = {},
    { broadcaster = null, credentials = null } = {},
  ) {
    try {
      const existing = await Broadcast.findById(broadcastId);
      if (!existing) {
        return { success: false, error: "Broadcast not found" };
      }

      const currentStatus = String(existing.status || "").toLowerCase();
      if (["sending", "completed", "completed_with_errors", "failed"].includes(currentStatus)) {
        return {
          success: false,
          error: "Only draft, scheduled, or paused broadcasts can be edited",
        };
      }

      const nextData = {
        ...existing.toObject ? existing.toObject() : existing,
        ...preserveBroadcastCreator(existing, updateData && typeof updateData === "object" ? updateData : {}),
      };

      delete nextData._id;
      delete nextData.__v;
      delete nextData.createdAt;
      delete nextData.updatedAt;
      delete nextData.startedAt;
      delete nextData.completedAt;
      delete nextData.queueJobId;
      delete nextData.queueQueuedAt;
      delete nextData.queueLastError;
      delete nextData.deliveryResults;
      delete nextData.stats;
      delete nextData.retryOfBroadcastId;
      delete nextData.retryAttempt;

      if (updateData?.status) {
        nextData.status = String(updateData.status || "draft").trim().toLowerCase();
      }

      const audienceSource =
        nextData?.audienceSource && typeof nextData.audienceSource === "object"
          ? nextData.audienceSource
          : {};
      const providedRecipients = Array.isArray(nextData.recipients)
        ? nextData.recipients
        : [];
      const hasAudienceSelection =
        Boolean(String(audienceSource?.mode || "").trim()) ||
        Boolean(String(audienceSource?.segmentId || "").trim()) ||
        Boolean(String(audienceSource?.broadcastId || "").trim()) ||
        Boolean(String(audienceSource?.importJobId || "").trim()) ||
        Boolean(Array.isArray(audienceSource?.contactIds) && audienceSource.contactIds.length);

      if (!providedRecipients.length && hasAudienceSelection) {
        const resolvedAudience = await resolveAudienceRecipients({
          companyId: nextData.companyId || null,
          userId: nextData.createdById || existing.createdById || null,
          mode: audienceSource.mode || "manual_contacts",
          segmentId: audienceSource.segmentId || "",
          broadcastId: audienceSource.broadcastId || "",
          importJobId: audienceSource.importJobId || "",
          contacts: Array.isArray(audienceSource.contacts)
            ? audienceSource.contacts
            : [],
          contactIds: Array.isArray(audienceSource.contactIds)
            ? audienceSource.contactIds
            : [],
          filters: {
            ...(nextData.audienceFilters && typeof nextData.audienceFilters === "object"
              ? nextData.audienceFilters
              : {}),
            messageType: nextData.messageType || "template",
            templateCategory: nextData.templateCategory || "",
          },
        });

        nextData.recipients = resolvedAudience.recipients;
        nextData.recipientCount = resolvedAudience.recipients.length;
        nextData.audienceSnapshot = {
          mode: resolvedAudience.mode,
          sourceId: resolvedAudience.source
            ? String(resolvedAudience.source._id || resolvedAudience.source.id || "")
            : String(
                audienceSource.segmentId ||
                  audienceSource.broadcastId ||
                  audienceSource.importJobId ||
                  "",
              ),
          sourceName: resolvedAudience.source
            ? String(resolvedAudience.source.name || "")
            : String(audienceSource.label || ""),
          sourceType: String(audienceSource.mode || resolvedAudience.mode || ""),
          summary: resolvedAudience.summary,
          recipients: resolvedAudience.recipients,
          invalidRecipients: resolvedAudience.invalidRecipients,
          resolvedAt: new Date(),
        };
        nextData.audienceSource = {
          ...audienceSource,
          recipientCount: resolvedAudience.recipients.length,
          selectedContactCount: resolvedAudience.summary.selectedContactCount,
          hasContactIds: Array.isArray(audienceSource.contactIds)
            ? audienceSource.contactIds.length > 0
            : false,
        };
      } else if (!nextData.audienceSnapshot || typeof nextData.audienceSnapshot !== "object") {
        nextData.audienceSnapshot = {
          mode: String(audienceSource.mode || "manual_contacts"),
          sourceId: String(
            audienceSource.segmentId ||
              audienceSource.broadcastId ||
              audienceSource.importJobId ||
              "",
          ),
          sourceName: String(audienceSource.label || ""),
          sourceType: String(audienceSource.mode || "manual_contacts"),
          summary: {
            selectedContactCount: nextData.recipients.length,
            validRecipientCount: nextData.recipients.length,
            invalidRecipientCount: 0,
          },
          recipients: nextData.recipients,
          invalidRecipients: [],
          resolvedAt: new Date(),
        };
      }

      nextData.recipients = this.dedupeBroadcastRecipients(
        Array.isArray(nextData.recipients) ? nextData.recipients : [],
      );
      nextData.recipientCount = nextData.recipients.length;
      if (nextData.audienceSnapshot) {
        nextData.audienceSnapshot = {
          ...nextData.audienceSnapshot,
          recipients: nextData.recipients,
          summary: {
            ...(nextData.audienceSnapshot.summary || {}),
            selectedContactCount: nextData.recipients.length,
            validRecipientCount: nextData.recipients.length,
          },
        };
      }
      if (nextData.audienceSource) {
        nextData.audienceSource = {
          ...nextData.audienceSource,
          recipientCount: nextData.recipients.length,
        };
      }

      nextData.audienceSource = {
        ...(nextData.audienceSource || audienceSource),
        recipientCount: nextData.recipients.length,
        selectedContactCount:
          Number(nextData.audienceSnapshot?.summary?.selectedContactCount || nextData.recipients.length) ||
          nextData.recipients.length,
        hasContactIds: Array.isArray(audienceSource.contactIds)
          ? audienceSource.contactIds.length > 0
          : false,
      };

      const templateVariables = this.normalizeTemplateVariables(
        nextData.variables || nextData.templateParameters || [],
      );
      if (templateVariables.length > 0) {
        nextData.variables = templateVariables;
      }
      delete nextData.templateParameters;

      if (nextData.scheduledAt) {
        const scheduledDate = new Date(nextData.scheduledAt);
        if (isNaN(scheduledDate.getTime())) {
          return { success: false, error: "Invalid scheduled time format" };
        }
        if (scheduledDate.getTime() <= Date.now()) {
          return { success: false, error: "Scheduled time must be in the future" };
        }
        nextData.scheduledAt = scheduledDate;
        nextData.status = "scheduled";
      }

      nextData.updatedAt = new Date();

      await Broadcast.updateOne(
        { _id: broadcastId },
        {
          $set: nextData,
        },
        { runValidators: true },
      );

      const updated = await Broadcast.findById(broadcastId);
      this.emitBroadcastRealtimeEvent(broadcaster, {
        type: "broadcast_updated",
        action: "updated",
        broadcast: updated?.toObject ? updated.toObject() : updated,
      });

      return { success: true, data: updated };
    } catch (error) {
      return { success: false, error: error.message };
    }
  }

  async getCampaignSelectionBroadcasts(filters = {}) {
    try {
      const companyId = filters?.companyId || null;
      const createdById = filters?.createdById || null;
      const createdBy = String(filters?.createdBy || "").trim();
      const statusFilter = String(filters?.status || "").trim();
      const search = String(filters?.search || "").trim();
      const limit = Math.max(1, Math.min(50, Number(filters?.limit || 20)));
      const cursor = this.decodePaginationCursor(filters?.cursor || "");

      const query = {};
      const queryClauses = [];
      if (companyId) query.companyId = companyId;
      if (createdById) {
        query.createdById = createdById;
      } else if (createdBy) {
        queryClauses.push({
          $or: [
            { createdBy: { $regex: createdBy, $options: "i" } },
            { createdByEmail: { $regex: createdBy, $options: "i" } },
          ],
        });
      }

      if (statusFilter) {
        const statuses = statusFilter
          .split(",")
          .map((value) => String(value || "").trim())
          .filter(Boolean);
        if (statuses.length === 1) {
          query.status = statuses[0];
        } else if (statuses.length > 1) {
          query.status = { $in: statuses };
        }
      } else {
        query.status = { $in: ["completed", "completed_with_errors"] };
      }

      if (search) {
        query.name = { $regex: search, $options: "i" };
      }

      if (cursor?.createdAt && cursor?.id) {
        const createdAt = new Date(cursor.createdAt);
        if (!Number.isNaN(createdAt.getTime())) {
          query.$or = [
            { createdAt: { $lt: createdAt } },
            { createdAt, _id: { $lt: cursor.id } },
          ];
        }
      }

      const rows = await Broadcast.find(query)
        .select(
          "name status scheduledAt startedAt completedAt createdAt updatedAt recipientCount stats messageType templateName language audienceSource",
        )
        .sort({ createdAt: -1, _id: -1 })
        .limit(limit + 1)
        .lean();

      const hasMore = rows.length > limit;
      const items = rows.slice(0, limit).map((broadcast) => ({
        ...broadcast,
        sentCount: Number(broadcast?.stats?.sent || 0),
        completedCount: Number(broadcast?.stats?.sent || 0),
      }));
      const lastItem = items[items.length - 1] || null;

      return {
        success: true,
        data: {
          items,
          meta: {
            hasMore,
            nextCursor:
              hasMore && lastItem
                ? this.encodePaginationCursor({
                    createdAt: lastItem.createdAt,
                    id: String(lastItem._id || ""),
                  })
                : "",
            limit,
            count: items.length,
          },
        },
      };
    } catch (error) {
      return { success: false, error: error.message };
    }
  }

  async getBroadcastAudienceRecipients(broadcastId, filters = {}) {
    try {
      const broadcast = await Broadcast.findById(broadcastId)
        .select(
          "_id name companyId createdById recipientCount audienceSource audienceSnapshot recipients",
        )
        .lean();

      if (!broadcast) {
        return { success: false, error: "Broadcast not found" };
      }

      const companyId = filters?.companyId || broadcast.companyId || null;
      const createdById = filters?.createdById || broadcast.createdById || null;
      const search = String(filters?.search || "").trim();
      const limit = Math.max(1, Math.min(100, Number(filters?.limit || 50)));
      const cursor = this.decodePaginationCursor(filters?.cursor || "");
      const query = {
        broadcastId: broadcast._id,
        ...(companyId ? { companyId } : {}),
      };

      if (cursor?.recipientIndex !== undefined && cursor?.id) {
        const recipientIndex = Number(cursor.recipientIndex || 0);
        if (Number.isFinite(recipientIndex)) {
          query.$or = [
            { recipientIndex: { $gt: recipientIndex } },
            { recipientIndex, _id: { $gt: cursor.id } },
          ];
        }
      }

      if (search) {
        const searchPlan = buildContactSearchPlan(search);
        const contactQuery = {
          ...(companyId ? { companyId } : {}),
          ...(createdById ? { userId: createdById } : {}),
        };
        if (searchPlan.summaryClause) {
          Object.assign(contactQuery, searchPlan.summaryClause);
        }

        let contacts = [];
        if (Object.keys(contactQuery).length > 0) {
          contacts = await Contact.find(contactQuery)
            .select(
              "_id name phone phoneDigits email sourceType whatsappOptInStatus",
            )
            .limit(Math.max(limit * 10, 200))
            .lean();
        }

        if ((!contacts || contacts.length === 0) && searchPlan.fallbackClause) {
          const fallbackQuery = {
            ...(companyId ? { companyId } : {}),
            ...(createdById ? { userId: createdById } : {}),
            ...searchPlan.fallbackClause,
          };
          contacts = await Contact.find(fallbackQuery)
            .select(
              "_id name phone phoneDigits email sourceType whatsappOptInStatus",
            )
            .limit(Math.max(limit * 10, 200))
            .lean();
        }

        const candidatePhones = Array.from(
          new Set(
            (contacts || [])
              .map((contact) => String(contact?.phone || "").trim())
              .filter(Boolean),
          ),
        );

        if (candidatePhones.length === 0) {
          return {
            success: true,
            data: {
              items: [],
              meta: {
                hasMore: false,
                nextCursor: "",
                limit,
                count: 0,
                totalCount: 0,
              },
            },
          };
        }

        query.recipientPhone = { $in: candidatePhones };
      }

      const dispatches = await BroadcastDispatch.find(query)
        .select(
          "broadcastDispatchKey recipientPhone recipientIndex status sentAt failedAt whatsappMessageId messageText messageKind templateName templateLanguage createdAt updatedAt",
        )
        .sort({ recipientIndex: 1, _id: 1 })
        .limit(limit + 1)
        .lean();

      const hasMore = dispatches.length > limit;
      const pageDispatches = dispatches.slice(0, limit);
      const candidatePhones = pageDispatches
        .map((dispatch) => String(dispatch?.recipientPhone || "").trim())
        .filter(Boolean);
      const normalizedPhones = candidatePhones
        .map((phone) => this.normalizePhoneNumber(phone))
        .filter(Boolean);

      const contacts =
        candidatePhones.length > 0
          ? await Contact.find({
              ...(companyId ? { companyId } : {}),
              ...(createdById ? { userId: createdById } : {}),
              $or: [
                { phone: { $in: candidatePhones } },
                { phoneDigits: { $in: normalizedPhones } },
              ],
            })
              .select(
                "_id name phone phoneDigits email sourceType whatsappOptInStatus tags",
              )
              .lean()
          : [];

      const contactByPhone = new Map();
      for (const contact of contacts) {
        const exactPhone = String(contact?.phone || "").trim();
        const digitPhone = this.normalizePhoneNumber(contact?.phone || "");
        if (exactPhone && !contactByPhone.has(exactPhone)) {
          contactByPhone.set(exactPhone, contact);
        }
        if (digitPhone && !contactByPhone.has(digitPhone)) {
          contactByPhone.set(digitPhone, contact);
        }
      }

      const items = pageDispatches.map((dispatch) => {
        const exactPhone = String(dispatch?.recipientPhone || "").trim();
        const digitPhone = this.normalizePhoneNumber(exactPhone);
        const contact =
          contactByPhone.get(exactPhone) ||
          contactByPhone.get(digitPhone) ||
          null;
        return {
          dispatchId: String(dispatch?._id || ""),
          broadcastDispatchKey: String(dispatch?.broadcastDispatchKey || ""),
          recipientIndex: Number(dispatch?.recipientIndex || 0),
          phone: exactPhone,
          name: String(contact?.name || "").trim(),
          contactId: String(contact?._id || "").trim(),
          sourceType:
            String(contact?.sourceType || "campaign").trim() || "campaign",
          whatsappOptInStatus: String(
            contact?.whatsappOptInStatus || "",
          ).trim(),
          status: String(dispatch?.status || ""),
          sentAt: dispatch?.sentAt || null,
          failedAt: dispatch?.failedAt || null,
          messageText: String(dispatch?.messageText || "").trim(),
          messageKind: String(dispatch?.messageKind || "").trim(),
          templateName: String(dispatch?.templateName || "").trim(),
          templateLanguage: String(dispatch?.templateLanguage || "").trim(),
          data: contact || null,
        };
      });

      const lastItem = items[items.length - 1] || null;
      const totalCount = await BroadcastDispatch.countDocuments(query);

      return {
        success: true,
        data: {
          items,
          meta: {
            hasMore,
            nextCursor:
              hasMore && lastItem
                ? this.encodePaginationCursor({
                    recipientIndex: lastItem.recipientIndex,
                    id: lastItem.dispatchId,
                  })
                : "",
            limit,
            count: items.length,
            totalCount,
          },
        },
      };
    } catch (error) {
      return { success: false, error: error.message };
    }
  }

  async sendBroadcast(
    broadcastId,
    broadcaster,
    credentials = null,
    options = {},
  ) {
    try {
      const broadcast = await Broadcast.findById(broadcastId);
      if (!broadcast) {
        return { success: false, error: "Broadcast not found" };
      }

      const recipientSubset = Array.isArray(options?.recipientSubset)
        ? options.recipientSubset
        : null;
      const skipFinalize = Boolean(options?.skipFinalize);

      const retryPolicy = this.normalizeRetryPolicy(
        broadcast?.retryPolicy || {},
      );
      const deliveryPolicy = this.normalizeDeliveryPolicy(
        broadcast?.deliveryPolicy || {},
      );
      const compliancePolicy = this.normalizeCompliancePolicy(
        broadcast?.compliancePolicy || {},
      );

      if (this.isWithinQuietHours(deliveryPolicy?.quietHours || {})) {
        const action = String(
          deliveryPolicy?.quietHours?.action || "defer",
        ).toLowerCase();
        if (action === "defer") {
          const nextAllowedAt = this.computeNextAllowedTime(
            deliveryPolicy?.quietHours || {},
          );
          broadcast.status = "scheduled";
          broadcast.scheduledAt = nextAllowedAt;
          broadcast.analytics = {
            ...(broadcast.analytics || {}),
            deferred: Number(broadcast?.analytics?.deferred || 0) + 1,
          };
          await broadcast.save();
          this.emitBroadcastRealtimeEvent(broadcaster, {
            type: "broadcast_updated",
            action: "deferred",
            broadcast: broadcast.toObject ? broadcast.toObject() : broadcast,
          });
          return {
            success: true,
            data: {
              deferred: true,
              reason: "quiet_hours",
              nextAttemptAt: nextAllowedAt,
              broadcast,
            },
          };
        }
        if (action === "skip") {
          broadcast.status = "completed";
          broadcast.completedAt = new Date();
          const skippedRecipients = Array.isArray(broadcast?.recipients)
            ? broadcast.recipients.length
            : 0;
          broadcast.analytics = {
            ...(broadcast.analytics || {}),
            skippedQuietHours:
              Number(broadcast?.analytics?.skippedQuietHours || 0) +
              skippedRecipients,
          };
          await broadcast.save();
          this.emitBroadcastRealtimeEvent(broadcaster, {
            type: "broadcast_updated",
            action: "quiet_hours_skip",
            broadcast: broadcast.toObject ? broadcast.toObject() : broadcast,
          });
          return {
            success: true,
            data: {
              skipped: true,
              reason: "quiet_hours_skip",
              skippedRecipients,
              broadcast,
            },
          };
        }
      }

      const resolvedCredentials = await this.resolveCredentialsForBroadcast(
        broadcast,
        credentials,
      );

      if (!resolvedCredentials) {
        return {
          success: false,
          error: "WhatsApp credentials are not configured for this user",
        };
      }

      const broadcastSenderMeta = await this.resolveBroadcastSenderMeta({
        broadcast,
      });
      const trustedBroadcastPhoneNumberId = this.resolveTrustedBroadcastPhoneNumberId(
        broadcast,
        resolvedCredentials
      );

      console.log("🔍 Broadcast data being processed:", {
        _id: broadcast._id,
        name: broadcast.name,
        messageType: broadcast.messageType,
        templateName: broadcast.templateName,
        message: broadcast.message,
        language: broadcast.language,
        recipientsCount: broadcast.recipients?.length || 0,
      });

      if (!skipFinalize) {
        broadcast.status = "sending";
        broadcast.startedAt = new Date();
        await broadcast.save();
        this.emitBroadcastRealtimeEvent(broadcaster, {
          type: "broadcast_updated",
          action: "sending",
          broadcast: broadcast.toObject ? broadcast.toObject() : broadcast,
        });
      } else if (String(broadcast.status || "").toLowerCase() !== "sending") {
        await Broadcast.updateOne(
          { _id: broadcast._id },
          {
            $set: {
              status: "sending",
              startedAt: new Date(),
              updatedAt: new Date(),
            },
          },
        );
      }

      const results = [];
      const recordResult = skipFinalize
        ? () => {}
        : (entry) => results.push(entry);
      let successful = 0;
      let failed = 0;
      let suppressed = 0;
      let retried = 0;
      const failureCodeBreakdown =
        broadcast?.analytics?.failureCodeBreakdown &&
        typeof broadcast.analytics.failureCodeBreakdown === "object"
          ? { ...broadcast.analytics.failureCodeBreakdown }
          : {};
      let usageBatchCount = 0;
      const usageBatchSize = Number(process.env.BROADCAST_USAGE_BATCH || 50);
      const sendDelayMs = Math.max(
        0,
        Number(process.env.BROADCAST_SEND_DELAY_MS || 100),
      );
      const batchSize = Math.max(
        1,
        Math.min(50, Number(deliveryPolicy?.batchSize || 50)),
      );
      const batchDelayMs =
        Math.max(0, Number(deliveryPolicy?.batchDelaySeconds || 5)) * 1000;
      const suppressionSet = new Set(
        (compliancePolicy?.suppressionListPhones || [])
          .map((phone) => this.normalizePhoneNumber(phone))
          .filter(Boolean),
      );
      let templatePreviewText = null;
      const explicitTemplateCategory = toCleanString(
        broadcast?.templateCategory || "",
      ).toLowerCase();
      let templateCategoryRaw = explicitTemplateCategory;
      if (!templateCategoryRaw && broadcast.messageType === "template") {
        templateCategoryRaw = await this.resolveTemplateCategoryForBroadcast({
          broadcast,
          credentials: resolvedCredentials,
        });
      }
      const templateCategory =
        toCleanString(templateCategoryRaw).toLowerCase() || "utility";
      const templateHeaderMediaUrl = String(broadcast?.mediaUrl || "").trim();
      const configuredTemplateHeaderType =
        broadcast.templateName
          ? await this.resolveTemplateHeaderTypeForBroadcast({ broadcast })
          : null;
      const legacyTemplateMediaType = String(broadcast?.mediaType || "")
        .trim()
        .toLowerCase();
      const templateHeaderMediaType = configuredTemplateHeaderType ||
        (["image", "video", "document"].includes(legacyTemplateMediaType)
          ? legacyTemplateMediaType
          : "none");
      const supportedTemplateMediaTypes = ["image", "video", "document"];
      const templateInboxMediaUrl = supportedTemplateMediaTypes.includes(
        templateHeaderMediaType,
      )
        ? templateHeaderMediaUrl
        : "";
      const templateInboxMediaMetadata = {
        mediaType: templateHeaderMediaType,
        mediaId: String(broadcast?.mediaId || "").trim(),
        mimeType: String(broadcast?.mimeType || "").trim(),
        mediaCaption: String(broadcast?.mediaCaption || "").trim(),
        mediaFileName:
          templateHeaderMediaType === "document"
            ? String(broadcast?.mediaFileName || "").trim()
            : "",
        attachment:
          broadcast?.attachment && typeof broadcast.attachment === "object"
            ? broadcast.attachment
            : null,
      };
      if (
        broadcast.templateName &&
        supportedTemplateMediaTypes.includes(templateHeaderMediaType) &&
        !templateHeaderMediaUrl
      ) {
        return {
          success: false,
          error: `This broadcast template requires a ${templateHeaderMediaType} header. Add the required media before sending.`,
        };
      }
      const templateComponents =
        broadcast.templateName &&
        supportedTemplateMediaTypes.includes(templateHeaderMediaType) &&
        templateHeaderMediaUrl
          ? [
              {
                type: "HEADER",
                parameters: [
                  {
                    type: templateHeaderMediaType,
                    [templateHeaderMediaType]: {
                      link: templateHeaderMediaUrl,
                      ...(templateHeaderMediaType === "document" && String(broadcast?.mediaFileName || "").trim()
                        ? { filename: String(broadcast.mediaFileName).trim() }
                        : {}),
                    },
                  },
                ],
              },
            ]
          : null;

      // The live approved Meta definition is authoritative for variables.
      // Saved campaign content can be stale and must never define parameters.
      if (broadcast.templateName) {
        templatePreviewText = await this.resolveTemplatePreviewTextFromMeta(
          broadcast.templateName,
          broadcast.language || "en_US",
          resolvedCredentials,
        );
        if (templatePreviewText === null) {
          return {
            success: false,
            error: `Could not load the approved Meta template "${broadcast.templateName}" to validate its variables. Refresh templates and try again.`,
          };
        }
      }

      const requiredTemplateVariableCount = this.extractTemplateVariableCount(
        templatePreviewText || "",
      );
      const recipients = await this.resolveBroadcastAudienceRecipients({
        broadcast,
        userId: broadcast.createdById,
        companyId: broadcast.companyId,
        recipientSubset,
      });
      const hasAnyRecipientVariables = Array.isArray(recipients)
        ? recipients.some(
            (recipient) =>
              Array.isArray(recipient?.variables) &&
              recipient.variables.length > 0,
          )
        : false;
      if (
        broadcast.templateName &&
        requiredTemplateVariableCount > 0 &&
        !hasAnyRecipientVariables
      ) {
        return {
          success: false,
          error: `Template "${broadcast.templateName}" needs ${requiredTemplateVariableCount} variable column(s) in the CSV file, but none were provided. Add var1, var2, etc. and try again.`,
        };
      }

      for (
        let batchStart = 0;
        batchStart < recipients.length;
        batchStart += batchSize
      ) {
        const batchRecipients = recipients.slice(
          batchStart,
          batchStart + batchSize,
        );
        for (const recipient of batchRecipients) {
          try {
            const recipientVariables = requiredTemplateVariableCount > 0
              ? (Array.isArray(recipient?.variables) ? recipient.variables : [])
                  .slice(0, requiredTemplateVariableCount)
              : [];
            let result;
            const phoneNumber = recipient.phone || recipient;
            const normalizedPhone = this.normalizePhoneNumber(phoneNumber);
            const broadcastDispatchKey = `${broadcast._id}:${normalizedPhone || phoneNumber}`;
            const dispatchClaim = await this.claimBroadcastDispatch({
              broadcastDispatchKey,
              broadcastId: broadcast._id,
              userId: broadcast.createdById,
              companyId: broadcast.companyId,
              recipientPhone: phoneNumber,
              chunkId: String(options?.chunkId || ""),
              chunkIndex: Number(options?.chunkIndex || 0),
              recipientIndex: Number(
                batchStart + batchRecipients.indexOf(recipient) || 0,
              ),
            });
            if (dispatchClaim?.alreadyFinal || dispatchClaim?.locked) {
              recordResult({
                phone: phoneNumber,
                success: true,
                skipped: true,
                reason: dispatchClaim?.alreadyFinal
                  ? "already_dispatched"
                  : "locked_by_active_claim",
              });
              continue;
            }
            if (
              recipientVariables.length !== requiredTemplateVariableCount ||
              recipientVariables.some((value) => !String(value || "").trim())
            ) {
              failed++;
              broadcast.stats.failed++;
              await this.finalizeBroadcastDispatch({
                broadcastDispatchKey,
                status: "failed",
                errorMessage: "template_variable_value_missing",
              });
              recordResult({
                phone: phoneNumber,
                success: false,
                error: `Template "${broadcast.templateName}" requires ${requiredTemplateVariableCount} non-empty BODY variable value(s) for this recipient.`,
              });
              continue;
            }
            if (normalizedPhone && suppressionSet.has(normalizedPhone)) {
              suppressed += 1;
              await this.finalizeBroadcastDispatch({
                broadcastDispatchKey,
                status: "suppressed",
                errorMessage: "suppressed_by_compliance_policy",
              });
              recordResult({
                phone: phoneNumber,
                success: false,
                skipped: true,
                reason: "suppressed",
              });
              continue;
            }
            const rowData =
              recipient?.attributes && typeof recipient.attributes === "object"
                ? recipient.attributes
                : {};
            const contact = await this.resolveContactForRecipient({
              userId: broadcast.createdById,
              companyId: broadcast.companyId,
              phone: phoneNumber,
            });

            const requiresContactRecord =
              !broadcast.templateName || templateCategory === "marketing";

            if (!contact && requiresContactRecord) {
              failed++;
              broadcast.stats.failed++;
              await this.finalizeBroadcastDispatch({
                broadcastDispatchKey,
                status: "skipped",
                errorMessage: "contact_record_missing",
              });
              recordResult({
                phone: phoneNumber,
                success: false,
                error: "Contact record not found for compliance checks.",
              });
              continue;
            }

            let messageTextForInbox = broadcast.message;
            if (broadcast.templateName) {
              const normalizedTemplateName = String(
                broadcast.templateName || "",
              ).trim();
              if (!normalizedTemplateName) {
                await this.finalizeBroadcastDispatch({
                  broadcastDispatchKey,
                  status: "failed",
                  errorMessage: "template_name_missing",
                });
                recordResult({
                  phone: phoneNumber,
                  success: false,
                  error: "Template name is required",
                });
                failed++;
                broadcast.stats.failed++;
                continue;
              }

              const templateValidation = validateTemplateOutboundSend(contact, {
                templateCategory,
              });
              if (!templateValidation.ok) {
                failed++;
                broadcast.stats.failed++;
                await this.finalizeBroadcastDispatch({
                  broadcastDispatchKey,
                  status: "skipped",
                  errorMessage: templateValidation.error,
                });
                recordResult({
                  phone: phoneNumber,
                  success: false,
                  error: templateValidation.error,
                  policy: templateValidation.policy,
                });
                continue;
              }

              messageTextForInbox = templatePreviewText
                ? this.processTemplateVariables(
                    templatePreviewText,
                    this.normalizeTemplateVariables(recipientVariables),
                    rowData,
                  )
                : `Template: ${normalizedTemplateName}`;
              await this.enforceBroadcastRateLimit({
                broadcast,
                credentials: resolvedCredentials,
                weight: 1,
              });
              await this.noteBroadcastDispatchPayload({
                broadcastDispatchKey,
                messageText: messageTextForInbox,
                messageKind: "template",
                templateName: normalizedTemplateName,
                templateLanguage: broadcast.language || "en_US",
              });

              const sendTemplateOutcome = await this.sendWithRetry(
                () =>
                  whatsappService.sendTemplateMessage(
                    phoneNumber,
                    normalizedTemplateName,
                    broadcast.language || "en_US",
                    this.normalizeTemplateVariables(recipientVariables),
                    resolvedCredentials,
                    true,
                    templateComponents,
                  ),
                retryPolicy,
              );
              retried += Number(sendTemplateOutcome?.retriedCount || 0);
              result = sendTemplateOutcome.result;
              if (!sendTemplateOutcome.success) {
                const errorMeta = sendTemplateOutcome.errorMeta || {};
                failed++;
                broadcast.stats.failed++;
                await this.finalizeBroadcastDispatch({
                  broadcastDispatchKey,
                  status: "failed",
                  errorMessage:
                    errorMeta.errorMessage || "Template send failed",
                errorCode: errorMeta.errorCode || "",
                });
                if (errorMeta.errorCode) {
                  failureCodeBreakdown[errorMeta.errorCode] =
                    Number(failureCodeBreakdown[errorMeta.errorCode] || 0) + 1;
                }
                recordResult({
                  phone: phoneNumber,
                  success: false,
                  error: errorMeta.errorMessage || "Template send failed",
                  errorCode: errorMeta.errorCode || "",
                  retryable: Boolean(errorMeta.retryable),
                  attempts: sendTemplateOutcome.attempts || 1,
                });
                continue;
              }
              await this.finalizeBroadcastDispatch({
                broadcastDispatchKey,
                status: "sent",
                whatsappMessageId: result?.data?.messages?.[0]?.id || "",
              });

              console.log(`📤 Template send result for ${phoneNumber}:`, {
                success: sendTemplateOutcome.success,
                templateName: normalizedTemplateName,
                language: broadcast.language || "en_US",
                variables: this.normalizeTemplateVariables(recipientVariables),
                error: "",
              });
            } else if (broadcast.message) {
              const freeformValidation = validateFreeformOutboundSend(contact);
              if (!freeformValidation.ok) {
                failed++;
                broadcast.stats.failed++;
                await this.finalizeBroadcastDispatch({
                  broadcastDispatchKey,
                  status: "skipped",
                  errorMessage: freeformValidation.error,
                });
                recordResult({
                  phone: phoneNumber,
                  success: false,
                  error: freeformValidation.error,
                  policy: freeformValidation.policy,
                });
                continue;
              }

              // Process custom message with variable replacement
              const processedMessage = this.processTemplateVariables(
                broadcast.message,
                recipientVariables,
                rowData,
              );
              messageTextForInbox = processedMessage;
              await this.enforceBroadcastRateLimit({
                broadcast,
                credentials: resolvedCredentials,
                weight: 1,
              });
              await this.noteBroadcastDispatchPayload({
                broadcastDispatchKey,
                messageText: messageTextForInbox,
                messageKind: "text",
              });
              const sendTextOutcome = await this.sendWithRetry(
                () =>
                  whatsappService.sendTextMessage(
                    phoneNumber,
                    processedMessage,
                    resolvedCredentials,
                  ),
                retryPolicy,
              );
              retried += Number(sendTextOutcome?.retriedCount || 0);
              result = sendTextOutcome.result;
              if (!sendTextOutcome.success) {
                const errorMeta = sendTextOutcome.errorMeta || {};
                failed++;
                broadcast.stats.failed++;
                await this.finalizeBroadcastDispatch({
                  broadcastDispatchKey,
                  status: "failed",
                  errorMessage: errorMeta.errorMessage || "Message send failed",
                errorCode: errorMeta.errorCode || "",
                });
                if (errorMeta.errorCode) {
                  failureCodeBreakdown[errorMeta.errorCode] =
                    Number(failureCodeBreakdown[errorMeta.errorCode] || 0) + 1;
                }
                recordResult({
                  phone: phoneNumber,
                  success: false,
                  error: errorMeta.errorMessage || "Message send failed",
                  errorCode: errorMeta.errorCode || "",
                  retryable: Boolean(errorMeta.retryable),
                  attempts: sendTextOutcome.attempts || 1,
                });
                continue;
              }
              await this.finalizeBroadcastDispatch({
                broadcastDispatchKey,
                status: "sent",
                whatsappMessageId: result?.data?.messages?.[0]?.id || "",
              });
            } else {
              await this.finalizeBroadcastDispatch({
                broadcastDispatchKey,
                status: "failed",
                errorMessage: "No message or template specified",
              });
              recordResult({
                phone: phoneNumber,
                success: false,
                error: "No message or template specified",
              });
              failed++;
              broadcast.stats.failed++;
              continue;
            }

            if (result) {
              successful++;
              broadcast.stats.sent++;
              if (skipFinalize) {
                await this.enqueueBroadcastInboxWrite({
                  broadcastId: broadcast._id,
                  userId: broadcast.createdById,
                  companyId: broadcast.companyId,
                  phoneNumber,
                  message: messageTextForInbox,
                  mediaUrl: templateInboxMediaUrl,
                  mediaMetadata: templateInboxMediaMetadata,
                  whatsappResponse: result.data,
                  broadcastDispatchKey,
                  templateCategory,
                  contactId: contact?._id || "",
                  fallbackProcess: async () => {
                    const fallbackResult = await this.updateConversation(
                      phoneNumber,
                      messageTextForInbox,
                      result.data,
                      broadcast._id,
                      broadcast.createdById,
                      broadcast.companyId,
                      broadcastDispatchKey,
                      broadcastSenderMeta,
                      templateInboxMediaUrl,
                      templateInboxMediaMetadata,
                      trustedBroadcastPhoneNumberId,
                    );

                    if (
                      broadcast.templateName &&
                      templateCategory === "marketing" &&
                      contact
                    ) {
                      applyMarketingTemplateSent(contact, { now: new Date() });
                      await contact.save();
                    }

                    if (
                      contact &&
                      fallbackResult?.conversation &&
                      fallbackResult?.message
                    ) {
                      await this.logBroadcastContactActivity({
                        broadcast,
                        contact,
                        conversation: fallbackResult.conversation,
                        messageText: messageTextForInbox,
                        templateCategory,
                      });
                    }

                    if (
                      typeof broadcaster === "function" &&
                      fallbackResult?.conversation &&
                      fallbackResult?.message
                    ) {
                      broadcaster({
                        type: "message_sent",
                        conversation: fallbackResult.conversation.toObject
                          ? fallbackResult.conversation.toObject()
                          : fallbackResult.conversation,
                        message: fallbackResult.message.toObject
                          ? fallbackResult.message.toObject()
                          : fallbackResult.message,
                      });
                    }

                    return fallbackResult;
                  },
                });
              } else {
                // Keep the legacy synchronous path for direct/manual sends.
                const { conversation, message } = await this.updateConversation(
                  phoneNumber,
                  messageTextForInbox,
                  result.data,
                  broadcast._id,
                  broadcast.createdById,
                  broadcast.companyId,
                  broadcastDispatchKey,
                  broadcastSenderMeta,
                  templateInboxMediaUrl,
                  templateInboxMediaMetadata,
                  trustedBroadcastPhoneNumberId,
                );

                if (
                  broadcast.templateName &&
                  templateCategory === "marketing" &&
                  contact
                ) {
                  applyMarketingTemplateSent(contact, { now: new Date() });
                  await contact.save();
                }

                if (contact) {
                  await this.logBroadcastContactActivity({
                    broadcast,
                    contact,
                    conversation,
                    messageText: messageTextForInbox,
                    templateCategory,
                  });
                }

                if (
                  typeof broadcaster === "function" &&
                  conversation &&
                  message
                ) {
                  broadcaster({
                    type: "message_sent",
                    conversation: conversation.toObject(),
                    message: message.toObject(),
                  });
                }
              }
              usageBatchCount += 1;
              if (usageBatchCount >= usageBatchSize) {
                await this.reportUsage(broadcast.companyId, usageBatchCount);
                usageBatchCount = 0;
              }
            } else {
              failed++;
              broadcast.stats.failed++;
              const errorMeta = this.classifySendError(result?.error || result);
              await this.finalizeBroadcastDispatch({
                broadcastDispatchKey,
                status: "failed",
                errorMessage: errorMeta.errorMessage,
                errorCode: errorMeta.errorCode || "",
              });
              console.error(
                `❌ Failed to send to ${phoneNumber}:`,
                errorMeta.errorMessage,
              );
              recordResult({
                phone: phoneNumber,
                success: false,
                error: errorMeta.errorMessage,
                errorCode: errorMeta.errorCode,
                retryable: errorMeta.retryable,
              });
              continue;
            }

            recordResult({
              phone: phoneNumber,
              success: true,
              response: result.data,
            });

            // Rate limiting within the batch
            if (sendDelayMs > 0) {
              await new Promise((resolve) => setTimeout(resolve, sendDelayMs));
            }
          } catch (error) {
            if (error?.rateLimited) {
              throw error;
            }
            failed++;
            broadcast.stats.failed++;
            const errorMeta = this.classifySendError(error);
            try {
              await this.finalizeBroadcastDispatch({
                broadcastDispatchKey,
                status: "failed",
                errorMessage: errorMeta.errorMessage || error.message,
                errorCode: errorMeta.errorCode || "",
              });
            } catch (_dispatchFinalizeError) {
              // best effort only
            }
            recordResult({
              phone: recipient.phone || recipient,
              success: false,
              error: errorMeta.errorMessage || error.message,
              errorCode: errorMeta.errorCode,
              retryable: errorMeta.retryable,
            });
          }
        }

        const hasMoreBatches = batchStart + batchSize < recipients.length;
        if (hasMoreBatches && batchDelayMs > 0) {
          await new Promise((resolve) => setTimeout(resolve, batchDelayMs));
        }
      }

      broadcast.analytics = {
        ...(broadcast.analytics || {}),
        suppressed: Number(broadcast?.analytics?.suppressed || 0) + suppressed,
        deferred: Number(broadcast?.analytics?.deferred || 0),
        retried: Number(broadcast?.analytics?.retried || 0) + retried,
        failureCodeBreakdown,
      };
      const finalFailedCount = Array.isArray(results)
        ? results.filter((item) => item?.success === false && !item?.skipped).length
        : failed;
      const finalStatus = finalFailedCount > 0 ? "completed_with_errors" : "completed";
      if (!skipFinalize) {
        broadcast.deliveryResults = results;
        broadcast.status = finalStatus;
        broadcast.completedAt = new Date();
        await broadcast.save();
        this.emitBroadcastRealtimeEvent(broadcaster, {
          type: "broadcast_updated",
          action: finalStatus,
          broadcast: broadcast.toObject ? broadcast.toObject() : broadcast,
        });
      } else {
        await Broadcast.updateOne(
          { _id: broadcast._id },
          {
            $inc: {
              "stats.sent": successful,
              "stats.failed": failed,
              "analytics.suppressed": suppressed,
              "analytics.retried": retried,
            },
            $set: { updatedAt: new Date() },
          },
        );
      }

      if (usageBatchCount > 0) {
        await this.reportUsage(broadcast.companyId, usageBatchCount);
      }

      // Note: Don't sync stats immediately after completion
      // Stats will be updated in real-time via message status updates
      // This prevents premature 100% read rates for first broadcasts

      return {
        success: true,
        data: {
          engine: "broadcast_direct_meta_v2",
          broadcast,
          results: skipFinalize ? [] : results,
          stats: {
            total: recipients.length,
            successful,
            failed,
            suppressed,
            retried,
          },
        },
      };
    } catch (error) {
      if (error?.rateLimited) {
        return {
          success: false,
          rateLimited: true,
          retryAfterMs: Number(
            error.retryAfterMs || BROADCAST_RATE_LIMIT_WINDOW_MS,
          ),
          error: error.message || "Broadcast rate limited",
        };
      }
      try {
        await Broadcast.findByIdAndUpdate(
          broadcastId,
          { $set: { status: "failed", completedAt: new Date() } },
          { new: false },
        );
      } catch (_updateError) {
        // best effort only
      }
      return { success: false, error: error.message };
    }
  }

  async updateConversation(
    phone,
    message,
    whatsappResponse,
    broadcastId,
    userId,
    companyId,
    broadcastDispatchKey = "",
    senderMeta = null,
    mediaUrl = "",
    mediaMetadata = {},
    phoneNumberId = "",
  ) {
    try {
      const whatsappMessageId = whatsappResponse?.messages?.[0]?.id;
      const normalizedMediaUrl = String(mediaUrl || "").trim();
      const metadata = mediaMetadata && typeof mediaMetadata === "object" ? mediaMetadata : {};
      const requestedMediaType = String(metadata.mediaType || "").trim().toLowerCase();
      const normalizedMediaType = ["image", "video", "document"].includes(requestedMediaType)
        ? requestedMediaType
        : normalizedMediaUrl
          ? "image"
          : "";
      const normalizedMediaId = String(metadata.mediaId || "").trim();
      const normalizedMimeType = String(metadata.mimeType || "").trim();
      const normalizedMediaCaption = String(metadata.mediaCaption || "").trim();
      const normalizedMediaFileName = String(metadata.mediaFileName || "").trim();
      const suppliedAttachment =
        metadata.attachment && typeof metadata.attachment === "object"
          ? { ...metadata.attachment }
          : null;
      const attachment = suppliedAttachment ||
        (normalizedMediaType === "document" && (normalizedMediaFileName || normalizedMimeType)
          ? {
              direction: "sent",
              resourceType: "raw",
              fileCategory: "document",
              originalFileName: normalizedMediaFileName || undefined,
              mimeType: normalizedMimeType || undefined,
              secureUrl: normalizedMediaUrl || undefined,
            }
          : null);
      const resolvedSenderMeta =
        senderMeta && typeof senderMeta === "object"
          ? senderMeta
          : await this.resolveBroadcastSenderMeta({ userId });
      const normalizedSenderRole =
        String(resolvedSenderMeta?.senderRole || "").trim().toLowerCase() === "admin"
          ? "admin"
          : "agent";
      const normalizedSenderId =
        toQueryObjectId(resolvedSenderMeta?.senderId || userId) || null;
      const broadcastOwnerId = normalizedSenderRole === "agent" ? normalizedSenderId : null;
      const exactPhone = String(phone || "").trim();
      const exactPhoneDigits = this.normalizePhoneNumber(exactPhone);
      let contact = await this.resolveBroadcastContact({
        userId,
        companyId,
        phone: exactPhone,
      });
      const resolvedAssignee = String(
        contact?.assignedTo ||
          contact?.assignedAgent ||
          userId ||
          "",
      ).trim() || null;
      if (!contact) {
        contact = await Contact.create({
          userId,
          companyId,
          phone,
          name: "",
          sourceType: "incoming_message",
          createdBy: String(userId || "").trim() || null,
        });
      }

      let conversation = await this.resolveBroadcastConversation({
        companyId,
        phone: exactPhone,
        contactId: contact?._id,
      });
      if (!conversation) {
        const assignmentPatch = buildConversationAssignmentPatch({
          contact,
          actorUserId: userId,
          preferActorForOwnerless: false,
          allowActorFallback: false,
        });
        conversation = await Conversation.create({
          userId,
          createdBy: userId || null,
          broadcastOwnerId,
          companyId,
          contactId: contact._id,
          contactPhone: phone,
          contactPhoneDigits: exactPhoneDigits,
          contactName: contact.name,
          channel: "whatsapp",
          broadcastId: broadcastId || null,
          assignedTo: assignmentPatch.assignedTo || resolvedAssignee,
          assignedAgent: assignmentPatch.assignedAgent || resolvedAssignee,
          assignedToId: assignmentPatch.assignedToId || resolvedAssignee || null,
          lastMessage: message,
          lastMessageTime: new Date(),
          lastMessageMediaType: normalizedMediaType,
          lastMessageAttachmentName: normalizedMediaFileName,
          lastMessageAttachmentPages: null,
          lastMessageFrom: "agent",
          lastMessageWhatsappMessageId: whatsappMessageId || "",
        });
      } else {
        const assignmentPatch = buildConversationAssignmentPatch({
          conversation,
          contact,
          actorUserId: userId,
          preferActorForOwnerless: false,
          allowActorFallback: false,
        });
        conversation.lastMessage = message;
        conversation.lastMessageTime = new Date();
        // A new outbound broadcast message makes a resolved/archived thread
        // active again so the agent can continue the conversation in Inbox.
        conversation.status = "active";
        conversation.resolvedAt = null;
        conversation.lastMessageMediaType = normalizedMediaType;
        conversation.lastMessageAttachmentName = normalizedMediaFileName;
        conversation.lastMessageAttachmentPages = null;
        conversation.lastMessageFrom = "agent";
        conversation.lastMessageWhatsappMessageId = whatsappMessageId || "";
        if (broadcastId) {
          conversation.broadcastId = broadcastId;
          if (userId) conversation.createdBy = userId;
          conversation.broadcastOwnerId = broadcastOwnerId;
        }
        if (contact?._id) {
          conversation.contactId = contact._id;
        }
        if (contact?.name && !String(conversation.contactName || "").trim()) {
          conversation.contactName = contact.name;
        }
        if (!String(conversation.contactPhone || "").trim() && phone) {
          conversation.contactPhone = phone;
        }
        Object.assign(conversation, assignmentPatch);
        if (!conversation.assignedTo && resolvedAssignee) {
          conversation.assignedTo = resolvedAssignee;
        }
        if (!conversation.assignedAgent && resolvedAssignee) {
          conversation.assignedAgent = resolvedAssignee;
        }
        if (!conversation.assignedToId && resolvedAssignee) {
          conversation.assignedToId = resolvedAssignee;
        }
        await conversation.save();
      }
      await syncConversationSummaryFromConversation(conversation);

      const normalizedSenderName =
        String(resolvedSenderMeta?.senderName || "").trim() ||
        (normalizedSenderRole === "admin" ? "Admin" : "Agent");

      const savedMessage = await Message.create({
        userId,
        companyId,
        conversationId: conversation._id,
        sender: "agent",
        senderId: normalizedSenderId,
        senderRole: normalizedSenderRole,
        senderName: normalizedSenderName,
        text: message,
        ...(normalizedMediaUrl
          ? {
              mediaType: normalizedMediaType || "image",
              mediaUrl: normalizedMediaUrl,
              ...(normalizedMediaId ? { mediaId: normalizedMediaId } : {}),
              ...(normalizedMimeType ? { mimeType: normalizedMimeType } : {}),
              ...(normalizedMediaCaption ? { mediaCaption: normalizedMediaCaption } : {}),
              ...(attachment ? { attachment } : {}),
            }
          : {}),
        whatsappMessageId,
        status: "sent",
        sentAt: new Date(),
        ...(broadcastDispatchKey ? { broadcastDispatchKey } : {}),
        ...(broadcastId ? { broadcastId } : {}),
        phoneNumberId: String(phoneNumberId || '').trim() || undefined,
      });

      const conversationId = String(conversation?._id || "").trim();
      await Promise.all(
        collectConversationParticipantUserIds(conversation, userId).map((participantUserId) =>
          invalidateInboxConversation({
            companyId,
            userId: participantUserId,
            conversationId,
          })
        )
      );

      console.info("[BroadcastInboxWrite] message_persisted", JSON.stringify({
        broadcastId: String(broadcastId || ""),
        userId: String(userId || ""),
        companyId: String(companyId || ""),
        conversationId,
        messageId: String(savedMessage?._id || ""),
        status: String(conversation?.status || ""),
      }));

      return { conversation, message: savedMessage };
    } catch (error) {
      console.error("[BroadcastInboxWrite] message_persist_failed", JSON.stringify({
        broadcastId: String(broadcastId || ""),
        userId: String(userId || ""),
        companyId: String(companyId || ""),
        error: error?.message || String(error),
      }));
      return { conversation: null, message: null };
    }
  }

  async enqueueBroadcastInboxWrite({
    broadcastId,
    userId,
    companyId,
    phoneNumber,
    message,
    mediaUrl = "",
    mediaMetadata = {},
    whatsappResponse,
    broadcastDispatchKey = "",
    templateCategory = "",
    contactId = "",
    skipActivityLog = false,
  }) {
    const result = await enqueueBroadcastInboxWrite({
      broadcastId,
      userId,
      companyId,
      phoneNumber,
      message,
      mediaUrl,
      mediaMetadata,
      whatsappResponse,
      broadcastDispatchKey,
      templateCategory,
      contactId,
      skipActivityLog,
    });
    const logPayload = {
      broadcastId: String(broadcastId || ""),
      userId: String(userId || ""),
      companyId: String(companyId || ""),
      queued: Boolean(result?.success),
      jobId: String(result?.data?.jobId || ""),
      localFallback: Boolean(result?.data?.localFallback),
      error: result?.error || "",
    };
    (result?.success ? console.info : console.error)(
      `[BroadcastInboxWrite] ${result?.success ? "queued" : "queue_failed"}`,
      JSON.stringify(logPayload)
    );
    return result;
  }

  async claimBroadcastDispatch(options = {}) {
    return claimDispatchRecord({
      BroadcastDispatch,
      normalizePhoneNumber: (phone) => this.normalizePhoneNumber(phone),
      ...options,
    });
  }
  async noteBroadcastDispatchPayload({
    broadcastDispatchKey,
    messageText = "",
    messageKind = "text",
    templateName = "",
    templateLanguage = "",
  }) {
    if (!broadcastDispatchKey) return;
    await BroadcastDispatch.updateOne(
      { broadcastDispatchKey },
      {
        $set: {
          messageText: String(messageText || ""),
          messageKind: String(messageKind || "text"),
          templateName: String(templateName || ""),
          templateLanguage: String(templateLanguage || ""),
          updatedAt: new Date(),
        },
      },
    );
  }

  async finalizeBroadcastDispatch({
    broadcastDispatchKey,
    status,
    whatsappMessageId = "",
    conversationId = null,
    messageId = null,
    errorMessage = "",
    errorCode = "",
  }) {
    const now = new Date();
    const normalizedStatus = String(status || "").toLowerCase();
    const dispatch = await BroadcastDispatch.findOne({ broadcastDispatchKey })
      .select("retryCount")
      .lean();
    const attemptNumber = Number(dispatch?.retryCount || 0);
    const update = {
      status: normalizedStatus,
      lastAttemptAt: now,
      updatedAt: now,
      errorMessage: String(errorMessage || "").trim(),
      lastStatusAt: now,
      lastFailureCode: String(errorCode || "").trim(),
      lastFailureReason: normalizedStatus === "failed" ? String(errorMessage || "").trim() : "",
    };
    if (normalizedStatus === "sent") {
      update.sentAt = now;
      update.whatsappMessageId = String(whatsappMessageId || "").trim();
      update.conversationId = conversationId || null;
      update.messageId = messageId || null;
    } else if (normalizedStatus === "failed") {
      update.failedAt = now;
    }

    await BroadcastDispatch.updateOne(
      { broadcastDispatchKey },
      {
        $set: update,
        ...(attemptNumber ? {
          $set: {
            ...update,
            "attemptHistory.$[attempt].status": normalizedStatus,
            "attemptHistory.$[attempt].completedAt": now,
            "attemptHistory.$[attempt].whatsappMessageId": String(whatsappMessageId || "").trim(),
            "attemptHistory.$[attempt].errorCode": String(errorCode || "").trim(),
            "attemptHistory.$[attempt].errorReason": normalizedStatus === "failed" ? String(errorMessage || "").trim() : "",
          },
        } : {}),
      },
      attemptNumber ? { arrayFilters: [{ "attempt.attemptNumber": attemptNumber }] } : {},
    );
  }
  async repairBroadcastDispatchInbox({
    broadcastDispatchKey = "",
    whatsappMessageId = "",
    messageId = null,
  }) {
    const dispatchQuery = broadcastDispatchKey
      ? { broadcastDispatchKey }
      : null;

    if (!dispatchQuery) {
      return {
        success: false,
        error: whatsappMessageId
          ? "A trusted broadcast dispatch key is required for repair"
          : "Missing dispatch key or whatsapp message id",
      };
    }

    const dispatch = await BroadcastDispatch.findOne(dispatchQuery);
    if (!dispatch) {
      return { success: false, error: "Dispatch not found" };
    }

    const broadcast = await Broadcast.findById(dispatch.broadcastId).lean();
    if (!broadcast) {
      return { success: false, error: "Broadcast not found for repair" };
    }

    const dispatchCompanyId = String(dispatch.companyId || "").trim();
    const broadcastCompanyId = String(broadcast.companyId || "").trim();
    const phoneNumberId = String(
      broadcast.credentialsSnapshot?.phoneNumberId ||
        broadcast.credentialsSnapshot?.whatsappId ||
        "",
    ).trim();

    // A WAMID is only safe to reconcile when the persisted broadcast proves
    // both its tenant and originating WhatsApp account. Do not fall back to
    // the old global Message.whatsappMessageId lookup for legacy broadcasts.
    if (
      !dispatchCompanyId ||
      !broadcastCompanyId ||
      dispatchCompanyId !== broadcastCompanyId ||
      !phoneNumberId
    ) {
      return {
        success: false,
        error: "Trusted broadcast account identity is unavailable for repair",
        data: { repaired: false, reason: "account_identity_unavailable" },
      };
    }

    if (dispatch.messageId) {
      return {
        success: true,
        data: { repaired: false, reason: "already_linked" },
      };
    }

    const existingMessage =
      (dispatch.broadcastDispatchKey
        ? await Message.findOne({
            broadcastDispatchKey: dispatch.broadcastDispatchKey,
            companyId: broadcast.companyId,
            phoneNumberId,
          }).lean()
        : null) ||
      (whatsappMessageId
        ? await Message.findOne({
            companyId: broadcast.companyId,
            phoneNumberId,
            whatsappMessageId,
          }).lean()
        : null);

    if (existingMessage) {
      await BroadcastDispatch.updateOne(
        { _id: dispatch._id },
        {
          $set: {
            messageId: existingMessage._id,
            conversationId: existingMessage.conversationId || null,
            whatsappMessageId:
              existingMessage.whatsappMessageId || whatsappMessageId || "",
            status: "sent",
            sentAt: existingMessage.timestamp || new Date(),
            lastStatusAt: existingMessage.timestamp || new Date(),
            updatedAt: new Date(),
          },
        },
      );
      return {
        success: true,
        data: { repaired: false, reason: "message_already_exists" },
      };
    }

    const inboxText = String(dispatch.messageText || "").trim();
    if (!inboxText) {
      return {
        success: false,
        error: "Missing dispatch message text for repair",
      };
    }

    const phone = String(dispatch.recipientPhone || "").trim();
    const response = {
      messages: [
        { id: String(whatsappMessageId || dispatch.whatsappMessageId || "") },
      ],
    };
    const repairMediaType = String(broadcast?.mediaType || '').trim().toLowerCase();
    const repairMediaUrl = ['image', 'video', 'document'].includes(repairMediaType)
      ? String(broadcast?.mediaUrl || '').trim()
      : '';
    const updateResult = await this.updateConversation(
      phone,
      inboxText,
      response,
      dispatch.broadcastId,
      dispatch.userId,
      dispatch.companyId,
      dispatch.broadcastDispatchKey,
      await this.resolveBroadcastSenderMeta({
        broadcast,
        userId: dispatch.userId,
      }),
      repairMediaUrl,
      {
        mediaType: repairMediaType,
        mediaFileName: String(broadcast?.mediaFileName || "").trim(),
      },
      phoneNumberId,
    );

    if (!updateResult?.message?._id) {
      return { success: false, error: "Failed to reconstruct inbox message" };
    }

    if (messageId) {
      await BroadcastDispatch.updateOne(
        { _id: dispatch._id },
        {
          $set: {
            messageId,
            conversationId: updateResult.conversation?._id || null,
            whatsappMessageId:
              whatsappMessageId || dispatch.whatsappMessageId || "",
            status: "sent",
            sentAt: new Date(),
            lastStatusAt: new Date(),
            updatedAt: new Date(),
          },
        },
      );
    } else {
      await BroadcastDispatch.updateOne(
        { _id: dispatch._id },
        {
          $set: {
            messageId: updateResult.message._id,
            conversationId: updateResult.conversation?._id || null,
            whatsappMessageId:
              whatsappMessageId || dispatch.whatsappMessageId || "",
            status: "sent",
            sentAt: new Date(),
            lastStatusAt: new Date(),
            updatedAt: new Date(),
          },
        },
      );
    }

    return {
      success: true,
      data: {
        repaired: true,
        conversationId: String(updateResult.conversation?._id || ""),
        messageId: String(updateResult.message._id || ""),
      },
    };
  }

  async repairMissingBroadcastDispatchInboxes(limit = 50) {
    const staleBefore = new Date(
      Date.now() -
        Math.max(
          2 * 60 * 1000,
          Number(
            process.env.BROADCAST_DISPATCH_REPAIR_STALE_MS || 5 * 60 * 1000,
          ),
        ),
    );
    const dispatches = await BroadcastDispatch.find({
      status: "sent",
      $or: [{ messageId: { $exists: false } }, { messageId: null }],
      sentAt: { $lte: staleBefore },
    })
      .sort({ sentAt: 1 })
      .limit(Math.max(1, Number(limit) || 50))
      .lean();

    const repaired = [];
    for (const dispatch of dispatches) {
      try {
        const result = await this.repairBroadcastDispatchInbox({
          broadcastDispatchKey: dispatch.broadcastDispatchKey,
          whatsappMessageId: dispatch.whatsappMessageId || "",
        });
        if (result?.success && result?.data?.repaired) {
          repaired.push(dispatch.broadcastDispatchKey);
        }
      } catch (error) {
        console.error("Dispatch inbox repair failed:", error.message);
      }
    }

    return {
      success: true,
      data: {
        scanned: dispatches.length,
        repaired: repaired.length,
        repairedKeys: repaired,
      },
    };
  }

  async repairBroadcastDispatchInboxForBroadcast(broadcastId, limit = 50) {
    const normalizedBroadcastId = String(broadcastId || "").trim();
    if (!normalizedBroadcastId) {
      return { success: false, error: "Broadcast id is required" };
    }

    const staleBefore = new Date(
      Date.now() -
        Math.max(
          2 * 60 * 1000,
          Number(
            process.env.BROADCAST_DISPATCH_REPAIR_STALE_MS || 5 * 60 * 1000,
          ),
        ),
    );

    const dispatches = await BroadcastDispatch.find({
      broadcastId: normalizedBroadcastId,
      status: "sent",
      $or: [{ messageId: { $exists: false } }, { messageId: null }],
      sentAt: { $lte: staleBefore },
    })
      .sort({ sentAt: 1 })
      .limit(Math.max(1, Number(limit) || 50))
      .lean();

    const repaired = [];
    for (const dispatch of dispatches) {
      try {
        const result = await this.repairBroadcastDispatchInbox({
          broadcastDispatchKey: dispatch.broadcastDispatchKey,
          whatsappMessageId: dispatch.whatsappMessageId || "",
        });
        if (result?.success && result?.data?.repaired) {
          repaired.push(dispatch.broadcastDispatchKey);
        }
      } catch (error) {
        console.error("Broadcast dispatch repair failed:", error.message);
      }
    }

    return {
      success: true,
      data: {
        scanned: dispatches.length,
        repaired: repaired.length,
        repairedKeys: repaired,
      },
    };
  }

  async getBroadcasts(filters = {}) {
    try {
      const companyId = filters?.companyId || null;
      const createdById = filters?.createdById || null;
      const createdBy = String(filters?.createdBy || "").trim();
      const statusFilter = String(filters?.status || "").trim();
      const search = String(filters?.search || "").trim();
      const hasPagination =
        Number(filters?.limit || 0) > 0 || String(filters?.cursor || "").trim();
      const limit = Math.max(1, Math.min(100, Number(filters?.limit || 20)));
      const cursor = hasPagination
        ? this.decodePaginationCursor(filters?.cursor || "")
        : null;

      const query = {};
      const queryClauses = [];
      if (filters.creatorScope) queryClauses.push(filters.creatorScope);
      if (companyId) query.companyId = companyId;
      if (createdById) {
        query.createdById = createdById;
      } else if (createdBy) {
        queryClauses.push({
          $or: [
            { createdBy: { $regex: createdBy, $options: "i" } },
            { createdByEmail: { $regex: createdBy, $options: "i" } },
          ],
        });
      }

      if (statusFilter) {
        const statuses = statusFilter
          .split(",")
          .map((value) => String(value || "").trim())
          .filter(Boolean);
        if (statuses.length === 1) {
          query.status = statuses[0];
        } else if (statuses.length > 1) {
          query.status = { $in: statuses };
        }
      }

      if (search) {
        query.name = { $regex: search, $options: "i" };
      }

      if (hasPagination && cursor?.createdAt && cursor?.id) {
        const createdAt = new Date(cursor.createdAt);
        if (!Number.isNaN(createdAt.getTime())) {
          queryClauses.push({
            $or: [
              { createdAt: { $lt: createdAt } },
              { createdAt, _id: { $lt: cursor.id } },
            ],
          });
        }
      }

      if (queryClauses.length > 0) {
        if (queryClauses.length === 1) {
          const onlyClause = queryClauses[0];
          if (onlyClause && typeof onlyClause === "object" && onlyClause.$or) {
            query.$and = [onlyClause];
          } else {
            Object.assign(query, onlyClause);
          }
        } else {
          query.$and = queryClauses;
        }
      }

      const projection =
        "name status scheduledAt startedAt completedAt createdAt updatedAt recipientCount stats messageType templateName language audienceSource createdBy createdByName createdById createdByEmail createdByWorkspaceRole retryPolicy deliveryPolicy compliancePolicy analytics statusProcessingIssue";

      if (hasPagination) {
        const rows = await Broadcast.find(query)
          .select(projection)
          .sort({ createdAt: -1, _id: -1 })
          .limit(limit + 1)
          .lean();
        const getAudienceBase = (broadcast = {}) =>
          Number(broadcast?.recipientCount || broadcast?.stats?.sent || 0);

        const hasMore = rows.length > limit;
        const items = rows.slice(0, limit).map((broadcast) => ({
          ...broadcast,
          sentCount: Number(broadcast?.stats?.sent || 0),
          completedCount: Number(broadcast?.stats?.sent || 0),
          successful: Number(broadcast?.stats?.delivered || 0),
          successfulPercentage:
            getAudienceBase(broadcast) > 0
              ? Math.round(
                  (Number(broadcast?.stats?.delivered || 0) /
                    getAudienceBase(broadcast)) *
                    100,
                )
              : 0,
          readPercentage:
            getAudienceBase(broadcast) > 0
              ? Math.round(
                (Number(broadcast?.stats?.read || 0) /
                  getAudienceBase(broadcast)) *
                    100,
                )
              : 0,
          repliedPercentage:
            getAudienceBase(broadcast) > 0
              ? Math.round(
                  (Number(broadcast?.stats?.replied || 0) /
                    getAudienceBase(broadcast)) *
                    100,
                )
              : 0,
        }));
        const lastItem = items[items.length - 1] || null;

        return {
          success: true,
          data: {
            items,
            meta: {
              hasMore,
              nextCursor:
                hasMore && lastItem
                  ? this.encodePaginationCursor({
                      createdAt: lastItem.createdAt,
                      id: String(lastItem._id || ""),
                    })
                  : "",
              limit,
              count: items.length,
            },
          },
        };
      }

      // Keep list endpoint lightweight for fast overview updates.
      const broadcasts = await Broadcast.find(filters)
        .select(projection)
        .sort({ createdAt: -1 })
        .lean();

      const normalizedBroadcasts = broadcasts.map((broadcast) => ({
        ...broadcast,
        sentCount: Number(broadcast?.stats?.sent || 0),
        completedCount: Number(broadcast?.stats?.sent || 0),
        successful: Number(broadcast?.stats?.delivered || 0),
        successfulPercentage:
          Number(broadcast?.recipientCount || broadcast?.stats?.sent || 0) > 0
            ? Math.round(
                (Number(broadcast?.stats?.delivered || 0) /
                  Number(broadcast?.recipientCount || broadcast?.stats?.sent || 0)) *
                  100,
              )
            : 0,
        readPercentage:
          Number(broadcast?.recipientCount || broadcast?.stats?.sent || 0) > 0
            ? Math.round(
                (Number(broadcast?.stats?.read || 0) /
                  Number(broadcast?.recipientCount || broadcast?.stats?.sent || 0)) *
                  100,
              )
            : 0,
        repliedPercentage:
          Number(broadcast?.recipientCount || broadcast?.stats?.sent || 0) > 0
            ? Math.round(
                  (Number(broadcast?.stats?.replied || 0) /
                    Number(broadcast?.recipientCount || broadcast?.stats?.sent || 0)) *
                  100,
                )
            : 0,
      }));

      return { success: true, data: normalizedBroadcasts };
    } catch (error) {
      return { success: false, error: error.message };
    }
  }

  async getBroadcastById(broadcastId) {
    try {
      const broadcast = await Broadcast.findById(broadcastId);
      if (!broadcast) {
        return { success: false, error: "Broadcast not found" };
      }
      const recipientDetails =
        await this.buildRecipientStatusDetails(broadcast);
      const data = broadcast.toObject ? broadcast.toObject() : broadcast;
      const statusBreakdown = recipientDetails.reduce(
        (accumulator, item) => {
          const status = String(item?.status || "pending").toLowerCase();
          if (!accumulator[status]) {
            accumulator[status] = 0;
          }
          accumulator[status] += 1;
          return accumulator;
        },
        { pending: 0, sent: 0, delivered: 0, read: 0, failed: 0 },
      );
      const retryCandidates = this.buildRetryCandidateList(
        broadcast,
        recipientDetails,
      );

      data.recipientDetails = recipientDetails;
      data.statusBreakdown = statusBreakdown;
      data.retrySummary = {
        retryCandidates: retryCandidates.length,
        canRetry: retryCandidates.length > 0,
        retryPolicy: this.normalizeRetryPolicy(data?.retryPolicy || {}),
        deliveryPolicy: this.normalizeDeliveryPolicy(
          data?.deliveryPolicy || {},
        ),
        compliancePolicy: this.normalizeCompliancePolicy(
          data?.compliancePolicy || {},
        ),
        analytics: {
          suppressed: Number(data?.analytics?.suppressed || 0),
          deferred: Number(data?.analytics?.deferred || 0),
          retried: Number(data?.analytics?.retried || 0),
          failureCodeBreakdown:
            data?.analytics?.failureCodeBreakdown &&
            typeof data.analytics.failureCodeBreakdown === "object"
              ? data.analytics.failureCodeBreakdown
              : {},
        },
      };
      return { success: true, data };
    } catch (error) {
      return { success: false, error: error.message };
    }
  }

  async getBroadcastTemplateDefinition(broadcastId) {
    try {
      const broadcast = await Broadcast.findById(broadcastId).lean();
      if (!broadcast) return { success: false, error: "Broadcast not found" };
      const templateName = String(broadcast.templateName || "").trim();
      const language = String(broadcast.language || "en_US").trim();
      if (!templateName) return { success: false, error: "Broadcast does not use a WhatsApp template" };

      // Use the campaign's credential snapshot so a subsequently selected WABA
      // cannot make this lookup inspect a different account's template.
      const snapshot = broadcast.credentialsSnapshot || {};
      const accessToken = String(snapshot.accessToken || snapshot.whatsappToken || "").trim();
      const businessAccountId = String(snapshot.businessAccountId || snapshot.whatsappBusiness || "").trim();
      const phoneNumberId = String(snapshot.phoneNumberId || snapshot.whatsappId || "").trim();
      if (!accessToken || !businessAccountId) {
        return { success: false, error: "The campaign's original WhatsApp account credentials are unavailable. Reconnect that account to inspect its approved template." };
      }

      const templateList = await whatsappService.getTemplateList({ accessToken, businessAccountId, phoneNumberId });
      if (!templateList?.success) return { success: false, error: templateList?.error || "Could not load approved templates from the campaign's original WhatsApp account." };
      const template = (templateList.data?.data || []).find((item) =>
        String(item?.name || "").trim().toLowerCase() === templateName.toLowerCase() &&
        String(item?.language || "").trim().toLowerCase() === language.toLowerCase() &&
        String(item?.status || "").trim().toUpperCase() === "APPROVED"
      );
      if (!template) return { success: false, error: `Approved template "${templateName}" (${language}) was not found in the campaign's original WhatsApp account.` };
      return { success: true, data: { name: template.name, language: template.language, status: template.status, components: template.components || [] } };
    } catch (error) {
      return { success: false, error: error.message };
    }
  }

  async getBroadcastAudienceSummary(broadcastId) {
    try {
      const broadcast = await Broadcast.findById(broadcastId).lean();
      if (!broadcast) {
        return { success: false, error: "Broadcast not found" };
      }

      const snapshot =
        broadcast?.audienceSnapshot && typeof broadcast.audienceSnapshot === "object"
          ? broadcast.audienceSnapshot
          : {};
      const audienceSource =
        broadcast?.audienceSource && typeof broadcast.audienceSource === "object"
          ? broadcast.audienceSource
          : {};
      const recipientDetails = await this.buildRecipientStatusDetails(broadcast);
      const statusBreakdown = recipientDetails.reduce(
        (accumulator, item) => {
          const status = String(item?.status || "pending").toLowerCase();
          if (!accumulator[status]) {
            accumulator[status] = 0;
          }
          accumulator[status] += 1;
          return accumulator;
        },
        { pending: 0, sent: 0, delivered: 0, read: 0, failed: 0 },
      );

      return {
        success: true,
        data: {
          broadcastId: String(broadcast._id || ""),
          name: String(broadcast.name || ""),
          status: String(broadcast.status || ""),
          source: {
            mode: String(audienceSource.mode || snapshot.mode || "manual_contacts"),
            label: String(audienceSource.label || snapshot.sourceName || ""),
            sourceId: String(
              audienceSource.segmentId ||
                audienceSource.broadcastId ||
                audienceSource.importJobId ||
                snapshot.sourceId ||
                "",
            ),
            sourceType: String(snapshot.sourceType || audienceSource.mode || "manual_contacts"),
          },
          counts: {
            recipientCount: Number(broadcast.recipientCount || 0) || 0,
            selectedContactCount:
              Number(snapshot?.summary?.selectedContactCount || audienceSource.selectedContactCount || 0) || 0,
            validRecipientCount:
              Number(snapshot?.summary?.validRecipientCount || recipientDetails.length || 0) || 0,
            invalidRecipientCount:
              Number(snapshot?.summary?.invalidRecipientCount || snapshot?.invalidRecipients?.length || 0) || 0,
            invalidPhoneCount:
              Number(snapshot?.summary?.invalidPhoneCount || 0) || 0,
            optedOutCount:
              Number(snapshot?.summary?.optedOutCount || 0) || 0,
            missingMarketingOptInCount:
              Number(snapshot?.summary?.missingMarketingOptInCount || 0) || 0,
            freeformWindowClosedCount:
              Number(snapshot?.summary?.freeformWindowClosedCount || 0) || 0,
            marketingRateLimitedCount:
              Number(snapshot?.summary?.marketingRateLimitedCount || 0) || 0,
          },
          snapshot: snapshot,
          statusBreakdown,
          updatedAt: broadcast.updatedAt || null,
          createdAt: broadcast.createdAt || null,
        },
      };
    } catch (error) {
      return { success: false, error: error.message };
    }
  }

  async saveBroadcastAudienceAsSegment(
    broadcastId,
    {
      name = "",
      description = "",
      userId = null,
      companyId = null,
      updatedBy = "",
    } = {},
  ) {
    try {
      const broadcast = await Broadcast.findById(broadcastId).lean();
      if (!broadcast) {
        return { success: false, error: "Broadcast not found" };
      }

      const snapshot =
        broadcast?.audienceSnapshot && typeof broadcast.audienceSnapshot === "object"
          ? broadcast.audienceSnapshot
          : {};
      const recipients = Array.isArray(snapshot?.recipients)
        ? snapshot.recipients
        : Array.isArray(broadcast?.recipients)
          ? broadcast.recipients
          : [];

      if (!recipients.length) {
        return {
          success: false,
          error: "No audience recipients available to save as a group",
        };
      }

      const segmentName = String(name || `${broadcast.name || "Broadcast"} Audience`).trim();
      if (!segmentName) {
        return {
          success: false,
          error: "Group name is required",
        };
      }

      const contacts = recipients
        .map((recipient) => ({
          contactId: String(recipient?.contactId || "").trim(),
          phone: String(recipient?.phone || "").trim(),
          name: String(recipient?.name || "").trim(),
          sourceType: String(recipient?.sourceType || "broadcast").trim() || "broadcast",
          whatsappOptInStatus: String(
            recipient?.whatsappOptInStatus || "unknown",
          ).trim() || "unknown",
        }))
        .filter((contact) => Boolean(contact.phone));

      const segmentPayload = {
        name: segmentName,
        description: String(description || "").trim(),
        sourceType: "broadcast_audience",
        userId: userId || broadcast.createdById || null,
        companyId: companyId || broadcast.companyId || null,
        filters: {
          source: "broadcast",
          broadcastId: String(broadcast._id || ""),
          broadcastName: String(broadcast.name || ""),
          audienceMode: String(snapshot?.mode || broadcast?.audienceSource?.mode || "manual_contacts"),
        },
        contacts,
        recipientCount: contacts.length,
        updatedBy: String(updatedBy || "").trim(),
      };

      const savedSegment = await AudienceSegment.findOneAndUpdate(
        {
          userId: segmentPayload.userId,
          ...(segmentPayload.companyId ? { companyId: segmentPayload.companyId } : {}),
          name: segmentName,
        },
        segmentPayload,
        {
          upsert: true,
          new: true,
          runValidators: true,
          setDefaultsOnInsert: true,
        },
      ).lean();

      return {
        success: true,
        data: {
          segment: savedSegment,
          broadcastId: String(broadcast._id || ""),
          broadcastName: String(broadcast.name || ""),
          recipientCount: contacts.length,
        },
      };
    } catch (error) {
      if (error?.code === 11000) {
        return {
          success: false,
          error: "An audience group with this name already exists",
        };
      }

      return { success: false, error: error.message };
    }
  }

  async getReliabilitySummary(filters = {}) {
    try {
      const normalizedFilters = {
        companyId: filters?.companyId || null,
        createdById: filters?.createdById || null,
        status: String(filters?.status || "").trim(),
        createdFrom: String(filters?.createdFrom || "").trim(),
        createdTo: String(filters?.createdTo || "").trim(),
      };
      const cacheScope = [
        `company:${normalizedFilters.companyId || "all"}`,
        `user:${JSON.stringify(normalizedFilters.createdById || "all")}`,
        `status:${normalizedFilters.status || "all"}`,
        `from:${normalizedFilters.createdFrom || "all"}`,
        `to:${normalizedFilters.createdTo || "all"}`,
      ].join("|");

      return await getOrSetCachedJson({
        namespace: "broadcasts",
        scope: cacheScope,
        versionGroup: "reliability-summary-v2",
        keyParts: ["dashboard"],
        ttlSeconds: Math.max(10, Number(CACHE_TTL_SECONDS?.summaryPages || 20)),
        loader: async () => {
          const query = {};
          if (normalizedFilters.companyId) {
            query.companyId = toQueryObjectId(normalizedFilters.companyId);
          }
          if (normalizedFilters.createdById) {
            query.createdById = toQueryObjectId(normalizedFilters.createdById);
          }
          if (normalizedFilters.status) {
            const statuses = normalizedFilters.status
              .split(",")
              .map((value) => String(value || "").trim())
              .filter(Boolean);
            if (statuses.length === 1) {
              query.status = statuses[0];
            } else if (statuses.length > 1) {
              query.status = { $in: statuses };
            }
          }

          const createdAt = {};
          if (normalizedFilters.createdFrom) {
            const from = new Date(normalizedFilters.createdFrom);
            if (!Number.isNaN(from.getTime())) {
              createdAt.$gte = from;
            }
          }
          if (normalizedFilters.createdTo) {
            const to = new Date(normalizedFilters.createdTo);
            if (!Number.isNaN(to.getTime())) {
              createdAt.$lte = to;
            }
          }
          if (Object.keys(createdAt).length > 0) {
            query.createdAt = createdAt;
          }

          const summaryPipeline = [
            { $match: query },
            {
              $project: {
                recipientCountResolved: {
                  $ifNull: [
                    "$recipientCount",
                    {
                      $size: {
                        $ifNull: ["$recipients", []],
                      },
                    },
                  ],
                },
                analytics: {
                  suppressed: { $ifNull: ["$analytics.suppressed", 0] },
                  deferred: { $ifNull: ["$analytics.deferred", 0] },
                  retried: { $ifNull: ["$analytics.retried", 0] },
                  skippedQuietHours: {
                    $ifNull: ["$analytics.skippedQuietHours", 0],
                  },
                  failureCodeBreakdown: {
                    $ifNull: ["$analytics.failureCodeBreakdown", {}],
                  },
                },
              },
            },
            {
              $facet: {
                totals: [
                  {
                    $group: {
                      _id: null,
                      campaigns: { $sum: 1 },
                      recipientCount: { $sum: "$recipientCountResolved" },
                      suppressed: { $sum: "$analytics.suppressed" },
                      deferred: { $sum: "$analytics.deferred" },
                      retried: { $sum: "$analytics.retried" },
                      skippedQuietHours: {
                        $sum: "$analytics.skippedQuietHours",
                      },
                    },
                  },
                ],
                failureCodes: [
                  {
                    $project: {
                      entries: {
                        $objectToArray: "$analytics.failureCodeBreakdown",
                      },
                    },
                  },
                  {
                    $unwind: {
                      path: "$entries",
                      preserveNullAndEmptyArrays: true,
                    },
                  },
                  {
                    $group: {
                      _id: "$entries.k",
                      count: { $sum: { $ifNull: ["$entries.v", 0] } },
                    },
                  },
                ],
              },
            },
          ];

          const aggregateResult = await Broadcast.aggregate(summaryPipeline);
          const totals = Array.isArray(aggregateResult?.[0]?.totals)
            ? aggregateResult[0].totals[0] || {}
            : {};
          const failureCodes = Array.isArray(aggregateResult?.[0]?.failureCodes)
            ? aggregateResult[0].failureCodes
            : [];
          const failureCodeBreakdown = failureCodes.reduce(
            (accumulator, item) => {
              const key = String(item?._id || "").trim();
              if (!key) return accumulator;
              accumulator[key] = Number(item?.count || 0) || 0;
              return accumulator;
            },
            {},
          );

          const topFailureCode =
            failureCodes
              .map((item) => ({
                code: String(item?._id || "").trim(),
                count: Number(item?.count || 0),
              }))
              .filter((item) => item.code)
              .sort((a, b) => b.count - a.count)[0] || null;

          return {
            success: true,
            data: {
              campaigns: Number(totals?.campaigns || 0) || 0,
              recipientCount: Number(totals?.recipientCount || 0) || 0,
              suppressed: Number(totals?.suppressed || 0) || 0,
              deferred: Number(totals?.deferred || 0) || 0,
              retried: Number(totals?.retried || 0) || 0,
              skippedQuietHours: Number(totals?.skippedQuietHours || 0) || 0,
              failureCodeBreakdown,
              topFailureCode,
            },
          };
        },
      });
    } catch (error) {
      return { success: false, error: error.message };
    }
  }

  async getOverviewSummary(filters = {}) {
    try {
      const normalizedFilters = {
        companyId: filters?.companyId || null,
        createdById: filters?.createdById || null,
        status: String(filters?.status || "").trim(),
        createdFrom: String(filters?.createdFrom || "").trim(),
        createdTo: String(filters?.createdTo || "").trim(),
      };
      const cacheScope = [
        `company:${normalizedFilters.companyId || "all"}`,
        `user:${JSON.stringify(normalizedFilters.createdById || "all")}`,
        `status:${normalizedFilters.status || "all"}`,
        `from:${normalizedFilters.createdFrom || "all"}`,
        `to:${normalizedFilters.createdTo || "all"}`,
      ].join("|");

      return await getOrSetCachedJson({
        namespace: "broadcasts",
        scope: cacheScope,
        versionGroup: "overview-summary-v1",
        keyParts: ["dashboard"],
        ttlSeconds: Math.max(10, Number(CACHE_TTL_SECONDS?.summaryPages || 20)),
        loader: async () => {
          const query = {};
          if (normalizedFilters.companyId) {
            query.companyId = toQueryObjectId(normalizedFilters.companyId);
          }
          if (normalizedFilters.createdById) {
            query.createdById = toQueryObjectId(normalizedFilters.createdById);
          }
          if (normalizedFilters.status) {
            const statuses = normalizedFilters.status
              .split(",")
              .map((value) => String(value || "").trim())
              .filter(Boolean);
            if (statuses.length === 1) {
              query.status = statuses[0];
            } else if (statuses.length > 1) {
              query.status = { $in: statuses };
            }
          }

          const createdAt = {};
          if (normalizedFilters.createdFrom) {
            const from = new Date(normalizedFilters.createdFrom);
            if (!Number.isNaN(from.getTime())) {
              createdAt.$gte = from;
            }
          }
          if (normalizedFilters.createdTo) {
            const to = new Date(normalizedFilters.createdTo);
            if (!Number.isNaN(to.getTime())) {
              createdAt.$lte = to;
            }
          }
          if (Object.keys(createdAt).length > 0) {
            query.createdAt = createdAt;
          }

          const summaryPipeline = [
            { $match: query },
            {
              $project: {
                recipientCountResolved: {
                  $ifNull: [
                    "$recipientCount",
                    {
                      $size: {
                        $ifNull: ["$recipients", []],
                      },
                    },
                  ],
                },
                stats: {
                  sent: { $ifNull: ["$stats.sent", 0] },
                  delivered: { $ifNull: ["$stats.delivered", 0] },
                  read: { $ifNull: ["$stats.read", 0] },
                  replied: { $ifNull: ["$stats.replied", 0] },
                  failed: { $ifNull: ["$stats.failed", 0] },
                },
                status: { $ifNull: ["$status", ""] },
                analytics: {
                  suppressed: { $ifNull: ["$analytics.suppressed", 0] },
                  deferred: { $ifNull: ["$analytics.deferred", 0] },
                  retried: { $ifNull: ["$analytics.retried", 0] },
                  skippedQuietHours: {
                    $ifNull: ["$analytics.skippedQuietHours", 0],
                  },
                },
              },
            },
            {
              $facet: {
                totals: [
                  {
                    $group: {
                      _id: null,
                      campaigns: { $sum: 1 },
                      recipientCount: { $sum: "$recipientCountResolved" },
                      sent: { $sum: "$stats.sent" },
                      delivered: {
                        $sum: {
                          $cond: [
                            { $gte: ["$stats.delivered", "$stats.read"] },
                            "$stats.delivered",
                            "$stats.read",
                          ],
                        },
                      },
                      read: { $sum: "$stats.read" },
                      replied: { $sum: "$stats.replied" },
                      failed: { $sum: "$stats.failed" },
                      sending: {
                        $sum: {
                          $cond: [
                            { $eq: [{ $toLower: "$status" }, "sending"] },
                            "$recipientCountResolved",
                            0,
                          ],
                        },
                      },
                      processing: {
                        $sum: {
                          $cond: [
                            { $eq: [{ $toLower: "$status" }, "processing"] },
                            1,
                            0,
                          ],
                        },
                      },
                      queued: {
                        $sum: {
                          $cond: [
                            {
                              $in: [
                                { $toLower: "$status" },
                                ["queued", "scheduled"],
                              ],
                            },
                            1,
                            0,
                          ],
                        },
                      },
                      suppressed: { $sum: "$analytics.suppressed" },
                      deferred: { $sum: "$analytics.deferred" },
                      retried: { $sum: "$analytics.retried" },
                      skippedQuietHours: {
                        $sum: "$analytics.skippedQuietHours",
                      },
                    },
                  },
                ],
              },
            },
          ];

          const aggregateResult = await Broadcast.aggregate(summaryPipeline);
          const totals = Array.isArray(aggregateResult?.[0]?.totals)
            ? aggregateResult[0].totals[0] || {}
            : {};

          return {
            success: true,
            data: {
              campaigns: Number(totals?.campaigns || 0) || 0,
              recipientCount: Number(totals?.recipientCount || 0) || 0,
              sent: Number(totals?.sent || 0) || 0,
              delivered: Number(totals?.delivered || 0) || 0,
              read: Number(totals?.read || 0) || 0,
              replied: Number(totals?.replied || 0) || 0,
              failed: Number(totals?.failed || 0) || 0,
              sending: Number(totals?.sending || 0) || 0,
              processing: Number(totals?.processing || 0) || 0,
              queued: Number(totals?.queued || 0) || 0,
              suppressed: Number(totals?.suppressed || 0) || 0,
              deferred: Number(totals?.deferred || 0) || 0,
              retried: Number(totals?.retried || 0) || 0,
              skippedQuietHours:
                Number(totals?.skippedQuietHours || 0) || 0,
            },
          };
        },
      });
    } catch (error) {
      return { success: false, error: error.message };
    }
  }

  async retryFailedRecipients(broadcastId, broadcaster, credentials = null, idempotencyKey = '') {
    try {
      const sourceBroadcast = await Broadcast.findById(broadcastId);
      if (!sourceBroadcast) return { success: false, error: "Broadcast not found" };

      const normalizedIdempotencyKey = String(idempotencyKey || '').trim().slice(0, 160);
      const existingRun = Array.isArray(sourceBroadcast.retryRuns)
        ? sourceBroadcast.retryRuns.find((item) => normalizedIdempotencyKey && item.idempotencyKey === normalizedIdempotencyKey)
        : null;
      if (existingRun && existingRun.status !== 'queued' && existingRun.status !== 'running') {
        return { success: true, duplicate: true, data: { sourceBroadcastId: sourceBroadcast._id, retryBroadcastId: sourceBroadcast._id, retryRunId: existingRun.runId, retriedRecipients: existingRun.recipientCount, queueStatus: existingRun.status } };
      }

      let retryRunId = String(existingRun?.runId || sourceBroadcast.activeRetryRunId || '');
      let retryPhones = Array.isArray(existingRun?.recipientPhones) ? existingRun.recipientPhones : [];
      if (!existingRun && retryRunId) {
        const activeRun = getRetryRun(sourceBroadcast, retryRunId);
        retryPhones = Array.isArray(activeRun?.recipientPhones) ? activeRun.recipientPhones : [];
      }
      let duplicateRun = Boolean(retryRunId);

      if (!retryRunId) {
        if (!["completed", "completed_with_errors", "failed"].includes(String(sourceBroadcast.status || '').toLowerCase())) {
          return { success: false, error: "Retry is allowed only after a completed, partially completed, or failed broadcast" };
        }
        const recipientDetails = await this.buildRecipientStatusDetails(sourceBroadcast);
        const retryCandidates = this.buildRetryCandidateList(sourceBroadcast, recipientDetails);
        if (!retryCandidates.length) return { success: false, error: "No failed recipients available for retry" };
        retryPhones = [...new Set(retryCandidates.map((candidate) => this.normalizePhoneNumber(candidate.phone)).filter(Boolean))];
        retryRunId = crypto.randomUUID();
        const claim = await acquireRetryRun({
          Broadcast,
          broadcastId: sourceBroadcast._id,
          runId: retryRunId,
          idempotencyKey: normalizedIdempotencyKey || retryRunId,
          recipientPhones: retryPhones,
        });
        if (!claim.acquired) {
          if (!claim.run) return { success: false, error: claim.error || "A retry is already in progress." };
          retryRunId = String(claim.run.runId || '');
          retryPhones = Array.isArray(claim.run.recipientPhones) ? claim.run.recipientPhones : [];
          duplicateRun = true;
        } else {
          duplicateRun = false;
        }
      }

      const run = getRetryRun(await Broadcast.findById(broadcastId).lean(), retryRunId);
      if (run && ['completed', 'failed'].includes(String(run.status || ''))) {
        return { success: true, duplicate: true, data: { sourceBroadcastId: sourceBroadcast._id, retryBroadcastId: sourceBroadcast._id, retryRunId, retriedRecipients: run.recipientCount, queueStatus: run.status } };
      }

      const queueResult = await enqueueBroadcastSend({
        broadcastId: sourceBroadcast._id,
        userId: sourceBroadcast.createdById,
        companyId: sourceBroadcast.companyId || null,
        delayMs: 0,
        reason: 'broadcast_retry',
        retryRunId,
        retryRecipientPhones: retryPhones,
        fallbackProcess: async () => {
          const recipients = (Array.isArray(sourceBroadcast.recipients) ? sourceBroadcast.recipients : [])
            .filter((recipient) => retryPhones.includes(this.normalizePhoneNumber(recipient?.phone || recipient)));
          const result = await this.sendBroadcast(sourceBroadcast._id, broadcaster, credentials, { recipientSubset: recipients });
          const { finishRetryRun } = require('./broadcastRetryRun');
          await finishRetryRun({ Broadcast, broadcastId: sourceBroadcast._id, runId: retryRunId, status: result?.success ? 'completed' : 'failed', error: result?.error || '' });
          return result;
        },
      });
      if (!queueResult?.success) {
        return { success: false, error: queueResult?.error || 'Retry send could not be queued', retryRunId, retryRunActive: true };
      }

      return {
        success: true,
        duplicate: duplicateRun,
        data: {
          sourceBroadcastId: sourceBroadcast._id,
          retryBroadcastId: sourceBroadcast._id,
          retryRunId,
          retriedRecipients: retryPhones.length,
          retryAttempt: Array.isArray(sourceBroadcast.retryRuns) ? sourceBroadcast.retryRuns.length + (duplicateRun ? 0 : 1) : 1,
          queueJobId: queueResult.data.jobId,
          queueStatus: queueResult.data.status,
        },
      };
    } catch (error) {
      return { success: false, error: error.message };
    }
  }
  async repairBroadcastTemplateHeaderAndRetry(
    broadcastId,
    { mediaUrl = "", mediaType = "image" } = {},
    broadcaster = null,
    credentials = null,
    idempotencyKey = "",
  ) {
    try {
      const sourceBroadcast = await Broadcast.findById(broadcastId);
      if (!sourceBroadcast) {
        return { success: false, error: "Broadcast not found" };
      }

      const templateResult = await this.getBroadcastTemplateDefinition(broadcastId);
      if (!templateResult.success) return templateResult;
      const header = (templateResult.data.components || []).find((component) =>
        String(component?.type || "").trim().toUpperCase() === "HEADER",
      );
      if (String(header?.format || "").trim().toUpperCase() !== "IMAGE") {
        return { success: false, error: "Header image repair is available only for approved templates with an IMAGE header." };
      }

      const normalizedMediaUrl = String(mediaUrl || "").trim();
      const normalizedMediaType =
        String(mediaType || "image")
          .trim()
          .toLowerCase() || "image";
      if (!normalizedMediaUrl) {
        return {
          success: false,
          error:
            "A valid image header URL is required to repair this broadcast",
        };
      }

      sourceBroadcast.mediaUrl = normalizedMediaUrl;
      sourceBroadcast.mediaType = normalizedMediaType;
      sourceBroadcast.updatedAt = new Date();
      await sourceBroadcast.save();

      const retryResult = await this.retryFailedRecipients(
        broadcastId,
        broadcaster,
        credentials,
        idempotencyKey,
      );
      if (!retryResult.success) {
        return retryResult;
      }

      return {
        success: true,
        data: {
          repairedBroadcastId: sourceBroadcast._id,
          mediaUrl: normalizedMediaUrl,
          mediaType: normalizedMediaType,
          ...retryResult.data,
        },
      };
    } catch (error) {
      return { success: false, error: error.message };
    }
  }

  // Serialize local retries and use a conditional write in the worker below so
  // an older reconciliation cannot overwrite a newer one.
  async syncBroadcastStats(broadcastId, broadcaster = null) {
    const normalizedBroadcastId = String(broadcastId || "").trim();
    if (!normalizedBroadcastId) {
      return { success: false, error: "Broadcast id is required" };
    }

    const running = broadcastStatsSyncInFlight.get(normalizedBroadcastId);
    if (running) return running;

    const promise = this._syncBroadcastStats(normalizedBroadcastId, broadcaster);
    broadcastStatsSyncInFlight.set(normalizedBroadcastId, promise);
    try {
      return await promise;
    } finally {
      if (broadcastStatsSyncInFlight.get(normalizedBroadcastId) === promise) {
        broadcastStatsSyncInFlight.delete(normalizedBroadcastId);
      }
    }
  }

  // Sync broadcast stats from actual messages in team inbox
  async _syncBroadcastStats(broadcastId, broadcaster = null) {
    try {
      const normalizedBroadcastId = String(broadcastId || "").trim();
      if (!normalizedBroadcastId) {
        return { success: false, error: "Broadcast id is required" };
      }

      const broadcast = await Broadcast.findById(normalizedBroadcastId);
      if (!broadcast) {
        return { success: false, error: "Broadcast not found" };
      }

      let trustedBroadcastPhoneNumberId = String(
        broadcast.credentialsSnapshot?.phoneNumberId ||
          broadcast.credentialsSnapshot?.whatsappId ||
          "",
      ).trim();
      if (!broadcast.companyId) {
        return {
          success: false,
          error: "Broadcast company is required for stats",
        };
      }

      if (!trustedBroadcastPhoneNumberId) {
        const legacyIdentity =
          await this.resolveLegacyBroadcastWhatsAppIdentity(broadcast);
        if (!legacyIdentity.success) return legacyIdentity;
        trustedBroadcastPhoneNumberId = legacyIdentity.identity.phoneNumberId;
      }

      const sourceUpdatedAt = broadcast.updatedAt
        ? new Date(broadcast.updatedAt)
        : null;

      const startTime = new Date(broadcast.startedAt || broadcast.createdAt);
      const endTime = new Date();
      const normalizeStatNumber = (value = 0) => {
        const parsed = Number(value || 0);
        return Number.isFinite(parsed) ? Math.max(0, parsed) : 0;
      };
      const normalizeStatus = (value = "") =>
        String(value || "").trim().toLowerCase();
      const choosePreferredStatus = (currentStatus = "", nextStatus = "") => {
        const current = normalizeStatus(currentStatus);
        const next = normalizeStatus(nextStatus);

        if (!next) return current;
        if (!current) return next;
        if (current === next) return current;
        if (current === "read" || current === "failed") return current;
        if (next === "read") return "read";
        if (next === "delivered") {
          return ["pending", "sending", "sent"].includes(current)
            ? "delivered"
            : current;
        }
        if (next === "failed") {
          return ["pending", "sending", "sent"].includes(current)
            ? "failed"
            : current;
        }
        if (next === "sent") {
          return current || "sent";
        }
        return next;
      };

      const dispatches = await BroadcastDispatch.find({
        broadcastId: broadcast._id,
      })
        .select(
          "broadcastDispatchKey messageId whatsappMessageId recipientPhone recipientIndex status sentAt deliveredAt readAt failedAt errorMessage errorCode conversationId",
        )
        .sort({ recipientIndex: 1, _id: 1 })
        .lean();

      const dispatchKeys = dispatches
        .map((dispatch) => String(dispatch?.broadcastDispatchKey || "").trim())
        .filter(Boolean);
      const whatsappMessageIds = dispatches
        .map((dispatch) => String(dispatch?.whatsappMessageId || "").trim())
        .filter(Boolean);
      const messageIds = dispatches
        .map((dispatch) => String(dispatch?.messageId || "").trim())
        .filter(Boolean);

      const messageQuery = {
        broadcastId: broadcast._id,
        ...(broadcast.createdById ? { userId: broadcast.createdById } : {}),
        ...(broadcast.companyId ? { companyId: broadcast.companyId } : {}),
        phoneNumberId: trustedBroadcastPhoneNumberId,
        sender: "agent",
        timestamp: { $gte: startTime, $lte: endTime },
        $or: [
          ...(dispatchKeys.length
            ? [{ broadcastDispatchKey: { $in: dispatchKeys } }]
            : []),
          ...(whatsappMessageIds.length
            ? [{ whatsappMessageId: { $in: whatsappMessageIds } }]
            : []),
          ...(messageIds.length ? [{ _id: { $in: messageIds } }] : []),
        ],
      };

      let messages = await Message.find(messageQuery)
        .select(
          "_id conversationId status timestamp broadcastId broadcastDispatchKey whatsappMessageId sentAt deliveredAt readAt failedAt errorMessage errorCode",
        )
        .lean();

      const messageLookup = new Map();
      const registerMessage = (message = {}) => {
        const normalizedMessage = message || {};
        const status = normalizeStatus(normalizedMessage.status);
        const keys = [
          String(normalizedMessage.broadcastDispatchKey || "").trim(),
          String(normalizedMessage.whatsappMessageId || "").trim(),
          String(normalizedMessage._id || "").trim(),
        ].filter(Boolean);

        for (const key of keys) {
          const current = messageLookup.get(key);
          if (!current) {
            messageLookup.set(key, normalizedMessage);
            continue;
          }
          const preferredStatus = choosePreferredStatus(
            current.status,
            status,
          );
          if (preferredStatus !== normalizeStatus(current.status)) {
            messageLookup.set(key, {
              ...current,
              ...normalizedMessage,
              status: preferredStatus || normalizedMessage.status,
            });
          }
        }
      };

      messages.forEach((message) => registerMessage(message));

      if (messages.length > 0) {
        const backfillMessageIds = messages
          .filter(
            (message) =>
              !String(message?.broadcastId || "").trim() &&
              String(message?.broadcastDispatchKey || "").trim() &&
              message.broadcastDispatchKey &&
              dispatchKeys.includes(String(message.broadcastDispatchKey).trim()),
          )
          .map((message) => message._id);

        if (backfillMessageIds.length > 0) {
          await Message.updateMany(
            { _id: { $in: backfillMessageIds } },
            {
              $set: {
                broadcastId: broadcast._id,
              },
            },
          );
        }
      }

      const eligibleDispatches = dispatches.filter((dispatch) => {
        const status = normalizeStatus(dispatch?.status);
        return !["suppressed", "skipped"].includes(status);
      });

      const stats = {
        sent: 0,
        delivered: 0,
        read: 0,
        failed: 0,
        replied: 0,
      };

      for (const dispatch of eligibleDispatches) {
        const dispatchStatus = normalizeStatus(dispatch?.status);
        const linkedMessage =
          messageLookup.get(String(dispatch?.broadcastDispatchKey || "").trim()) ||
          messageLookup.get(String(dispatch?.whatsappMessageId || "").trim()) ||
          messageLookup.get(String(dispatch?.messageId || "").trim()) ||
          null;
        const messageStatus = normalizeStatus(linkedMessage?.status);
        const effectiveStatus = choosePreferredStatus(dispatchStatus, messageStatus);

        stats.sent += 1;
        if (
          effectiveStatus === "delivered" ||
          effectiveStatus === "read" ||
          dispatch?.deliveredAt ||
          dispatch?.readAt ||
          linkedMessage?.deliveredAt ||
          linkedMessage?.readAt
        ) {
          stats.delivered += 1;
        }
        if (
          effectiveStatus === "read" ||
          dispatch?.readAt ||
          linkedMessage?.readAt
        ) {
          stats.read += 1;
        }
        if (
          effectiveStatus === "failed" ||
          dispatch?.failedAt ||
          linkedMessage?.failedAt
        ) {
          stats.failed += 1;
        }
      }

      const outboundMessages = messages.slice().sort((left, right) => {
        const leftTime = new Date(left?.timestamp || 0).getTime();
        const rightTime = new Date(right?.timestamp || 0).getTime();
        return leftTime - rightTime;
      });

      const recipientDetails = await this.buildRecipientStatusDetails(broadcast);
      if (Array.isArray(recipientDetails) && recipientDetails.length > 0) {
        const resolvedStats = recipientDetails.reduce(
          (accumulator, detail) => {
            const status = String(detail?.status || "").toLowerCase();
            if (
              detail?.sent ||
              ["sent", "delivered", "read", "failed"].includes(status)
            ) {
              accumulator.sent += 1;
            }
            if (
              detail?.delivered ||
              detail?.replied ||
              status === "delivered" ||
              status === "read"
            ) {
              accumulator.delivered += 1;
            }
            if (detail?.read || detail?.replied || status === "read") {
              accumulator.read += 1;
            }
            if (status === "failed") {
              accumulator.failed += 1;
            }
            if (detail?.replied) {
              accumulator.replied += 1;
            }
            return accumulator;
          },
          {
            sent: 0,
            delivered: 0,
            read: 0,
            failed: 0,
            replied: 0,
          },
        );

        stats.sent = Math.max(stats.sent, resolvedStats.sent);
        stats.delivered = Math.max(stats.delivered, resolvedStats.delivered);
        stats.read = Math.max(stats.read, resolvedStats.read);
        stats.failed = resolvedStats.failed;
        stats.replied = Math.max(stats.replied, resolvedStats.replied);
      }

      console.log("Broadcast ID:", normalizedBroadcastId);
      console.log("Current saved stats:", broadcast.stats || {});
      console.log("Calculated stats:", stats);

      const currentStatus = String(broadcast?.status || "").toLowerCase();
      const resolvedFinalStatus = stats.failed > 0 ? "completed_with_errors" : "completed";

      // Debug: Log message statuses to identify issues
      console.log("🔍 DEBUG: Message statuses found:", {
        totalMessages: outboundMessages.length,
        statusBreakdown: {
          sent: outboundMessages.filter((msg) => msg.status === "sent").length,
          delivered: outboundMessages.filter(
            (msg) => msg.status === "delivered" || msg.status === "read",
          ).length,
          read: outboundMessages.filter((msg) => msg.status === "read").length,
          failed: outboundMessages.filter((msg) => msg.status === "failed").length,
          other: outboundMessages.filter(
            (msg) =>
              !["sent", "delivered", "read", "failed"].includes(msg.status),
          ).length,
        },
        messageDetails: outboundMessages.map((m) => ({
          id: m._id,
          whatsappId: m.whatsappMessageId,
          status: m.status,
          timestamp: m.timestamp,
        })),
      });

      // Count unique contacts who replied to this broadcast
      const conversationIds = Array.from(
        new Set(
          outboundMessages.map((m) => String(m.conversationId)).filter(Boolean),
        ),
      );
      const replyStartTime =
        outboundMessages.length > 0
          ? new Date(
              Math.min(
                ...outboundMessages.map((m) =>
                  new Date(m.timestamp || startTime).getTime(),
                ),
              ),
            )
          : startTime;

      const replyMessages = conversationIds.length
        ? await Message.find({
            userId: broadcast.createdById,
            companyId: broadcast.companyId,
            conversationId: { $in: conversationIds },
            sender: "contact",
            timestamp: { $gte: replyStartTime, $lte: endTime },
          })
        : [];

      // Count unique conversations that have at least one reply
      const uniqueRepliedConversations = new Set(
        replyMessages.map((msg) => msg.conversationId.toString()),
      );
      stats.replied = uniqueRepliedConversations.size;

      // Only update broadcast stats if they're different
      const currentStats = broadcast.stats || {};
      const hasChanges =
        normalizeStatNumber(currentStats.sent) !== normalizeStatNumber(stats.sent) ||
        normalizeStatNumber(currentStats.delivered) !== normalizeStatNumber(stats.delivered) ||
        normalizeStatNumber(currentStats.read) !== normalizeStatNumber(stats.read) ||
        normalizeStatNumber(currentStats.failed) !== normalizeStatNumber(stats.failed) ||
        normalizeStatNumber(currentStats.replied) !== normalizeStatNumber(stats.replied);
      const statusChanged = currentStatus !== resolvedFinalStatus;
      const hasProcessingIssue = Boolean(broadcast.statusProcessingIssue);
      let updatedBroadcast = null;

      if (hasChanges || statusChanged || hasProcessingIssue) {
        const updateFilter = { _id: normalizedBroadcastId };
        if (sourceUpdatedAt && !Number.isNaN(sourceUpdatedAt.getTime())) {
          updateFilter.updatedAt = sourceUpdatedAt;
        }
        updatedBroadcast = await Broadcast.findOneAndUpdate(
          updateFilter,
          {
            $set: {
              "stats.sent": stats.sent,
              "stats.delivered": stats.delivered,
              "stats.read": stats.read,
              "stats.failed": stats.failed,
              "stats.replied": stats.replied,
              status: resolvedFinalStatus,
              statusProcessingIssue: null,
              updatedAt: new Date(),
            },
          },
          { new: true },
        );

        if (!updatedBroadcast) {
          updatedBroadcast = await Broadcast.findById(normalizedBroadcastId);
        }
        console.log("Updated broadcast stats:", updatedBroadcast?.stats || {});
        if (!updatedBroadcast) {
          console.log(
            `Skipped stale stats update for broadcast ${normalizedBroadcastId}`,
          );
        }
        const repliedPercentage = updatedBroadcast?.repliedPercentage;
        const repliedPercentageOfTotal =
          updatedBroadcast?.repliedPercentageOfTotal;
        const readPercentage = updatedBroadcast?.readPercentage;
        const readPercentageOfTotal = updatedBroadcast?.readPercentageOfTotal;
        const deliveryRate = updatedBroadcast?.deliveryRate;

        console.log(`📊 Updated stats for broadcast ${broadcast.name}:`, stats);
        console.log(
          `📊 Delivery rate: ${deliveryRate}%, Read rate: ${readPercentage}% of sent, ${readPercentageOfTotal}% of total recipients`,
        );
        console.log(
          `📊 Replied percentage: ${repliedPercentage}% of sent, ${repliedPercentageOfTotal}% of total recipients`,
        );
      } else {
        console.log(`📊 No stat changes for broadcast ${broadcast.name}`);
      }

      this.emitBroadcastRealtimeEvent(broadcaster, {
        type: "broadcast_stats_updated",
        broadcastId: String(normalizedBroadcastId),
        stats,
        broadcast: updatedBroadcast
          ? updatedBroadcast.toObject
            ? updatedBroadcast.toObject()
            : updatedBroadcast
          : null,
      });

      return {
        success: true,
        data: {
          broadcast: updatedBroadcast
            ? updatedBroadcast.toObject
              ? updatedBroadcast.toObject()
              : updatedBroadcast
            : broadcast.toObject
              ? broadcast.toObject()
              : broadcast,
          stats,
          messagesFound: outboundMessages.length,
        },
      };
    } catch (error) {
      console.error("Error syncing broadcast stats:", {
        broadcastId: String(broadcastId || ""),
        error: error?.stack || error?.message || String(error),
      });
      return {
        success: false,
        error: error?.message || "Broadcast statistics reconciliation failed",
        diagnostics: {
          broadcastId: String(broadcastId || ""),
          name: error?.name || "Error",
        },
      };
    }
  }

  // Check for scheduled broadcasts that need to be sent
  async checkScheduledBroadcasts() {
    try {
      const now = new Date();
      let claimedCount = 0;

      while (true) {
        const claimed = await Broadcast.findOneAndUpdate(
          {
            status: "scheduled",
            scheduledAt: { $lte: now },
          },
          {
            $set: {
              status: "sending",
              startedAt: new Date(),
              updatedAt: new Date(),
            },
          },
          {
            new: true,
            sort: { scheduledAt: 1 },
          },
        ).maxTimeMS(5000);

        if (!claimed) {
          break;
        }

        claimedCount += 1;
        try {
          const queueResult = await enqueueBroadcastSend({
            broadcastId: claimed._id,
            userId: claimed.createdById,
            companyId: claimed.companyId || null,
            delayMs: 0,
            reason: "scheduler",
            fallbackProcess: () => this.sendBroadcast(claimed._id, null, null),
          });
          if (!queueResult?.success) {
            await Broadcast.findByIdAndUpdate(
              claimed._id,
              {
                $set: {
                  status: "failed",
                  queueLastError: queueResult?.error || "Queue failed",
                  completedAt: new Date(),
                },
              },
              { new: false },
            );
            console.error(
              `Scheduled broadcast queue failed: ${claimed.name}: ${queueResult?.error || "Unknown error"}`,
            );
          }
        } catch (error) {
          await Broadcast.findByIdAndUpdate(
            claimed._id,
            {
              $set: {
                status: "failed",
                queueLastError: error.message,
                completedAt: new Date(),
              },
            },
            { new: false },
          );
          console.error(
            `Failed to queue scheduled broadcast ${claimed.name}:`,
            error,
          );
        }
      }

      if (claimedCount === 0) {
        console.log("No scheduled broadcasts ready to send");
      }
    } catch (error) {
      console.error("Error checking scheduled broadcasts:", error);
    }
  }

  async pauseBroadcast(broadcastId, broadcaster = null) {
    try {
      const broadcast = await Broadcast.findById(broadcastId);
      if (!broadcast) {
        return { success: false, error: "Broadcast not found" };
      }

      if (broadcast.status !== "scheduled") {
        return {
          success: false,
          error: "Only scheduled broadcasts can be paused",
        };
      }

      broadcast.status = "paused";
      await broadcast.save();
      this.emitBroadcastRealtimeEvent(broadcaster, {
        type: "broadcast_updated",
        action: "paused",
        broadcast: broadcast.toObject ? broadcast.toObject() : broadcast,
      });

      return { success: true, data: broadcast };
    } catch (error) {
      console.error("Error pausing broadcast:", error);
      return { success: false, error: error.message };
    }
  }

  async resumeBroadcast(broadcastId, broadcaster = null) {
    try {
      const broadcast = await Broadcast.findById(broadcastId);
      if (!broadcast) {
        return { success: false, error: "Broadcast not found" };
      }

      if (broadcast.status !== "paused") {
        return {
          success: false,
          error: "Only paused broadcasts can be resumed",
        };
      }

      const now = new Date();
      if (broadcast.scheduledAt && broadcast.scheduledAt < now) {
        broadcast.scheduledAt = now;
      }

      broadcast.status = "scheduled";
      await broadcast.save();
      this.emitBroadcastRealtimeEvent(broadcaster, {
        type: "broadcast_updated",
        action: "resumed",
        broadcast: broadcast.toObject ? broadcast.toObject() : broadcast,
      });

      return { success: true, data: broadcast };
    } catch (error) {
      console.error("Error resuming broadcast:", error);
      return { success: false, error: error.message };
    }
  }

  async cancelScheduledBroadcast(broadcastId, broadcaster = null) {
    try {
      const broadcast = await Broadcast.findById(broadcastId);
      if (!broadcast) {
        return { success: false, error: "Broadcast not found" };
      }

      if (!["scheduled", "paused"].includes(broadcast.status)) {
        return {
          success: false,
          error: "Only scheduled or paused broadcasts can be cancelled",
        };
      }

      broadcast.status = "cancelled";
      await broadcast.save();
      this.emitBroadcastRealtimeEvent(broadcaster, {
        type: "broadcast_updated",
        action: "cancelled",
        broadcast: broadcast.toObject ? broadcast.toObject() : broadcast,
      });

      return { success: true, data: broadcast };
    } catch (error) {
      console.error("Error cancelling broadcast:", error);
      return { success: false, error: error.message };
    }
  }

  async deleteBroadcast(broadcastId, broadcaster = null) {
    try {
      const broadcast = await Broadcast.findById(broadcastId);
      if (!broadcast) {
        return { success: false, error: "Broadcast not found" };
      }

      this.emitBroadcastRealtimeEvent(broadcaster, {
        type: "broadcast_deleted",
        broadcastId: String(broadcastId),
        broadcast: broadcast.toObject ? broadcast.toObject() : broadcast,
      });

      // Delete the broadcast from database
      await Broadcast.findByIdAndDelete(broadcastId);

      return { success: true, message: "Broadcast deleted successfully" };
    } catch (error) {
      console.error("Error deleting broadcast:", error);
      return { success: false, error: error.message };
    }
  }
}

module.exports = new BroadcastService();
