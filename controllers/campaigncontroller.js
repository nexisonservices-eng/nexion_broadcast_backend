// controllers/campaignController.js
const Campaign = require('../models/campaign');
// Ensure User model is registered for population
require('../models/User');
const APIFeatures = require('../utils/apifeature');
const { validationResult } = require('express-validator');
const metaAdsService = require('../services/metaAdsService');
const { uploadCampaignCreative } = require('../utils/cloudinaryUpload');
const { shapeCampaignContract } = require('../utils/campaignContract');
const {
    normalizeRole,
    isTenantWideRole,
    canAccessOwnedResource,
    buildTenantResourceFilter
} = require('../utils/accessControl');
const { emitAuthAuditLog } = require('../utils/authAuditLogger');

const resolveCompanyStorageContext = (req) => ({
    companyId: req.companyId || req.user?.companyId || null,
    companyName: req.user?.companyName || '',
    companySlug: req.user?.companySlug || '',
    cloudinaryFolderRoot: req.user?.cloudinaryFolderRoot || ''
});

const buildMetaCreateErrorMessage = (metaError) => {
    const details = metaError?.details?.error || {};
    const title = String(details.error_user_title || '').trim();
    const userMessage = String(details.error_user_msg || '').trim();
    const stage = String(metaError?.stage || '').trim();
    const errorCode = Number(details.code || 0);
    const errorSubcode = Number(details.error_subcode || 0);
    const rawMessage = String(details.message || metaError?.message || '').trim();

    if (stage === 'Creative creation' && /invalid page id/i.test(title || metaError?.message || '')) {
        const parts = [
            'Image upload worked, but Meta rejected the ad creative because the selected Facebook Page is invalid or not accessible for this admin login.'
        ];

        if (userMessage) {
            parts.push(userMessage);
        }

        parts.push('Reconnect Meta with the correct admin account, select a valid Facebook Page in Meta Connect, and then try publishing again.');
        return parts.join(' ');
    }

    if (
        stage === 'Creative creation' &&
        (
            /page access is missing/i.test(rawMessage) ||
            /no permission to access this profile/i.test(title) ||
            /required permission to access this profile/i.test(userMessage) ||
            /application does not have permission for this action/i.test(rawMessage) ||
            (errorCode === 10 && errorSubcode === 1341012)
        )
    ) {
        const parts = [
            'Meta rejected the ad creative because this admin login does not have permission to use the selected Facebook Page profile.'
        ];

        parts.push(
            'Use a Facebook login that is an admin/editor of that Page, reconnect Meta, approve page permissions, and then try again.'
        );

        return parts.join(' ');
    }

    if (
        stage === 'Ad creation' &&
        (
            /please authenticate your account/i.test(title) ||
            /pending action/i.test(rawMessage) ||
            (errorCode === 31 && errorSubcode === 3858385)
        )
    ) {
        return 'Meta blocked new ad creation because this ad account has a pending security/authentication action. Open Ads Manager with the same account, complete the account authentication prompt, and then publish again.';
    }

    if (userMessage) {
        return `${metaError.message || 'Meta campaign creation failed'}. ${userMessage}`;
    }

    return metaError?.message || 'Meta campaign creation failed';
};

const sendMetaError = (res, metaError, fallbackMessage) =>
  res.status(metaError.status || 400).json({
    success: false,
    message: metaError.message || fallbackMessage,
    details: metaError.details || null,
    metaStage: metaError.stage || null
  });

const normalizeMetaApiError = (error) => {
    const metaError = error?.metaError || error?.details?.metaError || error?.response?.data?.error || error?.details?.error || {};
    const code = Number(metaError?.code);
    const subcode = Number(metaError?.error_subcode);

    return {
        message: String(metaError?.message || error?.message || 'Meta API request failed'),
        type: String(metaError?.type || ''),
        code: Number.isFinite(code) ? code : null,
        error_subcode: Number.isFinite(subcode) ? subcode : null,
        error_user_title: String(metaError?.error_user_title || '').trim(),
        error_user_msg: String(metaError?.error_user_msg || '').trim(),
        fbtrace_id: String(metaError?.fbtrace_id || '')
    };
};

const normalizeMetaStage = (stage) => {
    const normalized = String(stage || '').trim().toLowerCase();
    if (normalized.includes('ad set')) return 'adset';
    if (normalized.includes('creative')) return 'creative';
    if (normalized.includes('ad')) return 'ad';
    return 'campaign';
};

const META_CAMPAIGN_OBJECTIVES = new Set(['awareness', 'traffic', 'engagement', 'leads', 'sales', 'catalog']);
const META_CAMPAIGN_LOCAL_STATUSES = new Set(['draft', 'active', 'paused', 'ended', 'archived']);

const normalizeDraftAdAccountId = (value) => {
    const raw = String(value || '').trim();
    if (!raw) return '';
    const numericId = raw.replace(/^(?:act_)+/i, '');
    return numericId ? `act_${numericId}` : '';
};

const normalizeDraftObjective = (value) => {
    const normalized = String(value || '').trim().toUpperCase();
    const mapping = {
        OUTCOME_AWARENESS: 'awareness',
        OUTCOME_TRAFFIC: 'traffic',
        OUTCOME_ENGAGEMENT: 'engagement',
        OUTCOME_LEADS: 'leads',
        OUTCOME_SALES: 'sales',
        AWARENESS: 'awareness',
        TRAFFIC: 'traffic',
        ENGAGEMENT: 'engagement',
        LEADS: 'leads',
        SALES: 'sales',
        CATALOG: 'catalog'
    };
    return mapping[normalized] || 'leads';
};

const resolveDraftAdAccount = async ({ userId, requestedAdAccountId }) => {
    const requested = normalizeDraftAdAccountId(requestedAdAccountId);
    const setup = await metaAdsService.getSetupBundle({ userId });
    const selected = normalizeDraftAdAccountId(setup?.selectedAdAccountId || setup?.adAccountId);

    if (requested && selected && requested !== selected) {
        const error = new Error('The selected Meta ad account changed. Refresh Meta setup and choose the current account before saving this draft.');
        error.status = 409;
        error.details = { requestedAdAccountId: requested, selectedAdAccountId: selected };
        throw error;
    }

    const resolved = requested || selected;
    if (!resolved) {
        const error = new Error('Select a Meta ad account before saving a campaign draft.');
        error.status = 400;
        throw error;
    }

    console.info('[Meta campaign draft account]', JSON.stringify({
        userId: String(userId || ''),
        requestedAdAccountId: requested,
        selectedAdAccountId: selected,
        resolvedAdAccountId: resolved
    }));

    return resolved;
};

const ensureDraftOwnership = async (req, res, draftId) => {
    const draft = await Campaign.findById(draftId);
    if (!ensureCampaignOwnership(draft, req, res, 'Not authorized to edit this campaign draft')) return null;
    return draft;
};

const buildDraftFields = (req, payload = {}, existing = null) => {
    const name = String(payload.campaignName || payload.name || existing?.name || '').trim();
    const targeting = payload.targeting?.countries
        ? payload.targeting.countries.filter(Boolean).join(', ')
        : String(payload.targeting || existing?.targeting || '').trim();
    const startTime = payload.startTime || payload.startDate || existing?.startDate || new Date();
    const startDate = new Date(startTime);
    const hasEndDate = Object.prototype.hasOwnProperty.call(payload, 'endTime') || Object.prototype.hasOwnProperty.call(payload, 'endDate') || Object.prototype.hasOwnProperty.call(payload.deliveryPolicy || {}, 'endDate');
    const rawEndDate = Object.prototype.hasOwnProperty.call(payload, 'endTime')
        ? payload.endTime
        : Object.prototype.hasOwnProperty.call(payload, 'endDate')
            ? payload.endDate
            : payload.deliveryPolicy?.endDate;
    const endDate = hasEndDate && rawEndDate ? new Date(rawEndDate) : hasEndDate ? null : (existing?.endDate || null);
    if (hasEndDate && endDate && Number.isNaN(endDate.getTime())) {
        const error = new Error('Valid end date is required');
        error.status = 400;
        throw error;
    }
    if (endDate && !Number.isNaN(startDate.getTime()) && endDate <= startDate) {
        const error = new Error('End date must be after start date');
        error.status = 400;
        throw error;
    }

    const placementSource = payload.placement && typeof payload.placement === 'object'
        ? payload.placement
        : payload;
    const placementFields = {};
    for (const field of ['publisherPlatforms', 'facebookPositions', 'instagramPositions']) {
        if (!Object.prototype.hasOwnProperty.call(placementSource, field)) continue;
        const value = placementSource[field];
        placementFields[field] = Array.isArray(value)
            ? value.map((item) => String(item || '').trim()).filter(Boolean)
            : String(value || '').split(',').map((item) => item.trim()).filter(Boolean);
    }
    const structuredLocations = payload.targetingLocations && typeof payload.targetingLocations === 'object'
        ? payload.targetingLocations
        : null;
    const locationEntries = (value) => Array.isArray(value) ? value.filter((item) => item && typeof item === 'object') : [];
    const structuredLocationFields = {};
    if (structuredLocations && (locationEntries(structuredLocations.included).length || locationEntries(structuredLocations.excluded).length)) {
        structuredLocationFields.targetingLocations = {
            included: locationEntries(structuredLocations.included),
            excluded: locationEntries(structuredLocations.excluded)
        };
    }

    return {
        name,
        platform: String(payload.platform || existing?.platform || 'both').trim().toLowerCase(),
        objective: normalizeDraftObjective(payload.objective || existing?.objective),
        conversionLocation: String(payload.conversionLocation || existing?.conversionLocation || 'website').trim().toLowerCase(),
        leadGenFormId: String(payload.leadGenFormId || existing?.leadGenFormId || '').trim(),
        status: 'draft',
        lifecycleStatus: 'draft',
        reviewStatus: 'not_submitted',
        deliveryStatus: 'not_published',
        startDate: Number.isNaN(startDate.getTime()) ? new Date() : startDate,
        endDate,
        targeting,
        ageMin: Number(payload.ageMin || existing?.ageMin || 18),
        ageMax: Number(payload.ageMax || existing?.ageMax || 65),
        gender: Array.isArray(payload.genders)
            ? (payload.genders[0] === '1' ? 'male' : payload.genders[0] === '2' ? 'female' : 'all')
            : String(payload.gender || existing?.gender || 'all').toLowerCase(),
        dailyBudget: Number(payload.dailyBudget || existing?.dailyBudget || 0) || undefined,
        lifetimeBudget: Number(payload.lifetimeBudget || existing?.lifetimeBudget || 0) || undefined,
        primaryText: String(payload.primaryText || existing?.primaryText || '').trim(),
        headline: String(payload.headline || existing?.headline || '').trim(),
        description: String(payload.description || existing?.description || '').trim(),
        destinationUrl: String(payload.destinationUrl || existing?.destinationUrl || '').trim(),
        callToAction: String(payload.callToAction || existing?.callToAction || 'LEARN_MORE').trim(),
        optimizationGoal: String(payload.optimizationGoal || existing?.optimizationGoal || 'LINK_CLICKS').trim(),
        bidStrategy: String(payload.bidStrategy || existing?.bidStrategy || 'LOWEST_COST_WITHOUT_CAP').trim(),
        configuredPageId: String(payload.pageId || payload.configuredPageId || existing?.configuredPageId || '').trim(),
        configuredInstagramActorId: String(payload.instagramActorId || payload.configuredInstagramActorId || existing?.configuredInstagramActorId || '').trim(),
        adSetName: String(payload.adSetName || existing?.adSetName || '').trim(),
        adName: String(payload.adName || existing?.adName || '').trim(),
        audience: payload.audience || existing?.audience,
        deliveryPolicy: payload.deliveryPolicy || existing?.deliveryPolicy,
        retryPolicy: payload.retryPolicy || existing?.retryPolicy,
        compliancePolicy: payload.compliancePolicy || existing?.compliancePolicy,
        ...placementFields,
        ...structuredLocationFields,
        updatedBy: req.user.id
    };
};

const normalizeCampaignCreatePayload = (payload = {}) => {
    const normalized = { ...(payload || {}) };
    normalized.name = String(normalized.name || '').trim();
    normalized.platform = String(normalized.platform || 'both').trim().toLowerCase();
    normalized.objective = String(normalized.objective || '').trim().toLowerCase();
    normalized.status = String(normalized.status || 'paused').trim().toLowerCase();
    return normalized;
};

const splitTargetingTerms = (value) => String(value || '')
    .split(/[\n,;]+/)
    .map((term) => term.trim())
    .filter(Boolean)
    .map((name) => ({ name, metaId: '' }));

const optionalTargetingNumber = (value) => {
    if (value === null || value === undefined || value === '') return null;
    const number = Number(value);
    return Number.isFinite(number) ? number : null;
};

const buildCampaignTargetingSnapshot = (payload = {}) => ({
    locations: payload.targetingLocations?.included?.length
        ? payload.targetingLocations.included.map((location) => ({
            name: String(location.name || '').trim(),
            metaId: String(location.key || '').trim(),
            type: location.type,
            countryCode: location.countryCode,
            countryName: location.countryName,
            regionId: location.regionId,
            regionName: location.regionName,
            radius: location.radius,
            distanceUnit: location.distanceUnit
        }))
        : splitTargetingTerms(payload.targeting),
    interests: splitTargetingTerms(payload.interests),
    behaviors: splitTargetingTerms(payload.behaviors),
    ageMin: optionalTargetingNumber(payload.ageMin),
    ageMax: optionalTargetingNumber(payload.ageMax),
    gender: String(payload.gender || 'all').trim().toLowerCase(),
    profileId: String(payload.audience?.profileId || '').trim(),
    profileName: String(payload.audience?.profileName || '').trim(),
    mode: String(payload.audience?.mode || (payload.audience?.profileId ? 'profile' : 'custom')).trim(),
    capturedAt: new Date()
});

const validateMetaBackedCampaignCreatePayload = (payload = {}) => {
    const errors = [];
    if (!payload.name) {
        errors.push('Campaign name is required');
    }
    if (!payload.startDate) {
        errors.push('Start date is required');
    }
    if (!payload.platform) {
        errors.push('Platform is required');
    }
    if (!META_CAMPAIGN_OBJECTIVES.has(payload.objective)) {
        errors.push('Invalid campaign objective');
    }
    if (payload.status && !META_CAMPAIGN_LOCAL_STATUSES.has(payload.status)) {
        errors.push('Invalid status');
    }

    return errors;
};

const normalizeCreativeImageUrl = (value) => {
    const raw = String(value || '').trim();
    if (!raw) return '';

    // Prevent old design placeholder URLs from leaking into live UI cards.
    if (
        /lh3\.googleusercontent\.com\/aida-public/i.test(raw) ||
        /googleusercontent\.com\/aida-public/i.test(raw)
    ) {
        return '';
    }

    if (/^(https?:)?\/\//i.test(raw) || raw.startsWith('/') || raw.startsWith('data:image/')) {
        return raw;
    }

    return '';
};

const resolveCampaignCreativeImageUrl = (campaign = {}) => {
    const candidates = [
        campaign?.imageUrl,
        campaign?.mediaUrl,
        campaign?.creative?.mediaUrl,
        campaign?.creative?.imageUrl,
        campaign?.creativeUpload?.mediaUrl,
        campaign?.creativeUpload?.secureUrl,
        campaign?.metaResponse?.creative?.mediaUrl,
        campaign?.metaResponse?.creative?.imageUrl,
        campaign?.metaResponse?.creativeUpload?.mediaUrl,
        campaign?.metaResponse?.creativeUpload?.secureUrl,
        campaign?.metaResponse?.mediaUrl,
        campaign?.metaResponse?.imageUrl
    ];

    for (const candidate of candidates) {
        const normalized = normalizeCreativeImageUrl(candidate);
        if (normalized) return normalized;
    }

    return '';
};

const serializeCampaignRecord = (campaign) => {
    const source =
        typeof campaign?.toObject === 'function'
            ? campaign.toObject({ virtuals: true })
            : { ...(campaign || {}) };

    const createdByValue =
        source?.createdBy && typeof source.createdBy === 'object' && source.createdBy !== null
            ? source.createdBy._id || source.createdBy.id || source.createdBy
            : source?.createdBy;
    const updatedByValue =
        source?.updatedBy && typeof source.updatedBy === 'object' && source.updatedBy !== null
            ? source.updatedBy._id || source.updatedBy.id || source.updatedBy
            : source?.updatedBy;

    const contract = shapeCampaignContract(source);

    return {
        ...source,
        imageUrl: resolveCampaignCreativeImageUrl(source),
        createdById: createdByValue ? String(createdByValue) : '',
        updatedById: updatedByValue ? String(updatedByValue) : '',
        createdBy:
            source?.createdBy && typeof source.createdBy === 'object' && source.createdBy !== null
                ? source.createdBy
                : (createdByValue ? String(createdByValue) : null),
        updatedBy:
            source?.updatedBy && typeof source.updatedBy === 'object' && source.updatedBy !== null
                ? source.updatedBy
                : (updatedByValue ? String(updatedByValue) : null),
        audience: {
            ...(source?.audience && typeof source.audience === 'object' ? source.audience : {}),
            ...contract.audience
        },
        deliveryPolicy: {
            ...(source?.deliveryPolicy && typeof source.deliveryPolicy === 'object' ? source.deliveryPolicy : {}),
            ...contract.deliveryPolicy
        },
        retryPolicy: {
            ...(source?.retryPolicy && typeof source.retryPolicy === 'object' ? source.retryPolicy : {}),
            ...contract.retryPolicy
        },
        compliancePolicy: {
            ...(source?.compliancePolicy && typeof source.compliancePolicy === 'object' ? source.compliancePolicy : {}),
            ...contract.compliancePolicy
        },
        analytics: {
            ...(source?.analytics && typeof source.analytics === 'object' ? source.analytics : {}),
            ...contract.analytics
        }
    };
};

const buildCampaignStats = (campaigns = []) =>
    campaigns.reduce((acc, campaign) => {
        acc.totalSpent += Number(campaign?.spent || 0);
        acc.totalRevenue += Number(campaign?.revenue || 0);
        acc.totalImpressions += Number(campaign?.impressions || 0);
        acc.totalClicks += Number(campaign?.clicks || 0);
        acc.avgCtrSource.push(Number(campaign?.ctr || 0));
        acc.avgCpcSource.push(Number(campaign?.cpc || 0));
        return acc;
    }, {
        totalSpent: 0,
        totalRevenue: 0,
        totalImpressions: 0,
        totalClicks: 0,
        avgCtrSource: [],
        avgCpcSource: []
    });

const getNormalizedRequestRole = (req) =>
    normalizeRole(req?.user?.normalizedRole || req?.user?.companyRole || req?.user?.role);

const buildCampaignScopedFilter = (req, base = {}) =>
    buildTenantResourceFilter({
        req,
        base,
        ownerField: 'createdBy'
    });

const ensureCampaignOwnership = (campaign, req, res, actionMessage) => {
    if (!campaign) {
        res.status(404).json({
            success: false,
            message: 'Campaign not found'
        });
        return false;
    }

    if (String(campaign.companyId || '') !== String(req.companyId || '')) {
        emitAuthAuditLog({
            event: 'campaign_access',
            allowed: false,
            reason: 'cross_tenant_access_denied',
            req,
            extra: {
                resourceCompanyId: String(campaign.companyId || '')
            }
        });
        res.status(404).json({
            success: false,
            message: 'Campaign not found'
        });
        return false;
    }

    const normalizedRole = getNormalizedRequestRole(req);
    const ownerId = campaign.createdBy?._id ? campaign.createdBy._id : campaign.createdBy;
    const allowed = canAccessOwnedResource({
        role: normalizedRole,
        ownerId,
        userId: req.user?.id
    });

    if (!allowed) {
        emitAuthAuditLog({
            event: 'campaign_access',
            allowed: false,
            reason: 'ownership_access_denied',
            req,
            extra: {
                campaignId: String(campaign._id || ''),
                ownerId: String(ownerId || '')
            }
        });
        res.status(403).json({
            success: false,
            message: actionMessage
        });
        return false;
    }

    return true;
};

const normalizeLifecycleState = ({ requestedStatus, existingCampaign } = {}) => {
    const nextStatus = String(requestedStatus || '').toLowerCase();
    if (nextStatus === 'active') {
        return {
            status: 'active',
            lifecycleStatus: 'running',
            paymentStatus: existingCampaign?.paymentStatus || 'verified',
            reviewStatus: 'approved',
            deliveryStatus: 'active'
        };
    }

    if (nextStatus === 'paused') {
        return {
            status: 'paused',
            lifecycleStatus: 'paused',
            paymentStatus: existingCampaign?.paymentStatus || 'verified',
            reviewStatus: existingCampaign?.reviewStatus || 'approved',
            deliveryStatus: 'paused'
        };
    }

    if (!nextStatus || nextStatus === 'draft') {
        return {
            status: 'draft',
            lifecycleStatus:
                existingCampaign?.lifecycleStatus === 'pending_payment' ||
                existingCampaign?.lifecycleStatus === 'payment_verified' ||
                existingCampaign?.lifecycleStatus === 'pending_review' ||
                existingCampaign?.lifecycleStatus === 'approved'
                ? 'draft'
                    : (existingCampaign?.lifecycleStatus || 'draft'),
            paymentStatus: existingCampaign?.paymentStatus || 'verified',
            reviewStatus: existingCampaign?.reviewStatus || 'approved',
            deliveryStatus: existingCampaign?.deliveryStatus || 'not_published'
        };
    }

    return {
        status: nextStatus,
        lifecycleStatus: 'approved',
        paymentStatus: 'verified',
        reviewStatus: 'approved',
        deliveryStatus: 'not_published'
    };
};

const continueCampaignMetaCreation = async ({
    campaignId,
    userId,
    accessToken,
    adAccountId,
    configuredPageId,
    normalizedPayload,
  desiredStatus = 'active',
    imageFile,
    videoFile,
    companyContext
}) => {
    try {
        // Store uploaded media after the local campaign record has been returned to the UI.
        if (videoFile?.buffer) {
            normalizedPayload.videoUrl = await uploadCampaignCreative(videoFile, {
                companyContext,
                resourceType: 'video'
            });
            normalizedPayload.imageUrl = '';
        } else if (imageFile?.buffer) {
            normalizedPayload.imageUrl = await uploadCampaignCreative(imageFile, {
                companyContext,
                resourceType: 'image'
            });
            normalizedPayload.videoUrl = '';
        }

        if (imageFile?.buffer || videoFile?.buffer) {
            await Campaign.findByIdAndUpdate(campaignId, {
                $set: {
                    imageUrl: normalizedPayload.imageUrl,
                    videoUrl: normalizedPayload.videoUrl,
                    updatedBy: userId
                }
            });
        }

        const metaResult = await metaAdsService.createMetaAdStackFromCrud({
            localCampaignId: campaignId,
            flowName: 'legacy_campaign_creation',
            userId,
            accessToken,
            adAccountId,
            configuredPageId,
            campaignName: normalizedPayload.name,
            objective: normalizedPayload.objective,
            conversionLocation: normalizedPayload.conversionLocation,
            leadGenFormId: normalizedPayload.leadGenFormId,
            dailyBudget: normalizedPayload.dailyBudget,
            lifetimeBudget: normalizedPayload.lifetimeBudget,
            startDate: normalizedPayload.startDate,
            endDate: normalizedPayload.endDate,
            platform: normalizedPayload.platform,
            targeting: normalizedPayload.targeting,
            ageMin: normalizedPayload.ageMin,
            ageMax: normalizedPayload.ageMax,
            gender: normalizedPayload.gender,
            interests: normalizedPayload.interests,
            behaviors: normalizedPayload.behaviors,
            placement: {
                publisherPlatforms: normalizedPayload.publisherPlatforms,
                facebookPositions: normalizedPayload.facebookPositions,
                instagramPositions: normalizedPayload.instagramPositions
            },
            targetingLocations: normalizedPayload.targetingLocations,
            onTargetingResolved: async (targetingSnapshot) => {
                const selectedTargeting = normalizedPayload.targetingSnapshot;
                const saved = await Campaign.findByIdAndUpdate(campaignId, {
                    $set: {
                        targetingSnapshot: {
                            ...targetingSnapshot,
                            profileId: String(normalizedPayload.audience?.profileId || ''),
                            profileName: String(normalizedPayload.audience?.profileName || ''),
                            mode: String(normalizedPayload.audience?.mode || 'custom'),
                            selectedLocations: selectedTargeting.locations,
                            selectedInterests: selectedTargeting.interests,
                            selectedBehaviors: selectedTargeting.behaviors
                        }
                    }
                });
                if (!saved) throw new Error('Local campaign no longer exists; targeting could not be saved.');
            },
            primaryText: normalizedPayload.primaryText,
            headline: normalizedPayload.headline,
            description: normalizedPayload.description,
            destinationUrl: normalizedPayload.destinationUrl,
            callToAction: normalizedPayload.callToAction,
            optimizationGoal: normalizedPayload.optimizationGoal,
            bidStrategy: normalizedPayload.bidStrategy,
            mediaType: normalizedPayload.mediaType,
            imageUrl: normalizedPayload.imageUrl,
            imageFileBuffer: imageFile?.buffer,
            imageFileName: imageFile?.originalname,
            videoUrl: normalizedPayload.videoUrl,
            videoFileBuffer: videoFile?.buffer,
            videoFileName: videoFile?.originalname,
            status: desiredStatus,
            onAdCreationPending: async (partialData) => {
                const saved = await Campaign.findByIdAndUpdate(campaignId, { $set: {
                    metaCampaignId: partialData.metaCampaignId,
                    metaAdSetId: partialData.metaAdSetId,
                    metaCreativeId: partialData.metaCreativeId,
                    adAccountId: partialData.adAccountId,
                    metaResponse: { reconciliationRequired: true, partialData }
                } });
                if (!saved) throw new Error('Local campaign no longer exists; ad creation was stopped.');
            },
            onCampaignCreated: async (metaCampaignId) => {
                await Campaign.findByIdAndUpdate(campaignId, { $set: { metaCampaignId } });
            }
        });

        let deliverySnapshot = null;
        try {
            deliverySnapshot = await metaAdsService.fetchMetaDeliverySnapshot({
                userId,
                campaignId: String(metaResult?.campaignId || '').trim()
            });
        } catch (statusError) {
            console.warn('[campaign-meta-status] post-creation refresh failed', statusError?.message || statusError);
        }

        const campaignMetaStatus = String(
            deliverySnapshot?.campaign?.effective_status ||
            deliverySnapshot?.campaign?.status ||
            metaResult?.campaignStatus ||
            ''
        ).trim().toUpperCase();
        const mapMetaStatusToLocalStatus = (status) => {
            if (status === 'ACTIVE') return 'active';
            if (['PAUSED', 'CAMPAIGN_PAUSED', 'ADSET_PAUSED', 'AD_PAUSED'].includes(status)) return 'paused';
            if (['ARCHIVED', 'DELETED', 'COMPLETED', 'DISAPPROVED'].includes(status)) return 'ended';
            return 'draft';
        };
        const nextLocalStatus = mapMetaStatusToLocalStatus(campaignMetaStatus);
        const nextLifecycleStatus =
            nextLocalStatus === 'active'
                ? 'running'
                : nextLocalStatus === 'paused'
                    ? 'paused'
                    : 'pending_review';

        await Campaign.findByIdAndUpdate(
            campaignId,
            {
                $set: {
                    metaCampaignId: String(metaResult?.campaignId || '').trim(),
                    metaAdSetId: String(metaResult?.adSetId || '').trim(),
                    metaCreativeId: String(metaResult?.creativeId || '').trim(),
                    metaAdId: String(metaResult?.adId || '').trim(),
                    ...(campaignMetaStatus ? { metaStatus: campaignMetaStatus } : {}),
                    ...(String(deliverySnapshot?.adSets?.[0]?.effective_status || deliverySnapshot?.adSets?.[0]?.status || metaResult?.adSetStatus || '').trim().toUpperCase()
                        ? { metaAdSetStatus: String(deliverySnapshot?.adSets?.[0]?.effective_status || deliverySnapshot?.adSets?.[0]?.status || metaResult?.adSetStatus).trim().toUpperCase() }
                        : {}),
                    ...(String(deliverySnapshot?.ads?.[0]?.effective_status || deliverySnapshot?.ads?.[0]?.status || metaResult?.adStatus || '').trim().toUpperCase()
                        ? { metaAdStatus: String(deliverySnapshot?.ads?.[0]?.effective_status || deliverySnapshot?.ads?.[0]?.status || metaResult?.adStatus).trim().toUpperCase() }
                        : {}),
                    adAccountId: String(metaResult?.adAccountId || adAccountId || '').trim(),
                    status: nextLocalStatus,
                    lifecycleStatus: nextLifecycleStatus,
                    reviewStatus: 'pending_review',
                    deliveryStatus: nextLocalStatus === 'active'
                        ? 'active'
                        : nextLocalStatus === 'paused'
                            ? 'paused'
                            : 'not_published',
                    ...(deliverySnapshot ? { metaDeliverySnapshot: deliverySnapshot } : {}),
                    ...(deliverySnapshot ? {
                        metaDeliveryStatusSyncedAt: new Date(),
                        metaDeliveryStatusAttemptedAt: new Date(),
                        metaDeliveryStatusStale: Array.isArray(deliverySnapshot.partialErrors) && deliverySnapshot.partialErrors.length > 0,
                        metaDeliveryStatusError: Array.isArray(deliverySnapshot.partialErrors) && deliverySnapshot.partialErrors.length > 0 ? 'partial_sync' : ''
                    } : {}),
                    metaResponse: metaResult,
                    updatedBy: userId
                }
            },
            { new: true }
        );
    } catch (metaError) {
        const reviewNotes = buildMetaCreateErrorMessage(metaError);
        console.error('Background Meta campaign creation failed:', {
            campaignId,
            message: reviewNotes,
            error: metaError?.message || metaError
        });
        console.error('[Meta publishing stage]', JSON.stringify({
            campaignId: String(campaignId || ''),
            userId: String(userId || ''),
            flowName: 'legacy_campaign_creation',
            stage: normalizeMetaStage(metaError.stage),
            outcome: 'failure',
            adAccountId: String(metaError.partialData?.adAccountId || adAccountId || ''),
            error: normalizeMetaApiError(metaError)
        }));

        await Campaign.findByIdAndUpdate(
            campaignId,
            {
                $set: {
                    ...(metaError.partialData?.metaCampaignId ? { metaCampaignId: metaError.partialData.metaCampaignId } : {}),
                    ...(metaError.partialData?.metaAdSetId ? { metaAdSetId: metaError.partialData.metaAdSetId } : {}),
                    ...(metaError.partialData?.metaCreativeId ? { metaCreativeId: metaError.partialData.metaCreativeId } : {}),
                    status: 'draft',
                    lifecycleStatus: 'rejected',
                    reviewStatus: 'rejected',
                    deliveryStatus: 'rejected',
                    reviewNotes,
                    metaResponse: {
                        reconciliationRequired: Boolean(metaError.reconciliationRequired),
                        partialData: metaError.partialData || null,
                        stage: normalizeMetaStage(metaError.stage),
                        message: metaError?.message || 'Meta campaign creation failed',
                        details: metaError?.details || null,
                        metaError: normalizeMetaApiError(metaError)
                    }
                }
            },
            { new: true }
        );
    }
};

const getUploadedCreativeFiles = (req = {}) => {
    const imageFromFields = Array.isArray(req.files?.creativeImage) ? req.files.creativeImage[0] : null;
    const videoFromFields = Array.isArray(req.files?.creativeVideo) ? req.files.creativeVideo[0] : null;
    const legacySingleFile = req.file || null;
    const legacyMimeType = String(legacySingleFile?.mimetype || '').toLowerCase();
    const legacyIsVideo = legacyMimeType.startsWith('video/');

    return {
        imageFile: imageFromFields || (legacySingleFile && !legacyIsVideo ? legacySingleFile : null),
        videoFile: videoFromFields || (legacySingleFile && legacyIsVideo ? legacySingleFile : null)
    };
};

const parseDraftPayload = (req) => {
    if (typeof req.body?.payload !== 'string') return req.body || {};
    try {
        return JSON.parse(req.body.payload || '{}');
    } catch (_error) {
        const error = new Error('Invalid campaign draft payload.');
        error.status = 400;
        throw error;
    }
};

// The wizard saves a local Campaign at each step. Meta is only called by
// publishCampaign, so an incomplete wizard can never create remote objects.
exports.createCampaignDraft = async (req, res) => {
    try {
        const payload = parseDraftPayload(req);
        const adAccountId = await resolveDraftAdAccount({
            userId: req.user.id,
            requestedAdAccountId: payload.adAccountId
        });
        const fields = buildDraftFields(req, payload);
        if (!fields.name) return res.status(400).json({ success: false, message: 'Campaign name is required.' });

        const campaign = await Campaign.create({
            ...fields,
            companyId: req.companyId,
            createdBy: req.user.id,
            adAccountId,
            targetingSnapshot: buildCampaignTargetingSnapshot(fields)
        });
        console.info('[Meta campaign draft saved]', JSON.stringify({ campaignId: String(campaign._id), adAccountId }));
        return res.status(201).json({ success: true, draftId: String(campaign._id), data: serializeCampaignRecord(campaign) });
    } catch (error) {
        console.error('[Meta campaign draft create failed]', error);
        return res.status(error.status || 500).json({ success: false, message: error.message || 'Unable to save campaign draft.', details: error.details || null });
    }
};

exports.updateCampaignDraftStep = async (req, res) => {
    try {
        const campaign = await Campaign.findById(req.params.id);
        if (!ensureCampaignOwnership(campaign, req, res, 'Not authorized to edit this campaign draft')) return;
        const payload = parseDraftPayload(req);
        const step = String(req.params.step || '').toLowerCase();

        if (step === 'campaign') {
            const adAccountId = await resolveDraftAdAccount({ userId: req.user.id, requestedAdAccountId: payload.adAccountId || campaign.adAccountId });
            Object.assign(campaign, buildDraftFields(req, payload, campaign), { adAccountId });
        } else if (step === 'adset') {
            Object.assign(campaign, buildDraftFields(req, payload, campaign));
            campaign.targetingSnapshot = buildCampaignTargetingSnapshot(campaign);
        } else if (step === 'ad') {
            const { imageFile, videoFile } = getUploadedCreativeFiles(req);
            const file = imageFile || videoFile;
            Object.assign(campaign, buildDraftFields(req, payload, campaign));
            if (file?.buffer) {
                const isVideo = String(file.mimetype || '').toLowerCase().startsWith('video/');
                const uploadedUrl = await uploadCampaignCreative(file, {
                    companyContext: resolveCompanyStorageContext(req),
                    resourceType: isVideo ? 'video' : 'image'
                });
                campaign.mediaType = isVideo ? 'video' : 'image';
                campaign.imageUrl = isVideo ? '' : uploadedUrl;
                campaign.videoUrl = isVideo ? uploadedUrl : '';
            } else if (payload.mediaUrl) {
                campaign.mediaType = 'image';
                campaign.imageUrl = String(payload.mediaUrl).trim();
                campaign.videoUrl = '';
            }
            campaign.targetingSnapshot = buildCampaignTargetingSnapshot(campaign);
        } else {
            return res.status(400).json({ success: false, message: 'Unsupported campaign draft step.' });
        }

        await campaign.save();
        console.info('[Meta campaign draft step saved]', JSON.stringify({ campaignId: String(campaign._id), step, adAccountId: campaign.adAccountId }));
        return res.json({ success: true, draftId: String(campaign._id), data: serializeCampaignRecord(campaign) });
    } catch (error) {
        console.error('[Meta campaign draft step failed]', error);
        return res.status(error.status || 500).json({ success: false, message: error.message || 'Unable to save campaign draft step.', details: error.details || null });
    }
};

// @desc    Get all campaigns
// @route   GET /api/campaigns
// @access  Private
exports.getCampaigns = async (req, res) => {
    try {
        const normalizedRole = getNormalizedRequestRole(req);
        const isSuperAdmin = normalizedRole === 'superadmin';

        // Build query
        const scopedBaseFilter = buildCampaignScopedFilter(req);
        const visibleBaseFilter = {
            ...scopedBaseFilter,
            status: { $ne: 'archived' }
        };
        const query = Campaign.find(visibleBaseFilter);
        
        // Apply filters, sorting, pagination
        const features = new APIFeatures(query, req.query)
            .filter()
            .sort()
            .limitFields()
            .paginate()
            .search(['name', 'objective']);

        // Execute query
        const campaigns = await features.query;

        const localCampaigns = campaigns.map((campaign) => serializeCampaignRecord(campaign));

        // Get total count for pagination
        const combinedFilter = {
            ...visibleBaseFilter,
            ...(features.filterConditions || {})
        };
        const totalCount = await Campaign.countDocuments(combinedFilter);
        let remoteCampaigns = [];
        try {
            remoteCampaigns = await metaAdsService.fetchRemoteCampaigns({
                userId: req.user.id,
                filters: req.query
            });
        } catch (remoteError) {
            console.warn('Unable to fetch remote Meta campaigns:', remoteError.message || remoteError);
        }

        // Include every local link, not just this page. Read after the Meta request
        // so campaigns linked while publishing are also excluded from remote rows.
        const linkedCampaigns = await Campaign.find(scopedBaseFilter).select('metaCampaignId').lean();
        const remoteByMetaCampaignId = new Map(
            remoteCampaigns
                .map((campaign) => [String(campaign.metaCampaignId || '').trim(), campaign])
                .filter(([metaCampaignId]) => Boolean(metaCampaignId))
        );
        const enrichedLocalCampaigns = localCampaigns.map((campaign) => {
            const remote = remoteByMetaCampaignId.get(String(campaign.metaCampaignId || '').trim());
            if (!remote || remote.insightsLoaded !== true) return campaign;

            const analytics = {
                ...(campaign.analytics || {}),
                spent: Number(remote.spent || 0),
                impressions: Number(remote.impressions || 0),
                clicks: Number(remote.clicks || 0),
                ctr: Number(remote.ctr || 0),
                cpc: Number(remote.cpc || 0),
                revenue: Number(remote.revenue || 0)
            };
            return { ...campaign, ...analytics, analytics };
        });
        const existingMetaCampaignIds = new Set(
            [
                ...enrichedLocalCampaigns,
                ...linkedCampaigns
            ]
                .map((campaign) => String(campaign.metaCampaignId || '').trim())
                .filter(Boolean)
        );
        const remoteOnlyCampaigns = remoteCampaigns.filter(
            (campaign) => !existingMetaCampaignIds.has(String(campaign.metaCampaignId || '').trim())
        );
        const mergedCampaigns = [...enrichedLocalCampaigns, ...remoteOnlyCampaigns];
        const mergedStats = buildCampaignStats(mergedCampaigns);
        const avgCtrSource = mergedStats.avgCtrSource.filter((value) => Number.isFinite(value));
        const avgCpcSource = mergedStats.avgCpcSource.filter((value) => Number.isFinite(value));

        console.info('[AdsManagerAnalytics]', JSON.stringify({
            userId: String(req.user?.id || req.user?._id || ''),
            requestedAt: new Date().toISOString(),
            filters: {
                platform: req.query.platform || 'all',
                status: req.query.status || 'all',
                dateRange: req.query.dateRange || 'all'
            },
            count: mergedCampaigns.length,
            totals: {
                spend: mergedStats.totalSpent,
                impressions: mergedStats.totalImpressions,
                revenue: mergedStats.totalRevenue
            },
            campaigns: mergedCampaigns.slice(0, 100).map((campaign) => ({
                id: String(campaign?._id || campaign?.id || ''),
                name: String(campaign?.name || ''),
                status: String(campaign?.lifecycleStatus || campaign?.status || ''),
                metaCampaignId: String(campaign?.metaCampaignId || ''),
                spend: Number(campaign?.spent || campaign?.analytics?.spent || 0),
                impressions: Number(campaign?.impressions || campaign?.analytics?.impressions || 0),
                revenue: Number(campaign?.revenue || campaign?.analytics?.revenue || 0)
            }))
        }));

        res.status(200).json({
            success: true,
            count: mergedCampaigns.length,
            total: totalCount + remoteOnlyCampaigns.length,
            pagination: {
                page: parseInt(req.query.page) || 1,
                limit: parseInt(req.query.limit) || 10,
                total: totalCount + remoteOnlyCampaigns.length,
                pages: Math.ceil((totalCount + remoteOnlyCampaigns.length) / (parseInt(req.query.limit) || 10))
            },
            stats: {
                totalSpent: mergedStats.totalSpent,
                totalRevenue: mergedStats.totalRevenue,
                totalImpressions: mergedStats.totalImpressions,
                totalClicks: mergedStats.totalClicks,
                avgCTR: avgCtrSource.length
                    ? avgCtrSource.reduce((sum, value) => sum + value, 0) / avgCtrSource.length
                    : 0,
                avgCPC: avgCpcSource.length
                    ? avgCpcSource.reduce((sum, value) => sum + value, 0) / avgCpcSource.length
                    : 0
            },
            data: mergedCampaigns
        });
    } catch (error) {
        console.error('Error fetching campaigns:', error);
        res.status(500).json({
            success: false,
            message: 'Error fetching campaigns',
            error: process.env.NODE_ENV === 'development' ? error.message : undefined
        });
    }
};

// @desc    Get single campaign
// @route   GET /api/campaigns/:id
// @access  Private
const classifyMetaDeliveryRefreshError = (error) => {
    const status = Number(error?.status || error?.response?.status || 0);
    if (status === 429 || error?.metaRateLimited) return 'rate_limited';
    if (error?.metaAccountAccessError) return 'account_access_error';
    if (status === 401 || status === 403) return 'authorization_error';
    if (status === 404) return 'missing_object';
    if (status >= 500) return 'provider_error';
    if (error?.response) return 'request_rejected';
    return 'connection_error';
};

const getSafeMetaRefreshDiagnostics = (error) => {
    const metaError = error?.response?.data?.error || error?.details?.metaError || error?.metaError || {};
    const status = Number(error?.status || error?.response?.status || 0);
    return {
        httpStatus: status || null,
        metaErrorCode: Number.isFinite(Number(metaError?.code)) ? Number(metaError.code) : null,
        metaErrorSubcode: Number.isFinite(Number(metaError?.error_subcode || metaError?.errorSubcode))
            ? Number(metaError.error_subcode || metaError.errorSubcode)
            : null,
        metaErrorMessage: String(metaError?.message || error?.message || '').trim() || null,
        fbtraceId: String(metaError?.fbtrace_id || metaError?.fbtraceId || '').trim() || null
    };
};

exports.refreshMetaDeliveryStatus = async (req, res) => {
    const now = new Date();
    const forceRefresh = String(req.query?.refresh || '').toLowerCase() === 'true';
    try {
        const campaign = await Campaign.findById(req.params.id);
        if (!ensureCampaignOwnership(campaign, req, res, 'Not authorized to view this campaign')) return;

        const metaCampaignId = String(campaign.metaCampaignId || '').trim();
        if (!metaCampaignId || /^[a-f\d]{24}$/i.test(metaCampaignId)) {
            return res.status(409).json({
                success: false,
                message: 'This campaign has not been published to Meta.',
                data: {
                    publicationStatus: campaign.lifecycleStatus || campaign.status,
                    snapshot: campaign.metaDeliverySnapshot || null,
                    syncedAt: campaign.metaDeliveryStatusSyncedAt || null,
                    stale: true
                }
            });
        }

        const syncedAt = campaign.metaDeliveryStatusSyncedAt
            ? new Date(campaign.metaDeliveryStatusSyncedAt)
            : null;
        const ageMs = syncedAt ? now.getTime() - syncedAt.getTime() : Infinity;
        if (!forceRefresh && !campaign.metaDeliveryStatusStale && ageMs < 60_000) {
            return res.status(200).json({
                success: true,
                cached: true,
                data: {
                    publicationStatus: campaign.lifecycleStatus || campaign.status,
                    snapshot: campaign.metaDeliverySnapshot || null,
                    syncedAt,
                    stale: false
                }
            });
        }

        const lastAttemptAt = campaign.metaDeliveryStatusAttemptedAt
            ? new Date(campaign.metaDeliveryStatusAttemptedAt)
            : null;
        if (!forceRefresh && campaign.metaDeliveryStatusStale && lastAttemptAt && now - lastAttemptAt < 30_000) {
            return res.status(502).json({
                success: false,
                message: 'Meta status refresh recently failed. Showing the last confirmed status.',
                data: {
                    publicationStatus: campaign.lifecycleStatus || campaign.status,
                    snapshot: campaign.metaDeliverySnapshot || null,
                    syncedAt,
                    stale: true,
                    errorCategory: campaign.metaDeliveryStatusError || 'provider_error'
                }
            });
        }

        try {
            const result = await metaAdsService.fetchMetaDeliverySnapshot({
                userId: req.user.id,
                campaignId: metaCampaignId,
                adAccountId: campaign.adAccountId
            });
            const previous = campaign.metaDeliverySnapshot || {};
            const previousSyncedAt = campaign.metaDeliveryStatusSyncedAt || null;
            const previousCampaignStatus = String(
                previous?.campaign?.effective_status || previous?.campaign?.status || campaign.metaStatus || ''
            ).trim().toUpperCase();
            const partialErrors = Array.isArray(result.partialErrors) ? result.partialErrors : [];
            const adSetsFailed = partialErrors.some((item) => String(item.entity || '').startsWith('adset'));
            const adsFailed = partialErrors.some((item) => String(item.entity || '').startsWith('ads'));
            const refreshedStatus = String(
                result.campaign.effective_status || result.campaign.status || ''
            ).trim().toUpperCase();
            const isDeleted = refreshedStatus === 'DELETED';
            campaign.metaDeliverySnapshot = {
                campaign: result.campaign,
                adSets: adSetsFailed ? (previous.adSets || []) : (result.adSets || []),
                ads: adsFailed ? (previous.ads || []) : (result.ads || []),
                apiVersion: result.apiVersion
            };
            campaign.metaDeliveryStatusSyncedAt = now;
            campaign.metaDeliveryStatusAttemptedAt = now;
            campaign.metaDeliveryStatusStale = partialErrors.length > 0;
            campaign.metaDeliveryStatusError = partialErrors.length ? 'partial_sync' : '';
            campaign.metaSyncState = isDeleted ? 'deleted' : (partialErrors.length ? 'unverified' : 'verified');
            campaign.metaDeletedAt = isDeleted ? (campaign.metaDeletedAt || now) : null;
            if (isDeleted && previousCampaignStatus && previousCampaignStatus !== 'DELETED') {
                campaign.metaLastKnownStatus = previousCampaignStatus;
                campaign.metaLastKnownStatusAt = previousSyncedAt || now;
            }
            campaign.metaStatus = refreshedStatus;
            if (result.adSets?.[0]) {
                campaign.metaAdSetStatus = String(result.adSets[0].effective_status || result.adSets[0].status || '').toUpperCase();
            }
            if (result.ads?.[0]) {
                campaign.metaAdStatus = String(result.ads[0].effective_status || result.ads[0].status || '').toUpperCase();
            }
            await campaign.save();

            return res.status(200).json({
                success: true,
                partial: partialErrors.length > 0,
                message: partialErrors.length ? 'Some Meta statuses could not be refreshed.' : 'Meta statuses refreshed.',
                data: {
                    publicationStatus: campaign.lifecycleStatus || campaign.status,
                    snapshot: campaign.metaDeliverySnapshot,
                    syncedAt: now,
                    stale: partialErrors.length > 0,
                    errorCategory: partialErrors.length ? 'partial_sync' : ''
                }
            });
        } catch (refreshError) {
            const category = classifyMetaDeliveryRefreshError(refreshError);
            campaign.metaDeliveryStatusAttemptedAt = now;
            campaign.metaDeliveryStatusStale = true;
            campaign.metaDeliveryStatusError = category;
            campaign.metaSyncState = 'unverified';
            try {
                await campaign.save();
            } catch (saveError) {
                console.error('[campaign-meta-status] stale marker save failed', saveError?.message || 'unknown error');
            }
            console.warn('[campaign-meta-status] refresh failed', JSON.stringify({
                campaignId: String(campaign._id),
                category,
                ...getSafeMetaRefreshDiagnostics(refreshError)
            }));
            const status = category === 'rate_limited' ? 429 :
                category === 'authorization_error' || category === 'account_access_error' ? 403 :
                    category === 'missing_object' ? 404 : 502;
            const message = category === 'account_access_error'
                ? 'The original Meta ad account is not accessible with the current Meta connection.'
                : category === 'missing_object'
                    ? 'The Meta campaign could not be found or is unavailable. Deletion was not confirmed.'
                    : 'Meta status could not be refreshed. Showing the last confirmed status.';
            return res.status(status).json({
                success: false,
                message,
                data: {
                    publicationStatus: campaign.lifecycleStatus || campaign.status,
                    snapshot: campaign.metaDeliverySnapshot || null,
                    syncedAt: campaign.metaDeliveryStatusSyncedAt || null,
                    stale: true,
                    errorCategory: category,
                    diagnostics: getSafeMetaRefreshDiagnostics(refreshError)
                }
            });
        }
    } catch (error) {
        console.error('[campaign-meta-status] request failed', error?.message || 'unknown error');
        return res.status(500).json({ success: false, message: 'Unable to load campaign Meta status.' });
    }
};

exports.getCampaign = async (req, res) => {
    try {
        const campaign = await Campaign.findById(req.params.id);

        if (!ensureCampaignOwnership(campaign, req, res, 'Not authorized to view this campaign')) return;

        res.status(200).json({
            success: true,
            data: serializeCampaignRecord(campaign)
        });
    } catch (error) {
        console.error('Error fetching campaign:', error);
        
        // Check if error is due to invalid ObjectId
        if (error.name === 'CastError') {
            return res.status(400).json({
                success: false,
                message: 'Invalid campaign ID'
            });
        }

        res.status(500).json({
            success: false,
            message: 'Error fetching campaign',
            error: process.env.NODE_ENV === 'development' ? error.message : undefined
        });
    }
};

// @desc    Create campaign
// @route   POST /api/campaigns
// @access  Private
exports.createCampaign = async (req, res) => {
    try {
        // Check for validation errors
        const errors = validationResult(req);
        if (!errors.isEmpty()) {
            return res.status(400).json({
                success: false,
                errors: errors.array()
            });
        }

        // Add user to request body
        req.body.createdBy = req.user.id;
        req.body.companyId = req.companyId;
        req.body.updatedBy = req.user.id;

        const normalizedPayload = normalizeCampaignCreatePayload(req.body);
        normalizedPayload.targetingSnapshot = buildCampaignTargetingSnapshot(normalizedPayload);
        const validationErrors = validateMetaBackedCampaignCreatePayload(normalizedPayload);
        if (validationErrors.length > 0) {
            return res.status(400).json({
                success: false,
                message: 'Campaign validation failed',
                errors: validationErrors.map((message) => ({ message }))
            });
        }

        // Validate budget
        if (normalizedPayload.dailyBudget && normalizedPayload.lifetimeBudget) {
            return res.status(400).json({
                success: false,
                message: 'Cannot set both daily and lifetime budget'
            });
        }

        const { imageFile, videoFile } = getUploadedCreativeFiles(req);
        const requestedMediaType = String(normalizedPayload.mediaType || '').toLowerCase() === 'video' ? 'video' : 'image';
        normalizedPayload.mediaType = requestedMediaType;
        if (requestedMediaType === 'video') {
            normalizedPayload.imageUrl = '';
        } else {
            normalizedPayload.videoUrl = '';
        }

        if (videoFile?.buffer && requestedMediaType !== 'video' && !imageFile?.buffer) {
            normalizedPayload.mediaType = 'video';
        } else if (imageFile?.buffer && requestedMediaType === 'video' && !videoFile?.buffer) {
            normalizedPayload.mediaType = 'image';
        }

        const requestMetaAccessToken = String(
            req.body?.metaAccessToken ||
            req.body?.accessToken ||
            req.headers['x-meta-access-token'] ||
            ''
        ).trim();

        const metaValidationErrors = [];
        if (!normalizedPayload.name) metaValidationErrors.push('campaign name is required');
        if (!normalizedPayload.objective) metaValidationErrors.push('objective is required');
        if (!normalizedPayload.startDate) metaValidationErrors.push('start date is required');
        if (!normalizedPayload.targeting) metaValidationErrors.push('targeting is required');
        if (!normalizedPayload.primaryText) metaValidationErrors.push('primary text is required');
        if (!normalizedPayload.headline) metaValidationErrors.push('headline is required');
        if (!normalizedPayload.destinationUrl) metaValidationErrors.push('destination URL is required');
        if (!normalizedPayload.callToAction) metaValidationErrors.push('call-to-action is required');
        if (!normalizedPayload.imageUrl && !normalizedPayload.videoUrl && !imageFile?.buffer && !videoFile?.buffer) {
            metaValidationErrors.push('image or video is required');
        }

        if (metaValidationErrors.length > 0) {
            return res.status(400).json({
                success: false,
                message: 'Meta campaign validation failed',
                errors: metaValidationErrors.map((message) => ({ message }))
            });
        }

        const requestedStatus = String(normalizedPayload.status || 'draft').trim().toLowerCase();
        const desiredStatus = ['active', 'paused'].includes(requestedStatus) ? requestedStatus : 'draft';
        // The local record is not published until the complete Meta stack and
        // activation have succeeded. Keep the requested state for the async
        // Meta call without exposing it as a local active campaign.
        normalizedPayload.status = 'draft';
        normalizedPayload.lifecycleStatus = 'publishing';
        normalizedPayload.reviewStatus = 'pending_review';
        normalizedPayload.deliveryStatus = 'publishing';

        // Persist the local record first so the UI can show the new campaign immediately.
        let campaign;
        try {
            campaign = await Campaign.create(normalizedPayload);
        } catch (localSaveError) {
            throw localSaveError;
        }

        void continueCampaignMetaCreation({
            campaignId: campaign._id,
            userId: req.user.id,
            accessToken: requestMetaAccessToken,
            adAccountId: String(req.body?.adAccountId || normalizedPayload.adAccountId || '').trim(),
            configuredPageId: String(req.body?.configuredPageId || req.body?.pageId || normalizedPayload.configuredPageId || '').trim(),
            normalizedPayload,
            desiredStatus,
            imageFile,
            videoFile,
            companyContext: resolveCompanyStorageContext(req)
        });

        res.status(201).json({
            success: true,
            message: 'Campaign created. Meta publishing continues in the background.',
            data: serializeCampaignRecord(campaign)
        });
    } catch (error) {
        console.error('Error creating campaign:', error);
        
        // Handle duplicate key error
        if (error.code === 11000) {
            return res.status(400).json({
                success: false,
                message: 'Duplicate field value entered'
            });
        }

        if (error.name === 'ValidationError') {
            return res.status(400).json({
                success: false,
                message: 'Campaign validation failed',
                errors: Object.values(error.errors || {}).map((item) => ({
                    field: item.path,
                    message: item.message
                }))
            });
        }

        if (Number(error.status) >= 400 && Number(error.status) < 600) {
            return res.status(Number(error.status)).json({
                success: false,
                message: error.message || 'Error creating campaign',
                details: error.details || null
            });
        }

        res.status(500).json({
            success: false,
            message: 'Error creating campaign',
            error: error.message,
            details: error.details || null,
            stack: process.env.NODE_ENV === 'development' ? error.stack : undefined
        });
    }
};

// @desc    Fetch campaigns directly from Meta Ads Manager
// @route   GET /api/campaigns/meta
// @access  Private
exports.getMetaCampaigns = async (req, res) => {
    try {
        const campaigns = await metaAdsService.fetchMetaCampaignsFromAdsManager({
            userId: req.user.id,
            adAccountId: req.query?.adAccountId || req.body?.adAccountId || ''
        });

        res.status(200).json({
            success: true,
            count: campaigns.length,
            data: campaigns
        });
    } catch (error) {
        console.error('Error fetching Meta campaigns:', error);
        res.status(error.status || 500).json({
            success: false,
            message: error.message || 'Error fetching Meta campaigns',
            details: error.details || null
        });
    }
};

// @desc    Update campaign
// @route   PUT /api/campaigns/:id
// @access  Private
exports.updateCampaign = async (req, res) => {
    try {
        // Check for validation errors
        const errors = validationResult(req);
        if (!errors.isEmpty()) {
            return res.status(400).json({
                success: false,
                errors: errors.array()
            });
        }

        const requestedId = String(req.params.id || '').trim();
        const metaId = requestedId.startsWith('meta_') ? requestedId.slice(5) : '';
        let campaign = metaId
            ? await Campaign.findOne({ ...buildCampaignScopedFilter(req), metaCampaignId: metaId })
            : await Campaign.findById(requestedId);

        if (metaId && !campaign) {
            // Only edit campaigns visible through this user's connected Meta account.
            const remoteCampaigns = await metaAdsService.fetchRemoteCampaigns({ userId: req.user.id });
            const remote = remoteCampaigns.find((item) => String(item.metaCampaignId) === metaId);
            if (!remote) {
                return res.status(404).json({ success: false, message: 'Campaign not found for this Meta connection.' });
            }
            const contractKeys = new Set(['audience', 'deliveryPolicy', 'retryPolicy', 'compliancePolicy', 'analytics']);
            const unsupported = Object.keys(req.body || {}).some((key) => {
                if (['name', 'status'].includes(key)) return false;
                return !contractKeys.has(key) || Object.keys(req.body[key] || {}).length > 0;
            });
            const { imageFile, videoFile } = getUploadedCreativeFiles(req);
            if (unsupported || imageFile || videoFile) {
                return res.status(400).json({ success: false, message: 'Published campaigns only support name/status updates in this screen.' });
            }
            const status = String(req.body.status || remote.status).toLowerCase();
            if (req.body.status && !['active', 'paused'].includes(status) && status !== remote.status) {
                return res.status(400).json({ success: false, message: 'Choose Active or Paused for a published campaign.' });
            }
            try {
                await metaAdsService.updateCampaign({
                    userId: req.user.id,
                    campaignId: metaId,
                    name: req.body.name || remote.name,
                    status: ['active', 'paused'].includes(status) ? status.toUpperCase() : undefined
                });
            } catch (metaError) {
                return sendMetaError(res, metaError, 'Meta campaign update failed');
            }
            return res.status(200).json({
                success: true,
                message: 'Campaign updated successfully',
                data: { ...remote, name: req.body.name || remote.name, status, updatedAt: new Date().toISOString() }
            });
        }

        if (!ensureCampaignOwnership(campaign, req, res, 'Not authorized to update this campaign')) return;

        // Add updated by user
        req.body.updatedBy = req.user.id;
        req.body.companyId = req.companyId;

        // Validate budget
        if (req.body.dailyBudget && req.body.lifetimeBudget) {
            return res.status(400).json({
                success: false,
                message: 'Cannot set both daily and lifetime budget'
            });
        }

        const { imageFile, videoFile } = getUploadedCreativeFiles(req);
        const nextName = req.body.name || campaign.name;
        const nextStatus = req.body.status || campaign.status;
        const isPublished = Boolean(campaign.metaCampaignId);

        if (isPublished) {
            const restrictedPublishedFields = new Set([
                'platform',
                'dailyBudget',
                'lifetimeBudget',
                'startDate',
                'endDate',
                'targeting',
                'ageMin',
                'ageMax',
                'gender',
                'interests',
                'behaviors',
                'primaryText',
                'headline',
                'description',
                'destinationUrl',
                'callToAction',
                'optimizationGoal',
                'bidStrategy',
                'imageUrl',
                'videoUrl',
                'mediaType'
            ]);
            const hasRestrictedFieldUpdate = Object.keys(req.body || {}).some((key) =>
                restrictedPublishedFields.has(key)
            );
            const hasCreativeUpdate = Boolean(imageFile?.buffer || videoFile?.buffer);

            if (hasRestrictedFieldUpdate || hasCreativeUpdate) {
                return res.status(400).json({
                    success: false,
                    message:
                        'Published campaigns only support name/status updates in this screen. Duplicate the campaign to change targeting, budget, or creative.',
                    details: {
                        allowedFields: ['name', 'status']
                    }
                });
            }
        }

        if (!isPublished) {
            const requestedMediaType = String(req.body.mediaType || campaign.mediaType || '').toLowerCase() === 'video' ? 'video' : 'image';

            if (videoFile?.buffer) {
                req.body.videoUrl = await uploadCampaignCreative(videoFile, {
                    companyContext: resolveCompanyStorageContext(req),
                    resourceType: 'video'
                });
                req.body.mediaType = 'video';
                req.body.imageUrl = '';
            } else if (imageFile?.buffer) {
                req.body.imageUrl = await uploadCampaignCreative(imageFile, {
                    companyContext: resolveCompanyStorageContext(req),
                    resourceType: 'image'
                });
                req.body.mediaType = 'image';
                req.body.videoUrl = '';
            } else {
                req.body.mediaType = requestedMediaType;
                if (requestedMediaType === 'video') req.body.imageUrl = '';
                if (requestedMediaType === 'image') req.body.videoUrl = '';
            }
        }

        if (isPublished) {
            try {
                const metaUpdate = await metaAdsService.updateCampaign({
                    userId: req.user.id,
                    campaignId: campaign.metaCampaignId,
                    name: nextName,
                    status: ['active', 'paused'].includes(String(nextStatus || '').toLowerCase())
                        ? String(nextStatus).toUpperCase()
                        : undefined
                });
                req.body.metaResponse = metaUpdate;
            } catch (metaError) {
                return sendMetaError(res, metaError, 'Meta campaign update failed');
            }
        }

        if (!isPublished) {
            Object.assign(req.body, normalizeLifecycleState({ requestedStatus: nextStatus, existingCampaign: campaign }));
        }

        // Update campaign
        campaign = await Campaign.findByIdAndUpdate(
            campaign._id,
            req.body,
            {
                new: true,
                runValidators: true
            }
        );

        res.status(200).json({
            success: true,
            message: 'Campaign updated successfully',
            data: serializeCampaignRecord(campaign)
        });
    } catch (error) {
        console.error('Error updating campaign:', error);
        
        // Check if error is due to invalid ObjectId
        if (error.name === 'CastError') {
            return res.status(400).json({
                success: false,
                message: 'Invalid campaign ID'
            });
        }

        res.status(500).json({
            success: false,
            message: 'Error updating campaign',
            error: process.env.NODE_ENV === 'development' ? error.message : undefined
        });
    }
};

// @desc    Delete campaign
// @route   DELETE /api/campaigns/:id
// @access  Private
exports.deleteCampaign = async (req, res) => {
    try {
        const requestStartedAt = Date.now();
        const requestId = `${requestStartedAt}-${Math.random().toString(36).slice(2, 8)}`;
        const mark = (phase, extra = {}) => {
            console.info('[campaign-delete]', {
                requestId,
                phase,
                elapsedMs: Date.now() - requestStartedAt,
                campaignId: String(req.params.id || ''),
                ...extra
            });
        };

        mark('start');
        const requestedId = String(req.params.id || '').trim();
        const requestedMetaCampaignId = String(
            req.body?.metaCampaignId ||
            (requestedId.startsWith('meta_') ? requestedId.replace(/^meta_/, '') : '')
        ).trim();
        let campaign = null;

        if (!requestedId.startsWith('meta_')) {
            mark('lookup_start');
            campaign = await Campaign.findById(req.params.id);
            mark('lookup_done', { found: Boolean(campaign) });
        }

        if (!campaign && requestedMetaCampaignId) {
            mark('lookup_meta_start', { metaCampaignId: requestedMetaCampaignId });
            campaign = await Campaign.findOne({ metaCampaignId: requestedMetaCampaignId });
            mark('lookup_meta_done', { found: Boolean(campaign) });
        }

        if (!campaign && req.body?.metaCampaignId) {
            try {
                mark('meta_archive_start', { directMetaArchive: true });
                const metaDeletion = await metaAdsService.archiveMetaCrudAssets({
                    userId: req.user.id,
                    campaignId: req.body.metaCampaignId,
                    adSetId: req.body.metaAdSetId,
                    adId: req.body.metaAdId
                });
                mark('meta_archive_done', { directMetaArchive: true });

                res.setHeader('X-Campaign-Delete-Request-Id', requestId);
                res.setHeader('X-Campaign-Delete-Duration-Ms', String(Date.now() - requestStartedAt));
                res.setHeader('X-Campaign-Delete-Phase', 'meta-archived');
                return res.status(200).json({
                    success: true,
                    message: 'Meta campaign archived successfully',
                    meta: metaDeletion || null,
                    data: {
                        _id: requestedId,
                        id: requestedId,
                        metaCampaignId: String(req.body.metaCampaignId || requestedMetaCampaignId || '').trim(),
                        metaAdSetId: String(req.body.metaAdSetId || '').trim(),
                        metaAdId: String(req.body.metaAdId || '').trim(),
                        campaignName: String(req.body.campaignName || req.body.name || '').trim(),
                        name: String(req.body.campaignName || req.body.name || '').trim(),
                        status: 'archived',
                        lifecycleStatus: 'archived',
                        deliveryStatus: 'completed',
                        localStatus: 'archived',
                        meta: metaDeletion || null
                    }
                });
            } catch (metaError) {
                return sendMetaError(
                    res,
                    metaError,
                    'Meta campaign deletion failed.'
                );
            }
        }

        if (!campaign) {
            return res.status(404).json({
                success: false,
                message: 'Campaign not found'
            });
        }

        if (!ensureCampaignOwnership(campaign, req, res, 'Not authorized to delete this campaign')) return;

        mark('local_archive_start');
        campaign.status = 'archived';
        campaign.lifecycleStatus = 'archived';
        campaign.deliveryStatus = 'completed';
        campaign.localStatus = 'archived';
        campaign.reviewNotes = campaign.reviewNotes || 'Archived from campaign manager';
        await campaign.save();
        mark('local_archive_done', {
            event: 'local_campaign_archived',
            localCampaignId: String(campaign._id),
            userId: String(req.user.id),
            companyId: String(req.companyId || ''),
            metaCampaignId: String(campaign.metaCampaignId || ''),
            metaAction: 'none'
        });

        // Archiving a local record must not change delivery of its linked Meta assets.
        res.setHeader('X-Campaign-Delete-Request-Id', requestId);
        res.setHeader('X-Campaign-Delete-Duration-Ms', String(Date.now() - requestStartedAt));
        res.setHeader('X-Campaign-Delete-Phase', 'archived');
        res.status(200).json({
            success: true,
            message: 'Campaign archived successfully',
            meta: null,
            data: serializeCampaignRecord(campaign)
        });
        mark('response_sent');
    } catch (error) {
        console.error('Error deleting campaign:', error);
        
        // Check if error is due to invalid ObjectId
        if (error.name === 'CastError') {
            return res.status(400).json({
                success: false,
                message: 'Invalid campaign ID'
            });
        }

        res.status(500).json({
            success: false,
            message: 'Error deleting campaign',
            error: process.env.NODE_ENV === 'development' ? error.message : undefined
        });
    }
};

const setMetaCampaignDeliveryStatus = async (req, res, targetStatus) => {
    const action = targetStatus === 'PAUSED' ? 'pause' : 'resume';
    const localStatus = targetStatus.toLowerCase();
    let campaign;
    let metaConfirmed = false;

    try {
        campaign = await Campaign.findById(req.params.id);
        if (!ensureCampaignOwnership(campaign, req, res, `Not authorized to ${action} this campaign`)) return;

        if (String(campaign.status || '').toLowerCase() === localStatus) {
            return res.status(200).json({
                success: true,
                message: `Campaign is already ${localStatus}`,
                idempotent: true,
                data: campaign
            });
        }

        const metaCampaignId = String(campaign.metaCampaignId || '').trim();
        if (!metaCampaignId || /^[a-f\d]{24}$/i.test(metaCampaignId)) {
            return res.status(409).json({
                success: false,
                message: 'Publish the campaign to Meta before changing its delivery status.'
            });
        }

        let metaUpdate;
        try {
            // This updates only the Meta campaign; child ad sets and ads retain their statuses.
            metaUpdate = await metaAdsService.updateCampaign({
                userId: req.user.id,
                campaignId: metaCampaignId,
                status: targetStatus
            });
        } catch (metaError) {
            return sendMetaError(res, metaError, `Meta campaign ${action} failed`);
        }

        if (metaUpdate?.apiMode !== 'live' || metaUpdate?.skipped) {
            return res.status(503).json({
                success: false,
                message: 'Meta did not confirm the campaign status change. Local status was not changed.'
            });
        }
        metaConfirmed = true;

        campaign.status = localStatus;
        campaign.lifecycleStatus = targetStatus === 'PAUSED' ? 'paused' : 'running';
        campaign.deliveryStatus = localStatus;
        campaign.metaStatus = targetStatus;
        campaign.metaResponse = metaUpdate;
        await campaign.save();

        return res.status(200).json({
            success: true,
            message: `Campaign ${localStatus} successfully`,
            data: campaign
        });
    } catch (error) {
        console.error(`Error ${action}ing campaign:`, error?.message || 'Unknown error');
        if (metaConfirmed) {
            return res.status(500).json({
                success: false,
                message: `Meta confirmed the campaign is ${localStatus}, but the local campaign record could not be updated. Retry to synchronize local status.`,
                partialSuccess: true,
                metaStatusConfirmed: targetStatus,
                localStatusUpdated: false,
                reconciliationRequired: true
            });
        }
        return res.status(500).json({
            success: false,
            message: `Could not ${action} campaign`
        });
    }
};

// @desc    Pause only the Meta campaign and then persist its confirmed local state.
// @route   PUT /api/campaigns/:id/pause
// @access  Private
exports.pauseCampaign = (req, res) => setMetaCampaignDeliveryStatus(req, res, 'PAUSED');

// @desc    Resume only the Meta campaign and then persist its confirmed local state.
// @route   PUT /api/campaigns/:id/resume
// @access  Private
exports.resumeCampaign = (req, res) => setMetaCampaignDeliveryStatus(req, res, 'ACTIVE');

// @desc    Duplicate campaign
// @route   POST /api/campaigns/:id/duplicate
// @access  Private
exports.duplicateCampaign = async (req, res) => {
    try {
        const campaign = await Campaign.findById(req.params.id);

        if (!campaign) {
            return res.status(404).json({
                success: false,
                message: 'Campaign not found'
            });
        }

        if (!ensureCampaignOwnership(campaign, req, res, 'Not authorized to duplicate this campaign')) return;

        // Create duplicate campaign
        const duplicateData = campaign.toObject();
        
        // Remove fields that should be unique or not copied
        delete duplicateData._id;
        delete duplicateData.metaCampaignId;
        delete duplicateData.createdAt;
        delete duplicateData.updatedAt;
        delete duplicateData.metaResponse;
        delete duplicateData.__v;
        
        // Modify name to indicate it's a copy
        duplicateData.name = `${duplicateData.name} (Copy)`;
        duplicateData.status = 'draft';
        duplicateData.createdBy = req.user.id;
        duplicateData.companyId = req.companyId;
        
        // Reset performance metrics
        duplicateData.spent = 0;
        duplicateData.impressions = 0;
        duplicateData.clicks = 0;
        duplicateData.ctr = 0;
        duplicateData.cpc = 0;
        duplicateData.revenue = 0;

        if (String(req.body?.name || '').trim()) {
            duplicateData.name = String(req.body.name).trim();
        }

        duplicateData.lifecycleStatus = 'draft';
        duplicateData.paymentStatus = 'verified';
        duplicateData.reviewStatus = 'approved';
        duplicateData.deliveryStatus = 'not_published';
        duplicateData.reviewNotes = '';
        duplicateData.paymentVerifiedAt = null;
        duplicateData.submittedForReviewAt = null;
        duplicateData.reviewedAt = null;
        duplicateData.publishedAt = null;

        const newCampaign = await Campaign.create(duplicateData);

        res.status(201).json({
            success: true,
            message: 'Campaign duplicated successfully',
            data: serializeCampaignRecord(newCampaign)
        });
    } catch (error) {
        console.error('Error duplicating campaign:', error);
        res.status(500).json({
            success: false,
            message: 'Error duplicating campaign',
            error: process.env.NODE_ENV === 'development' ? error.message : undefined
        });
    }
};

exports.verifyCampaignPayment = async (req, res) => {
    try {
        const campaign = await Campaign.findById(req.params.id);
        if (!ensureCampaignOwnership(campaign, req, res, 'Not authorized to verify payment for this campaign')) return;

        campaign.paymentStatus = 'verified';
        campaign.paymentVerifiedAt = new Date();
        if (campaign.lifecycleStatus === 'pending_payment' || campaign.lifecycleStatus === 'draft') {
            campaign.lifecycleStatus = 'pending_review';
        }
        await campaign.save();

        res.status(200).json({
            success: true,
            message: 'Campaign billing state marked as ready.',
            data: campaign
        });
    } catch (error) {
        res.status(500).json({
            success: false,
            message: 'Error verifying campaign payment',
            error: process.env.NODE_ENV === 'development' ? error.message : undefined
        });
    }
};

exports.submitCampaignForReview = async (req, res) => {
    try {
        const campaign = await Campaign.findById(req.params.id);
        if (!ensureCampaignOwnership(campaign, req, res, 'Not authorized to submit this campaign for review')) return;

        campaign.reviewStatus = 'pending_review';
        campaign.lifecycleStatus = 'pending_review';
        campaign.paymentStatus = 'verified';
        campaign.submittedForReviewAt = new Date();
        campaign.reviewNotes = String(req.body?.reviewNotes || campaign.reviewNotes || '').trim();
        await campaign.save();

        res.status(200).json({
            success: true,
            message: 'Campaign submitted for review.',
            data: campaign
        });
    } catch (error) {
        res.status(500).json({
            success: false,
            message: 'Error submitting campaign for review',
            error: process.env.NODE_ENV === 'development' ? error.message : undefined
        });
    }
};

exports.approveCampaignReview = async (req, res) => {
    try {
        const campaign = await Campaign.findById(req.params.id);
        if (!ensureCampaignOwnership(campaign, req, res, 'Not authorized to approve this campaign')) return;

        if (campaign.reviewStatus !== 'pending_review') {
            return res.status(400).json({
                success: false,
                message: 'Only campaigns pending review can be approved.'
            });
        }

        campaign.reviewStatus = 'approved';
        campaign.lifecycleStatus = 'approved';
        campaign.reviewedAt = new Date();
        campaign.reviewNotes = String(req.body?.reviewNotes || campaign.reviewNotes || '').trim();
        await campaign.save();

        res.status(200).json({
            success: true,
            message: 'Campaign approved successfully.',
            data: campaign
        });
    } catch (error) {
        res.status(500).json({
            success: false,
            message: 'Error approving campaign review',
            error: process.env.NODE_ENV === 'development' ? error.message : undefined
        });
    }
};

exports.rejectCampaignReview = async (req, res) => {
    try {
        const campaign = await Campaign.findById(req.params.id);
        if (!ensureCampaignOwnership(campaign, req, res, 'Not authorized to reject this campaign')) return;

        campaign.reviewStatus = 'rejected';
        campaign.lifecycleStatus = 'rejected';
        campaign.deliveryStatus = 'rejected';
        campaign.reviewedAt = new Date();
        campaign.reviewNotes = String(req.body?.reviewNotes || campaign.reviewNotes || '').trim();
        await campaign.save();

        res.status(200).json({
            success: true,
            message: 'Campaign review rejected.',
            data: campaign
        });
    } catch (error) {
        res.status(500).json({
            success: false,
            message: 'Error rejecting campaign review',
            error: process.env.NODE_ENV === 'development' ? error.message : undefined
        });
    }
};

exports.publishCampaign = async (req, res) => {
    try {
        const campaign = await Campaign.findById(req.params.id);
        if (!ensureCampaignOwnership(campaign, req, res, 'Not authorized to publish this campaign')) return;
        if (campaign.lifecycleStatus === 'publishing') {
            return res.status(409).json({ success: false, message: 'Campaign publishing is already in progress. Reconcile its outcome before retrying.' });
        }

        const requestMetaAccessToken = String(
            req.body?.metaAccessToken ||
            req.headers['x-meta-access-token'] ||
            ''
        ).trim();

        const metaSetup = await metaAdsService.getSetupBundle({ userId: req.user.id });
        const selectedAdAccountId = normalizeDraftAdAccountId(metaSetup?.selectedAdAccountId || metaSetup?.adAccountId);
        const savedAdAccountId = normalizeDraftAdAccountId(campaign.adAccountId);
        if (!savedAdAccountId && selectedAdAccountId) {
            campaign.adAccountId = selectedAdAccountId;
            await campaign.save();
        }
        console.info('[Meta campaign publish account]', JSON.stringify({
            campaignId: String(campaign._id),
            adAccountId: savedAdAccountId || selectedAdAccountId,
            selectedAdAccountId,
            source: savedAdAccountId ? 'campaign' : 'current-selection'
        }));
        if (!metaSetup?.pageId || !metaSetup?.pageAccessReady) {
            campaign.lifecycleStatus = 'draft';
            campaign.deliveryStatus = 'not_published';
            await campaign.save();

            return res.status(400).json({
                success: false,
                message: metaSetup?.setupError
                    ? `Meta page setup incomplete. ${metaSetup.setupError}`
                    : 'Meta page setup incomplete. Reconnect Meta and select a Facebook page before publishing.',
                details: {
                    setup: {
                        pageId: metaSetup?.pageId || '',
                        pageName: metaSetup?.selectedPageName || '',
                        adAccountId: metaSetup?.adAccountId || '',
                        authSource: metaSetup?.authSource || metaSetup?.mode || '',
                        pagesAvailable: Array.isArray(metaSetup?.pages) ? metaSetup.pages.length : 0,
                        pageAccessReady: Boolean(metaSetup?.pageAccessReady),
                        setupError: metaSetup?.setupError || ''
                    }
                },
                metaStage: 'Meta setup'
            });
        }

        const claimed = await Campaign.findOneAndUpdate({
            _id: campaign._id, lifecycleStatus: { $ne: 'publishing' }
        }, { $set: { lifecycleStatus: 'publishing', deliveryStatus: 'publishing' } });
        if (!claimed) {
            return res.status(409).json({ success: false, message: 'Campaign publishing is already in progress.' });
        }
        campaign.lifecycleStatus = 'publishing';
        campaign.deliveryStatus = 'publishing';

        if (!campaign.metaAdId) {
            let metaCampaign = null;
            try {
                const partialData = campaign.metaResponse?.partialData || {
                    metaCampaignId: campaign.metaCampaignId, metaAdSetId: campaign.metaAdSetId,
                    metaCreativeId: campaign.metaCreativeId, adAccountId: campaign.adAccountId
                };
                if (campaign.metaCampaignId && (!partialData.metaAdSetId || !partialData.metaCreativeId)) {
                    throw Object.assign(new Error('The partial Meta campaign requires reconciliation before publishing.'), {
                        status: 409, stage: 'Ad creation', reconciliationRequired: true, partialData
                    });
                }
                metaCampaign = await metaAdsService.createMetaAdStackFromCrud({
                    localCampaignId: String(campaign._id),
                    flowName: 'meta_ads_manager_publish',
                    userId: req.user.id,
                    accessToken: requestMetaAccessToken,
                    adAccountId: campaign.adAccountId,
                    configuredPageId: campaign.configuredPageId || metaSetup.selectedPageId || metaSetup.pageId,
                    conversionLocation: campaign.conversionLocation,
                    leadGenFormId: campaign.leadGenFormId,
                    configuredInstagramActorId: campaign.configuredInstagramActorId,
                    adSetName: campaign.adSetName,
                    adName: campaign.adName,
                    resumePartialData: partialData,
                    onCampaignCreated: async (metaCampaignId) => {
                        campaign.metaCampaignId = metaCampaignId;
                        await Campaign.findByIdAndUpdate(campaign._id, { $set: { metaCampaignId } });
                    },
                    onAdCreationPending: async (pending) => {
                        campaign.metaCampaignId = pending.metaCampaignId;
                        campaign.metaAdSetId = pending.metaAdSetId;
                        campaign.metaCreativeId = pending.metaCreativeId;
                        campaign.metaResponse = { reconciliationRequired: true, partialData: pending };
                        await campaign.save();
                    },
                    campaignName: campaign.name,
                    objective: campaign.objective,
                    dailyBudget: campaign.dailyBudget,
                    lifetimeBudget: campaign.lifetimeBudget,
                    startDate: campaign.startDate,
                    endDate: campaign.endDate,
                    platform: campaign.platform,
                    targeting: campaign.targeting,
                    ageMin: campaign.ageMin,
                    ageMax: campaign.ageMax,
                    gender: campaign.gender,
                    interests: campaign.interests,
                    behaviors: campaign.behaviors,
                    targetingLocations: campaign.targetingLocations,
                    primaryText: campaign.primaryText,
                    headline: campaign.headline,
                    description: campaign.description,
                    destinationUrl: campaign.destinationUrl,
                    callToAction: campaign.callToAction,
                    optimizationGoal: campaign.optimizationGoal,
                    bidStrategy: campaign.bidStrategy,
                    mediaType: campaign.mediaType || (campaign.videoUrl ? 'video' : 'image'),
                    imageUrl: campaign.imageUrl,
                    videoUrl: campaign.videoUrl,
                    status: 'ACTIVE'
                });
            } catch (metaError) {
                const partial = metaError.partialData;
                if (partial) {
                    campaign.metaCampaignId = partial.metaCampaignId || campaign.metaCampaignId;
                    campaign.metaAdSetId = partial.metaAdSetId || campaign.metaAdSetId;
                    campaign.metaCreativeId = partial.metaCreativeId || campaign.metaCreativeId;
                    campaign.metaResponse = { reconciliationRequired: Boolean(metaError.reconciliationRequired), partialData: partial };
                }
                campaign.status = 'draft';
                campaign.lifecycleStatus = 'rejected';
                campaign.reviewStatus = 'rejected';
                campaign.deliveryStatus = 'rejected';
                campaign.reviewNotes = buildMetaCreateErrorMessage(metaError);
                await campaign.save();
                return res.status(metaError.status || 400).json({
                    success: false,
                    message: buildMetaCreateErrorMessage(metaError),
                    details: metaError.details || metaError.response?.data || null,
                    metaStage: metaError.stage || 'Meta publish',
                    rawError: process.env.NODE_ENV === 'development'
                        ? {
                            message: metaError.message || '',
                            stack: metaError.stack || ''
                        }
                        : undefined
                });
            }

            if (metaCampaign?.campaignId) {
                campaign.metaCampaignId = metaCampaign.campaignId;
                campaign.metaAdSetId = metaCampaign.adSetId;
                campaign.metaAdId = metaCampaign.adId;
                campaign.metaCreativeId = metaCampaign.creativeId;
                campaign.metaImageHash = metaCampaign.imageHash;
                campaign.metaVideoId = metaCampaign.videoId || '';
                campaign.metaResponse = metaCampaign;
            }
        }

        try {
            campaign.metaResponse = await metaAdsService.resumeCampaign({
                userId: req.user.id,
                campaignId: campaign.metaCampaignId,
                adSetId: campaign.metaAdSetId,
                adId: campaign.metaAdId
            });
        } catch (metaError) {
            campaign.status = 'draft';
            campaign.lifecycleStatus = 'rejected';
            campaign.reviewStatus = 'rejected';
            campaign.deliveryStatus = 'rejected';
            campaign.reviewNotes = buildMetaCreateErrorMessage(metaError);
            await campaign.save();
            return sendMetaError(res, metaError, 'Meta campaign publish failed');
        }

        campaign.status = 'active';
        campaign.lifecycleStatus = 'running';
        campaign.deliveryStatus = 'active';
        campaign.publishedAt = new Date();
        await campaign.save();

        res.status(200).json({
            success: true,
            message: 'Campaign published and running.',
            data: campaign
        });
    } catch (error) {
        res.status(500).json({
            success: false,
            message: 'Error publishing campaign',
            error: process.env.NODE_ENV === 'development' ? error.message : undefined
        });
    }
};

// @desc    Get campaign statistics
// @route   GET /api/campaigns/stats/overview
// @access  Private
exports.getCampaignStats = async (req, res) => {
    try {
        // Build filter based on user role
        const filter = buildCampaignScopedFilter(req);

        // Add date range filter if provided
        if (req.query.startDate && req.query.endDate) {
            filter.startDate = { $gte: new Date(req.query.startDate) };
            filter.endDate = { $lte: new Date(req.query.endDate) };
        }

        const stats = await Campaign.aggregate([
            { $match: filter },
            {
                $facet: {
                    overview: [
                        {
                            $group: {
                                _id: null,
                                totalCampaigns: { $sum: 1 },
                                activeCampaigns: {
                                    $sum: { $cond: [{ $eq: ['$status', 'active'] }, 1, 0] }
                                },
                                pausedCampaigns: {
                                    $sum: { $cond: [{ $eq: ['$status', 'paused'] }, 1, 0] }
                                },
                                draftCampaigns: {
                                    $sum: { $cond: [{ $eq: ['$status', 'draft'] }, 1, 0] }
                                },
                                endedCampaigns: {
                                    $sum: { $cond: [{ $eq: ['$status', 'ended'] }, 1, 0] }
                                },
                                totalSpent: { $sum: '$spent' },
                                totalRevenue: { $sum: '$revenue' },
                                totalImpressions: { $sum: '$impressions' },
                                totalClicks: { $sum: '$clicks' },
                                avgCTR: { $avg: '$ctr' },
                                avgCPC: { $avg: '$cpc' }
                            }
                        }
                    ],
                    byPlatform: [
                        {
                            $group: {
                                _id: '$platform',
                                count: { $sum: 1 },
                                spent: { $sum: '$spent' },
                                revenue: { $sum: '$revenue' }
                            }
                        }
                    ],
                    byStatus: [
                        {
                            $group: {
                                _id: '$status',
                                count: { $sum: 1 }
                            }
                        }
                    ],
                    byObjective: [
                        {
                            $group: {
                                _id: '$objective',
                                count: { $sum: 1 },
                                avgCTR: { $avg: '$ctr' },
                                avgCPC: { $avg: '$cpc' }
                            }
                        }
                    ]
                }
            }
        ]);

        res.status(200).json({
            success: true,
            data: {
                overview: stats[0].overview[0] || {
                    totalCampaigns: 0,
                    activeCampaigns: 0,
                    pausedCampaigns: 0,
                    draftCampaigns: 0,
                    endedCampaigns: 0,
                    totalSpent: 0,
                    totalRevenue: 0,
                    totalImpressions: 0,
                    totalClicks: 0,
                    avgCTR: 0,
                    avgCPC: 0
                },
                byPlatform: stats[0].byPlatform,
                byStatus: stats[0].byStatus,
                byObjective: stats[0].byObjective
            }
        });
    } catch (error) {
        console.error('Error fetching campaign stats:', error);
        res.status(500).json({
            success: false,
            message: 'Error fetching campaign statistics',
            error: process.env.NODE_ENV === 'development' ? error.message : undefined
        });
    }
};

// @desc    Bulk update campaigns
// @route   PUT /api/campaigns/bulk
// @access  Private (Admin only)
exports.bulkUpdateCampaigns = async (req, res) => {
    try {
        const { campaignIds, updateData } = req.body;

        if (!campaignIds || !Array.isArray(campaignIds) || campaignIds.length === 0) {
            return res.status(400).json({
                success: false,
                message: 'Please provide campaign IDs array'
            });
        }

        // Check authorization for each campaign
        const campaigns = await Campaign.find({
            _id: { $in: campaignIds },
            companyId: req.companyId
        });

        const normalizedRole = getNormalizedRequestRole(req);
        if (!isTenantWideRole(normalizedRole)) {
            const unauthorized = campaigns.some(
                (campaign) => String(campaign.createdBy) !== String(req.user.id)
            );
            if (unauthorized) {
                return res.status(403).json({
                    success: false,
                    message: 'Not authorized to update one or more campaigns'
                });
            }
        }

        // Add updated by user
        updateData.updatedBy = req.user.id;

        // Perform bulk update
        const result = await Campaign.updateMany(
            { _id: { $in: campaignIds } },
            updateData,
            { runValidators: true }
        );

        res.status(200).json({
            success: true,
            message: `Updated ${result.modifiedCount} campaigns successfully`,
            data: result
        });
    } catch (error) {
        console.error('Error in bulk update:', error);
        res.status(500).json({
            success: false,
            message: 'Error performing bulk update',
            error: process.env.NODE_ENV === 'development' ? error.message : undefined
        });
    }
};

// @desc    Export campaigns
// @route   GET /api/campaigns/export
// @access  Private
exports.exportCampaigns = async (req, res) => {
    try {
        // Build query
        const query = Campaign.find(buildCampaignScopedFilter(req));

        // Apply filters
        const features = new APIFeatures(query, req.query)
            .filter()
            .sort();

        const campaigns = await features.query
            .select('-__v -metaResponse')
            .lean();

        // Format data for export
        const exportData = campaigns.map(campaign => ({
            ID: campaign._id,
            Name: campaign.name,
            Platform: campaign.platform,
            Objective: campaign.objective,
            Status: campaign.status,
            'Daily Budget': campaign.dailyBudget || 'N/A',
            'Lifetime Budget': campaign.lifetimeBudget || 'N/A',
            'Start Date': campaign.startDate,
            'End Date': campaign.endDate || 'Ongoing',
            Targeting: campaign.targeting,
            Spent: campaign.spent,
            Impressions: campaign.impressions,
            Clicks: campaign.clicks,
            CTR: `${campaign.ctr}%`,
            CPC: campaign.cpc,
            Revenue: campaign.revenue,
            ROAS: campaign.roas,
            'ROI %': campaign.roi,
            Created: campaign.createdAt,
            'Created By': campaign.createdBy || 'Unknown'
        }));

        res.status(200).json({
            success: true,
            count: exportData.length,
            data: exportData
        });
    } catch (error) {
        console.error('Error exporting campaigns:', error);
        res.status(500).json({
            success: false,
            message: 'Error exporting campaigns',
            error: process.env.NODE_ENV === 'development' ? error.message : undefined
        });
    }
};

// ======== PLACEHOLDER / BASIC IMPLEMENTATIONS FOR ROUTES EXPECTED BY campaignRoutes ========

// @desc    Get campaign performance metrics
// @route   GET /api/campaigns/:id/performance
exports.getCampaignPerformance = async (req, res) => {
    try {
        const campaign = await Campaign.findById(req.params.id);
        if (!ensureCampaignOwnership(campaign, req, res, 'Not authorized to view this campaign performance')) return;

        let refreshed = null;
        if (campaign.metaCampaignId) {
            try {
                refreshed = await metaAdsService.refreshCrudCampaignAnalytics({
                    campaignId: campaign._id,
                    userId: String(campaign.createdBy || ''),
                    range: req.query.dateRange || 'last30days'
                });
            } catch (syncError) {
                console.warn('Campaign performance sync warning:', syncError.message || syncError);
            }
        }

        const effectiveCampaign = refreshed?.campaign || campaign;
        const latestInsights =
            refreshed?.insights ||
            effectiveCampaign?.metaResponse?.latestInsights ||
            null;

        const spent = Number(effectiveCampaign?.spent || latestInsights?.spend || 0);
        const clicks = Number(effectiveCampaign?.clicks || latestInsights?.clicks || 0);
        const impressions = Number(effectiveCampaign?.impressions || latestInsights?.impressions || 0);
        const ctr = Number(effectiveCampaign?.ctr || latestInsights?.ctr || 0);
        const cpc = Number(effectiveCampaign?.cpc || latestInsights?.cpc || 0);
        const leads = Number(latestInsights?.leads || 0);
        const cpl = Number(latestInsights?.cpl || 0);

        res.status(200).json({
            success: true,
            data: {
                campaignId: effectiveCampaign._id,
                name: effectiveCampaign.name,
                status: effectiveCampaign.status,
                lifecycleStatus: effectiveCampaign.lifecycleStatus,
                deliveryStatus: effectiveCampaign.deliveryStatus,
                metrics: {
                    spent,
                    clicks,
                    impressions,
                    ctr,
                    cpc,
                    leads,
                    cpl,
                    revenue: Number(effectiveCampaign?.revenue || 0),
                    roas: spent > 0 ? Number((Number(effectiveCampaign?.revenue || 0) / spent).toFixed(2)) : 0
                },
                syncedAt: effectiveCampaign?.metaResponse?.analyticsLastSyncedAt || latestInsights?.lastSyncedAt || null
            }
        });
    } catch (error) {
        console.error('Error loading campaign performance:', error);
        res.status(error.status || 500).json({
            success: false,
            message: error.message || 'Error loading campaign performance'
        });
    }
};

// @desc    Bulk delete campaigns
// @route   DELETE /api/campaigns/bulk/delete
exports.bulkDeleteCampaigns = async (req, res) => {
    try {
        const { campaignIds } = req.body;

        if (!Array.isArray(campaignIds) || campaignIds.length === 0) {
            return res.status(400).json({ success: false, message: 'campaignIds array required' });
        }

        const campaigns = await Campaign.find({
            _id: { $in: campaignIds },
            companyId: req.companyId
        });

        const normalizedRole = getNormalizedRequestRole(req);
        if (!isTenantWideRole(normalizedRole)) {
            const unauthorized = campaigns.some(
                (campaign) => String(campaign.createdBy) !== String(req.user.id)
            );
            if (unauthorized) {
                return res.status(403).json({
                    success: false,
                    message: 'Not authorized to delete one or more campaigns'
                });
            }
        }

        const archivedMetaAssets = [];
        for (const campaign of campaigns) {
            if (!campaign.metaCampaignId && !campaign.metaAdSetId && !campaign.metaAdId) {
                continue;
            }

            try {
                const archiveResult = await metaAdsService.archiveMetaCrudAssets({
                    userId: req.user.id,
                    campaignId: campaign.metaCampaignId,
                    adSetId: campaign.metaAdSetId,
                    adId: campaign.metaAdId
                });

                archivedMetaAssets.push({
                    campaignId: String(campaign._id),
                    name: campaign.name,
                    archived: archiveResult?.archived || []
                });
            } catch (metaError) {
                return sendMetaError(
                    res,
                    metaError,
                    'Meta campaign deletion failed. No local campaigns were removed.'
                );
            }
        }

        const deletionFilter = buildCampaignScopedFilter(req, { _id: { $in: campaignIds } });
        const result = await Campaign.deleteMany(deletionFilter);

        res.status(200).json({
            success: true,
            message: `Deleted ${result.deletedCount} campaigns`,
            meta: archivedMetaAssets
        });
    } catch (error) {
        console.error('Error bulk deleting campaigns:', error);
        res.status(500).json({ success: false, message: 'Error bulk deleting campaigns' });
    }
};

// @desc    Bulk update campaign status
// @route   PUT /api/campaigns/bulk/status
exports.bulkUpdateStatus = async (req, res) => {
    try {
        const { campaignIds, status } = req.body;

        if (!Array.isArray(campaignIds) || campaignIds.length === 0 || !status) {
            return res.status(400).json({ success: false, message: 'campaignIds array and status are required' });
        }

        const statusFilter = buildCampaignScopedFilter(req, { _id: { $in: campaignIds } });
        const result = await Campaign.updateMany(
            statusFilter,
            { status, updatedBy: req.user?.id }
        );

        res.status(200).json({
            success: true,
            message: `Updated status for ${result.modifiedCount} campaigns`
        });
    } catch (error) {
        console.error('Error bulk updating status:', error);
        res.status(500).json({ success: false, message: 'Error bulk updating status' });
    }
};

// @desc    Sync a single campaign with Meta Ads
// @route   POST /api/campaigns/meta/sync/:id
exports.syncWithMeta = async (req, res) => {
    try {
        const campaign = await Campaign.findById(req.params.id);
        if (!ensureCampaignOwnership(campaign, req, res, 'Not authorized to sync this campaign')) return;

        if (!campaign.metaCampaignId) {
            return res.status(400).json({
                success: false,
                message: 'Campaign is not published to Meta yet.'
            });
        }

        const syncResult = await metaAdsService.refreshCrudCampaignAnalytics({
            campaignId: campaign._id,
            userId: String(campaign.createdBy || ''),
            range: req.body?.dateRange || req.query?.dateRange || 'last30days'
        });

        return res.status(200).json({
            success: true,
            message: 'Campaign synced with Meta successfully.',
            data: {
                campaignId: String(syncResult?.campaign?._id || campaign._id),
                insights: syncResult?.insights || null,
                campaign: serializeCampaignRecord(syncResult?.campaign || campaign)
            }
        });
    } catch (error) {
        console.error('Error syncing campaign with Meta:', error);
        return res.status(error.status || 500).json({
            success: false,
            message: error.message || 'Error syncing campaign with Meta'
        });
    }
};

// @desc    Sync all campaigns with Meta Ads
// @route   POST /api/campaigns/meta/sync-all
exports.syncAllWithMeta = async (req, res) => {
    try {
        const normalizedRole = getNormalizedRequestRole(req);
        const isSuperAdmin = normalizedRole === 'superadmin';
        const syncResult = await metaAdsService.syncAllCrudCampaignAnalytics({
            userId: isSuperAdmin ? undefined : req.user.id,
            mode: 'manual'
        });

        const query = {
            metaCampaignId: { $exists: true, $ne: '' },
            status: { $in: ['active', 'paused'] }
        };
        if (!isSuperAdmin) {
            query.createdBy = req.user.id;
        }
        const campaigns = await Campaign.find(query).sort({ createdAt: -1 }).lean();

        return res.status(200).json({
            success: true,
            message: 'Meta sync completed.',
            data: {
                ...syncResult,
                campaigns: campaigns.map((campaign) => serializeCampaignRecord(campaign))
            }
        });
    } catch (error) {
        console.error('Error syncing campaigns with Meta:', error);
        return res.status(error.status || 500).json({
            success: false,
            message: error.message || 'Error syncing campaigns with Meta'
        });
    }
};

// @desc    Create campaign from template (placeholder)
// @route   POST /api/campaigns/from-template
exports.createFromTemplate = async (req, res) => {
    return res.status(200).json({
        success: true,
        message: 'Create from template not yet implemented',
        templateId: req.body.templateId
    });
};

// @desc    Save campaign as template (placeholder)
// @route   POST /api/campaigns/:id/save-as-template
exports.saveAsTemplate = async (req, res) => {
    return res.status(200).json({
        success: true,
        message: 'Save as template not yet implemented',
        campaignId: req.params.id
    });
};
