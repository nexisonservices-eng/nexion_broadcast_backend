const express = require('express');
const crypto = require('crypto');

const auth = require('../middleware/auth');
const Campaign = require('../models/campaign');
const MetaAdsTransaction = require('../models/MetaAdsTransaction');
const MetaAdsWallet = require('../models/MetaAdsWallet');
const MetaAdsConnection = require('../models/MetaAdsConnection');
const User = require('../models/User');
const Contact = require('../models/Contact');
const metaAdsService = require('../services/metaAdsService');
const { getMetaConfigForUser, getMetaConfigByUserId } = require('../services/userMetaCredentialsService');
const { getWhatsAppCredentialsForUser } = require('../services/userWhatsAppCredentialsService');
const { resolveMetaConfigFromHierarchy } = require('../services/metaAuthService');
const whatsappService = require('../services/whatsappService');
const { buildPhoneCandidates } = require('../services/whatsappOutreach/conversationResolver');
const {
  buildBroadcastAudienceValidation,
  applyMarketingTemplateSent,
  toCleanString
} = require('../services/whatsappOutreach/policy');
const { requireJwtSecret } = require('../utils/securityConfig');
const {
  DEFAULT_PHONE_KEYS,
  DEFAULT_NAME_KEYS,
  DEFAULT_EMAIL_KEYS,
  DEFAULT_CONSENT_KEYS,
  DEFAULT_APPROVED_VALUES,
  fetchMetaLead,
  buildResolvedLeadPayload,
  syncMetaLeadConsent
} = require('../services/metaLeadConsentService');

const router = express.Router();
const OAUTH_STATE_CACHE_TTL_MS = 15 * 60 * 1000;
const oauthStateConfigCache = new Map();
const { getCanonicalMetaOAuthRedirectUri } = require('../config/metaAdsConfig');

const normalizeOrigin = (value) => String(value || '').trim().replace(/\/+$/, '');
const isSafeFrontendOrigin = (value) => /^https?:\/\/[^/\s]+$/i.test(normalizeOrigin(value));
const escapeHtml = (value) =>
  String(value || '')
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#39;');
const getBackendOrigin = (req) =>
  normalizeOrigin(process.env.PUBLIC_BACKEND_URL) || `${req.protocol}://${req.get('host')}`;
const getMetaOAuthRedirectUri = () => String(getCanonicalMetaOAuthRedirectUri() || '').trim();
const normalizeMetaConfig = (metaConfig = null) => ({
  appId: String(metaConfig?.appId || '').trim(),
  appSecret: String(metaConfig?.appSecret || '').trim(),
  apiVersion: String(metaConfig?.apiVersion || process.env.META_API_VERSION || 'v23.0').trim(),
  credentialOwnerUserId: String(metaConfig?.credentialOwnerUserId || '').trim()
});

const resolveMetaOAuthConfig = (metaConfig = null) => normalizeMetaConfig(metaConfig);

const resolveMetaConfigFromSuperAdmin = async ({ authHeader, userId }) => {
  const directConfig = resolveMetaOAuthConfig(await getMetaConfigForUser({ authHeader }));
  if (directConfig.appId && directConfig.appSecret) {
    return directConfig;
  }

  const visited = new Set();
  let currentUserId = String(userId || '').trim();

  while (currentUserId && !visited.has(currentUserId)) {
    visited.add(currentUserId);

    const hierarchyConfig = resolveMetaOAuthConfig(
      await resolveMetaConfigFromHierarchy({ userId: currentUserId })
    );
    if (hierarchyConfig.appId && hierarchyConfig.appSecret) {
      return hierarchyConfig;
    }

    let userDoc = null;
    try {
      userDoc = await User.findById(currentUserId).select('parentAdminId').lean();
    } catch {
      userDoc = null;
    }

    const parentAdminId = String(userDoc?.parentAdminId || '').trim();
    if (!parentAdminId || visited.has(parentAdminId)) {
      break;
    }

    currentUserId = parentAdminId;
  }

  return directConfig;
};

const parseCsvEnv = (value, fallback = []) => {
  const parsed = String(value || '')
    .split(',')
    .map((item) => item.trim())
    .filter(Boolean);
  return parsed.length ? parsed : fallback;
};

const resolveLeadMappingFromEnv = () => ({
  phoneFieldKeys: parseCsvEnv(process.env.META_LEAD_PHONE_KEYS, DEFAULT_PHONE_KEYS),
  nameFieldKeys: parseCsvEnv(process.env.META_LEAD_NAME_KEYS, DEFAULT_NAME_KEYS),
  emailFieldKeys: parseCsvEnv(process.env.META_LEAD_EMAIL_KEYS, DEFAULT_EMAIL_KEYS),
  consentFieldKeys: parseCsvEnv(process.env.META_LEAD_CONSENT_KEYS, DEFAULT_CONSENT_KEYS),
  consentApprovedValues: parseCsvEnv(process.env.META_LEAD_APPROVED_VALUES, DEFAULT_APPROVED_VALUES),
  consentText: String(process.env.META_LEAD_CONSENT_TEXT || '').trim(),
  scope: String(process.env.META_LEAD_SCOPE || 'marketing').trim().toLowerCase()
});

const verifyMetaLeadSignature = (req) => {
  const signature = req.headers['x-hub-signature-256'];
  const secret = process.env.META_APP_SECRET || '';
  if (!signature || !secret || !req.rawBody) return false;
  const expected = `sha256=${crypto
    .createHmac('sha256', secret)
    .update(req.rawBody)
    .digest('hex')}`;
  return signature === expected;
};

const encodeStatePayload = (payload) => Buffer.from(JSON.stringify(payload)).toString('base64url');
const signStatePayload = (payload, secret) =>
  crypto
    .createHmac('sha256', String(secret || requireJwtSecret('Meta OAuth state signing')))
    .update(payload)
    .digest('hex');

const buildSignedState = ({ userId, origin, credentialOwnerUserId }) => {
  const payload = encodeStatePayload({
    userId,
    credentialOwnerUserId,
    origin,
    issuedAt: Date.now(),
    expiresAt: Date.now() + 10 * 60 * 1000
  });
  const signature = signStatePayload(payload);
  return `${payload}.${signature}`;
};

const setCachedOAuthConfig = (state, metaConfig) => {
  const cacheKey = String(state || '').trim();
  if (!cacheKey || !metaConfig?.appId || !metaConfig?.appSecret) return;

  
  oauthStateConfigCache.set(cacheKey, {
    metaConfig,
    expiresAt: Date.now() + OAUTH_STATE_CACHE_TTL_MS
  });
};

const getCachedOAuthConfig = (state) => {
  const cacheKey = String(state || '').trim();
  if (!cacheKey) return null;

  const cached = oauthStateConfigCache.get(cacheKey);
  if (!cached) return null;
  if (Number(cached.expiresAt || 0) < Date.now()) {
    oauthStateConfigCache.delete(cacheKey);
    return null;
  }

  return cached.metaConfig || null;
};

const deleteCachedOAuthConfig = (state) => {
  const cacheKey = String(state || '').trim();
  if (!cacheKey) return;
  oauthStateConfigCache.delete(cacheKey);
};

const parseSignedState = (state) => {
  const [payload = '', signature = ''] = String(state || '').split('.');
  if (!payload || !signature) {
    throw new Error('Meta OAuth state is invalid.');
  }

  let decoded;
  try {
    decoded = JSON.parse(Buffer.from(payload, 'base64url').toString('utf8'));
  } catch {
    throw new Error('Meta OAuth state payload is invalid.');
  }

  return {
    payload,
    signature,
    decoded
  };
};

const buildFacebookAuthUrl = async (req) => {
  const authHeader = req.headers.authorization || '';
  const metaConfig = await resolveMetaConfigFromSuperAdmin({ authHeader, userId: req.user.id });
  if (!metaConfig.appId || !metaConfig.appSecret) {
    const error = new Error(
      'Meta App ID and Meta App Secret are missing for the superadmin credential chain.'
    );
    error.status = 400;
    throw error;
  }

  const state = buildSignedState({
    userId: req.user.id,
    credentialOwnerUserId: metaConfig.credentialOwnerUserId || req.user.id,
    origin: req.body?.origin || process.env.FRONTEND_URL || ''
  });

  setCachedOAuthConfig(state, metaConfig);

  const redirectUri = getMetaOAuthRedirectUri();
  console.log(
    '[Meta OAuth] Building Facebook auth URL with redirect URI:',
    JSON.stringify({ redirectUri, apiVersion: metaConfig.apiVersion, appId: metaConfig.appId })
  );

  return metaAdsService.getLoginDialogUrl({
    redirectUri,
    state,
    appId: metaConfig.appId,
    apiVersion: metaConfig.apiVersion
  });
};

const buildSummary = (campaigns = []) =>
  campaigns.reduce(
    (acc, campaign) => {
      const spend = Number(campaign?.spent || campaign?.analytics?.spend || 0);
      const clicks = Number(campaign?.clicks || campaign?.analytics?.clicks || 0);
      const leads = Number(campaign?.analytics?.leads || 0);
      const impressions = Number(campaign?.impressions || campaign?.analytics?.impressions || 0);

      acc.totalCampaigns += 1;
      acc.activeCampaigns += String(campaign.status || '').toUpperCase() === 'ACTIVE' ? 1 : 0;
      acc.totalSpend += spend;
      acc.totalClicks += clicks;
      acc.totalLeads += leads;
      acc.totalImpressions += impressions;
      return acc;
    },
    {
      totalCampaigns: 0,
      activeCampaigns: 0,
      totalSpend: 0,
      totalClicks: 0,
      totalLeads: 0,
      totalImpressions: 0
    }
  );

const getOrCreateWallet = async (userId) => {
  let wallet = await MetaAdsWallet.findOne({ userId });
  if (!wallet) {
    wallet = await MetaAdsWallet.create({ userId, balance: 0 });
  }
  return wallet;
};

const buildWalletState = async (userId) => {
  const wallet = await getOrCreateWallet(userId);
  const transactions = await MetaAdsTransaction.find({ userId })
    .sort({ createdAt: -1 })
    .limit(10)
    .lean();

  return {
    balance: Number(wallet.balance || 0),
    currency: 'INR',
    transactions
  };
};

const buildMetaBillingState = async (userId) => {
  try {
    return await metaAdsService.getAdAccountBillingSummary({ userId });
  } catch (error) {
    console.warn('Failed to load Meta billing for overview:', error.message);
    return null;
  }
};

router.get('/overview', auth, async (req, res) => {
  try {
    const campaigns = await Campaign.find({ createdBy: req.user.id }).sort({ createdAt: -1 }).lean();
    const summary = buildSummary(campaigns);
    const setup = await metaAdsService.getSetupBundle({ userId: req.user.id });
    const metaBilling = await buildMetaBillingState(req.user.id);

    res.json({
      success: true,
      setup,
      summary: {
        ...summary,
        averageCtr:
          summary.totalImpressions > 0
            ? Number(((summary.totalClicks / summary.totalImpressions) * 100).toFixed(2))
            : 0,
        averageCpl:
        summary.totalLeads > 0 ? Number((summary.totalSpend / summary.totalLeads).toFixed(2)) : 0
      },
      wallet: await buildWalletState(req.user.id),
      metaBilling,
      campaigns
    });
  } catch (error) {
    res.status(500).json({ success: false, error: error.message });
  }
});

router.get('/leads', auth, async (req, res) => {
  try {
    const formId = String(req.query.formId || req.query.form_id || '').trim();
    const limit = Number(req.query.limit || 25);
    const leads = await metaAdsService.getPageLeads({
      userId: req.user.id,
      formId,
      limit
    });

    res.json({
      success: true,
      ...leads
    });
  } catch (error) {
    res.status(error.status || 500).json({
      success: false,
      error: error.message,
      details: error.details || null
    });
  }
});

router.get('/lead-forms', auth, async (req, res) => {
  try {
    const forms = await metaAdsService.getLeadForms({
      userId: req.user.id,
      pageId: String(req.query.pageId || '').trim()
    });
    res.json({ success: true, forms });
  } catch (error) {
    res.status(error.status || 500).json({ success: false, error: error.message, details: error.details || null });
  }
});

router.get('/diagnostics', auth, async (req, res) => {
  try {
    const diagnostics = await metaAdsService.getConnectionDiagnostics({ userId: req.user.id });
    res.json({ success: true, diagnostics });
  } catch (error) {
    res.status(500).json({
      success: false,
      error: error.message,
      details: error.details || null
    });
  }
});

router.get('/billing-summary', auth, async (req, res) => {
  try {
    const billing = await metaAdsService.getAdAccountBillingSummary({
      userId: req.user.id,
      forceRefresh: String(req.query.refresh || '').trim() === '1'
    });
    res.json({ success: true, billing });
  } catch (error) {
    const metaError = error?.response?.data?.error || error?.response?.data || {};
    const hasMetaError = Boolean(metaError?.message || metaError?.code || metaError?.error_subcode);
    res.status(error.status || 500).json({
      success: false,
      error: String(metaError?.message || error.message || 'Unable to load Meta billing.'),
      details: error.details || (hasMetaError ? {
        type: metaError?.type || null,
        code: metaError?.code ?? null,
        error_subcode: metaError?.error_subcode ?? null,
        fbtrace_id: metaError?.fbtrace_id || null
      } : null)
    });
  }
});

router.post('/connect/auth-url', auth, async (req, res) => {
  try {
    res.json({
      success: true,
      authUrl: await buildFacebookAuthUrl(req),
      backendOrigin: getBackendOrigin(req)
    });
  } catch (error) {
    res.status(error.status || 500).json({ success: false, error: error.message });
  }
});

router.post('/auth/facebook', auth, async (req, res) => {
  try {
    res.json({
      success: true,
      authUrl: await buildFacebookAuthUrl(req),
      backendOrigin: getBackendOrigin(req),
      message: 'Facebook OAuth URL generated successfully.'
    });
  } catch (error) {
    res.status(error.status || 500).json({ success: false, error: error.message });
  }
});

router.get('/oauth/callback', async (req, res) => {
  const { code, state, error: authError, error_message: authErrorMessage } = req.query;
  let decodedUserId = '';

  const renderCallbackPage = ({ message, payload, targetOrigin = '' }) => `
      <!doctype html>
      <html lang="en">
        <head>
          <meta charset="utf-8" />
          <meta name="viewport" content="width=device-width, initial-scale=1" />
          <title>Meta Connect</title>
          <style>
            body { font-family: Arial, sans-serif; background:#f5f7fb; color:#102042; display:flex; align-items:center; justify-content:center; min-height:100vh; margin:0; }
            .card { background:#fff; padding:24px 28px; border-radius:16px; box-shadow:0 18px 48px rgba(16,32,66,.14); max-width:480px; width:calc(100% - 32px); }
            h1 { margin:0 0 12px; font-size:22px; }
            p { margin:0 0 16px; line-height:1.5; }
            .detail { background:#eff6ff; color:#1e3a8a; border-radius:10px; padding:12px; font-size:14px; word-break:break-word; }
            button { border:0; border-radius:10px; background:#2563eb; color:#fff; padding:10px 16px; font-weight:600; cursor:pointer; }
          </style>
        </head>
        <body>
          <div class="card">
            <h1>${message}</h1>
            ${payload?.error ? `<p class="detail">${escapeHtml(payload.error)}</p>` : ''}
            <p>You can close this window and return to the app if it does not close automatically.</p>
            <button onclick="window.close()">Close Window</button>
          </div>
          <script>
            (function () {
              try {
                var targetOrigin = ${JSON.stringify(targetOrigin)};
                if (window.opener && !window.opener.closed && targetOrigin) {
                  window.opener.postMessage(${JSON.stringify(payload)}, targetOrigin);
                  setTimeout(function () { window.close(); }, 250);
                }
              } catch (error) {
                console.error('Meta OAuth callback handoff failed:', error);
              }
            }());
          </script>
        </body>
      </html>
    `;

  if (authError) {
    return res
      .status(200)
      .send(
        renderCallbackPage({
          message: 'Meta connection failed',
          payload: { type: 'meta_oauth_error', error: String(authErrorMessage || authError || 'Meta OAuth failed.') }
        })
      );
  }

  try {
    const { payload, signature, decoded } = parseSignedState(state);
    decodedUserId = String(decoded?.userId || '');
    const credentialLookupUserId = decoded.credentialOwnerUserId || decoded.userId;
    const metaConfig = resolveMetaOAuthConfig(
      getCachedOAuthConfig(state) || (await resolveMetaConfigFromSuperAdmin({ userId: credentialLookupUserId }))
    );
    if (!metaConfig.appId || !metaConfig.appSecret) {
      throw new Error(
        'Meta app credentials are not configured in the superadmin credential chain.'
      );
    }

    const expectedSignature = signStatePayload(payload);
    if (signature !== expectedSignature) {
      throw new Error('Meta OAuth state signature mismatch.');
    }
    if (!decoded?.expiresAt || Number(decoded.expiresAt) < Date.now()) {
      throw new Error('Meta OAuth state expired.');
    }

    const redirectUri = getMetaOAuthRedirectUri();
    console.log(
      '[Meta OAuth] Exchanging authorization code with redirect URI:',
      JSON.stringify({ redirectUri, apiVersion: metaConfig.apiVersion, userId: decoded.userId })
    );

    const tokenData = await metaAdsService.exchangeCodeForAccessToken({
      code,
      redirectUri,
      appId: metaConfig.appId,
      appSecret: metaConfig.appSecret,
      apiVersion: metaConfig.apiVersion
    });

    await metaAdsService.saveUserConnection({
      userId: decoded.userId,
      accessToken: tokenData.access_token,
      scopes: Array.isArray(tokenData.granted_scopes) ? tokenData.granted_scopes : []
    });
    deleteCachedOAuthConfig(state);

    const setup = await metaAdsService.getSetupBundle({ userId: decoded.userId });
    console.log(
      '[Meta OAuth] OAuth success',
      JSON.stringify({
        userId: String(decoded.userId || ''),
        pagesCount: Array.isArray(setup?.pages) ? setup.pages.length : 0,
        pages: Array.isArray(setup?.pages)
          ? setup.pages.map((page) => ({
              id: String(page?.id || ''),
              name: String(page?.name || '')
            }))
          : [],
        selectedPageId: String(setup?.pageId || ''),
        selectedPageName: String(setup?.selectedPageName || '')
      })
    );
    const targetOrigin = isSafeFrontendOrigin(decoded.origin)
      ? normalizeOrigin(decoded.origin)
      : (isSafeFrontendOrigin(process.env.FRONTEND_URL) ? normalizeOrigin(process.env.FRONTEND_URL) : '');

    return res
      .status(200)
      .send(
        renderCallbackPage({
          message: 'Meta account connected',
          payload: { type: 'meta_oauth_success', setup, backendOrigin: getBackendOrigin(req) },
          targetOrigin
        })
      );
  } catch (error) {
    console.error(
      '[Meta OAuth] Callback failed:',
      JSON.stringify({
        message: error?.message || 'Meta OAuth failed.',
        userId: decodedUserId,
        hasCode: Boolean(code),
        hasState: Boolean(state)
      })
    );
    deleteCachedOAuthConfig(state);
    return res
      .status(200)
      .send(
        renderCallbackPage({
          message: 'Meta connection failed',
          payload: {
            type: 'meta_oauth_error',
            error: String(error.message || 'Meta OAuth failed.'),
            backendOrigin: getBackendOrigin(req)
          }
        })
      );
  }
});

router.post('/connect', auth, async (req, res) => {
  try {
    res.json({
      success: true,
      setup: await metaAdsService.getSetupBundle({ userId: req.user.id }),
      message: 'Meta account access is ready for campaign setup.'
    });
  } catch (error) {
    res.status(500).json({ success: false, error: error.message });
  }
});

router.get('/adaccounts', auth, async (req, res) => {
  try {
    const adAccounts = await metaAdsService.getUserAdAccounts({ userId: req.user.id });
    const setup = await metaAdsService.getSetupBundle({ userId: req.user.id });
    res.json({
      success: true,
      adAccounts,
      selectedAdAccountId: setup.selectedAdAccountId || setup.adAccountId || ''
    });
  } catch (error) {
    res.status(error.status || 500).json({ success: false, error: error.message });
  }
});

router.get('/wallet', auth, async (req, res) => {
  try {
    res.json({
      success: true,
      wallet: await buildWalletState(req.user.id),
      metaBilling: await buildMetaBillingState(req.user.id)
    });
  } catch (error) {
    res.status(500).json({ success: false, error: error.message });
  }
});

router.post('/wallet/topup', auth, async (req, res) => {
  try {
    const amount = Number(req.body?.amount || 0);
    if (!Number.isFinite(amount) || amount <= 0) {
      return res.status(400).json({ success: false, error: 'Enter a valid top-up amount.' });
    }

    const wallet = await getOrCreateWallet(req.user.id);
    wallet.balance = Number(wallet.balance || 0) + amount;
    await wallet.save();

    await MetaAdsTransaction.create({
      userId: req.user.id,
      amount,
      type: 'credit',
      note: 'Wallet top-up'
    });

    res.json({
      success: true,
      message: 'Credits added successfully.',
      wallet: await buildWalletState(req.user.id)
    });
  } catch (error) {
    res.status(500).json({ success: false, error: error.message });
  }
});

router.post('/settings/selection', auth, async (req, res) => {
  try {
    await metaAdsService.saveUserSelections({
      userId: req.user.id,
      adAccountId: req.body?.adAccountId,
      pageId: req.body?.pageId,
      whatsappNumber: req.body?.whatsappNumber
    });

    res.json({
      success: true,
      setup: await metaAdsService.getSetupBundle({ userId: req.user.id }),
      message: 'Meta setup selections saved.'
    });
  } catch (error) {
    res.status(error.status || 500).json({ success: false, error: error.message });
  }
});

router.post('/save-adaccount', auth, async (req, res) => {
  try {
    await metaAdsService.saveUserAdAccountSelection({
      userId: req.user.id,
      adAccountId: req.body?.adAccountId
    });

    res.json({
      success: true,
      setup: await metaAdsService.getSetupBundle({ userId: req.user.id }),
      message: 'Selected Meta ad account saved successfully.'
    });
  } catch (error) {
    res.status(error.status || 500).json({ success: false, error: error.message });
  }
});

router.get('/location-search', auth, async (req, res) => {
  try {
    const type = String(req.query.type || 'adgeolocation').trim().toLowerCase();
    const result = await metaAdsService.searchMetaLocations({
      userId: req.user.id,
      query: req.query.q,
      type,
      latitude: req.query.latitude,
      longitude: req.query.longitude,
      distanceUnit: req.query.distanceUnit,
      limit: req.query.limit
    });
    return res.json({ success: true, ...result });
  } catch (error) {
    return res.status(error.status || 502).json({
      success: false,
      error: error.message || 'Meta location search failed.',
      details: error.details || null
    });
  }
});

router.get('/ads/:adId/previews', auth, async (req, res) => {
  try {
    const adId = String(req.params.adId || '').trim();
    if (!/^\d+$/.test(adId)) {
      return res.status(400).json({
        success: false,
        error: 'A valid Meta Ad ID is required. Use the numeric ad.id returned by Meta.'
      });
    }

    const placements = String(req.query.placements || req.query.placement || '')
      .split(',')
      .map((item) => String(item || '').trim())
      .filter(Boolean);

    const previewBundle = await metaAdsService.getAdPreviews({
      userId: req.user.id,
      adId,
      placements
    });

    res.json({
      success: true,
      ...previewBundle
    });
  } catch (error) {
    res.status(error.status || 500).json({
      success: false,
      error: error.message,
      details: error.details || null
    });
  }
});

// Meta Lead Ads webhook verification
router.get('/webhook', (req, res) => {
  const mode = req.query['hub.mode'];
  const token = req.query['hub.verify_token'];
  const challenge = req.query['hub.challenge'];

  const expectedToken = String(process.env.META_LEAD_WEBHOOK_VERIFY_TOKEN || '').trim();
  if (mode === 'subscribe' && expectedToken && token === expectedToken) {
    return res.status(200).send(challenge);
  }

  return res.sendStatus(403);
});

// Meta Lead Ads webhook receiver (leadgen)
router.post('/webhook', async (req, res) => {
  if (!verifyMetaLeadSignature(req)) {
    return res.sendStatus(401);
  }

  // Acknowledge immediately for Meta retry safety.
  res.sendStatus(200);

  const payload = req.body || {};
  if (payload.object !== 'page') return;

  const mapping = resolveLeadMappingFromEnv();

  const processLeadgenChange = async (change) => {
    if (change.field !== 'leadgen') return;
    const leadId = String(change?.value?.leadgen_id || '').trim();
    const pageId = String(change?.value?.page_id || '').trim();
    if (!leadId || !pageId) return;

    const connection = await MetaAdsConnection.findOne({ selectedPageId: pageId }).lean();
    if (!connection?.userId) return;

    const alreadyCaptured = await Contact.findOne({
      userId: connection.userId,
      whatsappOptInSource: 'meta_lead_ads',
      whatsappOptInProofId: leadId
    })
      .select('_id')
      .lean();
    if (alreadyCaptured) return;

    await syncMetaLeadConsent({
      userId: connection.userId,
      leadId,
      companyId: null,
      mapping,
      capturedBy: 'meta_lead_webhook'
    });
  };

  (async () => {
    try {
      for (const entry of payload.entry || []) {
        for (const change of entry.changes || []) {
          await processLeadgenChange(change);
        }
      }
    } catch (error) {
      console.error('Meta lead webhook processing failed:', error?.message || error);
    }
  })();
});

router.get('/leads/:leadId/preview', auth, async (req, res) => {
  try {
    const leadData = await fetchMetaLead({ userId: req.user.id, leadId: req.params.leadId });
    const mapping = {
      phoneFieldKeys: req.query.phoneFieldKeys ? String(req.query.phoneFieldKeys).split(',') : DEFAULT_PHONE_KEYS,
      nameFieldKeys: req.query.nameFieldKeys ? String(req.query.nameFieldKeys).split(',') : DEFAULT_NAME_KEYS,
      emailFieldKeys: req.query.emailFieldKeys ? String(req.query.emailFieldKeys).split(',') : DEFAULT_EMAIL_KEYS,
      consentFieldKeys: req.query.consentFieldKeys ? String(req.query.consentFieldKeys).split(',') : DEFAULT_CONSENT_KEYS,
      consentApprovedValues: req.query.consentApprovedValues
        ? String(req.query.consentApprovedValues).split(',')
        : DEFAULT_APPROVED_VALUES
    };

    res.json({
      success: true,
      data: {
        lead: leadData,
        resolved: buildResolvedLeadPayload(leadData, mapping),
        mapping
      }
    });
  } catch (error) {
    res.status(error.status || 500).json({
      success: false,
      error: error.message,
      details: error.details || null
    });
  }
});

router.post('/leads/sync-consent', auth, async (req, res) => {
  try {
    const companyId = String(req.companyId || '').trim();
    if (!companyId) {
      return res.status(400).json({ success: false, error: 'companyId is required.' });
    }

    const leadId = String(req.body?.leadId || '').trim();
    if (!leadId) {
      return res.status(400).json({ success: false, error: 'leadId is required.' });
    }

    const mapping = {
      phoneFieldKeys: Array.isArray(req.body?.mapping?.phoneFieldKeys)
        ? req.body.mapping.phoneFieldKeys
        : DEFAULT_PHONE_KEYS,
      nameFieldKeys: Array.isArray(req.body?.mapping?.nameFieldKeys)
        ? req.body.mapping.nameFieldKeys
        : DEFAULT_NAME_KEYS,
      emailFieldKeys: Array.isArray(req.body?.mapping?.emailFieldKeys)
        ? req.body.mapping.emailFieldKeys
        : DEFAULT_EMAIL_KEYS,
      consentFieldKeys: Array.isArray(req.body?.mapping?.consentFieldKeys)
        ? req.body.mapping.consentFieldKeys
        : DEFAULT_CONSENT_KEYS,
      consentApprovedValues: Array.isArray(req.body?.mapping?.consentApprovedValues)
        ? req.body.mapping.consentApprovedValues
        : DEFAULT_APPROVED_VALUES,
      consentText: req.body?.mapping?.consentText,
      scope: req.body?.mapping?.scope || 'marketing'
    };

    const result = await syncMetaLeadConsent({
      userId: req.user.id,
      leadId,
      companyId,
      mapping,
      capturedBy: req.user?.email || req.user?.name || req.user?.id || 'meta_lead_sync'
    });

    res.json({
      success: true,
      data: {
        contact: result.contact,
        lead: result.leadData,
        resolved: result.resolvedLead
      }
    });
  } catch (error) {
    res.status(error.status || 500).json({
      success: false,
      error: error.message,
      details: error.details || null
    });
  }
});

router.post('/leads/sync-consent/batch', auth, async (req, res) => {
  try {
    const companyId = String(req.companyId || '').trim();
    if (!companyId) {
      return res.status(400).json({ success: false, error: 'companyId is required.' });
    }

    const rawLeadIds = Array.isArray(req.body?.leadIds) ? req.body.leadIds : [];
    const leadIds = Array.from(
      new Set(
        rawLeadIds
          .map((leadId) => String(leadId || '').trim())
          .filter(Boolean)
      )
    );

    if (!leadIds.length) {
      return res.status(400).json({ success: false, error: 'leadIds array is required.' });
    }

    const mapping = {
      phoneFieldKeys: Array.isArray(req.body?.mapping?.phoneFieldKeys)
        ? req.body.mapping.phoneFieldKeys
        : DEFAULT_PHONE_KEYS,
      nameFieldKeys: Array.isArray(req.body?.mapping?.nameFieldKeys)
        ? req.body.mapping.nameFieldKeys
        : DEFAULT_NAME_KEYS,
      emailFieldKeys: Array.isArray(req.body?.mapping?.emailFieldKeys)
        ? req.body.mapping.emailFieldKeys
        : DEFAULT_EMAIL_KEYS,
      consentFieldKeys: Array.isArray(req.body?.mapping?.consentFieldKeys)
        ? req.body.mapping.consentFieldKeys
        : DEFAULT_CONSENT_KEYS,
      consentApprovedValues: Array.isArray(req.body?.mapping?.consentApprovedValues)
        ? req.body.mapping.consentApprovedValues
        : DEFAULT_APPROVED_VALUES,
      consentText: req.body?.mapping?.consentText,
      scope: req.body?.mapping?.scope || 'marketing'
    };

    const syncResults = [];
    const syncedContacts = [];
    const capturedBy = req.user?.email || req.user?.name || req.user?.id || 'meta_lead_sync_batch';

    for (const leadId of leadIds) {
      try {
        const result = await syncMetaLeadConsent({
          userId: req.user.id,
          leadId,
          companyId,
          mapping,
          capturedBy
        });

        syncedContacts.push(result.contact);
        syncResults.push({
          leadId,
          success: true,
          contactId: String(result.contact?._id || ''),
          phone: String(result.contact?.phone || ''),
          consentApproved: Boolean(result.resolvedLead?.consentApproved)
        });
      } catch (error) {
        syncResults.push({
          leadId,
          success: false,
          error: String(error.message || 'Failed to sync consent'),
          details: error.details || null
        });
      }
    }

    const sendTemplatePayload = req.body?.sendTemplate || null;
    const shouldSendTemplate = Boolean(sendTemplatePayload && sendTemplatePayload.templateName);
    const sendTemplateDryRun = Boolean(req.body?.dryRun);
    const sendResults = [];
    let audienceValidation = null;

    if (shouldSendTemplate && syncedContacts.length) {
      const authHeader = req.headers.authorization || '';
      const credentials = await getWhatsAppCredentialsForUser({
        authHeader,
        userId: req.user.id
      });

      if (!credentials) {
        return res.status(400).json({
          success: false,
          error:
            'WhatsApp credentials are not configured for this user. Please configure credentials before sending templates.',
          data: {
            syncResults
          }
        });
      }

      const templateCategory =
        toCleanString(sendTemplatePayload.templateCategory || 'marketing').toLowerCase() || 'marketing';
      const recipients = syncedContacts.map((contact) => ({
        phone: String(contact?.phone || '').trim()
      }));
      const contactsByPhone = new Map();

      for (const contact of syncedContacts) {
        for (const candidate of buildPhoneCandidates(contact?.phone || '')) {
          if (!contactsByPhone.has(candidate)) {
            contactsByPhone.set(candidate, contact);
          }
        }
      }

      audienceValidation = buildBroadcastAudienceValidation({
        recipients,
        contactsByPhone,
        messageType: 'template',
        templateCategory
      });

      if (!sendTemplateDryRun) {
        const language = String(sendTemplatePayload.language || 'en_US').trim() || 'en_US';
        const templateName = String(sendTemplatePayload.templateName || '').trim();
        const variables = Array.isArray(sendTemplatePayload.variables)
          ? sendTemplatePayload.variables.map((value) => String(value ?? ''))
          : [];
        const templateComponents = Array.isArray(sendTemplatePayload.templateComponents)
          ? sendTemplatePayload.templateComponents
          : null;

        for (const recipient of audienceValidation.eligibleRecipients || []) {
          const phone = String(recipient?.phone || '').trim();
          const contact = contactsByPhone.get(phone) || null;

          const sendResult = await whatsappService.sendTemplateMessage(
            phone,
            templateName,
            language,
            variables,
            credentials,
            true,
            templateComponents
          );

          if (sendResult.success && templateCategory === 'marketing' && contact?._id) {
            const contactModel = await Contact.findById(contact._id);
            if (contactModel) {
              applyMarketingTemplateSent(contactModel, { now: new Date() });
              await contactModel.save();
            }
          }

          sendResults.push({
            leadId:
              syncResults.find(
                (item) => item.success && String(item.phone || '') === phone
              )?.leadId || '',
            phone,
            success: Boolean(sendResult.success),
            error: sendResult.success ? null : String(sendResult.error || 'Template send failed')
          });
        }
      }
    }

    const syncedSuccessCount = syncResults.filter((result) => result.success).length;
    const syncedFailedCount = syncResults.length - syncedSuccessCount;
    const sendSuccessCount = sendResults.filter((result) => result.success).length;
    const sendFailedCount = sendResults.length - sendSuccessCount;

    return res.json({
      success: true,
      data: {
        syncResults,
        sendResults,
        audienceValidation,
        dryRun: sendTemplateDryRun,
        summary: {
          totalLeadIds: leadIds.length,
          syncedSuccess: syncedSuccessCount,
          syncedFailed: syncedFailedCount,
          templateSendAttempted: shouldSendTemplate,
          templateSendSuccess: sendSuccessCount,
          templateSendFailed: sendFailedCount
        }
      }
    });
  } catch (error) {
    return res.status(error.status || 500).json({
      success: false,
      error: error.message,
      details: error.details || null
    });
  }
});

module.exports = router;
