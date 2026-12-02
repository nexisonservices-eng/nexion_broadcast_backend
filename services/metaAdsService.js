const axios = require('axios');
const MetaAdCampaign = require('../models/MetaAdCampaign');
const MetaAdsConnection = require('../models/MetaAdsConnection');
const MetaAdsTransaction = require('../models/MetaAdsTransaction');
const MetaAdsWallet = require('../models/MetaAdsWallet');
const Campaign = require('../models/campaign');
const { getMetaAdsConfig } = require('../config/metaAdsConfig');
const metaAuthService = require('./metaAuthService');
const metaCreativeService = require('./metaCreativeService');
const { getMetaConfigByUserId } = require('./userMetaCredentialsService');

const { GRAPH_BASE_URL, decryptMetaToken, encryptMetaToken } = metaAuthService;

const normalizeArray = (value) => (Array.isArray(value) ? value.filter(Boolean) : []);
const normalizeAdAccountId = (value) => {
  const raw = String(value || '')
    .trim()
    .replace(/\s+/g, '')
    .replace(/^(?:act_)+/i, '');

  return raw ? `act_${raw}` : '';
};
const normalizeAdAccountIdForPath = (value) => {
  const canonical = normalizeAdAccountId(value);
  return canonical.replace(/^act_/i, '');
};
const summarizePage = (page) => ({
  id: String(page?.id || '').trim(),
  name: String(page?.name || '').trim()
});
const buildAdAccountPath = (adAccountId, resource = '') => {
  const normalizedId = normalizeAdAccountIdForPath(adAccountId);
  const cleanResource = String(resource || '').replace(/^\/+/, '');
  return cleanResource ? `act_${normalizedId}/${cleanResource}` : `act_${normalizedId}`;
};
const toCanonicalAdAccountId = (value) => normalizeAdAccountId(value);

const normalizeCountryToken = (value) =>
  String(value || '')
    .trim()
    .toLowerCase()
    .replace(/[^a-z]/g, '');
const COUNTRY_NAME_TO_CODE = {
  india: 'IN',
  unitedstates: 'US',
  usa: 'US',
  us: 'US',
  canada: 'CA',
  unitedkingdom: 'GB',
  uk: 'GB',
  greatbritain: 'GB',
  england: 'GB',
  australia: 'AU',
  newzealand: 'NZ',
  singapore: 'SG',
  unitedarabemirates: 'AE',
  uae: 'AE',
  saudiarabia: 'SA',
  qatar: 'QA',
  oman: 'OM',
  kuwait: 'KW',
  bahrain: 'BH',
  malaysia: 'MY',
  indonesia: 'ID',
  philippines: 'PH',
  thailand: 'TH',
  vietnam: 'VN',
  southafrica: 'ZA',
  nigeria: 'NG',
  kenya: 'KE',
  germany: 'DE',
  france: 'FR',
  italy: 'IT',
  spain: 'ES',
  netherlands: 'NL',
  sweden: 'SE',
  norway: 'NO',
  denmark: 'DK',
  switzerland: 'CH',
  belgium: 'BE',
  portugal: 'PT',
  ireland: 'IE',
  austria: 'AT',
  poland: 'PL',
  czechrepublic: 'CZ',
  turkey: 'TR',
  mexico: 'MX',
  brazil: 'BR',
  argentina: 'AR',
  chile: 'CL',
  colombia: 'CO',
  peru: 'PE'
};

const parseDelimitedTerms = (value) =>
  [...new Set(
    String(value || '')
      .split(/[\n,;]+/)
      .map((item) => item.trim())
      .filter(Boolean)
  )];

const META_LOCATION_TYPES = new Set(['country', 'region', 'city', 'zip']);
const normalizeLocationSearchResult = (entry = {}) => {
  const result = {
    key: String(entry.key || entry.id || '').trim(),
    name: String(entry.name || '').trim(),
    type: String(entry.type || '').trim().toLowerCase(),
    countryCode: String(entry.country_code || entry.countryCode || '').trim().toUpperCase(),
    countryName: String(entry.country_name || entry.countryName || '').trim(),
    regionId: String(entry.region_id || entry.regionId || '').trim(),
    regionName: String(entry.region || entry.region_name || entry.regionName || '').trim()
  };
  if (Number.isFinite(Number(entry.latitude))) result.latitude = Number(entry.latitude);
  if (Number.isFinite(Number(entry.longitude))) result.longitude = Number(entry.longitude);
  return result;
};

const searchMetaLocations = async ({ userId, query, type = 'adgeolocation', latitude, longitude, distanceUnit = 'kilometer', limit = 10 } = {}) => {
  const accessContext = await ensureConnectedMetaUser(userId, 'Meta location search');
  const normalizedType = String(type || 'adgeolocation').trim().toLowerCase();
  const normalizedQuery = String(query || '').trim();
  const normalizedLimit = Math.min(25, Math.max(1, Number(limit) || 10));

  if (normalizedType === 'adradiussuggestion') {
    if (!Number.isFinite(Number(latitude)) || !Number.isFinite(Number(longitude))) {
      throw buildStageErrorWithDetails('Meta location search', 'Latitude and longitude are required for radius suggestions.', {}, 400);
    }
    if (!['kilometer', 'mile'].includes(String(distanceUnit || '').trim().toLowerCase())) {
      throw buildStageErrorWithDetails('Meta location search', 'Distance unit must be kilometer or mile.', {}, 400);
    }
  } else if (!normalizedQuery || normalizedQuery.length < 2 || normalizedQuery.length > 100) {
    throw buildStageErrorWithDetails('Meta location search', 'Location search must be between 2 and 100 characters.', {}, 400);
  }

  const params = normalizedType === 'adradiussuggestion'
    ? {
        type: normalizedType,
        latitude: Number(latitude),
        longitude: Number(longitude),
        distance_unit: String(distanceUnit).trim().toLowerCase()
      }
    : { type: 'adgeolocation', q: normalizedQuery, limit: normalizedLimit };

  try {
    const response = await graphRequest({
      path: 'search',
      params,
      accessToken: accessContext.accessToken,
      apiVersion: accessContext.apiVersion
    });
    const data = Array.isArray(response?.data) ? response.data : [];
    if (normalizedType === 'adradiussuggestion') {
      return {
        type: normalizedType,
        results: data.slice(0, normalizedLimit).map((entry) => ({
          suggestedRadius: Number(entry.suggested_radius),
          distanceUnit: String(entry.distance_unit || distanceUnit).trim().toLowerCase()
        }))
      };
    }

    const requestedType = META_LOCATION_TYPES.has(normalizedType) ? normalizedType : '';
    return {
      type: requestedType || 'adgeolocation',
      results: data.map(normalizeLocationSearchResult)
        .filter((entry) => entry.key && entry.name && (!requestedType || entry.type === requestedType))
        .slice(0, normalizedLimit)
    };
  } catch (_error) {
    throw buildStageErrorWithDetails(
      'Meta location search',
      'Meta location search failed. Verify Meta access and try again.',
      { type: normalizedType },
      502
    );
  }
};

const getEnvConfig = () => getMetaAdsConfig();

const requireCanonicalMetaAdAccountId = (value, stage = 'Campaign creation') => {
  const raw = String(value || '').trim();
  if (!raw) {
    const error = new Error('Please select a Meta Ad Account before creating a campaign.');
    error.stage = stage;
    error.status = 400;
    throw error;
  }

  const collapsed = raw.replace(/^(?:act_)+/i, '');
  if (!collapsed || !/^[A-Za-z0-9]+$/i.test(collapsed)) {
    throw buildStageErrorWithDetails(
      stage,
      'Invalid Meta Ad Account ID. Please choose a valid ad account from your connected Meta accounts.',
      { value: raw },
      400
    );
  }

  return `act_${collapsed}`;
};

const resolveMetaCampaignEnvConfig = () => {
  const env = getEnvConfig();
  const accessToken = String(env.accessToken || '').trim();

  return {
    apiVersion: String(env.apiVersion || 'v23.0').trim(),
    appId: String(env.appId || '').trim(),
    appSecret: String(env.appSecret || '').trim(),
    accessToken
  };
};

const resolveMetaCampaignAuthConfig = (accessContext = {}) => {
  const adminMetaConfig = accessContext?.adminMetaConfig || {};

  return {
    appId: String(adminMetaConfig.appId || '').trim(),
    appSecret: String(adminMetaConfig.appSecret || '').trim()
  };
};

const normalizeMetaAdAccountRecord = (account = {}) => ({
  ...account,
  id: toCanonicalAdAccountId(account?.id),
  name: String(account?.name || '').trim(),
  accountStatus: account?.account_status ?? account?.accountStatus ?? null,
  currency: String(account?.currency || '').trim(),
  amountSpent: Number(account?.amount_spent || account?.amountSpent || 0) || 0
});

const resolveMetaAdAccountSelection = async ({
  userId,
  adAccountId,
  accessToken,
  apiVersion,
  stage = 'Campaign creation'
} = {}) => {
  const userAccessContext = userId ? await getAccessContextForUser(userId) : null;
  const accessContext = {
    ...(userAccessContext || {}),
    accessToken: String(accessToken || userAccessContext?.accessToken || '').trim(),
    apiVersion: String(apiVersion || userAccessContext?.apiVersion || getEnvConfig().apiVersion || 'v23.0').trim()
  };

  const resolvedAccessToken = String(accessContext.accessToken || '').trim();
  const resolvedApiVersion = String(accessContext.apiVersion || apiVersion || getEnvConfig().apiVersion || 'v23.0').trim();
  const requestedAdAccountId = toCanonicalAdAccountId(adAccountId);
  const savedAdAccountId = toCanonicalAdAccountId(accessContext?.connection?.selectedAdAccountId || '');

  const availableAdAccounts = await getUserAdAccounts({
    userId,
    accessToken: resolvedAccessToken,
    apiVersion: resolvedApiVersion
  });
  const firstAvailableAdAccountId = toCanonicalAdAccountId(availableAdAccounts[0]?.id || '');
  const selectedAdAccountId = requestedAdAccountId || savedAdAccountId || firstAvailableAdAccountId;

  if (!selectedAdAccountId) {
    const error = new Error('Please select a Meta Ad Account before creating a campaign.');
    error.stage = stage;
    error.details = { userId: String(userId || '') };
    error.status = 400;
    throw error;
  }

  const matchedAccount = availableAdAccounts.find(
    (account) => toCanonicalAdAccountId(account?.id || '') === selectedAdAccountId
  );

  if (!matchedAccount) {
    throw buildStageErrorWithDetails(
      stage,
      'The selected Meta Ad Account is not available for this connected Meta user.',
      {
        adAccountId: selectedAdAccountId,
        availableAdAccounts: availableAdAccounts.map((account) => ({
          id: account.id,
          name: account.name
        }))
      },
      400
    );
  }

  return {
    accessToken: resolvedAccessToken,
    apiVersion: resolvedApiVersion,
    selectedAdAccountId,
    availableAdAccounts,
    accessContext
  };
};

const META_GRAPH_CACHE_TTL_MS = 10 * 60 * 1000;
const META_AUTO_SYNC_COOLDOWN_MS = 10 * 60 * 1000;
const META_MANUAL_SYNC_DEBOUNCE_MS = 60 * 1000;
const META_GRAPH_MAX_CONCURRENCY = 2;
const META_GRAPH_BASE_BACKOFF_MS = 60 * 1000;
const metaGraphRequestCache = new Map();
const metaGraphRequestInflight = new Map();
const metaGraphRequestQueue = [];
const metaGraphRateLimits = new Map();
let metaGraphRequestActiveCount = 0;
let metaGraphRequestSequence = 0;
const metaGraphRequestStats = {
  requestCount: 0,
  cacheHits: 0,
  duplicateSkips: 0,
  cooldownSkips: 0,
  rateLimitEvents: 0
};

const cloneMetaValue = (value) => {
  if (value === null || value === undefined) {
    return value;
  }

  try {
    if (typeof structuredClone === 'function') {
      return structuredClone(value);
    }
  } catch {
    // Fall through to JSON cloning.
  }

  try {
    return JSON.parse(JSON.stringify(value));
  } catch {
    return value;
  }
};

const stableSerialize = (value) => {
  if (value === null || value === undefined) return value;
  if (Array.isArray(value)) return value.map((item) => stableSerialize(item));
  if (value instanceof Date) return value.toISOString();
  if (typeof value !== 'object') return value;

  return Object.keys(value)
    .sort()
    .reduce((acc, key) => {
      const item = value[key];
      if (item === undefined) return acc;
      acc[key] = stableSerialize(item);
      return acc;
    }, {});
};

const buildMetaGraphRequestKey = ({ method, path, params, data, accessToken, apiVersion }) =>
  JSON.stringify({
    method: String(method || 'GET').trim().toUpperCase(),
    path: String(path || '').trim().replace(/^\/+/, ''),
    params: stableSerialize(params || {}),
    data: stableSerialize(data || {}),
    accessToken: String(accessToken || '').trim(),
    apiVersion: String(apiVersion || '').trim()
  });

const getMetaTokenKey = ({ accessToken, apiVersion }) =>
  `${String(apiVersion || '').trim()}::${String(accessToken || '').trim()}`;

const cloneMetaResponse = (response) => {
  if (!response) return null;

  return {
    data: cloneMetaValue(response.data),
    status: response.status,
    statusText: response.statusText,
    headers: cloneMetaValue(response.headers || {}),
    config: cloneMetaValue(response.config || {})
  };
};

const normalizeMetaGraphCachePath = (path) =>
  String(path || '')
    .trim()
    .replace(/^\/+/, '')
    .replace(/\/+$/, '');

const getCachedMetaGraphResponse = (key) => {
  const entry = metaGraphRequestCache.get(key);
  if (!entry) return null;

  if (entry.expiresAt <= Date.now()) {
    metaGraphRequestCache.delete(key);
    return null;
  }

  return cloneMetaValue(entry.response);
};

const setCachedMetaGraphResponse = (key, response, ttlMs = META_GRAPH_CACHE_TTL_MS) => {
  metaGraphRequestCache.set(key, {
    expiresAt: Date.now() + ttlMs,
    response: cloneMetaResponse(response)
  });
};

const invalidateMetaGraphCacheEntries = ({
  accessToken,
  apiVersion,
  paths = [],
  invalidateCampaignCollections = false
} = {}) => {
  const resolvedApiVersion = String(apiVersion || getEnvConfig().apiVersion || 'v23.0').trim();
  const tokenKey = String(accessToken || '').trim()
    ? getMetaTokenKey({ accessToken, apiVersion: resolvedApiVersion })
    : '';
  const normalizedPaths = [...new Set(
    (Array.isArray(paths) ? paths : [])
      .map((path) => normalizeMetaGraphCachePath(path))
      .filter(Boolean)
  )];

  if (!normalizedPaths.length) {
    return 0;
  }

  const shouldInvalidate = (requestKey) => {
    let parsed;
    try {
      parsed = JSON.parse(requestKey);
    } catch {
      return false;
    }

    if (String(parsed?.method || '').trim().toUpperCase() !== 'GET') {
      return false;
    }

    if (tokenKey && getMetaTokenKey(parsed) !== tokenKey) {
      return false;
    }

    const requestPath = normalizeMetaGraphCachePath(parsed?.path);
    if (invalidateCampaignCollections && requestPath.endsWith('/campaigns')) {
      return true;
    }

    return normalizedPaths.some((path) => {
      if (!path) return false;
      return (
        requestPath === path ||
        requestPath.startsWith(`${path}/`) ||
        path.startsWith(`${requestPath}/`)
      );
    });
  };

  let removed = 0;
  for (const key of [...metaGraphRequestCache.keys()]) {
    if (shouldInvalidate(key)) {
      metaGraphRequestCache.delete(key);
      removed += 1;
    }
  }

  for (const key of [...metaGraphRequestInflight.keys()]) {
    if (shouldInvalidate(key)) {
      metaGraphRequestInflight.delete(key);
    }
  }

  return removed;
};

const resolveMetaCampaignCacheContext = async ({ campaignId, adSetId, adId, adAccountId } = {}) => {
  const resolvedCampaignId = String(campaignId || '').trim();
  const resolvedAdSetId = String(adSetId || '').trim();
  const resolvedAdId = String(adId || '').trim();
  const resolvedAdAccountId = toCanonicalAdAccountId(adAccountId || '');

  if (resolvedAdAccountId) {
    return {
      campaignId: resolvedCampaignId,
      adSetId: resolvedAdSetId,
      adId: resolvedAdId,
      adAccountId: resolvedAdAccountId
    };
  }

  const campaign = await Campaign.findOne({
    $or: [
      resolvedCampaignId ? { metaCampaignId: resolvedCampaignId } : null,
      resolvedAdSetId ? { metaAdSetId: resolvedAdSetId } : null,
      resolvedAdId ? { metaAdId: resolvedAdId } : null
    ].filter(Boolean)
  })
    .select('metaCampaignId metaAdSetId metaAdId adAccountId metaAdAccountId')
    .lean();

  return {
    campaignId: String(campaign?.metaCampaignId || resolvedCampaignId || '').trim(),
    adSetId: String(campaign?.metaAdSetId || resolvedAdSetId || '').trim(),
    adId: String(campaign?.metaAdId || resolvedAdId || '').trim(),
    adAccountId: toCanonicalAdAccountId(campaign?.adAccountId || campaign?.metaAdAccountId || '')
  };
};

const invalidateMetaCampaignCache = async ({
  accessToken,
  apiVersion,
  campaignId,
  adSetId,
  adId,
  adAccountId
} = {}) => {
  const cacheContext = await resolveMetaCampaignCacheContext({
    campaignId,
    adSetId,
    adId,
    adAccountId
  });

  const paths = [
    cacheContext.campaignId,
    cacheContext.adSetId,
    cacheContext.adId
  ];

  if (cacheContext.adAccountId) {
    paths.push(
      buildAdAccountPath(cacheContext.adAccountId, 'campaigns')
    );
  }

  return invalidateMetaGraphCacheEntries({
    accessToken,
    apiVersion: String(apiVersion || getEnvConfig().apiVersion || 'v23.0').trim(),
    paths,
    invalidateCampaignCollections: true
  });
};

const parseRetryAfterMs = (error) => {
  const rawHeader =
    error?.response?.headers?.['retry-after'] ||
    error?.response?.headers?.['Retry-After'] ||
    error?.response?.headers?.RetryAfter ||
    error?.response?.headers?.retryAfter;
  if (rawHeader === undefined || rawHeader === null || rawHeader === '') {
    return null;
  }

  const numeric = Number(rawHeader);
  if (Number.isFinite(numeric) && numeric > 0) {
    return numeric * 1000;
  }

  const parsedDate = Date.parse(String(rawHeader));
  if (Number.isFinite(parsedDate)) {
    return Math.max(0, parsedDate - Date.now());
  }

  return null;
};

const normalizeMetaRateLimitError = (error) => {
  const metaError = error?.response?.data?.error || error?.response?.data || {};
  const code = Number(metaError?.code);
  const errorSubcode = Number(metaError?.error_subcode);

  return {
    code: Number.isFinite(code) ? code : null,
    errorSubcode: Number.isFinite(errorSubcode) ? errorSubcode : null,
    message: String(metaError?.message || error?.message || '').trim(),
    retryAfterMs: parseRetryAfterMs(error),
    fbtrace_id: String(metaError?.fbtrace_id || '').trim()
  };
};

const isMetaRateLimitError = (error) => {
  const metaError = normalizeMetaRateLimitError(error);
  return metaError.code === 17 || metaError.errorSubcode === 2446079 || /too many api calls/i.test(metaError.message);
};

const getMetaRateLimitState = (tokenKey) => metaGraphRateLimits.get(tokenKey) || null;

const setMetaRateLimitState = ({ tokenKey, error, requestKey }) => {
  const current = getMetaRateLimitState(tokenKey) || {};
  const rateLimitError = normalizeMetaRateLimitError(error);
  const retryAfterMs = rateLimitError.retryAfterMs;
  const retryCount = Number(current.retryCount || 0) + 1;
  const backoffMs = Math.min(
    10 * 60 * 1000,
    META_GRAPH_BASE_BACKOFF_MS * Math.pow(2, Math.max(0, retryCount - 1))
  );
  const blockedForMs = retryAfterMs || backoffMs;
  const blockedUntil = new Date(Date.now() + blockedForMs);

  metaGraphRateLimits.set(tokenKey, {
    retryCount,
    blockedUntil,
    lastErrorAt: new Date(),
    lastRequestKey: requestKey || current.lastRequestKey || '',
    lastError: rateLimitError.message,
    code: rateLimitError.code,
    errorSubcode: rateLimitError.errorSubcode
  });

  metaGraphRequestStats.rateLimitEvents += 1;
  console.warn(
    '[Meta API Rate Limit]',
    JSON.stringify({
      hasToken: Boolean(tokenKey),
      blockedUntil: blockedUntil.toISOString(),
      retryAfterMs: retryAfterMs || null,
      backoffMs,
      retryCount,
      code: rateLimitError.code,
      errorSubcode: rateLimitError.errorSubcode,
      hasRequestKey: Boolean(requestKey)
    })
  );

  return metaGraphRateLimits.get(tokenKey);
};

const clearMetaRateLimitState = (tokenKey) => {
  if (metaGraphRateLimits.has(tokenKey)) {
    metaGraphRateLimits.delete(tokenKey);
  }
};

const getMetaQueueStatus = () => ({
  active: metaGraphRequestActiveCount,
  queued: metaGraphRequestQueue.length,
  inFlight: metaGraphRequestInflight.size
});

const logMetaGraphEvent = (event, payload = {}) => {
  console.log(
    '[Meta Graph]',
    JSON.stringify({
      event,
      ...payload,
      stats: { ...metaGraphRequestStats },
      queue: getMetaQueueStatus()
    })
  );
};

const drainMetaGraphRequestQueue = () => {
  while (metaGraphRequestActiveCount < META_GRAPH_MAX_CONCURRENCY && metaGraphRequestQueue.length) {
    const nextRequest = metaGraphRequestQueue.shift();
    metaGraphRequestActiveCount += 1;

    Promise.resolve()
      .then(nextRequest.run)
      .then(nextRequest.resolve, nextRequest.reject)
      .finally(() => {
        metaGraphRequestActiveCount = Math.max(0, metaGraphRequestActiveCount - 1);
        drainMetaGraphRequestQueue();
      });
  }
};

const enqueueMetaGraphRequest = (run) =>
  new Promise((resolve, reject) => {
    metaGraphRequestQueue.push({ run, resolve, reject });
    drainMetaGraphRequestQueue();
  });

const graphRequest = async ({
  method = 'GET',
  path,
  params,
  data,
  headers,
  accessToken: overrideToken,
  apiVersion: overrideApiVersion,
  returnResponse = false,
  bypassCache = false,
  timeout
}) => {
  const { apiVersion } = getEnvConfig();
  const resolvedAccessToken = String(overrideToken || '').trim();
  if (!resolvedAccessToken) {
    throw buildStageErrorWithDetails(
      'Meta access',
      'A user or admin Meta access token is required for this request.',
      { path: String(path || '').trim() },
      400
    );
  }

  const resolvedApiVersion = String(overrideApiVersion || apiVersion || 'v23.0').trim();
  const normalizedPath = String(path || '').replace(/^\/+/, '');
  const requestMethod = String(method || 'GET').trim().toUpperCase();
  const requestKey = buildMetaGraphRequestKey({
    method: requestMethod,
    path: normalizedPath,
    params,
    data,
    accessToken: resolvedAccessToken,
    apiVersion: resolvedApiVersion
  });
  const tokenKey = getMetaTokenKey({ accessToken: resolvedAccessToken, apiVersion: resolvedApiVersion });
  const cacheable = requestMethod === 'GET' && !bypassCache;
  const cachedResponse = cacheable ? getCachedMetaGraphResponse(requestKey) : null;
  const blockedState = getMetaRateLimitState(tokenKey);
  const blockedUntil = blockedState?.blockedUntil ? new Date(blockedState.blockedUntil) : null;
  const isBlocked = Boolean(blockedUntil && blockedUntil.getTime() > Date.now());

  if (cacheable && cachedResponse) {
    metaGraphRequestStats.cacheHits += 1;
    logMetaGraphEvent('cache-hit', {
      method: requestMethod,
      path: normalizedPath,
      hasToken: Boolean(tokenKey)
    });
    return returnResponse ? cachedResponse : cachedResponse.data;
  }

  if (isBlocked) {
    metaGraphRequestStats.cooldownSkips += 1;
    logMetaGraphEvent('cooldown-skip', {
      method: requestMethod,
      path: normalizedPath,
      hasToken: Boolean(tokenKey),
      blockedUntil: blockedUntil?.toISOString() || null
    });

    if (cacheable && cachedResponse) {
      return returnResponse ? cachedResponse : cachedResponse.data;
    }

    const blockedError = buildStageErrorWithDetails(
      'Meta rate limit',
      'Meta API requests are temporarily rate-limited. Please retry after the cooldown expires.',
      {
        code: blockedState?.code || 17,
        errorSubcode: blockedState?.errorSubcode || 2446079,
        blockedUntil: blockedUntil?.toISOString() || null,
        endpoint: normalizedPath
      },
      429
    );
    blockedError.metaRateLimited = true;
    blockedError.metaRateLimit = {
      blockedUntil: blockedUntil?.toISOString() || null,
      code: blockedState?.code || 17,
      errorSubcode: blockedState?.errorSubcode || 2446079
    };
    throw blockedError;
  }

  if (!bypassCache && metaGraphRequestInflight.has(requestKey)) {
    metaGraphRequestStats.duplicateSkips += 1;
    logMetaGraphEvent('duplicate-skip', {
      method: requestMethod,
      path: normalizedPath,
      hasToken: Boolean(tokenKey)
    });
    const response = await metaGraphRequestInflight.get(requestKey);
    return returnResponse ? cloneMetaResponse(response) : cloneMetaValue(response.data);
  }

  const url = `${GRAPH_BASE_URL}/${resolvedApiVersion}/${normalizedPath}`;
  const requestConfig = {
    url,
    method: requestMethod,
    params: {
      access_token: resolvedAccessToken,
      ...(params || {})
    },
    data,
    headers,
    timeout
  };

  const requestPromise = enqueueMetaGraphRequest(async () => {
    const currentBlockedState = getMetaRateLimitState(tokenKey);
    const currentBlockedUntil = currentBlockedState?.blockedUntil ? new Date(currentBlockedState.blockedUntil) : null;
    const stillBlocked = Boolean(currentBlockedUntil && currentBlockedUntil.getTime() > Date.now());

    if (stillBlocked) {
      if (cacheable) {
        const staleCachedResponse = getCachedMetaGraphResponse(requestKey);
        if (staleCachedResponse) {
          metaGraphRequestStats.cacheHits += 1;
          logMetaGraphEvent('cache-hit-stale', {
            method: requestMethod,
            path: normalizedPath,
            hasToken: Boolean(tokenKey),
            blockedUntil: currentBlockedUntil.toISOString()
          });
          return staleCachedResponse;
        }
      }

      const blockedError = buildStageErrorWithDetails(
        'Meta rate limit',
        'Meta API requests are temporarily rate-limited. Please retry after the cooldown expires.',
        {
          code: currentBlockedState?.code || 17,
          errorSubcode: currentBlockedState?.errorSubcode || 2446079,
          blockedUntil: currentBlockedUntil?.toISOString() || null,
          endpoint: normalizedPath
        },
        429
      );
      blockedError.metaRateLimited = true;
      blockedError.metaRateLimit = {
        blockedUntil: currentBlockedUntil?.toISOString() || null,
        code: currentBlockedState?.code || 17,
        errorSubcode: currentBlockedState?.errorSubcode || 2446079
      };
      throw blockedError;
    }

    metaGraphRequestStats.requestCount += 1;
    const requestId = ++metaGraphRequestSequence;
    logMetaGraphEvent('request-start', {
      requestId,
      method: requestMethod,
      path: normalizedPath,
      hasToken: Boolean(requestConfig.params.access_token),
      params: Object.keys(params || {})
    });

    try {
      const response = await axios(requestConfig);
      // Audit only object IDs and actions, never request payloads or credentials.
      // Creation endpoints (e.g. act_123/campaigns) are not delivery mutations.
      const mutationStatus = requestMethod === 'DELETE' ? 'DELETED' : String(data?.status || '').toUpperCase();
      if (/^\d+$/.test(normalizedPath) &&
          ['POST', 'DELETE'].includes(requestMethod) &&
          ['ARCHIVED', 'DELETED', 'PAUSED'].includes(mutationStatus)) {
        console.info('[meta-asset-action]', {
          event: `meta_object_intentionally_${mutationStatus.toLowerCase()}`,
          outcome: 'api_request_succeeded',
          requestId,
          objectId: normalizedPath,
          method: requestMethod,
          status: mutationStatus
        });
      }
      clearMetaRateLimitState(tokenKey);

      if (cacheable) {
        setCachedMetaGraphResponse(requestKey, response);
      }

      logMetaGraphEvent('request-success', {
        requestId,
        method: requestMethod,
        path: normalizedPath,
        status: response?.status || null
      });

      return cloneMetaResponse(response);
    } catch (error) {
      const metaRateLimited = isMetaRateLimitError(error);
      const errorInfo = normalizeMetaRateLimitError(error);
      console.error(
        '[Meta API Error]',
        JSON.stringify({
          method: requestMethod,
          path: normalizedPath,
          status: error?.response?.status || null,
          responseType: Array.isArray(error?.response?.data) ? 'array' : typeof error?.response?.data,
          metaErrorCode: errorInfo.code || null,
          metaErrorSubcode: errorInfo.errorSubcode || null
        })
      );

      if (metaRateLimited) {
        const rateLimitState = setMetaRateLimitState({
          tokenKey,
          error,
          requestKey
        });

        if (cacheable) {
          const staleCachedResponse = getCachedMetaGraphResponse(requestKey);
          if (staleCachedResponse) {
            logMetaGraphEvent('rate-limit-cache-hit', {
              requestId,
              method: requestMethod,
              path: normalizedPath,
              blockedUntil: rateLimitState?.blockedUntil?.toISOString() || null
            });
            return staleCachedResponse;
          }
        }

        const rateLimitError = buildStageErrorWithDetails(
          'Meta rate limit',
          'Meta API requests are temporarily rate-limited. Please retry after the cooldown expires.',
          {
            code: errorInfo.code || 17,
            errorSubcode: errorInfo.errorSubcode || 2446079,
            retryAfterMs: errorInfo.retryAfterMs,
            blockedUntil: rateLimitState?.blockedUntil?.toISOString() || null,
            endpoint: normalizedPath
          },
          429
        );
        rateLimitError.metaRateLimited = true;
        rateLimitError.metaRateLimit = {
          blockedUntil: rateLimitState?.blockedUntil?.toISOString() || null,
          code: errorInfo.code || 17,
          errorSubcode: errorInfo.errorSubcode || 2446079,
          retryAfterMs: errorInfo.retryAfterMs || null
        };
        throw rateLimitError;
      }

      throw error;
    } finally {
      if (!bypassCache) metaGraphRequestInflight.delete(requestKey);
    }
  });

  if (!bypassCache) metaGraphRequestInflight.set(requestKey, requestPromise);
  const response = await requestPromise;
  return returnResponse ? cloneMetaResponse(response) : cloneMetaValue(response.data);
};

const normalizePreviewPlacements = (placements = []) => {
  const requested = Array.isArray(placements)
    ? placements
    : String(placements || '')
        .split(',')
        .map((item) => String(item || '').trim())
        .filter(Boolean);

  const placementMap = new Map([
    ['facebook_feed', { key: 'facebook_feed', label: 'Facebook Feed', adFormat: 'MOBILE_FEED_STANDARD' }],
    ['facebook', { key: 'facebook_feed', label: 'Facebook Feed', adFormat: 'MOBILE_FEED_STANDARD' }],
    ['feed', { key: 'facebook_feed', label: 'Facebook Feed', adFormat: 'MOBILE_FEED_STANDARD' }],
    ['instagram_feed', { key: 'instagram_feed', label: 'Instagram Feed', adFormat: 'INSTAGRAM_STANDARD' }],
    ['instagram', { key: 'instagram_feed', label: 'Instagram Feed', adFormat: 'INSTAGRAM_STANDARD' }],
    ['story', { key: 'story', label: 'Story', adFormat: 'INSTAGRAM_STORY' }],
    ['instagram_story', { key: 'story', label: 'Story', adFormat: 'INSTAGRAM_STORY' }]
  ]);

  const resolved = requested
    .map((placement) => placementMap.get(String(placement).trim().toLowerCase()))
    .filter(Boolean);

  const uniqueResolved = resolved.filter(
    (placement, index, list) =>
      index === list.findIndex((item) => item.key === placement.key)
  );

  return uniqueResolved.length
    ? uniqueResolved
    : [
        placementMap.get('facebook_feed'),
        placementMap.get('instagram_feed'),
        placementMap.get('story')
      ];
};

const extractPreviewHtml = (responseData) => {
  const candidates = [];

  const pushCandidate = (value) => {
    if (typeof value === 'string' && value.trim()) {
      candidates.push(value.trim());
    }
  };

  pushCandidate(responseData?.body);
  pushCandidate(responseData?.html);
  pushCandidate(responseData?.iframe);
  pushCandidate(responseData?.preview);

  if (Array.isArray(responseData?.data)) {
    responseData.data.forEach((item) => {
      pushCandidate(item?.body);
      pushCandidate(item?.html);
      pushCandidate(item?.iframe);
      pushCandidate(item?.preview);
    });
  }

  if (typeof responseData === 'string') {
    pushCandidate(responseData);
  }

  for (const candidate of candidates) {
    if (/<iframe[\s>]/i.test(candidate) || /<body[\s>]/i.test(candidate) || /<html[\s>]/i.test(candidate)) {
      return candidate;
    }
  }

  return candidates[0] || '';
};

const extractApiErrorMessage = (error) => {
  return (
    error?.response?.data?.error?.message ||
    error?.response?.data?.message ||
    error?.message ||
    'Meta API request failed'
  );
};

const normalizeMetaApiError = (error) => {
  const metaError = error?.response?.data?.error || error?.response?.data?.metaError || error?.details?.error || error?.details?.metaError || error?.response?.data || {};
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

const logPublishingStage = ({
  campaignId,
  userId,
  flowName = 'unknown',
  stage,
  outcome,
  adAccountId,
  error,
  details = {}
} = {}) => {
  const payload = {
    campaignId: String(campaignId || '').trim(),
    userId: String(userId || '').trim(),
    flowName: String(flowName || 'unknown').trim(),
    stage: String(stage || '').trim(),
    outcome: String(outcome || '').trim(),
    adAccountId: normalizeAdAccountId(adAccountId),
    ...(Object.keys(details).length ? { details } : {}),
    ...(error ? { error: normalizeMetaApiError(error) } : {})
  };
  const logger = outcome === 'failure' ? console.error : console.info;
  logger('[Meta publishing stage]', JSON.stringify(payload));
};

const logMetaApiRequest = ({
  stage,
  endpoint,
  adAccountId,
  payload,
  response,
  error
} = {}) => {
  const metaError = normalizeMetaApiError(error);
  console.log(
    '[Meta API Request]',
    JSON.stringify({
      stage: String(stage || '').trim(),
      endpoint: String(endpoint || '').trim(),
      normalizedAdAccountId: normalizeAdAccountId(adAccountId),
      ...require('./metaAdCreation').diagnostic(response, error),
      fbtrace_id: metaError.fbtrace_id
    })
  );
};

const mapCrudObjectiveToMetaObjective = (objective) => {
  const normalizedObjective = String(objective || '').trim().toLowerCase();

  switch (normalizedObjective) {
    case 'traffic':
      return 'OUTCOME_TRAFFIC';
    case 'engagement':
      return 'OUTCOME_ENGAGEMENT';
    case 'leads':
      return 'OUTCOME_LEADS';
    case 'sales':
    case 'catalog':
      return 'OUTCOME_SALES';
    case 'awareness':
    default:
      return 'OUTCOME_AWARENESS';
  }
};

const validateCrudObjective = (objective) => {
  const normalizedObjective = String(objective || '').trim().toLowerCase();
  if (!['awareness', 'traffic', 'engagement', 'leads', 'sales', 'catalog'].includes(normalizedObjective)) {
    throw buildStageErrorWithDetails(
      'Campaign validation',
      'Invalid campaign objective. Allowed values: awareness, traffic, engagement, leads, sales, catalog.',
      { objective: String(objective || '') },
      400
    );
  }

  return normalizedObjective;
};

const getAllowedOptimizationGoalsForCrudObjective = (objective) => {
  const normalizedObjective = String(objective || '').trim().toLowerCase();

  switch (normalizedObjective) {
    case 'traffic':
      return ['LINK_CLICKS', 'LANDING_PAGE_VIEWS', 'REACH', 'IMPRESSIONS'];
    case 'engagement':
      return ['POST_ENGAGEMENT', 'REACH', 'IMPRESSIONS'];
    case 'leads':
      return ['LEAD_GENERATION', 'QUALITY_LEAD', 'CONVERSATIONS'];
    case 'sales':
      return ['OFFSITE_CONVERSIONS', 'VALUE', 'LINK_CLICKS'];
    case 'awareness':
    default:
      return ['REACH', 'IMPRESSIONS'];
  }
};

const normalizeOptimizationGoalForCrudObjective = (objective, optimizationGoal) => {
  const normalizedGoal = String(optimizationGoal || '').trim().toUpperCase();
  const aliasMap = {
    LEADS: 'LEAD_GENERATION'
  };
  const resolvedGoal = aliasMap[normalizedGoal] || normalizedGoal;
  const allowedOptimizationGoals = getAllowedOptimizationGoalsForCrudObjective(objective);

  if (allowedOptimizationGoals.includes(resolvedGoal)) {
    return resolvedGoal;
  }

  return getDefaultOptimizationGoalForCrudObjective(objective);
};

const getDefaultOptimizationGoalForCrudObjective = (objective) => {
  return getAllowedOptimizationGoalsForCrudObjective(objective)[0];
};

const buildStageError = (stage, error) => {
  const message = extractApiErrorMessage(error);
  const wrappedError = new Error(`${stage} failed: ${message}`);
  wrappedError.stage = stage;
  wrappedError.details = error?.response?.data || null;
  wrappedError.status = error?.response?.status || 500;
  wrappedError.metaError = normalizeMetaApiError(error);
  return wrappedError;
};

const buildStageErrorWithDetails = (stage, message, details, status = 400) => {
  const wrappedError = new Error(`${stage} failed: ${message}`);
  wrappedError.stage = stage;
  wrappedError.details = details || null;
  wrappedError.status = status;
  wrappedError.metaError = details?.metaError || null;
  return wrappedError;
};

const shouldUseMockMode = () => {
  const config = getEnvConfig();
  return config.forceMock;
};

const verifyMetaAdsManagementPermission = async ({ accessToken, appId, appSecret, apiVersion } = {}) => {
  const resolvedAccessToken = String(accessToken || '').trim();
  const resolvedAppId = String(appId || '').trim();
  const resolvedAppSecret = String(appSecret || '').trim();

  if (!resolvedAccessToken) {
    throw buildStageErrorWithDetails(
      'Meta token verification',
      'Meta access token is missing. Set META_ACCESS_TOKEN or FACEBOOK_ACCESS_TOKEN in the environment.',
      { envVar: 'META_ACCESS_TOKEN' },
      400
    );
  }

  if (!resolvedAppId || !resolvedAppSecret) {
    console.warn(
      '[Meta API] Skipping token permission verification because Meta app credentials are not configured.',
      JSON.stringify({
        hasAppId: Boolean(resolvedAppId),
        hasAppSecret: Boolean(resolvedAppSecret)
      })
    );

    return {
      isValid: true,
      skipped: true,
      reason: 'Meta app credentials are not configured for debug_token verification.'
    };
  }

  const appAccessToken = `${resolvedAppId}|${resolvedAppSecret}`;
  const debugResponse = await graphRequest({
    path: 'debug_token',
    params: {
      input_token: resolvedAccessToken
    },
    accessToken: appAccessToken,
    apiVersion
  });

  const debugData = debugResponse?.data || {};
  const scopes = [
    ...(Array.isArray(debugData.scopes) ? debugData.scopes : []),
    ...(Array.isArray(debugData.granular_scopes)
      ? debugData.granular_scopes.flatMap((item) => {
          if (Array.isArray(item?.scope)) return item.scope;
          if (item?.scope) return [item.scope];
          return [];
        })
      : [])
  ]
    .map((scope) => String(scope || '').trim())
    .filter(Boolean);

  if (!debugData.is_valid) {
    throw buildStageErrorWithDetails(
      'Meta token verification',
      'Meta access token is invalid or expired.',
      {
        debugToken: debugData
      },
      401
    );
  }

  if (!scopes.includes('ads_management')) {
    throw buildStageErrorWithDetails(
      'Meta token verification',
      'Meta access token is missing the required ads_management permission.',
      {
        scopes,
        debugToken: debugData
      },
      403
    );
  }

  return {
    isValid: true,
    scopes,
    debugToken: debugData
  };
};

const getAccessContextForUser = async (userId) => metaAuthService.getAccessContextForUser(userId);

const createMetaCampaignInAdsManager = async ({ name, objective, adAccountId, accessToken, apiVersion, userId } = {}) => {
  if (shouldUseMockMode()) {
    return {
      apiMode: 'mock',
      id: `mock-campaign-${Date.now()}`,
      name: String(name || 'Campaign').trim(),
      objective: mapCrudObjectiveToMetaObjective(objective),
      status: 'PAUSED',
      effective_status: 'PAUSED'
    };
  }

  const env = resolveMetaCampaignEnvConfig();
  const accountSelection = await resolveMetaAdAccountSelection({
    userId,
    adAccountId,
    accessToken: accessToken || env.accessToken,
    apiVersion: apiVersion || env.apiVersion,
    stage: 'Campaign creation'
  });
  const resolvedAdAccountId = accountSelection.selectedAdAccountId;
  const resolvedAccessToken = String(accountSelection.accessToken || env.accessToken || '').trim();
  const resolvedApiVersion = String(accountSelection.apiVersion || env.apiVersion || 'v23.0').trim();

  if (!resolvedAccessToken) {
    throw buildStageErrorWithDetails(
      'Campaign creation',
      'Missing Meta access token. Set META_ACCESS_TOKEN or FACEBOOK_ACCESS_TOKEN in the environment.',
      { envVar: 'META_ACCESS_TOKEN' },
      400
    );
  }

  validateCrudObjective(objective);
  const authConfig = resolveMetaCampaignAuthConfig(accountSelection.accessContext);
  await verifyMetaAdsManagementPermission({
    accessToken: resolvedAccessToken,
    appId: authConfig.appId,
    appSecret: authConfig.appSecret,
    apiVersion: resolvedApiVersion
  });

  try {
    const response = await graphRequest({
      method: 'POST',
      path: buildAdAccountPath(resolvedAdAccountId, 'campaigns'),
      data: {
        name: String(name || 'Campaign').trim(),
        objective: mapCrudObjectiveToMetaObjective(objective),
        status: 'PAUSED',
        special_ad_categories: [],
        is_adset_budget_sharing_enabled: false
      },
      accessToken: resolvedAccessToken,
      apiVersion: resolvedApiVersion
    });

    await invalidateMetaCampaignCache({
      accessToken: resolvedAccessToken,
      apiVersion: resolvedApiVersion,
      campaignId: response?.id,
      adAccountId: resolvedAdAccountId
    });

    return {
      apiMode: 'live',
      adAccountId: toCanonicalAdAccountId(resolvedAdAccountId),
      availableAdAccounts: accountSelection.availableAdAccounts,
      metaStatus: String(response?.effective_status || response?.status || '').trim().toUpperCase(),
      ...response
    };
  } catch (error) {
    throw buildStageError('Campaign creation', error);
  }
};

const fetchMetaCampaignsFromAdsManager = async ({ adAccountId, accessToken, apiVersion, limit = 100, userId } = {}) => {
  if (shouldUseMockMode()) {
    return [];
  }

  const env = resolveMetaCampaignEnvConfig();
  const accountSelection = await resolveMetaAdAccountSelection({
    userId,
    adAccountId,
    accessToken: accessToken || env.accessToken,
    apiVersion: apiVersion || env.apiVersion,
    stage: 'Campaign sync'
  });
  const resolvedAdAccountId = accountSelection.selectedAdAccountId;
  const resolvedAccessToken = String(accountSelection.accessToken || env.accessToken || '').trim();
  const resolvedApiVersion = String(accountSelection.apiVersion || env.apiVersion || 'v23.0').trim();

  if (!resolvedAccessToken) {
    throw buildStageErrorWithDetails(
      'Campaign sync',
      'Missing Meta access token. Set META_ACCESS_TOKEN or FACEBOOK_ACCESS_TOKEN in the environment.',
      { envVar: 'META_ACCESS_TOKEN' },
      400
    );
  }

  const authConfig = resolveMetaCampaignAuthConfig(accountSelection.accessContext);
  await verifyMetaAdsManagementPermission({
    accessToken: resolvedAccessToken,
    appId: authConfig.appId,
    appSecret: authConfig.appSecret,
    apiVersion: resolvedApiVersion
  });

  const response = await graphRequest({
    path: buildAdAccountPath(resolvedAdAccountId, 'campaigns'),
    params: {
      fields: 'id,name,status,effective_status,objective,created_time,updated_time',
      limit
    },
    accessToken: resolvedAccessToken,
    apiVersion: resolvedApiVersion
  });

  return Array.isArray(response?.data) ? response.data : [];
};

const deleteMetaCampaignInAdsManager = async ({ campaignId, accessToken, apiVersion } = {}) => {
  if (shouldUseMockMode()) {
    return {
      apiMode: 'mock',
      deleted: Boolean(campaignId)
    };
  }

  const env = resolveMetaCampaignEnvConfig();
  const resolvedCampaignId = String(campaignId || '').trim();
  const resolvedAccessToken = String(accessToken || env.accessToken || '').trim();
  const resolvedApiVersion = String(apiVersion || env.apiVersion || 'v23.0').trim();

  if (!resolvedCampaignId) {
    return {
      skipped: true,
      reason: 'No Meta campaign ID was provided.'
    };
  }

  if (!resolvedAccessToken) {
    throw buildStageErrorWithDetails(
      'Campaign rollback',
      'Missing Meta access token. Set META_ACCESS_TOKEN or FACEBOOK_ACCESS_TOKEN in the environment.',
      { envVar: 'META_ACCESS_TOKEN' },
      400
    );
  }

  try {
    await graphRequest({
      method: 'DELETE',
      path: resolvedCampaignId,
      accessToken: resolvedAccessToken,
      apiVersion: resolvedApiVersion
    });

    await invalidateMetaCampaignCache({
      accessToken: resolvedAccessToken,
      apiVersion: resolvedApiVersion,
      campaignId: resolvedCampaignId
    });

    return {
      apiMode: 'live',
      deleted: true,
      id: resolvedCampaignId
    };
  } catch (error) {
    throw buildStageError('Campaign rollback', error);
  }
};

const ensureConnectedMetaUser = async (userId, stage = 'Meta access') => {
  const accessContext = await getAccessContextForUser(userId);

  if (shouldUseMockMode()) {
    return accessContext;
  }

  if (!userId || !accessContext?.accessToken || !['user', 'admin'].includes(accessContext.source)) {
    throw buildStageErrorWithDetails(
      stage,
      'Meta access is not configured for this admin.',
      { userId: userId || '', authSource: accessContext?.source || 'none' },
      400
    );
  }

  return accessContext;
};

const buildTargeting = (targeting = {}) => {
  const env = getEnvConfig();
  const countries = normalizeArray(targeting.countries);
  const geoLocations = targeting.targetingLocations
    ? buildStructuredGeoLocations(targeting.targetingLocations, targeting)
    : (countries.length ? { geo_locations: { countries } } : null);
  if (!geoLocations) {
    throw buildStageErrorWithDetails('Ad set creation', 'At least one included location is required.', {}, 400);
  }
  const genders = normalizeArray(targeting.genders).map((value) => Number(value)).filter(Boolean);
  const interests = normalizeArray(targeting.interests)
    .map((interest) => ({
      id: String(interest.id || '').trim(),
      name: String(interest.name || '').trim()
    }))
    .filter((interest) => /^\d+$/.test(interest.id) && interest.name);
  const behaviors = normalizeArray(targeting.behaviors)
    .map((behavior) => ({
      id: String(behavior.id || '').trim(),
      name: String(behavior.name || '').trim()
    }))
    .filter((behavior) => /^\d+$/.test(behavior.id) && behavior.name);
  const customAudienceIds = normalizeArray(targeting.customAudienceIds);

  const result = {
    ...geoLocations,
    age_min: Number(targeting.ageMin || 21),
    age_max: Number(targeting.ageMax || 45),
    targeting_automation: {
      advantage_audience:
        targeting.advantageAudience === 1 || targeting.advantageAudience === 0
          ? Number(targeting.advantageAudience)
          : env.advantageAudience
    }
  };

  if (genders.length) {
    result.genders = genders;
  }
  if (interests.length || behaviors.length) {
    const flexibleEntry = {};
    if (interests.length) flexibleEntry.interests = interests;
    if (behaviors.length) flexibleEntry.behaviors = behaviors;
    result.flexible_spec = [flexibleEntry];
  }
  if (customAudienceIds.length) {
    result.custom_audiences = customAudienceIds.map((id) => ({ id }));
  }

  return result;
};

const SUPPORTED_PUBLISHER_PLATFORMS = new Set(['facebook', 'instagram']);
const SUPPORTED_FACEBOOK_POSITIONS = new Set(['feed', 'marketplace', 'video_feeds']);
const SUPPORTED_INSTAGRAM_POSITIONS = new Set(['stream', 'story', 'reels']);

const buildPlacement = (placement = {}, platform = 'both') => {
  const publisherPlatforms = normalizeArray(placement.publisherPlatforms);
  const facebookPositions = normalizeArray(placement.facebookPositions);
  const instagramPositions = normalizeArray(placement.instagramPositions);
  const normalizedPlatform = String(platform || 'both').trim().toLowerCase();
  const selectedPlatforms = normalizedPlatform === 'facebook'
    ? ['facebook']
    : normalizedPlatform === 'instagram'
      ? ['instagram']
      : (publisherPlatforms.length ? publisherPlatforms : ['facebook', 'instagram']);

  const invalidPlatform = selectedPlatforms.find((value) => !SUPPORTED_PUBLISHER_PLATFORMS.has(value));
  if (invalidPlatform) {
    throw buildStageErrorWithDetails('Ad set creation', `Unsupported publisher platform: ${invalidPlatform}.`, { invalidPlatform }, 400);
  }
  const invalidFacebookPosition = facebookPositions.find((value) => !SUPPORTED_FACEBOOK_POSITIONS.has(value));
  if (invalidFacebookPosition) {
    throw buildStageErrorWithDetails('Ad set creation', `Unsupported Facebook placement: ${invalidFacebookPosition}.`, { invalidFacebookPosition }, 400);
  }
  const invalidInstagramPosition = instagramPositions.find((value) => !SUPPORTED_INSTAGRAM_POSITIONS.has(value));
  if (invalidInstagramPosition) {
    throw buildStageErrorWithDetails('Ad set creation', `Unsupported Instagram placement: ${invalidInstagramPosition}.`, { invalidInstagramPosition }, 400);
  }

  const result = { publisher_platforms: selectedPlatforms };
  if (selectedPlatforms.includes('facebook')) {
    result.facebook_positions = facebookPositions.length ? facebookPositions : ['feed', 'marketplace', 'video_feeds'];
  }
  if (selectedPlatforms.includes('instagram')) {
    result.instagram_positions = instagramPositions.length ? instagramPositions : ['stream', 'story', 'reels'];
  }
  return result;
};

const normalizeTargetingName = (value = '') => String(value || '')
  .normalize('NFKD')
  .replace(/[\u0300-\u036f]/g, '')
  .toLowerCase()
  // Meta commonly returns American spelling while older saved selections may
  // contain the British spelling. This is a spelling normalization only; it
  // does not make similar or partial names match.
  .replace(/\bbehaviou?rs?\b/g, (word) => word.startsWith('behaviour') ? word.replace('behaviour', 'behavior') : word)
  .replace(/[^a-z0-9]+/g, ' ')
  .trim()
  .replace(/\s+/g, ' ');

const getTargetingSearchTerms = (term = '') => {
  const original = String(term || '').trim();
  const americanSpelling = original.replace(/\bbehaviou?rs?\b/gi, (word) => word.toLowerCase().startsWith('behaviour')
    ? word.replace(/behaviour/i, 'behavior')
    : word);
  return [...new Set([original, americanSpelling].filter(Boolean))];
};

const extractTargetingSearchEntries = (response) => {
  const body = response?.data && !Array.isArray(response.data) ? response.data : response;
  return Array.isArray(body?.data) ? body.data : Array.isArray(body) ? body : [];
};

// These are explicit Meta naming aliases, not fuzzy matching. Keep this list
// intentionally small so a similar but unrelated targeting category cannot be
// selected just because it appeared first in the search response.
const INTEREST_NAME_ALIASES = new Map([
  ['crm', 'customer relationship management'],
  ['customer relationship management', 'crm']
]);

// Meta may append the targeting category in parentheses. Remove only that
// trailing qualifier for comparison; the original result name is preserved.
const normalizeTargetingMatchName = (value = '') => normalizeTargetingName(
  String(value || '').replace(/\s+\([^()]*\)\s*$/, '')
);

// Discovery probes only. Alternative results are never eligible for
// resolution unless a separately verified mapping is added to the matcher.
const INTEREST_DISCOVERY_TERMS = new Map([
  ['facebook marketing', ['Facebook', 'Facebook advertising', 'Facebook ads', 'social media marketing']],
  ['instagram marketing', ['Instagram', 'Instagram advertising', 'Instagram ads', 'social media marketing']],
  ['business management', ['business', 'management']],
  ['whatsapp business', ['WhatsApp', 'business messaging']]
]);

const getInterestDiscoverySearchTerms = (term = '') => {
  const original = String(term || '').trim();
  const alternatives = INTEREST_DISCOVERY_TERMS.get(normalizeTargetingMatchName(original)) || [];
  return [...new Set([original, ...alternatives].filter(Boolean))];
};

const getTargetingMatchKeys = (value = '', type = 'adinterest') => {
  const normalized = normalizeTargetingMatchName(value);
  if (type !== 'adinterest' || !normalized) return normalized ? [normalized] : [];
  const alias = INTEREST_NAME_ALIASES.get(normalized);
  return alias ? [normalized, alias] : [normalized];
};

// A partial interest match is allowed only when Meta adds a harmless
// descriptor to the selected phrase. This deliberately excludes meaningful
// category words such as "services" or "organisations".
const SAFE_INTEREST_PARTIAL_QUALIFIERS = new Set([
  'ad', 'ads', 'advertising', 'audience', 'audiences', 'interest', 'interests'
]);

const isSafeInterestPartialMatch = (entryName, selectedName) => {
  const candidate = normalizeTargetingMatchName(entryName);
  const selected = normalizeTargetingMatchName(selectedName);
  if (!candidate || !selected || candidate === selected || !candidate.startsWith(`${selected} `)) return false;

  const selectedTokenCount = selected.split(' ').length;
  const candidateTokens = candidate.split(' ');
  const extraTokens = candidateTokens.slice(selectedTokenCount);
  return extraTokens.length > 0 && extraTokens.every((token) => SAFE_INTEREST_PARTIAL_QUALIFIERS.has(token));
};

const findBestTargetingMatch = (entries = [], term = '', type = 'adinterest') => {
  const normalizedTerm = normalizeTargetingMatchName(term);
  if (!normalizedTerm) return null;

  const validEntries = entries.filter((entry) => /^\d+$/.test(String(entry?.id || '').trim()));

  const uniqueById = (matches) => matches.filter((entry, index, list) =>
    index === list.findIndex((candidate) => String(candidate?.id || '').trim() === String(entry?.id || '').trim())
  );

  // Exact normalized matches always win over aliases.
  const exactMatches = uniqueById(validEntries.filter(
    (entry) => normalizeTargetingMatchName(entry?.name) === normalizedTerm
  ));
  if (exactMatches.length) return exactMatches.length === 1 ? exactMatches[0] : null;

  const matchKeys = getTargetingMatchKeys(term, type);
  const aliasMatches = uniqueById(validEntries.filter((entry) =>
    matchKeys.includes(normalizeTargetingMatchName(entry?.name))
  ));
  if (aliasMatches.length) return aliasMatches.length === 1 ? aliasMatches[0] : null;

  if (type !== 'adinterest') return null;
  const partialMatches = uniqueById(validEntries.filter((entry) =>
    isSafeInterestPartialMatch(entry?.name, term)
  ));
  return partialMatches.length === 1 ? partialMatches[0] : null;
};

const resolveMetaTargetingEntries = async ({ accessToken, terms = [], type = 'adinterest', extraParams = {}, diagnosticContext = {}, diagnosticLogger = null, allowUnresolved = false }) => {
  const results = [];
  const unresolvedTerms = [];
  const seenIds = new Set();
  const logTargetingStage = (payload) => {
    if (typeof diagnosticLogger === 'function') diagnosticLogger(payload);
  };

  for (const rawTerm of terms) {
    const structuredTerm = rawTerm && typeof rawTerm === 'object' ? rawTerm : null;
    const term = String(structuredTerm?.name || rawTerm || '').trim();
    const suppliedId = String(structuredTerm?.id || '').trim();
    if (!term) continue;

    if (suppliedId) {
      if (!/^\d+$/.test(suppliedId) || seenIds.has(suppliedId)) {
        if (!/^\d+$/.test(suppliedId)) unresolvedTerms.push(term);
        continue;
      }
      seenIds.add(suppliedId);
      results.push({ id: suppliedId, name: term });
      continue;
    }

    try {
      const originalEntries = [];
      const searchTerms = type === 'adinterest'
        ? getInterestDiscoverySearchTerms(term)
        : getTargetingSearchTerms(term);
      let originalMatch = null;
      for (const searchTerm of searchTerms) {
        const isAlternative = type === 'adinterest' && searchTerm !== term;
        logTargetingStage({
          ...diagnosticContext,
          stage: type === 'adinterest' ? 'interest_search' : 'behavior_search',
          outcome: 'start',
          details: {
            originalTerm: term,
            alternativeTerm: isAlternative ? searchTerm : null,
            query: searchTerm,
            diagnosticOnly: isAlternative,
            type,
            ...extraParams
          }
        });
        let response;
        try {
          response = await graphRequest({
            path: 'search',
            params: {
              type,
              q: searchTerm,
              fields: 'id,name',
              limit: 10,
              ...extraParams
            },
            accessToken,
            returnResponse: true
          });
          const searchEntries = extractTargetingSearchEntries(response);
          if (!isAlternative) originalEntries.push(...searchEntries);
          logTargetingStage({
            ...diagnosticContext,
            stage: type === 'adinterest' ? 'interest_search' : 'behavior_search',
            outcome: 'success',
            details: {
              originalTerm: term,
              alternativeTerm: isAlternative ? searchTerm : null,
              query: searchTerm,
              diagnosticOnly: isAlternative,
              type,
              httpStatus: response?.status || null,
              resultCount: searchEntries.length,
              results: searchEntries.slice(0, 10).map((entry) => ({
                id: String(entry?.id || '').trim(),
                name: String(entry?.name || '').trim()
              }))
            }
          });
        } catch (error) {
          logTargetingStage({
            ...diagnosticContext,
            stage: type === 'adinterest' ? 'interest_search' : 'behavior_search',
            outcome: 'failure',
            error,
            details: {
              originalTerm: term,
              alternativeTerm: isAlternative ? searchTerm : null,
              query: searchTerm,
              diagnosticOnly: isAlternative,
              type
            }
          });
          throw error;
        }
        if (!isAlternative) {
          originalMatch = findBestTargetingMatch(originalEntries, term, type);
          if (originalMatch) break;
        }
      }
      // Alternative search responses are diagnostic-only and can never be
      // selected for the final targeting payload.
      const best = originalMatch || (type === 'adinterest' ? null : findBestTargetingMatch(originalEntries, term, type));
      const id = String(best?.id || '').trim();
      const name = String(best?.name || '').trim();
      if (!/^\d+$/.test(id) || !name || seenIds.has(id)) {
        unresolvedTerms.push(term);
        logTargetingStage({
          ...diagnosticContext,
          stage: type === 'adinterest' ? 'interest_match' : 'behavior_match',
          outcome: 'failure',
          details: {
            originalTerm: term,
            resultCount: originalEntries.length,
            matchedCount: 0,
            alternativeSearches: Math.max(0, searchTerms.length - 1),
            unresolvedTerms: [term]
          }
        });
        continue;
      }

      seenIds.add(id);
      results.push({ id, name });
      logTargetingStage({
        ...diagnosticContext,
        stage: type === 'adinterest' ? 'interest_match' : 'behavior_match',
        outcome: 'success',
        details: { term, resultCount: originalEntries.length, matchedCount: 1, matchedId: id, matchedName: name }
      });
    } catch (error) {
      unresolvedTerms.push(term);
      console.warn(
        '[Meta Ads] Targeting lookup failed:',
        JSON.stringify({ term, type, message: extractApiErrorMessage(error) })
      );
    }
  }

  const uniqueUnresolvedTerms = [...new Set(unresolvedTerms)];
  if (uniqueUnresolvedTerms.length && allowUnresolved) {
    return {
      entries: results,
      unresolvedTerms: uniqueUnresolvedTerms,
      warning: `Meta could not resolve selected ${type === 'adinterest' ? 'interests' : 'behaviors'}: ${uniqueUnresolvedTerms.join(', ')}`
    };
  }

  if (uniqueUnresolvedTerms.length) {
    throw buildStageErrorWithDetails(
      'Ad set creation',
      `Unable to resolve selected ${type === 'adinterest' ? 'interests' : 'behaviors'}: ${uniqueUnresolvedTerms.join(', ')}`,
      { type, unresolvedTerms: uniqueUnresolvedTerms },
      400
    );
  }

  return results;
};

const sanitizeWhatsappNumber = metaCreativeService.sanitizeWhatsappNumber;
const buildCreativeDestination = metaCreativeService.buildCreativeDestination;
const getAccessiblePages = async ({ accessToken }) =>
  metaCreativeService.getAccessiblePages({ accessToken, graphRequest });
const resolveCreativePageContext = async ({ requestedPageId, accessToken }) =>
  metaCreativeService.resolveCreativePageContext({
    requestedPageId,
    accessToken,
    graphRequest,
    env: getEnvConfig(),
    buildStageErrorWithDetails
  });
const uploadCreativeAsset = async ({ fileBuffer, fileName, mediaUrl, mediaType, userId, adAccountId }) =>
  metaCreativeService.uploadCreativeAsset({
    fileBuffer,
    fileName,
    mediaUrl,
    mediaType,
    userId,
    adAccountId,
    shouldUseMockMode,
    getAccessContextForUser,
    getEnvConfig,
    graphRequest,
    buildAdAccountPath,
    buildStageErrorWithDetails,
    extractApiErrorMessage
  });

const getSetupBundle = async ({ userId } = {}) => {
  if (shouldUseMockMode()) {
    const connection = userId ? await MetaAdsConnection.findOne({ userId }).lean() : null;
    return {
      mode: 'mock',
      connected: true,
      adAccountId: connection?.selectedAdAccountId || 'act_mock_account',
      selectedAdAccountId: toCanonicalAdAccountId(connection?.selectedAdAccountId || 'act_mock_account'),
      pageId: connection?.selectedPageId || 'mock-page',
      selectedPageId: connection?.selectedPageId || 'mock-page',
      selectedWhatsappNumber: connection?.selectedWhatsappNumber || '',
      linkedWhatsappNumber: connection?.selectedWhatsappNumber || '',
      pages: [
        { id: connection?.selectedPageId || '615785750230178', name: 'Technovo Demo Page' }
      ],
      availablePages: [
        { id: connection?.selectedPageId || '615785750230178', name: 'Technovo Demo Page' }
      ],
      businesses: [
        { id: 'mock-business-1', name: 'Technovo Demo Business' }
      ],
      adAccounts: [
        { id: connection?.selectedAdAccountId || 'act_mock_account', name: 'Technovo Demo Ad Account' }
      ],
      availableAdAccounts: [
        { id: toCanonicalAdAccountId(connection?.selectedAdAccountId || 'act_mock_account'), name: 'Technovo Demo Ad Account' }
      ],
      whatsappNumbers: [
        { id: 'mock-waba-1', display_phone_number: connection?.selectedWhatsappNumber || '+91 98765 43210' }
      ],
      availableWhatsappNumbers: [
        { id: 'mock-waba-1', display_phone_number: connection?.selectedWhatsappNumber || '+91 98765 43210' }
      ]
    };
  }

  const accessContext = await getAccessContextForUser(userId);
  if (!userId || !accessContext?.accessToken || !['user', 'admin'].includes(accessContext.source)) {
    const setupError =
      accessContext?.source === 'user-token-invalid'
        ? 'Stored Meta token could not be decrypted in this backend environment. Use the same backend for OAuth + dashboard, or keep META_TOKEN_ENCRYPTION_KEY/JWT_SECRET consistent, then reconnect Meta.'
        : 'Meta access is not configured for this admin.';

    return {
      mode: 'disconnected',
      connected: false,
      adAccountId: '',
      selectedAdAccountId: '',
      pageId: '',
      selectedPageId: '',
      selectedWhatsappNumber: '',
      linkedWhatsappNumber: '',
      pages: [],
      availablePages: [],
      businesses: [],
      adAccounts: [],
      availableAdAccounts: [],
      whatsappNumbers: [],
      availableWhatsappNumbers: [],
      setupError,
      authSource: accessContext?.source || 'none',
      profileName: ''
    };
  }

  const warnings = [];
  const savedSelection = accessContext.connection || {};

  const [pagesResult, businessesResult, adAccountsResult, pageDetailsResult] = await Promise.allSettled([
    graphRequest({
      path: 'me/accounts',
      params: { fields: 'id,name,access_token,instagram_business_account{id,username}' },
      accessToken: accessContext.accessToken
    }),
    graphRequest({
      path: 'me/businesses',
      params: { fields: 'id,name' },
      accessToken: accessContext.accessToken
    }),
    graphRequest({
      path: 'me/adaccounts',
      params: { fields: 'id,name,account_status,currency,amount_spent' },
      accessToken: accessContext.accessToken
    }),
    savedSelection.selectedPageId
      ? graphRequest({
          path: savedSelection.selectedPageId,
          params: { fields: 'id,name,whatsapp_business_account{id,name,phone_numbers{display_phone_number,id}}' },
          accessToken: accessContext.accessToken
        })
      : Promise.resolve(null)
  ]);

  const pages =
    pagesResult.status === 'fulfilled' && Array.isArray(pagesResult.value?.data)
      ? pagesResult.value.data
      : [];
  if (pagesResult.status === 'rejected') {
    warnings.push(`Pages: ${extractApiErrorMessage(pagesResult.reason)}`);
  }

  const businesses =
    businessesResult.status === 'fulfilled' && Array.isArray(businessesResult.value?.data)
      ? businessesResult.value.data
      : [];
  if (businessesResult.status === 'rejected') {
    warnings.push(`Businesses: ${extractApiErrorMessage(businessesResult.reason)}`);
  }

  const adAccounts =
    adAccountsResult.status === 'fulfilled' && Array.isArray(adAccountsResult.value?.data)
      ? adAccountsResult.value.data.map(normalizeMetaAdAccountRecord)
      : [];
  if (adAccountsResult.status === 'rejected') {
    warnings.push(`Ad accounts: ${extractApiErrorMessage(adAccountsResult.reason)}`);
  }

  const fallbackAccessiblePageId = String(pages[0]?.id || '').trim();
  const requestedPageId = String(savedSelection.selectedPageId || fallbackAccessiblePageId || '').trim();
  const accessiblePageIds = new Set(pages.map((page) => String(page?.id || '').trim()).filter(Boolean));
  let selectedPageRecord =
    (requestedPageId && pages.find((page) => String(page?.id || '').trim() === requestedPageId)) ||
    pages[0] ||
    null;
  let selectedPageId =
    (requestedPageId && accessiblePageIds.has(requestedPageId) ? requestedPageId : '') ||
    fallbackAccessiblePageId ||
    '';
  const selectedAdAccountId = toCanonicalAdAccountId(savedSelection.selectedAdAccountId || '');
  let whatsappNumbers = [];

  if (pageDetailsResult.status === 'fulfilled' && pageDetailsResult.value) {
    whatsappNumbers =
      pageDetailsResult.value?.whatsapp_business_account?.phone_numbers?.data ||
      pageDetailsResult.value?.whatsapp_business_account?.phone_numbers ||
      [];
    selectedPageId = String(pageDetailsResult.value?.id || selectedPageId || '').trim();
    selectedPageRecord =
      pages.find((page) => String(page?.id || '').trim() === selectedPageId) ||
      selectedPageRecord ||
      null;
  } else if (pageDetailsResult.status === 'rejected') {
    warnings.push(`Page details: ${extractApiErrorMessage(pageDetailsResult.reason)}`);
  }

  const selectedPageName = String(
    selectedPageRecord?.name ||
      savedSelection.selectedPageName ||
      pageDetailsResult.value?.name ||
      ''
  ).trim();
  const selectedPageAccessToken = String(
    selectedPageRecord?.access_token ||
      decryptMetaToken(savedSelection.selectedPageAccessToken || '') ||
      ''
  ).trim();

  if (selectedPageId && !whatsappNumbers.length && (!pageDetailsResult.value || String(pageDetailsResult.value?.id || '').trim() !== selectedPageId)) {
    try {
      const selectedPageDetails = await graphRequest({
        path: selectedPageId,
        params: { fields: 'id,name,whatsapp_business_account{id,name,phone_numbers{display_phone_number,id}}' },
        accessToken: accessContext.accessToken
      });

      whatsappNumbers =
        selectedPageDetails?.whatsapp_business_account?.phone_numbers?.data ||
        selectedPageDetails?.whatsapp_business_account?.phone_numbers ||
        [];
    } catch (error) {
      warnings.push(`Selected page details: ${extractApiErrorMessage(error)}`);
    }
  }

  const storedSelectedPageToken = decryptMetaToken(savedSelection.selectedPageAccessToken || '');
  const shouldPersistPageSelection =
    Boolean(userId && selectedPageId) &&
    (
      selectedPageId !== String(savedSelection.selectedPageId || '').trim() ||
      selectedPageName !== String(savedSelection.selectedPageName || '').trim() ||
      (selectedPageAccessToken && selectedPageAccessToken !== storedSelectedPageToken)
    );

  if (userId && shouldPersistPageSelection) {
    await MetaAdsConnection.updateOne(
      { userId },
      {
        $set: {
          selectedPageId,
          selectedPageName,
          selectedPageAccessToken: selectedPageAccessToken ? encryptMetaToken(selectedPageAccessToken) : String(savedSelection.selectedPageAccessToken || ''),
          lastValidatedAt: new Date()
        }
      }
    );
  }

  if (!selectedPageId && requestedPageId) {
    warnings.push('Page access: Reconnect Facebook and grant page access so a valid Facebook Page can be used for ad creatives.');
  }

  if (pages.length) {
    console.log(
      '[Meta OAuth] Page assets loaded',
      JSON.stringify({
        userId: String(userId || ''),
        pagesCount: pages.length,
        pages: pages.map(summarizePage)
      })
    );
  }

  const hasConnectedAuth = Boolean(accessContext?.accessToken && ['user', 'admin'].includes(accessContext.source));
  const hasAnyLiveData = Boolean(
    pages.length || businesses.length || adAccounts.length || whatsappNumbers.length || selectedAdAccountId
  );
  if (hasAnyLiveData) {
    return {
      mode: warnings.length ? 'live-partial' : 'live',
      connected: true,
      adAccountId: selectedAdAccountId,
      selectedAdAccountId,
      pageId: selectedPageId,
      selectedPageId,
      selectedPageName,
      pageAccessReady: Boolean(selectedPageAccessToken),
      selectedWhatsappNumber: savedSelection.selectedWhatsappNumber || whatsappNumbers[0]?.display_phone_number || '',
      linkedWhatsappNumber: savedSelection.selectedWhatsappNumber || whatsappNumbers[0]?.display_phone_number || '',
      pages: pages.map(summarizePage),
      availablePages: pages.map(summarizePage),
      businesses,
      adAccounts,
      availableAdAccounts: adAccounts,
      whatsappNumbers,
      availableWhatsappNumbers: whatsappNumbers,
      setupError: warnings.join(' | '),
      authSource: accessContext.source,
      profileName: accessContext.connection?.name || ''
    };
  }

  if (hasConnectedAuth) {
    const setupWarning =
      warnings.join(' | ') ||
      'Meta account is connected, but ad accounts/pages could not be loaded. Reconnect and grant required Meta permissions.';

    return {
      mode: 'live-partial',
      connected: true,
      adAccountId: savedSelection.selectedAdAccountId || '',
      selectedAdAccountId: toCanonicalAdAccountId(savedSelection.selectedAdAccountId || ''),
      pageId: savedSelection.selectedPageId || '',
      selectedPageId: savedSelection.selectedPageId || '',
      selectedPageName: savedSelection.selectedPageName || '',
      pageAccessReady: Boolean(decryptMetaToken(savedSelection.selectedPageAccessToken || '')),
      selectedWhatsappNumber: savedSelection.selectedWhatsappNumber || '',
      linkedWhatsappNumber: savedSelection.selectedWhatsappNumber || '',
      pages: pages.map(summarizePage),
      availablePages: pages.map(summarizePage),
      businesses,
      adAccounts,
      availableAdAccounts: adAccounts,
      whatsappNumbers,
      availableWhatsappNumbers: whatsappNumbers,
      setupError: setupWarning,
      authSource: accessContext.source,
      profileName: accessContext.connection?.name || ''
    };
  }

  const fallback = {
    mode: 'disconnected',
    connected: false,
    adAccountId: savedSelection.selectedAdAccountId || '',
    pageId: savedSelection.selectedPageId || '',
    selectedPageName: savedSelection.selectedPageName || '',
    pageAccessReady: Boolean(decryptMetaToken(savedSelection.selectedPageAccessToken || '')),
    selectedWhatsappNumber: savedSelection.selectedWhatsappNumber || '',
    pages: pages.map(summarizePage),
    businesses,
    adAccounts,
    whatsappNumbers,
      setupError: warnings.join(' | ') || 'Meta setup could not be loaded for this admin.',
      authSource: accessContext.source,
      profileName: accessContext.connection?.name || ''
  };

  console.warn('Meta Ads setup fallback enabled:', fallback.setupError);
  return fallback;
};

const getPageLeads = async ({ userId, formId = '', limit = 25, fetchAll = false } = {}) => {
  const accessContext = await getAccessContextForUser(userId);
  const selectedPageId = String(accessContext?.connection?.selectedPageId || '').trim();
  const resolvedFormId = String(formId || accessContext?.adminMetaConfig?.leadFormId || '').trim();
  const pageAccessToken = String(
    accessContext?.adminMetaConfig?.pageAccessToken ||
      decryptMetaToken(accessContext?.connection?.selectedPageAccessToken || '') ||
      ''
  ).trim();

  if (!pageAccessToken) {
    const error = new Error('A Facebook Page access token is required to load leads.');
    error.status = 400;
    throw error;
  }

  const fetchLeadForms = async () => {
    if (!selectedPageId) return [];
    const response = await graphRequest({
      path: `${selectedPageId}/leadgen_forms`,
      params: {
        fields: 'id,name,created_time',
        limit: 100
      },
      accessToken: pageAccessToken,
      apiVersion: accessContext.apiVersion
    });
    return Array.isArray(response?.data) ? response.data : [];
  };

  const isInvalidLeadFormError = (error = {}) => {
    const code = Number(error?.response?.data?.error?.code || error?.response?.data?.code || error?.code || 0);
    const subcode = Number(error?.response?.data?.error?.error_subcode || error?.response?.data?.error_subcode || 0);
    const message = String(
      error?.response?.data?.error?.message ||
        error?.response?.data?.message ||
        error?.message ||
        ''
    ).toLowerCase();
    return (
      code === 100 &&
      (
        subcode === 33 ||
        message.includes('nonexisting field (leads)') ||
        message.includes('unsupported get request') ||
        message.includes('does not exist')
      )
    );
  };

  const tryFetchLeadsForForm = async (candidateFormId) => {
    const collected = [];
    const seenCursors = new Set();
    let after;
    let response;
    do {
      response = await graphRequest({
      path: `${candidateFormId}/leads`,
      params: {
        fields: 'id,created_time,field_data,ad_id,form_id,campaign_id',
        limit: Math.max(1, Math.min(Number(limit) || 25, 100)),
        ...(after ? { after } : {})
      },
      accessToken: pageAccessToken,
      apiVersion: accessContext.apiVersion
      });
      collected.push(...(Array.isArray(response?.data) ? response.data : []));
      after = response?.paging?.next ? response?.paging?.cursors?.after : null;
      if (fetchAll && after && seenCursors.has(after)) {
        throw new Error('Unable to retrieve all Meta leads: repeated pagination cursor.');
      }
      if (after) seenCursors.add(after);
    } while (fetchAll && after);
    return { ...response, data: collected };
  };

  // A configured form can be read even when Page form discovery is unavailable.
  let lastError = null;
  if (resolvedFormId) {
    try {
      const response = await tryFetchLeadsForForm(resolvedFormId);
      return {
        formId: resolvedFormId,
        resolvedFormId,
        leads: Array.isArray(response?.data) ? response.data : [],
        paging: response?.paging || null
      };
    } catch (error) {
      if (!isInvalidLeadFormError(error) || !selectedPageId) throw error;
      lastError = error;
    }
  }

  const leadForms = await fetchLeadForms();
  const fallbackFormIds = leadForms
    .map((form) => ({
      id: String(form?.id || '').trim(),
      createdTime: String(form?.created_time || '').trim()
    }))
    .filter((form) => form.id)
    .sort((left, right) => new Date(right.createdTime || 0).getTime() - new Date(left.createdTime || 0).getTime())
    .map((form) => form.id);

  const candidateFormIds = Array.from(new Set(fallbackFormIds.filter((id) => id !== resolvedFormId)));

  console.log('[Meta Leads] Lead form resolution context:', {
    selectedPageId,
    requestedFormId: resolvedFormId,
    candidateFormIds
  });

  let response = null;
  let effectiveFormId = '';

  for (const candidateFormId of candidateFormIds) {
    try {
      response = await tryFetchLeadsForForm(candidateFormId);
      effectiveFormId = candidateFormId;
      break;
    } catch (error) {
      lastError = error;
      if (!isInvalidLeadFormError(error)) {
        throw error;
      }
      console.warn('[Meta Leads] Invalid lead form id, trying next candidate:', candidateFormId);
    }
  }

  if (!response) {
    if (lastError) throw lastError;
    if (!candidateFormIds.length) {
      const error = new Error(
        selectedPageId
          ? 'No lead forms were found for the connected Facebook Page.'
          : 'Connect a Facebook Page with lead forms to load Meta leads.'
      );
      error.status = 404;
      throw error;
    }
    throw lastError || new Error('Unable to resolve a valid Meta lead form ID.');
  }

  const leads = Array.isArray(response?.data) ? response.data : [];

  return {
    formId: resolvedFormId,
    resolvedFormId: effectiveFormId,
    leads,
    paging: response?.paging || null
  };
};

const toCheckResult = (result, mapSuccess) => {
  if (result.status === 'fulfilled') {
    const mapped = mapSuccess ? mapSuccess(result.value) : result.value;
    return {
      ok: true,
      ...mapped
    };
  }

  return {
    ok: false,
    error: extractApiErrorMessage(result.reason)
  };
};

const getConnectionDiagnostics = async ({ userId } = {}) => {
  const env = getEnvConfig();
  const accessContext = await getAccessContextForUser(userId);
  const selectedPageId = String(accessContext?.connection?.selectedPageId || '').trim();
  const selectedAdAccountId = toCanonicalAdAccountId(accessContext?.connection?.selectedAdAccountId || '');

  if (!userId || !accessContext?.accessToken || !['user', 'admin'].includes(accessContext.source)) {
    const disconnectedError =
      accessContext?.source === 'user-token-invalid'
        ? 'Stored Meta token could not be decrypted in this backend environment. Reconnect Meta after aligning META_TOKEN_ENCRYPTION_KEY/JWT_SECRET across environments.'
        : 'Meta access is not configured for this admin.';

    return {
      env: {
        apiVersion: env.apiVersion,
        hasAccessToken: false,
        hasAdAccountId: false,
        hasPageId: false,
        hasPageAccessToken: false,
        forceMock: env.forceMock,
        authSource: accessContext?.source || 'none',
        connectedProfileName: ''
      },
      checks: {
        profile: { ok: false, error: disconnectedError },
        businesses: { ok: false, error: disconnectedError },
        pages: { ok: false, error: disconnectedError },
        pageDetails: { ok: false, error: 'No page selected for this admin.' },
        adAccount: { ok: false, error: 'No ad account selected for this admin.' }
      },
      warnings: [disconnectedError],
      summary: {
        healthy: false,
        mode: 'disconnected',
        accessiblePages: 0,
        accessibleBusinesses: 0
      },
      targets: {
        pageId: '',
        adAccountId: '',
        apiVersion: env.apiVersion,
        graphBaseUrl: GRAPH_BASE_URL
      }
    };
  }

  const checks = await Promise.allSettled([
    graphRequest({
      path: 'me',
      params: { fields: 'id,name' },
      accessToken: accessContext.accessToken
    }),
    graphRequest({
      path: 'me/businesses',
      params: { fields: 'id,name' },
      accessToken: accessContext.accessToken
    }),
    graphRequest({
      path: 'me/accounts',
      params: { fields: 'id,name,instagram_business_account{id,username}' },
      accessToken: accessContext.accessToken
    }),
    selectedPageId
      ? graphRequest({
          path: selectedPageId,
          params: { fields: 'id,name,whatsapp_business_account{id,name,phone_numbers{display_phone_number,id}}' },
          accessToken: accessContext.accessToken
        })
      : Promise.reject(new Error('No Meta page selected for this user')),
    selectedAdAccountId
      ? graphRequest({
          path: buildAdAccountPath(selectedAdAccountId),
          params: { fields: 'id,name,account_status,currency,timezone_name' },
          accessToken: accessContext.accessToken
        })
      : Promise.reject(new Error('No Meta ad account selected for this user'))
  ]);

  const [meResult, businessesResult, pagesResult, pageDetailsResult, adAccountResult] = checks;

  const diagnostics = {
    env: {
      apiVersion: env.apiVersion,
      hasAccessToken: Boolean(accessContext.accessToken),
      hasAdAccountId: Boolean(selectedAdAccountId),
      hasPageId: Boolean(selectedPageId),
      hasPageAccessToken: Boolean(decryptMetaToken(accessContext?.connection?.selectedPageAccessToken || '')),
      forceMock: env.forceMock,
      authSource: accessContext.source,
      connectedProfileName: accessContext.connection?.name || ''
    },
    checks: {
      profile: toCheckResult(meResult, (value) => ({
        data: value || null
      })),
      businesses: toCheckResult(businessesResult, (value) => ({
        count: Array.isArray(value?.data) ? value.data.length : 0,
        data: value?.data || []
      })),
      pages: toCheckResult(pagesResult, (value) => ({
        count: Array.isArray(value?.data) ? value.data.length : 0,
        data: value?.data || []
      })),
      pageDetails: toCheckResult(pageDetailsResult, (value) => ({
        data: value || null
      })),
      adAccount: toCheckResult(adAccountResult, (value) => ({
        data: value || null
      }))
    }
  };

  const warnings = [];
  Object.entries(diagnostics.checks).forEach(([key, value]) => {
    if (!value.ok) {
      warnings.push(`${key}: ${value.error}`);
    }
  });

  diagnostics.warnings = warnings;
  diagnostics.summary = {
    healthy: warnings.length === 0,
    mode: warnings.length === 0 ? 'live' : 'live-diagnostics',
    accessiblePages: diagnostics.checks.pages.count || 0,
    accessibleBusinesses: diagnostics.checks.businesses.count || 0
  };

  diagnostics.targets = {
    pageId: selectedPageId,
    pageAccessReady: Boolean(decryptMetaToken(accessContext?.connection?.selectedPageAccessToken || '')),
    adAccountId: selectedAdAccountId,
    apiVersion: env.apiVersion,
    graphBaseUrl: GRAPH_BASE_URL
  };

  return diagnostics;
};

const getAdPreviews = async ({ userId, adId, placements = [] } = {}) => {
  if (shouldUseMockMode()) {
    return {
      adId: String(adId || '').trim(),
      previews: normalizePreviewPlacements(placements).map((placement) => ({
        key: placement.key,
        label: placement.label,
        adFormat: placement.adFormat,
        html:
          `<div style="font-family:Arial,sans-serif;padding:24px;border:1px solid #dbe4f0;border-radius:16px;">` +
          `<strong>${placement.label}</strong><p>Mock preview is enabled. Connect live Meta credentials to render the real iframe.</p></div>`,
        source: 'mock'
      })),
      meta: { source: 'mock' }
    };
  }

  const accessContext = await ensureConnectedMetaUser(userId, 'Ad preview');
  const resolvedAdId = String(adId || '').trim();
  if (!/^\d+$/.test(resolvedAdId)) {
    throw buildStageErrorWithDetails(
      'Ad preview',
      'A valid Meta Ad ID is required. Use the numeric ad.id returned by Meta, not a campaign ID.',
      { adId: resolvedAdId },
      400
    );
  }

  const authConfig = resolveMetaCampaignAuthConfig(accessContext);
  await verifyMetaAdsManagementPermission({
    accessToken: accessContext.accessToken,
    appId: authConfig.appId,
    appSecret: authConfig.appSecret,
    apiVersion: accessContext.apiVersion
  });

  const previewPlacements = normalizePreviewPlacements(placements);
  const previews = [];

  for (const placement of previewPlacements) {
    try {
      const response = await graphRequest({
        path: `${resolvedAdId}/previews`,
        params: {
          ad_format: placement.adFormat
        },
        accessToken: accessContext.accessToken,
        apiVersion: accessContext.apiVersion
      });

      const html = extractPreviewHtml(response) || '';
      previews.push({
        key: placement.key,
        label: placement.label,
        adFormat: placement.adFormat,
        html,
        source: 'meta-graph'
      });
    } catch (error) {
      console.warn(
        '[Meta Ad Preview] Failed to load preview:',
        JSON.stringify({
          adId: resolvedAdId,
          placement: placement.key,
          message: extractApiErrorMessage(error),
          code: error?.response?.data?.error?.code || error?.response?.data?.code || null
        })
      );
      throw buildStageErrorWithDetails(
        'Ad preview',
        `Unable to load the ${placement.label} preview from Meta.`,
        {
          adId: resolvedAdId,
          placement: placement.key,
          metaError: normalizeMetaApiError(error)
        },
        error?.response?.status || 502
      );
    }
  }

  return {
    adId: resolvedAdId,
    previews,
    meta: {
      source: 'meta-graph',
      requestedPlacements: previewPlacements.map((placement) => placement.key)
    }
  };
};

const getAdAccountBillingSummary = async ({ userId, forceRefresh = false } = {}) => {
  const accessContext = await ensureConnectedMetaUser(userId, 'Meta billing');
  // Read this user's saved selection even when credentials come from an owner.
  const connection = await MetaAdsConnection.findOne({ userId }).select('selectedAdAccountId').lean();
  let selectedAdAccountId = toCanonicalAdAccountId(connection?.selectedAdAccountId ||
    accessContext?.connection?.selectedAdAccountId || '');
  if (!selectedAdAccountId) {
    const adminMetaConfig = await getMetaConfigByUserId(userId, { throwOnError: true });
    selectedAdAccountId = toCanonicalAdAccountId(adminMetaConfig?.adAccountId || '');
  }

  if (!selectedAdAccountId) {
    throw buildStageErrorWithDetails(
      'Meta billing',
      'No Meta ad account selected for this user.',
      { userId: userId || '' },
      400
    );
  }

  try {
    // A direct lookup avoids account-list pagination and stale access validation.
    const account = await graphRequest({
      path: buildAdAccountPath(selectedAdAccountId),
      params: { fields: 'id' },
      accessToken: accessContext.accessToken,
      apiVersion: accessContext.apiVersion,
      bypassCache: true
    });
    if (toCanonicalAdAccountId(account?.id) !== selectedAdAccountId) {
      throw new Error('Selected account was not returned by Meta.');
    }
  } catch (error) {
    throw buildStageErrorWithDetails(
      'Meta billing',
      'Unable to access the selected Meta ad account with the current Meta connection. Verify account access before requesting billing.',
      { adAccountId: selectedAdAccountId },
      error?.response?.status || error?.status || 403
    );
  }

  if (forceRefresh) {
    invalidateMetaGraphCacheEntries({
      accessToken: accessContext.accessToken,
      apiVersion: accessContext.apiVersion,
      paths: [buildAdAccountPath(selectedAdAccountId)]
    });
  }

  const adAccount = await graphRequest({
    path: buildAdAccountPath(selectedAdAccountId),
    params: {
      fields:
        'id,name,account_status,currency,amount_spent,balance,spend_cap,funding_source_details,is_prepay_account,business,owner'
    },
    accessToken: accessContext.accessToken,
    apiVersion: accessContext.apiVersion,
    bypassCache: forceRefresh
  });

  if (toCanonicalAdAccountId(adAccount?.id) !== selectedAdAccountId) {
    throw buildStageErrorWithDetails('Meta billing', 'Meta returned billing for an unexpected ad account.',
      { adAccountId: selectedAdAccountId }, 502);
  }

console.log(
  '[META BILLING ACCOUNT RESPONSE]',
  JSON.stringify(
    {
      id: adAccount?.id,
      name: adAccount?.name,
      currency: adAccount?.currency,
      amount_spent: adAccount?.amount_spent,
      balance: adAccount?.balance,
      spend_cap: adAccount?.spend_cap,
      is_prepay_account: adAccount?.is_prepay_account,
      funding_source_details: adAccount?.funding_source_details
    },
    null,
    2
  )
);

  const normalizedCurrency = String(adAccount?.currency || 'INR').trim() || 'INR';
  const parseMoney = (value) => {
    if (value === null || value === undefined || String(value).trim() === '') return null;
    const amount = Number(value);
    return Number.isFinite(amount) ? amount : null;
  };
  let availableFunds = null;

  // Meta's `balance` field is the bill amount due. The prepaid funds shown in
  // Payment settings are represented by the account's funding_source_details.
  // This is an AdAccount field (MANAGE permission required), not a guaranteed
  // funding_source_details edge. Read it from the account response first.
  const isPrepayAccount =
    adAccount?.is_prepay_account === true ||
    adAccount?.is_prepay_account === 1 ||
    String(adAccount?.is_prepay_account || '').trim().toLowerCase() === 'true';
  if (isPrepayAccount) {
    const parseFundingAmount = (entry = {}) => {
      const parseFormattedAmount = (value) => {
        const normalized = String(value || '').replace(/[\u00a0\u202f]/g, ' ').trim();
        if (!normalized) return null;
        const match = normalized.match(/-?\d[\d,]*(?:\.\d+)?/);
        return match ? parseMoney(match[0].replace(/,/g, '')) : null;
      };

      for (const candidate of [entry?.display_amount, entry?.display_string]) {
        const parsedDisplayAmount = parseFormattedAmount(candidate);
        if (parsedDisplayAmount !== null) return parsedDisplayAmount;
      }
      return parseMoney(entry?.amount);
    };
    const sourceType = (entry = {}) => String(entry?.type ?? '').trim().toUpperCase();
    const isStoredBalance = (entry = {}) =>
      sourceType(entry) === 'STORED_BALANCE' || Number(entry?.type) === 20;
    const accountFundingDetails = adAccount?.funding_source_details;
    let fundingSources = Array.isArray(accountFundingDetails)
      ? accountFundingDetails
      : accountFundingDetails && typeof accountFundingDetails === 'object'
        ? (Array.isArray(accountFundingDetails.data) ? accountFundingDetails.data : [accountFundingDetails])
        : [];

    // Some Graph API responses expose the details through this edge instead
    // of including the field payload. Keep it as a fallback only.
    if (!fundingSources.length) {
      try {
        const fundingResponse = await graphRequest({
          path: `${buildAdAccountPath(selectedAdAccountId)}/funding_source_details`,
          params: { fields: 'id,type,amount,currency,display_amount,coupon,coupons' },
          accessToken: accessContext.accessToken,
          apiVersion: accessContext.apiVersion,
          bypassCache: forceRefresh
        });
        fundingSources = Array.isArray(fundingResponse?.data)
          ? fundingResponse.data
          : Array.isArray(fundingResponse)
            ? fundingResponse
            : [];
      } catch {
        // Missing MANAGE permission leaves available funds unavailable.
      }
    }

    const storedBalanceSources = fundingSources.filter(isStoredBalance);
    const availableBalanceSources = storedBalanceSources.length ? storedBalanceSources : fundingSources;
    const storedBalanceAmounts = availableBalanceSources
      .map(parseFundingAmount)
      .filter((amount) => amount !== null);
    const storedBalance = storedBalanceAmounts.reduce((total, amount) => total + amount, 0);
    const couponEntries = fundingSources.flatMap((entry) => [
      ...(Array.isArray(entry?.coupons) ? entry.coupons : []),
      ...(entry?.coupon && typeof entry.coupon === 'object' ? [entry.coupon] : [])
    ]);
    const couponAmounts = couponEntries
      .map(parseFundingAmount)
      .filter((amount) => amount !== null);
    const couponBalance = couponAmounts.reduce((total, amount) => total + amount, 0);

    if (storedBalanceAmounts.length || couponAmounts.length) {
      availableFunds = storedBalance + couponBalance;
    }
  }

  return {
    adAccount: {
      id: String(adAccount?.id || selectedAdAccountId),
      name: String(adAccount?.name || ''),
      currency: normalizedCurrency,
      accountStatus: adAccount?.account_status ?? null,
      ownerName: String(adAccount?.owner?.name || ''),
      businessName: String(adAccount?.business?.name || '')
    },
    billing: {
      amountSpent: parseMoney(adAccount?.amount_spent),
      availableFunds,
      currentBalance: parseMoney(adAccount?.balance),
      spendCap: parseMoney(adAccount?.spend_cap),
      fundingSourceType: String(adAccount?.funding_source_details?.type || ''),
      fundingSourceDisplay: String(
        adAccount?.funding_source_details?.display_string ||
          adAccount?.funding_source_details?.id ||
          ''
      )
    },
    meta: {
      source: 'meta-graph',
      isPrepayAccount,
      fundingDetailsReturned: Boolean(adAccount?.funding_source_details),
      note: 'availableFunds is derived from prepaid stored-balance funding sources and coupons; currentBalance is Meta amount due.'
    }
  };
};

const exchangeCodeForAccessToken = async ({ code, redirectUri, appId, appSecret, apiVersion }) =>
  metaAuthService.exchangeCodeForAccessToken({ code, redirectUri, appId, appSecret, apiVersion });

const getUserAdAccounts = async ({ userId } = {}) => {
  if (shouldUseMockMode()) {
    const setup = await getSetupBundle({ userId });
    return (setup.adAccounts || []).map(normalizeMetaAdAccountRecord);
  }

  const accessContext = await ensureConnectedMetaUser(userId, 'Meta account selection');
  try {
    const response = await graphRequest({
      path: 'me/adaccounts',
      params: { fields: 'id,name,account_status,currency,amount_spent' },
      accessToken: accessContext.accessToken
    });

    return Array.isArray(response?.data) ? response.data.map(normalizeMetaAdAccountRecord) : [];
  } catch (error) {
    if (error?.metaRateLimited || error?.status === 429) {
      const fallbackAccountId = toCanonicalAdAccountId(accessContext.connection?.selectedAdAccountId || '');
      logMetaGraphEvent('fallback-adaccounts', {
        userId: String(userId || ''),
        fallbackAccountId
      });

      return fallbackAccountId
        ? [normalizeMetaAdAccountRecord({
            id: fallbackAccountId,
            name: accessContext.connection?.name || 'Selected Meta Ad Account'
          })]
        : [];
    }

    throw error;
  }
};

const mapMetaObjectiveToCrudObjective = (objective) => {
  const normalizedObjective = String(objective || '').trim().toUpperCase();

  switch (normalizedObjective) {
    case 'OUTCOME_TRAFFIC':
      return 'traffic';
    case 'OUTCOME_ENGAGEMENT':
      return 'engagement';
    case 'OUTCOME_LEADS':
      return 'leads';
    case 'OUTCOME_SALES':
      return 'sales';
    case 'OUTCOME_AWARENESS':
    default:
      return 'awareness';
  }
};

const mapMetaStatusToCrudStatus = (status, effectiveStatus) => {
  const normalized = String(effectiveStatus || status || '').trim().toUpperCase();

  if (['ACTIVE', 'IN_PROCESS'].includes(normalized)) {
    return 'active';
  }
  if (
    [
      'PAUSED',
      'CAMPAIGN_PAUSED',
      'ADSET_PAUSED',
      'AD_PAUSED'
    ].includes(normalized)
  ) {
    return 'paused';
  }
  if (['ARCHIVED', 'DELETED'].includes(normalized)) {
    return 'archived';
  }
  if (['COMPLETED', 'WITH_ISSUES'].includes(normalized)) {
    return 'ended';
  }

  return 'draft';
};

const toMoneyAmount = (value) => {
  const parsed = Number(value);
  return Number.isFinite(parsed) ? parsed / 100 : 0;
};

const normalizeMetaDateValue = (value) => {
  const normalized = String(value || '').trim();
  if (!normalized) return '';
  if (/^1970-01-01T/i.test(normalized)) return '';
  return normalized;
};

const normalizeCreativeAssetUrl = (value) => {
  const raw = String(value || '').trim();
  if (!raw) return '';

  if (/^(https?:)?\/\//i.test(raw) || raw.startsWith('/') || raw.startsWith('data:image/')) {
    return raw;
  }

  return '';
};

const extractRemoteCreativeImageUrl = (creative = {}) => {
  const candidates = [
    creative?.image_url,
    creative?.thumbnail_url,
    creative?.picture,
    creative?.image_hash,
    creative?.object_story_spec?.link_data?.image_url,
    creative?.object_story_spec?.link_data?.picture,
    creative?.object_story_spec?.link_data?.image_hash,
    creative?.object_story_spec?.photo_data?.url,
    creative?.object_story_spec?.photo_data?.image_hash,
    creative?.object_story_spec?.video_data?.image_url,
    creative?.object_story_spec?.video_data?.thumbnail_url,
    creative?.asset_feed_spec?.images?.[0]?.url,
    creative?.asset_feed_spec?.images?.[0]?.image_url,
    creative?.asset_feed_spec?.images?.[0]?.hash,
    creative?.asset_feed_spec?.image_urls?.[0],
    creative?.asset_feed_spec?.bodies?.[0]?.text
  ];

  for (const candidate of candidates) {
    const normalized = normalizeCreativeAssetUrl(candidate);
    if (normalized) return normalized;
  }

  return '';
};

const extractRemoteCreativeImageHash = (creative = {}) => {
  const candidates = [
    creative?.image_hash,
    creative?.object_story_spec?.link_data?.image_hash,
    creative?.object_story_spec?.photo_data?.image_hash,
    creative?.asset_feed_spec?.images?.[0]?.hash,
    creative?.asset_feed_spec?.image_hash
  ];

  for (const candidate of candidates) {
    const raw = String(candidate || '').trim();
    if (raw) return raw;
  }

  return '';
};

const lookupMetaImageUrlByHash = async ({ adAccountId, accessToken, imageHash }) => {
  const normalizedHash = String(imageHash || '').trim();
  if (!normalizedHash) return '';

  try {
    const response = await graphRequest({
      path: buildAdAccountPath(adAccountId, 'adimages'),
      params: {
        hashes: JSON.stringify([normalizedHash]),
        fields: 'hash,url,permalink_url,original_width,original_height'
      },
      accessToken
    });

    const images = response?.images || {};
    const imageRecord = images[normalizedHash] || Object.values(images)[0] || null;
    const url = String(imageRecord?.url || imageRecord?.permalink_url || '').trim();
    return normalizeCreativeAssetUrl(url);
  } catch (error) {
    console.warn(
      '[Meta Ads] Unable to resolve image hash',
      JSON.stringify({
        adAccountId,
        imageHash: normalizedHash,
        message: extractApiErrorMessage(error)
      })
    );
    return '';
  }
};

const getCampaignInsightsFromRow = (row = {}) => {
  const actions = Array.isArray(row?.actions) ? row.actions : [];
  const leadAction = actions.find((item) => String(item?.action_type || '').toLowerCase().includes('lead'));
  const actionValues = Array.isArray(row?.action_values) ? row.action_values : [];
  const purchaseTypes = [
    'omni_purchase',
    'offsite_conversion.fb_pixel_purchase',
    'onsite_conversion.purchase',
    'purchase',
    'mobile_app_purchase'
  ];
  const purchaseValue = purchaseTypes
    .map((type) => actionValues.find((item) => String(item?.action_type || '').toLowerCase() === type))
    .find(Boolean);
  const purchaseRoas = (Array.isArray(row?.purchase_roas) ? row.purchase_roas : [])
    .find((item) => purchaseTypes.includes(String(item?.action_type || '').toLowerCase()));
  const leads = Number(leadAction?.value || 0);
  const spend = Number(row?.spend || 0);
  const revenue = purchaseValue
    ? Number(purchaseValue.value || 0)
    : purchaseRoas
      ? Number((spend * Number(purchaseRoas.value || 0)).toFixed(2))
      : 0;

  return {
    impressions: Number(row?.impressions || 0),
    reach: Number(row?.reach || 0),
    clicks: Number(row?.clicks || 0),
    spend,
    revenue,
    ctr: Number(row?.ctr || 0),
    cpc: Number(row?.cpc || 0),
    leads,
    cpl: leads ? Number((spend / leads).toFixed(2)) : 0
  };
};

const fetchAccountCampaignInsightsMap = async ({
  accountId,
  campaignIds = [],
  range = 'last30days',
  tokenCandidates = []
} = {}) => {
  const uniqueCampaignIds = [...new Set(
    normalizeArray(campaignIds)
      .map((value) => String(value || '').trim())
      .filter(Boolean)
  )];

  if (!uniqueCampaignIds.length) {
    return new Map();
  }

  const datePreset = mapCrudDateRangeToMetaPreset(range);
  const response = await requestMetaAcrossTokens({
    path: buildAdAccountPath(accountId, 'insights'),
    params: {
      fields: 'campaign_id,impressions,reach,clicks,spend,ctr,cpc,actions,action_values,purchase_roas',
      date_preset: datePreset,
      level: 'campaign',
      filtering: JSON.stringify([
        { field: 'campaign.id', operator: 'IN', value: uniqueCampaignIds }
      ]),
      limit: uniqueCampaignIds.length
    },
    tokenCandidates
  });

  const rows = Array.isArray(response?.data) ? response.data : [];
  const insightMap = new Map();

  for (const row of rows) {
    const campaignId = String(row?.campaign_id || row?.campaign?.id || row?.campaign || '').trim();
    if (!campaignId) continue;

    const current = insightMap.get(campaignId) || {
      impressions: 0,
      reach: 0,
      clicks: 0,
      spend: 0,
      revenue: 0,
      ctr: 0,
      cpc: 0,
      leads: 0,
      cpl: 0
    };
    const metrics = getCampaignInsightsFromRow(row);
    const merged = {
      impressions: current.impressions + metrics.impressions,
      reach: current.reach + metrics.reach,
      clicks: current.clicks + metrics.clicks,
      spend: Number((current.spend + metrics.spend).toFixed(2)),
      revenue: Number((current.revenue + metrics.revenue).toFixed(2)),
      ctr: 0,
      cpc: 0,
      leads: current.leads + metrics.leads,
      cpl: 0
    };
    merged.ctr = merged.impressions > 0 ? Number(((merged.clicks / merged.impressions) * 100).toFixed(2)) : 0;
    merged.cpc = merged.clicks > 0 ? Number((merged.spend / merged.clicks).toFixed(2)) : 0;
    merged.cpl = merged.leads > 0 ? Number((merged.spend / merged.leads).toFixed(2)) : 0;
    insightMap.set(campaignId, merged);
  }

  console.info('[MetaCampaignInsights]', JSON.stringify({
    adAccountId: String(accountId || ''),
    range,
    datePreset,
    requestedCampaignCount: uniqueCampaignIds.length,
    returnedRows: rows.length,
    matchedCampaignCount: insightMap.size,
    totals: [...insightMap.values()].reduce((totals, insight) => ({
      spend: totals.spend + Number(insight.spend || 0),
      impressions: totals.impressions + Number(insight.impressions || 0),
      revenue: totals.revenue + Number(insight.revenue || 0)
    }), { spend: 0, impressions: 0, revenue: 0 })
  }));

  return insightMap;
};

const getMetaConnectionSyncState = (connection = {}) => ({
  lastSuccessfulAt: connection?.metaSyncLastSuccessfulAt || null,
  lastAutoAt: connection?.metaSyncLastAutoAt || null,
  lastManualAt: connection?.metaSyncLastManualAt || null,
  cooldownUntil: connection?.metaSyncCooldownUntil || null,
  rateLimitedUntil: connection?.metaSyncRateLimitedUntil || null,
  lastErrorCode: connection?.metaSyncLastErrorCode ?? null,
  lastErrorSubcode: connection?.metaSyncLastErrorSubcode ?? null
});

const persistMetaConnectionSyncState = async ({ userId, updates = {} } = {}) => {
  if (!userId) return null;

  return MetaAdsConnection.findOneAndUpdate(
    { userId },
    { $set: updates },
    { new: true }
  );
};

const getMetaSyncStatus = (connection = {}) => {
  const state = getMetaConnectionSyncState(connection);
  const cooldownUntil = state.cooldownUntil ? new Date(state.cooldownUntil) : null;
  const rateLimitedUntil = state.rateLimitedUntil ? new Date(state.rateLimitedUntil) : null;
  const now = Date.now();

  return {
    ...state,
    cooldownActive: Boolean(cooldownUntil && cooldownUntil.getTime() > now),
    rateLimitedActive: Boolean(rateLimitedUntil && rateLimitedUntil.getTime() > now)
  };
};

const resolveSyncMode = (mode) => {
  const normalized = String(mode || '').trim().toLowerCase();
  if (normalized === 'auto' || normalized === 'scheduled') return 'auto';
  return 'manual';
};

const isMetaAutoSyncAllowed = (connection = {}) => {
  const status = getMetaSyncStatus(connection);
  const lastSuccessfulAt = status.lastSuccessfulAt ? new Date(status.lastSuccessfulAt) : null;
  const cooldownUntil = status.cooldownUntil ? new Date(status.cooldownUntil) : null;
  const now = Date.now();

  if (cooldownUntil && cooldownUntil.getTime() > now) {
    return {
      allowed: false,
      reason: 'cooldown',
      cooldownUntil
    };
  }

  if (lastSuccessfulAt && now - lastSuccessfulAt.getTime() < META_AUTO_SYNC_COOLDOWN_MS) {
    return {
      allowed: false,
      reason: 'recent-success',
      cooldownUntil: new Date(lastSuccessfulAt.getTime() + META_AUTO_SYNC_COOLDOWN_MS)
    };
  }

  return { allowed: true };
};

const fetchRemoteCampaigns = async ({ userId, filters = {} } = {}) => {
  if (shouldUseMockMode()) {
    return [];
  }

  const accessContext = await getAccessContextForUser(userId);
  const tokenCandidates = [...new Set([accessContext.accessToken].filter(Boolean))];

  if (!userId || !tokenCandidates.length || !['user', 'admin'].includes(accessContext.source)) {
    return [];
  }

  const adAccountCandidates = new Map();
  const configuredAccountIds = [accessContext.connection?.selectedAdAccountId]
    .map((value) => toCanonicalAdAccountId(value))
    .filter(Boolean);

  configuredAccountIds.forEach((id) => adAccountCandidates.set(id, { id }));

  for (const accessToken of tokenCandidates) {
    try {
      const response = await graphRequest({
        path: 'me/adaccounts',
        params: { fields: 'id,name,account_status,currency,timezone_name', limit: 50 },
        accessToken
      });

      for (const account of Array.isArray(response?.data) ? response.data : []) {
        const canonicalId = toCanonicalAdAccountId(account?.id);
        if (!canonicalId) continue;
        adAccountCandidates.set(canonicalId, { ...(adAccountCandidates.get(canonicalId) || {}), ...account });
      }
    } catch (error) {
      console.warn(
        '[Meta Ads] Unable to load ad accounts while fetching remote campaigns',
        JSON.stringify({
          source: accessContext.source,
          message: extractApiErrorMessage(error)
        })
      );
    }
  }

  const remoteCampaignMap = new Map();
  const remoteCampaignImageMap = new Map();
  const creativeCampaignMap = new Map();
  const accountIds = [...adAccountCandidates.keys()];
  const remoteInsightDatePreset = mapCrudDateRangeToMetaPreset(filters.dateRange || 'last30days');

  for (const adAccountId of accountIds) {
    let adsResponse = null;
    let response = null;

    for (const accessToken of tokenCandidates) {
      if (!adsResponse) {
        try {
          adsResponse = await graphRequest({
            path: buildAdAccountPath(adAccountId, 'ads'),
            params: {
              fields: 'id,name,campaign{id},creative{image_url,thumbnail_url,object_story_spec}',
              limit: 100
            },
            accessToken
          });
        } catch (error) {
          console.warn(
            '[Meta Ads] Unable to load ads for remote campaign images',
            JSON.stringify({
              adAccountId,
              source: accessContext.source,
              message: extractApiErrorMessage(error)
            })
          );
        }
      }

      try {
        response = await graphRequest({
          path: buildAdAccountPath(adAccountId, 'campaigns'),
          params: {
            fields: 'id,name,status,effective_status,objective,daily_budget,lifetime_budget,created_time,updated_time',
            limit: 100
          },
          accessToken
        });
        console.log('Campaigns from Meta:', response?.data);
        break;
      } catch (error) {
        console.warn(
          '[Meta Ads] Unable to load campaigns for ad account',
          JSON.stringify({
            adAccountId,
            source: accessContext.source,
            message: extractApiErrorMessage(error)
          })
        );
      }
    }

    const ads = Array.isArray(adsResponse?.data) ? adsResponse.data : [];
    const unresolvedCreativeIds = new Set();
    const creativeHashMap = new Map();
    for (const ad of ads) {
      const campaignId = String(ad?.campaign?.id || ad?.campaign_id || '').trim();
      const creativeId = String(ad?.creative?.id || ad?.creative_id || '').trim();
      const creativeHash =
        extractRemoteCreativeImageHash(ad?.creative || {}) ||
        String(ad?.creative?.image_hash || '').trim();

      if (campaignId && creativeId) {
        if (!creativeCampaignMap.has(creativeId)) {
          creativeCampaignMap.set(creativeId, new Set());
        }
        creativeCampaignMap.get(creativeId).add(campaignId);
      }

      if (creativeId && creativeHash) {
        creativeHashMap.set(creativeId, creativeHash);
      }

      if (!campaignId || remoteCampaignImageMap.has(campaignId)) continue;

      const creativeUrl = extractRemoteCreativeImageUrl(ad?.creative || {});
      if (creativeUrl) {
        remoteCampaignImageMap.set(campaignId, creativeUrl);
        continue;
      }

      if (creativeId) {
        unresolvedCreativeIds.add(creativeId);
      }
    }

    for (const creativeId of unresolvedCreativeIds) {
      let creativeUrl = '';
      try {
        const creative = await graphRequest({
          path: creativeId,
          params: {
            fields:
              'id,image_url,thumbnail_url,picture,object_story_spec,asset_feed_spec,body,title'
          },
          accessToken: tokenCandidates[0]
        });

        creativeUrl = extractRemoteCreativeImageUrl(creative || {});

        if (creativeUrl) {
          const campaignIds = creativeCampaignMap.get(creativeId);
          for (const campaignId of campaignIds || []) {
            if (!remoteCampaignImageMap.has(campaignId)) {
              remoteCampaignImageMap.set(campaignId, creativeUrl);
            }
          }
          continue;
        }
      } catch (error) {
        console.warn(
          '[Meta Ads] Unable to load creative image for remote campaign',
          JSON.stringify({
            creativeId,
            adAccountId,
            source: accessContext.source,
            message: extractApiErrorMessage(error)
          })
        );
      }

      const creativeHash = creativeHashMap.get(creativeId) || '';
      if (!creativeHash) continue;

      creativeUrl = await lookupMetaImageUrlByHash({
        adAccountId,
        accessToken: tokenCandidates[0],
        imageHash: creativeHash
      });

      if (creativeUrl) {
        const campaignIds = creativeCampaignMap.get(creativeId);
        for (const campaignId of campaignIds || []) {
          if (!remoteCampaignImageMap.has(campaignId)) {
            remoteCampaignImageMap.set(campaignId, creativeUrl);
          }
        }
      }
    }

    const campaigns = Array.isArray(response?.data) ? response.data : [];
    let campaignInsights = new Map();
    let campaignInsightsLoaded = false;
    try {
      campaignInsights = await fetchAccountCampaignInsightsMap({
        accountId: adAccountId,
        campaignIds: campaigns.map((campaign) => campaign?.id),
        range: filters.dateRange || 'last30days',
        tokenCandidates
      });
      campaignInsightsLoaded = true;
    } catch (error) {
      console.warn(
        '[Meta Ads] Unable to load batched campaign insights for remote campaigns',
        JSON.stringify({
          adAccountId,
          source: accessContext.source,
          message: extractApiErrorMessage(error)
        })
      );
    }

    for (const campaign of campaigns) {
      const remoteId = String(campaign?.id || '').trim();
      if (!remoteId || remoteCampaignMap.has(remoteId)) continue;

      const insight = campaignInsights.get(remoteId) || {};
      remoteCampaignMap.set(remoteId, {
        _id: `meta_${remoteId}`,
        id: `meta_${remoteId}`,
        source: 'meta',
        readOnly: true,
        syncedFromMeta: true,
        metaCampaignId: remoteId,
        metaAdAccountId: adAccountId,
        adAccountId,
        name: String(campaign?.name || `Meta Campaign ${remoteId}`),
        platform: 'both',
        objective: mapMetaObjectiveToCrudObjective(campaign?.objective),
        status: mapMetaStatusToCrudStatus(campaign?.status, campaign?.effective_status),
        metaStatus: String(campaign?.effective_status || campaign?.status || '').trim().toUpperCase(),
        localStatus: 'synced',
        dailyBudget: toMoneyAmount(campaign?.daily_budget),
        lifetimeBudget: toMoneyAmount(campaign?.lifetime_budget),
        startDate: normalizeMetaDateValue(campaign?.start_time || campaign?.created_time || ''),
        endDate: normalizeMetaDateValue(campaign?.stop_time || ''),
        targeting: 'Imported from Meta Ads',
        spent: Number(insight?.spend || 0),
        impressions: Number(insight?.impressions || 0),
        clicks: Number(insight?.clicks || 0),
        ctr: Number(insight?.ctr || 0),
        cpc: Number(insight?.cpc || 0),
        revenue: Number(insight?.revenue || 0),
        insightsLoaded: campaignInsightsLoaded,
        createdAt: campaign?.created_time || null,
        updatedAt: campaign?.updated_time || null,
        imageUrl: remoteCampaignImageMap.get(remoteId) || '',
        metaResponse: campaign
      });
    }
  }

  const normalizedSearch = String(filters.search || '').trim().toLowerCase();
  const normalizedStatus = String(filters.status || 'all').trim().toLowerCase();
  const normalizedObjective = String(filters.objective || '').trim().toLowerCase();
  const normalizedPlatform = String(filters.platform || 'all').trim().toLowerCase();

  return [...remoteCampaignMap.values()].filter((campaign) => {
    if (!['', 'all'].includes(normalizedStatus) && campaign.status !== normalizedStatus) {
      return false;
    }
    if (normalizedObjective && campaign.objective !== normalizedObjective) {
      return false;
    }
    if (!['', 'all', 'both'].includes(normalizedPlatform) && campaign.platform !== normalizedPlatform) {
      return false;
    }
    if (
      normalizedSearch &&
      !`${campaign.name} ${campaign.objective} ${campaign.metaCampaignId}`.toLowerCase().includes(normalizedSearch)
    ) {
      return false;
    }
    return true;
  });
};

const getLoginDialogUrl = ({ redirectUri, state, appId, apiVersion }) =>
  metaAuthService.getLoginDialogUrl({ redirectUri, state, appId, apiVersion });

const saveUserConnection = async ({ userId, accessToken, scopes = [] }) =>
  metaAuthService.saveUserConnection({ userId, accessToken, scopes, graphRequest });

const ensureUserConnectionRecord = async ({ userId } = {}) =>
  metaAuthService.ensureUserConnectionRecord({ userId, graphRequest });

const saveUserSelections = async ({ userId, adAccountId, pageId, whatsappNumber }) => {
  const existingConnection = await ensureUserConnectionRecord({ userId });
  if (!existingConnection) {
    const error = new Error('Connect your Meta account before saving ad account, page, or WhatsApp selections.');
    error.status = 400;
    throw error;
  }

  const updates = {
    lastValidatedAt: new Date()
  };

  if (adAccountId !== undefined) {
    updates.selectedAdAccountId = toCanonicalAdAccountId(adAccountId);
  }
  if (pageId !== undefined) {
    const normalizedPageId = String(pageId || '').trim();
    let matchedPage = null;
    if (normalizedPageId) {
      const accessiblePages = await getAccessiblePages({
        accessToken: decryptMetaToken(existingConnection.accessToken)
      });
      matchedPage = accessiblePages.find((page) => String(page?.id || '').trim() === normalizedPageId);
      if (!matchedPage) {
        const error = new Error('The selected Facebook Page is not available for this Facebook login. Reconnect Facebook and grant page access, then try again.');
        error.status = 400;
        throw error;
      }

      const selectedPageAccessToken = String(matchedPage?.access_token || '').trim();
      if (!selectedPageAccessToken) {
        const error = new Error(
          'Facebook page access token is missing for this Meta connection. Reconnect Meta, approve page permissions, and select a Page that returns a Page access token.'
        );
        error.status = 400;
        throw error;
      }

      updates.selectedPageName = String(matchedPage?.name || '').trim();
      updates.selectedPageAccessToken = encryptMetaToken(selectedPageAccessToken);
      console.log(
        '[Meta OAuth] Page selection saved',
        JSON.stringify({
          userId: String(userId || ''),
          pageId: String(matchedPage?.id || ''),
          pageName: String(matchedPage?.name || '')
        })
      );
    } else {
      updates.selectedPageName = '';
      updates.selectedPageAccessToken = '';
    }

    updates.selectedPageId = normalizedPageId;
  }
  if (whatsappNumber !== undefined) {
    updates.selectedWhatsappNumber = String(whatsappNumber || '');
  }

  const connection = await MetaAdsConnection.findOneAndUpdate({ userId }, { $set: updates }, { new: true });

  return connection;
};

const saveUserAdAccountSelection = async ({ userId, adAccountId }) => {
  const selectedAdAccountId = toCanonicalAdAccountId(adAccountId);
  if (!selectedAdAccountId) {
    const error = new Error('Select a valid Meta ad account.');
    error.status = 400;
    throw error;
  }

  const availableAdAccounts = await getUserAdAccounts({ userId });
  const matchedAccount = availableAdAccounts.find(
    (account) => String(account?.id || '') === selectedAdAccountId
  );

  if (!matchedAccount) {
    const error = new Error('The selected ad account is not available for this Facebook login.');
    error.status = 400;
    throw error;
  }

  return saveUserSelections({ userId, adAccountId: selectedAdAccountId });
};

const mapObjectiveToPixelEvent = (objective) => {
  const normalized = String(objective || '').trim().toUpperCase();
  switch (normalized) {
    case 'OUTCOME_SALES':
      return 'PURCHASE';
    case 'OUTCOME_LEADS':
      return 'LEAD';
    case 'OUTCOME_TRAFFIC':
      return 'VIEW_CONTENT';
    default:
      return 'LEAD';
  }
};

const buildPromotedObject = ({ objective, destinationUrl, pageId }) => {
  const env = getEnvConfig();
  if (!env.pixelId) return null;
  if (!/^https?:\/\//i.test(String(destinationUrl || ''))) return null;

  return {
    pixel_id: env.pixelId,
    custom_event_type: mapObjectiveToPixelEvent(objective),
    page_id: pageId || undefined
  };
};

const delay = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

const normalizeMetaScheduleTime = (value, boundary = 'start') => {
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) {
    return '';
  }

  if (boundary === 'end') {
    date.setUTCHours(23, 59, 59, 999);
  } else {
    date.setUTCHours(0, 0, 0, 0);
  }

  return date.toISOString();
};

const adCreation = require('./metaAdCreation').createAdCreation({
  graphRequest, buildAdAccountPath, buildStageError, buildStageErrorWithDetails
});

const createFullAdStack = async ({ campaign, creativeUpload, userId, accessToken }) => {
  const env = getEnvConfig();
  const accessContext = await ensureConnectedMetaUser(userId, 'Campaign creation');
  let resolvedAccessToken = String(accessToken || accessContext.accessToken || '').trim();
  const initialDeliveryStatus =
    String(campaign?.status || '').trim().toUpperCase() === 'ACTIVE' ? 'ACTIVE' : 'PAUSED';
  const effectiveAdAccountId =
    campaign?.adAccountId ||
    accessContext.connection?.selectedAdAccountId;

  if (shouldUseMockMode()) {
    const now = Date.now();
    return {
      apiMode: 'mock',
      adAccountId: effectiveAdAccountId || `mock-ad-account-${now}`,
      campaignId: `mock-campaign-${now}`,
      adSetId: `mock-adset-${now}`,
      creativeId: `mock-creative-${now}`,
      adId: `mock-ad-${now}`,
      mediaHash: creativeUpload?.mediaHash || `mock_${now}`,
      videoId: creativeUpload?.videoId || ''
    };
  }

  if (campaign?.meta?.campaignId) {
    const adId = await adCreation.create({
      partialData: { metaCampaignId: campaign.meta.campaignId, metaAdSetId: campaign.meta.adSetId,
        metaCreativeId: campaign.meta.creativeId },
      effectiveAdAccountId: campaign.meta.adAccountId || effectiveAdAccountId,
      resolvedAccessToken, reconciliationOnly: true
    });
    return { apiMode: 'live', ...campaign.meta, adId };
  }

  if (!effectiveAdAccountId) {
    throw buildStageErrorWithDetails(
      'Campaign creation',
      'Select a Meta ad account for this user before publishing campaigns.',
      { userId: userId || '' },
      400
    );
  }

  const objective = campaign.objective || 'OUTCOME_LEADS';
  const deliveryObjective = objective;
  const requestedPageId = campaign.configuredPageId || accessContext.connection?.selectedPageId;
  if (!requestedPageId) {
    throw buildStageErrorWithDetails(
      'Campaign creation',
      'Select a Facebook Page for this user before publishing campaigns.',
      { userId: userId || '' },
      400
    );
  }
  const creativePageContext = await resolveCreativePageContext({
    requestedPageId,
    accessToken: resolvedAccessToken
  });
  const configuredPageId = creativePageContext.pageId;
  const configuredPageAccessToken = String(
    creativePageContext.pageAccessToken ||
      accessContext.connection?.selectedPageAccessToken ||
      ''
  ).trim();
  if (!configuredPageAccessToken) {
    throw buildStageErrorWithDetails(
      'Creative creation',
      'Facebook page access is missing for this Meta connection. Click Reconnect Meta, approve page permissions, then select a page and save the setup before publishing campaigns.',
      {
        requestedPageId,
        resolvedPageId: configuredPageId,
        accessiblePages: creativePageContext.accessiblePages
      },
      400
    );
  }
  const instagramActorId = campaign.configuredInstagramActorId || undefined;
  const { whatsappNumber: sanitizedWhatsappNumber, destinationUrl } = buildCreativeDestination({
    whatsappNumber: campaign.whatsappNumber,
    pageId: configuredPageId
  });
  const resolvedDestinationUrl = String(campaign?.metaOverrides?.destinationUrl || destinationUrl).trim();
  const targeting = buildTargeting(campaign.targeting);
  const placement = buildPlacement(campaign.placement, campaign.platform);
  const promotedObject = buildPromotedObject({
    objective,
    destinationUrl: resolvedDestinationUrl,
    pageId: configuredPageId
  });
  const rawDailyBudget = Number(campaign?.budget?.dailyBudget || 0);
  const rawLifetimeBudget = Number(campaign?.budget?.lifetimeBudget || 0);
  const hasDailyBudget = Number.isFinite(rawDailyBudget) && rawDailyBudget > 0;
  const hasLifetimeBudget = Number.isFinite(rawLifetimeBudget) && rawLifetimeBudget > 0;
  const useLifetimeBudget = hasLifetimeBudget && !hasDailyBudget;
  const resolvedBudgetAmount = useLifetimeBudget
    ? rawLifetimeBudget
    : (hasDailyBudget ? rawDailyBudget : 500);
  const budgetInMinorUnit = Math.max(1, Math.round(resolvedBudgetAmount * 100));
  const startTime = campaign.schedule?.startTime
    ? normalizeMetaScheduleTime(campaign.schedule.startTime, 'start')
    : new Date().toISOString();
  const endTime = campaign.schedule?.endTime
    ? normalizeMetaScheduleTime(campaign.schedule.endTime, 'end')
    : undefined;
  const campaignCreateUrl = `${GRAPH_BASE_URL}/${env.apiVersion.replace(/^\/+/, '')}/${buildAdAccountPath(effectiveAdAccountId, 'campaigns')}`;

  console.log('Access token exists:', !!resolvedAccessToken);
  console.log('Ad Account ID:', effectiveAdAccountId);
  console.log('Date range:', { startTime, endTime });
  console.log('Meta API URL:', campaignCreateUrl);

  if (useLifetimeBudget && !endTime) {
    throw buildStageErrorWithDetails(
      'Ad set creation',
      'Lifetime budget requires an end date.',
      { budget: resolvedBudgetAmount, campaignName: campaign?.campaignName || '' },
      400
    );
  }

  let createdCampaign;
  try {
    createdCampaign = await graphRequest({
      method: 'POST',
      path: buildAdAccountPath(effectiveAdAccountId, 'campaigns'),
      data: {
        name: campaign.campaignName,
        objective: deliveryObjective,
        status: initialDeliveryStatus,
        special_ad_categories: [],
        is_adset_budget_sharing_enabled: false
      },
      accessToken: resolvedAccessToken
    });
  } catch (error) {
    throw buildStageError('Campaign creation', error);
  }

  const adSetPayload = {
    name: `${campaign.campaignName} - Ad Set`,
    campaign_id: createdCampaign.id,
    ...(useLifetimeBudget ? { lifetime_budget: budgetInMinorUnit } : { daily_budget: budgetInMinorUnit }),
    billing_event: 'IMPRESSIONS',
    optimization_goal:
      campaign?.metaOverrides?.optimizationGoal ||
      (objective === 'OUTCOME_TRAFFIC'
        ? 'LINK_CLICKS'
        : objective === 'OUTCOME_ENGAGEMENT'
          ? 'REACH'
          : 'LINK_CLICKS'),
    bid_strategy: campaign?.metaOverrides?.bidStrategy || env.bidStrategy || 'LOWEST_COST_WITH_BID_CAP',
    bid_amount: Number.isFinite(env.bidAmount) && env.bidAmount > 0 ? env.bidAmount : 5000,
    targeting,
    status: initialDeliveryStatus,
    start_time: startTime,
    end_time: endTime,
    ...placement
  };

  Object.keys(adSetPayload).forEach((key) => adSetPayload[key] === undefined && delete adSetPayload[key]);

  let createdAdSet;
  try {
    const adSetPayloadVariants = [
      {
        ...adSetPayload,
        bid_strategy: 'LOWEST_COST_WITHOUT_CAP',
        bid_amount: undefined,
        promoted_object: promotedObject || undefined
      },
      {
        ...adSetPayload,
        bid_strategy: 'LOWEST_COST_WITH_BID_CAP',
        bid_amount: Number.isFinite(env.bidAmount) && env.bidAmount > 0 ? env.bidAmount : 5000,
        promoted_object: promotedObject || undefined
      },
      {
        ...adSetPayload,
        optimization_goal: 'REACH',
        bid_strategy: 'LOWEST_COST_WITHOUT_CAP',
        bid_amount: undefined,
        promoted_object: undefined
      },
      {
        name: `${campaign.campaignName} - Ad Set`,
        campaign_id: createdCampaign.id,
        ...(useLifetimeBudget ? { lifetime_budget: budgetInMinorUnit } : { daily_budget: budgetInMinorUnit }),
        billing_event: 'IMPRESSIONS',
        optimization_goal: 'REACH',
        bid_strategy: 'LOWEST_COST_WITH_BID_CAP',
        bid_amount: Number.isFinite(env.bidAmount) && env.bidAmount > 0 ? env.bidAmount : 5000,
        targeting,
        status: initialDeliveryStatus,
        start_time: startTime,
        end_time: endTime,
        promoted_object: promotedObject || undefined
      }
    ].map((payload) => {
      const cleaned = { ...payload };
      Object.keys(cleaned).forEach((key) => cleaned[key] === undefined && delete cleaned[key]);
      return cleaned;
    });

    let lastError = null;
    const variantFailures = [];
    for (let index = 0; index < adSetPayloadVariants.length; index += 1) {
      const variant = adSetPayloadVariants[index];
      try {
        createdAdSet = await graphRequest({
          method: 'POST',
          path: buildAdAccountPath(effectiveAdAccountId, 'adsets'),
          data: variant,
          accessToken: resolvedAccessToken
        });
        lastError = null;
        break;
      } catch (error) {
        lastError = error;
        const metaError = error?.response?.data?.error || {};
        variantFailures.push({
          variantIndex: index + 1,
          payload: variant,
          error: {
            message: metaError.message || error.message,
            type: metaError.type || '',
            code: metaError.code || null,
            error_subcode: metaError.error_subcode || null,
            error_user_title: metaError.error_user_title || '',
            error_user_msg: metaError.error_user_msg || '',
            fbtrace_id: metaError.fbtrace_id || ''
          }
        });
        console.error(
          `[Meta Ads] Ad set variant ${index + 1} failed:`,
          require('./metaAdCreation').diagnostic(error?.response, error)
        );
      }
    }

    if (lastError) {
      throw buildStageErrorWithDetails(
        'Ad set creation',
        extractApiErrorMessage(lastError),
        {
          attemptedVariants: variantFailures
        },
        lastError?.response?.status || 400
      );
    }
  } catch (error) {
    if (error?.stage === 'Ad set creation') {
      throw error;
    }
    throw buildStageError('Ad set creation', error);
  }

  let createdCreative;
  try {
    createdCreative = await metaCreativeService.createCreative({
      campaignName: campaign.campaignName,
      creative: campaign.creative,
      creativeUpload,
      configuredPageId,
      pageAccessToken: configuredPageAccessToken,
      instagramActorId,
      destinationUrl: resolvedDestinationUrl,
      sanitizedWhatsappNumber,
      adAccountId: effectiveAdAccountId,
      accessToken: resolvedAccessToken,
      graphRequest,
      buildAdAccountPath,
      buildStageErrorWithDetails,
      extractApiErrorMessage,
      creativePageContext
    });
  } catch (error) {
    if (error?.stage) {
      throw error;
    }
    throw buildStageError('Creative creation', error);
  }

  const partialData = {
    metaCampaignId: createdCampaign.id, metaAdSetId: createdAdSet.id, metaCreativeId: createdCreative.id
  };
  const resolvedAdId = await adCreation.create({
    partialData, effectiveAdAccountId, resolvedAccessToken,
    payload: {
      name: campaign.campaignName + ' - Ad', adset_id: createdAdSet.id,
      creative: { creative_id: createdCreative.id }, status: initialDeliveryStatus
    },
    onPending: async () => {
      if (campaign?._id) {
        const saved = await MetaAdCampaign.findByIdAndUpdate(campaign._id, { $set: {
          'meta.campaignId': createdCampaign.id, 'meta.adSetId': createdAdSet.id,
          'meta.creativeId': createdCreative.id, 'meta.adAccountId': effectiveAdAccountId
        } });
        if (!saved) throw new Error('Local campaign no longer exists; ad creation was stopped.');
      }
      campaign.meta = { ...campaign.meta, campaignId: createdCampaign.id, adSetId: createdAdSet.id,
        creativeId: createdCreative.id, adAccountId: effectiveAdAccountId };
    }
  });

  return {
    apiMode: 'live',
    adAccountId: effectiveAdAccountId,
    campaignId: createdCampaign.id,
    adSetId: createdAdSet.id,
    creativeId: createdCreative.id,
    adId: resolvedAdId,
    mediaHash: creativeUpload?.mediaHash || '',
    videoId: creativeUpload?.videoId || '',
    destinationUrl: resolvedDestinationUrl,
    pageId: configuredPageId
  };
};

const createMetaAdStack = async ({ campaign, creativeUpload, userId }) =>
  createFullAdStack({ campaign, creativeUpload, userId });

const fetchCampaignInsights = async (campaign) => {
  if (!campaign?.meta?.campaignId) {
    return null;
  }

  if (campaign.apiMode === 'mock' || shouldUseMockMode()) {
    const spend = Number(campaign.budget?.dailyBudget || 0) * 0.74;
    const clicks = Math.max(18, Math.round(spend / 6));
    const leads = Math.max(4, Math.round(clicks / 5));
    const impressions = Math.max(650, clicks * 42);
    const ctr = impressions ? Number(((clicks / impressions) * 100).toFixed(2)) : 0;
    const cpc = clicks ? Number((spend / clicks).toFixed(2)) : 0;
    const cpl = leads ? Number((spend / leads).toFixed(2)) : 0;

    return {
      impressions,
      reach: Math.round(impressions * 0.72),
      clicks,
      leads,
      spend: Number(spend.toFixed(2)),
      ctr,
      cpc,
      cpl,
      lastSyncedAt: new Date()
    };
  }

  let response;
  const accessContext = await ensureConnectedMetaUser(campaign.userId, 'Insights sync');
  const effectiveAdAccountId = campaign?.meta?.adAccountId || accessContext.connection?.selectedAdAccountId;
  if (!effectiveAdAccountId) {
    throw buildStageErrorWithDetails(
      'Insights sync',
      'Select a Meta ad account for this user before syncing analytics.',
      { campaignId: String(campaign?._id || '') },
      400
    );
  }
  try {
    const insightMap = await fetchAccountCampaignInsightsMap({
      accountId: effectiveAdAccountId,
      campaignIds: [campaign.meta.campaignId],
      range: 'last30days',
      tokenCandidates: [accessContext.accessToken]
    });
    const insight = insightMap.get(String(campaign.meta.campaignId)) || {};

    return {
      impressions: Number(insight.impressions || 0),
      reach: Number(insight.reach || 0),
      clicks: Number(insight.clicks || 0),
      leads: Number(insight.leads || 0),
      spend: Number(insight.spend || 0),
      ctr: Number(insight.ctr || 0),
      cpc: Number(insight.cpc || 0),
      cpl: Number(insight.cpl || 0),
      lastSyncedAt: new Date()
    };
  } catch (error) {
    if (error?.metaRateLimited || error?.status === 429) {
      const existingAnalytics = campaign?.analytics || {};
      return {
        impressions: Number(existingAnalytics.impressions || 0),
        reach: Number(existingAnalytics.reach || 0),
        clicks: Number(existingAnalytics.clicks || 0),
        leads: Number(existingAnalytics.leads || 0),
        spend: Number(existingAnalytics.spend || 0),
        ctr: Number(existingAnalytics.ctr || 0),
        cpc: Number(existingAnalytics.cpc || 0),
        cpl: Number(existingAnalytics.cpl || 0),
        lastSyncedAt: existingAnalytics.lastSyncedAt || campaign?.updatedAt || new Date()
      };
    }
    throw buildStageError('Insights sync', error);
  }
};

const getOrCreateWalletRecord = async (userId) => {
  let wallet = await MetaAdsWallet.findOne({ userId });
  if (!wallet) {
    wallet = await MetaAdsWallet.create({ userId, balance: 0 });
  }
  return wallet;
};

const ensureWalletBalance = async ({ userId, requiredAmount, note, campaignId }) => {
  const amount = Math.max(0, Number(requiredAmount || 0));
  const wallet = await getOrCreateWalletRecord(userId);

  if (Number(wallet.balance || 0) < amount) {
    const error = new Error(`Insufficient wallet balance. Add at least ₹${amount} before activating this campaign.`);
    error.status = 400;
    error.stage = 'Wallet balance check';
    error.details = {
      balance: Number(wallet.balance || 0),
      requiredAmount: amount
    };
    throw error;
  }

  if (amount > 0) {
    wallet.balance = Number(wallet.balance || 0) - amount;
    await wallet.save();

    await MetaAdsTransaction.create({
      userId,
      campaignId: campaignId || null,
      amount,
      type: 'debit',
      note: note || 'Campaign activation reserve'
    });
  }

  return wallet;
};

const trackPixelEvent = async ({
  eventName,
  userData = {},
  customData = {},
  eventTime,
  eventSourceUrl,
  actionSource = 'website',
  accessToken
}) => {
  const env = getEnvConfig();
  if (!env.pixelId) {
    return {
      skipped: true,
      reason: 'META_PIXEL_ID is not configured'
    };
  }

  if (shouldUseMockMode()) {
    return {
      apiMode: 'mock',
      eventName
    };
  }

  return graphRequest({
    method: 'POST',
    path: `${env.pixelId}/events`,
    data: {
      data: [
        {
          event_name: eventName,
          event_time: eventTime || Math.floor(Date.now() / 1000),
          action_source: actionSource,
          event_source_url: eventSourceUrl,
          user_data: userData,
          custom_data: customData
        }
      ]
    },
    accessToken
  });
};

const reconcileCampaignSpend = async (campaign, latestAnalytics) => {
  const currentSpend = Number(latestAnalytics?.spend || 0);
  const reservedBudget = Number(campaign?.accounting?.reservedBudget || 0);
  const totalDebited = Number(campaign?.accounting?.totalDebited || 0);

  const extraDebitNeeded = Math.max(0, Number((currentSpend - totalDebited).toFixed(2)));
  if (extraDebitNeeded > 0) {
    const wallet = await getOrCreateWalletRecord(campaign.userId);
    if (Number(wallet.balance || 0) < extraDebitNeeded) {
      campaign.lastError = `Wallet reconciliation pending: add ${extraDebitNeeded.toFixed(2)} INR to cover live spend.`;
    } else {
      wallet.balance = Number(wallet.balance || 0) - extraDebitNeeded;
      await wallet.save();

      await MetaAdsTransaction.create({
        userId: campaign.userId,
        campaignId: campaign._id,
        amount: extraDebitNeeded,
        type: 'debit',
        note: `Spend reconciliation for ${campaign.campaignName}`
      });

      campaign.accounting = {
        reservedBudget,
        totalDebited: Number((totalDebited + extraDebitNeeded).toFixed(2)),
        reconciledSpend: currentSpend,
        lastReconciledAt: new Date()
      };
      campaign.lastError = '';
      return;
    }
  }

  campaign.accounting = {
    reservedBudget,
    totalDebited,
    reconciledSpend: currentSpend,
    lastReconciledAt: new Date()
  };
};

const syncCampaignAnalyticsRecord = async (campaign) => {
  const latestAnalytics = await fetchCampaignInsights(campaign);
  if (!latestAnalytics) {
    return null;
  }

  campaign.analytics = latestAnalytics;
  await reconcileCampaignSpend(campaign, latestAnalytics);
  await campaign.save();
  return campaign;
};

const createMetaCampaignFromCrud = async ({ userId, name, objective, status, accessToken }) => {
  const accessContext = await ensureConnectedMetaUser(userId, 'Campaign creation');
  const effectiveAdAccountId = accessContext.connection?.selectedAdAccountId;

  if (!effectiveAdAccountId) {
    throw buildStageErrorWithDetails(
      'Campaign creation',
      'Select a Meta ad account for this user before creating campaigns.',
      { configuredAdAccountId: effectiveAdAccountId },
      400
    );
  }

  if (shouldUseMockMode()) {
    return {
      apiMode: 'mock',
      id: `mock-campaign-${Date.now()}`,
      effective_status: String(status || 'PAUSED').toUpperCase()
    };
  }

  try {
    const response = await graphRequest({
      method: 'POST',
      path: buildAdAccountPath(effectiveAdAccountId, 'campaigns'),
      data: {
        name: String(name || 'Campaign').trim(),
        objective: mapCrudObjectiveToMetaObjective(objective),
        status: String(status || 'PAUSED').toUpperCase() === 'ACTIVE' ? 'ACTIVE' : 'PAUSED',
        special_ad_categories: []
      },
      accessToken: String(accessToken || accessContext.accessToken || '').trim()
    });

    await invalidateMetaCampaignCache({
      accessToken: String(accessToken || accessContext.accessToken || '').trim(),
      apiVersion: getEnvConfig().apiVersion,
      campaignId: response?.id,
      adAccountId: effectiveAdAccountId
    });

    return {
      apiMode: 'live',
      ...response
    };
  } catch (error) {
    throw buildStageError('Campaign creation', error);
  }
};

const parseTargetingCountriesFromCrud = (targeting) => {
  const tokens = parseDelimitedTerms(targeting);
  if (!tokens.length) {
    throw buildStageErrorWithDetails('Ad set creation', 'At least one location is required.', {}, 400);
  }

  const unresolvedCountries = [];
  const countries = tokens
    .map((token) => {
      const normalizedToken = String(token || '').trim().toUpperCase();
      if (/^[A-Z]{2}$/.test(normalizedToken)) {
        return normalizedToken;
      }
      const countryCode = COUNTRY_NAME_TO_CODE[normalizeCountryToken(token)] || '';
      if (!countryCode) unresolvedCountries.push(token);
      return countryCode;
    });

  if (unresolvedCountries.length) {
    throw buildStageErrorWithDetails(
      'Ad set creation',
      `Unable to resolve selected countries: ${[...new Set(unresolvedCountries)].join(', ')}`,
      { unresolvedCountries: [...new Set(unresolvedCountries)] },
      400
    );
  }

  return countries;
};

const buildStructuredGeoLocations = (targetingLocations, legacyTargeting) => {
  const structured = targetingLocations && typeof targetingLocations === 'object' ? targetingLocations : null;
  const included = Array.isArray(structured?.included) ? structured.included : [];
  const excluded = Array.isArray(structured?.excluded) ? structured.excluded : [];
  if (!included.length && !excluded.length) {
    return { geo_locations: { countries: parseTargetingCountriesFromCrud(legacyTargeting) } };
  }
  if (!included.length) {
    throw buildStageErrorWithDetails('Ad set creation', 'At least one included location is required.', {}, 400);
  }

  const convert = (entries, fieldName) => {
    const result = { countries: [], regions: [], cities: [], zips: [], custom_locations: [] };
    for (const entry of entries) {
      const type = String(entry?.type || '').trim().toLowerCase();
      const name = String(entry?.name || '').trim();
      const key = String(entry?.key || '').trim();
      if (!['country', 'region', 'city', 'zip', 'custom_location'].includes(type) || !name) {
        throw buildStageErrorWithDetails('Ad set creation', `Invalid ${fieldName} location selection.`, { entry }, 400);
      }
      if (type === 'country') {
        if (!/^[A-Z]{2}$/.test(key)) throw buildStageErrorWithDetails('Ad set creation', `Invalid ${fieldName} country location key.`, { entry }, 400);
        result.countries.push(key);
      } else if (type === 'region' || type === 'city') {
        if (!/^\d+$/.test(key)) throw buildStageErrorWithDetails('Ad set creation', `Invalid ${fieldName} ${type} location key.`, { entry }, 400);
        result[type === 'region' ? 'regions' : 'cities'].push({ key });
      } else if (type === 'zip') {
        if (!key) throw buildStageErrorWithDetails('Ad set creation', `Invalid ${fieldName} ZIP location key.`, { entry }, 400);
        result.zips.push({ key });
      } else {
        const latitude = Number(entry.latitude);
        const longitude = Number(entry.longitude);
        const radius = Number(entry.radius);
        const distanceUnit = String(entry.distanceUnit || '').trim().toLowerCase();
        if (!Number.isFinite(latitude) || latitude < -90 || latitude > 90 || !Number.isFinite(longitude) || longitude < -180 || longitude > 180 || !Number.isFinite(radius) || radius <= 0 || !['kilometer', 'mile'].includes(distanceUnit)) {
          throw buildStageErrorWithDetails('Ad set creation', `Invalid ${fieldName} radius location.`, { entry }, 400);
        }
        result.custom_locations.push({ latitude, longitude, radius, distance_unit: distanceUnit, address_string: name });
      }
    }
    Object.keys(result).forEach((key) => { if (!result[key].length) delete result[key]; });
    return result;
  };

  const geoLocations = convert(included, 'included');
  const excludedGeoLocations = excluded.length ? convert(excluded, 'excluded') : null;
  return {
    geo_locations: geoLocations,
    ...(excludedGeoLocations ? { excluded_geo_locations: excludedGeoLocations } : {})
  };
};

const createMetaAdStackFromCrud = async ({
  localCampaignId,
  flowName = 'unknown',
  userId,
  accessToken,
  adAccountId,
  configuredPageId,
  configuredInstagramActorId,
  adSetName,
  adName,
  campaignName,
  objective,
  dailyBudget,
  lifetimeBudget,
  startDate,
  endDate,
  platform,
  targeting,
  targetingLocations,
  ageMin,
  ageMax,
  gender,
  placement,
  interests,
  behaviors,
  allowUnresolvedInterests = false,
  primaryText,
  headline,
  description,
  destinationUrl,
  callToAction,
  optimizationGoal,
  bidStrategy,
  mediaType,
  imageUrl,
  imageFileBuffer,
  imageFileName,
  videoUrl,
  videoFileBuffer,
  videoFileName,
  status,
  onCampaignCreated,
  onTargetingResolved,
  onAdCreationPending,
  resumePartialData,
  logMetaRequest
}) => {
  const env = getEnvConfig();
  const emitStage = (stage, outcome, error, details) => logPublishingStage({
    campaignId: localCampaignId,
    userId,
    flowName,
    stage,
    outcome,
    adAccountId: resolvedAdAccountId,
    error,
    details
  });
  let resolvedAdAccountId = '';
  emitStage('meta_connection_lookup', 'start');
  let accessContext;
  try {
    accessContext = await ensureConnectedMetaUser(userId, 'Campaign creation');
    emitStage('meta_connection_lookup', 'success', null, { authSource: accessContext?.source || 'unknown' });
  } catch (error) {
    emitStage('meta_connection_lookup', 'failure', error);
    throw error;
  }

  emitStage('token_resolution', 'start');
  const resolvedAccessToken = String(accessToken || accessContext.accessToken || '').trim();
  if (!resolvedAccessToken) {
    const error = buildStageErrorWithDetails('Campaign creation', 'Meta access token is missing.', {}, 400);
    emitStage('token_resolution', 'failure', error, { source: accessToken ? 'explicit' : 'connection' });
    throw error;
  }
  emitStage('token_resolution', 'success', null, { source: accessToken ? 'explicit' : 'connection' });

  emitStage('ad_account_resolution', 'start');
  resolvedAdAccountId = toCanonicalAdAccountId(adAccountId || accessContext.connection?.selectedAdAccountId || '');
  if (!resolvedAdAccountId) {
    const error = buildStageErrorWithDetails('Campaign creation', 'Select a Meta ad account for this user before publishing campaigns.', {}, 400);
    emitStage('ad_account_resolution', 'failure', error);
    throw error;
  }
  emitStage('ad_account_resolution', 'success', null, { source: adAccountId ? 'request' : 'connection' });

  emitStage('page_resolution', 'start');
  const resolvedPageId = String(configuredPageId || accessContext.connection?.selectedPageId || '').trim();
  if (!resolvedPageId) {
    const error = buildStageErrorWithDetails('Campaign creation', 'Select a Facebook Page for this user before publishing campaigns.', {}, 400);
    emitStage('page_resolution', 'failure', error);
    throw error;
  }
  emitStage('page_resolution', 'success', null, { source: configuredPageId ? 'request' : 'connection' });
  const resolvedPageAccessToken = String(
    decryptMetaToken(accessContext.connection?.selectedPageAccessToken || '') || ''
  ).trim();
  const normalizedStatus = String(status || '').trim().toUpperCase() === 'ACTIVE' ? 'ACTIVE' : 'PAUSED';
  const resolvedOptimizationGoal = normalizeOptimizationGoalForCrudObjective(objective, optimizationGoal);
  const normalizedGender = String(gender || 'all').trim().toLowerCase();
  if (!['all', 'male', 'female'].includes(normalizedGender)) {
    throw buildStageErrorWithDetails(
      'Ad set creation',
      'Gender must be all, male, or female.',
      { gender },
      400
    );
  }
  const genders = [];
  const partialData = {};

  if (normalizedGender === 'male') genders.push(1);
  if (normalizedGender === 'female') genders.push(2);

  if (!resolvedPageId) {
    throw buildStageErrorWithDetails(
      'Campaign creation',
      'Select a Facebook Page for this user before publishing campaigns.',
      { userId: userId || '' },
      400
    );
  }
  if (!resolvedAdAccountId) {
    throw buildStageErrorWithDetails(
      'Campaign creation',
      'Select a Meta ad account for this user before publishing campaigns.',
      { userId: userId || '' },
      400
    );
  }

  if (resumePartialData?.metaCampaignId) {
    const savedAccountId = resumePartialData.adAccountId || resolvedAdAccountId;
    const adId = await adCreation.create({ partialData: resumePartialData,
      effectiveAdAccountId: savedAccountId, resolvedAccessToken, reconciliationOnly: true });
    return { apiMode: 'live', adAccountId: savedAccountId, campaignId: resumePartialData.metaCampaignId,
      adSetId: resumePartialData.metaAdSetId, creativeId: resumePartialData.metaCreativeId, adId,
      campaignStatus: resumePartialData.campaignStatus || normalizedStatus,
      adSetStatus: resumePartialData.adSetStatus || normalizedStatus, adStatus: normalizedStatus };
  }

  const normalizedMediaType = String(mediaType || '').trim().toLowerCase() === 'video' ? 'video' : 'image';
  const parsedDailyBudget = Number(dailyBudget || 0);
  const parsedLifetimeBudget = Number(lifetimeBudget || 0);
  const hasDailyBudget = Number.isFinite(parsedDailyBudget) && parsedDailyBudget > 0;
  const hasLifetimeBudget = Number.isFinite(parsedLifetimeBudget) && parsedLifetimeBudget > 0;
  const resolvedDailyBudget = hasDailyBudget ? parsedDailyBudget : (!hasLifetimeBudget ? 50 : 0);
  const resolvedLifetimeBudget = !hasDailyBudget && hasLifetimeBudget ? parsedLifetimeBudget : 0;
  if (resolvedLifetimeBudget > 0 && !endDate) {
    throw buildStageErrorWithDetails(
      'Campaign creation',
      'Lifetime budget campaigns require an end date.',
      { lifetimeBudget: resolvedLifetimeBudget },
      400
    );
  }

  const interestTerms = Array.isArray(interests) ? interests : parseDelimitedTerms(interests);
  const behaviorTerms = Array.isArray(behaviors) ? behaviors : parseDelimitedTerms(behaviors);
  const getSelectedTargetingNames = (terms) => terms
    .map((term) => String(term && typeof term === 'object' ? term.name || '' : term || '').trim())
    .filter(Boolean);
  emitStage('interest_resolution', 'start', null, { selectedCount: interestTerms.length });
  let resolvedInterests;
  let unresolvedInterestWarning = '';
  try {
    const interestResolution = interestTerms.length
      ? await resolveMetaTargetingEntries({
          accessToken: resolvedAccessToken,
          terms: interestTerms,
          type: 'adinterest',
          diagnosticContext: { campaignId: localCampaignId, userId, flowName, adAccountId: resolvedAdAccountId },
          diagnosticLogger: logPublishingStage,
          allowUnresolved: allowUnresolvedInterests
        })
      : [];
    resolvedInterests = Array.isArray(interestResolution) ? interestResolution : interestResolution.entries;
    unresolvedInterestWarning = Array.isArray(interestResolution)
      ? ''
      : String(interestResolution.warning || '').trim();
    emitStage('interest_resolution', 'success', null, { resolvedCount: resolvedInterests.length });
  } catch (error) {
    emitStage('interest_resolution', 'failure', error, {
      selectedCount: interestTerms.length,
      unresolvedTerms: error?.details?.unresolvedTerms || getSelectedTargetingNames(interestTerms)
    });
    throw error;
  }

  emitStage('behavior_resolution', 'start', null, { selectedCount: behaviorTerms.length });
  let resolvedBehaviors;
  try {
    resolvedBehaviors = behaviorTerms.length
      ? await resolveMetaTargetingEntries({
          accessToken: resolvedAccessToken,
          terms: behaviorTerms,
          type: 'adTargetingCategory',
          extraParams: { class: 'behaviors' },
          diagnosticContext: { campaignId: localCampaignId, userId, flowName, adAccountId: resolvedAdAccountId },
          diagnosticLogger: logPublishingStage
        })
      : [];
    emitStage('behavior_resolution', 'success', null, { resolvedCount: resolvedBehaviors.length });
  } catch (error) {
    emitStage('behavior_resolution', 'failure', error, {
      selectedCount: behaviorTerms.length,
      unresolvedTerms: error?.details?.unresolvedTerms || getSelectedTargetingNames(behaviorTerms)
    });
    throw error;
  }

  if ((interestTerms.length || behaviorTerms.length) && !resolvedInterests.length && !resolvedBehaviors.length) {
    throw buildStageErrorWithDetails(
      'Ad set creation',
      'No valid selected interests or behaviors remain for targeting. Resolve at least one selected targeting term before creating the Ad Set.',
      {
        unresolvedTerms: [
          ...interestTerms.map((term) => String(term?.name || term || '').trim()),
          ...behaviorTerms.map((term) => String(term?.name || term || '').trim())
        ].filter(Boolean)
      },
      400
    );
  }

  emitStage('location_resolution', 'start');
  let structuredGeoLocations;
  try {
    structuredGeoLocations = buildStructuredGeoLocations(targetingLocations, targeting);
    emitStage('location_resolution', 'success', null, { locationTypes: Object.keys(structuredGeoLocations.geo_locations || {}) });
  } catch (error) {
    emitStage('location_resolution', 'failure', error);
    throw error;
  }
  const targetingCountries = structuredGeoLocations.geo_locations.countries || [];
  const targetingLocationTerms = parseDelimitedTerms(targeting);

  emitStage('creative_upload', 'start');
  let creativeUpload;
  try {
    creativeUpload = await uploadCreativeAsset({
      fileBuffer: normalizedMediaType === 'video' ? videoFileBuffer : imageFileBuffer,
      fileName: normalizedMediaType === 'video' ? videoFileName : imageFileName,
      mediaUrl: normalizedMediaType === 'video' ? videoUrl : imageUrl,
      mediaType: normalizedMediaType,
      userId,
      adAccountId: resolvedAdAccountId,
      accessContext
    });
    emitStage('creative_upload', 'success');
  } catch (error) {
    emitStage('creative_upload', 'failure', error);
    throw error;
  }

  if (normalizedMediaType === 'video' && !creativeUpload?.videoId) {
    throw buildStageErrorWithDetails(
      'Creative upload',
      'Ad video is required. Upload a video or provide a valid video URL.',
      { videoUrl: videoUrl || '', fileName: videoFileName || '' },
      400
    );
  }

  if (normalizedMediaType === 'image' && !creativeUpload?.mediaHash && !creativeUpload?.mediaUrl) {
    throw buildStageErrorWithDetails(
      'Creative upload',
      'Ad image is required. Upload an image or provide a valid image URL.',
      { imageUrl: imageUrl || '', fileName: imageFileName || '' },
      400
    );
  }

  const campaignPayload = {
    name: String(campaignName || 'Campaign').trim(),
    objective: mapCrudObjectiveToMetaObjective(objective),
    status: normalizedStatus,
    special_ad_categories: [],
    is_adset_budget_sharing_enabled: false
  };
  const campaignPath = buildAdAccountPath(resolvedAdAccountId, 'campaigns');

  let createdCampaignResponse;
  emitStage('meta_campaign_post', 'start');
  try {
    createdCampaignResponse = await graphRequest({
      method: 'POST',
      path: campaignPath,
      data: campaignPayload,
      accessToken: resolvedAccessToken,
      returnResponse: true
    });
    logMetaRequest?.({
      stage: 'campaign',
      endpoint: campaignPath,
      adAccountId: resolvedAdAccountId,
      payload: campaignPayload,
      response: createdCampaignResponse
    });
    emitStage('meta_campaign_post', 'success', null, { metaCampaignId: String(createdCampaignResponse?.data?.id || '').trim() });
  } catch (error) {
    logMetaRequest?.({
      stage: 'campaign',
      endpoint: campaignPath,
      adAccountId: resolvedAdAccountId,
      payload: campaignPayload,
      error
    });
    emitStage('meta_campaign_post', 'failure', error);
    const wrappedError = buildStageError('Campaign creation', error);
    wrappedError.partialData = partialData;
    throw wrappedError;
  }

  const createdCampaign = createdCampaignResponse?.data || {};
  partialData.metaCampaignId = String(createdCampaign.id || '').trim();
  partialData.campaignStatus = String(createdCampaign.effective_status || createdCampaign.status || '')
    .trim()
    .toUpperCase();
  if (!partialData.metaCampaignId) {
    const wrappedError = buildStageErrorWithDetails(
      'Campaign creation',
      'Meta campaign creation did not return a campaign ID.',
      { partialData },
      502
    );
    wrappedError.partialData = partialData;
    throw wrappedError;
  }

  // Link the local record before creating the remaining ad assets.
  await onCampaignCreated?.(partialData.metaCampaignId);

  const normalizedAgeMin = Number(ageMin || 18);
  const normalizedAgeMax = Number(ageMax || 65);
  if (!Number.isFinite(normalizedAgeMin) || !Number.isFinite(normalizedAgeMax) || normalizedAgeMin < 13 || normalizedAgeMax > 65 || normalizedAgeMin > normalizedAgeMax) {
    throw buildStageErrorWithDetails(
      'Ad set creation',
      'Age range must be valid and between 13 and 65.',
      { ageMin, ageMax },
      400
    );
  }
  const simpleTargeting = {
    ...structuredGeoLocations,
    age_min: normalizedAgeMin,
    age_max: normalizedAgeMax,
    targeting_automation: {
      advantage_audience: env.advantageAudience === 1 ? 1 : 0
    }
  };

  if (genders.length) {
    simpleTargeting.genders = genders;
  }

  if (resolvedInterests.length || resolvedBehaviors.length) {
    const flexibleSpec = {};
    if (resolvedInterests.length) {
      flexibleSpec.interests = resolvedInterests;
    }
    if (resolvedBehaviors.length) {
      flexibleSpec.behaviors = resolvedBehaviors;
    }
    simpleTargeting.flexible_spec = [flexibleSpec];
  }

  Object.assign(simpleTargeting, buildPlacement(placement, platform));

  const geoLocationValues = Object.values(simpleTargeting.geo_locations || {});
  if (!geoLocationValues.some((locations) => Array.isArray(locations) && locations.length) ||
      (simpleTargeting.geo_locations.countries || []).some((country) => !/^[A-Z]{2}$/.test(country))) {
    throw buildStageErrorWithDetails('Ad set creation', 'Location targeting is invalid.', { targeting: simpleTargeting }, 400);
  }
  if (simpleTargeting.flexible_spec?.some((entry) =>
    (entry.interests || []).some((item) => !/^\d+$/.test(String(item?.id || '')) || !String(item?.name || '').trim()) ||
    (entry.behaviors || []).some((item) => !/^\d+$/.test(String(item?.id || '')) || !String(item?.name || '').trim())
  )) {
    throw buildStageErrorWithDetails('Ad set creation', 'Detailed targeting contains an invalid Meta interest or behavior.', { targeting: simpleTargeting }, 400);
  }

  await onTargetingResolved?.({
    locations: targetingCountries.map((countryCode) => ({
      name: targetingLocationTerms.find((term) => {
        const normalized = String(term || '').trim().toUpperCase();
        return normalized === countryCode || COUNTRY_NAME_TO_CODE[normalizeCountryToken(term)] === countryCode;
      }) || countryCode,
      countryCode,
      metaId: ''
    })),
    interests: resolvedInterests.map((entry) => ({
      name: String(entry?.name || '').trim(),
      metaId: String(entry?.id || '').trim()
    })),
    behaviors: resolvedBehaviors.map((entry) => ({
      name: String(entry?.name || '').trim(),
      metaId: String(entry?.id || '').trim()
    })),
    ...(unresolvedInterestWarning ? { warnings: [unresolvedInterestWarning] } : {}),
    ageMin: simpleTargeting.age_min,
    ageMax: simpleTargeting.age_max,
    gender: genders.length === 1 ? (genders[0] === 1 ? 'male' : 'female') : 'all',
    metaTargeting: simpleTargeting,
    capturedAt: new Date()
  });

  const adSetPayload = {
    name: String(adSetName || `${String(campaignName || 'Campaign').trim()} - Ad Set`).trim(),
    campaign_id: partialData.metaCampaignId,
    ...(resolvedLifetimeBudget > 0 ? { lifetime_budget: Math.max(1, Math.round(resolvedLifetimeBudget * 100)) } : { daily_budget: Math.max(1, Math.round(resolvedDailyBudget * 100)) }),
    billing_event: 'IMPRESSIONS',
    optimization_goal: resolvedOptimizationGoal,
    bid_strategy: String(bidStrategy || env.bidStrategy || 'LOWEST_COST_WITHOUT_CAP').trim().toUpperCase(),
    targeting: simpleTargeting,
    status: normalizedStatus,
    start_time: startDate ? normalizeMetaScheduleTime(startDate, 'start') : new Date().toISOString(),
    ...(endDate ? { end_time: normalizeMetaScheduleTime(endDate, 'end') } : {})
  };

  const normalizedObjective = String(objective || '').trim().toLowerCase();
  if (normalizedObjective === 'awareness') {
    adSetPayload.optimization_goal = 'REACH';
    adSetPayload.bid_strategy = 'LOWEST_COST_WITHOUT_CAP';
  } else {
    if (!['LOWEST_COST_WITHOUT_CAP', 'LOWEST_COST_WITH_BID_CAP'].includes(adSetPayload.bid_strategy)) {
      adSetPayload.bid_strategy = 'LOWEST_COST_WITHOUT_CAP';
    }

    if (adSetPayload.bid_strategy === 'LOWEST_COST_WITH_BID_CAP') {
      const rawBidAmount = Number(env.bidAmount || 0);
      if (Number.isFinite(rawBidAmount) && rawBidAmount > 0) {
        adSetPayload.bid_amount = Math.round(rawBidAmount);
      }
    }

    if (/^https?:\/\//i.test(String(destinationUrl || ''))) {
      adSetPayload.promoted_object = { page_id: resolvedPageId };
    }
  }

  Object.keys(adSetPayload).forEach((key) => adSetPayload[key] === undefined && delete adSetPayload[key]);

  const adSetPath = buildAdAccountPath(resolvedAdAccountId, 'adsets');
  let createdAdSetResponse;
  emitStage('ad_set_creation', 'start');
  try {
    createdAdSetResponse = await graphRequest({
      method: 'POST',
      path: adSetPath,
      data: adSetPayload,
      accessToken: resolvedAccessToken,
      returnResponse: true
    });
    logMetaRequest?.({
      stage: 'adset',
      endpoint: adSetPath,
      adAccountId: resolvedAdAccountId,
      payload: adSetPayload,
      response: createdAdSetResponse
    });
    emitStage('ad_set_creation', 'success', null, { metaAdSetId: String(createdAdSetResponse?.data?.id || '').trim() });
  } catch (error) {
    logMetaRequest?.({
      stage: 'adset',
      endpoint: adSetPath,
      adAccountId: resolvedAdAccountId,
      payload: adSetPayload,
      error
    });
    emitStage('ad_set_creation', 'failure', error);
    const wrappedError = buildStageError('Ad set creation', error);
    wrappedError.partialData = partialData;
    throw wrappedError;
  }

  const createdAdSet = createdAdSetResponse?.data || {};
  partialData.metaAdSetId = String(createdAdSet.id || '').trim();
  partialData.adSetStatus = String(createdAdSet.effective_status || createdAdSet.status || '')
    .trim()
    .toUpperCase();
  if (!partialData.metaAdSetId) {
    const wrappedError = buildStageErrorWithDetails(
      'Ad set creation',
      'Meta ad set creation did not return an ad set ID.',
      { partialData },
      502
    );
    wrappedError.partialData = partialData;
    throw wrappedError;
  }

  let createdCreative;
  emitStage('creative_creation', 'start');
  try {
    createdCreative = await metaCreativeService.createCreative({
      campaignName: String(campaignName || 'Campaign').trim(),
      creative: {
        primaryText: String(primaryText || campaignName || '').trim(),
        headline: String(headline || campaignName || '').trim(),
        description: String(description || '').trim(),
        callToAction: String(callToAction || 'LEARN_MORE').trim().toUpperCase(),
        mediaType: normalizedMediaType
      },
      creativeUpload,
      configuredPageId: resolvedPageId,
      pageAccessToken: resolvedPageAccessToken || resolvedAccessToken,
      instagramActorId: configuredInstagramActorId || undefined,
      destinationUrl:
        normalizedObjective === 'awareness'
          ? `https://www.facebook.com/${resolvedPageId}`
          : (String(destinationUrl || '').trim() || `https://www.facebook.com/${resolvedPageId}`),
      sanitizedWhatsappNumber: '',
      adAccountId: resolvedAdAccountId,
      accessToken: resolvedAccessToken,
      graphRequest,
      buildAdAccountPath,
      buildStageErrorWithDetails,
      extractApiErrorMessage,
      logMetaRequest
    });
    emitStage('creative_creation', 'success', null, { metaCreativeId: String(createdCreative?.id || '').trim() });
  } catch (error) {
    logMetaRequest?.({
      stage: 'creative',
      endpoint: buildAdAccountPath(resolvedAdAccountId, 'adcreatives'),
      adAccountId: resolvedAdAccountId,
      payload: {
        name: `${String(campaignName || 'Campaign').trim()} - Creative`
      },
      error
    });
    emitStage('creative_creation', 'failure', error);
    const wrappedError = error?.stage ? error : buildStageError('Creative creation', error);
    wrappedError.partialData = partialData;
    throw wrappedError;
  }

  if (!createdCreative?.id) {
    const wrappedError = buildStageErrorWithDetails(
      'Creative creation',
      'Meta creative creation did not return a creative ID.',
      { partialData },
      400
    );
    wrappedError.partialData = partialData;
    throw wrappedError;
  }

  partialData.metaCreativeId = String(createdCreative.id || '').trim();

  const adPayload = {
    name: String(adName || `${String(campaignName || 'Campaign').trim()} - Ad`).trim(),
    adset_id: partialData.metaAdSetId,
    creative: { creative_id: partialData.metaCreativeId },
    status: normalizedStatus
  };

  emitStage('ad_creation', 'start');
  try {
    partialData.metaAdId = await adCreation.create({
      partialData, effectiveAdAccountId: resolvedAdAccountId, resolvedAccessToken,
      payload: adPayload, onPending: onAdCreationPending
    });
    emitStage('ad_creation', 'success', null, { metaAdId: partialData.metaAdId });
  } catch (error) {
    emitStage('ad_creation', 'failure', error);
    throw error;
  }
  partialData.adStatus = String(partialData.adStatus || '').trim().toUpperCase();

  await invalidateMetaCampaignCache({
    accessToken: resolvedAccessToken,
    apiVersion: getEnvConfig().apiVersion,
    campaignId: partialData.metaCampaignId,
    adSetId: partialData.metaAdSetId,
    adId: partialData.metaAdId,
    adAccountId: resolvedAdAccountId
  });

  return {
    apiMode: 'live',
    adAccountId: resolvedAdAccountId,
    campaignId: partialData.metaCampaignId,
    adSetId: partialData.metaAdSetId,
    creativeId: partialData.metaCreativeId,
    adId: partialData.metaAdId,
    campaignStatus: partialData.campaignStatus,
    adSetStatus: partialData.adSetStatus,
    adStatus: partialData.adStatus,
    mediaHash: creativeUpload?.mediaHash || '',
    videoId: creativeUpload?.videoId || '',
    destinationUrl: String(destinationUrl || '').trim() || `https://www.facebook.com/${resolvedPageId}`,
    pageId: resolvedPageId,
    ...(unresolvedInterestWarning ? { targetingWarnings: [unresolvedInterestWarning] } : {})
  };
};

const updateMetaCrudDeliveryStatus = async ({ userId, campaignId, adSetId, adId, status }) => {
  const normalizedStatus = String(status || '').trim().toUpperCase();

  if (!['ACTIVE', 'PAUSED'].includes(normalizedStatus)) {
    return { skipped: true };
  }

  if (shouldUseMockMode()) {
    return {
      apiMode: 'mock',
      status: normalizedStatus
    };
  }

  const accessContext = await ensureConnectedMetaUser(userId, 'Campaign status update');
  const updates = [
    campaignId ? graphRequest({ method: 'POST', path: campaignId, data: { status: normalizedStatus }, accessToken: accessContext.accessToken }) : null,
    adSetId ? graphRequest({ method: 'POST', path: adSetId, data: { status: normalizedStatus }, accessToken: accessContext.accessToken }) : null,
    adId ? graphRequest({ method: 'POST', path: adId, data: { status: normalizedStatus }, accessToken: accessContext.accessToken }) : null
  ].filter(Boolean);

  try {
    await Promise.all(updates);
    await invalidateMetaCampaignCache({
      accessToken: accessContext.accessToken,
      apiVersion: getEnvConfig().apiVersion,
      campaignId,
      adSetId,
      adId
    });
    return {
      apiMode: 'live',
      status: normalizedStatus
    };
  } catch (error) {
    throw buildStageError('Campaign status update', error);
  }
};

const archiveMetaCrudAssets = async ({ userId, campaignId, adSetId, adId }) => {
  const assetIds = [
    { id: adId, label: 'ad' },
    { id: adSetId, label: 'ad set' },
    { id: campaignId, label: 'campaign' }
  ].filter((asset) => String(asset.id || '').trim());

  if (!assetIds.length) {
    return {
      skipped: true,
      reason: 'No Meta assets linked to this campaign.'
    };
  }

  if (shouldUseMockMode()) {
    return {
      apiMode: 'mock',
      archived: assetIds.map((asset) => ({
        id: asset.id,
        type: asset.label,
        status: 'ARCHIVED'
      }))
    };
  }

  const accessContext = await ensureConnectedMetaUser(userId, 'Campaign deletion');
  const archived = [];

  for (const asset of assetIds) {
    try {
      await graphRequest({
        method: 'POST',
        path: String(asset.id).trim(),
        data: { status: 'ARCHIVED' },
        accessToken: accessContext.accessToken
      });

      archived.push({
        id: asset.id,
        type: asset.label,
        status: 'ARCHIVED'
      });
    } catch (error) {
      throw buildStageErrorWithDetails(
        'Campaign deletion',
        `Unable to archive the Meta ${asset.label} before deleting the local campaign.`,
        {
          assetType: asset.label,
          assetId: asset.id,
          archived,
          metaError: error?.response?.data || { message: extractApiErrorMessage(error) }
        },
        error?.response?.status || 400
      );
    }
  }

  await invalidateMetaCampaignCache({
    accessToken: accessContext.accessToken,
    apiVersion: getEnvConfig().apiVersion,
    campaignId,
    adSetId,
    adId
  });

  return {
    apiMode: 'live',
    archived
  };
};

const updateMetaCampaignFromCrud = async ({ userId, campaignId, name, status }) => {
  if (!campaignId) {
    return { apiMode: shouldUseMockMode() ? 'mock' : 'skipped' };
  }

  if (shouldUseMockMode()) {
    return {
      apiMode: 'mock',
      id: campaignId,
      name,
      status
    };
  }

  const accessContext = await ensureConnectedMetaUser(userId, 'Campaign update');
  const payload = {};

  if (String(name || '').trim()) {
    payload.name = String(name).trim();
  }

  const normalizedStatus = String(status || '').trim().toUpperCase();
  if (['ACTIVE', 'PAUSED'].includes(normalizedStatus)) {
    payload.status = normalizedStatus;
  }

  if (!Object.keys(payload).length) {
    return {
      apiMode: 'live',
      id: campaignId,
      skipped: true
    };
  }

  try {
    const response = await graphRequest({
      method: 'POST',
      path: campaignId,
      data: payload,
      accessToken: accessContext.accessToken
    });

    await invalidateMetaCampaignCache({
      accessToken: accessContext.accessToken,
      apiVersion: getEnvConfig().apiVersion,
      campaignId
    });

    return {
      apiMode: 'live',
      ...response
    };
  } catch (error) {
    throw buildStageError('Campaign update', error);
  }
};

const fetchMetaDeliverySnapshot = async ({ userId, campaignId } = {}) => {
  const resolvedCampaignId = String(campaignId || '').trim();
  if (!resolvedCampaignId || /^[a-f\d]{24}$/i.test(resolvedCampaignId)) {
    throw buildStageErrorWithDetails(
      'Campaign status refresh',
      'A valid Meta campaign ID is required.',
      {},
      400
    );
  }
  if (shouldUseMockMode()) {
    throw buildStageErrorWithDetails(
      'Campaign status refresh',
      'Live Meta status is unavailable while the Meta API is in mock mode.',
      {},
      503
    );
  }

  const accessContext = await ensureConnectedMetaUser(userId, 'Campaign status refresh');
  const apiVersion = String(getEnvConfig().apiVersion || 'v23.0').trim();
  const request = (path, fields, limit) => graphRequest({
    path,
    params: { fields, ...(limit ? { limit } : {}) },
    accessToken: accessContext.accessToken,
    apiVersion,
    bypassCache: true
  });
  const unwrap = (response) => response?.data && !Array.isArray(response.data) ? response.data : response;

  // Core fields are required for an authoritative refresh. Optional campaign fields
  // are fetched separately so one unavailable Graph field does not hide all statuses.
  const campaign = unwrap(await request(
    resolvedCampaignId,
    'id,name,status,effective_status,start_time,stop_time'
  ));
  const partialErrors = [];
  let optionalCampaignFields = {};
  try {
    optionalCampaignFields = unwrap(await request(resolvedCampaignId, 'configured_status,issues_info')) || {};
  } catch (error) {
    partialErrors.push({ entity: 'campaign_optional_fields', category: classifyMetaStatusError(error) });
  }

  let adSets = [];
  try {
    const response = unwrap(await request(
      `${resolvedCampaignId}/adsets`,
      'id,name,status,effective_status,learning_stage_info,start_time,end_time',
      100
    ));
    adSets = Array.isArray(response?.data) ? response.data : [];
    if (response?.paging?.next) partialErrors.push({ entity: 'adsets', category: 'result_limit_reached' });
  } catch (error) {
    partialErrors.push({ entity: 'adsets', category: classifyMetaStatusError(error) });
  }

  let ads = [];
  try {
    const response = unwrap(await request(
      `${resolvedCampaignId}/ads`,
      'id,name,status,effective_status,configured_status',
      100
    ));
    ads = Array.isArray(response?.data) ? response.data : [];
    if (response?.paging?.next) partialErrors.push({ entity: 'ads', category: 'result_limit_reached' });
  } catch (error) {
    partialErrors.push({ entity: 'ads', category: classifyMetaStatusError(error) });
  }

  if (!campaign?.id || String(campaign.id) !== resolvedCampaignId) {
    throw buildStageErrorWithDetails(
      'Campaign status refresh',
      'Meta returned an invalid campaign status response.',
      {},
      502
    );
  }

  return {
    campaign: { ...campaign, ...optionalCampaignFields },
    adSets,
    ads,
    partialErrors,
    apiVersion
  };
};

const fetchMetaCampaignStatus = async ({ userId, campaignId } = {}) => {
  const resolvedCampaignId = String(campaignId || '').trim();
  if (!resolvedCampaignId || /^[a-f\d]{24}$/i.test(resolvedCampaignId)) {
    throw buildStageErrorWithDetails(
      'Campaign status refresh',
      'A valid Meta campaign ID is required.',
      {},
      400
    );
  }
  if (shouldUseMockMode()) {
    throw buildStageErrorWithDetails(
      'Campaign status refresh',
      'Live Meta status is unavailable while the Meta API is in mock mode.',
      {},
      503
    );
  }

  const accessContext = await ensureConnectedMetaUser(userId, 'Campaign status refresh');
  const response = await graphRequest({
    path: resolvedCampaignId,
    params: { fields: 'id,name,status,effective_status,start_time,stop_time' },
    accessToken: accessContext.accessToken,
    apiVersion: String(getEnvConfig().apiVersion || 'v23.0').trim(),
    bypassCache: true
  });
  const campaign = response?.data && !Array.isArray(response.data) ? response.data : response;
  if (!campaign?.id || String(campaign.id) !== resolvedCampaignId) {
    throw buildStageErrorWithDetails(
      'Campaign status refresh',
      'Meta returned an invalid campaign status response.',
      {},
      502
    );
  }
  return campaign;
};

const classifyMetaStatusError = (error) => {
  const status = Number(error?.status || error?.response?.status || 0);
  if (status === 429 || error?.metaRateLimited) return 'rate_limited';
  if (status === 401 || status === 403) return 'authorization_error';
  if (status === 404) return 'not_found';
  if (status >= 500) return 'provider_error';
  if (error?.response) return 'request_rejected';
  return 'connection_error';
};

const updateCampaign = async ({ userId, campaignId, name, status }) =>
  updateMetaCampaignFromCrud({ userId, campaignId, name, status });

const pauseCampaign = async ({ userId, campaignId, adSetId, adId }) =>
  updateMetaCrudDeliveryStatus({ userId, campaignId, adSetId, adId, status: 'PAUSED' });

const resumeCampaign = async ({ userId, campaignId, adSetId, adId }) =>
  updateMetaCrudDeliveryStatus({ userId, campaignId, adSetId, adId, status: 'ACTIVE' });

const fetchInsights = async (campaign) => fetchCampaignInsights(campaign);

const syncAllCampaignAnalytics = async () => {
  const campaigns = await MetaAdCampaign.find({
    status: { $in: ['ACTIVE', 'PAUSED'] }
  });

  const results = {
    synced: 0,
    warnings: []
  };

  for (const campaign of campaigns) {
    try {
      await syncCampaignAnalyticsRecord(campaign);
      results.synced += 1;
    } catch (error) {
      campaign.lastError = error.message || 'Analytics sync failed';
      await campaign.save();
      results.warnings.push({
        campaignId: String(campaign._id),
        campaignName: campaign.campaignName,
        error: error.message
      });
    }
  }

  return results;
};

const mapCrudDateRangeToMetaPreset = (range = 'last30days') => {
  switch (String(range || '').trim().toLowerCase()) {
    case 'today':
      return 'today';
    case 'yesterday':
      return 'yesterday';
    case 'last7days':
      return 'last_7d';
    case 'thismonth':
      return 'this_month';
    case 'lastmonth':
      return 'last_month';
    case 'last30days':
    default:
      return 'last_30d';
  }
};

const fetchCrudCampaignInsights = async ({ campaign, userId, range = 'last30days' }) => {
  if (!campaign?.metaCampaignId) return null;

  if (shouldUseMockMode()) {
    const budgetReference = Number(campaign?.dailyBudget || campaign?.lifetimeBudget || 0);
    const spend = Number((budgetReference * 0.74).toFixed(2));
    const clicks = Math.max(1, Math.round(spend / 6));
    const impressions = Math.max(100, clicks * 42);
    const ctr = impressions ? Number(((clicks / impressions) * 100).toFixed(2)) : 0;
    const cpc = clicks ? Number((spend / clicks).toFixed(2)) : 0;

    return {
      impressions,
      reach: Math.round(impressions * 0.72),
      clicks,
      spend,
      ctr,
      cpc,
      leads: 0,
      cpl: 0,
      lastSyncedAt: new Date()
    };
  }

  const ownerUserId = String(userId || campaign?.createdBy || '').trim();
  const accessContext = await ensureConnectedMetaUser(ownerUserId, 'Insights sync');
  const effectiveAdAccountId =
    campaign?.metaResponse?.adAccountId ||
    campaign?.metaAdAccountId ||
    accessContext.connection?.selectedAdAccountId;
  if (!effectiveAdAccountId) {
    throw buildStageErrorWithDetails(
      'Insights sync',
      'Select a Meta ad account before syncing campaign analytics.',
      { campaignId: String(campaign?._id || ''), userId: ownerUserId },
      400
    );
  }

  let response;
  try {
    const insightMap = await fetchAccountCampaignInsightsMap({
      accountId: effectiveAdAccountId,
      campaignIds: [campaign.metaCampaignId],
      range,
      tokenCandidates: [accessContext.accessToken]
    });
    const insight = insightMap.get(String(campaign.metaCampaignId)) || {};

    return {
      impressions: Number(insight.impressions || 0),
      reach: Number(insight.reach || 0),
      clicks: Number(insight.clicks || 0),
      spend: Number(insight.spend || 0),
      ctr: Number(insight.ctr || 0),
      cpc: Number(insight.cpc || 0),
      leads: Number(insight.leads || 0),
      cpl: Number(insight.cpl || 0),
      lastSyncedAt: new Date()
    };
  } catch (error) {
    if (error?.metaRateLimited || error?.status === 429) {
      const existingAnalytics = campaign?.analytics || {};
      return {
        impressions: Number(existingAnalytics.impressions || 0),
        reach: Number(existingAnalytics.reach || 0),
        clicks: Number(existingAnalytics.clicks || 0),
        spend: Number(existingAnalytics.spend || 0),
        ctr: Number(existingAnalytics.ctr || 0),
        cpc: Number(existingAnalytics.cpc || 0),
        leads: Number(existingAnalytics.leads || 0),
        cpl: Number(existingAnalytics.cpl || 0),
        lastSyncedAt: existingAnalytics.lastSyncedAt || campaign?.updatedAt || new Date()
      };
    }
    throw buildStageError('Insights sync', error);
  }
};

const syncCrudCampaignAnalyticsRecord = async ({ campaign, userId, range = 'last30days', syncMode = 'manual' }) => {
  const latestInsights = await fetchCrudCampaignInsights({ campaign, userId, range });
  if (!latestInsights) return null;

  const persistedCampaign = campaign;
  persistedCampaign.spent = Number(latestInsights.spend || 0);
  persistedCampaign.impressions = Number(latestInsights.impressions || 0);
  persistedCampaign.clicks = Number(latestInsights.clicks || 0);
  persistedCampaign.ctr = Number(latestInsights.ctr || 0);
  persistedCampaign.cpc = Number(latestInsights.cpc || 0);

  const existingMetaResponse =
    persistedCampaign.metaResponse && typeof persistedCampaign.metaResponse === 'object'
      ? persistedCampaign.metaResponse
      : {};
  persistedCampaign.metaResponse = {
    ...existingMetaResponse,
    latestInsights,
    analyticsLastSyncedAt: new Date().toISOString()
  };
  persistedCampaign.markModified('metaResponse');
  await persistedCampaign.save();

  const normalizedUserId = String(userId || campaign?.createdBy || '').trim();
  if (normalizedUserId) {
    const now = new Date();
    const updates = {
      metaSyncLastSuccessfulAt: now,
      metaSyncLastErrorCode: null,
      metaSyncLastErrorSubcode: null,
      metaSyncRateLimitedUntil: null
    };

    if (resolveSyncMode(syncMode) === 'auto') {
      updates.metaSyncLastAutoAt = now;
      updates.metaSyncCooldownUntil = new Date(now.getTime() + META_AUTO_SYNC_COOLDOWN_MS);
    } else {
      updates.metaSyncLastManualAt = now;
    }

    await persistMetaConnectionSyncState({ userId: normalizedUserId, updates });
  }

  return {
    campaign: persistedCampaign,
    insights: latestInsights
  };
};

const syncAllCrudCampaignAnalytics = async ({ userId, mode = 'manual', range = 'last30days' } = {}) => {
  const syncMode = resolveSyncMode(mode);
  const query = {
    metaCampaignId: { $exists: true, $ne: '' },
    status: { $in: ['active', 'paused'] }
  };
  if (userId) {
    query.createdBy = userId;
  }

  const campaigns = await Campaign.find(query);
  const results = {
    synced: 0,
    skipped: 0,
    rateLimited: false,
    warnings: []
  };

  const groupedCampaigns = new Map();
  for (const campaign of campaigns) {
    const ownerUserId = String(campaign.createdBy || userId || '').trim();
    const adAccountId = toCanonicalAdAccountId(
      campaign?.metaAdAccountId ||
      campaign?.metaResponse?.adAccountId ||
      campaign?.setupSnapshot?.selectedAdAccountId ||
      ''
    );

    if (!ownerUserId || !adAccountId) {
      results.skipped += 1;
      continue;
    }

    const groupKey = `${ownerUserId}::${adAccountId}`;
    if (!groupedCampaigns.has(groupKey)) {
      groupedCampaigns.set(groupKey, {
        userId: ownerUserId,
        adAccountId,
        campaigns: []
      });
    }

    groupedCampaigns.get(groupKey).campaigns.push(campaign);
  }

  for (const [groupKey, group] of groupedCampaigns.entries()) {
    let accessContext;
    try {
      accessContext = await ensureConnectedMetaUser(group.userId, 'Insights sync');
    } catch (error) {
      results.warnings.push({
        group: groupKey,
        error: error.message || 'Unable to load Meta access context'
      });
      continue;
    }

    const syncStatus = getMetaSyncStatus(accessContext.connection || {});
    if (syncMode === 'auto') {
      const autoAllowed = isMetaAutoSyncAllowed(accessContext.connection || {});
      if (!autoAllowed.allowed) {
        results.skipped += group.campaigns.length;
        logMetaGraphEvent('sync-cooldown-skip', {
          groupKey,
          userId: group.userId,
          adAccountId: group.adAccountId,
          reason: autoAllowed.reason,
          cooldownUntil: autoAllowed.cooldownUntil ? autoAllowed.cooldownUntil.toISOString() : null
        });
        continue;
      }
    } else {
      const lastManualAt = syncStatus.lastManualAt ? new Date(syncStatus.lastManualAt) : null;
      if (lastManualAt && Date.now() - lastManualAt.getTime() < META_MANUAL_SYNC_DEBOUNCE_MS) {
        results.skipped += group.campaigns.length;
        logMetaGraphEvent('sync-manual-debounce', {
          groupKey,
          userId: group.userId,
          adAccountId: group.adAccountId,
          lastManualAt: lastManualAt.toISOString()
        });
        continue;
      }
    }

    try {
      const campaignIds = group.campaigns.map((campaign) => campaign.metaCampaignId);
      const insightMap = await fetchAccountCampaignInsightsMap({
        accountId: group.adAccountId,
        campaignIds,
        range,
        tokenCandidates: [accessContext.accessToken]
      });

      for (const campaign of group.campaigns) {
        const insight = insightMap.get(String(campaign.metaCampaignId || '').trim()) || getCampaignInsightsFromRow({});
        const persistedCampaign = campaign;
        persistedCampaign.spent = Number(insight.spend || 0);
        persistedCampaign.impressions = Number(insight.impressions || 0);
        persistedCampaign.clicks = Number(insight.clicks || 0);
        persistedCampaign.ctr = Number(insight.ctr || 0);
        persistedCampaign.cpc = Number(insight.cpc || 0);

        const existingMetaResponse =
          persistedCampaign.metaResponse && typeof persistedCampaign.metaResponse === 'object'
            ? persistedCampaign.metaResponse
            : {};
        persistedCampaign.metaResponse = {
          ...existingMetaResponse,
          latestInsights: {
            ...insight,
            lastSyncedAt: new Date()
          },
          analyticsLastSyncedAt: new Date().toISOString()
        };

        // Delivery state is independent from analytics. Refresh it from Meta
        // during background sync and preserve the last valid snapshot on failure.
        try {
          const deliverySnapshot = await fetchMetaDeliverySnapshot({
            userId: group.userId,
            campaignId: persistedCampaign.metaCampaignId
          });
          const campaignStatus = String(
            deliverySnapshot?.campaign?.effective_status || deliverySnapshot?.campaign?.status || ''
          ).trim().toUpperCase();
          const adSetStatus = String(
            deliverySnapshot?.adSets?.[0]?.effective_status || deliverySnapshot?.adSets?.[0]?.status || ''
          ).trim().toUpperCase();
          const adStatus = String(
            deliverySnapshot?.ads?.[0]?.effective_status || deliverySnapshot?.ads?.[0]?.status || ''
          ).trim().toUpperCase();

          persistedCampaign.metaDeliverySnapshot = deliverySnapshot;
          persistedCampaign.metaDeliveryStatusSyncedAt = new Date();
          persistedCampaign.metaDeliveryStatusAttemptedAt = new Date();
          persistedCampaign.metaDeliveryStatusStale = Array.isArray(deliverySnapshot?.partialErrors)
            && deliverySnapshot.partialErrors.length > 0;
          persistedCampaign.metaDeliveryStatusError = persistedCampaign.metaDeliveryStatusStale ? 'partial_sync' : '';
          if (campaignStatus) persistedCampaign.metaStatus = campaignStatus;
          if (adSetStatus) persistedCampaign.metaAdSetStatus = adSetStatus;
          if (adStatus) persistedCampaign.metaAdStatus = adStatus;
          persistedCampaign.markModified('metaDeliverySnapshot');
        } catch (statusError) {
          console.warn('[Meta] Delivery status background sync failed; preserving last known status', {
            campaignId: String(persistedCampaign._id || ''),
            error: statusError?.message || statusError
          });
        }
        persistedCampaign.markModified('metaResponse');
        await persistedCampaign.save();
        results.synced += 1;
      }

      const now = new Date();
      await persistMetaConnectionSyncState({
        userId: group.userId,
        updates: {
          metaSyncLastSuccessfulAt: now,
          metaSyncLastAutoAt: syncMode === 'auto' ? now : undefined,
          metaSyncLastManualAt: syncMode === 'manual' ? now : undefined,
          metaSyncCooldownUntil: syncMode === 'auto' ? new Date(now.getTime() + META_AUTO_SYNC_COOLDOWN_MS) : null,
          metaSyncRateLimitedUntil: null,
          metaSyncLastErrorCode: null,
          metaSyncLastErrorSubcode: null
        }
      });
    } catch (error) {
      if (error?.metaRateLimited || error?.status === 429) {
        const blockedUntil = error?.metaRateLimit?.blockedUntil ? new Date(error.metaRateLimit.blockedUntil) : null;
        await persistMetaConnectionSyncState({
          userId: group.userId,
          updates: {
            metaSyncRateLimitedUntil: blockedUntil || new Date(Date.now() + META_AUTO_SYNC_COOLDOWN_MS),
            metaSyncLastErrorCode: error?.metaRateLimit?.code || 17,
            metaSyncLastErrorSubcode: error?.metaRateLimit?.errorSubcode || 2446079
          }
        });
        results.rateLimited = true;
        results.warnings.push({
          group: groupKey,
          error: error.message || 'Meta API rate limit reached'
        });
        logMetaGraphEvent('sync-rate-limited', {
          groupKey,
          userId: group.userId,
          adAccountId: group.adAccountId,
          blockedUntil: blockedUntil ? blockedUntil.toISOString() : null
        });
        break;
      }

      results.warnings.push({
        group: groupKey,
        error: error.message || 'Campaign analytics sync failed'
      });
    }
  }

  return results;
};

const refreshCrudCampaignAnalytics = async ({ campaignId, userId, range = 'last30days' }) => {
  const campaign = await Campaign.findById(campaignId);
  if (!campaign) {
    const error = new Error('Campaign not found');
    error.status = 404;
    throw error;
  }

  if (userId && String(campaign.createdBy || '') !== String(userId)) {
    const error = new Error('Not authorized to sync this campaign');
    error.status = 403;
    throw error;
  }

  return syncCrudCampaignAnalyticsRecord({
    campaign,
    userId: String(campaign.createdBy || ''),
    range,
    syncMode: 'manual'
  });
};

const updateCampaignDeliveryStatus = async ({ campaign, userId, status }) => {
  const normalizedStatus = String(status || '').toUpperCase();
  if (!['ACTIVE', 'PAUSED'].includes(normalizedStatus)) {
    const error = new Error('Only ACTIVE and PAUSED statuses are supported.');
    error.status = 400;
    throw error;
  }

  if (campaign?.apiMode === 'mock' || shouldUseMockMode()) {
    return {
      apiMode: 'mock',
      status: normalizedStatus
    };
  }

  const accessContext = await ensureConnectedMetaUser(userId || campaign?.userId, 'Campaign status update');

  try {
    if (campaign?.meta?.campaignId) {
      await graphRequest({
        method: 'POST',
        path: campaign.meta.campaignId,
        data: { status: normalizedStatus },
        accessToken: accessContext.accessToken
      });
    }

    if (campaign?.meta?.adSetId) {
      await graphRequest({
        method: 'POST',
        path: campaign.meta.adSetId,
        data: { status: normalizedStatus },
        accessToken: accessContext.accessToken
      });
    }

    if (campaign?.meta?.adId) {
      await graphRequest({
        method: 'POST',
        path: campaign.meta.adId,
        data: { status: normalizedStatus },
        accessToken: accessContext.accessToken
      });
    }
  } catch (error) {
    throw buildStageError('Campaign status update', error);
  }

  return {
    apiMode: 'live',
    status: normalizedStatus
  };
};

const getInsightsDatePreset = (range) => {
  const normalizedRange = String(range || '30d').trim().toLowerCase();
  switch (normalizedRange) {
    case '7d':
      return 'last_7d';
    case '90d':
      return 'last_90d';
    case '30d':
    default:
      return 'last_30d';
  }
};

const dedupeById = (items = []) => {
  const seen = new Set();
  return items.filter((item) => {
    const id = String(item?.id || '').trim();
    if (!id || seen.has(id)) return false;
    seen.add(id);
    return true;
  });
};

const buildInsightsFilteringParam = ({ campaignId, adSetId } = {}) => {
  const normalizedAdSetId = String(adSetId || '').trim();
  const normalizedCampaignId = String(campaignId || '').trim();

  if (normalizedAdSetId) {
    return JSON.stringify([{ field: 'adset.id', operator: 'IN', value: [normalizedAdSetId] }]);
  }

  if (normalizedCampaignId) {
    return JSON.stringify([{ field: 'campaign.id', operator: 'IN', value: [normalizedCampaignId] }]);
  }

  return '';
};

const resolveInsightsAccess = async ({ userId } = {}) => {
  const accessContext = await getAccessContextForUser(userId);
  if (!userId || !accessContext?.accessToken || !['user', 'admin'].includes(accessContext.source)) {
    return {
      accessContext,
      tokenCandidates: [],
      adAccounts: []
    };
  }
  const tokenCandidates = [...new Set([accessContext.accessToken].filter(Boolean))];
  const adAccounts = new Map();

  [accessContext.connection?.selectedAdAccountId]
    .map((value) => toCanonicalAdAccountId(value))
    .filter(Boolean)
    .forEach((id) => {
      adAccounts.set(id, { id, source: 'configured' });
    });

  for (const accessToken of tokenCandidates) {
    try {
      const response = await graphRequest({
        path: 'me/adaccounts',
        params: { fields: 'id,name,account_status,currency,timezone_name', limit: 100 },
        accessToken
      });

      for (const account of Array.isArray(response?.data) ? response.data : []) {
        const id = toCanonicalAdAccountId(account?.id);
        if (!id) continue;
        adAccounts.set(id, {
          ...(adAccounts.get(id) || {}),
          ...account,
          id
        });
      }
    } catch (error) {
      console.warn(
        '[Meta Insights] Unable to load ad accounts',
        JSON.stringify({
          source: accessContext.source,
          message: extractApiErrorMessage(error)
        })
      );
    }
  }

  return {
    accessContext,
    tokenCandidates,
    adAccounts: [...adAccounts.values()]
  };
};

const requestMetaAcrossTokens = async ({ path, params, tokenCandidates }) => {
  let lastError = null;

  for (const accessToken of tokenCandidates) {
    try {
      return await graphRequest({
        path,
        params,
        accessToken
      });
    } catch (error) {
      lastError = error;
    }
  }

  if (lastError) {
    throw lastError;
  }

  return { data: [] };
};

const aggregateInsightRows = (rows = []) => {
  const timeseriesMap = new Map();
  const summary = {
    reach: 0,
    impressions: 0,
    spend: 0,
    clicks: 0
  };

  for (const row of rows) {
    const date = String(row?.date_start || row?.date || '').trim();
    const reach = Number(row?.reach || 0);
    const impressions = Number(row?.impressions || 0);
    const spend = Number(row?.spend || 0);
    const clicks = Number(row?.clicks || 0);

    summary.reach += reach;
    summary.impressions += impressions;
    summary.spend += spend;
    summary.clicks += clicks;

    if (date) {
      const existing = timeseriesMap.get(date) || { date, reach: 0, spend: 0 };
      existing.reach += reach;
      existing.spend = Number((existing.spend + spend).toFixed(2));
      timeseriesMap.set(date, existing);
    }
  }

  const timeseries = [...timeseriesMap.values()].sort((left, right) => left.date.localeCompare(right.date));

  return {
    summary: {
      reach: Math.round(summary.reach),
      impressions: Math.round(summary.impressions),
      spend: Number(summary.spend.toFixed(2)),
      ctr: summary.impressions > 0 ? Number(((summary.clicks / summary.impressions) * 100).toFixed(2)) : 0
    },
    timeseries
  };
};

const aggregateDemographicsRows = (rows = []) => {
  const demographicsMap = new Map();

  for (const row of rows) {
    const age = String(row?.age || '').trim();
    const gender = String(row?.gender || '').trim().toLowerCase();
    const reach = Number(row?.reach || 0);
    if (!age) continue;

    const existing = demographicsMap.get(age) || { age, male: 0, female: 0 };
    if (gender === 'male') {
      existing.male += Math.round(reach);
    } else if (gender === 'female') {
      existing.female += Math.round(reach);
    }
    demographicsMap.set(age, existing);
  }

  const ageOrder = ['13-17', '18-24', '25-34', '35-44', '45-54', '55-64', '65+'];
  return [...demographicsMap.values()].sort(
    (left, right) => ageOrder.indexOf(left.age) - ageOrder.indexOf(right.age)
  );
};

const fetchInsightsFilters = async ({ userId } = {}) => {
  const { tokenCandidates, adAccounts } = await resolveInsightsAccess({ userId });
  if (!tokenCandidates.length || !adAccounts.length) {
    return {
      campaigns: [{ id: 'all', name: 'All Campaigns', adSets: [{ id: 'all', name: 'All Ad Sets' }] }]
    };
  }

  const campaignMap = new Map();
  const adSetMap = new Map();

  for (const account of adAccounts) {
    try {
      const campaignsResponse = await requestMetaAcrossTokens({
        path: buildAdAccountPath(account.id, 'campaigns'),
        params: {
          fields: 'id,name,effective_status,objective',
          limit: 100
        },
        tokenCandidates
      });

      for (const campaign of Array.isArray(campaignsResponse?.data) ? campaignsResponse.data : []) {
        const campaignId = String(campaign?.id || '').trim();
        if (!campaignId) continue;
        campaignMap.set(campaignId, {
          id: campaignId,
          name: String(campaign?.name || campaignId),
          objective: String(campaign?.objective || ''),
          status: String(campaign?.effective_status || ''),
          adSets: [{ id: 'all', name: 'All Ad Sets' }]
        });
      }
    } catch (error) {
      console.warn('[Meta Insights] Campaign filter load failed:', extractApiErrorMessage(error));
    }

    try {
      const adSetsResponse = await requestMetaAcrossTokens({
        path: buildAdAccountPath(account.id, 'adsets'),
        params: {
          fields: 'id,name,campaign_id',
          limit: 200
        },
        tokenCandidates
      });

      for (const adSet of Array.isArray(adSetsResponse?.data) ? adSetsResponse.data : []) {
        const adSetId = String(adSet?.id || '').trim();
        const campaignId = String(adSet?.campaign_id || '').trim();
        if (!adSetId || !campaignId) continue;

        const normalizedAdSet = {
          id: adSetId,
          name: String(adSet?.name || adSetId)
        };
        adSetMap.set(adSetId, normalizedAdSet);

        const existingCampaign = campaignMap.get(campaignId);
        if (existingCampaign) {
          existingCampaign.adSets = dedupeById([...(existingCampaign.adSets || []), normalizedAdSet]);
          campaignMap.set(campaignId, existingCampaign);
        }
      }
    } catch (error) {
      console.warn('[Meta Insights] Ad set filter load failed:', extractApiErrorMessage(error));
    }
  }

  return {
    campaigns: [
      { id: 'all', name: 'All Campaigns', adSets: [{ id: 'all', name: 'All Ad Sets' }] },
      ...[...campaignMap.values()].sort((left, right) => left.name.localeCompare(right.name))
    ]
  };
};

const fetchInsightsDashboard = async ({ userId, range = '30d', campaignId, adSetId } = {}) => {
  const datePreset = getInsightsDatePreset(range);

  if (shouldUseMockMode()) {
    const totalDays = range === '7d' ? 7 : range === '90d' ? 90 : 30;
    const timeseries = Array.from({ length: totalDays }, (_, index) => {
      const date = new Date();
      date.setDate(date.getDate() - (totalDays - index - 1));
      const reach = Math.round(4200 + index * 110 + Math.sin(index / 3) * 950);
      const spend = Number((reach * 0.0042).toFixed(2));
      return {
        date: date.toISOString().slice(0, 10),
        reach,
        spend
      };
    });

    const aggregated = aggregateInsightRows(
      timeseries.map((entry) => ({
        date_start: entry.date,
        reach: entry.reach,
        impressions: Math.round(entry.reach * 1.33),
        spend: entry.spend,
        clicks: Math.round(entry.reach * 0.022)
      }))
    );

    return {
      summary: aggregated.summary,
      timeseries,
      demographics: [
        { age: '13-17', male: 4200, female: 3900 },
        { age: '18-24', male: 15800, female: 12800 },
        { age: '25-34', male: 22100, female: 18400 },
        { age: '35-44', male: 12600, female: 10800 },
        { age: '45-54', male: 7200, female: 6400 },
        { age: '55-64', male: 3900, female: 3500 },
        { age: '65+', male: 1700, female: 1600 }
      ]
    };
  }

  const { tokenCandidates, adAccounts } = await resolveInsightsAccess({ userId });
  if (!tokenCandidates.length) {
    throw buildStageErrorWithDetails(
      'Insights',
      'Meta access token is not configured for insights.',
      { range, campaignId: campaignId || '', adSetId: adSetId || '' },
      400
    );
  }

  const insightRows = [];
  const demographicRows = [];
  const timeseriesErrors = [];
  const demographicErrors = [];
  const filtering = buildInsightsFilteringParam({ campaignId, adSetId });

  await Promise.all(adAccounts.map(async (account) => {
    const insightsPath = buildAdAccountPath(account.id, 'insights');
    const [timeseriesResult, demographicsResult] = await Promise.allSettled([
      requestMetaAcrossTokens({
        path: insightsPath,
        params: {
          fields: 'date_start,reach,impressions,spend,clicks',
          date_preset: datePreset,
          time_increment: 1,
          level: 'campaign',
          filtering: filtering || undefined,
          limit: 500
        },
        tokenCandidates
      }),
      requestMetaAcrossTokens({
        path: insightsPath,
        params: {
          fields: 'reach',
          date_preset: datePreset,
          breakdowns: 'age,gender',
          level: 'campaign',
          filtering: filtering || undefined,
          limit: 500
        },
        tokenCandidates
      })
    ]);

    if (timeseriesResult.status === 'fulfilled') {
      insightRows.push(...(Array.isArray(timeseriesResult.value?.data) ? timeseriesResult.value.data : []));
    } else {
      const message = extractApiErrorMessage(timeseriesResult.reason);
      timeseriesErrors.push({ accountId: account.id, message });
      console.warn('[Meta Insights] Timeseries fetch failed:', message);
    }

    if (demographicsResult.status === 'fulfilled') {
      demographicRows.push(...(Array.isArray(demographicsResult.value?.data) ? demographicsResult.value.data : []));
    } else {
      const message = extractApiErrorMessage(demographicsResult.reason);
      demographicErrors.push({ accountId: account.id, message });
      console.warn('[Meta Insights] Demographics fetch failed:', message);
    }
  }));

  if (!insightRows.length && timeseriesErrors.length > 0) {
    throw buildStageErrorWithDetails(
      'Insights',
      'Meta insights request failed. Verify ad-account access, campaign permissions, and selected date range.',
      {
        range,
        campaignId: campaignId || '',
        adSetId: adSetId || '',
        timeseriesErrors: timeseriesErrors.slice(0, 5),
        demographicErrors: demographicErrors.slice(0, 5)
      },
      502
    );
  }

  const aggregated = aggregateInsightRows(insightRows);

  return {
    summary: aggregated.summary,
    timeseries: aggregated.timeseries,
    demographics: aggregateDemographicsRows(demographicRows),
    meta: {
      dataSource: 'meta-graph',
      hasData: aggregated.timeseries.length > 0,
      timeseriesRows: insightRows.length,
      demographicRows: demographicRows.length,
      warningCount: timeseriesErrors.length + demographicErrors.length
    }
  };
};

module.exports = {
  extractApiErrorMessage,
  buildStageError,
  buildStageErrorWithDetails,
  getEnvConfig,
  getAccessContextForUser,
  getUserAdAccounts,
  getSetupBundle,
  getConnectionDiagnostics,
  getAdPreviews,
  searchMetaLocations,
  getPageLeads,
  getAdAccountBillingSummary,
  verifyMetaAdsManagementPermission,
  createMetaCampaignInAdsManager,
  fetchMetaCampaignsFromAdsManager,
  deleteMetaCampaignInAdsManager,
  exchangeCodeForAccessToken,
  getLoginDialogUrl,
  saveUserConnection,
  ensureUserConnectionRecord,
  saveUserSelections,
  saveUserAdAccountSelection,
  fetchInsightsFilters,
  fetchInsightsDashboard,
  fetchRemoteCampaigns,
  uploadCreativeAsset,
  createFullAdStack,
  createMetaAdStack,
  createMetaCampaignFromCrud,
  createMetaAdStackFromCrud,
  updateCampaign,
  fetchMetaDeliverySnapshot,
  fetchMetaCampaignStatus,
  pauseCampaign,
  resumeCampaign,
  archiveMetaCrudAssets,
  updateMetaCampaignFromCrud,
  updateMetaCrudDeliveryStatus,
  fetchInsights,
  fetchCampaignInsights,
  fetchCrudCampaignInsights,
  syncCampaignAnalyticsRecord,
  syncAllCampaignAnalytics,
  syncCrudCampaignAnalyticsRecord,
  syncAllCrudCampaignAnalytics,
  refreshCrudCampaignAnalytics,
  mapCrudDateRangeToMetaPreset,
  updateCampaignDeliveryStatus,
  getOrCreateWalletRecord,
  ensureWalletBalance,
  trackPixelEvent,
  shouldUseMockMode,
  normalizeAdAccountId,
  toCanonicalAdAccountId
};
