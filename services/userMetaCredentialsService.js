const axios = require('axios');

const ADMIN_API_BASE_URLS = [
  process.env.ADMIN_API_BASE_URL,
  process.env.ADMIN_BACKEND_URL
]
  .map((url) => (url || '').trim())
  .filter(Boolean)
  .filter((url, index, arr) => arr.indexOf(url) === index);

const ADMIN_USER_CREDENTIALS_ENDPOINT =
  process.env.ADMIN_USER_CREDENTIALS_ENDPOINT ||
  process.env.ADMIN_CREDENTIALS_ENDPOINT_PATH ||
  '/api/user/credentials';

const ADMIN_USER_CREDENTIALS_BY_ID_ENDPOINT =
  process.env.ADMIN_USER_CREDENTIALS_BY_ID_ENDPOINT || '/internal/user/credentials';

const ADMIN_USER_CREDENTIALS_BY_META_APP_ID_ENDPOINT =
  process.env.ADMIN_USER_CREDENTIALS_BY_META_APP_ID_ENDPOINT || '/internal/user/credentials/by-meta-app-id';

const ADMIN_INTERNAL_API_KEY = [
  process.env.ADMIN_INTERNAL_API_KEY,
  process.env.INTERNAL_API_KEY,
  process.env.WHATSAPP_BACKEND_INTERNAL_API_KEY
]
  .map((value) => (value || '').trim())
  .find(Boolean) || null;

const getAdminBackendConfig = () => ({
  baseUrls: ADMIN_API_BASE_URLS,
  internalApiKey: ADMIN_INTERNAL_API_KEY,
  configured: ADMIN_API_BASE_URLS.length > 0 && Boolean(ADMIN_INTERNAL_API_KEY),
  missing: [
    ADMIN_API_BASE_URLS.length > 0 ? null : 'ADMIN_BACKEND_URL or ADMIN_API_BASE_URL',
    ADMIN_INTERNAL_API_KEY ? null : 'ADMIN_INTERNAL_API_KEY'
  ].filter(Boolean)
});

const normalizeMetaConfig = (data) => {
  if (!data) return null;

  const trim = (value) => String(value || '').trim();
  const normalizeAdAccountId = (value) => {
    const raw = String(value || '')
      .trim()
      .replace(/\s+/g, '')
      .replace(/^(?:act_)+/i, '');

    return raw ? `act_${raw}` : '';
  };

  const appId = trim(data.metaAppId || data.metaappid);
  const appSecret = trim(data.metaAppSecret || data.metaappsecret);
  const redirectUri = trim(data.metaRedirectUri || data.metaredirecturi);
  const userAccessToken = trim(data.metaUserAccessToken || data.metauseraccesstoken);
  const adAccountId = normalizeAdAccountId(data.metaAdAccountId || data.metaadaccountid);
  const leadFormId = trim(data.metaLeadFormId || data.metaleadformid);
  const pageAccessToken = trim(data.metaPageAccessToken || data.metapageaccesstoken);
  const apiVersion = trim(data.metaApiVersion || data.metaapiversion || 'v23.0') || 'v23.0';

  return {
    appId,
    appSecret,
    redirectUri,
    userAccessToken,
    adAccountId,
    leadFormId,
    pageAccessToken,
    apiVersion,
    jwtSecret: trim(data.metaJwtSecret || data.metajwtsecret),
    credentialOwnerUserId: trim(data.credentialOwnerUserId || data.credentialowneruserid || data.userId || data.userid)
  };
};

const getMetaConfigForUser = async ({ authHeader = '' }) => {
  if (!authHeader.startsWith('Bearer ')) return null;

  for (const baseUrl of ADMIN_API_BASE_URLS) {
    try {
      const response = await axios.get(`${baseUrl}${ADMIN_USER_CREDENTIALS_ENDPOINT}`, {
        headers: {
          Authorization: authHeader
        },
        timeout: 10000
      });

      return normalizeMetaConfig(response.data?.data);
    } catch (error) {
      if ([401, 403].includes(error?.response?.status)) {
        throw error;
      }
    }
  }

  return null;
};

const getMetaConfigByUserId = async (userId, { throwOnError = false } = {}) => {
  if (!userId) return null;

  const normalizedUserId = String(userId).trim();
  if (!normalizedUserId) return null;

  for (const baseUrl of ADMIN_API_BASE_URLS) {
    try {
      const headers = {};
      if (ADMIN_INTERNAL_API_KEY) {
        headers['x-internal-api-key'] = ADMIN_INTERNAL_API_KEY;
      }

      const response = await axios.get(
        `${baseUrl}${ADMIN_USER_CREDENTIALS_BY_ID_ENDPOINT}/${encodeURIComponent(normalizedUserId)}`,
        {
          headers,
          timeout: 10000
        }
      );

      const config = normalizeMetaConfig(response.data?.data);
      if (config || !throwOnError) return config;
    } catch (error) {
      continue;
    }
  }

  if (throwOnError) {
    const error = new Error('Unable to load the current Admin Meta configuration. Please retry before requesting billing.');
    error.status = 503;
    throw error;
  }

  return null;
};

const getMetaConfigByAppId = async (metaAppId, { throwOnError = false } = {}) => {
  const normalizedAppId = String(metaAppId || '').trim();
  if (!normalizedAppId) return null;

  for (const baseUrl of ADMIN_API_BASE_URLS) {
    try {
      const headers = {};
      if (ADMIN_INTERNAL_API_KEY) headers['x-internal-api-key'] = ADMIN_INTERNAL_API_KEY;
      const response = await axios.get(
        `${baseUrl}${ADMIN_USER_CREDENTIALS_BY_META_APP_ID_ENDPOINT}/${encodeURIComponent(normalizedAppId)}`,
        { headers, timeout: 10000 }
      );
      const data = response.data?.data;
      if (!data) return null;
      const config = normalizeMetaConfig(data);
      if (!config) return null;
      return {
        ...config,
        metaAppId: String(data.metaAppId || data.metaappid || '').trim(),
        phoneNumberId: String(data.whatsappId || data.whatsappid || '').trim(),
        userId: String(data.userId || '').trim(),
        companyId: String(data.companyId || '').trim()
      };
    } catch (error) {
      if ([401, 403].includes(error?.response?.status)) throw error;
    }
  }

  if (throwOnError) {
    const error = new Error('Unable to load Meta credentials for the requested App ID.');
    error.status = 503;
    throw error;
  }
  return null;
};

module.exports = {
  getMetaConfigForUser,
  getMetaConfigByUserId,
  getMetaConfigByAppId,
  getAdminBackendConfig
};
