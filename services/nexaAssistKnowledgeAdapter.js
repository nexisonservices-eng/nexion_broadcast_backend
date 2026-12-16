const axios = require('axios');
const crypto = require('crypto');

const DEFAULT_TIMEOUT_MS = 60_000;
const RETRIEVAL_PATH = '/api/nexa-assist/knowledge/internal/retrieve';
const USER_ID_HEADER = 'x-nexa-assist-user-id';
const PHONE_NUMBER_ID_HEADER = 'x-nexa-assist-phone-number-id';

const getConfig = (env = process.env) => ({
  baseUrl: String(env.NEXA_ASSIST_INTERNAL_URL || env.ADMIN_BACKEND_URL || env.ADMIN_API_BASE_URL || '').trim().replace(/\/$/, ''),
  internalKey: String(env.NEXA_ASSIST_INTERNAL_API_KEY || '').trim(),
  serviceId: String(env.NEXA_ASSIST_INTERNAL_SERVICE_ID || '').trim(),
  timeoutMs: Math.max(500, Math.min(Number(env.NEXA_ASSIST_INTERNAL_TIMEOUT_MS || DEFAULT_TIMEOUT_MS), DEFAULT_TIMEOUT_MS))
});

const canonicalize = ({ method = 'POST', path = RETRIEVAL_PATH, requestId, timestamp, serviceId, companyId, userId, phoneNumberId, body }) =>
  `${String(method).toUpperCase()}\n${path}\n${requestId}\n${timestamp}\n${serviceId}\n${companyId}\n${userId}\n${phoneNumberId}\n${JSON.stringify(body || {})}`;

const signRequest = ({ secret, method = 'POST', path = RETRIEVAL_PATH, requestId, timestamp, serviceId, companyId, userId, phoneNumberId, body }) =>
  crypto.createHmac('sha256', secret).update(canonicalize({ method, path, requestId, timestamp, serviceId, companyId, userId, phoneNumberId, body }), 'utf8').digest('hex');

const createNexaAssistKnowledgeAdapter = ({ httpClient = axios, env = process.env, logger = console } = {}) => ({
  async retrieve({ companyId, userId, phoneNumberId, question, context } = {}) {
    const config = getConfig(env);
    if (!config.baseUrl || !config.internalKey || !config.serviceId || !String(companyId || '').trim() || !String(userId || '').trim() || !String(phoneNumberId || '').trim()) {
      return { status: 'unavailable', answer: null, evidence: [], confidence: 'none', reason: 'internal_integration_not_configured' };
    }
    const timestamp = String(Date.now());
    const requestId = crypto.randomUUID();
    const url = `${config.baseUrl}${RETRIEVAL_PATH}`;
    const safeContext = { url, requestId, timeoutMs: config.timeoutMs, serviceIdConfigured: Boolean(config.serviceId), companyIdPresent: Boolean(companyId), userIdPresent: Boolean(userId), phoneNumberIdPresent: Boolean(phoneNumberId) };
    const body = { question: String(question || '').trim(), ...(context !== undefined ? { context } : {}) };
    logger.info?.('[NexaAssist] knowledge retrieval request', safeContext);
    try {
      const response = await httpClient.post(
        url,
        body,
        {
          timeout: config.timeoutMs,
          headers: {
            'x-nexa-assist-service-id': config.serviceId,
            'x-nexa-assist-company-id': String(companyId || '').trim(),
            [USER_ID_HEADER]: String(userId || '').trim(),
            [PHONE_NUMBER_ID_HEADER]: String(phoneNumberId || '').trim(),
            'x-nexa-assist-request-id': requestId,
            'x-nexa-assist-timestamp': timestamp,
            'x-nexa-assist-signature': signRequest({ secret: config.internalKey, method: 'POST', path: RETRIEVAL_PATH, requestId, timestamp, serviceId: config.serviceId, companyId: String(companyId || '').trim(), userId: String(userId || '').trim(), phoneNumberId: String(phoneNumberId || '').trim(), body }),
            'content-type': 'application/json'
          }
        }
      );
      logger.info?.('[NexaAssist] knowledge retrieval response', { ...safeContext, status: Number(response?.status || 200) });
      return response?.data?.data || { status: 'no_answer', answer: null, evidence: [], confidence: 'none', reason: 'empty_knowledge_response' };
    } catch (error) {
      const status = Number(error?.response?.status || 0);
      logger.warn?.('[NexaAssist] knowledge retrieval failed', { ...safeContext, status: status || null, code: error?.code || null, errorType: error?.response ? 'http_response' : 'transport', redirectedTo: error?.request?.res?.responseUrl || null });
      return {
        status: 'unavailable',
        answer: null,
        evidence: [],
        confidence: 'none',
        reason: status === 401 || status === 403 ? 'internal_authentication_rejected' : 'knowledge_service_unavailable'
      };
    }
  }
});

module.exports = {
  DEFAULT_TIMEOUT_MS,
  RETRIEVAL_PATH,
  getConfig,
  canonicalize,
  signRequest,
  createNexaAssistKnowledgeAdapter,
  retrieve: createNexaAssistKnowledgeAdapter().retrieve
};
