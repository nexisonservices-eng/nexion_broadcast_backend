const { test } = require('node:test');
const assert = require('node:assert/strict');
const { registerWhatsAppWebhookRoutes } = require('../routes/whatsappWebhookRoutes');

const baseInput = () => ({
  conversation: {
    _id: '507f1f77bcf86cd799439011',
    companyId: '507f1f77bcf86cd799439012',
    userId: '507f1f77bcf86cd799439013',
    contactId: '507f1f77bcf86cd799439014',
    lastMessageTime: new Date()
  },
  normalizedType: 'text',
  text: 'What services do you provide?',
  messageId: 'wamid.test-diagnostic',
  companyId: '507f1f77bcf86cd799439012',
  userId: '507f1f77bcf86cd799439013',
  phoneNumberId: 'phone-number-id',
  credentials: { phoneNumberId: 'phone-number-id' },
  contact: { _id: '507f1f77bcf86cd799439014', phone: '+910000000000' },
  nexAssistAuthContext: {
    trusted: true,
    userId: '507f1f77bcf86cd799439013',
    phoneNumberId: 'phone-number-id'
  }
});

const createHarness = ({ retrieve, execute, validateLease } = {}) => {
  let executeCalls = 0;
  let releaseCalls = 0;
  const app = { get() {}, post() {} };
  const leaseService = {
    async acquireAutomationLease() {
      return { automationGeneration: 1, leaseToken: 'lease-token' };
    },
    async validateAutomationLease() {
      if (validateLease) return validateLease();
      return true;
    },
    async releaseAutomationLease() {
      releaseCalls += 1;
    }
  };
  const result = registerWhatsAppWebhookRoutes(app, {
    whatsappConfig: { WEBHOOK_VERIFY_TOKEN: 'verify-token' },
    resolveUserIdByPhoneNumberId: async () => 'user',
    resolveWhatsAppUserMappingByPhoneNumberId: async () => ({ userId: 'user', duplicateCount: 1 }),
    getWhatsAppCredentialsByUserId: async () => ({ phoneNumberId: 'phone-number-id' }),
    automationStateService: {
      async getAutomationState() {
        return { automationStatus: 'active', automationGeneration: 1 };
      }
    },
    automationLeaseService: leaseService,
    globalAutomationSettingsService: {
      async isGlobalAutoMessageEnabled() {
        return true;
      }
    },
    knowledgeAdapter: {
      async retrieve() {
        if (retrieve) return retrieve();
        return { status: 'answered', answer: 'A grounded answer', evidence: [{ text: 'Evidence' }], confidence: 'high' };
      }
    },
    automationExecutor: {
      async execute(input) {
        executeCalls += 1;
        if (execute) return execute(input);
        return { status: 'sent', reason: 'test_only' };
      }
    }
  });
  return {
    prepare: result.prepareAutomationDecision,
    get executeCalls() { return executeCalls; },
    get releaseCalls() { return releaseCalls; }
  };
};

const captureConsole = async (callback) => {
  const original = { error: console.error, warn: console.warn, info: console.info };
  const logs = [];
  console.error = (...args) => logs.push(['error', ...args]);
  console.warn = (...args) => logs.push(['warn', ...args]);
  console.info = (...args) => logs.push(['info', ...args]);
  try {
    return { result: await callback(), logs };
  } finally {
    console.error = original.error;
    console.warn = original.warn;
    console.info = original.info;
  }
};

test('passes contact to the executor and does not retry a successful execution', async () => {
  let receivedContact = null;
  const harness = createHarness({
    execute: async input => {
      receivedContact = input.contact;
      return { status: 'sent' };
    }
  });
  const { result } = await captureConsole(() => harness.prepare(baseInput()));
  assert.equal(result.execution.status, 'sent');
  assert.deepEqual(receivedContact, baseInput().contact);
  assert.equal(harness.executeCalls, 1);
});

test('reports retrieval exceptions as retrieval failures and still makes only one fallback execution attempt', async () => {
  const harness = createHarness({
    retrieve: async () => {
      const error = new Error('transport details must not be logged');
      error.code = 'RETRIEVAL_TEST';
      throw error;
    },
    execute: async () => ({ status: 'skipped', reason: 'test_gate' })
  });
  const { result, logs } = await captureConsole(() => harness.prepare(baseInput()));
  assert.equal(result.retrievalStatus, 'unavailable');
  assert.equal(result.execution.reason, 'test_gate');
  assert.equal(harness.executeCalls, 1);
  const diagnostic = logs.find(entry => entry[0] === 'error' && entry[1] === '[NexaAssist] automation stage failed');
  assert.deepEqual(diagnostic[2], {
    stage: 'retrieval',
    inboundMessageId: 'wamid.test-diagnostic',
    companyId: '507f1f77bcf86cd799439012',
    errorName: 'Error',
    errorCode: 'RETRIEVAL_TEST'
  });
});

test('reports lease exceptions without invoking the executor', async () => {
  const error = new Error('lease database failure');
  error.code = 'LEASE_TEST';
  const harness = createHarness({ validateLease: async () => { throw error; } });
  const { result } = await captureConsole(() => harness.prepare(baseInput()));
  assert.equal(result.retrievalStatus, 'skipped');
  assert.equal(result.safeFallbackReason, 'automation_lease_unavailable');
  assert.equal(harness.executeCalls, 0);
});

test('reports executor exceptions without retrying the outbound operation', async () => {
  const harness = createHarness({
    execute: async () => {
      const error = new Error('executor failure');
      error.code = 'EXECUTOR_TEST';
      throw error;
    }
  });
  const { result } = await captureConsole(() => harness.prepare(baseInput()));
  assert.equal(result.retrievalStatus, 'answered');
  assert.equal(result.safeFallbackReason, 'executor_exception');
  assert.deepEqual(result.execution, { status: 'failed', reason: 'executor_exception' });
  assert.equal(harness.executeCalls, 1);
});

test('reports finalization exceptions separately after the executor returns', async () => {
  const execution = {};
  Object.defineProperty(execution, 'status', {
    get() {
      throw new Error('finalization failure');
    }
  });
  const harness = createHarness({
    retrieve: async () => ({ status: 'insufficient_information', answer: null, evidence: [], reason: 'test_insufficient' }),
    execute: async () => execution
  });
  const { result } = await captureConsole(() => harness.prepare(baseInput()));
  assert.equal(result.retrievalStatus, 'no_answer');
  assert.equal(result.safeFallbackReason, 'finalization_exception');
  assert.deepEqual(result.execution, { status: 'failed', reason: 'finalization_exception' });
  assert.equal(harness.executeCalls, 1);
});
