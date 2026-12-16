const express = require('express');
const auth = require('../middleware/auth');
const settingsService = require('../services/nexaAssistGlobalSettingsService');

const router = express.Router();
router.use(auth);

const companyIdFromRequest = (req) => String(req?.user?.companyId || req?.companyId || '').trim();
const userIdFromRequest = (req) => String(req?.user?.id || req?.user?.userId || '').trim();

const sendError = (res, error) => {
  const status = Number(error?.status) >= 400 && Number(error?.status) < 500 ? Number(error.status) : 500;
  if (status >= 500) return res.status(status).json({ success: false, error: 'Unable to process Nexa Assist settings' });
  return res.status(status).json({ success: false, error: error.message });
};

router.get('/settings', async (req, res) => {
  try {
    const companyId = companyIdFromRequest(req);
    if (!companyId) return res.status(403).json({ success: false, error: 'Company context is required' });
    return res.json({ success: true, data: await settingsService.getGlobalSetting({ companyId }) });
  } catch (error) {
    return sendError(res, error);
  }
});

router.patch('/settings/auto-message', async (req, res) => {
  try {
    const companyId = companyIdFromRequest(req);
    if (!companyId) return res.status(403).json({ success: false, error: 'Company context is required' });
    const result = await settingsService.updateGlobalSetting({
      companyId,
      userId: userIdFromRequest(req),
      enabled: req?.body?.enabled,
    });
    return res.json({ success: true, data: result });
  } catch (error) {
    return sendError(res, error);
  }
});

module.exports = router;
