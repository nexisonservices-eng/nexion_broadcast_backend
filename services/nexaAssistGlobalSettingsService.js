const mongoose = require('mongoose');
const NexaAssistGlobalSetting = require('../models/NexaAssistGlobalSetting');

class NexaAssistGlobalSettingsError extends Error {
  constructor(code, message, status = 400) {
    super(message);
    this.name = 'NexaAssistGlobalSettingsError';
    this.code = code;
    this.status = status;
  }
}

const normalizeObjectId = (value, fieldName) => {
  const normalized = String(value || '').trim();
  if (!normalized || !mongoose.Types.ObjectId.isValid(normalized)) {
    throw new NexaAssistGlobalSettingsError(`INVALID_${String(fieldName).toUpperCase()}`, `${fieldName} must be a valid ObjectId`);
  }
  return normalized;
};

const normalizeUserId = (value) => {
  if (value === undefined || value === null || String(value).trim() === '') return null;
  return normalizeObjectId(value, 'userId');
};

const project = (setting, companyId) => ({
  companyId: String(setting?.companyId || companyId),
  autoMessageEnabled: setting?.autoMessageEnabled === true,
  updatedAt: setting?.updatedAt || null,
  updatedBy: setting?.updatedBy ? String(setting.updatedBy) : null,
});

const getGlobalSetting = async ({ companyId, SettingModel = NexaAssistGlobalSetting } = {}) => {
  const normalizedCompanyId = normalizeObjectId(companyId, 'companyId');
  const setting = await SettingModel.findOne({ companyId: normalizedCompanyId });
  return project(setting, normalizedCompanyId);
};

const isGlobalAutoMessageEnabled = async ({ companyId, SettingModel = NexaAssistGlobalSetting } = {}) => {
  try {
    const setting = await getGlobalSetting({ companyId, SettingModel });
    return setting.autoMessageEnabled === true;
  } catch (_error) {
    // Automation must fail closed when the setting cannot be read.
    return false;
  }
};

const updateGlobalSetting = async ({ companyId, userId, enabled, SettingModel = NexaAssistGlobalSetting } = {}) => {
  const normalizedCompanyId = normalizeObjectId(companyId, 'companyId');
  const normalizedUserId = normalizeUserId(userId);
  if (typeof enabled !== 'boolean') {
    throw new NexaAssistGlobalSettingsError('INVALID_ENABLED', 'enabled must be a boolean');
  }

  const update = {
    $set: {
      autoMessageEnabled: enabled,
      updatedBy: normalizedUserId,
    },
    $setOnInsert: {
      companyId: normalizedCompanyId,
    },
  };

  try {
    const setting = await SettingModel.findOneAndUpdate(
      { companyId: normalizedCompanyId },
      update,
      { new: true, upsert: true, runValidators: true, setDefaultsOnInsert: true },
    );
    return project(setting, normalizedCompanyId);
  } catch (error) {
    if (error?.code !== 11000) throw error;
    // A concurrent creator won the unique-key race; update that same company record.
    const setting = await SettingModel.findOneAndUpdate(
      { companyId: normalizedCompanyId },
      { $set: { autoMessageEnabled: enabled, updatedBy: normalizedUserId } },
      { new: true, runValidators: true },
    );
    if (!setting) throw new NexaAssistGlobalSettingsError('SETTING_UNAVAILABLE', 'Unable to save Nexa Assist settings', 503);
    return project(setting, normalizedCompanyId);
  }
};

module.exports = {
  NexaAssistGlobalSettingsError,
  getGlobalSetting,
  isGlobalAutoMessageEnabled,
  updateGlobalSetting,
};
