const mongoose = require('mongoose');

const NexaAssistGlobalSettingSchema = new mongoose.Schema({
  companyId: {
    type: mongoose.Schema.Types.ObjectId,
    ref: 'company',
    required: true,
  },
  autoMessageEnabled: {
    type: Boolean,
    required: true,
    default: false,
  },
  updatedBy: {
    type: mongoose.Schema.Types.ObjectId,
    ref: 'User',
    default: null,
  },
}, {
  collection: 'nexa_assist_global_settings',
  timestamps: true,
});

NexaAssistGlobalSettingSchema.index(
  { companyId: 1 },
  { unique: true, name: 'nexa_assist_global_setting_company_unique' },
);

module.exports = mongoose.models.NexaAssistGlobalSetting ||
  mongoose.model('NexaAssistGlobalSetting', NexaAssistGlobalSettingSchema);
