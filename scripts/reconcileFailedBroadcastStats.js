const path = require('path');
const mongoose = require('mongoose');
const Broadcast = require('../models/Broadcast');
const broadcastService = require('../services/broadcastService');

require('dotenv').config({ path: path.join(__dirname, '..', '.env') });

const args = process.argv.slice(2);
const hasFlag = (flag) => args.includes(flag);
const getArg = (flag, fallback = '') => {
  const index = args.indexOf(flag);
  if (index >= 0 && args[index + 1] && !args[index + 1].startsWith('--')) {
    return args[index + 1];
  }
  const inline = args.find((value) => value.startsWith(`${flag}=`));
  return inline ? inline.slice(flag.length + 1) : fallback;
};

const ids = String(getArg('--id', ''))
  .split(',')
  .map((value) => value.trim())
  .filter(Boolean);
const companyId = String(getArg('--companyId', '')).trim();
const limit = Math.min(Math.max(Number(getArg('--limit', '100')) || 100, 1), 1000);
const apply = hasFlag('--apply');

async function main() {
  await mongoose.connect(process.env.MONGODB_URI);

  const filter = {
    'statusProcessingIssue.code': 'BROADCAST_STATS_SYNC_FAILED',
  };
  if (ids.length) filter._id = { $in: ids };
  if (companyId) filter.companyId = companyId;

  const broadcasts = await Broadcast.find(filter)
    .sort({ createdAt: 1 })
    .limit(limit)
    .select('_id name companyId createdAt status stats statusProcessingIssue')
    .lean();

  console.log(JSON.stringify({
    mode: apply ? 'apply' : 'dry-run',
    count: broadcasts.length,
    broadcasts: broadcasts.map((broadcast) => ({
      id: String(broadcast._id),
      name: broadcast.name,
      companyId: String(broadcast.companyId || ''),
      createdAt: broadcast.createdAt,
      stats: broadcast.stats,
      issue: broadcast.statusProcessingIssue,
    })),
  }, null, 2));

  if (apply) {
    for (const broadcast of broadcasts) {
      const result = await broadcastService.syncBroadcastStats(broadcast._id);
      console.log(JSON.stringify({
        id: String(broadcast._id),
        success: Boolean(result?.success),
        error: result?.error || null,
        stats: result?.data?.stats || null,
      }));
    }
  }
}

main()
  .catch((error) => {
    console.error(error?.stack || error);
    process.exitCode = 1;
  })
  .finally(async () => {
    await mongoose.disconnect();
  });
