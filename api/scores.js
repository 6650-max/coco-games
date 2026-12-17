// Coco Merge leaderboard API (Vercel serverless function + Upstash Redis REST)
// GET  /api/scores            -> { today:[{rank,name,score}], all:[...], day:"YYYY-MM-DD" }
// POST /api/scores {name,score,moves,ms} -> { ok, todayRank, allRank, today, all }

const URL_ = process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL;
const TOKEN = process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN;

const TOP = 20;          // rows returned per list
const KEEP = 200;        // rows kept per key
const MAX_SCORE = 5000000;
const SEP = '\u0001';

async function redis(cmds) {
  const r = await fetch(`${URL_}/pipeline`, {
    method: 'POST',
    headers: { Authorization: `Bearer ${TOKEN}`, 'Content-Type': 'application/json' },
    body: JSON.stringify(cmds),
  });
  if (!r.ok) throw new Error('redis ' + r.status);
  const out = await r.json();
  return out.map(x => { if (x.error) throw new Error(x.error); return x.result; });
}

function kstDay() {
  const d = new Date(Date.now() + 9 * 3600 * 1000);
  return d.toISOString().slice(0, 10);
}

function parseList(flat) {
  const rows = [];
  for (let i = 0; i < (flat || []).length; i += 2) {
    const member = String(flat[i]);
    rows.push({ rank: rows.length + 1, name: member.split(SEP)[0], score: Math.round(Number(flat[i + 1])) });
  }
  return rows;
}

function cleanName(n) {
  return String(n || '')
    .replace(/[\u0000-\u001f\u007f<>]/g, '')
    .replace(/\s+/g, ' ')
    .trim()
    .slice(0, 12);
}

async function lists(day) {
  const [t, a] = await redis([
    ['ZREVRANGE', `cm:day:${day}`, '0', String(TOP - 1), 'WITHSCORES'],
    ['ZREVRANGE', 'cm:all', '0', String(TOP - 1), 'WITHSCORES'],
  ]);
  return { today: parseList(t), all: parseList(a) };
}

module.exports = async (req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  if (!URL_ || !TOKEN) return res.status(503).json({ error: 'storage_not_configured' });
  const day = kstDay();

  try {
    if (req.method === 'GET') {
      return res.status(200).json({ day, ...(await lists(day)) });
    }

    if (req.method === 'POST') {
      let body = req.body;
      if (typeof body === 'string') { try { body = JSON.parse(body); } catch (e) { body = {}; } }
      body = body || {};

      const name = cleanName(body.name);
      const score = Math.floor(Number(body.score));
      const moves = Math.floor(Number(body.moves));
      const ms = Math.floor(Number(body.ms));

      if (!name) return res.status(400).json({ error: 'name' });
      if (!Number.isFinite(score) || score <= 0 || score > MAX_SCORE) return res.status(400).json({ error: 'score' });
      // light sanity checks: each move can't plausibly earn more than this, and moves take time
      if (!Number.isFinite(moves) || moves < 1 || score > moves * 40000) return res.status(400).json({ error: 'score' });
      if (!Number.isFinite(ms) || ms < moves * 60) return res.status(400).json({ error: 'score' });

      // rate limit: 6 submissions per minute per IP
      const ip = String(req.headers['x-forwarded-for'] || 'x').split(',')[0].trim();
      const [count] = await redis([['INCR', `cm:rl:${ip}`], ['EXPIRE', `cm:rl:${ip}`, '60']]);
      if (count > 6) return res.status(429).json({ error: 'slow_down' });

      const member = name + SEP + Date.now().toString(36) + Math.random().toString(36).slice(2, 6);
      const dayKey = `cm:day:${day}`;
      const r = await redis([
        ['ZADD', dayKey, String(score), member],
        ['ZADD', 'cm:all', String(score), member],
        ['EXPIRE', dayKey, String(3 * 86400)],
        ['ZREVRANK', dayKey, member],
        ['ZREVRANK', 'cm:all', member],
        ['ZREMRANGEBYRANK', dayKey, '0', String(-KEEP - 1)],
        ['ZREMRANGEBYRANK', 'cm:all', '0', String(-KEEP - 1)],
      ]);
      const todayRank = r[3] == null ? null : r[3] + 1;
      const allRank = r[4] == null ? null : r[4] + 1;
      return res.status(200).json({ ok: true, day, todayRank, allRank, name, ...(await lists(day)) });
    }

    res.setHeader('Allow', 'GET, POST');
    return res.status(405).json({ error: 'method' });
  } catch (e) {
    return res.status(500).json({ error: 'server' });
  }
};
