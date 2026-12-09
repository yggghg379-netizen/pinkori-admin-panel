const crypto = require("node:crypto");

const send = (res, status, payload) => res.status(status).json(payload);

function passwordMatches(received, expected) {
  if (typeof received !== "string" || typeof expected !== "string" || !expected) return false;
  const a = Buffer.from(received);
  const b = Buffer.from(expected);
  return a.length === b.length && crypto.timingSafeEqual(a, b);
}

function redisConfig() {
  // PINKORI's Upstash integration variables are the primary configuration.
  // The generic names remain as fallbacks for standalone deployments.
  const url =
    process.env.PINKORI_KV_REST_API_URL ||
    process.env.UPSTASH_REDIS_REST_URL;
  const token =
    process.env.PINKORI_KV_REST_API_TOKEN ||
    process.env.UPSTASH_REDIS_REST_TOKEN;

  if (!url || !token) {
    throw new Error("Redis REST URL or full-access REST token is not configured.");
  }

  return { url: url.replace(/\\/+$/, ""), token };
}

async function redisCommand(config, command) {
  const response = await fetch(config.url, {
    method: "POST",
    headers: {
      Authorization: `Bearer ${config.token}`,
      "Content-Type": "application/json"
    },
    body: JSON.stringify(command),
    signal: AbortSignal.timeout(15000)
  });
  const data = await response.json().catch(() => ({}));
  if (!response.ok || data.error) {
    throw new Error(data.error || `Redis request failed (${response.status}).`);
  }
  return data.result;
}

async function readValue(config, key, type) {
  switch (type) {
    case "string": return redisCommand(config, ["GET", key]);
    case "list": return redisCommand(config, ["LRANGE", key, "0", "-1"]);
    case "hash": return redisCommand(config, ["HGETALL", key]);
    case "set": return redisCommand(config, ["SMEMBERS", key]);
    case "zset": return redisCommand(config, ["ZRANGE", key, "0", "-1", "WITHSCORES"]);
    case "none": return null;
    default: return { unsupportedType: type };
  }
}

module.exports = async function handler(req, res) {
  res.setHeader("Cache-Control", "no-store, max-age=0");
  res.setHeader("X-Content-Type-Options", "nosniff");

  if (req.method !== "POST") {
    res.setHeader("Allow", "POST");
    return send(res, 405, { error: "Method not allowed." });
  }

  if (!passwordMatches(req.headers["x-admin-password"], process.env.ADMIN_PASSWORD)) {
    return send(res, 401, { error: "Invalid admin password." });
  }

  try {
    const config = redisConfig();
    const body = req.body || {};
    const action = body.action;

    if (action === "list") {
      const cursor = String(body.cursor ?? "0");
      if (!/^\\d+$/.test(cursor)) return send(res, 400, { error: "Invalid scan cursor." });

      // SCAN avoids blocking Redis with KEYS * on a large production database.
      const scan = await redisCommand(config, ["SCAN", cursor, "COUNT", "100"]);
      const nextCursor = String(scan?.[0] ?? "0");
      const keys = Array.isArray(scan?.[1]) ? scan[1] : [];
      const entries = await Promise.all(keys.map(async (key) => {
        const type = await redisCommand(config, ["TYPE", key]);
        const [value, ttl] = await Promise.all([
          readValue(config, key, type),
          redisCommand(config, ["TTL", key])
        ]);
        return { key, type, value, ttl };
      }));
      return send(res, 200, { entries, cursor: nextCursor, done: nextCursor === "0" });
    }

    if (action === "delete") {
      if (typeof body.key !== "string" || !body.key || body.key.length > 1024) {
        return send(res, 400, { error: "A valid key is required." });
      }
      const deleted = await redisCommand(config, ["DEL", body.key]);
      return send(res, 200, { deleted: Number(deleted) || 0 });
    }

    return send(res, 400, { error: "Unknown action." });
  } catch (error) {
    console.error("[admin redis]", error);
    return send(res, 500, { error: "Redis operation failed. Check the server logs and environment variables." });
  }
};
