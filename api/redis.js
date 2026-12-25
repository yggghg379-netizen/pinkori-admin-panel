const crypto = require("node:crypto");

const send = (res, status, payload) => res.status(status).json(payload);

function passwordMatches(received, expected) {
  if (typeof received !== "string" || typeof expected !== "string" || !expected) return false;
  const a = Buffer.from(received), b = Buffer.from(expected);
  return a.length === b.length && crypto.timingSafeEqual(a, b);
}

function redisConfig() {
  const url = process.env.PINKORI_KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL;
  const token = process.env.PINKORI_KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN;
  if (!url || !token) throw new Error("Redis REST URL or full-access REST token is not configured.");
  return { url: url.replace(/\/+$/, ""), token };
}

async function redis(config, command) {
  const response = await fetch(config.url, {
    method: "POST",
    headers: { Authorization: `Bearer ${config.token}`, "Content-Type": "application/json" },
    body: JSON.stringify(command),
    signal: AbortSignal.timeout(15000)
  });
  const data = await response.json().catch(() => ({}));
  if (!response.ok || data.error) throw new Error(data.error || `Redis request failed (${response.status}).`);
  return data.result;
}

function parseJson(value) {
  if (!value) return null;
  try { return typeof value === "string" ? JSON.parse(value) : value; } catch { return null; }
}

async function getAccount(config, discordId) {
  const raw = await redis(config, ["GET", `pinkori:account:discord:${discordId}`]);
  const account = parseJson(raw);
  if (!account) return null;
  return {
    id: account.id || null,
    provider: account.provider || null,
    discordId: String(account.discordId || discordId),
    username: account.username || null,
    discordUsername: account.discordUsername || null,
    avatar: account.avatar || null,
    country: account.country || "Unavailable",
    createdAt: account.createdAt || null,
    updatedAt: account.updatedAt || null
  };
}

async function listUsers(config, cursor) {
  if (!/^\d+$/.test(cursor)) throw new Error("Invalid scan cursor.");
  const scan = await redis(config, ["SCAN", cursor, "MATCH", "pinkori:account:discord:*", "COUNT", "100"]);
  const nextCursor = String(scan?.[0] ?? "0");
  const keys = Array.isArray(scan?.[1]) ? scan[1] : [];
  const users = (await Promise.all(keys.map(async key => {
    const id = key.slice("pinkori:account:discord:".length);
    return getAccount(config, id);
  }))).filter(Boolean);
  return { users, cursor: nextCursor, done: nextCursor === "0" };
}

async function userDetails(config, discordId) {
  if (!/^\d{17,20}$/.test(discordId)) throw new Error("Invalid Discord user ID.");
  const account = await getAccount(config, discordId);
  if (!account) return null;

  const [friendIdsRaw, requestIdsRaw, conversationIdsRaw] = await Promise.all([
    redis(config, ["SMEMBERS", `pinkori:friends:${discordId}`]),
    redis(config, ["SMEMBERS", `pinkori:friendrequests:in:${discordId}`]),
    redis(config, ["SMEMBERS", `user:${discordId}:conversations`])
  ]);

  const friendIds = Array.isArray(friendIdsRaw) ? friendIdsRaw.map(String) : [];
  const requestIds = Array.isArray(requestIdsRaw) ? requestIdsRaw.map(String) : [];
  const conversationIds = Array.isArray(conversationIdsRaw) ? conversationIdsRaw.map(String) : [];

  const [friends, requests, conversations] = await Promise.all([
    Promise.all(friendIds.map(id => getAccount(config, id))),
    Promise.all(requestIds.map(async id => {
      const raw = await redis(config, ["GET", `pinkori:friendrequest:${discordId}:${id}`]);
      const request = parseJson(raw);
      const user = await getAccount(config, id);
      return user ? { ...user, requestedAt: request?.createdAt || null } : null;
    })),
    Promise.all(conversationIds.map(async id => {
      const rawMeta = await redis(config, ["GET", `conversation:${id}:meta`]);
      const meta = parseJson(rawMeta);
      if (!meta || !Array.isArray(meta.participants) || !meta.participants.map(String).includes(discordId)) return null;
      const peerId = String(meta.participants.find(value => String(value) !== discordId) || "");
      const [peer, rows] = await Promise.all([
        getAccount(config, peerId),
        redis(config, ["LRANGE", `conversation:${id}:messages`, "0", "499"])
      ]);
      const messages = (Array.isArray(rows) ? rows : []).map(parseJson).filter(Boolean)
        .map(message => ({
          id: message.id || null,
          senderId: String(message.senderId || ""),
          recipientId: String(message.recipientId || ""),
          text: message.deletedForEveryone ? "" : String(message.text || ""),
          createdAt: message.createdAt || null,
          editedAt: message.editedAt || null,
          deletedForEveryone: Boolean(message.deletedForEveryone)
        })).reverse();
      return { id, peer, peerId, createdAt: meta.createdAt || null, updatedAt: meta.updatedAt || null, messages };
    }))
  ]);

  return {
    account,
    friends: friends.filter(Boolean),
    incomingRequests: requests.filter(Boolean),
    conversations: conversations.filter(Boolean).sort((a,b) => Number(b.updatedAt || 0) - Number(a.updatedAt || 0))
  };
}


async function scanKeys(config, pattern) {
  let cursor = "0";
  const found = [];
  do {
    const page = await redis(config, ["SCAN", cursor, "MATCH", pattern, "COUNT", "200"]);
    cursor = String(page?.[0] ?? "0");
    if (Array.isArray(page?.[1])) found.push(...page[1].map(String));
  } while (cursor !== "0");
  return [...new Set(found)];
}

async function deleteUserData(config, discordId) {
  if (!/^\d{17,20}$/.test(discordId)) throw new Error("Invalid Discord user ID.");
  const account = await getAccount(config, discordId);
  if (!account) return null;

  const indexedConversationIds = (await redis(config, ["SMEMBERS", `user:${discordId}:conversations`])) || [];
  const conversationMetaKeys = await scanKeys(config, "conversation:*:meta");
  const conversationIds = [...new Set([
    ...indexedConversationIds.map(String),
    ...conversationMetaKeys.map(key => key.slice("conversation:".length, -":meta".length))
  ])];
  const incomingIds = (await redis(config, ["SMEMBERS", `pinkori:friendrequests:in:${discordId}`])) || [];
  let deletedConversations = 0;
  let deletedMessages = 0;
  let removedFriendLinks = 0;
  let revokedSessions = 0;

  // Mark the account deleted and revoke access before touching its related data.
  const deletedAt = new Date().toISOString();
  const deletedUsername = String(account.username || account.discordUsername || "").trim().toLowerCase();
  await redis(config, [
    "SET",
    `pinkori:account:deleted:${discordId}`,
    JSON.stringify({ discordId, username: deletedUsername || null, deletedAt, accountId: account.id || null })
  ]);
  if (/^[a-z]{1,24}$/.test(deletedUsername)) {
    await redis(config, ["SET", `pinkori:account:deleted-username:${deletedUsername}`, JSON.stringify({ discordId, username: deletedUsername, deletedAt })]);
  }
  await redis(config, ["DEL", `pinkori:account:discord:${discordId}`]);

  for (const pattern of ["pinkori:session:*", "pinkori:api-session:*", "pinkori:handoff:*", "pinkori:handoff-result:*", "pinkori:quick-sign-in:handoff:*"]) {
    const keys = await scanKeys(config, pattern);
    for (const key of keys) {
      const value = parseJson(await redis(config, ["GET", key]));
      const ownerId = String(value?.discordId || value?.account?.discordId || "");
      if (ownerId === discordId) {
        await redis(config, ["DEL", key]);
        revokedSessions++;
      }
    }
  }

  for (const conversationId of conversationIds.map(String)) {
    const meta = parseJson(await redis(config, ["GET", `conversation:${conversationId}:meta`]));
    const participants = Array.isArray(meta?.participants) ? meta.participants.map(String) : [];
    if (!participants.includes(discordId)) continue;
    const rows = await redis(config, ["LLEN", `conversation:${conversationId}:messages`]);
    deletedMessages += Number(rows || 0);
    for (const participantId of participants) {
      if (participantId !== discordId) {
        await redis(config, ["SREM", `user:${participantId}:conversations`, conversationId]);
      }
    }
    await redis(config, ["DEL", `conversation:${conversationId}:meta`, `conversation:${conversationId}:messages`]);
    deletedConversations++;
  }

  const friendSets = await scanKeys(config, "pinkori:friends:*");
  for (const key of friendSets) {
    if (key === `pinkori:friends:${discordId}`) continue;
    const removed = await redis(config, ["SREM", key, discordId]);
    removedFriendLinks += Number(removed || 0);
  }
  for (const senderId of incomingIds.map(String)) {
    await redis(config, ["DEL", `pinkori:friendrequest:${discordId}:${senderId}`]);
  }
  const outgoingRequestKeys = await scanKeys(config, `pinkori:friendrequest:*:${discordId}`);
  const incomingRequestKeys = await scanKeys(config, `pinkori:friendrequest:${discordId}:*`);
  for (const key of [...new Set([...outgoingRequestKeys, ...incomingRequestKeys])]) {
    const parts = key.split(":");
    const recipientId = parts[2];
    const senderId = parts[3];
    if (recipientId && senderId) {
      await redis(config, ["SREM", `pinkori:friendrequests:in:${recipientId}`, senderId]);
    }
    await redis(config, ["DEL", key]);
  }

  // Remove stale references even if a friend's local list was incomplete.
  const requestSets = await scanKeys(config, "pinkori:friendrequests:in:*");
  for (const key of requestSets) {
    if (key === `pinkori:friendrequests:in:${discordId}`) continue;
    await redis(config, ["SREM", key, discordId]);
  }

  await redis(config, [
    "DEL",
    `pinkori:profile:${discordId}`,
    `pinkori:friends:${discordId}`,
    `pinkori:friendrequests:in:${discordId}`,
    `user:${discordId}:conversations`,
    `pinkori:moderation:ban:${discordId}`,
    `pinkori:quick-sign-in:account:${discordId}`
  ]);

  return { deleted: true, deletedConversations, deletedMessages, removedFriendLinks, revokedSessions };
}


async function deleteFriendLink(config, discordId, friendId) {
  if (!/^\d{17,20}$/.test(discordId) || !/^\d{17,20}$/.test(friendId) || discordId === friendId) {
    throw new Error("Invalid account IDs.");
  }
  const [a,b] = await Promise.all([
    redis(config, ["SREM", `pinkori:friends:${discordId}`, friendId]),
    redis(config, ["SREM", `pinkori:friends:${friendId}`, discordId])
  ]);
  const requestKeys = [
    `pinkori:friendrequest:${discordId}:${friendId}`,
    `pinkori:friendrequest:${friendId}:${discordId}`
  ];
  await redis(config, ["DEL", ...requestKeys]);
  await Promise.all([
    redis(config, ["SREM", `pinkori:friendrequests:in:${discordId}`, friendId]),
    redis(config, ["SREM", `pinkori:friendrequests:in:${friendId}`, discordId])
  ]);
  return { deleted: Number(a || 0) + Number(b || 0) > 0, removedLinks: Number(a || 0) + Number(b || 0) };
}

async function deleteMessage(config, discordId, conversationId, messageId) {
  if (!/^\d{17,20}$/.test(discordId) || !conversationId || !messageId) throw new Error("Invalid message reference.");
  const meta = parseJson(await redis(config, ["GET", `conversation:${conversationId}:meta`]));
  if (!Array.isArray(meta?.participants) || !meta.participants.map(String).includes(discordId)) {
    throw new Error("Conversation not found for this account.");
  }
  const key = `conversation:${conversationId}:messages`;
  const rows = await redis(config, ["LRANGE", key, "0", "-1"]);
  const match = (Array.isArray(rows) ? rows : []).find(raw => {
    const item = parseJson(raw);
    return item && String(item.id || "") === String(messageId);
  });
  if (!match) return { deleted: false, error: "Message not found." };
  const removed = await redis(config, ["LREM", key, "1", match]);
  return { deleted: Number(removed || 0) > 0 };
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
    if (["banStatus", "giveBan", "removeBan"].includes(body.action)) {
      const discordId = String(body.discordId || "");
      if (!/^\d{17,20}$/.test(discordId)) return send(res, 400, { error: "Invalid Discord user ID." });
      const key = `pinkori:moderation:ban:${discordId}`;
      if (body.action === "banStatus") {
        const ban = parseJson(await redis(config, ["GET", key]));
        if (ban && ban.expiresAt && Date.parse(ban.expiresAt) <= Date.now()) {
          await redis(config, ["DEL", key]);
          return send(res, 200, { banned: false, ban: null });
        }
        return send(res, 200, { banned: Boolean(ban), ban });
      }
      if (body.action === "removeBan") {
        await redis(config, ["DEL", key]);
        return send(res, 200, { banned: false });
      }
      const account = await getAccount(config, discordId);
      if (!account) return send(res, 404, { error: "Discord-linked account not found." });
      const reason = String(body.reason || "").trim().slice(0, 1000);
      if (!reason) return send(res, 400, { error: "A ban reason is required." });
      const duration = String(body.duration || "permanent");
      const durationMs = duration === "15s" ? 15000 : duration === "1d" ? 86400000 : duration === "3d" ? 259200000 : duration === "7d" ? 604800000 : 0;
      if (!["15s", "1d", "3d", "7d", "permanent"].includes(duration)) return send(res, 400, { error: "Invalid ban duration." });
      const offensiveItem = String(body.offensiveItem || "").trim().slice(0, 500);
      const moderatorNote = String(body.moderatorNote || "").trim().slice(0, 1000);
      const supportUrl = String(body.supportUrl || "").trim().slice(0, 500);
      if (supportUrl && supportUrl !== "#support" && !/^https:\/\//i.test(supportUrl)) return send(res, 400, { error: "Support URL must use HTTPS." });
      const createdAt = new Date().toISOString();
      const ban = {
        discordId, username: account.username || account.discordUsername || "Discord user",
        reason, duration, offensiveItem, moderatorNote, supportUrl, createdAt,
        expiresAt: durationMs ? new Date(Date.now() + durationMs).toISOString() : null
      };
      if (durationMs) await redis(config, ["SET", key, JSON.stringify(ban), "PX", durationMs]);
      else await redis(config, ["SET", key, JSON.stringify(ban)]);
      return send(res, 200, { banned: true, ban });
    }

    if (body.action === "deleteFriend") {
      const discordId = String(body.discordId || "");
      const friendId = String(body.friendId || "");
      const result = await deleteFriendLink(config, discordId, friendId);
      return send(res, 200, result);
    }
    if (body.action === "deleteMessage") {
      const discordId = String(body.discordId || "");
      const conversationId = String(body.conversationId || "");
      const messageId = String(body.messageId || "");
      const result = await deleteMessage(config, discordId, conversationId, messageId);
      if (result.error) return send(res, 404, { error: result.error });
      return send(res, 200, result);
    }
    if (body.action === "deleteUser") {
      const discordId = String(body.discordId || "");
      const confirmation = String(body.confirmation || "");
      if (confirmation !== discordId) return send(res, 400, { error: "Type the exact Discord ID to confirm account deletion." });
      const result = await deleteUserData(config, discordId);
      if (!result) return send(res, 404, { error: "User not found or already deleted." });
      return send(res, 200, result);
    }
    if (body.action === "refreshProfile") {
      const discordId = String(body.discordId || "");
      if (!/^\\d{15,22}$/.test(discordId)) return send(res, 400, { error: "Invalid Discord user ID." });
      const accountKey = `pinkori:account:discord:${discordId}`;
      const account = parseJson(await redis(config, ["GET", accountKey]));
      if (!account) return send(res, 404, { error: "PINKORI account not found." });
      const savedRaw = await redis(config, ["GET", `pinkori:discord:refresh:${discordId}`]);
      if (!savedRaw) return send(res, 409, { error: "This account has no saved Discord refresh token. The user must sign in with Discord again." });
      const saved = parseJson(savedRaw);
      const clientId = process.env.DISCORD_CLIENT_ID;
      const clientSecret = process.env.DISCORD_CLIENT_SECRET;
      const redirectUri = process.env.DISCORD_REDIRECT_URI || "https://pinkori-id.vercel.app/api/discord/callback";
      if (!clientId || !clientSecret) return send(res, 503, { error: "Discord OAuth credentials are not configured in Admin Panel." });
      const tokenResponse = await fetch("https://discord.com/api/oauth2/token", {
        method: "POST",
        headers: { "Content-Type": "application/x-www-form-urlencoded" },
        body: new URLSearchParams({ client_id: clientId, client_secret: clientSecret, grant_type: "refresh_token", refresh_token: saved.refreshToken, redirect_uri: redirectUri })
      });
      const tokenData = await tokenResponse.json();
      if (!tokenResponse.ok || !tokenData.access_token) return send(res, 502, { error: "Discord authorization expired. User must sign in again." });
      const profileResponse = await fetch("https://discord.com/api/users/@me", { headers: { Authorization: `Bearer ${tokenData.access_token}` } });
      const profile = await profileResponse.json();
      if (!profileResponse.ok || String(profile.id) !== discordId) return send(res, 502, { error: "Discord profile could not be refreshed." });
      const now = new Date().toISOString();
      account.username = profile.global_name || profile.username;
      account.discordUsername = profile.username;
      account.avatar = profile.avatar || null;
      account.country = account.country || "Unavailable";
      account.updatedAt = now;
      await redis(config, ["SET", accountKey, JSON.stringify(account)]);
      if (tokenData.refresh_token) await redis(config, ["SET", `pinkori:discord:refresh:${discordId}`, JSON.stringify({ refreshToken: tokenData.refresh_token, updatedAt: now }), "EX", 60 * 60 * 24 * 365]);
      return send(res, 200, { account: { ...account, country: account.country }, refreshedAt: now });
    }
    if (body.action === "deletedAccounts") {
      const tombstoneKeys = await scanKeys(config, "pinkori:account:deleted:*");
      const usernameKeys = await scanKeys(config, "pinkori:account:deleted-username:*");
      const deleted = new Map();
      for (const key of tombstoneKeys) {
        const record = parseJson(await redis(config, ["GET", key]));
        if (!record) continue;
        const discordId = String(record.discordId || key.slice("pinkori:account:deleted:".length));
        deleted.set(discordId, {
          discordId,
          username: record.username || null,
          accountId: record.accountId || null,
          deletedAt: record.deletedAt || null
        });
      }
      for (const key of usernameKeys) {
        const record = parseJson(await redis(config, ["GET", key]));
        if (!record) continue;
        const discordId = String(record.discordId || "");
        if (!discordId) continue;
        const existing = deleted.get(discordId) || { discordId, accountId: null, deletedAt: null };
        existing.username = existing.username || record.username || key.slice("pinkori:account:deleted-username:".length);
        existing.deletedAt = existing.deletedAt || record.deletedAt || null;
        deleted.set(discordId, existing);
      }
      const accounts = [...deleted.values()].sort((x,y) => Date.parse(y.deletedAt || 0) - Date.parse(x.deletedAt || 0));
      return send(res, 200, { accounts, count: accounts.length });
    }

    if (body.action === "users") {
      const result = await listUsers(config, String(body.cursor ?? "0"));
      return send(res, 200, result);
    }
    if (body.action === "user") {
      const result = await userDetails(config, String(body.discordId || ""));
      if (!result) return send(res, 404, { error: "User not found." });
      return send(res, 200, result);
    }
    return send(res, 400, { error: "Unknown action." });
  } catch (error) {
    console.error("[admin users]", error);
    return send(res, 500, { error: "Could not load user data. Check server logs and Redis configuration." });
  }
};
