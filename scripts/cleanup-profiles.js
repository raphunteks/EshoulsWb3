"use strict";

/**
 * Cleanup khusus exhub:discord:userprofile:<discordId>
 * Pakai REST Upstash langsung (KV_REST_API_URL + KV_REST_API_TOKEN)
 */

const { Redis } = require("@upstash/redis");

const PROFILE_PREFIX   = "exhub:discord:userprofile:";
const USER_INDEX_KEY   = "exhub:discord:userindex";
const DEFAULT_SCAN_CNT = 200;

function createRedisClient() {
  const url   = process.env.KV_REST_API_URL  || process.env.UPSTASH_REDIS_REST_URL;
  const token = process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN;

  if (!url || !token) {
    console.warn(
      "[cleanup-profiles] KV_REST_API_URL / KV_REST_API_TOKEN belum di-set. " +
      "Scan dan delete tidak bisa jalan."
    );
    return null;
  }

  return new Redis({ url, token });
}

let redisClient = createRedisClient();

function getRedisClient() {
  return redisClient;
}

/**
 * Scan semua profile:
 * - key      : nama key di Upstash
 * - discordId: id user
 * - inIndex  : true kalau ada di exhub:discord:userindex
 */
async function scanAllProfiles(opts = {}) {
  const redis  = opts.redis  || redisClient;
  const logger = opts.logger || console;
  const count  = opts.count  || DEFAULT_SCAN_CNT;

  if (!redis) {
    throw new Error("[cleanup-profiles] Redis client tidak tersedia");
  }

  // Load userindex untuk tandai orphan
  let indexArr = [];
  try {
    const raw = await redis.get(USER_INDEX_KEY);
    if (Array.isArray(raw)) {
      indexArr = raw;
    }
  } catch (err) {
    logger.error("[cleanup-profiles] gagal load userindex:", err);
  }

  const indexSet = new Set(indexArr.map((id) => String(id)));

  const matchPattern = PROFILE_PREFIX + "*";
  let cursor = 0;
  const profiles = [];
  let totalKeys = 0;

  logger.log("[cleanup-profiles] Start SCAN pattern:", matchPattern);

  do {
    const [nextCursor, keys] = await redis.scan(cursor, {
      match: matchPattern,
      count
    });

    cursor = Number(nextCursor) || 0;

    if (keys && keys.length) {
      totalKeys += keys.length;

      // Ambil isi tiap key
      const values = await Promise.all(
        keys.map((key) => redis.get(key))
      );

      keys.forEach((key, idx) => {
        const val = values[idx];
        if (!val) return;

        let parsed = val;
        if (typeof val === "string") {
          try {
            parsed = JSON.parse(val);
          } catch (_) {
            parsed = { raw: val };
          }
        }

        const idFromKey = key.split(":").pop();
        const discordId = String(
          parsed.id ||
          parsed.discordId ||
          idFromKey ||
          ""
        ).trim();

        const username    = parsed.username || null;
        const globalName  =
          parsed.global_name ||
          parsed.globalName ||
          null;
        const email       = parsed.email || null;
        const guildCount  =
          typeof parsed.guildCount === "number"
            ? parsed.guildCount
            : null;
        const lastLoginAt = parsed.lastLoginAt || null;
        const lastLoginAtIso =
          lastLoginAt != null
            ? new Date(lastLoginAt).toISOString()
            : null;

        const inIndex =
          discordId && indexSet.size > 0
            ? indexSet.has(discordId)
            : null;

        profiles.push({
          key,
          discordId,
          username,
          globalName,
          email,
          guildCount,
          lastLoginAt,
          lastLoginAtIso,
          inIndex,
          raw: parsed
        });
      });
    }
  } while (cursor !== 0);

  // Urutkan dari lastLoginAt terbaru
  profiles.sort((a, b) => {
    const aTs = a.lastLoginAt || 0;
    const bTs = b.lastLoginAt || 0;
    return bTs - aTs;
  });

  logger.log(
    "[cleanup-profiles] Scan selesai. Keys:",
    totalKeys,
    "Profiles:",
    profiles.length,
    "IndexCount:",
    indexSet.size
  );

  return {
    profiles,
    indexCount: indexSet.size
  };
}

/**
 * Delete profile berdasarkan list key Upstash
 * Sekaligus bersihkan userindex
 */
async function deleteProfilesByKeys(opts = {}) {
  const redis  = opts.redis  || redisClient;
  const logger = opts.logger || console;
  let   keys   = opts.keys   || [];

  if (!redis) {
    throw new Error("[cleanup-profiles] Redis client tidak tersedia");
  }

  if (!Array.isArray(keys)) {
    keys = [keys];
  }

  const validKeys = keys
    .map((k) => String(k || "").trim())
    .filter((k) => k && k.startsWith(PROFILE_PREFIX));

  if (!validKeys.length) {
    return {
      deleted: 0,
      indexUpdated: 0,
      discordIds: []
    };
  }

  // Ambil discordId dari key
  const discordIds = Array.from(
    new Set(
      validKeys
        .map((k) => k.split(":").pop())
        .filter((id) => !!id)
    )
  );

  // Hapus profile keys
  let deletedCount = 0;
  try {
    // Upstash DEL bisa multi key
    await redis.del(...validKeys);
    deletedCount = validKeys.length;
    logger.log(
      "[cleanup-profiles] Deleted profile keys:",
      deletedCount
    );
  } catch (err) {
    logger.error("[cleanup-profiles] error DEL profile keys:", err);
  }

  // Update userindex
  let indexUpdated = 0;
  try {
    const raw = await redis.get(USER_INDEX_KEY);
    if (Array.isArray(raw) && raw.length) {
      const idSet = new Set(discordIds.map((id) => String(id)));
      const filtered = raw
        .map((id) => String(id || "").trim())
        .filter((id) => id && !idSet.has(id));

      indexUpdated = raw.length - filtered.length;

      if (indexUpdated > 0) {
        await redis.set(USER_INDEX_KEY, filtered);
        logger.log(
          "[cleanup-profiles] Updated userindex. Before:",
          raw.length,
          "After:",
          filtered.length
        );
      }
    }
  } catch (err) {
    logger.error("[cleanup-profiles] error update userindex:", err);
  }

  return {
    deleted: deletedCount,
    indexUpdated,
    discordIds
  };
}

module.exports = {
  PROFILE_PREFIX,
  USER_INDEX_KEY,
  getRedisClient,
  scanAllProfiles,
  deleteProfilesByKeys
};