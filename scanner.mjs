// Nuvio Ultimate Cinematic Pro - Independent Cloud Leak & New Digital Release Scanner (GitHub Actions)
// متوافق 100% مع هيكلية EARLY_KV في Cloudflare Worker v8.8.7 (مصادر: Meteor + Torrentio + AnimeSub)

const LOCK_NAMESPACE = "v-lock-kv-v1";
const KV_LOCK_TTL_SECONDS = 7776000; // 90 يوماً
const SCANNER_HEARTBEAT_TTL_SECONDS = 604800; // 7 أيام
const EXCLUDED_INDIAN_LANGS = new Set(["hi", "ta", "ml", "te", "kn", "mr", "bn", "pa", "gu", "or", "as"]);
const EXCLUDED_INDIAN_LANGS_PARAM = "hi|ta|ml|te|kn|mr|bn|pa|gu|or|as";

const {
  TMDB_API_KEY,
  TORBOX_API_KEY,
  ANIMESUB_KEY,
  CF_ACCOUNT_ID,
  CF_KV_NAMESPACE_ID,
  CF_API_TOKEN
} = process.env;

if (!TMDB_API_KEY || !CF_ACCOUNT_ID || !CF_KV_NAMESPACE_ID || !CF_API_TOKEN) {
  console.error("❌ Missing required secrets (TMDB_API_KEY or Cloudflare KV credentials).");
  process.exit(1);
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function toBase64Url(str) {
  return Buffer.from(str, "utf8")
    .toString("base64")
    .replace(/\+/g, "-")
    .replace(/\//g, "_")
    .replace(/=+$/g, "");
}

function buildEarlySources() {
  const sources = [];
  if (TORBOX_API_KEY) {
    const meteorConfig = {
      services: [{ name: "torbox", apiKey: TORBOX_API_KEY.trim() }],
      cachedOnly: true,
      skipReleaseFilter: true,
      removeTrash: false,
      removeSamples: false,
      allowAdult: false,
      exclude3D: false,
      enableSeaDex: false,
      showYourMedia: false,
      yourMediaLegacyMode: false,
      minSeeders: 0,
      maxResults: 0,
      maxPerResolution: 0,
      resolutions: [],
      preferredLangs: ["ar"],
      languages: [],
      excludedLangs: [],
      resultFormat: ["title", "quality", "size", "audio", "sublang", "audiolang"],
      languageFormat: "flags",
      sortOrder: ["yourmedia", "language", "resolution", "quality", "score", "size", "cached", "seadex", "seeders", "pack", "hdr", "codec"],
      allowP2P: false,
      excludedSources: []
    };
    const encodedMeteor = toBase64Url(JSON.stringify(meteorConfig));
    sources.push({
      name: "Meteor",
      base: `https://meteorfortheweebs.midnightignite.me/${encodedMeteor}`
    });
    sources.push({
      name: "Torrentio",
      base: `https://torrentio.strem.fun/sort=qualitysize|language=arabic|qualityfilter=cam|debridoptions=nodownloadlinks,nocatalog|torbox=${encodeURIComponent(TORBOX_API_KEY.trim())}`
    });
  }
  if (ANIMESUB_KEY) {
    sources.push({
      name: "AnimeSub",
      base: `https://animesub.duckdns.org/${encodeURIComponent(ANIMESUB_KEY.trim())}`
    });
  }
  return sources;
}

const EARLY_SOURCES = buildEarlySources();

const sourceStats = Object.fromEntries(
  EARLY_SOURCES.map((s) => [s.name, { ok: 0, errors: 0, rateLimited: 0 }])
);

// --- التفاعل المباشر مع Cloudflare KV API مع التمييز بين 404 وأخطاء الشبكة ---
const KV_BASE_URL = `https://api.cloudflare.com/client/v4/accounts/${CF_ACCOUNT_ID}/storage/kv/namespaces/${CF_KV_NAMESPACE_ID}/values`;
let kvWritesCount = 0;

async function kvGetState(key) {
  for (let attempt = 0; attempt < 2; attempt++) {
    try {
      const res = await fetch(`${KV_BASE_URL}/${encodeURIComponent(key)}`, {
        headers: { Authorization: `Bearer ${CF_API_TOKEN}` },
        signal: AbortSignal.timeout(6000)
      });
      if (res.status === 404) return { status: "missing", data: null };
      if (!res.ok) {
        if (attempt === 0) {
          await sleep(800);
          continue;
        }
        return { status: "error", data: null };
      }
      const text = await res.text();
      try {
        return { status: "ok", data: JSON.parse(text) };
      } catch {
        return { status: "ok", data: text };
      }
    } catch {
      if (attempt === 0) {
        await sleep(800);
        continue;
      }
      return { status: "error", data: null };
    }
  }
  return { status: "error", data: null };
}

async function kvPutJson(key, valueObj, ttlSeconds = KV_LOCK_TTL_SECONDS) {
  try {
    const res = await fetch(`${KV_BASE_URL}/${encodeURIComponent(key)}?expiration_ttl=${ttlSeconds}`, {
      method: "PUT",
      headers: {
        Authorization: `Bearer ${CF_API_TOKEN}`,
        "Content-Type": "application/json"
      },
      body: JSON.stringify(valueObj),
      signal: AbortSignal.timeout(6000)
    });
    if (res.ok) {
      kvWritesCount++;
      return true;
    }
    return false;
  } catch {
    return false;
  }
}

async function fetchTmdb(url) {
  for (let attempt = 0; attempt < 2; attempt++) {
    try {
      const res = await fetch(url, { signal: AbortSignal.timeout(6500) });
      if (res.status === 429 && attempt === 0) {
        await sleep(1200);
        continue;
      }
      if (!res.ok) return null;
      return await res.json();
    } catch {
      if (attempt === 0) {
        await sleep(800);
        continue;
      }
      return null;
    }
  }
  return null;
}

function getAllCandidateTitles(details, isMovie) {
  const titles = new Set();
  if (isMovie) {
    if (details.title) titles.add(details.title);
    if (details.original_title) titles.add(details.original_title);
    for (const alt of details.alternative_titles?.titles || []) {
      if (alt.title) titles.add(alt.title);
    }
  } else {
    if (details.name) titles.add(details.name);
    if (details.original_name) titles.add(details.original_name);
    for (const alt of details.alternative_titles?.results || []) {
      if (alt.title) titles.add(alt.title);
    }
  }
  return [...titles].filter((t) => t && t.trim().length >= 2);
}

function extractFullStreamText(stream) {
  if (!stream) return "";
  let decodedUrl = "";
  if (stream.url) {
    try {
      decodedUrl = decodeURIComponent(stream.url);
    } catch {
      decodedUrl = stream.url;
    }
  }
  const filename = stream.behaviorHints?.filename || "";
  return `${stream.name || ""} ${stream.title || ""} ${stream.description || ""} ${filename} ${decodedUrl}`;
}

function extractStreamSizeBytes(stream, text) {
  if (stream?.behaviorHints?.videoSize && Number(stream.behaviorHints.videoSize) > 0) {
    return Number(stream.behaviorHints.videoSize);
  }
  const sizeMatch = text.match(/([\d.]+)\s*(GB|GiB|MB|MiB)/i);
  if (sizeMatch) {
    const val = parseFloat(sizeMatch[1]);
    const unit = sizeMatch[2].toUpperCase();
    return unit.startsWith("G") ? val * 1024 * 1024 * 1024 : val * 1024 * 1024;
  }
  return 0;
}

function normalizeStreamText(str) {
  if (!str) return "";
  return str
    .toLowerCase()
    .replace(/[^a-z0-9\u0600-\u06FF\u0400-\u04FF\u3040-\u30FF\u4E00-\u9FAF\uAC00-\uD7AF]+/g, " ")
    .trim();
}

function normalizeTitleCore(str) {
  if (!str) return "";
  const base = str
    .toLowerCase()
    .replace(/[^a-z0-9\u0600-\u06FF\u0400-\u04FF\u3040-\u30FF\u4E00-\u9FAF\uAC00-\uD7AF]+/g, " ")
    .trim();
  if (!base) return "";
  const withoutThe = base.replace(/^the\s+(.+)$/i, "$1").trim();
  return withoutThe || base;
}

const COUNTRY_SUFFIX_SET = new Set(["us", "uk", "au", "ca", "kr", "jp"]);

function matchesSeriesPrefixWithMeta(rawPrefix, candidateTitles = [], seriesMeta = {}) {
  const cleanedPrefix = rawPrefix
    .replace(/^\[[^\]]+\]\s*/g, "")
    .replace(/[^a-z0-9\u0600-\u06FF\u0400-\u04FF\u3040-\u30FF\u4E00-\u9FAF\uAC00-\uD7AF]+/gi, " ")
    .trim();

  if (!cleanedPrefix || cleanedPrefix.length < 2) return false;

  const firstAirYear = seriesMeta.firstAirYear ? Number(seriesMeta.firstAirYear) : null;
  const lastAirYear = seriesMeta.lastAirYear ? Number(seriesMeta.lastAirYear) : firstAirYear;
  const originCountries = new Set((seriesMeta.originCountries || []).map((c) => String(c).toLowerCase()));
  if (originCountries.has("gb")) originCountries.add("uk");

  let prefixTokens = cleanedPrefix.toLowerCase().split(/\s+/).filter(Boolean);
  let extractedYear = null;
  let extractedCountry = null;

  if (prefixTokens.length >= 2 && /^(?:19|20)\d{2}$/.test(prefixTokens[prefixTokens.length - 1])) {
    extractedYear = Number(prefixTokens[prefixTokens.length - 1]);
  }

  const checkCountryIdx = extractedYear !== null ? prefixTokens.length - 2 : prefixTokens.length - 1;
  if (checkCountryIdx >= 1 && COUNTRY_SUFFIX_SET.has(prefixTokens[checkCountryIdx])) {
    extractedCountry = prefixTokens[checkCountryIdx];
  }

  const prefixVariants = new Set();
  const fullNormPrefix = normalizeTitleCore(prefixTokens.join(" "));
  if (fullNormPrefix) prefixVariants.add(fullNormPrefix);

  let strippedTokens = [...prefixTokens];
  let stripAllowed = true;

  if (extractedYear !== null) {
    const minValidYear = firstAirYear ? firstAirYear - 1 : null;
    const maxValidYear = lastAirYear ? lastAirYear + 1 : null;
    if (minValidYear !== null && maxValidYear !== null && extractedYear >= minValidYear && extractedYear <= maxValidYear) {
      strippedTokens.pop();
    } else {
      stripAllowed = false;
    }
  }

  if (stripAllowed && extractedCountry !== null && strippedTokens.length >= 2) {
    if (originCountries.has(extractedCountry)) {
      strippedTokens.pop();
    } else {
      stripAllowed = false;
    }
  }

  if (stripAllowed && strippedTokens.length > 0) {
    const strippedNorm = normalizeTitleCore(strippedTokens.join(" "));
    if (strippedNorm) prefixVariants.add(strippedNorm);
  }

  return candidateTitles.some((title) => {
    const normTitle = normalizeTitleCore(title);
    if (!normTitle) return false;

    for (const pVar of prefixVariants) {
      if (pVar === normTitle || pVar.endsWith(` ${normTitle}`)) return true;
      if (title.includes(":")) {
        const subPart = normalizeTitleCore(title.split(":").slice(1).join(" "));
        if (subPart.length >= 4 && (pVar === subPart || pVar.endsWith(` ${subPart}`))) {
          return true;
        }
      }
    }
    return false;
  });
}

function matchesTitleInStream(text, candidateTitles = [], isSeries = false, seriesMeta = {}) {
  const validTitles = candidateTitles.filter((t) => t && t.trim().length >= 2);
  if (validTitles.length === 0) return false;

  if (isSeries) {
    const lines = text.split(/\r?\n/).map((l) => l.trim()).filter(Boolean);
    const segmentsToTest = lines.length > 0 ? lines : [text];

    return segmentsToTest.some((seg) => {
      const epSplit = seg.split(/(?<![a-z0-9])(?:s0?\d{1,2}[\s._-]*e0?\d{1,3}(?:[\s._-]*-?[\s._-]*e0?\d{1,3})*|season\s*\d{1,2}|\d{1,2}x\d{1,3}|ep?\.?\s*0?\d{1,3})(?![a-z0-9])/i);
      const rawPrefix = epSplit[0] || seg;
      return matchesSeriesPrefixWithMeta(rawPrefix, validTitles, seriesMeta);
    });
  }

  const normalizedStream = ` ${normalizeStreamText(text)} `;
  return validTitles.some((title) => {
    const normTitle = normalizeTitleCore(title);
    if (!normTitle) return false;
    if (normalizedStream.includes(` ${normTitle} `)) return true;

    const allWords = normTitle.split(" ").filter(Boolean);
    const significantWords = allWords.filter(
      (w) => w.length >= 3 && !["the", "and", "for", "with", "from", "part", "season"].includes(w)
    );
    if (allWords.length >= 2 && significantWords.length >= 2) {
      return significantWords.every((w) => normalizedStream.includes(` ${w} `));
    }
    return false;
  });
}

function matchesMovieYearStrict(text, releaseYear, requireYear = false) {
  if (!releaseYear || !text) return !requireYear;
  const targetYear = Number(releaseYear);
  if (!targetYear) return !requireYear;

  const yearsFound = text.match(/(?<![0-9])(?:19[5-9]\d|20[0-3]\d)(?![0-9])/g);
  if (!yearsFound || yearsFound.length === 0) return !requireYear;

  return yearsFound.some((rawMatch) => {
    const numY = Number(rawMatch);
    return numY === targetYear || numY === targetYear - 1;
  });
}

function matchesMovieDigitalRelease(text, releaseYear, sizeBytes, movieTitles = [], isUnreleased = false) {
  if (!text) return false;
  if (sizeBytes > 0 && sizeBytes < 900 * 1024 * 1024) return false;

  const camNoise = /(?<![a-z0-9])(?:cam|hdcam|camrip|cam[\s._-]*rip|hqcam|newcam|clean[\s._-]*cam|hdts|tsrip|telesync|tele[\s._-]*sync|telecine|scr|screener|dvdscr|workprint|line[\s._-]*audio|clean[\s._-]*audio|mic[\s._-]*dubbed|soundtrack|ost|album|flac|mp3|trailer|teaser|sample|preview)(?![a-z0-9])|(?<![a-z0-9])ts[\s._-]+(?:1080p|720p|480p|x264|x265|hevc|aac|ac3|rip)(?![a-z0-9])|трейлер/i;
  if (camNoise.test(text)) return false;

  if (!matchesTitleInStream(text, movieTitles, false)) return false;
  if (!matchesMovieYearStrict(text, releaseYear, isUnreleased || Number(releaseYear) >= 2024)) return false;

  const directDigital = [
    /(?<![a-z0-9])web[\s._-]*dl(?![a-z0-9])/i,
    /(?<![a-z0-9])webdl(?![a-z0-9])/i,
    /(?<![a-z0-9])web[\s._-]*rip(?![a-z0-9])/i,
    /(?<![a-z0-9])webrip(?![a-z0-9])/i,
    /(?<![a-z0-9])(?:hd|vod)[\s._-]*rip(?![a-z0-9])/i,
    /(?<![a-z0-9])(?:uhd[\s._-]*)?blu[\s._-]*ray(?![a-z0-9])/i,
    /(?<![a-z0-9])(?:bd|br)[\s._-]*rip(?![a-z0-9])/i,
    /(?<![a-z0-9])(?:bd[\s._-]*)?remux(?![a-z0-9])/i
  ];
  if (directDigital.some((rx) => rx.test(text))) return true;

  const hasTechQuality = /(?<![a-z0-9])(?:2160p|1080p|720p|4k|uhd|x264|x265|h264|h265|hevc|av1|hdr|dv|dolby[\s._-]*vision|ddp|eac3|truehd|dts)(?![a-z0-9])/i.test(text);
  if (hasTechQuality) {
    return /(?<![a-z0-9])(?:amzn|netflix|dsnp|disney\+|atvp|hmax|hulu|pcok|peacock|pmtp|paramount\+|itunes|vudu)(?![a-z0-9])/i.test(text);
  }
  return false;
}

function isFullSeasonPackText(title, season, totalSeasonEps = null) {
  if (!title) return false;
  if (totalSeasonEps !== null && Number(totalSeasonEps) < 2) return false;
  const s = Number(season);
  const sFlex = s < 10 ? `(?:0?${s})` : `${s}`;
  const endRangePattern = totalSeasonEps && Number(totalSeasonEps) >= 2
    ? (Number(totalSeasonEps) < 10 ? `0?${Number(totalSeasonEps)}` : `${Number(totalSeasonEps)}`)
    : `(?:0?[6-9]|1[0-9]|2[0-9]|30)`;

  return [
    new RegExp(`(?<![a-z0-9])(?:s${sFlex}|season\\s*${sFlex})[\\s._-]*(?:complete|full|pack|all[\\s._-]*episodes)(?![0-9])`, "i"),
    new RegExp(`(?<![a-z0-9])(?:s${sFlex}|season\\s*${sFlex})[\\s._-]*e?0?1[\\s._~-]+e?${endRangePattern}(?![0-9])`, "i"),
    new RegExp(`(?<![a-z0-9])complete[\\s._-]*season[\\s._-]*${sFlex}(?![0-9])`, "i")
  ].some((rx) => rx.test(title));
}

function matchesEpisodePattern(title, season, episode, absoluteEpisode = null, seriesTitles = [], sizeBytes = 0, isAnime = false, seriesMeta = {}) {
  if (!title) return false;
  if (/(?<![a-z0-9])(?:sample|trailer|teaser|preview|soundtrack|ost|album|flac|mp3|360p|240p|0?1[\s._~-]+(?:170|100|50))(?![a-z0-9])|\.avi(?![a-z0-9])|трейлер/i.test(title)) {
    return false;
  }
  const hasVideo = /(?<![a-z0-9])(?:2160p|1080p|720p|480p|4k|web[\s._-]*dl|webdl|web[\s._-]*rip|webrip|blu[\s._-]*ray|hdtv|x264|x265|h264|h265|hevc|avc|10bit|aac|ddp|eac3)(?![a-z0-9])|\.(?:mkv|mp4)(?![a-z0-9])/i;
  if (!hasVideo.test(title) && sizeBytes < 120 * 1024 * 1024) return false;
  if (!matchesTitleInStream(title, seriesTitles, true, seriesMeta)) return false;

  const s = Number(season);
  const e = Number(episode);
  const sFlex = s < 10 ? `(?:0?${s})` : `${s}`;
  const eFlex = e < 10 ? `(?:0?${e})` : `${e}`;
  const prevEpFlex = e > 1 ? (e - 1 < 10 ? `(?:0?${e - 1})` : `${e - 1}`) : null;

  const patterns = [
    new RegExp(`(?<![a-z0-9])(?:s${sFlex}[\\s._-]*e${eFlex}|${sFlex}x${eFlex})(?![0-9]|p|bit)`, "i"),
    new RegExp(`(?<![a-z0-9])s${sFlex}(?:\\s*-\\s*|[-._\\s]+)e?${eFlex}(?![0-9]|p|bit|x)`, "i"),
    new RegExp(`(?<![a-z0-9])(?:season|part|cour)\\s*${sFlex}(?:\\s*-\\s*|[-._\\s]+)(?:ep?\\s*|episode\\s*)${eFlex}(?![0-9]|p|bit)`, "i"),
    new RegExp(`(?<![a-z0-9])s${sFlex}[\\s._-]*e${eFlex}[\\s._-]*e?0?${e + 1}(?![0-9])`, "i"),
    new RegExp(`(?<![a-z0-9])(?:s${sFlex}|season\\s*${sFlex})[\\s._-]*(?:complete|full|pack|all[\\s._-]*episodes|e0?1[\\s._~-]+e?${eFlex})(?![0-9])`, "i")
  ];
  if (prevEpFlex) {
    patterns.push(new RegExp(`(?<![a-z0-9])s${sFlex}[\\s._-]*e${prevEpFlex}[\\s._-]*e?${eFlex}(?![0-9]|p|bit)`, "i"));
  }
  if (isAnime && s === 1) {
    patterns.push(new RegExp(`(?:(?<![a-z0-9])(?:ep|episode)\\s*${eFlex}(?![0-9])|(?<![a-z0-9])e${eFlex}(?![0-9]|p|bit)|#${eFlex}(?![0-9])|第?${eFlex}話)`, "i"));
  }
  if (isAnime && absoluteEpisode && Number(absoluteEpisode) > 0) {
    const abs = Number(absoluteEpisode);
    patterns.push(new RegExp(`(?:(?<![a-z0-9])(?:ep|episode)\\s*${abs}(?![0-9])|(?<![a-z0-9])e${abs}(?![0-9]|p|bit)|#${abs}(?![0-9])|第?${abs}話)`, "i"));
  }
  return patterns.some((rx) => rx.test(title));
}

async function fetchSourceStreamsWithRetry(src, endpoint) {
  const url = `${src.base}${endpoint}`;
  for (let attempt = 0; attempt < 2; attempt++) {
    try {
      const res = await fetch(url, {
        signal: AbortSignal.timeout(12000),
        headers: { "User-Agent": "Mozilla/5.0 (iPad; CPU OS 18_1 like Mac OS X)" }
      });
      if (res.status === 429) {
        if (attempt === 0) {
          await sleep(1000);
          continue;
        }
        sourceStats[src.name].rateLimited++;
        sourceStats[src.name].errors++;
        return null;
      }
      if (!res.ok) {
        if (attempt === 0 && res.status >= 500) {
          await sleep(1000);
          continue;
        }
        sourceStats[src.name].errors++;
        return null;
      }
      const data = await res.json();
      sourceStats[src.name].ok++;
      return Array.isArray(data?.streams) ? data.streams : [];
    } catch {
      if (attempt === 0) {
        await sleep(1000);
        continue;
      }
      sourceStats[src.name].errors++;
      return null;
    }
  }
  return null;
}

async function checkStreams({ imdbId, type, releaseYear, candidateTitles, isUnreleased, season, episode, absoluteEpisode, isAnime, totalSeasonEps, seriesMeta }) {
  if (!imdbId || EARLY_SOURCES.length === 0) return { found: false, isSeasonPack: false, hadSourceError: false };

  const endpoints = type === "series"
    ? [`/stream/series/${imdbId}:${season}:${episode}.json`, ...(isAnime && absoluteEpisode && season > 1 ? [`/stream/series/${imdbId}:1:${absoluteEpisode}.json`] : [])]
    : [`/stream/movie/${imdbId}.json`];

  const minSeriesBytes = 100 * 1024 * 1024;
  const maxBytes = type === "series" ? 120 * 1024 * 1024 * 1024 : 65 * 1024 * 1024 * 1024;

  let hadSourceError = false;
  const tasks = [];

  for (const src of EARLY_SOURCES) {
    for (const ep of endpoints) {
      tasks.push(
        (async () => {
          const streams = await fetchSourceStreamsWithRetry(src, ep);
          if (streams === null) {
            hadSourceError = true;
            throw new Error("Source Error");
          }
          if (streams.length === 0) throw new Error("Empty");

          let matchedAny = false;
          let matchedPack = false;

          for (const stream of streams) {
            const text = extractFullStreamText(stream);
            const sizeBytes = extractStreamSizeBytes(stream, text);
            if (sizeBytes > maxBytes) continue;

            if (type === "series") {
              if (sizeBytes > 0 && sizeBytes < minSeriesBytes) continue;
              if (/(?<![a-z0-9])(?:cam|hdts|tsrip|telesync|hdcam|screener|workprint|telecine|hdrip)(?![a-z0-9])/i.test(text)) continue;
              if (matchesEpisodePattern(text, season, episode, absoluteEpisode, candidateTitles, sizeBytes, isAnime, seriesMeta)) {
                matchedAny = true;
                if (isFullSeasonPackText(text, season, totalSeasonEps)) {
                  matchedPack = true;
                  break;
                }
              }
            } else if (matchesMovieDigitalRelease(text, releaseYear, sizeBytes, candidateTitles, isUnreleased)) {
              matchedAny = true;
              break;
            }
          }

          if (matchedAny) return { found: true, isSeasonPack: matchedPack, hadSourceError };
          throw new Error("No match");
        })()
      );
    }
  }

  try {
    return await Promise.any(tasks);
  } catch {
    return { found: false, isSeasonPack: false, hadSourceError };
  }
}

async function scanMovie(movieId, todayStr, recentDigitalCutoffStr) {
  const rejState = await kvGetState(`${LOCK_NAMESPACE}:rejected:movie:${movieId}`);
  if (rejState.status === "ok") return { scanned: false, reason: "rejected_by_worker" };

  const lockKey = `${LOCK_NAMESPACE}:movie:${movieId}`;
  const lockState = await kvGetState(lockKey);

  if (lockState.status === "error") return { scanned: false, reason: "kv_read_error" };

  const existingLock = lockState.data;
  if (existingLock && existingLock.filterVer === "strict-v3") {
    return { scanned: false, reason: "already_locked" };
  }

  const details = await fetchTmdb(
    `https://api.themoviedb.org/3/movie/${movieId}?api_key=${TMDB_API_KEY}&language=en-US&append_to_response=release_dates,external_ids,alternative_titles`
  );
  if (!details) return { scanned: false };

  const imdbId = details.external_ids?.imdb_id;
  if (!imdbId) return { scanned: false };

  let earliestDigitalDate = "";
  for (const country of details.release_dates?.results || []) {
    for (const rel of country.release_dates || []) {
      const d = rel.release_date ? rel.release_date.split("T")[0] : "";
      if (d && d <= todayStr && (rel.type === 4 || rel.type === 5 || rel.type === 6)) {
        if (!earliestDigitalDate || d < earliestDigitalDate) {
          earliestDigitalDate = d;
        }
      }
    }
  }

  const hasHomeRelease = Boolean(earliestDigitalDate);
  if (hasHomeRelease && earliestDigitalDate < recentDigitalCutoffStr) {
    return { scanned: false, reason: "old_home_release" };
  }

  const isNewDigital = hasHomeRelease && earliestDigitalDate >= recentDigitalCutoffStr;
  const releaseYear = details.release_date ? parseInt(details.release_date.split("-")[0], 10) : 2026;
  const isUnreleased = Boolean(details.release_date && details.release_date > todayStr);
  const candidateTitles = getAllCandidateTitles(details, true);

  const check = await checkStreams({
    imdbId,
    type: "movie",
    releaseYear,
    candidateTitles,
    isUnreleased
  });

  if (check.found) {
    const label = isNewDigital ? "جديد رقمي" : "نسخة مبكرة";
    const payload = {
      label,
      pillColor: isNewDigital ? "10b981" : "f43f5e",
      textColor: isNewDigital ? "10b981" : "f43f5e",
      isDynamicEarly: !isNewDigital,
      isNewDigital,
      detectedAt: new Date().toISOString(),
      filterVer: "strict-v3"
    };
    await kvPutJson(lockKey, payload);
    const title = details.title || details.original_title || `Movie #${movieId}`;
    console.log(`🎯 DETECTED [Movie - ${isNewDigital ? "NEW" : "LEAK"}]: ${title} (${releaseYear})`);
    return { scanned: true, leak: true };
  }

  return { scanned: true, leak: false };
}

async function scanSeries(tvId, todayStr, maxDateStr) {
  const details = await fetchTmdb(
    `https://api.themoviedb.org/3/tv/${tvId}?api_key=${TMDB_API_KEY}&language=en-US&append_to_response=external_ids,alternative_titles`
  );
  if (!details || details.status === "Ended" || details.status === "Canceled") return { scanned: false };

  const imdbId = details.external_ids?.imdb_id;
  const nextEp = details.next_episode_to_air;
  if (!imdbId || !nextEp || !nextEp.air_date || nextEp.air_date <= todayStr || nextEp.air_date > maxDateStr) {
    return { scanned: false };
  }

  const season = Number(nextEp.season_number);
  const startEp = Number(nextEp.episode_number);
  if (season < 1 || startEp < 1) return { scanned: false };

  const rejState = await kvGetState(`${LOCK_NAMESPACE}:rejected:tv:${tvId}:s${season}`);
  if (rejState.status === "ok") return { scanned: false, reason: "rejected_by_worker" };

  const seasonLockKey = `${LOCK_NAMESPACE}:tv:${tvId}:s${season}:range`;
  const lockState = await kvGetState(seasonLockKey);

  if (lockState.status === "error") return { scanned: false, reason: "kv_read_error" };

  const existingLock = lockState.data;
  if (existingLock && existingLock.isFullSeason && existingLock.seriesLockVer === "seq-v6") {
    return { scanned: false, reason: "full_season_locked" };
  }

  const seasonObj = (details.seasons || []).find((s) => Number(s.season_number) === season);
  const totalSeasonEps = seasonObj && seasonObj.episode_count > 0 ? Number(seasonObj.episode_count) : null;
  const isAnime = details.original_language === "ja" && Array.isArray(details.genres) && details.genres.some((g) => g.id === 16);

  const firstAirYear = details.first_air_date ? parseInt(details.first_air_date.split("-")[0], 10) : null;
  const lastAirYear = details.last_air_date ? parseInt(details.last_air_date.split("-")[0], 10) : firstAirYear;
  const seriesMeta = {
    firstAirYear,
    lastAirYear,
    originCountries: Array.isArray(details.origin_country) ? details.origin_country : []
  };

  let priorEps = 0;
  if (isAnime) {
    for (const s of details.seasons || []) {
      if (s.season_number > 0 && s.season_number < season) priorEps += s.episode_count || 0;
    }
  }

  const candidateTitles = getAllCandidateTitles(details, false);
  const firstCheck = await checkStreams({
    imdbId,
    type: "series",
    candidateTitles,
    season,
    episode: startEp,
    absoluteEpisode: isAnime && priorEps > 0 ? priorEps + startEp : null,
    isAnime,
    totalSeasonEps,
    seriesMeta
  });

  if (!firstCheck.found) return { scanned: true, leak: false };

  const oldMaxEp = existingLock?.maxEp ? Number(existingLock.maxEp) : startEp;
  const oldIsFull = Boolean(existingLock?.isFullSeason);

  const origStartEp = startEp; // أول حلقة لم تصدر بعد
  const canBeFullSeason = Boolean(totalSeasonEps && totalSeasonEps >= 2);
  let highestEp = startEp;
  let packFound = firstCheck.isSeasonPack;

  if (!packFound) {
    const cap = totalSeasonEps ? Math.min(totalSeasonEps, startEp + 16) : startEp + 12;
    for (let ep = startEp + 1; ep <= cap; ep++) {
      const nextRes = await checkStreams({
        imdbId,
        type: "series",
        candidateTitles,
        season,
        episode: ep,
        absoluteEpisode: isAnime && priorEps > 0 ? priorEps + ep : null,
        isAnime,
        totalSeasonEps,
        seriesMeta
      });
      if (!nextRes.found) break;
      highestEp = ep;
      if (nextRes.isSeasonPack) {
        packFound = true;
        break;
      }
    }
  }

  const isFullSeason = Boolean(oldIsFull || (canBeFullSeason && (packFound || highestEp >= totalSeasonEps)));
  const finalMaxEp = isFullSeason && totalSeasonEps
    ? Math.max(oldMaxEp, totalSeasonEps)
    : Math.max(oldMaxEp, highestEp);

  let label = `حلقة ${origStartEp} مبكرة`;
  let shouldLock = false;

  if (isFullSeason) {
    label = origStartEp === 1 ? "الموسم كامل مبكراً" : `حلقات ${origStartEp}-${finalMaxEp} مبكرة`;
    shouldLock = true;
  } else if (finalMaxEp > origStartEp) {
    label = `حلقات ${origStartEp}-${finalMaxEp} مبكرة`;
    shouldLock = true;
  }

  const title = details.name || details.original_name || `Series #${tvId}`;

  if (shouldLock) {
    const hasChanged =
      !existingLock ||
      existingLock.seriesLockVer !== "seq-v6" ||
      existingLock.label !== label ||
      Number(existingLock.startEp) !== origStartEp ||
      Number(existingLock.maxEp) !== finalMaxEp ||
      Boolean(existingLock.isFullSeason) !== isFullSeason;

    if (hasChanged) {
      const payload = {
        label,
        pillColor: "f43f5e",
        textColor: "f43f5e",
        isDynamicEarly: true,
        season,
        startEp: origStartEp,
        maxEp: finalMaxEp,
        isFullSeason,
        seriesLockVer: "seq-v6"
      };
      await kvPutJson(seasonLockKey, payload);
      console.log(`🎯 LEAK UPDATED [Series]: ${title} -> ${label} (KV Written)`);
    }
  } else if (!existingLock) {
    console.log(`🎯 LEAK DETECTED [Series - Single Ep]: ${title} -> ${label}`);
  }

  return { scanned: true, leak: true };
}

async function runPool(items, concurrency, workerFn) {
  let idx = 0;
  const results = [];
  const workers = Array.from({ length: Math.min(concurrency, items.length) }, async () => {
    while (idx < items.length) {
      const current = idx++;
      results[current] = await workerFn(items[current]);
    }
  });
  await Promise.all(workers);
  return results;
}

async function main() {
  const t0 = Date.now();
  const now = new Date();
  const startedAt = now.toISOString();
  const today = startedAt.split("T")[0];
  const tomorrow = new Date(now.getTime() + 24 * 60 * 60 * 1000).toISOString().split("T")[0];
  const next90Days = new Date(now.getTime() + 90 * 24 * 60 * 60 * 1000).toISOString().split("T")[0];
  const past60Days = new Date(now.getTime() - 60 * 24 * 60 * 60 * 1000).toISOString().split("T")[0];
  const past14Days = new Date(now.getTime() - 14 * 24 * 60 * 60 * 1000).toISOString().split("T")[0];
  const next21Days = new Date(now.getTime() + 21 * 24 * 60 * 60 * 1000).toISOString().split("T")[0];

  console.log(`🚀 Starting Nuvio Cloud Leak & New Digital Scan at ${startedAt}...`);

  const urls = [
    ...[1, 2, 3, 4].map((p) => ({
      type: "movie",
      url: `https://api.themoviedb.org/3/discover/movie?api_key=${TMDB_API_KEY}&primary_release_date.gte=${tomorrow}&primary_release_date.lte=${next90Days}&without_original_language=${EXCLUDED_INDIAN_LANGS_PARAM}&sort_by=popularity.desc&page=${p}`
    })),
    ...[1, 2, 3].map((p) => ({
      type: "movie",
      url: `https://api.themoviedb.org/3/discover/movie?api_key=${TMDB_API_KEY}&with_release_type=2|3&release_date.gte=${past60Days}&release_date.lte=${today}&without_original_language=${EXCLUDED_INDIAN_LANGS_PARAM}&sort_by=popularity.desc&page=${p}`
    })),
    ...[1, 2, 3].map((p) => ({
      type: "movie",
      url: `https://api.themoviedb.org/3/discover/movie?api_key=${TMDB_API_KEY}&with_release_type=4|5|6&release_date.gte=${past14Days}&release_date.lte=${today}&without_original_language=${EXCLUDED_INDIAN_LANGS_PARAM}&sort_by=popularity.desc&page=${p}`
    })),
    ...[1, 2, 3].map((p) => ({
      type: "series",
      url: `https://api.themoviedb.org/3/discover/tv?api_key=${TMDB_API_KEY}&air_date.gte=${today}&air_date.lte=${next21Days}&without_original_language=${EXCLUDED_INDIAN_LANGS_PARAM}&without_genres=10763,10764,10767&sort_by=popularity.desc&page=${p}`
    }))
  ];

  const lists = await Promise.all(urls.map(async (u) => ({ type: u.type, data: await fetchTmdb(u.url) })));

  const movieIds = new Set();
  const seriesIds = new Set();
  for (const entry of lists) {
    for (const item of entry.data?.results || []) {
      if (!item || !item.id || EXCLUDED_INDIAN_LANGS.has(item.original_language)) continue;
      if (entry.type === "movie") movieIds.add(item.id);
      else seriesIds.add(item.id);
    }
  }

  console.log(`📋 Collected ${movieIds.size} unique movies & ${seriesIds.size} unique series to check.`);

  const movieResults = await runPool([...movieIds], 5, (id) => scanMovie(id, today, past14Days));
  const seriesResults = await runPool([...seriesIds], 5, (id) => scanSeries(id, today, next21Days));

  const all = [...movieResults, ...seriesResults].filter(Boolean);
  const scannedCount = all.filter((r) => r.scanned).length;
  const leaksCount = all.filter((r) => r.leak).length;
  const finishedAt = new Date().toISOString();
  const elapsedSec = Number(((Date.now() - t0) / 1000).toFixed(1));

  const totalOk = Object.values(sourceStats).reduce((acc, s) => acc + s.ok, 0);
  const totalErrors = Object.values(sourceStats).reduce((acc, s) => acc + s.errors, 0);
  const allSourcesFailed = EARLY_SOURCES.length > 0 && totalOk === 0 && totalErrors > 0;

  const heartbeatKey = `${LOCK_NAMESPACE}:scanner:heartbeat`;
  const prevHbState = await kvGetState(heartbeatKey);
  const prevConsecutive = prevHbState.status === "ok" ? Number(prevHbState.data?.consecutiveAllFailed || 0) : 0;
  const consecutiveAllFailed = allSourcesFailed ? prevConsecutive + 1 : 0;

  await kvPutJson(
    heartbeatKey,
    {
      startedAt,
      finishedAt,
      ranAt: finishedAt,
      elapsedSec,
      scannedCount,
      leaksCount,
      kvWritesCount,
      sources: sourceStats,
      allSourcesFailed,
      consecutiveAllFailed
    },
    SCANNER_HEARTBEAT_TTL_SECONDS
  );

  console.log(`📊 Source Stats: ${JSON.stringify(sourceStats)}`);
  console.log(`✅ Scan finished in ${elapsedSec}s | Scanned: ${scannedCount} | Detected: ${leaksCount} | KV Writes: ${kvWritesCount}`);

  if (consecutiveAllFailed >= 2) {
    console.error(`❌ CRITICAL: All stream sources failed for ${consecutiveAllFailed} consecutive runs.`);
    process.exit(1);
  }
}

main();
