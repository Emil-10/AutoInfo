"use strict";

const DEFAULT_TIMEOUT_MS = Math.max(1000, Number(process.env.SPZ_VIN_PROBE_TIMEOUT_MS || 8000) || 8000);
const DEFAULT_USER_AGENT =
  process.env.SPZ_VIN_PROBE_USER_AGENT ||
  process.env.PVZP_USER_AGENT ||
  "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36";
const EGRESS_IP_URL = process.env.SPZ_VIN_PROBE_EGRESS_IP_URL || "https://api.ipify.org?format=json";

const VIN_PATTERN = /\b[A-HJ-NPR-Z0-9]{17}\b/g;
const BLOCK_MARKERS = [
  "cloudflare",
  "cf-ray",
  "captcha",
  "incapsula",
  "imperva",
  "akamai",
  "access denied",
  "request blocked",
  "attention required"
];

function getBuiltinProviders() {
  const pvzpBase = String(
    process.env.PVZP_DIRECT_LOOKUP_URL || "https://online.pvzp.cz/clfe/svc/integration/vehicle"
  ).replace(/\/+$/, "");

  return [
    {
      name: "pvzp-direct",
      label: "PVZP přímé JSON rozhraní (bez browseru)",
      builtin: true,
      buildRequest(plate) {
        return {
          url: `${pvzpBase}/lp=${encodeURIComponent(plate)}/info`,
          method: "GET",
          headers: {
            Accept: "application/json",
            Referer: "https://online.pvzp.cz/clfe/motor/",
            "User-Agent": DEFAULT_USER_AGENT
          }
        };
      }
    }
  ];
}

function parseCustomProviders() {
  const raw = String(process.env.SPZ_VIN_PROBE_PROVIDERS || "").trim();
  if (!raw) {
    return { providers: [], error: null };
  }

  let parsed = null;
  try {
    parsed = JSON.parse(raw);
  } catch (error) {
    return { providers: [], error: `SPZ_VIN_PROBE_PROVIDERS neni validni JSON: ${error.message}` };
  }

  if (!Array.isArray(parsed)) {
    return { providers: [], error: "SPZ_VIN_PROBE_PROVIDERS musi byt JSON pole objektu." };
  }

  const providers = [];
  parsed.forEach((entry, index) => {
    if (!entry || typeof entry !== "object" || !entry.url) {
      return;
    }

    const name = String(entry.name || `custom-${index + 1}`).trim();
    providers.push({
      name,
      label: String(entry.label || name),
      builtin: false,
      buildRequest(plate) {
        const method = String(entry.method || "GET").toUpperCase();
        const request = {
          url: applyPlateTemplate(String(entry.url), plate),
          method,
          headers: {
            Accept: "application/json",
            "User-Agent": DEFAULT_USER_AGENT,
            ...(entry.headers && typeof entry.headers === "object" ? entry.headers : {})
          }
        };

        if (method !== "GET" && method !== "HEAD" && entry.body != null) {
          request.body =
            typeof entry.body === "string"
              ? applyPlateTemplate(entry.body, plate)
              : applyPlateTemplate(JSON.stringify(entry.body), plate);
          if (!hasHeader(request.headers, "content-type")) {
            request.headers["Content-Type"] = "application/json";
          }
        }

        return request;
      }
    });
  });

  return { providers, error: null };
}

function applyPlateTemplate(template, plate) {
  const encoded = encodeURIComponent(plate);
  return template
    .replace(/\{plate\}/gi, encoded)
    .replace(/\{spz\}/gi, encoded)
    .replace(/\{plate_raw\}/gi, plate)
    .replace(/\{spz_raw\}/gi, plate);
}

function hasHeader(headers, wanted) {
  return Object.keys(headers || {}).some((key) => key.toLowerCase() === wanted);
}

function listProbeProviders() {
  const custom = parseCustomProviders();
  return {
    providers: [...getBuiltinProviders(), ...custom.providers],
    configError: custom.error
  };
}

async function probeProvider(provider, plate, timeoutMs) {
  const request = provider.buildRequest(plate);
  const startedAt = Date.now();
  const result = {
    name: provider.name,
    label: provider.label,
    builtin: Boolean(provider.builtin),
    url: request.url,
    method: request.method,
    httpStatus: null,
    latencyMs: null,
    contentType: null,
    verdict: "network-error",
    vin: null,
    vinCandidates: [],
    blockIndicators: [],
    bodySnippet: null,
    error: null
  };

  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), timeoutMs);

  try {
    const response = await fetch(request.url, {
      method: request.method,
      headers: request.headers,
      body: request.body,
      redirect: "follow",
      signal: controller.signal
    });

    result.latencyMs = Date.now() - startedAt;
    result.httpStatus = response.status;
    result.contentType = response.headers.get("content-type") || null;

    const text = await response.text();
    result.bodySnippet = text ? text.slice(0, 400) : null;
    result.blockIndicators = detectBlockIndicators(response.status, text);

    const vinCandidates = extractVinCandidates(text);
    result.vinCandidates = vinCandidates;

    if (vinCandidates.length > 0) {
      result.vin = vinCandidates[0];
      result.verdict = "vin-found";
    } else if (result.blockIndicators.length > 0) {
      result.verdict = "blocked";
    } else if (!response.ok) {
      result.verdict = "http-error";
    } else {
      result.verdict = "no-vin";
    }
  } catch (error) {
    result.latencyMs = Date.now() - startedAt;
    if (error.name === "AbortError") {
      result.verdict = "timeout";
      result.error = `Vyprsel casovy limit ${timeoutMs} ms.`;
    } else {
      result.verdict = "network-error";
      result.error = error?.cause?.code ? `${error.message} (${error.cause.code})` : error.message;
    }
  } finally {
    clearTimeout(timeout);
  }

  return result;
}

function detectBlockIndicators(status, text) {
  const indicators = [];
  if ([401, 403, 406, 429, 503].includes(status)) {
    indicators.push(`http-${status}`);
  }

  const haystack = String(text || "").slice(0, 4000).toLowerCase();
  BLOCK_MARKERS.forEach((marker) => {
    if (haystack.includes(marker)) {
      indicators.push(marker);
    }
  });

  return indicators;
}

function extractVinCandidates(text) {
  const body = String(text || "");
  if (!body) {
    return [];
  }

  const preferred = [];
  const fallback = [];

  const structured = tryParseJson(body);
  if (structured != null) {
    collectVinValues(structured, "", preferred, fallback);
  }

  if (preferred.length === 0 && fallback.length === 0) {
    const matches = body.toUpperCase().match(VIN_PATTERN) || [];
    matches.forEach((candidate) => {
      if (isLikelyVin(candidate)) {
        fallback.push(candidate);
      }
    });
  }

  return [...new Set([...preferred, ...fallback])];
}

function tryParseJson(body) {
  const trimmed = body.trim();
  if (!trimmed.startsWith("{") && !trimmed.startsWith("[")) {
    return null;
  }

  try {
    return JSON.parse(trimmed);
  } catch (error) {
    return null;
  }
}

function collectVinValues(value, keyPath, preferred, fallback, depth = 0) {
  if (depth > 8 || value == null) {
    return;
  }

  if (typeof value === "string") {
    const candidate = value.trim().toUpperCase();
    if (isLikelyVin(candidate)) {
      if (/vin/i.test(keyPath)) {
        preferred.push(candidate);
      } else {
        fallback.push(candidate);
      }
    }
    return;
  }

  if (Array.isArray(value)) {
    value.forEach((item) => collectVinValues(item, keyPath, preferred, fallback, depth + 1));
    return;
  }

  if (typeof value === "object") {
    Object.entries(value).forEach(([key, item]) => {
      collectVinValues(item, key, preferred, fallback, depth + 1);
    });
  }
}

function isLikelyVin(candidate) {
  return /^[A-HJ-NPR-Z0-9]{17}$/.test(candidate) && /[A-HJ-NPR-Z]/.test(candidate) && /[0-9]/.test(candidate);
}

function normalizeProbePlate(rawPlate) {
  const compact = String(rawPlate || "").trim().toUpperCase().replace(/[\s-]+/g, "");
  if (!/^[A-Z0-9]{5,8}$/.test(compact)) {
    return null;
  }
  return compact;
}

async function probeEgressIp(timeoutMs) {
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), timeoutMs);
  try {
    const response = await fetch(EGRESS_IP_URL, {
      headers: { Accept: "application/json", "User-Agent": DEFAULT_USER_AGENT },
      signal: controller.signal
    });
    const text = await response.text();
    const parsed = tryParseJson(text);
    const rawText = (text || "").trim();
    const bareIp = /^[0-9a-f.:]{3,45}$/i.test(rawText) ? rawText : null;
    return {
      ok: response.ok,
      ip: parsed?.ip || bareIp,
      httpStatus: response.status
    };
  } catch (error) {
    return {
      ok: false,
      ip: null,
      error: error.name === "AbortError" ? "timeout" : error.message
    };
  } finally {
    clearTimeout(timeout);
  }
}

async function probeSpzVinProviders({ plate, provider: providerFilter, timeoutMs, includeEgressIp = true } = {}) {
  const normalizedPlate = normalizeProbePlate(plate);
  if (!normalizedPlate) {
    const error = new Error("Zadejte platnou SPZ (5-8 znaku, pismena a cislice).");
    error.code = "INVALID_PLATE";
    throw error;
  }

  const boundedTimeoutMs = Math.max(1000, Number(timeoutMs) || DEFAULT_TIMEOUT_MS);
  const { providers, configError } = listProbeProviders();
  const wantedName = String(providerFilter || "").trim().toLowerCase();
  const selected = wantedName
    ? providers.filter((candidate) => candidate.name.toLowerCase() === wantedName)
    : providers;

  const [egress, results] = await Promise.all([
    includeEgressIp ? probeEgressIp(Math.min(boundedTimeoutMs, 5000)) : Promise.resolve(null),
    Promise.all(selected.map((candidate) => probeProvider(candidate, normalizedPlate, boundedTimeoutMs)))
  ]);

  const working = results.filter((entry) => entry.verdict === "vin-found");

  return {
    plate: normalizedPlate,
    timeoutMs: boundedTimeoutMs,
    egress,
    configError,
    availableProviders: providers.map((candidate) => candidate.name),
    results,
    summary: {
      tested: results.length,
      vinFound: working.length,
      directWorks: working.length > 0,
      workingProviders: working.map((entry) => entry.name)
    }
  };
}

module.exports = {
  probeSpzVinProviders,
  listProbeProviders,
  normalizeProbePlate,
  extractVinCandidates,
  isLikelyVin
};
