/** Pure transport policy shared by browser routing and the native adapter. */
export function canonicalHttpsOrigin(value) {
  if (typeof value !== 'string' || value.length > 2048 || /[\s\\]/u.test(value) ||
      !/^https:\/\/(?:\[[^\]]+\]|[^/:?@#]+)(?::[0-9]+)?\/?$/i.test(value)) return null;
  try {
    const url = new URL(value);
    if (url.protocol !== 'https:' || url.username || url.password || url.pathname !== '/' ||
        url.search || url.hash || url.port === '0' || value.includes('?') || value.includes('#')) return null;
    return url.origin;
  } catch { return null; }
}

export function trustedOwnerOrigin(value, trustedOrigins) {
  const origin = canonicalHttpsOrigin(value);
  return origin && trustedOrigins.has(origin) ? origin : null;
}

export function ownerRoutingPolicy(seed, options) {
  const seedOrigin = canonicalHttpsOrigin(new URL(seed).origin);
  if (!seedOrigin || !options || !Array.isArray(options.allowedOrigins) || options.allowedOrigins.length > 64) return null;
  const trustedOrigins = new Set([seedOrigin]);
  for (const value of options.allowedOrigins) {
    const origin = canonicalHttpsOrigin(value);
    if (!origin) return null;
    trustedOrigins.add(origin);
  }
  return { discoveryUrl: `${seedOrigin}/stream/owner`, trustedOrigins };
}

export function decodeOwnerRoute(text, trustedOrigins) {
  let value;
  try { value = JSON.parse(text); } catch { return null; }
  if (!value || value.protocol !== 'boilstream-http-stream-route-v1') return null;
  const origin = trustedOwnerOrigin(value.endpoint, trustedOrigins);
  return origin;
}

export function responseAction(status) {
  if (status === 200) return 'accept';
  if (status === 401) return 'reauthenticate';
  // Misdirection invalidates the route, never the application's applied cursor.
  if ([421, 429, 502, 503, 504].includes(status)) return 'retry';
  return 'refuse';
}

export function retryDelayMs(milliseconds, secondsOrDate, nowMs) {
  if (typeof milliseconds === 'string' && /^\d+$/.test(milliseconds)) {
    const value = Number(milliseconds);
    if (Number.isSafeInteger(value)) return value;
  }
  if (typeof secondsOrDate !== 'string') return 0;
  if (/^\d+$/.test(secondsOrDate)) {
    const value = Number(secondsOrDate) * 1000;
    return Number.isSafeInteger(value) ? value : 0;
  }
  const deadline = Date.parse(secondsOrDate);
  return Number.isFinite(deadline) ? Math.max(0, deadline - nowMs) : 0;
}

// Scatter even the first reconnect. A common Retry-After is a floor within
// the caller's budget, not a deadline for all subscribers to wake together.
export function reconnectDelayMs(min, max, failures, retryAfter, fraction) {
  const floor = Math.min(max, Math.max(min, retryAfter));
  // The maximum caps the server hint. At the cap, scatter clients after
  // that floor by up to one second. Preserve explicitly fixed intervals.
  if (floor === max && min < max) return floor + fraction * Math.min(1000, max / 10);
  const window = Math.min(max - floor, min * 2 ** Math.min(failures - 1, 16));
  return floor + fraction * window;
}
