/** Pure admission policy; pending SETTINGS never grants optimistic capacity. */
export function canOpenStream({ peerLimit, active, live, originActive, originLive }, longLived, limits) {
  if (!Number.isSafeInteger(peerLimit) || peerLimit < 0) return false;
  const available = active < peerLimit && originActive < limits.maxStreams;
  return available && (!longLived || (live < Math.max(0, peerLimit - limits.finiteReserve) &&
    originLive < limits.maxStreams - limits.finiteReserve));
}

// The first eligible waiter takes precedence over a new request. An
// ordered finite subset avoids searching through blocked subscriptions.
export function nextRequest({ queue, finite }, state, limits, arriving) {
  if (!canOpenStream(state, false, limits)) return;
  const liveAllowed = canOpenStream(state, true, limits);
  const eligible = liveAllowed ? queue : finite;
  if (eligible.size) return eligible.values().next().value;
  if (liveAllowed || !arriving?.longLived) return arriving;
}
