/** Pure admission policy; pending SETTINGS never grants optimistic capacity. */
export function canOpenStream({ peerLimit, active, live, originActive, originLive }, longLived, limits) {
  if (!Number.isSafeInteger(peerLimit) || peerLimit < 0) return false;
  const available = active < peerLimit && originActive < limits.maxStreams;
  return available && (!longLived || (live < Math.max(0, peerLimit - limits.finiteReserve) &&
    originLive < limits.maxStreams - limits.finiteReserve));
}

export function nextRequest(queue, state, limits) {
  // Finite work must not sit behind subscriptions that cannot use its reserve.
  for (const longLived of [false, true]) {
    if (!canOpenStream(state, longLived, limits)) continue;
    const index = queue.findIndex(request => request.longLived === longLived);
    if (index >= 0) return index;
  }
  return -1;
}
