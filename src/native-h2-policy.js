/** Pure admission policy; pending SETTINGS never grants optimistic capacity. */
export function canOpenStream({ peerLimit, active, live, originActive, originLive }, longLived, limits) {
  if (!Number.isSafeInteger(peerLimit) || peerLimit < 0) return false;
  const available = active < peerLimit && originActive < limits.maxStreams;
  return available && (!longLived || (live < Math.max(0, peerLimit - limits.finiteReserve) &&
    originLive < limits.maxStreams - limits.finiteReserve));
}

export function nextRequest(queue, state, limits) {
  // FIFO among eligible requests. Only bypass a subscription when the
  // remaining capacity is reserved for finite work.
  if (!queue.length || !canOpenStream(state, false, limits)) return -1;
  if (canOpenStream(state, true, limits)) return 0;
  return queue.findIndex(request => !request.longLived);
}
