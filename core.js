// core-sb.js — pairing + relay for the anonymous 1:1 chat, on Supabase Realtime.
// Pure logic, no DOM, so the same code runs in the browser and in a Node test.
//
// Nothing is stored anywhere: the lobby is a presence channel and messages are
// broadcast events. When both people leave, nothing is left behind.
//
// Protocol
//   lobby channel: every waiting user tracks presence with key = session id and
//   metadata { t, c } where c is the country they picked themselves.
//   A user may only claim a peer whose session id is larger than its own, so
//   two users can never claim each other at the same moment.
//   claim  {from, to, c}   -> "I want to talk to you", c = my declared country
//   accept {to, rid, from, c} -> "ok, meet me in room <rid>"  (first claim only)
//   room channel: presence key = session id, messages as broadcast "msg".
//   bye                    -> "I am leaving"
//
// Country matching is a preference, never a guarantee:
//   - a user whose country was detected only claims, and only accepts, the
//     same country, until widenMs passes and they widen to anyone;
//   - a user with no detected country behaves like the plain version: claim
//     and accept anyone.

export function makeChat(deps) {
  const {
    sb, sid,
    getCountry = () => null,   // detected ISO country code, or null if unknown
    onState = () => {},
    onMessage = () => {},
    onNotice = () => {},
    onTyping = () => {},
    claimWaitMs = 1600,
    pollMs = 1200,
    ghostMs = 15000,
    widenMs = 15000,
  } = deps;

  let state = 'idle';        // idle | searching | chatting | ended
  let lobbyCh = null;
  let roomCh = null;
  let roomId = null;
  let partnerSid = null;
  let partnerCountry = null;
  let partnerSeen = false;
  let accepted = false;
  let claimInFlight = null;
  let widened = false;
  let pollId = null;
  let timers = new Set();
  let token = 0;
  let lastTypingSent = 0;

  const now = () => Date.now();
  const setState = (s) => { state = s; onState(s); };

  function addTimer(fn, ms) {
    const id = setTimeout(() => { timers.delete(id); fn(); }, ms);
    timers.add(id);
    return id;
  }
  function clearTimers() {
    for (const id of timers) clearTimeout(id);
    timers.clear();
    if (pollId) { clearInterval(pollId); pollId = null; }
  }

  function teardown() {
    token++;
    clearTimers();
    accepted = false;
    claimInFlight = null;
    partnerSeen = false;
    widened = false;
    if (roomCh) {
      try { roomCh.send({ type: 'broadcast', event: 'bye', payload: {} }); } catch (e) {}
      try { sb.removeChannel(roomCh); } catch (e) {}
      roomCh = null;
    }
    if (lobbyCh) { try { sb.removeChannel(lobbyCh); } catch (e) {} lobbyCh = null; }
    roomId = null;
    partnerSid = null;
    partnerCountry = null;
  }

  function waitingPeers() {
    if (!lobbyCh) return [];
    let st = {};
    try { st = lobbyCh.presenceState() || {}; } catch (e) { st = {}; }
    return Object.keys(st)
      .filter((k) => k && k !== sid)
      .map((k) => {
        const meta = (st[k] && st[k][0]) || {};
        return { sid: k, c: typeof meta.c === 'string' && meta.c ? meta.c : null };
      });
  }

  async function start() {
    teardown();
    const myToken = token;
    const my = getCountry();
    setState('searching');

    const ch = sb.channel('lobby', {
      config: { presence: { key: sid }, broadcast: { self: false } },
    });
    lobbyCh = ch;

    ch.on('presence', { event: 'sync' }, () => {
      if (token === myToken && state === 'searching') tryClaim(myToken);
    });
    ch.on('broadcast', { event: 'claim' }, ({ payload }) => {
      if (token !== myToken || !payload) return;
      if (payload.to === sid) acceptClaim(payload.from, payload.c, myToken);
    });
    ch.on('broadcast', { event: 'accept' }, ({ payload }) => {
      if (token !== myToken || !payload || state !== 'searching') return;
      if (payload.to === sid && payload.rid) enterRoom(payload.rid, 'a', payload.from || null, payload.c || null, myToken);
    });
    ch.subscribe((status) => {
      if (status === 'SUBSCRIBED') { try { ch.track({ t: now(), c: my || '' }); } catch (e) {} }
    });

    // Keep looking while we wait: a smaller session id may arrive after us,
    // and the other side only gets claimed, it never claims us.
    pollId = setInterval(() => {
      if (token !== myToken || state !== 'searching') { clearInterval(pollId); pollId = null; return; }
      tryClaim(myToken);
    }, pollMs);

    // Picking a country is a preference, not a promise: after a while we look
    // for anyone rather than leaving the person waiting.
    if (my) {
      addTimer(() => {
        if (token !== myToken || state !== 'searching') return;
        widened = true;
        onNotice('widened');
        tryClaim(myToken);
      }, widenMs);
    }
  }

  function tryClaim(myToken) {
    if (state !== 'searching' || token !== myToken || !lobbyCh) return;
    if (claimInFlight) return;
    const my = getCountry();
    let cands = waitingPeers();
    if (my && !widened) cands = cands.filter((p) => p.c === my);
    cands = cands.filter((p) => p.sid > sid);   // deterministic tie-break
    if (!cands.length) return;
    const target = cands[Math.floor(Math.random() * cands.length)];
    claimInFlight = target.sid;
    try {
      lobbyCh.send({ type: 'broadcast', event: 'claim', payload: { from: sid, to: target.sid, c: my } });
    } catch (e) {}
    addTimer(() => { if (claimInFlight === target.sid) claimInFlight = null; }, claimWaitMs);
  }

  function acceptClaim(fromSid, fromCountry, myToken) {
    if (state !== 'searching' || accepted || !fromSid || fromSid === sid) return;
    const my = getCountry();
    const theirs = fromCountry || null;
    const compatible = !my || widened || theirs === my;
    if (!compatible) return;   // they are not from the country I asked for yet
    accepted = true;
    const rid = newId(22);
    try {
      lobbyCh.send({ type: 'broadcast', event: 'accept', payload: { to: fromSid, rid, from: sid, c: my } });
    } catch (e) {}
    enterRoom(rid, 'b', fromSid, theirs, myToken);
  }

  function enterRoom(rid, mySide, partner, theirCountry, myToken) {
    if (token !== myToken) return;
    roomId = rid;
    partnerSid = partner;
    partnerCountry = theirCountry || null;
    partnerSeen = false;
    if (pollId) { clearInterval(pollId); pollId = null; }
    if (lobbyCh) { try { sb.removeChannel(lobbyCh); } catch (e) {} lobbyCh = null; }

    const ch = sb.channel('room:' + rid, {
      config: { presence: { key: sid }, broadcast: { self: false } },
    });
    roomCh = ch;

    ch.on('broadcast', { event: 'msg' }, ({ payload }) => {
      if (!payload || typeof payload.t !== 'string') return;
      const ts = typeof payload.ts === 'number' ? payload.ts : now();
      onMessage({ mine: false, text: payload.t, ts });
    });
    ch.on('broadcast', { event: 'bye' }, () => { if (state === 'chatting') endChat('left'); });
    ch.on('broadcast', { event: 'typing' }, () => { if (state === 'chatting') onTyping(); });
    ch.on('presence', { event: 'sync' }, () => {
      let st = {};
      try { st = ch.presenceState() || {}; } catch (e) {}
      const others = Object.keys(st).filter((k) => k && k !== sid);
      const partnerHere = partnerSid ? !!st[partnerSid] : others.length > 0;
      if (partnerHere) partnerSeen = true;
      else if (partnerSeen && state === 'chatting') endChat('left');
    });
    ch.subscribe((status) => {
      if (status === 'SUBSCRIBED') { try { ch.track({ t: now(), c: getCountry() || '' }); } catch (e) {} }
    });

    setState('chatting');

    addTimer(() => {
      if (state === 'chatting' && roomId === rid && !partnerSeen) endChat('ghost');
    }, ghostMs);
  }

  function endChat(reason) {
    teardown();
    setState('ended');
    onNotice(reason);
  }

  async function send(text) {
    const t = String(text || '').trim().slice(0, 1000);
    if (!t || !roomCh || state !== 'chatting') return false;
    try {
      await roomCh.send({ type: 'broadcast', event: 'msg', payload: { t, ts: now() } });
      return true;
    } catch (e) {
      onNotice('sendfail');
      return false;
    }
  }

  // Throttled "I am typing" ping on the same room channel. Fire and forget:
  // it carries no text and nothing is stored.
  function notifyTyping() {
    if (!roomCh || state !== 'chatting') return;
    const t = now();
    if (t - lastTypingSent < 1200) return;
    lastTypingSent = t;
    try { roomCh.send({ type: 'broadcast', event: 'typing', payload: {} }); } catch (e) {}
  }

  async function stop() {
    teardown();
    setState('idle');
  }

  // A passive presence channel used only to count how many people have the
  // page open right now. It never takes part in matching.
  function watchOnline(cb) {
    let ch = null;
    try {
      ch = sb.channel('site', { config: { presence: { key: sid } } });
      ch.on('presence', { event: 'sync' }, () => {
        let n = 0;
        try { n = Object.keys(ch.presenceState() || {}).length; } catch (e) {}
        cb(n);
      });
      ch.subscribe((status) => {
        if (status === 'SUBSCRIBED') { try { ch.track({ t: now() }); } catch (e) {} }
      });
    } catch (e) {}
    return () => { if (ch) { try { sb.removeChannel(ch); } catch (e) {} } };
  }

  return {
    start, send, stop, endChat, watchOnline, notifyTyping,
    getState: () => state,
    getRoom: () => roomId,
    getPartner: () => partnerSid,
    getPartnerCountry: () => partnerCountry,
    isWidened: () => widened,
  };
}

export function newSessionId() { return newId(12); }

function newId(n) {
  const abc = 'abcdefghijklmnopqrstuvwxyz0123456789';
  let out = '';
  const buf = new Uint8Array(n);
  if (typeof crypto !== 'undefined' && crypto.getRandomValues) crypto.getRandomValues(buf);
  else for (let i = 0; i < n; i++) buf[i] = Math.floor(Math.random() * 256);
  for (let i = 0; i < n; i++) out += abc[buf[i] % abc.length];
  return out;
}
