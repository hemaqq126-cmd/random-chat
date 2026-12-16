// core-sb.js — pairing + relay for the anonymous 1:1 chat, on Supabase Realtime.
// Pure logic, no DOM, so the same code runs in the browser and in a Node test.
//
// Nothing is stored anywhere: the lobby is a presence channel and messages are
// broadcast events. When both people leave, nothing is left behind.
//
// Every channel here is PRIVATE. A private channel is refused by the server
// unless the room's authorization policy lets the caller in, so being on the
// channel is not enough to read or write a room: the server checks that the
// caller is one of the two people the room was created for. The client cannot
// grant itself that: `create_room` writes the two participant ids and refuses
// a room id that already exists, so a leaked room id is not a way in.
//
// Protocol
// lobby channel: every waiting user tracks presence with key = session id and
// metadata { t, c, u } where c is the country they picked themselves and u is
// their anonymous user id.
// A user may only claim a peer whose session id is larger than its own, so
// two users can never claim each other at the same moment.
// claim {from, to, c, u} -> "I want to talk to you", c = my declared country,
// u = my user id (the accepter needs it to open the room for both of us)
// accept {to, rid, from, c, u} -> "ok, meet me in room " (first claim only)
// room channel: presence key = session id, messages as broadcast "msg".
// bye -> "I am leaving"
//
// Matching is first come, first served: whoever is waiting gets matched with
// whoever else is waiting. The country is carried only so the other side can
// see it as a label; nothing about who meets whom depends on it.

export function makeChat(deps) {
  const {
    sb,
    sid,
    uid, // this tab's anonymous auth user id; required for private channels
    getCountry = () => null, // detected ISO country code, or null if unknown
    isBlocked = () => false, // (peer) -> true when the person blocked them
    onBlock = () => {},
    onState = () => {},
    onMessage = () => {},
    onNotice = () => {},
    onTyping = () => {},
    onWaiting = () => {},
    claimWaitMs = 1600,
    pollMs = 1200,
    ghostMs = 7000,
  } = deps;

  let state = 'idle'; // idle | searching | chatting | ended
  let lobbyCh = null;
  let roomCh = null;
  let roomId = null;
  let partnerSid = null;
  let partnerUid = null;
  let partnerCountry = null;
  let partnerSeen = false;
  let roomOpenedAt = 0;
  let msgCount = 0;
  let accepted = false;
  let claimInFlight = null;
  let pollId = null;
  let timers = new Set();
  let token = 0;
  let lastTypingSent = 0;
  // A presence entry can outlive the person behind it for a moment: a phone
  // that is put away, a frozen tab, a network that has not timed out yet.
  // Claiming one of those goes nowhere, so a sid that does not answer is
  // skipped for a while instead of eating every poll.
  const claimMute = new Map();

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
    msgCount = 0;
    roomOpenedAt = 0;
    claimMute.clear();
    if (roomCh) {
      try { roomCh.send({ type: 'broadcast', event: 'bye', payload: {} }); } catch (e) {}
      try { sb.removeChannel(roomCh); } catch (e) {}
      roomCh = null;
    }
    if (lobbyCh) { try { sb.removeChannel(lobbyCh); } catch (e) {} lobbyCh = null; }
    roomId = null;
    partnerSid = null;
    partnerUid = null;
    partnerCountry = null;
  }

  function peerOf(sidKey, meta) {
    const m = meta || {};
    return {
      sid: sidKey,
      c: typeof m.c === 'string' && m.c ? m.c : null,
      u: typeof m.u === 'string' && m.u ? m.u : null,
    };
  }

  function waitingPeers() {
    if (!lobbyCh) return [];
    let st = {};
    try { st = lobbyCh.presenceState() || {}; } catch (e) { st = {}; }
    return Object.keys(st)
      .filter((k) => k && k !== sid)
      .map((k) => peerOf(k, (st[k] && st[k][0]) || {}))
      .filter((p) => !isBlocked(p));
  }

  async function start() {
    teardown();
    const myToken = token;
    setState('searching');

    const ch = sb.channel('lobby', {
      config: { private: true, presence: { key: sid }, broadcast: { self: false } },
    });
    lobbyCh = ch;

    ch.on('presence', { event: 'sync' }, () => {
      if (token === myToken && state === 'searching') tryClaim(myToken);
      try {
        const st = ch.presenceState() || {};
        onWaiting(Object.keys(st).filter((k) => k && k !== sid).length);
      } catch (e) {}
    });
    ch.on('broadcast', { event: 'claim' }, ({ payload }) => {
      if (token !== myToken || !payload) return;
      if (payload.to === sid) acceptClaim(payload.from, payload.c, payload.u, myToken);
    });
    ch.on('broadcast', { event: 'accept' }, ({ payload }) => {
      if (token !== myToken || !payload || state !== 'searching') return;
      if (payload.to === sid && payload.rid) enterRoom(payload.rid, 'a', payload.from || null, payload.c || null, payload.u || null, myToken);
    });
    ch.subscribe((status) => {
      if (status === 'SUBSCRIBED') { try { ch.track({ t: now(), u: uid, c: getCountry() }); } catch (e) {} }
      else if (status === 'CHANNEL_ERROR' || status === 'TIMED_OUT') { onNotice('lobbyfail'); }
    });

    // Keep looking while we wait: a smaller session id may arrive after us,
    // and the other side only gets claimed, it never claims us.
    pollId = setInterval(() => {
      if (token !== myToken || state !== 'searching') { clearInterval(pollId); pollId = null; return; }
      tryClaim(myToken);
    }, pollMs);
  }

  function tryClaim(myToken) {
    if (state !== 'searching' || token !== myToken || !lobbyCh) return;
    if (claimInFlight) return;
    const my = getCountry();
    const t = now();
    const cands = waitingPeers().filter((p) => p.sid > sid && (claimMute.get(p.sid) || 0) < t); // deterministic tie-break
    if (!cands.length) return;
    const target = cands[Math.floor(Math.random() * cands.length)];
    claimInFlight = target.sid;
    try {
      lobbyCh.send({ type: 'broadcast', event: 'claim', payload: { from: sid, to: target.sid, c: my, u: uid } });
    } catch (e) {}
    addTimer(() => {
      if (claimInFlight !== target.sid) return; // answered, we are already in a room
      claimInFlight = null;
      claimMute.set(target.sid, now() + 20000); // no answer: do not claim it again for 20s
      for (const [k, until] of claimMute) if (until < now()) claimMute.delete(k);
    }, claimWaitMs);
  }

  // The accepter opens the room on the server for exactly these two people
  // before it tells anyone the room exists. If the server refuses, no accept
  // goes out, so a room nobody is allowed into is never announced.
  async function acceptClaim(fromSid, fromCountry, fromUid, myToken) {
    if (state !== 'searching' || accepted || !fromSid || fromSid === sid) return;
    if (isBlocked({ sid: fromSid, u: fromUid })) return;
    if (!fromUid) return; // no way to authorize the other side; ignore
    accepted = true;
    const my = getCountry();
    const rid = newId(22);
    let ok = false;
    try {
      const { error } = await sb.rpc('create_room', { p_rid: rid, p_partner: fromUid });
      ok = !error;
    } catch (e) { ok = false; }
    if (token !== myToken || state !== 'searching') return;
    if (!ok) { accepted = false; onNotice('roomfail'); return; }
    try {
      lobbyCh.send({ type: 'broadcast', event: 'accept', payload: { to: fromSid, rid, from: sid, c: my, u: uid } });
    } catch (e) {}
    enterRoom(rid, 'b', fromSid, fromCountry || null, fromUid, myToken);
  }

  function enterRoom(rid, mySide, partner, theirCountry, theirUid, myToken) {
    if (token !== myToken) return;
    roomId = rid;
    partnerSid = partner;
    partnerUid = theirUid || null;
    partnerCountry = theirCountry || null;
    partnerSeen = false;
    roomOpenedAt = now();
    msgCount = 0;
    if (pollId) { clearInterval(pollId); pollId = null; }
    if (lobbyCh) { try { sb.removeChannel(lobbyCh); } catch (e) {} lobbyCh = null; }

    const ch = sb.channel('room:' + rid, {
      config: { private: true, presence: { key: sid }, broadcast: { self: false } },
    });
    roomCh = ch;

    ch.on('broadcast', { event: 'msg' }, ({ payload }) => {
      if (!payload || typeof payload.t !== 'string') return;
      msgCount++;
      partnerSeen = true; // a message proves they are there, even if presence is slow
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
      // A presence blip right after the room opens must not read as "they left":
      // give the other side a moment to show up before trusting an empty room.
      else if (partnerSeen && state === 'chatting' && now() - roomOpenedAt > 1200) endChat('left');
    });
    ch.subscribe((status) => {
      if (status === 'SUBSCRIBED') { try { ch.track({ t: now(), u: uid }); } catch (e) {} }
      else if (status === 'CHANNEL_ERROR' || status === 'TIMED_OUT') {
        // The server refused the room: say so instead of sitting in a dead
        // conversation that looks alive.
        if (token === myToken && state === 'chatting') endChat('net');
      }
    });

    setState('chatting');

    addTimer(() => {
      if (state === 'chatting' && roomId === rid && !partnerSeen) endChat('ghost');
    }, ghostMs);
  }

  // A pairing that never became a conversation (the other side was gone before
  // a single message went either way) is not an ending: it is a dud. Going back
  // to looking keeps the person in the flow instead of parking them on a dead
  // end three seconds after they pressed start.
  function endChat(reason) {
    const dud = msgCount === 0 && roomOpenedAt > 0 && now() - roomOpenedAt < 8000;
    teardown();
    if (dud && (reason === 'left' || reason === 'ghost')) {
      setState('searching');
      onNotice('dud');
      const myToken = token;
      setTimeout(() => {
        if (token === myToken && state === 'searching') start();
      }, 700);
      return;
    }
    setState('ended');
    onNotice(reason);
  }

  async function send(text) {
    const t = String(text || '').trim().slice(0, 1000);
    if (!t || !roomCh || state !== 'chatting') return false;
    try {
      await roomCh.send({ type: 'broadcast', event: 'msg', payload: { t, ts: now() } });
      msgCount++;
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

  // Leave on purpose: the other side is told, and this tab goes to the end
  // screen rather than back into the search.
  function leave() {
    if (state !== 'chatting') return;
    endChat('selfleft');
  }

  // Block: leave, and remember the person so matching never picks them again
  // for this session. The other side only sees an ordinary "they left"; it is
  // not told it was blocked, which is what keeps blocking from turning into a
  // reason to come back at the person who blocked.
  function block() {
    if (state !== 'chatting') return;
    const peer = { sid: partnerSid, u: partnerUid };
    try { onBlock(peer); } catch (e) {}
    endChat('blocked');
  }

  // Report: a flag with a reason and the room it happened in. No message text
  // is sent and nothing is stored about the conversation itself.
  async function report(reason) {
    if (!roomId) return false;
    try {
      const { error } = await sb.from('reports').insert({ room_id: roomId, reason: String(reason || 'report').slice(0, 300) });
      return !error;
    } catch (e) {
      return false;
    }
  }

  // A passive presence channel used only to count how many people have the
  // page open right now. It never takes part in matching.
  // The counter counts open pages, not ever-opened pages: every page re-announces
  // itself every 20s, and an entry whose last word is older than a minute is
  // treated as gone. Without that, a page closed the wrong way keeps inflating
  // the number until the server notices, which can be a long time.
  const HEARTBEAT_MS = 20000;
  const FRESH_MS = 60000;

  function watchOnline(cb) {
    let ch = null;
    let beat = null;
    try {
      ch = sb.channel('site', { config: { private: true, presence: { key: sid } } });
      const announce = () => { try { ch.track({ t: now() }); } catch (e) {} };
      ch.on('presence', { event: 'sync' }, () => {
        let st = {};
        try { st = ch.presenceState() || {}; } catch (e) { st = {}; }
        const n = Object.keys(st).filter((k) => (st[k] || []).some((m) => m && (!m.t || now() - m.t < FRESH_MS))).length;
        cb(n);
      });
      ch.subscribe((status) => {
        if (status === 'SUBSCRIBED') {
          announce();
          if (!beat) beat = setInterval(announce, HEARTBEAT_MS);
        }
      });
      // Leaving cleanly should remove the entry at once instead of leaving the
      // server to notice later: a closed page should stop counting immediately.
      if (typeof window !== 'undefined') {
        window.addEventListener('pagehide', () => {
          try { ch.untrack(); } catch (e) {}
        });
      }
    } catch (e) {}
    return () => {
      if (beat) { clearInterval(beat); beat = null; }
      if (ch) { try { sb.removeChannel(ch); } catch (e) {} }
    };
  }

  return {
    start, send, stop, endChat, leave, block, report, watchOnline, notifyTyping,
    getState: () => state,
    getRoom: () => roomId,
    getPartner: () => partnerSid,
    getPartnerUid: () => partnerUid,
    getPartnerCountry: () => partnerCountry,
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
