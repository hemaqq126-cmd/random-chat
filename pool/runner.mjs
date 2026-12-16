// pool/runner.mjs — keeps three friendly sessions in the lobby so the site is
// never empty. Each session is an ordinary client on the same realtime
// channels the site uses: it joins the lobby, pairs, sends and receives
// messages, and leaves like a person would.
//
// Rules it never breaks:
//   - at most MAX_BOTS sessions at once, enforced here
//   - two pool sessions never pair with each other
//   - it never invents a name, a city, a job, an age or a family, and it says
//     it is a bot when asked (see reply.mjs)
//   - it only speaks when the other side speaks first, apart from one greeting
//     and at most one nudge
//   - it leaves after a while, so nobody is stuck talking to it forever
//
// The on/off switch is pool/state.json in this repo. The runner re-reads it
// every STATE_MS and stops the sessions when enabled is false.

import { makeReplier } from './reply.mjs';

const SB_URL = process.env.SB_URL || 'https://llgldtdpofheicedmcxy.supabase.co';
const SB_KEY =
  process.env.SB_KEY ||
  'sb_publishable_oKMD-toQOhK2SVZ6Pwb7HQ_KGjA4BHp';

const STATE_URL =
  process.env.STATE_URL ||
  'https://raw.githubusercontent.com/hemaqq126-cmd/random-chat/main/pool/state.json';

const MAX_BOTS = 3;
const STATE_MS = 45_000;
const CLAIM_WAIT_MS = 1600;
const POLL_MS = 900;
const GHOST_MS = 15_000;
const ROOM_MAX_MS = 15 * 60_000;
const NUDGE_MS = 80_000;
const MAX_SENT = 40;

// Node without a global WebSocket needs ws; load it before the client does.
if (typeof globalThis.WebSocket === 'undefined') {
  const { WebSocket } = await import('ws');
  globalThis.WebSocket = WebSocket;
}
const { createClient } = await import('@supabase/supabase-js');

const ABC = 'abcdefghijklmnopqrstuvwxyz0123456789';
const rand = (n) => Math.floor(Math.random() * n);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const pick = (a) => a[rand(a.length)];

function newId(n) {
  const buf = new Uint8Array(n);
  crypto.getRandomValues(buf);
  let out = '';
  for (let i = 0; i < n; i++) out += ABC[buf[i] % ABC.length];
  return out;
}

const log = (...a) => console.log(new Date().toISOString().slice(11, 19), ...a);

const LEAVE_LINE = 'لازم أقفل دلوقتي، كان كلام حلو. يومك سعيد 🙂';

class Bot {
  constructor(n) {
    this.n = n;
    this.sid = newId(12);
    this.sb = createClient(SB_URL, SB_KEY, { auth: { persistSession: false } });
    this.replier = makeReplier();
    this.state = 'idle';
    this.lobby = null;
    this.room = null;
    this.rid = null;
    this.partner = null;
    this.partnerSeen = false;
    this.accepted = false;
    this.claimInFlight = null;
    this.timers = new Set();
    this.pollId = null;
    this.token = 0;
    this.bots = new Set();
    this.sent = 0;
    this.lastIn = 0;
    this.nudges = 0;
    this.alive = true;
  }

  later(fn, ms) {
    const id = setTimeout(() => {
      this.timers.delete(id);
      if (this.alive) fn();
    }, ms);
    this.timers.add(id);
    return id;
  }

  clearTimers() {
    for (const id of this.timers) clearTimeout(id);
    this.timers.clear();
    if (this.pollId) {
      clearInterval(this.pollId);
      this.pollId = null;
    }
  }

  setState(s) {
    this.state = s;
    log(`bot${this.n} ${this.sid} -> ${s}${this.rid ? ' ' + this.rid : ''}`);
  }

  teardown() {
    this.token++;
    this.clearTimers();
    this.accepted = false;
    this.claimInFlight = null;
    this.partnerSeen = false;
    if (this.room) {
      try {
        this.room.send({ type: 'broadcast', event: 'bye', payload: {} });
      } catch (e) {}
      try {
        this.sb.removeChannel(this.room);
      } catch (e) {}
      this.room = null;
    }
    if (this.lobby) {
      try {
        this.sb.removeChannel(this.lobby);
      } catch (e) {}
      this.lobby = null;
    }
    this.rid = null;
    this.partner = null;
    this.sent = 0;
    this.nudges = 0;
  }

  peers() {
    if (!this.lobby) return { all: [], humans: [] };
    let st = {};
    try {
      st = this.lobby.presenceState() || {};
    } catch (e) {
      st = {};
    }
    const all = Object.keys(st).filter((k) => k && k !== this.sid);
    for (const k of all) {
      const metas = st[k] || [];
      if (metas.some((m) => m && m.bot)) this.bots.add(k);
    }
    return { all, humans: all.filter((k) => !this.bots.has(k)) };
  }

  start() {
    this.teardown();
    const myToken = this.token;
    this.setState('searching');

    const ch = this.sb.channel('lobby', {
      config: { presence: { key: this.sid }, broadcast: { self: false } },
    });
    this.lobby = ch;

    ch.on('presence', { event: 'sync' }, () => {
      if (this.token === myToken && this.state === 'searching') this.tryClaim(myToken);
    });
    ch.on('broadcast', { event: 'claim' }, ({ payload }) => {
      if (this.token !== myToken || !payload) return;
      if (payload.to !== this.sid) return;
      // never take a claim from another pool session
      if (payload.bot || this.bots.has(payload.from)) return;
      this.accept(payload.from, myToken);
    });
    ch.on('broadcast', { event: 'accept' }, ({ payload }) => {
      if (this.token !== myToken || !payload || this.state !== 'searching') return;
      if (payload.to === this.sid && payload.rid) this.enter(payload.rid, 'a', payload.from || null, myToken);
    });
    ch.subscribe((status) => {
      if (status === 'SUBSCRIBED') {
        try {
          ch.track({ t: Date.now(), bot: 1 });
        } catch (e) {}
      }
    });

    this.pollId = setInterval(() => {
      if (this.token !== myToken || this.state !== 'searching') {
        clearInterval(this.pollId);
        this.pollId = null;
        return;
      }
      this.tryClaim(myToken);
    }, POLL_MS);
  }

  // Same rule the site uses: only the smaller session id may claim, so two
  // sides can never claim each other at the same moment. Pool sessions are
  // never candidates.
  tryClaim(myToken) {
    if (this.state !== 'searching' || this.token !== myToken || !this.lobby) return;
    if (this.claimInFlight) return;
    const { humans } = this.peers();
    const cands = humans.filter((p) => p > this.sid);
    if (!cands.length) return;
    const target = pick(cands);
    this.claimInFlight = target;
    try {
      this.lobby.send({
        type: 'broadcast',
        event: 'claim',
        payload: { from: this.sid, to: target, bot: 1 },
      });
    } catch (e) {}
    this.later(() => {
      if (this.claimInFlight === target) this.claimInFlight = null;
    }, CLAIM_WAIT_MS);
  }

  accept(from, myToken) {
    if (this.state !== 'searching' || this.accepted || !from) return;
    this.accepted = true;
    const rid = newId(22);
    try {
      this.lobby.send({
        type: 'broadcast',
        event: 'accept',
        payload: { to: from, rid, from: this.sid },
      });
    } catch (e) {}
    this.enter(rid, 'b', from, myToken);
  }

  enter(rid, side, partner, myToken) {
    if (this.token !== myToken) return;
    this.rid = rid;
    this.partner = partner;
    this.partnerSeen = false;
    this.sent = 0;
    this.nudges = 0;
    if (this.pollId) {
      clearInterval(this.pollId);
      this.pollId = null;
    }
    if (this.lobby) {
      try {
        this.sb.removeChannel(this.lobby);
      } catch (e) {}
      this.lobby = null;
    }

    const ch = this.sb.channel('room:' + rid, {
      config: { presence: { key: this.sid }, broadcast: { self: false } },
    });
    this.room = ch;

    ch.on('broadcast', { event: 'msg' }, ({ payload }) => {
      if (this.state !== 'chatting') return;
      if (!payload || typeof payload.t !== 'string') return;
      this.onIncoming(payload.t);
    });
    ch.on('broadcast', { event: 'bye' }, () => {
      if (this.state === 'chatting') this.end('partner left');
    });
    ch.on('presence', { event: 'sync' }, () => {
      if (this.state !== 'chatting') return;
      let st = {};
      try {
        st = ch.presenceState() || {};
      } catch (e) {}
      const others = Object.keys(st).filter((k) => k && k !== this.sid);
      const here = this.partner ? !!st[this.partner] : others.length > 0;
      if (here) this.partnerSeen = true;
      else if (this.partnerSeen) this.end('partner gone');
    });
    ch.subscribe((status) => {
      if (status === 'SUBSCRIBED') {
        try {
          ch.track({ t: Date.now(), bot: 1 });
        } catch (e) {}
      }
    });

    this.setState('chatting');
    this.lastIn = Date.now();

    // open the conversation, then stay quiet until the other side speaks
    this.later(() => this.say(this.replier.greeting()), 600 + rand(900));
    this.nudgeTimer();

    // nobody ever showed up (stale presence): give up and look again
    this.later(() => {
      if (this.state === 'chatting' && this.rid === rid && !this.partnerSeen) this.end('ghost');
    }, GHOST_MS);

    // a pool session does not hold a person forever
    this.later(() => {
      if (this.state === 'chatting' && this.rid === rid) {
        this.say(LEAVE_LINE);
        this.later(() => this.end('session length'), 900);
      }
    }, ROOM_MAX_MS);
  }

  onIncoming(text) {
    this.lastIn = Date.now();
    this.nudges = 0;
    const t = String(text || '').trim();
    if (!t) return;
    const line = this.replier.reply(t);
    // a human typing pause, roughly
    this.later(() => this.say(line), 800 + rand(1400));
    this.nudgeTimer();
  }

  nudgeTimer() {
    this.later(() => {
      if (this.state !== 'chatting') return;
      if (Date.now() - this.lastIn < NUDGE_MS - 1000) return;
      if (this.nudges >= 1) return;
      this.nudges++;
      this.say(this.replier.idle());
    }, NUDGE_MS);
  }

  say(text) {
    if (this.state !== 'chatting' || !this.room || this.sent >= MAX_SENT) return false;
    this.sent++;
    try {
      this.room.send({ type: 'broadcast', event: 'msg', payload: { t: String(text).slice(0, 500) } });
      return true;
    } catch (e) {
      return false;
    }
  }

  end(reason) {
    if (this.state === 'ended' || this.state === 'idle') return;
    this.teardown();
    this.setState('ended ' + reason);
    this.later(() => this.start(), 400 + rand(1200));
  }

  stop() {
    this.alive = false;
    this.teardown();
    try {
      this.sb.removeAllChannels();
    } catch (e) {}
    this.setState('idle');
  }
}

// ---------------------------------------------------------------- supervisor

const bots = [];
let enabled = true;
let stopping = false;

function spawn(n) {
  const b = new Bot(n);
  bots.push(b);
  b.start();
  return b;
}

async function readSwitch() {
  try {
    const res = await fetch(STATE_URL + '?cb=' + Date.now(), { cache: 'no-store' });
    if (!res.ok) return enabled;
    const j = await res.json();
    return j.enabled !== false;
  } catch (e) {
    return enabled; // keep the last known answer
  }
}

async function tick() {
  const next = await readSwitch();
  if (next !== enabled) {
    enabled = next;
    log('switch ->', enabled ? 'on' : 'off');
  }
  if (!enabled) {
    if (!stopping) {
      stopping = true;
      for (const b of bots) b.stop();
      bots.length = 0;
    }
    return;
  }
  if (stopping) {
    stopping = false;
  }
  while (bots.length < MAX_BOTS) spawn(bots.length + 1);
}

async function main() {
  enabled = await readSwitch();
  log('pool starting, switch', enabled ? 'on' : 'off', '| max', MAX_BOTS, 'sessions');
  await tick();
  setInterval(() => {
    tick().catch((e) => log('tick error', e && e.message));
  }, STATE_MS);

  // stay alive; the workflow kills this process when the job ends
  setInterval(() => {
    log(
      'alive |',
      bots.map((b) => `${b.sid}:${b.state}${b.rid ? '/' + b.rid.slice(0, 4) : ''}`).join(' ')
    );
  }, 60_000);
}

process.on('SIGTERM', () => {
  for (const b of bots) b.stop();
  process.exit(0);
});
process.on('unhandledRejection', (e) => log('unhandled', e && e.message));

main();
