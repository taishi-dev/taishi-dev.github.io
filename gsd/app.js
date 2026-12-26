(function () {
'use strict';
if (!window.htmPreact) { document.getElementById('root').innerHTML = '<div class="boot">The app could not load its interface library. Reload to try again.</div>'; return; }
/* ===== Standalone backend: sign-in, offline cache, outbox and live sync on Supabase =====
   Gives the store the same small database interface the Claude page provides
   (collection().onSnapshot / doc().set, update, delete), so the rest of the app is unchanged.
   Local first: a write lands in the local outbox at once and is sent when there is a connection. */
const GSD = (() => {
  const CFG = window.GSD_CONFIG || {};
  const COLN = ['tasks', 'projects', 'sections', 'labels', 'filters', 'meta'];
  const TAB = Math.random().toString(36).slice(2, 8);
  const st = { auth: 'checking', email: '', online: navigator.onLine !== false, pending: 0, syncing: false, live: false, fresh: false, lastSync: null, error: null, owner: null, open: null, setupCode: null, configured: !!(CFG.url && CFG.key) };
  let client = null, uidNow = null, idb = null, chan = null, cacheLoaded = false, signingOut = false;
  let hooks = { onChange() {}, toast() {} };
  const srv = {}; COLN.forEach(c => { srv[c] = new Map(); });   // last known server rows: id -> { col, id, data, deleted, updated_at }
  let outbox = [];                 // unsent writes, oldest first: { seq, col, id, op, data }
  const inflight = new Set();      // writes not yet stored in the local database
  let cursor = null;               // newest updated_at received by a pull
  const colSubs = new Map(), docSubs = new Map(), views = new Map(), dirty = new Set();
  let emitQ = false;

  const isObj = v => !!v && typeof v === 'object' && !Array.isArray(v);
  const merge = (a, b) => { if (!isObj(a) || !isObj(b)) return b; const o = { ...a }; for (const k of Object.keys(b)) o[k] = isObj(b[k]) && isObj(o[k]) ? merge(o[k], b[k]) : b[k]; return o; };
  const clone = d => JSON.parse(JSON.stringify(d));
  const bySeq = (a, b) => (a.seq < b.seq ? -1 : a.seq > b.seq ? 1 : 0);
  // Timestamps arrive as ISO strings with microseconds; compare them as numbers.
  const tsMs = s => { const ms = Date.parse(String(s || '').replace(' ', 'T').replace(/\.(\d{3})\d+/, '.$1').replace(/([+-]\d\d)$/, '$1:00')); return isNaN(ms) ? 0 : ms; };
  const tsNum = s => { const ms = tsMs(s); if (!ms) return 0; const m = /\.(\d+)/.exec(String(s)); return Math.floor(ms / 1000) * 1e6 + (m ? Number((m[1] + '000000').slice(0, 6)) : 0); };
  const notify = () => { st.pending = outbox.length; try { hooks.onChange(); } catch (e) { /* ignore */ } };

  /* ---- local database (IndexedDB) ---- */
  const idbOpen = () => new Promise(res => {
    try {
      const rq = indexedDB.open('gsd-list', 1);
      rq.onupgradeneeded = () => { const d = rq.result; ['docs', 'outbox', 'kv'].forEach(n => { if (!d.objectStoreNames.contains(n)) d.createObjectStore(n); }); };
      rq.onsuccess = () => res(rq.result); rq.onerror = () => res(null); rq.onblocked = () => res(null);
    } catch (e) { res(null); }
  });
  const tx = (stores, mode, fn) => new Promise((res, rej) => {
    if (!idb) { res(undefined); return; }
    try { const t = idb.transaction(stores, mode); let out; t.oncomplete = () => res(out); t.onerror = () => rej(t.error); t.onabort = () => rej(t.error); out = fn(t); } catch (e) { rej(e); }
  });
  const idbAll = store => new Promise(res => {
    if (!idb) { res([]); return; }
    try { const rq = idb.transaction([store], 'readonly').objectStore(store).getAll(); rq.onsuccess = () => res(rq.result || []); rq.onerror = () => res([]); } catch (e) { res([]); }
  });
  const kvGet = k => new Promise(res => {
    if (!idb) { res(undefined); return; }
    try { const rq = idb.transaction(['kv'], 'readonly').objectStore('kv').get(k); rq.onsuccess = () => res(rq.result); rq.onerror = () => res(undefined); } catch (e) { res(undefined); }
  });
  const kvSet = (k, v) => tx(['kv'], 'readwrite', t => { t.objectStore('kv').put(v, k); }).catch(() => {});
  async function loadCache() {
    cacheLoaded = true;
    const rows = await idbAll('docs'), old = Date.now() - 45 * 864e5, stale = [];
    for (const r of rows) {
      if (!r || !srv[r.col]) continue;
      if (r.deleted && Date.parse(r.updated_at) < old) { stale.push(r); continue; }    // forget old tombstones
      srv[r.col].set(r.id, r);
    }
    if (stale.length) tx(['docs'], 'readwrite', t => { const s = t.objectStore('docs'); stale.forEach(r => s.delete(r.col + '/' + r.id)); }).catch(() => {});
    outbox = (await idbAll('outbox')).sort(bySeq);
    cursor = (await kvGet('cursor')) || null;
    COLN.forEach(touch); notify();
  }
  async function wipe() {
    COLN.forEach(c => srv[c].clear()); outbox = []; cursor = null; views.clear(); st.fresh = false;
    await tx(['docs', 'outbox', 'kv'], 'readwrite', t => { ['docs', 'outbox', 'kv'].forEach(n => t.objectStore(n).clear()); }).catch(() => {});
    COLN.forEach(touch);
  }

  // A different account id can only be the owner's re-created sign-in (there is one owner): reload the documents, keep unsent writes.
  async function forgetDocs() {
    COLN.forEach(c => srv[c].clear()); cursor = null; views.clear(); st.fresh = false;
    await tx(['docs', 'kv'], 'readwrite', t => { t.objectStore('docs').clear(); t.objectStore('kv').delete('cursor'); }).catch(() => {});
    COLN.forEach(touch);
  }

  /* ---- what the app sees: server rows with the unsent writes on top ---- */
  function view(col) {
    let v = views.get(col); if (v) return v;
    v = new Map();
    for (const r of srv[col].values()) if (!r.deleted) v.set(r.id, r.data);
    for (const o of outbox) {
      if (o.col !== col) continue;
      if (o.op === 'set') v.set(o.id, o.data);
      else if (o.op === 'update') { if (v.has(o.id)) v.set(o.id, merge(v.get(o.id), o.data)); else if (col === 'meta') v.set(o.id, o.data); }
      else v.delete(o.id);
    }
    views.set(col, v); return v;
  }
  const meta = col => ({ fromCache: !st.fresh, hasPendingWrites: outbox.some(o => o.col === col) });
  const colSnap = col => ({ docs: [...view(col)].map(([id, data]) => ({ id, exists: true, data: () => data })), metadata: meta(col) });
  const docSnap = (col, id) => { const d = view(col).get(id); return { id, exists: d !== undefined, data: () => d, metadata: meta(col) }; };
  function touch(col) { views.delete(col); dirty.add(col); if (emitQ) return; emitQ = true; Promise.resolve().then(fire); }
  function fire() {
    emitQ = false; const cols = [...dirty]; dirty.clear();
    for (const c of cols) {
      (colSubs.get(c) || []).forEach(f => { try { f(); } catch (e) { console.error(e); } });
      for (const [path, set] of docSubs) if (path.slice(0, path.indexOf('/')) === c) set.forEach(f => { try { f(); } catch (e) { console.error(e); } });
    }
  }
  const sub = (map, key, f) => { let s = map.get(key); if (!s) map.set(key, s = new Set()); s.add(f); setTimeout(f, 0); return () => s.delete(f); };
  const mkId = () => { const a = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789', r = crypto.getRandomValues(new Uint8Array(20)); let s = ''; for (const b of r) s += a[b % 62]; return s; };
  const docRef = (col, id) => ({ id, path: col + '/' + id,
    get: () => Promise.resolve(docSnap(col, id)),
    set: data => write('set', col, id, data), update: data => write('update', col, id, data), delete: () => write('delete', col, id, null),
    onSnapshot: next => sub(docSubs, col + '/' + id, () => next(docSnap(col, id))) });
  const db = {
    doc: p => { const i = p.indexOf('/'); return docRef(p.slice(0, i), p.slice(i + 1)); },
    collection: col => ({ path: col, doc: id => docRef(col, id || mkId()), onSnapshot: next => sub(colSubs, col, () => next(colSnap(col))) }),
  };

  /* ---- writes: outbox first, server when possible ---- */
  let lastMs = 0, seqN = 0;
  const nextSeq = () => { lastMs = Math.max(lastMs, Date.now()); return lastMs.toString(36).padStart(9, '0') + '-' + TAB + '-' + (seqN++).toString(36).padStart(6, '0'); };
  function write(op, col, id, data) {
    if (!srv[col] || id == null || id === '') return Promise.reject({ code: 'invalid_argument', message: 'Unknown document ' + col + '/' + id });
    const o = { seq: nextSeq(), col, id: String(id), op, data: data == null ? null : clone(data) };
    outbox.push(o); inflight.add(o.seq); touch(col); notify();
    return tx(['outbox'], 'readwrite', t => { t.objectStore('outbox').put(o, o.seq); }).catch(() => {}).then(() => { inflight.delete(o.seq); ping(); kick(0); });
  }
  let bc = null;
  try { if ('BroadcastChannel' in window) { bc = new BroadcastChannel('gsd-list'); bc.onmessage = e => { const m = e.data || {}; if (m.from === TAB) return; if (m.bye) { location.reload(); return; } if (m.rows) applyRows(m.rows); reloadOutbox(); }; } } catch (e) { bc = null; }
  const ping = rows => { if (bc) try { bc.postMessage({ from: TAB, rows: rows || null }); } catch (e) { /* ignore */ } };
  async function reloadOutbox() {
    if (!idb) return;
    const list = await idbAll('outbox'), have = new Set(list.map(o => o.seq)), cols = new Set(outbox.map(o => o.col));
    outbox = [...list, ...outbox.filter(o => !have.has(o.seq) && inflight.has(o.seq))].sort(bySeq);
    outbox.forEach(o => cols.add(o.col)); cols.forEach(touch); notify();
  }
  function applyRows(rows, fromPull) {
    const put = [];
    for (const r of rows || []) {
      if (!r || !srv[r.col] || r.id == null || !tsNum(r.updated_at)) continue;
      const cur = srv[r.col].get(r.id);
      if (cur && tsNum(cur.updated_at) > tsNum(r.updated_at)) continue;          // we already hold something newer
      const row = { col: r.col, id: r.id, data: r.deleted ? null : r.data, deleted: !!r.deleted, updated_at: r.updated_at };
      if (!row.deleted && !isObj(row.data)) continue;
      srv[r.col].set(r.id, row); put.push(row); touch(r.col);
      if (fromPull && (!cursor || tsNum(r.updated_at) > tsNum(cursor))) cursor = r.updated_at;
    }
    if (put.length || fromPull) tx(['docs', 'kv'], 'readwrite', t => { const s = t.objectStore('docs'); put.forEach(r => s.put(r, r.col + '/' + r.id)); if (fromPull && cursor) t.objectStore('kv').put(cursor, 'cursor'); }).catch(() => {});
  }
  let flushing = false, retryT = null, backoff = 0;
  function kick(ms) { clearTimeout(retryT); retryT = setTimeout(flush, ms || 0); }
  const withLock = (name, fn) => (navigator.locks && navigator.locks.request ? navigator.locks.request(name, fn) : fn());
  const transient = e => !e || !e.status || e.status >= 500 || e.status === 408 || e.status === 429 || e.status === 401;
  async function flush() {
    if (flushing || !client || !uidNow || !outbox.length) return;
    flushing = true; st.syncing = true; notify();
    try {
      await withLock('gsd-list-flush', async () => {
        for (;;) {
          const list = idb ? (await idbAll('outbox')).sort(bySeq) : outbox.filter(o => !inflight.has(o.seq));
          if (!list.length) break;
          const batch = list.slice(0, 40);
          const { data, error, status } = await client.rpc('gsd_apply', { ops: batch.map(o => ({ op: o.op === 'delete' ? 'remove' : o.op, col: o.col, id: o.id, data: o.data })) });
          if (error) throw Object.assign(new Error(error.message || 'The server did not accept the change.'), { status: status || 0, code: error.code });
          const rows = (data && data.rows) || [], seqs = new Set(batch.map(o => o.seq));
          await tx(['outbox'], 'readwrite', t => { const s = t.objectStore('outbox'); batch.forEach(o => s.delete(o.seq)); }).catch(() => {});
          outbox = outbox.filter(o => !seqs.has(o.seq));
          applyRows(rows); batch.forEach(o => touch(o.col)); ping(rows);
          const bad = (data && data.rejected) || [];
          if (bad.length) hooks.toast(bad.length === 1 ? 'One change could not be saved and was undone.' : bad.length + ' changes could not be saved and were undone.');
          st.lastSync = Date.now(); notify();
        }
      });
      backoff = 0; st.error = null;
    } catch (e) {
      st.error = transient(e) ? null : (e.message || 'The server did not accept a change.');
      backoff = Math.min(backoff ? backoff * 2 : 2000, 60000); kick(backoff);
    } finally { flushing = false; st.syncing = false; notify(); }
  }

  /* ---- reads: one full load, then only what changed, plus live updates ---- */
  let pulling = null, pullAgain = false, seenLive = null;      // seenLive: documents that changed live while a full load was running
  function pull() {
    if (pulling) { pullAgain = true; return pulling; }
    pulling = doPull().catch(e => { seenLive = null; if (!transient(e)) st.error = e.message || 'Could not load your tasks.'; })
      .then(() => { pulling = null; notify(); if (pullAgain) { pullAgain = false; return pull(); } });
    return pulling;
  }
  async function doPull() {
    if (!client || !uidNow) return;
    const full = !cursor, since = full ? null : new Date(tsMs(cursor) - 60000).toISOString(), got = [];
    if (full) seenLive = new Set();
    for (let from = 0, total = null; ;) {
      let q = client.from('docs').select('col,id,data,deleted,updated_at', { count: 'exact' }).order('updated_at', { ascending: true }).order('col', { ascending: true }).order('id', { ascending: true }).range(from, from + 499);
      q = full ? q.eq('deleted', false) : q.gt('updated_at', since);
      const { data, error, status, count } = await q;
      if (error) throw Object.assign(new Error(error.message || 'Could not load your tasks.'), { status: status || 0 });
      if (total == null) total = count == null ? null : count;
      got.push(...(data || [])); from += (data || []).length;
      if (!data || !data.length || (total != null ? from >= total : data.length < 500)) break;
    }
    if (full) {                       // a first load is the whole truth: forget rows the server no longer has
      const keep = new Set(got.map(r => r.col + '/' + r.id)), gone = [];
      for (const c of COLN) for (const id of [...srv[c].keys()]) if (!keep.has(c + '/' + id) && !seenLive.has(c + '/' + id)) { srv[c].delete(id); gone.push(c + '/' + id); touch(c); }
      seenLive = null;
      if (gone.length) tx(['docs'], 'readwrite', t => { const s = t.objectStore('docs'); gone.forEach(k => s.delete(k)); }).catch(() => {});
    }
    applyRows(got, true);
    if (!cursor && !got.length) { cursor = new Date(Date.now() - 300000).toISOString(); kvSet('cursor', cursor); }
    const first = !st.fresh; st.fresh = true; st.lastSync = Date.now(); st.error = null;
    if (first) COLN.forEach(touch);
  }
  function listen() {
    if (chan || !client) return;
    chan = client.channel('gsd-docs').on('postgres_changes', { event: '*', schema: 'public', table: 'docs' }, p => {
      const r = p && p.new, o = p && p.old;
      if (p && p.eventType === 'DELETE' && o && srv[o.col] && o.id != null) { srv[o.col].delete(o.id); tx(['docs'], 'readwrite', t => { t.objectStore('docs').delete(o.col + '/' + o.id); }).catch(() => {}); touch(o.col); }
      else if (r && srv[r.col] && r.id != null && tsNum(r.updated_at) && (r.deleted || isObj(r.data))) { if (seenLive) seenLive.add(r.col + '/' + r.id); applyRows([r]); }
      else pull();
    }).subscribe(s => { const live = s === 'SUBSCRIBED'; if (live !== st.live) { st.live = live; notify(); } if (live) { pull(); kick(0); } });
  }
  function unlisten() { if (chan && client) { try { client.removeChannel(chan); } catch (e) { /* ignore */ } } chan = null; st.live = false; }

  /* ---- sign-in ---- */
  const nice = e => {
    const m = (e && e.message) || '', s = e && e.status;
    if (/invalid login credentials/i.test(m)) return 'Wrong email or password.';
    if (/failed to fetch|networkerror|load failed|network request failed/i.test(m) || s === 0) return 'No connection. Try again when you are online.';
    if (s === 429 || /rate limit|too many/i.test(m)) return 'Too many tries. Wait a minute, then try again.';
    if (/email not confirmed/i.test(m)) return 'This account is not confirmed yet. Ask Claude to check the app setup.';
    return m || 'Something went wrong. Try again.';
  };
  const fail = e => { throw new Error(nice(e)); };
  async function onAuth(event, session) {
    if (session && session.user) {
      const id = session.user.id;
      if (uidNow === id) return;
      const cached = await kvGet('uid');
      if (cached && cached !== id) await forgetDocs();
      await kvSet('uid', id); await kvSet('email', session.user.email || '');
      if (!cacheLoaded) await loadCache();
      uidNow = id; st.email = session.user.email || ''; st.auth = 'in'; st.error = null; notify();
      listen(); pull(); kick(0);
    } else if (event === 'SIGNED_OUT') {
      uidNow = null; unlisten();
      if (!signingOut) { st.auth = 'out'; notify(); checkSetup(); }
    }
  }
  function checkSetup() {
    if (!client) return Promise.resolve();
    return client.rpc('gsd_setup_state').then(({ data, error }) => { if (!error && data) { st.owner = !!data.owner; st.open = !!data.open; notify(); } }, () => {});
  }
  async function start(h) {
    hooks = { ...hooks, ...h };
    // One-time setup link (…/#setup=CODE): keep the code in memory and take it out of the address.
    const takeCode = () => {
      const m = /^#setup=([A-Za-z0-9_-]{16,200})$/.exec(location.hash || ''); if (!m) return false;
      st.setupCode = m[1]; try { history.replaceState(null, '', location.pathname + location.search + '#today'); } catch (e) { location.hash = 'today'; }
      return true;
    };
    takeCode();
    window.addEventListener('hashchange', () => { if (takeCode()) { notify(); checkSetup(); } });
    idb = await idbOpen();
    const cachedUid = await kvGet('uid');
    if (cachedUid) { await loadCache(); st.email = (await kvGet('email')) || ''; st.auth = 'in'; notify(); }     // saved tasks show at once, also offline
    if (!st.configured || !window.supabase || !window.supabase.createClient) { if (!cachedUid) { st.auth = 'out'; notify(); } return; }
    client = window.supabase.createClient(CFG.url, CFG.key, { auth: { persistSession: true, autoRefreshToken: true, detectSessionInUrl: false, storageKey: 'gsd.auth' } });
    client.auth.onAuthStateChange((event, session) => { setTimeout(() => onAuth(event, session), 0); });
    let res; try { res = await client.auth.getSession(); } catch (e) { res = { data: { session: null }, error: e }; }
    const session = res && res.data && res.data.session, err = res && res.error;
    if (session) await onAuth('INITIAL_SESSION', session);
    else if (!(cachedUid && err && /fetch|network|retry/i.test((err.name || '') + ' ' + (err.message || '')))) { st.auth = 'out'; notify(); checkSetup(); }
    window.addEventListener('online', () => { st.online = true; notify(); pull(); kick(0); });
    window.addEventListener('offline', () => { st.online = false; notify(); });
    document.addEventListener('visibilitychange', () => { if (!document.hidden) { pull(); kick(0); } });
    setInterval(() => { if (!document.hidden && navigator.onLine !== false) { pull(); kick(0); } }, 180000);
  }
  async function signIn(email, password) {
    if (!client) throw new Error('This copy of the app is not connected to a database yet.');
    const { data, error } = await client.auth.signInWithPassword({ email: String(email || '').trim(), password }).catch(e => ({ error: e }));
    if (error) fail(error);
    if (data && data.session) await onAuth('SIGNED_IN', data.session);
  }
  async function claim(email, password) {
    if (!client) throw new Error('This copy of the app is not connected to a database yet.');
    const { error, status } = await client.rpc('gsd_claim_owner', { p_email: String(email || '').trim(), p_password: password, p_code: st.setupCode }).then(r => r, e => ({ error: e }));
    if (error) fail(Object.assign(error, { status }));
    st.setupCode = null; st.owner = true; st.open = false;
    await signIn(email, password);
  }
  async function signOut() {
    signingOut = true;
    try { if (client) await client.auth.signOut({ scope: 'local' }); } catch (e) { /* ignore */ }
    await wipe();
    if (bc) try { bc.postMessage({ from: TAB, bye: true }); } catch (e) { /* ignore */ }
    location.reload();
  }
  async function changePassword(password) {
    if (!client || !uidNow) throw new Error('Go online and sign in first.');
    const { error } = await client.auth.updateUser({ password }).catch(e => ({ error: e }));
    if (error) fail(error);
  }

  /* ---- backup file ---- */
  function exportAll() {
    const docs = []; for (const c of COLN) for (const [id, data] of view(c)) docs.push({ col: c, id, data });
    return { app: 'GSD list', format: 1, exportedAt: new Date().toISOString(), docs };
  }
  /** Reads a backup made by exportAll (or by the Claude page). Adds or replaces documents by id; never deletes. */
  function importAll(file) {
    const docs = file && Array.isArray(file.docs) ? file.docs.filter(d => d && srv[d.col] && d.id != null && isObj(d.data)) : null;
    if (!docs) throw new Error('This file is not a GSD list backup.');
    docs.forEach(d => { write('set', d.col, String(d.id), d.data); });
    return docs.length;
  }
  return { start, db, signIn, claim, signOut, changePassword, checkSetup, exportAll, importAll, status: () => st, syncNow: () => { pull(); kick(0); }, kv: { get: kvGet, set: kvSet } };
})();

/* ===== Basics: Preact handles, dates, icons, Markdown ===== */
const { h, html, render, useState, useEffect, useLayoutEffect, useRef, useMemo, useCallback } = window.htmPreact;

const pad2 = n => String(n).padStart(2, '0');
const nowDate = () => (window.__YK_NOW__ ? new Date(window.__YK_NOW__) : new Date());
const ymd = d => d.getFullYear() + '-' + pad2(d.getMonth() + 1) + '-' + pad2(d.getDate());
const fromYmd = s => { const a = s.split('-').map(Number); return new Date(a[0], a[1] - 1, a[2], 12); };
const todayYmd = () => ymd(nowDate());
const nowHM = () => { const d = nowDate(); return pad2(d.getHours()) + ':' + pad2(d.getMinutes()); };
const nowIso = () => nowDate().toISOString();
const addDays = (s, n) => { const d = fromYmd(s); d.setDate(d.getDate() + n); return ymd(d); };
const diffDays = (a, b) => Math.round((fromYmd(a) - fromYmd(b)) / 86400000);
const MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
const MONL = ['January', 'February', 'March', 'April', 'May', 'June', 'July', 'August', 'September', 'October', 'November', 'December'];
const WDN = ['Sunday', 'Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday'];
const WD3 = ['Sun', 'Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat'];
const cx = (...a) => a.filter(Boolean).join(' ');
const stop = e => e.stopPropagation();
const isPhone = () => window.matchMedia('(max-width:750px)').matches;
const isTouch = () => window.matchMedia('(pointer:coarse)').matches;     // fingers, not a mouse: putting the cursor into a text field would raise the on-screen keyboard
const uid = () => Date.now().toString(36) + Math.random().toString(36).slice(2, 8);
const clip = (s, n) => (s.length > n ? s.slice(0, n - 1) + '…' : s);
const ls = {
  get(k, d) { try { const v = localStorage.getItem('yk.' + k); return v == null ? d : JSON.parse(v); } catch (e) { return d; } },
  set(k, v) { try { localStorage.setItem('yk.' + k, JSON.stringify(v)); } catch (e) { /* storage can be blocked */ } },
};

const COLORS = { berry_red: '#b8255f', red: '#dc4c3e', orange: '#c77100', yellow: '#b29104', olive_green: '#949c31', lime_green: '#65a33a', green: '#369307', mint_green: '#42a393', teal: '#148fad', sky_blue: '#319dc0', light_blue: '#6988a4', blue: '#4180ff', grape: '#692ec2', violet: '#ca3fee', lavender: '#a4698c', magenta: '#e05095', salmon: '#c9766f', charcoal: '#808080', grey: '#999999', taupe: '#8f7a69' };
const COLOR_NAMES = { berry_red: 'Berry red', red: 'Red', orange: 'Orange', yellow: 'Yellow', olive_green: 'Olive green', lime_green: 'Lime green', green: 'Green', mint_green: 'Mint green', teal: 'Teal', sky_blue: 'Sky blue', light_blue: 'Light blue', blue: 'Blue', grape: 'Grape', violet: 'Violet', lavender: 'Lavender', magenta: 'Magenta', salmon: 'Salmon', charcoal: 'Charcoal', grey: 'Grey', taupe: 'Taupe' };
const colorOf = c => COLORS[c] || COLORS.charcoal;

/* ---- icons (24px grid, drawn for this app) ---- */
const ICONS = {
  plus: '<path d="M12 5.5v13M5.5 12h13" stroke-width="1.8"/>',
  search: '<circle cx="11" cy="11" r="6"/><path d="m15.5 15.5 4 4"/>',
  inbox: '<path d="M4.5 13.5 6.6 6.4a1 1 0 0 1 1-.7h8.8a1 1 0 0 1 1 .7l2.1 7.1V17a1.5 1.5 0 0 1-1.5 1.5H6A1.5 1.5 0 0 1 4.5 17z"/><path d="M4.5 13.5H9a3 3 0 0 0 6 0h4.5"/>',
  upcoming: '<rect x="4.5" y="5.5" width="15" height="14" rx="2"/><path d="M4.5 9.5h15M8.5 3.5v3M15.5 3.5v3"/><path d="M8.5 13h.01M12 13h.01M15.5 13h.01M8.5 16.2h.01M12 16.2h.01" stroke-width="2"/>',
  filters: '<rect x="4.5" y="4.5" width="6" height="6" rx="1.5"/><rect x="13.5" y="4.5" width="6" height="6" rx="1.5"/><rect x="4.5" y="13.5" width="6" height="6" rx="1.5"/><rect x="13.5" y="13.5" width="6" height="6" rx="1.5"/>',
  matrix: '<rect x="4.5" y="4.5" width="6.5" height="6.5" rx="1.5" fill="currentColor"/><rect x="13" y="4.5" width="6.5" height="6.5" rx="1.5"/><rect x="4.5" y="13" width="6.5" height="6.5" rx="1.5"/><rect x="13" y="13" width="6.5" height="6.5" rx="1.5"/>',
  done: '<circle cx="12" cy="12" r="7.5"/><path d="m8.6 12.2 2.3 2.3 4.5-4.8"/>',
  check: '<path d="m5 12.5 4.5 4.5L19 7.5" stroke-width="2.4"/>',
  down: '<path d="m7 10 5 5 5-5"/>', right: '<path d="m10 7 5 5-5 5"/>', left: '<path d="m14 7-5 5 5 5"/>', up: '<path d="m7 14 5-5 5 5"/>',
  close: '<path d="m6.5 6.5 11 11M17.5 6.5l-11 11"/>',
  more: '<path d="M6 12h.01M12 12h.01M18 12h.01" stroke-width="2.6"/>',
  side: '<rect x="4" y="5" width="16" height="14" rx="2.5"/><path d="M10 5v14"/>',
  menu: '<path d="M4.5 7h15M4.5 12h15M4.5 17h15"/>',
  bell: '<path d="M7 10a5 5 0 0 1 10 0c0 4 1.5 5 1.5 6h-13C5.5 15 7 14 7 10z"/><path d="M10 18.5a2 2 0 0 0 4 0"/>',
  cal: '<rect x="4.5" y="5.5" width="15" height="14" rx="2"/><path d="M4.5 9.5h15M8.5 3.5v3M15.5 3.5v3"/>',
  flag: '<path d="M6 20V5.5s1.5-1 4-1 4 1.6 6 1.6 2.5-.6 2.5-.6v8s-.8.6-2.5.6-3.5-1.6-6-1.6-4 1-4 1"/>',
  flagf: '<path d="M6 20V5.5s1.5-1 4-1 4 1.6 6 1.6 2.5-.6 2.5-.6v8s-.8.6-2.5.6-3.5-1.6-6-1.6-4 1-4 1" fill="currentColor"/>',
  tag: '<path d="M4.5 12.3V6a1.5 1.5 0 0 1 1.5-1.5h6.3a1.5 1.5 0 0 1 1 .4l6 6a1.5 1.5 0 0 1 0 2.2l-6.2 6.2a1.5 1.5 0 0 1-2.2 0l-6-6a1.5 1.5 0 0 1-.4-1z"/><circle cx="8.6" cy="8.6" r="1.2" fill="currentColor" stroke="none"/>',
  comment: '<path d="M5 6.5A1.5 1.5 0 0 1 6.5 5h11A1.5 1.5 0 0 1 19 6.5v8a1.5 1.5 0 0 1-1.5 1.5H11l-4 3.2V16h-.5A1.5 1.5 0 0 1 5 14.500z"/>',
  sub: '<path d="M7 5v7a3 3 0 0 0 3 3h7"/><circle cx="7" cy="5" r="1.6"/><circle cx="18.5" cy="15" r="1.6"/>',
  repeat: '<path d="M5.5 11.5a6.5 6.5 0 0 1 11.3-4.2L18.500 9"/><path d="M18.5 5v4h-4"/><path d="M18.5 12.5a6.5 6.5 0 0 1-11.3 4.2L5.5 15"/><path d="M5.5 19v-4h4"/>',
  edit: '<path d="m5 19 .8-3.6L15.900 5.300a1.5 1.5 0 0 1 2.100 0l.7.7a1.5 1.5 0 0 1 0 2.100L8.600 18.200z"/><path d="m14.500 6.700 2.800 2.800"/>',
  trash: '<path d="M5.5 7.5h13M10 7.500V5.500h4v2M7 7.500l.7 10.600a1.500 1.500 0 0 0 1.500 1.400h5.600a1.500 1.500 0 0 0 1.500-1.400L17 7.500"/>',
  sliders: '<path d="M5 8h8M17 8h2M5 16h2M11 16h8"/><circle cx="15" cy="8" r="2"/><circle cx="9" cy="16" r="2"/>',
  wave: '<path d="M5 10v4M8.500 7v10M12 4.500v15M15.500 8v8M19 10.500v3" stroke-width="1.800"/>',
  target: '<circle cx="12" cy="12" r="7.500"/><circle cx="12" cy="12" r="3.500"/><circle cx="12" cy="12" r=".6" fill="currentColor"/>',
  clock: '<circle cx="12" cy="12" r="7.500"/><path d="M12 8v4.300l2.800 1.700"/>',
  sun: '<circle cx="12" cy="12" r="3.500"/><path d="M12 4v1.800M12 18.200V20M4 12h1.800M18.200 12H20M6.300 6.300l1.300 1.300M16.400 16.400l1.300 1.300M6.300 17.700l1.300-1.300M16.400 7.600l1.300-1.300"/>',
  sofa: '<path d="M6.500 11V8.500a2 2 0 0 1 2-2h7a2 2 0 0 1 2 2V11"/><path d="M4.500 13a1.500 1.500 0 0 1 3 0v1.500h9V13a1.500 1.500 0 0 1 3 0v4h-15zM6.500 17v1.500M17.500 17v1.500"/>',
  nextwk: '<rect x="4.500" y="5.500" width="15" height="14" rx="2"/><path d="M4.500 9.500h15M8.500 3.500v3M15.500 3.500v3M9 14.500h6M12.800 12.300l2.200 2.200-2.200 2.200"/>',
  nodate: '<circle cx="12" cy="12" r="7.500"/><path d="m6.800 17.200 10.400-10.400"/>',
  grip: '<path d="M9.500 7h.01M14.500 7h.01M9.500 12h.01M14.500 12h.01M9.500 17h.01M14.500 17h.01" stroke-width="2.400"/>',
  list: '<path d="M9 7h10M9 12h10M9 17h10"/><path d="M5 7h.01M5 12h.01M5 17h.01" stroke-width="2.400"/>',
  board: '<rect x="4.500" y="5" width="6" height="14" rx="1.500"/><rect x="13.500" y="5" width="6" height="9" rx="1.500"/>',
  spark: '<path d="M12 4.500 13.600 10l5.400 2-5.400 2L12 19.500 10.400 14 5 12l5.400-2z"/>',
  gear: '<circle cx="12" cy="12" r="2.800"/><path d="M12 4.500v2M12 17.500v2M4.500 12h2M17.500 12h2M6.700 6.700l1.400 1.400M15.900 15.900l1.400 1.400M6.700 17.300l1.400-1.400M15.900 8.100l1.400-1.400"/>',
  sync: '<path d="M18.500 8.500A7 7 0 0 0 6 9.500M5.500 15.500a7 7 0 0 0 12.500-1"/><path d="M18.800 5v3.800H15M5.200 19v-3.800H9"/>',
  desc: '<path d="M5 7.500h14M5 12h14M5 16.500h8"/>',
  move: '<path d="M5 12h13M14 8l4 4-4 4"/><path d="M5 6v12"/>',
  copy: '<rect x="8.500" y="8.500" width="11" height="11" rx="2"/><path d="M15.500 8.500V6.500a2 2 0 0 0-2-2h-7a2 2 0 0 0-2 2v7a2 2 0 0 0 2 2h2"/>',
  link: '<path d="M10.500 13.500a3.500 3.500 0 0 0 5 0l3-3a3.500 3.500 0 0 0-5-5l-1 1"/><path d="M13.500 10.500a3.500 3.500 0 0 0-5 0l-3 3a3.500 3.500 0 0 0 5 5l1-1"/>',
  star: '<path d="m12 4.800 2.200 4.600 5 .7-3.600 3.500.9 5-4.500-2.400-4.500 2.400.9-5L4.800 10.100l5-.7z"/>',
  starf: '<path d="m12 4.800 2.200 4.600 5 .7-3.600 3.500.9 5-4.500-2.400-4.500 2.400.9-5L4.800 10.100l5-.7z" fill="currentColor"/>',
  lock: '<rect x="6.500" y="11" width="11" height="8" rx="1.800"/><path d="M9 11V8.500a3 3 0 0 1 6 0V11"/>',
  help: '<circle cx="12" cy="12" r="7.500"/><path d="M9.800 9.800a2.300 2.300 0 1 1 3.300 2.100c-.7.400-1.100.9-1.100 1.600"/><path d="M12 16.300h.01" stroke-width="2"/>',
  drop: '<path d="M12 4.500s5.500 5.600 5.500 9.300a5.500 5.500 0 0 1-11 0C6.500 10.100 12 4.500 12 4.500z"/>',
  fire: '<path d="M12 4s4.500 3.600 4.500 8.500a4.500 4.500 0 0 1-9 0c0-1.500.6-2.600 1.300-3.300.3 1.100.9 1.700 1.500 1.700C10.300 8.500 12 7 12 4z"/>',
  person: '<circle cx="12" cy="8.500" r="3"/><path d="M5.500 19a6.500 6.500 0 0 1 13 0"/>',
  bin: '<rect x="6" y="7.500" width="12" height="12" rx="1.500"/><path d="M4.500 7.500h15M10 4.500h4"/>',
  arrow: '<path d="M5 12h14M13 6l6 6-6 6"/>',
  expand: '<path d="M14 5h5v5M19 5l-6 6M10 19H5v-5M5 19l6-6"/>',
  shrink: '<path d="M19 10h-5V5M14 10l5-5M5 14h5v5M10 14l-5 5"/>',
  notneeded: '<circle cx="12" cy="12" r="7.500"/><path d="m9.300 9.300 5.400 5.400M14.700 9.300l-5.400 5.400"/>',
  cross: '<path d="m7 7 10 10M17 7 7 17" stroke-width="2.400"/>',
  undo: '<path d="M8 8.500h6.500a4.500 4.500 0 0 1 0 9H8"/><path d="m11 5.500-3 3 3 3"/>',
};
function Ic({ n, s = 24, style }) {
  return html`<svg width=${s} height=${s} viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true" style=${style} dangerouslySetInnerHTML=${{ __html: ICONS[n] || '' }}></svg>`;
}
function TodayIcon({ s = 24 }) {
  const d = nowDate().getDate();
  return html`<svg width=${s} height=${s} viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linejoin="round" aria-hidden="true">
    <rect x="4.500" y="5.500" width="15" height="14" rx="2"/><path d="M4.500 9.500h15" /><text x="12" y="17" text-anchor="middle" font-size="7.500" font-weight="700" fill="currentColor" stroke="none" font-family="inherit">${d}</text></svg>`;
}
const Hash = ({ color, s = 24 }) => html`<span class="hashc" style=${{ color: colorOf(color), width: s + 'px', display: 'inline-grid', placeItems: 'center', height: s + 'px', flex: 'none' }} aria-hidden="true">#</span>`;

/* ---- Markdown (builds elements, never raw HTML) ---- */
const MD_SRC = '(`[^`\\n]+`)|\\[([^\\]\\n]+)\\]\\(((?:https?:\\/\\/|mailto:)[^\\s)]+)\\)|\\*\\*([^*\\n]+?)\\*\\*|~~([^~\\n]+?)~~|\\*([^*\\s][^*\\n]*?)\\*|(https?:\\/\\/[^\\s<>]+)';
function mdInline(src) {
  const out = [], re = new RegExp(MD_SRC, 'g'); let last = 0, m; src = String(src == null ? '' : src);
  while ((m = re.exec(src))) {
    if (m.index > last) out.push(src.slice(last, m.index));
    if (m[1]) out.push(html`<code>${m[1].slice(1, -1)}</code>`);
    else if (m[2]) out.push(html`<a href=${m[3]} target="_blank" rel="noopener noreferrer" onClick=${stop}>${mdInline(m[2])}</a>`);
    else if (m[4]) out.push(html`<b>${mdInline(m[4])}</b>`);
    else if (m[5]) out.push(html`<s>${mdInline(m[5])}</s>`);
    else if (m[6]) out.push(html`<i>${mdInline(m[6])}</i>`);
    else if (m[7]) {
      let u = m[7]; const t = /[.,;:!?'"\])）」】。、]+$/.exec(u);
      if (t) { u = u.slice(0, -t[0].length); re.lastIndex -= t[0].length; }
      out.push(html`<a href=${u} target="_blank" rel="noopener noreferrer" onClick=${stop}>${u}</a>`);
    }
    last = re.lastIndex;
  }
  if (last < src.length) out.push(src.slice(last));
  return out;
}
function mdBlocks(src) {
  const lines = String(src || '').replace(/\r/g, '').split('\n'), out = []; let i = 0, para = [];
  const flush = () => {
    if (!para.length) return; const kids = [];
    para.forEach((l, k) => { if (k) kids.push(html`<br/>`); kids.push(...mdInline(l)); });
    out.push(html`<p>${kids}</p>`); para = [];
  };
  while (i < lines.length) {
    const l = lines[i];
    if (/^\s*```/.test(l)) { flush(); const buf = []; i++; while (i < lines.length && !/^\s*```/.test(lines[i])) buf.push(lines[i++]); i++; out.push(html`<pre>${buf.join('\n')}</pre>`); continue; }
    const UL = /^\s*[-*•]\s+(.*)$/, OL = /^\s*(\d+)[.)]\s+(.*)$/, ul = UL.exec(l), ol = OL.exec(l);
    if (ul || ol) {
      flush(); const items = [], ordered = !ul;
      while (i < lines.length) { const a = (ordered ? OL : UL).exec(lines[i]); if (!a) break; items.push(html`<li>${mdInline(ordered ? a[2] : a[1])}</li>`); i++; }
      out.push(ordered ? html`<ol start=${+ol[1]}>${items}</ol>` : html`<ul>${items}</ul>`); continue;
    }
    if (!l.trim()) { flush(); i++; continue; }
    para.push(l); i++;
  }
  flush(); return out;
}
const Md = ({ text }) => html`<div class="md">${mdBlocks(text)}</div>`;
const firstLine = s => { const l = String(s || '').split('\n').find(x => x.trim()) || ''; return l.length > 260 ? l.slice(0, 260) : l; };
const isHeading = t => /^\*\s/.test(t.content || '');
const titleOf = t => (isHeading(t) ? t.content.replace(/^\*\s+/, '') : t.content || '');

/* ---- due date display ---- */
function fmtDay(s, st, withYear) {
  const d = fromYmd(s), y = d.getFullYear() !== nowDate().getFullYear() || withYear ? ' ' + d.getFullYear() : '';
  return (st && st.dateFormat === 'MDY' ? MON[d.getMonth()] + ' ' + d.getDate() : d.getDate() + ' ' + MON[d.getMonth()]) + y;
}
function dueInfo(due, st) {
  if (!due || !due.date) return null;
  const today = todayYmd(), n = diffDays(due.date, today);
  let cls = n < 0 ? 'over' : n === 0 ? 'today' : n === 1 ? 'tom' : n < 7 ? 'week' : 'later';
  if (n === 0 && due.time && due.time < nowHM()) cls = 'over';
  let text = n === 0 ? 'Today' : n === 1 ? 'Tomorrow' : n === -1 ? 'Yesterday' : n > 1 && n < 7 ? WDN[fromYmd(due.date).getDay()] : fmtDay(due.date, st);
  if (due.time) text += ' ' + due.time;
  return { text, cls, n };
}
const dayHeader = (s, st) => {
  const n = diffDays(s, todayYmd()), w = WDN[fromYmd(s).getDay()];
  return [fmtDay(s, st), n === 0 ? 'Today' : n === 1 ? 'Tomorrow' : null, w].filter(Boolean).join(' ‧ ');
};
const fmtDur = m => (m >= 60 ? (m % 60 ? Math.floor(m / 60) + 'h ' + (m % 60) + 'm' : m / 60 + 'h') : m + 'm');
const fmtStamp = iso => { const d = new Date(iso); return isNaN(d) ? '' : d.getDate() + ' ' + MON[d.getMonth()] + (d.getFullYear() !== nowDate().getFullYear() ? ' ' + d.getFullYear() : '') + ' ' + pad2(d.getHours()) + ':' + pad2(d.getMinutes()); };

/* ===== Natural-language dates and recurrence (self-contained; also loaded by the Node tests) ===== */
const DateNL = (() => {
  const pad = n => String(n).padStart(2, '0');
  const mk = (y, m, d) => new Date(y, m - 1, d, 12);
  const fmt = d => d.getFullYear() + '-' + pad(d.getMonth() + 1) + '-' + pad(d.getDate());
  const un = s => { const a = s.split('-').map(Number); return mk(a[0], a[1], a[2]); };
  const add = (s, n) => { const d = un(s); d.setDate(d.getDate() + n); return fmt(d); };
  const dim = (y, m) => new Date(y, m, 0).getDate();
  const valid = (y, m, d) => m >= 1 && m <= 12 && d >= 1 && d <= dim(y, m);

  const WD = { sun: 0, sunday: 0, mon: 1, monday: 1, tue: 2, tues: 2, tuesday: 2, wed: 3, weds: 3, wednesday: 3, thu: 4, thur: 4, thurs: 4, thursday: 4, fri: 5, friday: 5, sat: 6, saturday: 6 };
  const MO = { jan: 1, january: 1, feb: 2, february: 2, mar: 3, march: 3, apr: 4, april: 4, may: 5, jun: 6, june: 6, jul: 7, july: 7, aug: 8, august: 8, sep: 9, sept: 9, september: 9, oct: 10, october: 10, nov: 11, november: 11, dec: 12, december: 12 };
  const JWD = { '日': 0, '月': 1, '火': 2, '水': 3, '木': 4, '金': 5, '土': 6 };
  const NUMW = { a: 1, an: 1, one: 1, two: 2, three: 3, four: 4, five: 5, six: 6, seven: 7, eight: 8, nine: 9, ten: 10, eleven: 11, twelve: 12 };
  const ORD = { first: 1, '1st': 1, second: 2, '2nd': 2, third: 3, '3rd': 3, fourth: 4, '4th': 4, fifth: 5, '5th': 5, last: -1 };
  const POD = { morning: '09:00', afternoon: '12:00', evening: '19:00', night: '22:00' };
  const wdS = 'sunday|sun|monday|mon|tuesday|tues|tue|wednesday|weds|wed|thursday|thurs|thur|thu|friday|fri|saturday|sat';
  const moS = 'january|jan|february|feb|march|mar|april|apr|may|june|jun|july|jul|august|aug|september|sept|sep|october|oct|november|nov|december|dec';
  const numS = '\\d+|an?|one|two|three|four|five|six|seven|eight|nine|ten|eleven|twelve';
  const ordS = 'first|1st|second|2nd|third|3rd|fourth|4th|fifth|5th|last';
  const B = '(?![a-z0-9])';                       // right boundary for latin tokens
  const rx = src => new RegExp(src, 'iy');
  const at = (re, s, i) => { re.lastIndex = i; return re.exec(s); };
  const num = w => /^\d+$/.test(w) ? parseInt(w, 10) : (NUMW[w.toLowerCase()] || 1);
  const isAN = c => !!c && /[a-z0-9]/i.test(c);

  /* ---- time ---- */
  const T12 = rx('(?:at\\s+|@\\s*)?(\\d{1,2})(?:[:.]([0-5]\\d))?\\s*(a\\.?m\\.?|p\\.?m\\.?)' + B);
  const T24 = rx('(?:at\\s+|@\\s*)?([01]?\\d|2[0-3]):([0-5]\\d)(?![\\d:])');
  const TAT = rx('at\\s+(\\d{1,2})(?![\\d:.]|\\s*(?:a\\.?m|p\\.?m))' + B);
  const TNOON = rx('(?:at\\s+)?(noon|midnight)' + B);
  const TJP = rx('(午前|午後)?\\s*(\\d{1,2})時(?:(半)|([0-5]?\\d)分)?');
  const TPOD = rx('(?:in the\\s+|this\\s+)?(morning|afternoon|evening|night)' + B);
  const TPOD2 = rx('(?:in the|this)\\s+(morning|afternoon|evening|night)' + B);
  function pTime(s, i, bare) {
    let m;
    if ((m = at(T12, s, i))) {
      let h = +m[1]; const mi = m[2] ? +m[2] : 0; if (h < 1 || h > 12) return null;
      const pm = /p/i.test(m[3]); if (h === 12) h = pm ? 12 : 0; else if (pm) h += 12;
      return { end: T12.lastIndex, time: pad(h) + ':' + pad(mi) };
    }
    if ((m = at(T24, s, i))) return { end: T24.lastIndex, time: pad(+m[1]) + ':' + m[2] };
    if (bare && (m = at(TAT, s, i))) { let h = +m[1]; if (h > 23) return null; if (h >= 1 && h <= 6) h += 12; return { end: TAT.lastIndex, time: pad(h) + ':00' }; }
    if ((m = at(TNOON, s, i))) return { end: TNOON.lastIndex, time: m[1].toLowerCase() === 'noon' ? '12:00' : '00:00' };
    if ((m = at(TJP, s, i))) {
      let h = +m[2]; if (h > 24) return null; const mi = m[3] ? 30 : (m[4] ? +m[4] : 0);
      if (m[1] === '午後' && h < 12) h += 12; if (m[1] === '午前' && h === 12) h = 0; if (h === 24) h = 0;
      return { end: TJP.lastIndex, time: pad(h) + ':' + pad(mi) };
    }
    return null;
  }

  /* ---- single dates ---- */
  function nextMD(mo, d, today, o) {
    const t = un(today); let y = t.getFullYear();
    if (!valid(y, mo, Math.min(d, 28)) || d < 1 || d > 31) return null;
    for (let k = 0; k < 8; k++, y++) { if (valid(y, mo, d)) { const c = fmt(mk(y, mo, d)); if (c >= today) return c; } }
    return null;
  }
  function nextDom(d, today) {
    if (d < 1 || d > 31) return null; const t = un(today); let y = t.getFullYear(), mo = t.getMonth() + 1;
    for (let k = 0; k < 14; k++) { if (valid(y, mo, d)) { const c = fmt(mk(y, mo, d)); if (c >= today) return c; } mo++; if (mo > 12) { mo = 1; y++; } }
    return null;
  }
  function wdDate(wd, mod, today) {
    const cur = un(today).getDay();
    if (mod === 'next') { const toMon = ((8 - cur) % 7) || 7; return add(today, toMon + ((wd + 6) % 7)); }
    let delta = (wd - cur + 7) % 7; if (delta === 0) delta = 7;
    return add(today, delta);
  }
  function addMonths(s, n) { const d = un(s), day = d.getDate(); d.setDate(1); d.setMonth(d.getMonth() + n); d.setDate(Math.min(day, dim(d.getFullYear(), d.getMonth() + 1))); return fmt(d); }
  function yr(y) { y = +y; return y < 100 ? 2000 + y : y; }

  const D = [
    [rx('(\\d{4})[-/.](\\d{1,2})[-/.](\\d{1,2})(?!\\d)'), m => valid(+m[1], +m[2], +m[3]) ? fmt(mk(+m[1], +m[2], +m[3])) : null],
    [rx('(\\d{4})年\\s*(\\d{1,2})月\\s*(\\d{1,2})日'), m => valid(+m[1], +m[2], +m[3]) ? fmt(mk(+m[1], +m[2], +m[3])) : null],
    [rx('(\\d{1,2})月\\s*(\\d{1,2})日'), (m, o) => nextMD(+m[1], +m[2], o.today)],
    [rx('(\\d{1,3})\\s*日後'), (m, o) => add(o.today, +m[1])],
    [rx('(\\d{1,3})\\s*週間後'), (m, o) => add(o.today, 7 * +m[1])],
    [rx('(\\d{1,2})\\s*(?:ヶ|か|カ|ケ|ヵ)月後'), (m, o) => addMonths(o.today, +m[1])],
    [rx('(\\d{1,2})日(?![間後前目本々])'), (m, o) => nextDom(+m[1], o.today)],
    [rx('明後日|あさって'), (m, o) => add(o.today, 2)],
    [rx('今日|本日|きょう'), (m, o) => o.today],
    [rx('明日|あした'), (m, o) => add(o.today, 1)],
    [rx('昨日'), (m, o) => add(o.today, -1)],
    [rx('来週末'), (m, o) => add(wdDate(6, 'this0', o.today), 7)],
    [rx('今週末|週末'), (m, o) => { const c = un(o.today).getDay(); return add(o.today, (6 - c + 7) % 7); }],
    [rx('再来週'), (m, o) => add(wdDate(1, 'next', o.today), 7)],
    [rx('来週\\s*の?([月火水木金土日])曜?日?'), (m, o) => wdDate(JWD[m[1]], 'next', o.today)],
    [rx('来週'), (m, o) => wdDate(1, 'next', o.today)],
    [rx('来月'), (m, o) => { const t = un(o.today); return fmt(mk(t.getFullYear(), t.getMonth() + 2, 1)); }],
    [rx('来年'), (m, o) => (un(o.today).getFullYear() + 1) + '-01-01'],
    [rx('(?:今週\\s*の?)?([月火水木金土日])曜日?'), (m, o) => wdDate(JWD[m[1]], '', o.today)],
    [rx('(\\d{1,2})/(\\d{1,2})(?:/(\\d{4}|\\d{2}))?(?![\\d/])'), (m, o) => {
      let a = +m[1], b = +m[2], mo, d;
      if (a > 12 && b <= 12) { d = a; mo = b; } else if (b > 12 && a <= 12) { mo = a; d = b; } else if (o.dmy) { d = a; mo = b; } else { mo = a; d = b; }
      if (m[3]) return valid(yr(m[3]), mo, d) ? fmt(mk(yr(m[3]), mo, d)) : null;
      return nextMD(mo, d, o.today);
    }],
    [rx('(\\d{1,2})\\.(\\d{1,2})\\.(\\d{4})(?!\\d)'), m => valid(+m[3], +m[2], +m[1]) ? fmt(mk(+m[3], +m[2], +m[1])) : null],
    [rx('(' + moS + ')\\.?\\s+(\\d{1,2})(?:st|nd|rd|th)?(?![\\d:])(?:,?\\s+(\\d{4})(?![\\d:]))?' + B), (m, o) => {
      const mo = MO[m[1].toLowerCase()], d = +m[2];
      if (m[3]) return valid(+m[3], mo, d) ? fmt(mk(+m[3], mo, d)) : null;
      return nextMD(mo, d, o.today);
    }],
    [rx('(\\d{1,2})(?:st|nd|rd|th)?\\s+(?:of\\s+)?(' + moS + ')\\.?' + B + '(?:,?\\s+(\\d{4})(?![\\d:]))?'), (m, o) => {
      const mo = MO[m[2].toLowerCase()], d = +m[1];
      if (m[3]) return valid(+m[3], mo, d) ? fmt(mk(+m[3], mo, d)) : null;
      return nextMD(mo, d, o.today);
    }],
    [rx('day after tomorrow' + B), (m, o) => add(o.today, 2)],
    [rx('(?:today|tod)' + B), (m, o) => o.today],
    [rx('(?:tomorrow|tmrw|tmr|tom)' + B), (m, o) => add(o.today, 1)],
    [rx('yesterday' + B), (m, o) => add(o.today, -1)],
    [rx('next week' + B), (m, o) => wdDate(1, 'next', o.today)],
    [rx('next month' + B), (m, o) => { const t = un(o.today); return fmt(mk(t.getFullYear(), t.getMonth() + 2, 1)); }],
    [rx('next year' + B), (m, o) => (un(o.today).getFullYear() + 1) + '-01-01'],
    [rx('next weekend' + B), (m, o) => { const c = un(o.today).getDay(); return add(o.today, ((6 - c + 7) % 7) + 7); }],
    [rx('(?:this\\s+)?weekend' + B), (m, o) => { const c = un(o.today).getDay(); return add(o.today, (6 - c + 7) % 7); }],
    [rx('(?:end of (?:the\\s+)?month|eom)' + B), (m, o) => { const t = un(o.today); return fmt(mk(t.getFullYear(), t.getMonth() + 1, dim(t.getFullYear(), t.getMonth() + 1))); }],
    [rx('in\\s+(' + numS + ')\\s+(day|week|month|year)s?' + B), (m, o) => {
      const n = num(m[1]), u = m[2].toLowerCase();
      if (u === 'day') return add(o.today, n); if (u === 'week') return add(o.today, 7 * n);
      if (u === 'month') return addMonths(o.today, n); return addMonths(o.today, 12 * n);
    }],
    [rx('\\+(\\d{1,3})\\s*(d|w|days?|weeks?)' + B), (m, o) => add(o.today, +m[1] * (/^w/i.test(m[2]) ? 7 : 1))],
    [rx('(?:(next|this|coming|on)\\s+)?(' + wdS + ')' + B), (m, o) => wdDate(WD[m[2].toLowerCase()], (m[1] || '').toLowerCase() === 'next' ? 'next' : '', o.today)],
    [rx('on\\s+(?:the\\s+)?(\\d{1,2})(?:st|nd|rd|th)' + B), (m, o) => nextDom(+m[1], o.today)],
  ];
  const DORD = rx('(?:the\\s+)?(\\d{1,2})(?:st|nd|rd|th)' + B);
  function pDate(s, i, o) {
    for (const [re, fn] of D) {
      const m = at(re, s, i);
      if (m) { const date = fn(m, o); if (date) return { end: re.lastIndex, date, wdOnly: re === D[D.length - 2][0] }; }
    }
    if (o.loose) { const m = at(DORD, s, i); if (m) { const date = nextDom(+m[1], o.today); if (date) return { end: DORD.lastIndex, date }; } }
    return null;
  }

  /* ---- recurrence ---- */
  const RPRE = rx('(every!|every|each|ev!|ev)\\s+');
  const RWORD = rx('(daily|weekly|monthly|yearly|annually)' + B);
  const RJP = [
    [rx('毎年\\s*(\\d{1,2})月\\s*(\\d{1,2})日'), m => ({ kind: 'yearday', n: 1, month: +m[1], day: +m[2] })],
    [rx('毎月\\s*(\\d{1,2})日'), m => ({ kind: 'monthday', n: 1, day: +m[1] })],
    [rx('毎月末'), () => ({ kind: 'monthday', n: 1, day: -1 })],
    [rx('毎週\\s*([月火水木金土日])曜?日?'), m => ({ kind: 'weekdays', n: 1, days: [JWD[m[1]]] })],
    [rx('隔週'), () => ({ kind: 'weeks', n: 2 })],
    [rx('毎日'), () => ({ kind: 'days', n: 1 })],
    [rx('毎朝'), () => ({ kind: 'days', n: 1, time: '09:00' })],
    [rx('毎晩'), () => ({ kind: 'days', n: 1, time: '19:00' })],
    [rx('毎週'), () => ({ kind: 'weeks', n: 1 })],
    [rx('毎月'), () => ({ kind: 'months', n: 1 })],
    [rx('毎年'), () => ({ kind: 'years', n: 1 })],
    [rx('平日'), () => ({ kind: 'weekdays', n: 1, days: [1, 2, 3, 4, 5] })],
  ];
  const U = [
    [rx('(other\\s+)?(day|week|month|year)' + B), m => ({ kind: m[2].toLowerCase() + 's', n: m[1] ? 2 : 1 })],
    [rx('(\\d{1,3})\\s*(day|week|month|year)s?' + B), m => ({ kind: m[2].toLowerCase() + 's', n: Math.max(1, +m[1]) })],
    [rx('(?:weekday|workday|work day)s?' + B), () => ({ kind: 'weekdays', n: 1, days: [1, 2, 3, 4, 5] })],
    [rx('weekends?' + B), () => ({ kind: 'weekdays', n: 1, days: [6] })],
    [rx('(morning|afternoon|evening|night)' + B), m => ({ kind: 'days', n: 1, time: POD[m[1].toLowerCase()] })],
    [rx('(' + ordS + ')\\s+(' + wdS + ')' + B), m => ({ kind: 'nthweekday', n: 1, nth: ORD[m[1].toLowerCase()], wd: WD[m[2].toLowerCase()] })],
    [rx('last\\s+day' + B), () => ({ kind: 'monthday', n: 1, day: -1 })],
    [rx('(' + moS + ')\\.?\\s+(\\d{1,2})(?:st|nd|rd|th)?' + B), m => ({ kind: 'yearday', n: 1, month: MO[m[1].toLowerCase()], day: +m[2] })],
    [rx('(\\d{1,2})(?:st|nd|rd|th)?\\s+(?:of\\s+)?(' + moS + ')' + B), m => ({ kind: 'yearday', n: 1, month: MO[m[2].toLowerCase()], day: +m[1] })],
    [rx('(other\\s+)?((?:' + wdS + ')' + B + '(?:\\s*(?:,|and|&)\\s*(?:' + wdS + ')' + B + ')*)'), m => {
      const days = [...new Set(m[2].toLowerCase().split(/\s*(?:,|and|&)\s*/).map(w => WD[w.trim()]).filter(x => x != null))].sort();
      return m[1] ? { kind: 'weeks', n: 2, wd: days[0] } : { kind: 'weekdays', n: 1, days };
    }],
    [rx('(\\d{1,2})(?:st|nd|rd|th)?' + B + '(?!\\s*(?:days?|weeks?|months?|years?|hours?|mins?))'), m => (+m[1] >= 1 && +m[1] <= 31) ? { kind: 'monthday', n: 1, day: +m[1] } : null],
  ];
  const TAILS = { start: rx('\\s+(?:starting(?:\\s+on)?|from)\\s+'), until: rx('\\s+(?:until|ending(?:\\s+on)?|till)\\s+'), forN: rx('\\s+for\\s+(\\d{1,3})\\s+(day|week|month|year)s?' + B), sp: rx('\\s+(?:at\\s+)?') };
  const INTERVAL = { days: 1, weeks: 1, months: 1, years: 1 };
  const MONTHLY = { months: 1, years: 1, monthday: 1, nthweekday: 1, yearday: 1 };   // rules whose own period is a month or a year

  function matches(sp, d) {
    const y = d.getFullYear(), mo = d.getMonth() + 1, dd = d.getDate(), L = dim(y, mo);
    switch (sp.kind) {
      case 'weekdays': return sp.days.includes(d.getDay());
      case 'monthday': return dd === (sp.day === -1 ? L : Math.min(sp.day, L));
      case 'nthweekday': return d.getDay() === sp.wd && (sp.nth === -1 ? dd + 7 > L : Math.ceil(dd / 7) === sp.nth);
      case 'yearday': return mo === sp.month && dd === Math.min(sp.day, L);
      case 'weeks': return sp.wd == null || d.getDay() === sp.wd;
      default: return true;
    }
  }
  function seek(sp, from, inclusive) {
    const d = un(from); if (!inclusive) d.setDate(d.getDate() + 1);
    for (let k = 0; k < 3700; k++) { if (matches(sp, d)) return fmt(d); d.setDate(d.getDate() + 1); }
    return null;
  }
  function step(sp, s) {
    if (sp.kind === 'days') return add(s, sp.n);
    if (sp.kind === 'weeks') return add(s, 7 * sp.n);
    if (sp.kind === 'months') return addMonths(s, sp.n);
    return addMonths(s, 12 * sp.n);
  }
  /** First due date for a new recurring task. */
  function first(sp, today) {
    const base = sp.start && sp.start > today ? sp.start : today;
    return seek(sp, base, true) || base;
  }
  /** Next due date after completing an occurrence; null when the series is over. */
  function next(sp, due, today) {
    let r;
    if (INTERVAL[sp.kind]) {
      if (sp.fromCompletion) r = step(sp, today);
      else { r = step(sp, due || today); let g = 0; while (r <= today && g++ < 6000) r = step(sp, r); }
    } else r = seek(sp, sp.fromCompletion ? today : (due && due > today ? due : today), false);
    if (!r || (sp.until && r > sp.until)) return null;
    return r;
  }

  function pRecur(s, i, o) {
    let sp = null, j = i, m;
    for (const [re, fn] of RJP) { if ((m = at(re, s, i))) { sp = fn(m); j = re.lastIndex; break; } }
    if (!sp && (m = at(RWORD, s, i))) {
      const w = m[1].toLowerCase(); sp = { kind: w === 'daily' ? 'days' : w === 'weekly' ? 'weeks' : w === 'monthly' ? 'months' : 'years', n: 1 }; j = RWORD.lastIndex;
    }
    if (!sp && (m = at(RPRE, s, i))) {
      const k = RPRE.lastIndex, bang = /!/.test(m[1]);
      for (const [re, fn] of U) { const mm = at(re, s, k); if (mm) { const r = fn(mm); if (r) { sp = r; j = re.lastIndex; break; } } }
      if (sp && bang) sp.fromCompletion = true;
    }
    if (!sp) return null;
    let time = sp.time || null; delete sp.time;
    const ends = [];                                 // where an end was typed: [from, to)
    let end = null;                                  // the end that was typed last: a date ({ k: where its text starts, date }) or a length ({ n, u })
    for (let guard = 0; guard < 4; guard++) {
      let mm, t, d; const j0 = j;
      if ((mm = at(TAILS.start, s, j)) && (d = pDate(s, TAILS.start.lastIndex, { ...o, loose: true }))) { sp.start = d.date; j = d.end; continue; }
      if ((mm = at(TAILS.until, s, j))) { const k = TAILS.until.lastIndex; if ((d = pDate(s, k, { ...o, loose: true }))) { end = { k, date: d.date }; j = d.end; ends.push([j0, j]); continue; } }
      if ((mm = at(TAILS.forN, s, j))) { end = { n: +mm[1], u: mm[2].toLowerCase(), from: sp.start || o.today }; j = TAILS.forN.lastIndex; ends.push([j0, j]); continue; }
      if ((mm = at(TAILS.sp, s, j))) {
        const k = TAILS.sp.lastIndex - (/at\s+$/i.test(mm[0]) ? mm[0].replace(/^\s+/, '').length : 0);
        if ((t = pTime(s, k, true))) { time = t.time; j = t.end; continue; }
      }
      break;
    }
    // The end is worked out last, from the first date of the series, whatever the order of the words ("for 5 days from
    // dec 1"). A length counts the days it names: "every day for 3 days" is three times, its end is the third day. An end
    // typed as a weekday or a day without a year that would lie before the first date is the one after it ("starting
    // monday until friday" is the Friday of that week): only while it is typed. A wording that was kept with such an end
    // (from before ends were written out as dates, or written by a session) is read as it stands: on a later day its
    // start may read as next year's, and the end must not follow it there. A kept length ("for 3 days") likewise reads as
    // it always did, counted from the start that stood before it or from the day of reading: the rules for a typed
    // length are for typing alone.
    if (end) {
      delete sp.until; const b = first(sp, sp.start || o.today);   // the first date of the series: from its start when one is given, also one that has passed
      if (end.u && o.stored) sp.until = end.u === 'day' ? add(end.from, end.n) : end.u === 'week' ? add(end.from, 7 * end.n) : end.u === 'month' ? addMonths(end.from, end.n) : addMonths(end.from, 12 * end.n);
      else if (end.u) {
        sp.until = add(end.u === 'day' ? add(b, end.n) : end.u === 'week' ? add(b, 7 * end.n) : end.u === 'month' ? addMonths(b, end.n) : addMonths(b, 12 * end.n), -1);
        // Months and years on a monthly or yearly rule count the months: the dates of such a rule do not keep the day of
        // the first one (the 31st becomes the 28th and stays there, the first Monday moves), so the first date that lies
        // in a month beyond the length ends the series, also when it comes before the same day that much later.
        const mo = (end.u === 'month' ? 1 : end.u === 'year' ? 12 : 0) * end.n, mi = x => { const d = un(x); return d.getFullYear() * 12 + d.getMonth(); };
        if (mo && mo <= 1200 && MONTHLY[sp.kind]) {
          for (let d = b, g = 0; d && g < 1300; g++) { d = INTERVAL[sp.kind] ? step(sp, d) : seek(sp, d, false); if (d && mi(d) - mi(b) >= mo) { if (add(d, -1) < sp.until) sp.until = add(d, -1); break; } }
        }
      } else { const d = !o.stored && end.date < b ? pDate(s, end.k, { ...o, today: b, loose: true }) : null; sp.until = d && d.date >= b ? d.date : end.date; }
    }
    // The wording is kept with the task and read again on every later day. An end typed in words that depend on the day
    // ("until friday", "for 3 days", "until nov 10" without a year) would move along with the days and never come: in
    // the kept wording it is written out as its date.
    let str = '', last = i;
    ends.forEach(([a, b], n) => { str += s.slice(last, a) + (n === ends.length - 1 ? ' until ' + sp.until : ''); last = b; });
    return { end: j, recur: sp, date: first(sp, o.today), time, string: (str + s.slice(last, j)).trim() };
  }

  const DUR = rx('\\s+for\\s+(\\d{1,3})\\s*(minutes?|mins?|m|hours?|hrs?|h)' + B);
  const SEP = rx('\\s*,?\\s+');
  const SEPJ = rx('\\s*の?\\s*');
  /** One due expression (date, time, recurrence, optional duration) starting exactly at i. */
  function pDue(s, i, o) {
    let r = pRecur(s, i, o), m;
    if (!r) {
      const d = pDate(s, i, o);
      if (d) {
        r = { end: d.end, date: d.date, time: null };
        if (d.wdOnly) {                                   // "Sat 11/14", "Fri, Nov 20"
          const k = (m = at(SEP, s, d.end)) ? SEP.lastIndex : -1, d2 = k > 0 ? pDate(s, k, o) : null;
          if (d2 && !d2.wdOnly) { r.date = d2.date; r.end = d2.end; }
        }
        let k = (m = at(SEP, s, r.end)) ? SEP.lastIndex : -1, t = k > 0 ? pTime(s, k, true) : null;
        if (!t && k > 0 && (m = at(TPOD, s, k))) t = { end: TPOD.lastIndex, time: POD[m[1].toLowerCase()] };
        if (!t) { const kj = (m = at(SEPJ, s, r.end)) ? SEPJ.lastIndex : r.end; const tj = at(TJP, s, kj) ? pTime(s, kj) : null; if (tj) t = tj; }
        if (t) { r.time = t.time; r.end = t.end; }
      } else {
        let t = pTime(s, i, !!o.loose);
        if (!t && (m = at(TPOD2, s, i))) t = { end: TPOD2.lastIndex, time: POD[m[1].toLowerCase()] };
        if (!t) return null;
        r = { end: t.end, date: o.today, time: t.time };
        const k = (m = at(SEP, s, t.end)) ? SEP.lastIndex : -1, d2 = k > 0 ? pDate(s, k, o) : null;
        if (d2) { r.date = d2.date; r.end = d2.end; }
      }
    }
    if (r.time && (m = at(DUR, s, r.end))) { r.duration = +m[1] * (/^h/i.test(m[2]) ? 60 : 1); r.end = DUR.lastIndex; }
    return r;
  }

  const opts = o => ({ today: (o && o.today) || fmt(new Date()), dmy: !!(o && o.dmy), loose: !!(o && o.loose), stored: !!(o && o.stored) });
  const startOK = (s, i) => i === 0 || !isAN(s[i]) || !/[a-z0-9@#/.\-_]/i.test(s[i - 1]);
  const endOK = (s, e) => e >= s.length || !isAN(s[e - 1]) || !isAN(s[e]);
  const clean = r => ({ date: r.date, time: r.time || null, recur: r.recur || null, string: r.recur ? r.string : '', duration: r.duration || null });

  /** Parse a string that is nothing but a date ("tomorrow 5pm", "every mon", "27th"). */
  function parse(text, o) {
    const s = String(text || '').trim(); if (!s) return null;
    if (/^(no date|no due date|none|remove date|なし)$/i.test(s)) return { none: true };
    const r = pDue(s, 0, { ...opts(o), loose: true });
    if (!r || s.slice(r.end).trim()) return null;
    return clean(r);
  }
  /** Find date expressions inside free text. Returns [{start,end,type:'due'|'deadline',value}]. */
  function scan(text, o) {
    const s = String(text || ''), oo = opts(o), out = [];
    for (let i = 0; i < s.length; i++) {
      if (s[i] === '{') {
        const j = s.indexOf('}', i);
        if (j > i + 1) { const v = parse(s.slice(i + 1, j), o); if (v && v.date && !v.recur) { out.push({ start: i, end: j + 1, type: 'deadline', value: v }); i = j; continue; } }
      }
      if (/\s/.test(s[i]) || !startOK(s, i)) continue;
      const r = pDue(s, i, oo);
      if (r && r.end > i && endOK(s, r.end)) { out.push({ start: i, end: r.end, type: 'due', value: clean(r) }); i = r.end - 1; }
    }
    return out;
  }
  /** Recurrence spec for a stored due string such as "every day" or "毎年4月10日". The wording is read as it stands: nothing in it is moved (see pRecur). */
  function spec(str, o) { const v = parse(str, { ...o, stored: true }); return v && v.recur ? v.recur : null; }

  return { parse, scan, spec, first, next, add, fmt, un, addMonths };
})();
if (typeof module !== 'undefined' && module.exports) module.exports = DateNL;

/* ===== Store: live database, optimistic writes, actions ===== */
// Starting rules for a new list. The owner's own rules live in the database (meta/settings.criteria), not in this code.
const DEFAULT_CRITERIA = [
  'URGENT',
  '1. Overdue or due today: urgent, first in line. Due tomorrow: urgent too, ranked below today.',
  '2. Due later than tomorrow: not urgent yet. It waits in "Decide when you will do it" and moves in on its own when its day comes.',
  '2b. A big task (a test, an application, a form) gets a start date a few days before its deadline; from that day it is urgent.',
  '3. Anything whose price or availability gets worse the longer I wait (flights, hotels, buses, rental cars, restaurant reservations, tickets, insurance): urgent now, even when the date is far away.',
  '4. Anything that needs an answer from my family, or that someone is waiting on me for: urgent now.',
  '5. No date and none of the above: not urgent.',
  '',
  'IMPORTANT',
  '1. Career is always important and ranks highest: internships, full-time jobs, applications, entry sheets, web tests, interviews, career events, reaching out to people.',
  '2. Money with dynamic pricing or a deadline (bookings, payments, tax, insurance): important.',
  '3. Family obligations: important.',
  '4. School and visa matters: important.',
  '5. Health, and promises made to other people: important.',
  '6. Errands, shopping, ideas, someday notes, and the Claude queue: not important unless I say so.',
].join('\n');
const DEFAULTS = { displayName: '', dateFormat: 'DMY', urgentDays: 1, matrixDays: 14, criteria: DEFAULT_CRITERIA, layouts: { today: 'board' }, sorts: {}, showDone: {}, autoClassify: true };
const COLS = ['tasks', 'projects', 'sections', 'labels', 'filters'];
const S = { phase: 'boot', slow: false, dead: false, db: null, v: 0, settings: { ...DEFAULTS }, hasSettings: false, review: null, caps: {}, auth: null, install: null };
const base = {}, pend = {};
COLS.forEach(c => { S[c] = new Map(); base[c] = new Map(); pend[c] = new Map(); });
const subs = new Set(); let emitQueued = false;
function emit() {
  S.v++; if (emitQueued) return; emitQueued = true;
  Promise.resolve().then(() => { emitQueued = false; subs.forEach(f => f()); });
}
function useStore() {
  const [, set] = useState(0), seen = S.v;
  // Effects run a moment after the first paint: redraw at once if the data changed in that gap.
  useEffect(() => { const f = () => set(x => x + 1); subs.add(f); if (S.v !== seen) f(); return () => subs.delete(f); }, []);
  return S;
}
const UI = { toast() {}, confirm() {}, notNeeded() {} };   // filled in by the app shell

function rebuild(col) {
  const m = new Map(base[col]);
  for (const [id, p] of pend[col]) { if (p.data === null) m.delete(id); else m.set(id, p.data); }
  S[col] = m; emit();
  if (S.onData) S.onData(col);
}
const queues = new Map(); let tokSeq = 0;
function enqueue(key, fn) { const nx = (queues.get(key) || Promise.resolve()).then(fn, fn); queues.set(key, nx); return nx; }
function writeError(e) {
  const code = e && e.code;
  UI.toast(code === 'quota_exceeded' ? 'Storage is full. Delete some completed tasks, then try again.'
    : code === 'revoked' || code === 'not_granted' ? 'This view lost access to your tasks. Reload the page.'
    : 'That change was not saved. Check your connection and try again.');
}
const body = d => { const { id, ...rest } = d; return rest; };
function commit(col, id, data, op, fields) {
  if (!S.db) { UI.toast(GSD ? 'Sign in to save changes.' : 'Open this page in Claude to save changes.'); return Promise.resolve(); }
  const tok = ++tokSeq; pend[col].set(id, { data, tok }); rebuild(col);
  const ref = S.db.collection(col).doc(id);
  return enqueue(col + '/' + id, () => (op === 'set' ? ref.set(body(data)) : op === 'update' ? ref.update(fields) : ref.delete()))
    .then(() => {
      const p = pend[col].get(id);
      if (p && p.tok === tok) { if (data === null) base[col].delete(id); else base[col].set(id, data); pend[col].delete(id); }
    }, e => {
      const p = pend[col].get(id); if (p && p.tok === tok) pend[col].delete(id);
      rebuild(col); writeError(e);
    });
}
const newId = col => S.db.collection(col).doc().id;
const put = (col, id, data) => commit(col, id, { ...data, id }, 'set');
const patch = (col, id, fields) => { const cur = S[col].get(id); if (!cur) return Promise.resolve(); return commit(col, id, { ...cur, ...fields }, 'update', fields); };
const del = (col, id) => (S[col].has(id) ? commit(col, id, null, 'delete') : Promise.resolve());

function setSettings(fields) {
  const next = { ...S.settings };
  for (const k of Object.keys(fields)) {
    const v = fields[k];
    next[k] = v && typeof v === 'object' && !Array.isArray(v) ? { ...(next[k] || {}), ...v } : v;
  }
  S.settings = next; emit();
  if (!S.db) return;
  const ref = S.db.doc('meta/settings'), existed = S.hasSettings; S.hasSettings = true;
  enqueue('meta/settings', () => (existed ? ref.update(fields) : ref.set(fields))).catch(writeError);
}

function startStore() {
  const got = {};
  const ready = () => { if (S.phase === 'boot' && got.tasks && got.projects) { S.phase = 'ready'; S.slow = false; } };
  const provider = window.__YK_DB__ ? Promise.resolve(window.__YK_DB__) : (window.claude && window.claude.use ? window.claude.use('db') : Promise.resolve(null));
  Promise.resolve(provider).then(db => {
    if (!db) { S.phase = 'nodb'; emit(); return; }
    S.db = db;
    const timer = setTimeout(() => { if (S.phase === 'boot') { S.slow = true; emit(); } }, 10000);
    for (const col of COLS) {
      db.collection(col).onSnapshot(snap => {
        const m = new Map(); for (const d of snap.docs) m.set(d.id, { ...d.data(), id: d.id });
        base[col] = m;
        const cached = snap.metadata && snap.metadata.fromCache;
        if (!cached || m.size) got[col] = true;
        if (!cached) { S.stale = false; if (col === 'tasks') clearTimeout(timer); }
        ready(); rebuild(col);
      }, () => { S.dead = true; if (S.phase === 'boot') S.phase = 'ready'; emit(); });
    }
    db.doc('meta/settings').onSnapshot(s => {
      S.hasSettings = !!s.exists;
      const d = s.exists ? s.data() : {};
      S.settings = { ...DEFAULTS, ...d, layouts: { ...DEFAULTS.layouts, ...(d.layouts || {}) }, showDone: { ...(d.showDone || {}) } };
      emit(); if (S.onData) S.onData('meta');
    }, () => {});
    db.doc('meta/review').onSnapshot(s => { S.review = s.exists ? s.data() : null; emit(); }, () => {});
    db.doc('meta/sync').onSnapshot(s => { S.hasSync = !!s.exists; S.sync = s.exists ? s.data() : null; }, () => {});
  }).catch(() => { S.phase = 'nodb'; emit(); });
  const cap = name => { const c = window.__YK_CAPS__ && window.__YK_CAPS__[name]; if (c) return Promise.resolve(c); return window.claude && window.claude.use ? window.claude.use(name).catch(() => null) : Promise.resolve(null); };
  cap('sample').then(x => { S.caps.sample = x || null; emit(); });
  cap('mcp').then(x => { S.caps.mcp = x || null; emit(); });
}

/** Remember Todoist-linked tasks deleted here, so a later pull from Todoist does not bring them back. */
function noteGone(ids, flag) {
  if (!S.db || !ids.length) return;
  const gone = {}; ids.forEach(i => { gone[i] = flag; });
  S.sync = { ...(S.sync || {}), gone: { ...((S.sync && S.sync.gone) || {}), ...gone } };
  const ref = S.db.doc('meta/sync'), existed = S.hasSync; S.hasSync = true;
  enqueue('meta/sync', () => (existed ? ref.update({ gone }) : ref.set({ gone }))).catch(() => {});
}

/* ---- derived data ---- */
const byOrder = (a, b) => (a.order || 0) - (b.order || 0) || String(a.createdAt || '').localeCompare(String(b.createdAt || ''));
let IX = null, IXv = -1;
function ix() {
  if (IX && IXv === S.v && IX.today === todayYmd()) return IX;
  const kids = new Map(), byProj = new Map(), active = [];
  const push = (m, k, v) => { const a = m.get(k); if (a) a.push(v); else m.set(k, [v]); };
  for (const t of S.tasks.values()) {
    if (t.parentId && S.tasks.has(t.parentId)) push(kids, t.parentId, t);
    push(byProj, t.projectId || 'inbox', t);
    if (!t.checked) active.push(t);
  }
  for (const a of kids.values()) a.sort(byOrder);
  for (const a of byProj.values()) a.sort(byOrder);
  const projects = [...S.projects.values()].filter(p => p.id !== 'inbox' && !p.archived).sort(byOrder);
  IX = { today: todayYmd(), kids, byProj, active, projects }; IXv = S.v; return IX;
}
const isTop = t => !t.parentId || !S.tasks.has(t.parentId);
const kidsOf = id => ix().kids.get(id) || [];
function descendants(id) { const out = []; const walk = i => { for (const k of kidsOf(i)) { out.push(k); walk(k.id); } }; walk(id); return out; }
const INBOX = { id: 'inbox', name: 'Inbox', isInbox: true, color: 'charcoal', order: -1 };
const projOf = id => (id === 'inbox' || !id ? S.projects.get('inbox') || INBOX : S.projects.get(id) || null);
const projName = id => { const p = projOf(id); return p ? p.name : 'Inbox'; };
const sectionsOf = pid => [...S.sections.values()].filter(s => s.projectId === pid).sort(byOrder);
const labelList = () => [...S.labels.values()].sort(byOrder);
const dateOpts = () => ({ today: todayYmd(), dmy: false });
/** How a repeating task goes on from its present date: { next } is the date it moves to, { last } says this is its last
    time, { unread } that its wording is not one the app can work out (it then closes like a task that does not repeat).
    Null when the task does not repeat at all. */
const roundOf = t => {
  if (!(t && t.due && t.due.recurring && t.due.string)) return null;
  const sp = DateNL.spec(t.due.string, dateOpts()); if (!sp) return { unread: true };
  const nx = DateNL.next(sp, t.due.date, todayYmd()); return nx ? { next: nx } : { last: true };
};
/** The date a repeating task moves to after its present one. Null when it does not repeat, or when this is its last time. */
const nextDate = t => { const r = roundOf(t); return (r && r.next) || null; };
/** The sub-tasks that were closed in the same step as a closed task: they carry its closing time. */
const closedWith = t => (t && t.checked && t.completedAt ? descendants(t.id).filter(k => k.checked && k.completedAt === t.completedAt) : []);
/** Of those, the ones a change of the task's outcome takes along: they have the task's outcome and were not changed on
    their own since that step. A sub-task that was given its own outcome or reason afterwards is its own matter, and
    stays so when the task's outcome later happens to match it again (ownTurn). The task's own reason may have been
    reworded since ("Change the reason…" changes only the task): its sub-tasks still follow it. */
const TURN = /^(Changed to (done|not needed)|(Reason|Result)(: | removed))/, UNDONE = /^Change undone/;
/** Whether a sub-task's outcome or reason was changed on its own since the close it shares with the task. Its history
    then has a line about that change which the task's history has no twin of (a change that took it along wrote a line
    in each at the same moment). A change that was undone again ("Change undone") is no change. A reason that only
    differs from the task's is no sign of an own change: a session closes each sub-task with its own reason, in its own
    words. Words that were written without a line are not lost when the task's change replaces them (keepClose). */
const ownTurn = (k, t) => {
  const T = Date.parse(t.completedAt) - 1000, since = x => logLines(x).filter(e => Date.parse(e.at) >= T && (TURN.test(e.text) || UNDONE.test(e.text))), theirs = since(t).map(e => Date.parse(e.at));
  let own = 0;
  for (const e of since(k)) {
    const at = Date.parse(e.at);
    if (theirs.some(b => Math.abs(at - b) < 1000)) continue;
    own = UNDONE.test(e.text) ? Math.max(0, own - 1) : own + 1;
  }
  return own > 0;
};
const turnedWith = t => closedWith(t).filter(k => closedAs(k) === closedAs(t) && !ownTurn(k, t));
const sameDue = (a, b) => !!a && !!b && (a.date || null) === (b.date || null) && (a.time || null) === (b.time || null) && (a.string || '') === (b.string || '') && !!a.recurring === !!b.recurring;
const OPENED = { checked: false, completedAt: null, closedAs: null, closedWhy: null, closedBy: null };
/** The history keeps what a close was, before its fields change (another outcome, another reason) or go (a reopening).
    A task closed outside the app (by a Claude session, or before the app wrote such lines) has no line for its close:
    it gets one now. It says what is still known of that close (closingLine): after an earlier change that is less than
    today's fields say. And the words of its reason or result are kept when no line holds them (they were written
    without one): the fields are about to lose them. */
const keepClose = k => {
  const cl = closingLine(k), w = closedWhy(k), add = {};
  if (cl) add[logKey()] = cl;
  if (w && !logKnows(k, w, cl)) add[logKey()] = { at: nowIso(), by: 'app', text: 'Before this change: ' + closeNote(closedAs(k), w) };
  if (Object.keys(add).length) patch('tasks', k.id, { log: { ...(k.log || {}), ...add } });
};
const isOverdue = (t, today) => !!(t.due && t.due.date && (t.due.date < today));
const activeCount = pid => (ix().byProj.get(pid) || []).filter(t => !t.checked).length;

/* ---- actions ---- */
const A = {
  addTask(f) {
    const pid = f.projectId || 'inbox', sid = f.sectionId || null, par = f.parentId || null, now = nowIso();
    let order = f.order;
    if (order == null) {
      order = 1; for (const t of S.tasks.values()) if ((t.projectId || 'inbox') === pid && (t.sectionId || null) === sid && (t.parentId || null) === par && (t.order || 0) >= order) order = (t.order || 0) + 1;
    }
    const id = newId('tasks');
    put('tasks', id, { content: '', description: '', priority: 4, labels: [], due: null, deadline: null, duration: null, checked: false, completedAt: null, comments: [], todoistId: null, eis: null, status: null, story: null, log: { [logKey()]: { at: now, by: 'you', text: 'Added' } }, createdAt: now, updatedAt: now, ...f, projectId: pid, sectionId: sid, parentId: par, order });
    return id;
  },
  /** Every edit goes through here, so the task's history (log) is written in the same step. `note` replaces the automatic wording. */
  updateTask(id, f, note) {
    const t = S.tasks.get(id), notes = t ? (note ? [note] : changeNotes(t, f)) : [], now = nowIso();
    if (!notes.length) return patch('tasks', id, { ...f, updatedAt: now });
    const log = { ...(t.log || {}) }; notes.forEach(n => { log[logKey()] = { at: now, by: 'you', text: n }; });
    return patch('tasks', id, { ...f, log, updatedAt: now });
  },
  deleteTask(id) {
    const t = S.tasks.get(id); if (!t) return;
    const all = [t, ...descendants(id)], linked = all.filter(x => x.todoistId).map(x => x.id);
    all.forEach(x => del('tasks', x.id)); noteGone(linked, true);
    UI.toast(all.length > 1 ? all.length + ' tasks deleted' : 'Task deleted', () => { all.forEach(x => put('tasks', x.id, x)); noteGone(linked, false); });
  },
  /** "Done" in a menu: moves a repeating task to its next date, closes any other task as done (and reopens a closed one).
      The circle on a task does not call this: it asks first (CloseChoice). */
  toggleTask(id) {
    const t = S.tasks.get(id); if (!t) return;
    if (t.checked) { A.reopenTask(id); return; }
    if (!A.nextRound(id, 'done')) A.closeTask(id, 'done');
  },
  /** A repeating task moves to its next date instead of closing. how: 'done', or 'skip' when it is not needed this time.
      Returns false when the task does not repeat (or has no next date), so the caller closes it. */
  nextRound(id, how, why) {
    const t = S.tasks.get(id), nx = t && !t.checked ? nextDate(t) : null; if (!nx) return false;
    const prev = t.due, prevLast = t.lastCompletedAt || null, next = dueInfo({ date: nx }, S.settings).text, left = { ...t.due, date: nx }, at = nowIso();
    if (how === 'skip') A.updateTask(id, { due: left }, 'Not needed this time' + (why ? ': ' + noDot(why) : '') + '. Next: ' + fmtDay(nx, S.settings, true));
    else A.updateTask(id, { due: left, lastCompletedAt: at });
    // Undo gives the date back, and with it the time of the round completed before. Like every Undo here it first looks
    // whether the task still stands where this step left it: a later step or another device must not be written over
    // (a date moved since, a repeat worded anew, another round completed).
    UI.toast((how === 'skip' ? 'Skipped this time. Next: ' : 'Completed. Next: ') + next, () => {
      const c = S.tasks.get(id); if (!c || c.checked || !sameDue(c.due, left) || (how !== 'skip' && (c.lastCompletedAt || null) !== at)) return;
      A.updateTask(id, how === 'skip' ? { due: prev } : { due: prev, lastCompletedAt: prevLast }, 'Undone: back to ' + (prev.date ? fmtDay(prev.date, S.settings, true) : 'no date'));   // a repeating task can come without a date
    }, null, id);
    return true;
  },
  /** A task leaves the list with an outcome: as = 'done' or 'notneeded', why = one optional line. Its open sub-tasks close
      the same way. On a task that is already closed this changes the outcome, also for the sub-tasks that were closed with
      it and still stand as that step left them (turnedWith). */
  closeTask(id, as, why) {
    const t = S.tasks.get(id); if (!t) return;
    as = as === 'notneeded' ? 'notneeded' : 'done'; why = String(why || '').trim() || null;
    const stands = k => { const c = S.tasks.get(k); return !!c && !!c.checked && closedAs(c) === as && (c.closedWhy || null) === why; };   // still as this step left it
    if (t.checked) {
      if (t.closedAs === as) {                      // same outcome: only the line changes
        const old = t.closedWhy || null; if (why === (closedWhy(t) || null)) return;
        keepClose(t); A.updateTask(id, { closedWhy: why });
        UI.toast(as === 'notneeded' ? 'Reason saved' : 'Saved', () => { if (stands(id)) A.updateTask(id, { closedWhy: old }, 'Change undone'); }, null, id);
        return;
      }
      const same = [t, ...turnedWith(t)], n = same.length, to = as === 'notneeded' ? 'not needed' : 'done';
      const before = same.map(k => ({ id: k.id, closedAs: closedAs(k), closedWhy: k.closedWhy || null, closedBy: k.closedBy || 'you' }));
      same.forEach(k => { keepClose(k); A.updateTask(k.id, { closedAs: as, closedWhy: why, closedBy: 'you' }); });
      UI.toast(n > 1 ? n + ' tasks changed to ' + to : 'Changed to ' + to, () => before.forEach(b => { if (stands(b.id)) A.updateTask(b.id, { closedAs: b.closedAs, closedWhy: b.closedWhy, closedBy: b.closedBy }, 'Change undone'); }), null, id);
      return;
    }
    const all = [t, ...descendants(id).filter(k => !k.checked)], n = all.length;
    const f = { checked: true, completedAt: nowIso(), closedAs: as, closedWhy: why, closedBy: 'you' };
    all.forEach(k => A.updateTask(k.id, f));
    UI.toast(as === 'notneeded' ? (n > 1 ? n + ' tasks closed as not needed' : 'Closed as not needed') : n + (n > 1 ? ' tasks completed' : ' task completed'),
      // Undo reopens only what this step closed and nobody touched since: a sub-task that got another outcome or its own reason afterwards stays closed
      () => all.forEach(k => { const c = S.tasks.get(k.id); if (stands(k.id) && c.completedAt === f.completedAt) A.updateTask(k.id, OPENED); }), null, id);
  },
  /** Reopens a closed task, and with it the sub-tasks that were closed in the same step. What each close was stays in
      the history (keepClose): the fields that said it are emptied.
      say: show a message with an Undo that gives each of them its outcome, its reason and its closing time back. */
  reopenTask(id, say) {
    const t = S.tasks.get(id); if (!t || !t.checked) return;
    const all = [t, ...closedWith(t)];
    const was = all.map(k => [k.id, { checked: true, completedAt: k.completedAt || null, closedAs: closedAs(k), closedWhy: k.closedWhy || null, closedBy: k.closedBy || null }]);
    all.forEach(k => { keepClose(k); A.updateTask(k.id, OPENED); });
    if (say) UI.toast(all.length > 1 ? all.length + ' tasks reopened' : 'Reopened',
      () => was.forEach(([k, f]) => { const c = S.tasks.get(k); if (c && !c.checked) A.updateTask(k, f, 'Reopening undone'); }), null, id);
  },
  /** Move a task (and its subtasks) to a project, section or parent, optionally before another task. */
  moveTask(id, to) {
    const t = S.tasks.get(id); if (!t) return;
    const pid = to.projectId !== undefined ? to.projectId || 'inbox' : t.projectId || 'inbox';
    const sid = to.sectionId !== undefined ? to.sectionId || null : (to.projectId !== undefined && to.projectId !== t.projectId ? null : t.sectionId || null);
    const par = to.parentId !== undefined ? to.parentId || null : (to.projectId !== undefined || to.sectionId !== undefined ? null : t.parentId || null);
    const sibs = [...S.tasks.values()].filter(x => x.id !== id && (x.projectId || 'inbox') === pid && (x.sectionId || null) === sid && (x.parentId || null) === par).sort(byOrder);
    let order;
    if (to.beforeId) {
      const i = sibs.findIndex(x => x.id === to.beforeId);
      if (i >= 0) { const b = sibs[i].order || 0, a = i > 0 ? sibs[i - 1].order || 0 : b - 2; order = (a + b) / 2; }
    }
    if (order == null) order = sibs.length ? (sibs[sibs.length - 1].order || 0) + 1 : 1;
    A.updateTask(id, { projectId: pid, sectionId: sid, parentId: par, order });
    if (pid !== (t.projectId || 'inbox') || sid !== (t.sectionId || null)) descendants(id).forEach(k => A.updateTask(k.id, { projectId: pid, sectionId: sid }));
  },
  duplicateTask(id) {
    const t = S.tasks.get(id); if (!t) return;
    const { id: _i, comments, todoistId, createdAt, updatedAt, completedAt, checked, closedAs: _a, closedWhy: _w, closedBy: _b, order, log, story, note, ...rest } = t;
    return A.addTask({ ...rest, order: (t.order || 0) + 0.5 });
  },
  addComment(taskId, content) {
    const t = S.tasks.get(taskId); if (!t || !content.trim()) return;
    A.updateTask(taskId, { comments: [...(t.comments || []), { id: uid(), content: content.trim(), postedAt: nowIso() }] });
  },
  deleteComment(taskId, cid) { const t = S.tasks.get(taskId); if (t) A.updateTask(taskId, { comments: (t.comments || []).filter(c => c.id !== cid) }); },
  addProject(f) {
    const id = newId('projects'), order = [...S.projects.values()].reduce((m, p) => Math.max(m, p.order || 0), 0) + 1;
    put('projects', id, { name: 'New project', color: 'charcoal', viewStyle: 'list', isFavorite: false, order, ...f }); return id;
  },
  updateProject(id, f) {
    if (id === 'inbox' && !S.projects.has('inbox')) return put('projects', 'inbox', { ...INBOX, ...f });
    return patch('projects', id, f);
  },
  deleteProject(id) {
    if (id === 'inbox') return;
    for (const t of [...S.tasks.values()]) if (t.projectId === id) del('tasks', t.id);
    for (const s of [...S.sections.values()]) if (s.projectId === id) del('sections', s.id);
    del('projects', id);
  },
  addSection(projectId, name) {
    const id = newId('sections'), order = sectionsOf(projectId).reduce((m, s) => Math.max(m, s.order || 0), 0) + 1;
    put('sections', id, { projectId, name, order }); return id;
  },
  updateSection(id, f) { return patch('sections', id, f); },
  deleteSection(id) {
    for (const t of [...S.tasks.values()]) if (t.sectionId === id) A.updateTask(t.id, { sectionId: null });
    del('sections', id);
  },
  addLabel(name, f) {
    name = String(name || '').trim().replace(/\s+/g, '_'); if (!name) return null;
    const ex = labelList().find(l => l.name.toLowerCase() === name.toLowerCase()); if (ex) return ex.id;
    const id = newId('labels'), order = labelList().reduce((m, l) => Math.max(m, l.order || 0), 0) + 1;
    put('labels', id, { name, color: 'charcoal', order, isFavorite: false, ...f }); return id;
  },
  updateLabel(id, f) {
    const l = S.labels.get(id); if (!l) return;
    if (f.name && f.name !== l.name) for (const t of [...S.tasks.values()]) if ((t.labels || []).includes(l.name)) A.updateTask(t.id, { labels: t.labels.map(x => (x === l.name ? f.name : x)) });
    patch('labels', id, f);
  },
  deleteLabel(id) {
    const l = S.labels.get(id); if (!l) return;
    for (const t of [...S.tasks.values()]) if ((t.labels || []).includes(l.name)) A.updateTask(t.id, { labels: t.labels.filter(x => x !== l.name) });
    del('labels', id);
  },
  ensureLabels(names) { const have = new Set(labelList().map(l => l.name.toLowerCase())); (names || []).forEach(n => { if (!have.has(n.toLowerCase())) A.addLabel(n); }); },
};

/* ===== Eisenhower matrix: quadrant logic, sorting with Claude, pulling from Todoist ===== */
const QUAD = {
  1: { name: 'Do it', desc: 'Urgent and important', hint: 'Start here, top to bottom.', icon: 'fire' },
  2: { name: 'Schedule it', desc: 'Important, not urgent', hint: 'Give each one a date.', icon: 'cal' },
  3: { name: 'Delegate it', desc: 'Urgent, not important', hint: 'Hand off, or do it quickly.', icon: 'person' },
  4: { name: 'Delete it', desc: 'Not urgent, not important', hint: 'Drop it, or keep it for later.', icon: 'bin' },
};
const CATS = { career: ['Career', 3], father: ['Father', 2.6], money: ['Book early', 2.4], finance: ['Tax and money', 2.2], school: ['School and visa', 2], health: ['Health', 1.6], people: ['People', 1.5], learning: ['Learning', 1.2], home: ['Life admin', 1], claude: ['Claude queue', 0.2], other: ['', 1] };
const KW = [
  ['career', /intern|resume|履歴書|interview|面接|面談|\bapply\b|application|entry sheet|エントリー|選考|recruit|\bjob\b|\boffer\b|career|linkedin|reach out|新卒|\d\d卒|就活|web ?test|\bspi\b|hackathon|career forum/i, true, 'auto'],
  ['father', /father|\bdad\b|お父さん|父[にとの]|パパ[にとの]|tuition|学費/i, true, 'yes'],
  ['money', /flight|airplane|air ticket|plane ticket|航空券|hotel|ホテル|\bbook\b|booking|reserve|reservation|予約|insurance|保険|rental car|レンタカー|night bus|shinkansen|新幹線/i, true, 'yes'],
  ['school', /ielts|toefl|\bvisa\b|f-1|i-20|\bopt\b|\bcpt\b|scholarship|奨学金|\btax\b|税|年金|pension/i, true, 'auto'],
  ['health', /doctor|dentist|clinic|hospital|病院|歯医者/i, true, 'auto'],
];
/** Instant keyword guess, used until Claude or you sort the task. */
function ruleEis(t) {
  if (/^\[claude\]/i.test(t.content || '') || projName(t.projectId) === 'Claude queue') return { important: false, urgent: 'auto', cat: 'claude', reason: 'Claude queue item', by: 'rules' };
  const s = (t.content || '') + ' ' + String(t.description || '').slice(0, 300);
  for (const [cat, re, imp, urg] of KW) if (re.test(s)) return { important: imp, urgent: urg, cat, reason: CATS[cat][0] + ' (keyword match)', by: 'rules' };
  const imp = (t.priority || 4) <= 2;
  return { important: imp, urgent: 'auto', cat: 'other', reason: imp ? 'Flagged P' + t.priority : 'No rule matched yet', by: 'rules' };
}
/* ---- what belongs in the Matrix (his rules of Dec 1, 2026) ----
   Only tasks with a date. Purchases always (urgent and important). Yearly reminders from 7 days before.
   Everything else from settings.matrixDays (14) days before its date, or once its start date has come. */
const BUY_RE = /\bbuy\b|\bpurchase|\bget (?:a )?new\b|\btickets?\b|購入|買[ういっえお]|チケット/i;
const isPurchase = t => !!((t.eis && t.eis.cat === 'money') || BUY_RE.test(t.content || '') || KW[2][1].test(t.content || ''));
function recurKind(t) {
  if (!(t.due && t.due.recurring && t.due.string)) return null;
  const sp = DateNL.spec(t.due.string, dateOpts()); if (!sp) return null;
  return sp.kind === 'days' || sp.kind === 'weekdays' || sp.kind === 'weeks' ? 'habit' : sp.kind === 'years' || sp.kind === 'yearday' ? 'yearly' : 'other';
}
const daysAway = (t, today) => { const ds = [t.due && t.due.date, t.deadline].filter(Boolean); return ds.length ? Math.min(...ds.map(d => diffDays(d, today))) : null; };
/** 'in' (shown), 'later' (dated, not close yet), 'nodate', or null (checked or a heading). */
function matrixPlace(t, today) {
  if (t.checked || isHeading(t)) return null;
  const n = daysAway(t, today);
  if (n == null) return 'nodate';
  if (n <= 0 || isPurchase(t)) return 'in';
  if (t.startBy && t.startBy <= today) return 'in';
  const rk = recurKind(t), h = rk === 'yearly' ? 7 : (S.settings.matrixDays == null ? 14 : S.settings.matrixDays);
  return n <= h ? 'in' : 'later';
}
function eisOf(t, today) {
  const r = eisCore(t, today);
  if (r.by === 'user') return r;
  if (recurKind(t) === 'habit') return { ...r, q: 4, important: false, urgent: false, tier: 3, rule: 'habit' };
  if (isPurchase(t)) return { ...r, q: 1, important: true, urgent: true, tier: r.tier === 0 ? 0 : 1, rule: 'buy', cat: r.cat === 'other' ? 'money' : r.cat };
  return r;
}
function eisCore(t, today) {
  const e = t.eis || ruleEis(t), win = S.settings.urgentDays == null ? 1 : S.settings.urgentDays;
  const ds = [t.due && t.due.date, t.deadline].filter(Boolean);
  const n = ds.length ? Math.min(...ds.map(d => diffDays(d, today))) : null;
  // startBy: the day work has to begin on a big task (set by Claude in the nightly review), so its deadline never surprises
  const start = t.startBy && /^\d{4}-\d\d-\d\d$/.test(t.startBy) && t.startBy <= today && (n == null || n > win) ? t.startBy : null;
  let urgent, tier;
  if (e.urgent === 'no') { urgent = false; tier = 3; }
  else if (n != null && n <= 0) { urgent = true; tier = 0; }
  else if (e.urgent === 'yes') { urgent = true; tier = 1; }
  else if (n != null && n <= win) { urgent = true; tier = 2; }
  else if (start) { urgent = true; tier = 2; }
  else { urgent = false; tier = 3; }
  const important = !!e.important;
  return { q: important ? (urgent ? 1 : 2) : (urgent ? 3 : 4), urgent, important, tier, n, cat: CATS[e.cat] ? e.cat : 'other', reason: e.reason || '', by: e.by || 'rules', mode: e.urgent || 'auto', sorted: !!t.eis, start: tier === 2 && start ? start : null };
}
function eisCmp(a, b) {
  if (a.e.tier !== b.e.tier) return a.e.tier - b.e.tier;
  const pr = (a.t.priority || 4) - (b.t.priority || 4), wt = CATS[b.e.cat][1] - CATS[a.e.cat][1], dn = (a.e.n == null ? 99999 : a.e.n) - (b.e.n == null ? 99999 : b.e.n);
  return (a.e.tier <= 1 ? pr || wt || dn : dn || pr || wt) || byOrder(a.t, b.t);   // today and rule-urgent: flags first; later dates: soonest first
}
const inMatrix = t => matrixPlace(t, todayYmd()) === 'in';
function setQuadrant(id, q) {
  const t = S.tasks.get(id); if (!t) return;
  const e = t.eis || ruleEis(t), today = todayYmd();
  const important = q <= 2, want = q === 1 || q === 3;
  const auto = eisOf({ ...t, eis: { ...e, urgent: 'auto' } }, today).urgent;
  A.updateTask(id, { eis: { important, urgent: auto === want ? 'auto' : want ? 'yes' : 'no', cat: e.cat || 'other', reason: 'You placed it in ' + QUAD[q].name, by: 'user', at: nowIso() } });
}
function clearQuadrant(id) { A.updateTask(id, { eis: null }); queueClassify(id); }

/* ---- sorting with Claude (the page asks Claude on your account) ---- */
let sampleBlocked = false, classifyTimer = null; const classifyQ = new Set();
const SAMPLE_OFF = { not_granted: 1, sampling_disabled: 1, not_declared: 1, capability_disabled: 1, capability_removed: 1 };
function queueClassify(id) {
  if (S.settings.autoClassify === false || !S.caps.sample || sampleBlocked) return;
  classifyQ.add(id); clearTimeout(classifyTimer);
  classifyTimer = setTimeout(() => { const ids = [...classifyQ]; classifyQ.clear(); classifyTasks(ids, { tier: 'quick' }).catch(() => {}); }, 1800);
}
function classifyPrompt(rows) {
  const today = todayYmd(), win = S.settings.urgentDays == null ? 1 : S.settings.urgentDays;
  return [
    "You sort one person's to-do list into an Eisenhower matrix. Apply THEIR rules below exactly. Where the rules are silent, judge by what moves their goals forward.",
    '', 'THEIR RULES', S.settings.criteria || DEFAULT_CRITERIA, '',
    'HOW TO ANSWER',
    'Today is ' + today + ' (' + WDN[fromYmd(today).getDay()] + '). The app already treats a task as urgent when its date is today, overdue, or within ' + win + ' days. So for "urgent" answer:',
    '- "yes" only when a rule makes it urgent regardless of its date (the price rises the longer they wait, it needs their father, someone is waiting on them)',
    '- "no" only when it has a near date but is clearly not time-critical (a daily habit, a note to self)',
    '- "auto" in every other case.',
    '"important" is true or false under their rules. Tasks in the "Claude queue" project are Claude\'s own follow-ups: important false unless the notes say the person must act now.',
    '"cat" is one of: career, father, money, finance, school, health, people, learning, home, claude, other. Use "money" only for bookings whose price or availability gets worse with time; use "finance" for tax, pension, insurance paperwork and payment deadlines.',
    '"reason" is at most 12 words of plain English, with no dashes.',
    '', 'Reply with only a JSON array, one object per task, like:',
    '[{"id":"abc","important":true,"urgent":"auto","cat":"career","reason":"Internship application with a deadline"}]',
    '', 'TASKS', JSON.stringify(rows),
  ].join('\n');
}
async function classifyTasks(ids, opt) {
  opt = opt || {}; const sample = S.caps.sample;
  if (!sample || sampleBlocked) throw { code: 'not_granted' };
  const list = ids.map(i => S.tasks.get(i)).filter(t => t && !t.checked && !isHeading(t) && !(t.eis && t.eis.by === 'user'));
  let done = 0;
  for (let i = 0; i < list.length; i += 40) {
    const rows = list.slice(i, i + 40).map(t => {
      const par = t.parentId && S.tasks.get(t.parentId);
      return { id: t.id, title: clip(t.content || '', 200), notes: clip(String(t.description || '').replace(/\s+/g, ' '), 320) || undefined, due: t.due ? t.due.date : null, repeats: t.due && t.due.recurring ? t.due.string : undefined, project: projName(t.projectId), labels: t.labels && t.labels.length ? t.labels : undefined, priority: 'p' + (t.priority || 4), parent: par ? clip(par.content || '', 80) : undefined };
    });
    let res;
    try { res = await sample.json(classifyPrompt(rows), { modelTier: opt.tier || 'default', signal: opt.signal }); }
    catch (e) { if (e && SAMPLE_OFF[e.code]) sampleBlocked = true; throw e; }
    if (!Array.isArray(res)) throw { code: 'invalid_json' };
    const at = nowIso();
    for (const r of res) {
      const t = r && S.tasks.get(String(r.id)); if (!t || (t.eis && t.eis.by === 'user')) continue;
      const nu = { important: !!r.important, urgent: r.urgent === 'yes' || r.urgent === 'no' ? r.urgent : 'auto', cat: CATS[r.cat] ? r.cat : 'other', reason: clip(String(r.reason || ''), 140), by: 'claude', at };
      const o = t.eis;
      if (!o || o.important !== nu.important || o.urgent !== nu.urgent || o.cat !== nu.cat || o.by !== 'claude' || o.reason !== nu.reason) A.updateTask(t.id, { eis: nu });
      done++;
    }
    if (opt.onProgress) opt.onProgress(Math.min(list.length, i + 40), list.length);
  }
  return done;
}
const sampleError = e => {
  const c = e && e.code;
  return c === 'not_granted' ? 'Claude is not allowed on this page, so tasks stay on the keyword rules.'
    : c === 'rate_limited' ? 'Claude is busy or your usage limit was reached. Try again later.'
    : c === 'session_expired' ? 'Sign in to Claude again, then retry.'
    : c === 'cancelled' ? 'Stopped.'
    : SAMPLE_OFF[c] ? 'Claude is not available in this view.' : 'Claude did not finish. Try again.';
};

/* ---- one-way pull of tasks that exist in Todoist but not here ---- */
const durMin = d => { const m = /^(\d+)\s*(m|h|d)/.exec(String(d || '')); return m ? +m[1] * (m[2] === 'h' ? 60 : m[2] === 'd' ? 1440 : 1) : null; };
function fromTodoist(t, pid, order) {
  const dd = t.dueDate ? String(t.dueDate) : '';
  return {
    content: t.content || '', description: t.description || '', projectId: pid, sectionId: t.sectionId || null, parentId: t.parentId || null, order,
    priority: Math.min(4, Math.max(1, parseInt(String(t.priority || 'p4').replace(/\D/g, ''), 10) || 4)), labels: t.labels || [],
    due: dd ? { date: dd.slice(0, 10), time: dd.length > 10 ? dd.slice(11, 16) : null, string: t.recurring ? String(t.recurring) : '', recurring: !!t.recurring } : null,
    deadline: t.deadlineDate || null, duration: durMin(t.duration), checked: false, completedAt: null, comments: [], todoistId: t.id, eis: null,
    createdAt: t.addedAt || nowIso(), updatedAt: nowIso(),
  };
}
async function pullTodoist(onStep) {
  const mcp = S.caps.mcp; if (!mcp) throw { code: 'capability_disabled' };
  const call = async (tool, input) => {
    const r = await mcp.callTool('Todoist', tool, input);
    let p = r ? (r.payload !== undefined ? r.payload : r.structuredContent) : null;
    if (typeof p === 'string') { try { p = JSON.parse(p); } catch (e) { p = null; } }
    if (!p || typeof p !== 'object') throw { code: 'bad_payload' };
    return p;
  };
  const made = { tasks: 0, projects: 0, sections: 0, labels: 0, partial: false }, gone = (S.sync && S.sync.gone) || {};
  onStep('Reading your Todoist projects');
  const tdProjects = (await call('find-projects', { limit: 200 })).projects || [];
  const ov = await call('get-overview', {});
  for (const p of tdProjects) {
    if (p.isArchived) continue;
    const pid = p.inboxProject ? 'inbox' : p.id;
    if (!S.projects.has(pid)) { put('projects', pid, { name: p.name, color: p.color || 'charcoal', viewStyle: p.viewStyle || 'list', isFavorite: !!p.isFavorite, order: p.childOrder || 0, description: p.description || '', isInbox: !!p.inboxProject, todoistId: p.id }); made.projects++; }
  }
  const secs = []; const walk = (list) => (list || []).forEach(p => { (p.sections || []).forEach(s => secs.push([p.id, s])); walk(p.children); });
  walk(ov.projects); if (ov.inbox) (ov.inbox.sections || []).forEach(s => secs.push(['inbox', s]));
  secs.forEach(([pid, s], i) => { if (!S.sections.has(s.id)) { put('sections', s.id, { projectId: pid, name: s.name, order: i + 1 }); made.sections++; } });
  try {
    const lb = await call('find-labels', { limit: 200 });
    (lb.labels || []).forEach(l => { if (!labelList().some(x => x.name === l.name)) { put('labels', String(l.id), { name: l.name, color: l.color || 'charcoal', order: l.order || 0, isFavorite: !!l.isFavorite }); made.labels++; } });
  } catch (e) { /* labels are optional */ }
  const fresh = [];
  for (const p of tdProjects) {
    if (p.isArchived) continue;
    const pid = p.inboxProject ? 'inbox' : p.id; onStep('Reading ' + p.name);
    let cursor = null, n = 0, pages = 0;
    do {
      const tr = await call('find-tasks', cursor ? { projectId: p.inboxProject ? 'inbox' : p.id, limit: 100, cursor } : { projectId: p.inboxProject ? 'inbox' : p.id, limit: 100 });
      for (const t of tr.tasks || []) { n++; if (!S.tasks.has(t.id) && !gone[t.id] && !t.checked) fresh.push(fromTodoist(t, pid, n)); }
      cursor = tr.hasMore ? (tr.nextCursor || tr.cursor || tr.next_cursor || null) : null;
      if (tr.hasMore && !cursor) made.partial = true;
    } while (cursor && ++pages < 30);
  }
  let k = 0;
  for (const t of fresh) {
    onStep('Adding ' + (++k) + ' of ' + fresh.length);
    try {
      const cr = await call('find-comments', { taskId: t.todoistId, limit: 10 });
      t.comments = (cr.comments || []).map(c => ({ id: c.id, content: c.content || '', postedAt: c.postedAt, attachment: c.fileAttachment && c.fileAttachment.url ? { url: c.fileAttachment.url, title: c.fileAttachment.title || c.fileAttachment.fileName || c.fileAttachment.url } : undefined }));
    } catch (e) { /* comments are optional */ }
    A.ensureLabels(t.labels);
    put('tasks', t.todoistId, t); made.tasks++;
    queueClassify(t.todoistId);
  }
  setSettings({ todoistPulledAt: nowIso() });
  return made;
}
const mcpError = e => {
  const c = e && e.code;
  return c === 'needs_reauth' ? 'Reconnect Todoist in claude.ai Settings, Connectors, then try again.'
    : c === 'server_not_connected' || c === 'server_not_found' ? 'Add the Todoist connector in claude.ai Settings, Connectors, then try again.'
    : c === 'not_in_manifest' || c === 'approval_required' || c === 'consent_required' || c === 'not_granted' ? 'Todoist access was not allowed for this page.'
    : c === 'blocked_by_policy' ? 'Your organization blocks this Todoist tool here.'
    : c === 'capability_disabled' || c === 'capability_removed' ? 'Connectors are not available in this view. Open the page on claude.ai.'
    : c === 'bad_payload' ? 'Todoist answered in a format this page did not expect.'
    : 'Todoist did not answer. Try again in a minute.';
};

/* ===== Task story: status, history, and the notes written into an Obsidian vault =====
   Every task carries a log (what changed, when), an optional story (a short "what happened and why", written by
   Claude in the nightly review) and a status. The same data becomes one Markdown note per task in the vault,
   plus index notes, so a person or a Claude session can read where things stand without opening the app. */
const STATUS = { todo: 'Not started', doing: 'Ongoing', waiting: 'Waiting', done: 'Done', notneeded: 'Not needed' };
/* How a task leaves the list. A closed task (checked) says why it is gone: closedAs is 'done' or 'notneeded', closedWhy is
   one optional line (the reason, or what came of it), closedBy is 'you' or 'claude'. A task closed before these fields
   existed has none of them and reads as done. Nothing is closed without an outcome, and closing is not erasing. */
const CLOSE_REASONS = ['Plan changed', 'Solved itself', 'Someone else did it', 'Too late', 'Duplicate'];
const closedAs = t => (!t || !t.checked ? null : t.closedAs === 'notneeded' ? 'notneeded' : 'done');
const closedWhy = t => (t && t.checked ? String(t.closedWhy || '').trim() : '');
const noDot = s => String(s || '').replace(/[.\s]+$/, '');
const closeNote = (as, why) => (as === 'notneeded' ? 'Not needed' : 'Completed') + (why ? ': ' + why : '');
function statusOf(t) {
  if (t.checked) return closedAs(t);
  if (t.status === 'todo' || t.status === 'doing' || t.status === 'waiting') return t.status;
  const sec = t.sectionId && S.sections.get(t.sectionId), sn = sec ? String(sec.name).toLowerCase() : '';
  if (/wait|block|待ち|保留/.test(sn)) return 'waiting';
  if (/doing|progress|進行/.test(sn)) return 'doing';
  if ((t.comments || []).length || (t.story && t.story.text) || kidsOf(t.id).some(k => k.checked)) return 'doing';
  return 'todo';
}

/* ---- the log: a map, so entries added on two devices at once are both kept ---- */
let logSeq = 0;      // keeps entries written in the same instant in the order they happened
const logKey = () => Date.now().toString(36) + (logSeq++ % 1296).toString(36).padStart(2, '0') + Math.random().toString(36).slice(2, 5);
const logAdd = (t, text, extra) => ({ ...((t && t.log) || {}), [logKey()]: { at: nowIso(), by: 'you', text, ...(extra || {}) } });
const plainText = s => String(s || '').replace(/!?\[([^\]]*)\]\([^)]*\)/g, '$1').replace(/[*_`~]/g, '').replace(/\s+/g, ' ').trim();
/** Plain words for what an edit changed. Empty when nothing worth remembering changed. */
function changeNotes(t, f) {
  const out = [], st = S.settings, day = d => fmtDay(d, st, true);
  if ('content' in f && f.content !== t.content) out.push('Renamed. Before: "' + clip(plainText(titleOf(t)), 70) + '"');
  if ('checked' in f && !!f.checked !== !!t.checked) out.push(f.checked ? closeNote(f.closedAs, f.closedWhy) : 'Reopened');
  else if (t.checked && ('closedAs' in f || 'closedWhy' in f)) {
    const was = closedAs(t), now = 'closedAs' in f ? (f.closedAs === 'notneeded' ? 'notneeded' : 'done') : was, w = 'closedWhy' in f ? String(f.closedWhy || '').trim() : closedWhy(t);
    if (now !== was) out.push('Changed to ' + (now === 'notneeded' ? 'not needed' : 'done') + (w ? ': ' + w : ''));
    else if (w !== closedWhy(t)) out.push(w ? (now === 'notneeded' ? 'Reason: ' : 'Result: ') + w : now === 'notneeded' ? 'Reason removed' : 'Result removed');
  }
  if ('due' in f) {
    const a = (t.due && t.due.date) || null, b = (f.due && f.due.date) || null, ar = (t.due && t.due.recurring && t.due.string) || '', br = (f.due && f.due.recurring && f.due.string) || '';
    if (a !== b) out.push(f.lastCompletedAt ? 'Completed this round. Next: ' + day(b) : !a ? 'Date set to ' + day(b) : !b ? 'Date removed (was ' + day(a) + ')' : 'Date moved from ' + day(a) + ' to ' + day(b));
    else if (ar !== br) out.push(br ? 'Now repeats: ' + br : 'No longer repeats');
  }
  if ('deadline' in f && (f.deadline || null) !== (t.deadline || null)) out.push(f.deadline ? 'Deadline set to ' + day(f.deadline) : 'Deadline removed');
  if ('priority' in f && (f.priority || 4) !== (t.priority || 4)) out.push('Priority changed from P' + (t.priority || 4) + ' to P' + (f.priority || 4));
  if ('projectId' in f && (f.projectId || 'inbox') !== (t.projectId || 'inbox')) out.push('Moved to ' + projName(f.projectId));
  else if ('sectionId' in f && (f.sectionId || null) !== (t.sectionId || null)) { const s = f.sectionId && S.sections.get(f.sectionId); out.push(s ? 'Moved to section ' + s.name : 'Moved out of its section'); }
  if ('status' in f && (f.status || null) !== (t.status || null)) out.push(f.status ? 'Status set to ' + STATUS[f.status].toLowerCase() : 'Status back to automatic');
  if ('eis' in f && f.eis && f.eis.by === 'user' && JSON.stringify(f.eis) !== JSON.stringify(t.eis || null)) out.push('Placed in "' + BLOCK[eisOf({ ...t, ...f }, todayYmd()).q][0] + '" by hand');
  return out;
}

const byWhen = (a, b) => ((Date.parse(a.at) || 0) - (Date.parse(b.at) || 0)) || String(a.k || '').localeCompare(String(b.k || ''));
const logLines = t => Object.entries((t && t.log) || {}).filter(([, e]) => e && e.at && e.text).map(([k, e]) => ({ k, ...e })).sort(byWhen);
// A session may word its own closing line freely ("Finished: sent it", "done", "Marked as done"): any of these is taken.
const CLOSING = /^(completed?\b|done\b|finished\b|closed\b|closing\b|not needed|marked (as )?(done|completed?|not needed)|task (completed?|done|closed|finished))/i, ROUND = /^(completed this round|done this round|done this time|skipped this time|not needed this time)/i;
/** Whether a task's history states these words (a reason or a result), whatever the letter case, in a line where such
    words stand: a closing line, a line about a change of the outcome or the reason, or a line that kept them before a
    change. The line must state exactly them, behind its colon ("Not needed: Too late", "Reason: Too late"): words that
    only share letters with a line ("ok" in "the book was taken"), or that stand in a sentence that says something else,
    are not known. "Added" or "Date moved" hold no reason at all. also: a line that is about to be written. */
const KEEPS = /^(Changed to (done|not needed)|(Reason|Result): |Before this change: )/;
const saidIn = e => { const m = /^[^:]*:\s*([\s\S]*)$/.exec(String(e.text).replace(/^Before this change: /, '')); return m ? noDot(m[1].trim()).toLowerCase() : null; };   // also a reason of several lines
const logKnows = (t, w, also) => { const n = noDot(String(w).trim()).toLowerCase(); return !n || [...logLines(t), ...(also ? [also] : [])].some(e => (KEEPS.test(e.text) || (CLOSING.test(e.text) && !ROUND.test(e.text))) && saidIn(e) === n); };
/** Whether the history already holds the line for the close a task is in now. It is a closing line that no "Reopened"
    took back, written around the closing time: from two minutes before it (a session's own clock) to five minutes after
    it (a session that writes its line in a second step). A line about one round of a repeating task is not it, a line
    from before the task was reopened is not it, a line from long before the closing time belongs to an earlier close
    (the task was reopened without a line), a note written later that happens to begin with "Done" is a note, and a
    later "Changed to ..." is not it either. An open task needs none. */
function closingSaid(t) {
  if (!(t && t.checked && t.completedAt)) return true;
  const T = Date.parse(t.completedAt); let cur = null, held = null;
  for (const e of logLines(t)) {
    if (/^Reopening undone/.test(e.text)) { cur = held; held = null; }
    else if (/^Reopened/.test(e.text)) { held = cur; cur = null; }
    else if (CLOSING.test(e.text) && !ROUND.test(e.text)) { const at = Date.parse(e.at); if (at >= T - 120000 && at <= T + 300000) cur = e; }
  }
  return !!cur;
}
/** The line for the close a task is in now, when its history holds none (it was closed elsewhere, or long ago): built
    from its outcome fields. When the outcome or the reason was changed after that close, today's fields are no longer
    what the close was: the first "Changed to ..." line then tells what it was before (the other outcome), and nothing
    is known of its reason or of who closed it. A closing line in today's words would be untrue. */
function closingLine(t) {
  if (!(t && t.checked && t.completedAt) || closingSaid(t)) return null;
  const T = Date.parse(t.completedAt), since = logLines(t).filter(e => Date.parse(e.at) >= T - 1000);
  const turn = since.find(e => /^Changed to (done|not needed)/.test(e.text)), edited = since.some(e => /^(Reason|Result)(: | removed)/.test(e.text));
  const as = turn ? (/^Changed to not needed/.test(turn.text) ? 'done' : 'notneeded') : closedAs(t);
  const cl = { at: t.completedAt, by: turn ? 'app' : t.closedBy === 'claude' ? 'claude' : t.closedBy === 'you' ? 'you' : 'app', text: closeNote(as, turn || edited ? '' : closedWhy(t)) };
  // The history may hold this very line already: stored at an earlier change or reopening, and hidden from closingSaid by
  // a "Reopened" line that is dated after it (a session closed the task again and gave the close an earlier time). Then it
  // is said: it is neither shown nor stored a second time. That also goes for a stored line of this very moment that says
  // the same and more ("Completed: Paid" where the line built after a change is a bare "Completed"). A line with the same
  // words from another time belongs to another close and hides nothing.
  return logLines(t).some(e => Date.parse(e.at) === T && (e.text === cl.text || String(e.text).indexOf(cl.text + ': ') === 0)) ? null : cl;
}
/** Everything that happened to a task, oldest first: log entries, notes (comments), and what the dates imply. */
function timelineOf(t) {
  const ev = [], log = Object.entries(t.log || {}).filter(([, e]) => e && e.at && e.text);
  if (t.createdAt && !log.some(([, e]) => e.text === 'Added')) ev.push({ at: t.createdAt, by: 'app', text: t.todoistId ? 'Added in Todoist' : 'Added' });
  for (const [k, e] of log) ev.push({ k, at: e.at, by: e.by || 'you', text: e.text, link: e.link || null });
  for (const c of t.comments || []) ev.push({ at: c.postedAt || t.createdAt || '', by: 'note', text: c.content || '', note: true, link: c.attachment && c.attachment.url ? c.attachment.url : null });
  if (t.eis && t.eis.by === 'claude' && t.eis.at) ev.push({ at: t.eis.at, by: 'claude', text: 'Sorted into the matrix' + (t.eis.reason ? ': ' + t.eis.reason : '') });
  // The closing entry. The app writes one into the log itself; a task closed elsewhere gets it here.
  const cl = closingLine(t); if (cl) ev.push(cl);
  return ev.sort(byWhen);
}
const WHO = { you: 'You', claude: 'Claude', app: '', note: 'Note', todoist: 'Todoist' };
/** A plain outline for tasks that have no written story yet. Facts only: it never guesses a reason. */
function outlineOf(t) {
  const tl = timelineOf(t), st = S.settings, out = [], d = iso => fmtDay(ymd(new Date(iso)), st, true);
  const first = tl[0], moves = tl.filter(e => /^Date moved/.test(e.text)), notes = tl.filter(e => e.note), s = statusOf(t);
  if (first && first.at) out.push((t.todoistId ? 'Added in Todoist on ' : 'Added on ') + d(first.at) + '.');
  if (moves.length) out.push('The date was moved ' + (moves.length === 1 ? 'once' : moves.length + ' times') + '. Last change: ' + moves[moves.length - 1].text.replace(/^Date moved /, '') + '.');
  if (notes.length) out.push(notes.length + (notes.length === 1 ? ' note' : ' notes') + '. Latest (' + d(notes[notes.length - 1].at) + '): ' + clip(plainText(notes[notes.length - 1].text), 160));
  const cw = noDot(closedWhy(t)), when = t.completedAt ? ' on ' + d(t.completedAt) : '', who = t.closedBy === 'claude' ? ' by Claude' : '';
  out.push(s === 'done' ? 'Completed' + when + who + (cw ? ': ' + cw : '') + '.' : s === 'notneeded' ? 'Closed as not needed' + when + who + (cw ? ': ' + cw : '') + '.'
    : s === 'waiting' ? 'Waiting on someone or something.' : s === 'doing' ? 'Ongoing.' : 'Not started yet.');
  return out;
}
const storyStale = t => !!(t.story && t.story.at) && timelineOf(t).filter(e => (Date.parse(e.at) || 0) > Date.parse(t.story.at) + 1000 && e.by !== 'claude').length;

/* ---- Markdown notes (relative links, front matter, one index per folder) ---- */
const obsCfg = () => { const o = S.settings.obsidian || {}; return { vault: String(o.vault || '').trim(), folder: String(o.folder || 'GSD list').replace(/^[\\/]+|[\\/]+$/g, '').trim() || 'GSD list' }; };
const safeName = s => clip(plainText(s).replace(/[\\/:*?"<>|#^\[\]()%]/g, ' ').replace(/\s+/g, ' ').trim(), 64).replace(/…$/, '').replace(/[. ]+$/, '').trim() || 'Task';
const noteName = t => t.note || safeName(titleOf(t)) + ' - ' + String(t.id).slice(-6);
const mdLink = (label, file) => '[' + String(label).replace(/[\[\]]/g, ' ').replace(/\s+/g, ' ').trim() + '](' + encodeURIComponent(file + '.md').replace(/%2F/g, '/') + ')';
const yq = s => '"' + String(s).replace(/\\/g, '\\\\').replace(/"/g, '\\"').replace(/[\r\n]+/g, ' ') + '"';
const stampOf = iso => { const d = new Date(iso); return isNaN(d) ? '' : ymd(d) + ' ' + pad2(d.getHours()) + ':' + pad2(d.getMinutes()); };
const appLink = id => (GSD && /^https?:$/.test(location.protocol) ? location.origin + location.pathname + '#task-' + id : '');
function noteOf(t) {
  const st = S.settings, e = eisOf(t, todayYmd()), s = statusOf(t), tl = timelineOf(t), di = dueInfo(t.due, st), title = plainText(titleOf(t)) || 'Task';
  const par = t.parentId && S.tasks.get(t.parentId), kids = kidsOf(t.id).filter(k => !isHeading(k)), link = appLink(t.id);
  const L = ['---', 'title: ' + yq(title), 'date: ' + ymd(new Date(t.createdAt || nowIso())), 'tags: [gsd-list, gsd-' + STATUS[s].toLowerCase().replace(/\s+/g, '-') + ']',
    'gsd_id: ' + yq(t.id), 'status: ' + yq(STATUS[s]), 'block: ' + yq(BLOCK[e.q][0]), 'project: ' + yq(projName(t.projectId))];
  if (t.due && t.due.date) L.push('due: ' + t.due.date);
  if (t.deadline) L.push('deadline: ' + t.deadline);
  const cw = noDot(closedWhy(t));
  if (t.checked && t.completedAt) L.push('closed: ' + ymd(new Date(t.completedAt)));
  if (t.checked && t.closedAs) L.push('closed_as: ' + closedAs(t));
  if (cw) L.push('closed_why: ' + yq(cw));
  if (t.checked && t.closedBy) L.push('closed_by: ' + (t.closedBy === 'claude' ? 'claude' : 'you'));
  L.push('priority: P' + (t.priority || 4), '---', '', '# ' + title, '');
  L.push('**Status:** ' + STATUS[s] + (cw ? '. **' + (s === 'notneeded' ? 'Why' : 'Result') + ':** ' + cw : '') + (t.checked ? '' : '. **Block:** ' + BLOCK[e.q][0] + ' (' + BLOCK[e.q][1] + ')') + (di && !t.checked ? '. **Due:** ' + di.text + (t.due.recurring ? ' (' + t.due.string + ')' : '') : '') + '. **Project:** ' + projName(t.projectId) + '.');
  if (link) L.push('', '[Open this task in GSD list](' + link + ')');
  L.push('', '## What happened and why', '');
  if (t.story && t.story.text) { L.push(String(t.story.text).trim()); const n = storyStale(t); L.push('', '*Summary written ' + stampOf(t.story.at) + (n ? '. ' + n + (n === 1 ? ' newer entry is' : ' newer entries are') + ' in the full history below' : '') + '.*'); }
  else { outlineOf(t).forEach(x => L.push('- ' + x)); L.push('', '*Automatic outline. Claude writes the story with the reasons in the nightly review.*'); }
  if (t.description && String(t.description).trim()) L.push('', '## Details', '', String(t.description).trim());
  if (kids.length) { L.push('', '## Sub-tasks', ''); kids.forEach(k => L.push('- [' + (k.checked ? 'x' : ' ') + '] ' + mdLink(plainText(titleOf(k)) || 'Task', noteName(k)))); }
  L.push('', '> [!note]- Full history (' + tl.length + (tl.length === 1 ? ' entry' : ' entries') + ')');
  tl.forEach(x => {
    const lines = String(x.text || '').split(/\r?\n/), who = WHO[x.by] == null ? x.by : WHO[x.by];
    L.push('> - **' + stampOf(x.at) + '**' + (who ? ' ' + who + ':' : '') + ' ' + lines[0] + (x.link ? ' ([link](' + x.link + '))' : ''));
    lines.slice(1).forEach(l => L.push('>   ' + l));
  });
  const rel = []; if (par) rel.push(mdLink(plainText(titleOf(par)) || 'Parent task', noteName(par))); kids.forEach(k => rel.push(mdLink(plainText(titleOf(k)) || 'Task', noteName(k))));
  L.push('', 'Related: ' + (rel.length ? rel.join(', ') : 'none'), 'Up: ' + (t.checked ? '[Closed tasks](DONE.md)' : '[Open tasks](INDEX.md)'), '');
  return L.join('\n');
}
/** Every file the vault folder should hold: { 'INDEX.md': text, 'Tasks/INDEX.md': text, 'Tasks/DONE.md': text, 'Tasks/<name>.md': text }.
    DONE.md lists every closed task under "Done" or "Not needed" (the file keeps its name, so old links still work). */
function vaultFiles() {
  const today = todayYmd(), st = S.settings, tasks = [...S.tasks.values()].filter(t => !isHeading(t)), open = tasks.filter(t => !t.checked), done = tasks.filter(t => t.checked);
  const files = {}, n = { doing: 0, waiting: 0, todo: 0 };
  tasks.forEach(t => { files['Tasks/' + noteName(t) + '.md'] = noteOf(t); });
  open.forEach(t => { n[statusOf(t)]++; });
  const line = (t, e) => { const di = dueInfo(t.due, st), cat = e && CATS[e.cat] ? CATS[e.cat][0] : ''; return mdLink(plainText(titleOf(t)) || 'Task', noteName(t)) + ': ' + [STATUS[statusOf(t)].toLowerCase(), di ? 'due ' + di.text : '', cat, e && e.reason ? e.reason : ''].filter(Boolean).join(' · '); };
  const Q = { 1: [], 2: [], 3: [], 4: [] }, rest = [];
  open.forEach(t => { if (inMatrix(t)) { const r = { t, e: eisOf(t, today) }; Q[r.e.q].push(r); } else rest.push(t); });
  [1, 2, 3, 4].forEach(k => Q[k].sort(eisCmp));
  const I = ['---', 'title: "Open tasks"', 'date: ' + today, 'tags: [gsd-list]', '---', '', '# Open tasks', '', open.length + ' open: ' + n.doing + ' ongoing, ' + n.waiting + ' waiting, ' + n.todo + ' not started. Written ' + stampOf(nowIso()) + '.', ''];
  [1, 2, 3, 4].forEach(k => { I.push('## ' + BLOCK[k][0] + ' (' + BLOCK[k][1] + ', ' + Q[k].length + ')', ''); Q[k].forEach((r, i) => I.push((i + 1) + '. ' + line(r.t, r.e))); if (!Q[k].length) I.push('Nothing here.'); I.push(''); });
  if (rest.length) { I.push('## Sub-tasks without a date (' + rest.length + ')', ''); rest.forEach(t => I.push('- ' + line(t, null))); I.push(''); }
  I.push('Related: [Closed tasks](DONE.md)', 'Up: [GSD list](../INDEX.md)', '');
  files['Tasks/INDEX.md'] = I.join('\n');
  done.sort((a, b) => String(b.completedAt || '').localeCompare(String(a.completedAt || '')));
  const fin = done.filter(t => closedAs(t) === 'done'), nn = done.filter(t => closedAs(t) === 'notneeded');
  const cline = t => { const cw = noDot(closedWhy(t)); return '- ' + mdLink(plainText(titleOf(t)) || 'Task', noteName(t)) + ': ' + (closedAs(t) === 'notneeded' ? 'not needed' : 'done') + (t.completedAt ? ' ' + fmtDay(ymd(new Date(t.completedAt)), st, true) : '') + (t.closedBy === 'claude' ? ', closed by Claude' : '') + (cw ? '. ' + (closedAs(t) === 'notneeded' ? 'Why: ' : 'Result: ') + cw : ''); };
  const D = ['---', 'title: "Closed tasks"', 'date: ' + today, 'tags: [gsd-list]', '---', '', '# Closed tasks', '',
    done.length + ' closed: ' + fin.length + ' done, ' + nn.length + ' not needed. Newest first. A closed task stays here, so it is always clear why it left the list.', '',
    '## Done (' + fin.length + ')', ''];
  fin.forEach(t => D.push(cline(t))); if (!fin.length) D.push('Nothing here.');
  D.push('', '## Not needed (' + nn.length + ')', ''); nn.forEach(t => D.push(cline(t))); if (!nn.length) D.push('Nothing here.');
  D.push('', 'Related: [Open tasks](INDEX.md)', 'Up: [GSD list](../INDEX.md)', '');
  files['Tasks/DONE.md'] = D.join('\n');
  files['INDEX.md'] = ['---', 'title: "GSD list"', 'date: ' + today, 'tags: [gsd-list]', '---', '', '# GSD list', '',
    'Notes written by the GSD list app: one note per task with its status, a short story of what happened and why, and the full history behind a fold.',
    'The app rewrites these files. To add your own thoughts, write a note on the task in the app, or a separate note that links here.', '',
    '- [Open tasks](Tasks/INDEX.md): what is on the list now, by matrix block, the most urgent first (' + open.length + ')',
    '- [Closed tasks](Tasks/DONE.md): everything that left the list, as done or as not needed, newest first (' + done.length + ')', '',
    'Status words: not started, ongoing, waiting, done, not needed. Each task note links back to the task in the app.', ''].join('\n');
  return files;
}

/* ---- the vault mirror: writes the notes into a folder on this device (computers with Chrome or Edge) ---- */
const Vault = (() => {
  const v = { supported: typeof window.showDirectoryPicker === 'function', connected: false, paused: false, busy: false, name: '', last: null, count: 0, error: null };
  let dir = null, hashes = {}, timer = null, again = false;
  const hash = s => { let h = 5381; for (let i = 0; i < s.length; i++) h = ((h << 5) + h + s.charCodeAt(i)) | 0; return h + ':' + s.length; };
  const kv = () => (GSD && GSD.kv) || null;
  async function folderFor(path) { let d = dir; for (const p of path.split('/').filter(Boolean)) d = await d.getDirectoryHandle(p, { create: true }); return d; }
  async function writeFile(rel, text) {
    const i = rel.lastIndexOf('/'), d = await folderFor(obsCfg().folder + (i < 0 ? '' : '/' + rel.slice(0, i)));
    const fh = await d.getFileHandle(i < 0 ? rel : rel.slice(i + 1), { create: true }), w = await fh.createWritable();
    await w.write(text); await w.close();
  }
  async function sync(all) {
    if (!dir || v.paused || S.phase !== 'ready') return;
    if (v.busy) { again = true; return; }
    v.busy = true; if (all) emit();
    let n = 0; const was = v.error;
    try {
      // Give every task a fixed file name once, so links keep working when its title changes later.
      for (const t of S.tasks.values()) if (!t.note && !isHeading(t)) patch('tasks', t.id, { note: noteName(t) });
      const files = vaultFiles();
      const bad = [];
      for (const [rel, text] of Object.entries(files)) {
        const h = hash(text); if (!all && hashes[rel] === h) continue;
        try { await writeFile(rel, text); hashes[rel] = h; n++; }
        catch (e) { if (e && (e.name === 'NotAllowedError' || e.name === 'SecurityError')) throw e; bad.push(rel + ' (' + ((e && e.message) || 'not written') + ')'); }
      }
      v.count = Object.keys(files).length - bad.length; v.last = Date.now();
      v.error = bad.length ? bad.length + (bad.length === 1 ? ' note was' : ' notes were') + ' not written. First: ' + bad[0] : null;
      if (n && kv()) kv().set('vaultHashes', hashes);
    } catch (e) {
      if (e && (e.name === 'NotAllowedError' || e.name === 'SecurityError')) v.paused = true; else v.error = (e && e.message) || 'Could not write the notes.';
    } finally { v.busy = false; if (all || n || v.paused || v.error !== was) emit(); if (again) { again = false; schedule(); } }
  }
  function schedule(ms) { if (!dir || v.paused) return; clearTimeout(timer); timer = setTimeout(() => sync(false), ms == null ? 4000 : ms); }
  async function adopt(handle, fresh) {
    dir = handle; v.connected = true; v.paused = false; v.name = handle.name; v.error = null;
    if (fresh) hashes = {};
    if (kv()) { await kv().set('vaultDir', handle); if (fresh) await kv().set('vaultHashes', {}); }
    if ((S.settings.obsidian || {}).vault !== handle.name) setSettings({ obsidian: { vault: handle.name } });
    emit(); await sync(!!fresh);
  }
  async function connect() {
    if (!v.supported) return;
    let handle; try { handle = await window.showDirectoryPicker({ id: 'gsd-vault', mode: 'readwrite' }); } catch (e) { return; }
    let isVault = true; try { await handle.getDirectoryHandle('.obsidian'); } catch (e) { isVault = false; }
    if (isVault) { await adopt(handle, true); UI.toast('Notes are now written to ' + handle.name + '/' + obsCfg().folder + '.'); }
    else UI.confirm({ title: 'This does not look like a vault', text: '"' + handle.name + '" has no .obsidian folder inside. Choose the vault folder itself, or the links from tasks into Obsidian will not find the notes. Use "' + handle.name + '" anyway?', ok: 'Use it anyway', onOk: () => adopt(handle, true) });
  }
  async function resume() { if (!dir) return; try { if ((await dir.requestPermission({ mode: 'readwrite' })) === 'granted') { v.paused = false; emit(); sync(false); } } catch (e) { /* ignore */ } }
  async function disconnect() { dir = null; v.connected = false; v.paused = false; v.name = ''; hashes = {}; if (kv()) { await kv().set('vaultDir', null); await kv().set('vaultHashes', {}); } emit(); }
  /** Called once the tasks are loaded: picks up the folder chosen earlier on this device. */
  async function restore() {
    if (!v.supported || !kv()) return;
    try {
      const handle = await kv().get('vaultDir'); if (!handle || !handle.queryPermission) return;
      hashes = (await kv().get('vaultHashes')) || {};
      dir = handle; v.connected = true; v.name = handle.name;
      v.paused = (await handle.queryPermission({ mode: 'readwrite' })) !== 'granted';
      emit(); if (!v.paused) schedule(1500);
    } catch (e) { /* no saved folder */ }
  }
  return { state: () => v, connect, resume, disconnect, restore, schedule, flush: () => sync(false), syncNow: () => sync(true), rewrite: () => { hashes = {}; return sync(true); }, adopt };
})();
/** Opens the task's note in Obsidian. Where the vault is not mirrored on this device, the note is handed over through the clipboard. */
async function openInObsidian(t) {
  const o = obsCfg(), file = o.folder + '/Tasks/' + noteName(t), q = 'vault=' + encodeURIComponent(o.vault) + '&file=' + encodeURIComponent(file);
  if (!o.vault) { UI.toast('Tell the app the name of your Obsidian vault first.'); UI.settings('obsidian'); return; }
  const vs = Vault.state();
  if (vs.connected && !vs.paused) { await Vault.flush(); location.href = 'obsidian://open?' + q; return; }
  try { await navigator.clipboard.writeText(noteOf(t)); } catch (e) { UI.toast('The note could not be copied, so Obsidian was not opened.'); return; }
  UI.toast('Note copied. Obsidian opens and saves it as "' + noteName(t) + '".');
  location.href = 'obsidian://new?' + q + '&clipboard&overwrite';
}

/* ===== Shared UI pieces: popovers, menus, task rows and cards ===== */
let DRAG = null;                                   // { id } of the task being dragged
const SHUT = new Set(ls.get('shut', []));          // collapsed parents and sections (per device)
function toggleShut(key) { if (SHUT.has(key)) SHUT.delete(key); else SHUT.add(key); ls.set('shut', [...SHUT]); emit(); }

/* ---- the keyboard ---- */
/** KB.key: the last thing he did was press a key, not use the pointer or a finger. It decides whether the keyboard
    follows to the next task when a row leaves the list, and whether a box that opens takes the keyboard on a phone.
    KB.step counts what happens on the page (a message appears, he types) and KB.typed is its value at his latest
    typing: Ctrl+Z asks them whether anything was typed since the step behind the newest message was made. KB.fading
    counts the choices that are still fading out and are not saved yet; KB.as is the count at the moment such a choice
    was made, for the message that comes when it is saved. KB.pt is where the pointer or the finger last let go. */
const KB = { key: false, down: new Map(), step: 0, typed: 0, fading: 0, as: 0, pt: null, going: new Set() };   // going: the tasks whose close is chosen and not saved yet (their rows fade)
/** Whether an element takes typed text: a text field, not a checkbox, a button or a select. */
const isText = t => { const tag = t && t.tagName; return !!t && (tag === 'TEXTAREA' || !!t.isContentEditable || (tag === 'INPUT' && !/^(checkbox|radio|button|submit|reset|range|color|file|image)$/i.test(t.type || ''))); };
/** A key that is held down repeats. In this app a repeat never acts: a held Enter presses nothing and sends nothing
    (it only keeps adding lines in a long text), a held Esc closes one thing and not everything under it, a held shortcut
    runs once, and no held key goes on into what its first press opened or moved the keyboard to. Typing goes on only in
    the field the key was pressed in. Only the keys that move around or take away (arrows, Tab, Backspace) repeat everywhere. */
document.addEventListener('keydown', e => {
  if (e.isComposing || e.keyCode === 229) return;                                          // text that is being composed is never touched
  const k = String(e.key || ''), code = e.code || k, a = document.activeElement;
  if (!/^(Shift|Control|Alt|Meta|CapsLock)$/.test(k)) KB.key = true;
  if (!e.repeat) { KB.down.set(code, a); return; }
  if (/^(Arrow|Page|Home$|End$|Tab$|Backspace$|Delete$|Shift$|Control$|Alt$|Meta$)/.test(k)) return;
  const t = e.target, tag = t && t.tagName, text = isText(t);
  let ok;
  if (k === 'Escape') ok = false;
  else if (k === 'Enter') ok = text && tag !== 'INPUT' && KB.down.get(code) === a && !e.ctrlKey && !e.metaKey && !(t.dataset && t.dataset.enter === 'send' && !e.shiftKey);   // only where Enter adds a line, in the field it was pressed in
  else ok = (text && KB.down.get(code) === a) || (k === ' ' && (t === document.body || t === document.documentElement));   // a held Space still scrolls the page
  if (!ok) { e.preventDefault(); e.stopImmediatePropagation(); }
}, true);
document.addEventListener('keyup', e => { KB.down.delete(e.code || String(e.key || '')); }, true);
document.addEventListener('pointerdown', () => { KB.key = false; }, true);
// where the finger or the mouse really was when it let go (see askClose)
document.addEventListener('pointerup', e => { KB.pt = { x: e.clientX, y: e.clientY, t: e.timeStamp }; }, true);
document.addEventListener('input', e => { if (isText(e.target)) KB.typed = ++KB.step; }, true);   // typing only: a select or a checkbox that changes is no text

function PopView({ p, close }) {
  const ref = useRef(null), [pos, setPos] = useState(null), sheet = isPhone() && !p.opts.noSheet;
  useLayoutEffect(() => {
    const el = ref.current; if (!el || sheet) return;
    const W = window.innerWidth, H = window.innerHeight, w = el.offsetWidth, hh = el.offsetHeight, r = p.rect;
    let left = p.opts.align === 'right' ? r.right - w : r.left; left = Math.max(p.opts.over ? 4 : 8, Math.min(left, W - w - (p.opts.over ? 4 : 8)));
    let top = r.bottom + 4, up = false, max = null, low = false;
    if (p.opts.over) {
      // It lies on the point that was tapped (r.top): its first line is put under the finger, so a second tap on the same
      // spot always means that line. It opens downward when the whole of it fits, upward when only that fits. On a low
      // window neither fits: it then takes the side with more room and scrolls inside, still starting at the tapped point.
      // The sizes are measured here, so the styles can change without this losing its aim.
      // Its height is what it needs (scrollHeight), not what the styles have already cut it to on a very low window: only
      // then is it known that it has to scroll, and that an upward card must start at its lower end.
      const box = el.firstElementChild, f = el.querySelector('button'), er = el.getBoundingClientRect(), fr = f ? f.getBoundingClientRect() : { top: er.top, height: 0 }, hh = Math.max(el.offsetHeight, el.scrollHeight);
      const cs = box ? getComputedStyle(box) : null, padT = cs ? parseFloat(cs.paddingTop) || 0 : 0, padB = cs ? parseFloat(cs.paddingBottom) || 0 : 0;
      const half = fr.height / 2, slack = Math.max(0, half - 6), lo = 8, hi = H - 8, y = r.top;
      let a = y - (fr.top - er.top) - half;                                                // its top edge when it opens downward
      const b = y + half + padB;                                                           // its bottom edge when it opens upward (the styles turn it over)
      // The head (the task's name and what else the choice does) lies above the first line. Right under the top of the
      // window there is no room for it there: it then goes below the lines (the styles do that), so that all of it can
      // still be read before the second tap, and the card never reaches above the window.
      low = a + slack < 0; if (low) a = y - padT - half;
      // At the very edge of the screen it may move a little, never so far that the line leaves the finger.
      const dTop = Math.max(a, Math.min(lo, a + slack)), uBot = Math.min(b, Math.max(hi, b - slack)), roomD = hi - dTop, roomU = uBot - lo;
      up = hh > roomD && (hh <= roomU || roomU > roomD);
      const room = Math.max(0, up ? roomU : roomD);
      max = room;                                                                          // its own limit, always: the styles' limit must never cut it shorter than this reckoning assumes
      top = up ? uBot - Math.min(hh, room) : dTop;
      low = low && !up;
    } else if (top + hh > H - 8) { const above = r.top - hh - 4; top = above >= 8 ? above : Math.max(8, H - hh - 8); }
    setPos({ left, top, up, max, low });
  }, []);
  // An upward card that has to scroll starts at its lower end, where its first line is (whatever made it scroll).
  // How far the placing itself let it reach over the window's edge is kept for the rule below.
  const edge = useRef(null);
  useLayoutEffect(() => {
    const el = ref.current; if (!el || !pos) return;
    if (pos.up && el.scrollHeight > el.clientHeight + 1) el.scrollTop = el.scrollHeight;
    const q = el.getBoundingClientRect(); edge.current = { above: Math.max(0, -q.top), below: Math.max(0, q.bottom - window.innerHeight) };
  }, [pos]);
  // The close card is placed once, on the point that was tapped. When the window changes so that this is no longer true
  // (a phone is turned, a window is made narrower, or so low that the card is cut), it closes, as with Esc, instead of
  // waiting where nobody sees it: nothing is saved. A window that only grows leaves it where the finger is, also when
  // the page behind it moves (the on-screen keyboard goes down under a search result): the second tap still finds its
  // line. In a window that got lower it closes when its circle is no longer where it was.
  useEffect(() => {
    if (!p.opts.over) return;
    const at = p.opts.at, w0 = window.innerWidth, h0 = window.innerHeight, a0 = at ? at.getBoundingClientRect() : null;
    const onSize = () => {
      const el = ref.current, r = el ? el.getBoundingClientRect() : null, e0 = edge.current || { above: 0, below: 0 }, H = window.innerHeight;
      if (!r || window.innerWidth !== w0 || -r.top > e0.above + 1 || r.bottom - H > e0.below + 1) { close(); return; }
      if (H >= h0) return;
      const a = at && at.isConnected ? at.getBoundingClientRect() : null;
      if (at && (!a || Math.abs(a.top - a0.top) > 1 || Math.abs(a.left - a0.left) > 1)) close();
    };
    window.addEventListener('resize', onSize); return () => window.removeEventListener('resize', onSize);
  }, []);
  const style = sheet ? null : { left: (pos ? pos.left : -9999) + 'px', top: (pos ? pos.top : -9999) + 'px', width: p.opts.width ? p.opts.width + 'px' : null, maxHeight: pos && pos.max != null ? pos.max + 'px' : null };
  return html`<div class=${cx('popwrap', sheet && 'sheetwrap')} onMouseDown=${e => { if (e.target === e.currentTarget) close(); }} onClick=${stop}>
    <div ref=${ref} class=${cx('pop', sheet && 'sheet', pos && pos.up && 'up', pos && pos.low && 'low')} style=${style} role=${p.opts.over ? null : 'dialog'}>${p.render(close, p.rect)}</div></div>`;
}

function MI({ icon, label, right, onClick, danger, on, close }) {
  return html`<button class=${cx('mi', danger && 'danger', on && 'on')} onClick=${e => { e.stopPropagation(); if (close) close(); if (onClick) onClick(e); }}>
    ${icon ? html`<span class="ic">${typeof icon === 'string' ? html`<${Ic} n=${icon} s=${18}/>` : icon}</span>` : null}
    <span class="tx">${label}</span>${right ? html`<span class="rt">${right}</span>` : null}${on ? html`<${Ic} n="check" s=${14}/>` : null}</button>`;
}
const Flag = ({ p, s = 18 }) => html`<span style=${{ color: 'var(--p' + p + ')', display: 'inline-grid' }}><${Ic} n=${p < 4 ? 'flagf' : 'flag'} s=${s}/></span>`;
const ProjIcon = ({ p, s = 18 }) => (!p || p.isInbox || p.id === 'inbox' ? html`<${Ic} n="inbox" s=${s}/>` : html`<${Hash} color=${p.color} s=${s}/>`);
/** Puts the cursor into a field when its box opens. Not on a phone that is used with fingers (the on-screen keyboard
    would cover the box), unless he came here with a keyboard. A narrow window on a computer is not a phone. */
function useFocus() { const r = useRef(null); useLayoutEffect(() => { if (r.current && (KB.key || !(isPhone() && isTouch()))) r.current.focus(); }, []); return r; }

function Chk({ t, onClick }) {
  const nn = closedAs(t) === 'notneeded';
  return html`<button class=${cx('chk', 'p' + (t.priority || 4), t.checked && 'on', nn && 'nn')} role="checkbox" aria-checked=${t.checked ? 'true' : 'false'} data-id=${t.id}
    aria-haspopup="menu" title=${t.checked ? 'Reopen or change' : 'Done or not needed'}
    aria-label=${(nn ? 'Not needed. Reopen or change: ' : t.checked ? 'Done. Reopen or change: ' : 'Done or not needed: ') + clip(t.content || '', 60)} onClick=${e => { e.stopPropagation(); onClick(e); }}><${Ic} n=${nn ? 'cross' : 'check'} s=${12}/></button>`;
}
/** One line under a closed task's name: why it was not needed, or what came of it. */
const WhyLine = ({ t }) => (closedWhy(t) ? html`<div class="t-desc t-why">${(closedAs(t) === 'notneeded' ? 'Why: ' : 'Result: ') + closedWhy(t)}</div>` : null);
/** The close step. A tap on a task's circle saves nothing: it opens this small card on the circle, with both answers at the
    same time. "Done" lies under the finger (a second tap on the same spot means done), "Not needed" is the next line, and
    one tap on a ready reason closes the task as not needed with that reason. A closed task gets "Reopen" first.
    While it is open the keyboard belongs to it: D, N and R choose, the arrows and Tab walk its lines as they are seen on
    the screen, and a key that is held down never chooses anything. `kb` says where the keyboard goes when the step is over. */
function CloseChoice({ t, close, run, kb }) {
  const was = useRef(!!(t && t.checked)), ref = useRef(null), keys = useRef(null), box = useRef(false), gone = !t || !!t.checked !== was.current;
  const home = () => setTimeout(() => kbHome(kb), 0);
  // What the card offers (its lines and what else the choice does) is fixed when it opens. When the task changes under
  // it (another device, a Claude session) so that it would offer something else, or its lines would move away from under
  // the finger, it closes and says so: a second tap on the same spot never saves what the first tap did not show. The
  // same when the task was closed, reopened or deleted elsewhere meanwhile (gone), but not after his own choice.
  // The message says what happened. It tells him to tap the circle again only when that circle is still there: when the
  // row has left the list, the next task's circle lies at that spot. (picked is a safety net: his own pick takes the
  // card away in the same moment, so it never draws itself as gone after it.)
  const offer = useRef(null), moved = useRef(false), picked = useRef(false), OPEN = ' while its card was open. Nothing was saved';
  useEffect(() => { if (gone) { close(); if (!picked.current) UI.toast('This task was ' + (!t ? 'deleted' : t.checked ? 'closed' : 'reopened') + ' elsewhere' + OPEN + '.'); } }, [gone]);
  useEffect(() => { if (moved.current) { moved.current = false; close(); UI.toast('This task changed' + OPEN + (kb && kb.el && kb.el.isConnected && kb.el.dataset.id === kb.id ? ': tap its circle again.' : '.')); } });
  useLayoutEffect(() => {
    const b = ref.current && ref.current.querySelector('button'); if (b) b.focus({ preventScroll: true });
    const h = e => { if (keys.current) keys.current(e); };
    document.addEventListener('keydown', h, true);
    // when the card closes the keyboard goes back to where it was, unless the Not needed box opens next: that one gives it back when it closes
    return () => { document.removeEventListener('keydown', h, true); if (!box.current) home(); };
  }, []);
  if (gone) return null;
  const id = t.id, as = closedAs(t), rd = t.checked ? null : roundOf(t), rec = !!(rd && rd.next), fade = run || (fn => fn());
  const kids = !t.checked && !rec ? descendants(id).filter(k => !k.checked).length : 0, along = closedWith(t).length, turn = turnedWith(t).length;
  // Asked again at the moment of saving: the task may have been closed on another device while the card was open or the row
  // was fading, or it may have got a date or a repeat since. A choice is saved only for the task as the card showed it.
  const open = () => { const c = S.tasks.get(id); return !!c && !c.checked; };
  const sig = () => { const c = S.tasks.get(id), d = (c && c.due) || {}; return c ? [!!c.checked, d.date || '', d.recurring ? d.string || '' : ''].join('|') : ''; };
  const shut = (o, why) => () => { const s0 = sig(); fade(() => { if (open() && sig() === s0) A.closeTask(id, o, why); home(); }); };   // the row has left the list by now: the keyboard moves on
  const ask = () => UI.notNeeded(id, home);
  const over = () => UI.toast('It does not repeat after this time any more. Nothing was saved: tap its circle again.');
  // [key, icon, label, what it does, true when it opens the Not needed box]
  const rows = t.checked ? [
    ['r', 'undo', 'Reopen', () => A.reopenTask(id, true)],
    as === 'done' ? ['n', 'notneeded', 'Change to not needed…', ask, true] : ['d', 'done', 'Change to done', () => { const c = S.tasks.get(id); if (c && c.checked) A.closeTask(id, 'done'); }],
  ] : rec ? [
    ['d', 'done', 'Done this time', () => { if (open() && !A.nextRound(id, 'done')) over(); }],          // its next date is gone since the card opened: closing for good is not what this line said
    ['n', 'notneeded', 'Skip this time', () => { if (open() && !A.nextRound(id, 'skip')) ask(); }],      // stopping for good is never one tap
  ] : [
    ['d', 'done', 'Done', shut('done')],
    ['n', 'notneeded', 'Not needed', shut('notneeded')],
  ];
  const more = t.checked ? (as === 'notneeded' ? 'Change the reason…' : null) : rec ? 'Say why, or stop for good…' : null;
  // what else this choice does, said before he picks
  const notes = [
    kids ? 'Also closes its ' + kids + (kids === 1 ? ' open sub-task.' : ' open sub-tasks.') : along ? 'Also reopens the ' + along + (along === 1 ? ' sub-task' : ' sub-tasks') + ' closed with it.' : '',
    turn ? 'A change of outcome also changes ' + (turn < along ? turn + ' of them.' : along === 1 ? 'it.' : 'them.') : '',   // not the ones that got their own outcome or reason since
    rd && rd.last ? 'Its last time: it does not repeat after this.' : rd && rd.unread ? 'It repeats (' + clip(String(t.due.string), 40) + '), but the app cannot work out its next date: this closes it for good.' : '',
  ].filter(Boolean);
  const name = plainText(titleOf(t)) || 'This task';
  const now = rows.map(r => r[2]).join('|') + '#' + (more || '') + '#' + notes.join('|');
  if (offer.current == null) offer.current = now; else if (offer.current !== now && !picked.current) moved.current = true;
  const pick = (fn, opens) => e => { if (e) e.stopPropagation(); if (moved.current) return; picked.current = true; box.current = !!opens; kb.all = [...document.querySelectorAll('.chk')]; close(); fn(); };
  // A card that scrolls inside brings the line that has the keyboard into sight. Only the card scrolls, never the page behind it.
  const show = b => {
    const p = b.closest('.pop'); if (!p || p.scrollHeight <= p.clientHeight + 1) return;
    const q = p.getBoundingClientRect(), n = p.querySelector('.cc-h'), hd = n ? n.getBoundingClientRect().height : 0, low = p.classList.contains('low'), r = b.getBoundingClientRect();
    const top = q.top + (low ? 0 : hd) + 2, bot = q.bottom - (low ? hd : 0) - 2;           // its head stays in sight while it scrolls: on top, or below the lines
    if (r.top < top) p.scrollTop -= top - r.top; else if (r.bottom > bot) p.scrollTop += r.bottom - bot;
  };
  keys.current = e => {
    const el = ref.current; if (!el || e.isComposing || e.keyCode === 229) return;
    const k = String(e.key || '').toLowerCase();
    if (k === 'escape' || e.metaKey || e.ctrlKey || e.altKey) return;                       // Esc closes the card (the app does that); other shortcuts are not the card's
    const eat = () => { e.preventDefault(); e.stopPropagation(); };
    // the lines in the order they are seen on the screen: a card that opened upward is turned over
    const bs = [...el.querySelectorAll('button')].map(b => [b, b.getBoundingClientRect()]).sort((p, q) => (Math.round(p[1].top) - Math.round(q[1].top)) || (p[1].left - q[1].left)).map(p => p[0]);
    const i = bs.indexOf(document.activeElement), first = Math.max(0, bs.indexOf(el.querySelector('button'))), to = j => { eat(); if (bs[j]) { bs[j].focus({ preventScroll: true }); show(bs[j]); } };
    if (k === 'tab') return to(i < 0 ? first : (i + (e.shiftKey ? -1 : 1) + bs.length) % bs.length);   // Tab stays in the card
    if (k === 'arrowdown' || k === 'arrowup') return to(i < 0 ? first : Math.max(0, Math.min(bs.length - 1, i + (k === 'arrowdown' ? 1 : -1))));   // no jump from one end to the other
    if (k === 'arrowright' || k === 'arrowleft') {                                         // sideways only among the reasons
      const j = i + (k === 'arrowright' ? 1 : -1);
      if (i >= 0 && bs[i].classList.contains('chip') && bs[j] && bs[j].classList.contains('chip')) to(j); else eat();
      return;
    }
    if (k === 'enter' || k === ' ') {
      // A key that is held down repeats: the Enter that opened the card must not also press "Done". Outside the card Enter only brings the keyboard into it.
      if (e.repeat) eat(); else if (i < 0) to(first);
      return;
    }
    const r = rows.find(x => x[0] === k), at = e.target, typing = at && (at.tagName === 'INPUT' || at.tagName === 'TEXTAREA' || at.tagName === 'SELECT' || at.isContentEditable);
    if (r && !typing) { eat(); if (!e.repeat) pick(r[3], r[4])(); }
  };
  // For a screen reader this is one menu, named after the task; what else the choice does is read with it, and every reason says what it is a reason for.
  return html`<div class="cc" ref=${ref} role="menu" aria-label=${(t.checked ? 'Reopen or change: ' : 'Done or not needed: ') + clip(name, 60)} aria-describedby=${notes.length ? 'cc-note' : null} onMouseDown=${e => { if (!e.target.closest('button')) e.preventDefault(); }}>
    <div class="cc-h"><div class="cc-t" aria-hidden="true">${name}</div>
      ${notes.length ? html`<div class="cc-note" id="cc-note">${notes.map(n => html`<div key=${n}>${n}</div>`)}</div>` : null}</div>
    ${rows.map(([k, icon, label, fn, opens]) => html`<button key=${k} class="mi" role="menuitem" aria-keyshortcuts=${k.toUpperCase()} onClick=${pick(fn, opens)}><span class="ic"><${Ic} n=${icon} s=${18}/></span><span class="tx">${label}</span><span class="rt only-d" aria-hidden="true"><span class="kbd">${k.toUpperCase()}</span></span></button>`)}
    ${more ? html`<button class="mi cc-more" role="menuitem" onClick=${pick(ask, true)}><span class="ic"></span><span class="tx">${more}</span></button>` : null}
    ${t.checked || rec ? null : html`<div class="cc-why" role="group" aria-label="Not needed because">
      <div class="cc-lb" aria-hidden="true">Not needed because</div>
      <div class="chips">${CLOSE_REASONS.map(r => html`<button key=${r} class="chip" role="menuitem" aria-label=${'Not needed because: ' + r} onClick=${pick(shut('notneeded', r))}>${r}</button>`)}<button class="chip" role="menuitem" aria-label="Not needed because: another reason" onClick=${pick(ask, true)}>Other…</button></div></div>`}
  </div>`;
}
/** Opens the close step on a circle, at the point that was tapped. `run` lets the row fade before the task leaves the list. */
function askClose(e, t, run) {
  const el = e.currentTarget;
  // A key press on a circle that was scrolled out of sight (it kept the keyboard while the list moved): the circle is
  // brought back into sight first, so that the card opens where it can be seen and never above the window.
  if (!(e.detail > 0)) {
    const v = el.getBoundingClientRect(), h = document.elementsFromPoint((v.left + v.right) / 2, (v.top + v.bottom) / 2).find(n => !n.closest('.toastbox'));   // a message that lies over the circle does not put it out of sight
    if (!h || !el.contains(h)) el.scrollIntoView({ block: 'center' });
  }
  const r = el.getBoundingClientRect(), x = (r.left + r.right) / 2;
  // At the edge of the screen a browser may report a tap at the middle of the circle instead of where the finger was:
  // the card is laid on the finger, so that the second tap on the same spot finds its first line.
  const pt = KB.pt, cy = e.detail > 0 && pt && e.timeStamp - pt.t < 700 && Math.abs(pt.x - e.clientX) < 30 && Math.abs(pt.y - e.clientY) < 30 ? pt.y : e.clientY;
  const y = cy > 0 ? Math.max(r.top - 12, Math.min(cy, r.bottom + 12)) : (r.top + r.bottom) / 2;                        // a key press gives no pointer position
  // Where the keyboard goes afterwards: back to this circle; in search to the search box (on a touch screen nowhere: the on-screen keyboard stays down).
  const find = el.closest('.find'), kb = { el, id: t.id, back: find ? (isTouch() ? null : find.querySelector('input')) : el, detail: !!el.closest('.detail'), all: [...document.querySelectorAll('.chk')] };
  UI.pop({ left: x - 22, right: x - 22, top: y, bottom: y }, close => html`<${CloseChoice} t=${S.tasks.get(t.id)} close=${close} run=${run} kb=${kb}/>`, { noSheet: true, over: true, at: el });
}
/** Gives the keyboard its place back when a close step is over: after Esc, after a choice, after the Not needed box.
    The circle that started the step gets it. When that circle has left the screen with its row and he works with the
    keyboard, the same task's circle gets it if the task is still in sight (it moved a little), otherwise the next
    task's circle does (or the one before). A choice made with the pointer moves nothing: not the keyboard to another
    task, and not the list to where the task went. */
function kbHome(kb) {
  const a = document.activeElement;
  if (a && a !== document.body && a.isConnected) return;                                   // something else has the keyboard already
  if (!kb || !kb.back || document.querySelector('.cc, .dlg')) return;                      // a card or a box is open: it settles this when it closes
  if (kb.back.isConnected) { kb.back.focus({ preventScroll: true }); return; }
  if (kb.back !== kb.el || !KB.key) return;                                                 // the search has closed; or he works with the pointer: nothing follows the task, and the list stays where it is
  const seen = c => { const r = c.getBoundingClientRect(); return r.bottom > 0 && r.top < window.innerHeight; };
  const same = [...document.querySelectorAll('.chk')].find(c => c.dataset.id === kb.id && !!c.closest('.detail') === kb.detail);
  const i = kb.all.indexOf(kb.el), near = i >= 0 ? kb.all.slice(i + 1).find(c => c.isConnected) || kb.all.slice(0, i).reverse().find(c => c.isConnected) : null;
  const next = same && (seen(same) || !near) ? same : near || same;                        // the list is not thrown to another day to follow the task
  if (next) next.focus();
}
/** Whether a close that was chosen and is not saved yet (its row fades) is about to change this task: its own, the close
    of a task above it (that takes its open sub-tasks along), or the close of one of its sub-tasks (that changes what its
    card says). A card opened now would be out of date within a moment. */
const kinGoing = t => {
  if (!KB.going.size) return false;
  for (let p = t, n = 0; p && n < 40; p = p.parentId && S.tasks.get(p.parentId), n++) if (KB.going.has(p.id)) return true;
  return descendants(t.id).some(k => KB.going.has(k.id));
};
function useComplete(t) {
  const [going, setGoing] = useState(false);
  // The choice is made now and saved after the fade: what he types in between comes after it (see Ctrl+Z).
  const fade = fn => { setGoing(true); KB.fading++; KB.going.add(t.id); const s0 = ++KB.step; setTimeout(() => { KB.fading--; KB.as = s0; try { fn(); } finally { KB.as = 0; KB.going.delete(t.id); setGoing(false); } }, 240); };
  return [going, e => { if (!going && !kinGoing(t)) askClose(e, t, fade); }];
}

function Meta({ t, showProj, showQ, noDate }) {
  const st = S.settings, today = todayYmd(), out = [], kids = kidsOf(t.id);
  const di = !t.checked ? dueInfo(t.due, st) : null;
  if (di && !noDate) out.push(html`<span class=${'m due ' + di.cls}><${Ic} n="cal" s=${12}/><span>${di.text}</span>${t.due.recurring ? html`<${Ic} n="repeat" s=${11}/>` : null}</span>`);
  else if (di && (t.due.time || t.due.recurring)) out.push(html`<span class=${'m due ' + (di.cls === 'over' ? 'over' : 'later')}>${t.due.time ? html`<${Ic} n="clock" s=${12}/><span>${t.due.time}</span>` : null}${t.due.recurring ? html`<${Ic} n="repeat" s=${11}/>` : null}</span>`);
  if (t.checked) { const nn = closedAs(t) === 'notneeded'; out.push(html`<span class=${cx('m out', nn && 'nn')}><${Ic} n=${nn ? 'notneeded' : 'done'} s=${12}/><span>${[nn ? 'Not needed' : 'Done', t.completedAt ? fmtStamp(t.completedAt) : '', t.closedBy === 'claude' ? 'by Claude' : ''].filter(Boolean).join(' · ')}</span></span>`); }
  if (t.deadline && !t.checked) { const n = diffDays(t.deadline, today); out.push(html`<span class=${cx('m dl', n < 0 ? 'over' : n <= 3 && 'near')} title="Deadline"><${Ic} n="target" s=${12}/><span>${fmtDay(t.deadline, st)}</span></span>`); }
  if (kids.length) out.push(html`<span class="m"><${Ic} n="sub" s=${12}/><span>${kids.filter(k => k.checked).length}/${kids.length}</span></span>`);
  if (t.comments && t.comments.length) out.push(html`<span class="m"><${Ic} n="comment" s=${12}/><span>${t.comments.length}</span></span>`);
  if (t.duration) out.push(html`<span class="m"><${Ic} n="clock" s=${12}/><span>${fmtDur(t.duration)}</span></span>`);
  for (const l of t.labels || []) out.push(html`<span class="m"><${Ic} n="tag" s=${12}/><span>${l}</span></span>`);
  if (showQ && inMatrix(t)) { const e = eisOf(t, today); out.push(html`<span class=${'qchip q' + e.q}>${QUAD[e.q].name}</span>`); }
  if (showProj) {
    const p = projOf(t.projectId), sec = t.sectionId && S.sections.get(t.sectionId);
    out.push(html`<span class="m proj"><span>${(p ? p.name : 'Inbox') + (sec ? ' / ' + sec.name : '')}</span><${ProjIcon} p=${p} s=${13}/></span>`);
  }
  return html`<div class="t-meta">${out}</div>`;
}

const keepDue = (t, date) => (date ? { date, time: t.due && t.due.date === date ? t.due.time || null : null, string: t.due && t.due.recurring ? t.due.string : '', recurring: !!(t.due && t.due.recurring) } : null);
function quickDates() {
  const today = todayYmd(), wd = fromYmd(today).getDay(), sat = addDays(today, (6 - wd + 7) % 7 || (wd === 6 ? 7 : 0)), toMon = ((8 - wd) % 7) || 7;
  return [
    { k: 'today', label: 'Today', icon: 'cal', color: 'var(--d-today)', date: today },
    { k: 'tom', label: 'Tomorrow', icon: 'sun', color: 'var(--d-tom)', date: addDays(today, 1) },
    { k: 'wkend', label: wd === 6 || wd === 0 ? 'Next weekend' : 'This weekend', icon: 'sofa', color: 'var(--p3)', date: wd === 0 ? addDays(today, 6) : sat },
    { k: 'nextwk', label: 'Next week', icon: 'nextwk', color: 'var(--d-week)', date: addDays(today, toMon) },
  ];
}

/** Deleting is for a task added by mistake. A task that is done or not needed is closed instead, so it stays under Closed. */
function askDelete(t) {
  if (isHeading(t)) { A.deleteTask(t.id); return; }
  const n = descendants(t.id).length;
  UI.confirm({ title: 'Delete this task?', ok: 'Delete', onOk: () => A.deleteTask(t.id), alt: t.checked ? null : { label: 'Not needed…', fn: () => UI.notNeeded(t.id) },
    text: 'Deleting is for a task added by mistake. It disappears' + (n ? ' with its ' + n + (n === 1 ? ' sub-task' : ' sub-tasks') : '') + ', and nothing records why. If it is done or not needed, close it that way: it stays under Closed.' });
}
/** Menu rows that close a task (done, or not needed with a reason) or reopen it. */
function closeItems(t, close) {
  const as = closedAs(t);
  if (t.checked) return html`
    <${MI} icon="done" label="Done" on=${as === 'done'} close=${close} onClick=${() => as !== 'done' && A.closeTask(t.id, 'done')}/>
    <${MI} icon="notneeded" label=${as === 'notneeded' ? 'Not needed: change the reason…' : 'Not needed…'} on=${as === 'notneeded'} close=${close} onClick=${() => UI.notNeeded(t.id)}/>
    <${MI} icon="undo" label="Reopen" close=${close} onClick=${() => A.reopenTask(t.id, true)}/>`;
  return html`
    <${MI} icon="done" label="Done" close=${close} onClick=${() => A.toggleTask(t.id)}/>
    <${MI} icon="notneeded" label="Not needed…" close=${close} onClick=${() => UI.notNeeded(t.id)}/>`;
}
function TaskMenu({ t, close, rect }) {
  const today = todayYmd(), e = eisOf(t, today), locked = t.eis && t.eis.by === 'user';
  const due = d => { A.updateTask(t.id, { due: keepDue(t, d) }); close(); };
  return html`<div class="menu">
    <${MI} icon="edit" label="Open task" close=${close} onClick=${() => UI.openTask(t.id)}/>
    <div class="msep"></div>
    <div class="mlab">Date</div>
    <div class="mrow">
      ${quickDates().map(q => html`<button class=${cx('ibtn', t.due && t.due.date === q.date && 'on')} title=${q.label} aria-label=${q.label} onClick=${() => due(q.date)} style=${{ color: q.color }}><${Ic} n=${q.icon} s=${20}/></button>`)}
      <button class="ibtn" title="No date" aria-label="No date" onClick=${() => due(null)}><${Ic} n="nodate" s=${20}/></button>
      <button class="ibtn" title="Pick a date" aria-label="Pick a date" onClick=${() => { close(); UI.pop(rect, c => html`<${Scheduler} due=${t.due} close=${c} onPick=${d => A.updateTask(t.id, { due: d })}/>`, { align: 'right' }); }}><${Ic} n="more" s=${20}/></button>
    </div>
    <div class="mlab">Priority</div>
    <div class="mrow">${[1, 2, 3, 4].map(p => html`<button class=${cx('ibtn', (t.priority || 4) === p && 'on')} title=${'Priority ' + p} aria-label=${'Priority ' + p} onClick=${() => { A.updateTask(t.id, { priority: p }); close(); }}><${Flag} p=${p} s=${20}/></button>`)}</div>
    ${isHeading(t) ? null : html`<div class="mlab">Matrix</div>
    <div class="mrow" style="flex-wrap:wrap;gap:4px">${[1, 2, 3, 4].map(q => html`<button class=${cx('qv q' + q, e.q === q && 'on')} onClick=${() => { setQuadrant(t.id, q); close(); }}>${QUAD[q].name}</button>`)}</div>
    ${locked ? html`<${MI} icon="spark" label="Let the rules decide again" close=${close} onClick=${() => clearQuadrant(t.id)}/>` : null}`}
    <div class="msep"></div>
    <${MI} icon="move" label="Move to…" close=${close} onClick=${() => UI.pop(rect, c => html`<${ProjectPicker} value=${t} close=${c} onPick=${w => A.moveTask(t.id, w)}/>`, { align: 'right' })}/>
    <${MI} icon="copy" label="Duplicate" close=${close} onClick=${() => A.duplicateTask(t.id)}/>
    ${isHeading(t) ? null : html`<div class="msep"></div><div class="mlab">${t.checked ? 'Closed as' : 'Close it as'}</div>${closeItems(t, close)}`}
    <div class="msep"></div>
    <${MI} icon="trash" label="Delete" danger close=${close} onClick=${() => askDelete(t)}/>
  </div>`;
}
const openTaskMenu = (anchor, t) => UI.pop(anchor, (close, rect) => html`<${TaskMenu} t=${S.tasks.get(t.id) || t} close=${close} rect=${rect}/>`, { align: 'right', width: 256 });
/** Right-click on a computer, long press on a phone: the task's menu (date, priority, close it as done or as not needed). */
const taskCtx = t => e => {
  if (e.target.closest('a, input, textarea')) return;
  e.preventDefault(); e.stopPropagation();
  const at = e.clientX > 0 || e.clientY > 0 ? { left: e.clientX, right: e.clientX, top: e.clientY, bottom: e.clientY } : e.currentTarget;   // the menu key gives no pointer position
  UI.pop(at, (close, rect) => html`<${TaskMenu} t=${S.tasks.get(t.id) || t} close=${close} rect=${rect}/>`, { width: 256 });
};

function ProjectPicker({ value, onPick, close }) {
  const [q, setQ] = useState(''), ref = useFocus(), rows = [];
  const add = p => { rows.push({ pid: p.id, sid: null, label: p.name, p }); for (const s of sectionsOf(p.id)) rows.push({ pid: p.id, sid: s.id, label: s.name, p, sub: true }); };
  add(projOf('inbox')); ix().projects.forEach(add);
  const f = q.trim().toLowerCase(), list = f ? rows.filter(r => r.label.toLowerCase().includes(f)) : rows;
  const cur = value ? (value.projectId || 'inbox') + '/' + (value.sectionId || '') : '';
  return html`<div style="min-width:260px"><input ref=${ref} id="proj-find" class="pin" placeholder="Type a project name" value=${q} onInput=${e => setQ(e.target.value)}/>
    <div class="menu" style="max-height:320px;overflow:auto">${list.length ? list.map(r => html`<${MI} key=${r.pid + '/' + r.sid} close=${close}
      icon=${r.sub ? html`<span style="padding-left:14px;display:inline-grid"><${Ic} n="desc" s=${16}/></span>` : html`<${ProjIcon} p=${r.p}/>`}
      label=${r.label} on=${cur === r.pid + '/' + (r.sid || '')} onClick=${() => onPick({ projectId: r.pid, sectionId: r.sid })}/>`) : html`<div class="mlab">No project matches.</div>`}</div></div>`;
}
function LabelPicker({ value, onChange }) {
  const [q, setQ] = useState(''), [sel, setSel] = useState(value || []), ref = useFocus();
  const all = labelList(), f = q.trim(), list = f ? all.filter(l => l.name.toLowerCase().includes(f.toLowerCase())) : all;
  const toggle = name => { const nx = sel.includes(name) ? sel.filter(x => x !== name) : [...sel, name]; setSel(nx); onChange(nx); };
  const exact = f && all.some(l => l.name.toLowerCase() === f.toLowerCase().replace(/\s+/g, '_'));
  return html`<div style="min-width:240px"><input ref=${ref} id="label-find" class="pin" placeholder="Type a label" value=${q} onInput=${e => setQ(e.target.value)}
      onKeyDown=${e => { if (e.isComposing || e.keyCode === 229) return; if (e.key === 'Enter' && f && !exact) { A.addLabel(f); toggle(f.replace(/\s+/g, '_')); setQ(''); } }}/>
    <div class="menu" style="max-height:300px;overflow:auto">
      ${list.map(l => html`<${MI} key=${l.id} icon=${html`<span style=${{ color: colorOf(l.color), display: 'inline-grid' }}><${Ic} n="tag" s=${18}/></span>`} label=${l.name} on=${sel.includes(l.name)} onClick=${() => toggle(l.name)}/>`)}
      ${f && !exact ? html`<${MI} icon="plus" label=${'Create "' + f + '"'} onClick=${() => { A.addLabel(f); toggle(f.replace(/\s+/g, '_')); setQ(''); }}/>` : null}
      ${!list.length && !f ? html`<div class="mlab">No labels yet. Type a name to create one.</div>` : null}
    </div></div>`;
}
const PriorityMenu = ({ value, onPick, close }) => html`<div class="menu">${[1, 2, 3, 4].map(p => html`<${MI} key=${p} icon=${html`<${Flag} p=${p}/>`} label=${'Priority ' + p} on=${(value || 4) === p} close=${close} onClick=${() => onPick(p)}/>`)}</div>`;

/** Links to a Todoist task open the same task here when it was imported. */
function onLinkClick(e) {
  const a = e.target.closest && e.target.closest('a[href]'); if (!a || a.dataset.ext) return;
  const m = /todoist\.com\/(?:app\/)?task\/(?:[^/?#]*-)?([A-Za-z0-9]+)(?:[?#]|$)/.exec(a.getAttribute('href') || '');
  if (m && S.tasks.has(m[1])) { e.preventDefault(); e.stopPropagation(); UI.openTask(m[1]); }
}

function TaskItem({ t, depth = 0, showProj, showQ, noDate, nest, sortable, showDone }) {
  const [editing, setEditing] = useState(false), [going, go] = useComplete(t), [dropOn, setDropOn] = useState(false);
  const kidsAll = nest ? kidsOf(t.id) : [], kids = showDone ? kidsAll : kidsAll.filter(k => !k.checked), shut = SHUT.has(t.id), head = isHeading(t);
  const sub = depth ? 'sub' + Math.min(3, depth) : '';
  if (editing) return html`<div class=${sub} style=${depth ? { marginLeft: Math.min(3, depth) * 28 + 'px' } : null}><${TaskEditor} task=${t} onDone=${() => setEditing(false)}/></div>`;
  const dnd = sortable && !isPhone() ? {
    draggable: true,
    onDragStart: e => { DRAG = { id: t.id }; e.dataTransfer.effectAllowed = 'move'; try { e.dataTransfer.setData('text/plain', t.id); } catch (_) { /* some browsers refuse */ } e.currentTarget.classList.add('dragging'); },
    onDragEnd: e => { DRAG = null; e.currentTarget.classList.remove('dragging'); setDropOn(false); },
    onDragOver: e => { if (DRAG && DRAG.id !== t.id) { e.preventDefault(); e.stopPropagation(); if (!dropOn) setDropOn(true); } },
    onDragLeave: () => setDropOn(false),
    onDrop: e => {
      e.preventDefault(); e.stopPropagation(); setDropOn(false); const d = DRAG; DRAG = null;
      if (d && d.id !== t.id && !descendants(d.id).some(x => x.id === t.id)) A.moveTask(d.id, { projectId: t.projectId || 'inbox', sectionId: t.sectionId || null, parentId: t.parentId || null, beforeId: t.id });
    },
  } : {};
  return html`<div class=${cx('task', sub, going && 'going', t.checked && 'done', head && 'head', dropOn && 'dropline')} ...${dnd} onContextMenu=${taskCtx(t)} onClick=${e => { onLinkClick(e); if (!e.defaultPrevented) UI.openTask(t.id); }}>
      ${sortable ? html`<span class="grip only-d" title="Drag to move"><${Ic} n="grip" s=${18}/></span>` : null}
      ${nest && kidsAll.length ? html`<button class=${cx('kid only-d', shut && 'shut')} aria-label=${shut ? 'Show sub-tasks' : 'Hide sub-tasks'} onClick=${e => { e.stopPropagation(); toggleShut(t.id); }}><${Ic} n="down" s=${16}/></button>` : null}
      ${head ? null : html`<${Chk} t=${t} onClick=${go}/>`}
      <div class="t-body">
        <div class="t-content">${mdInline(titleOf(t))}</div>
        ${t.description && !t.checked ? html`<div class="t-desc">${mdInline(firstLine(t.description))}</div>` : null}
        <${WhyLine} t=${t}/>
        <${Meta} t=${t} showProj=${showProj} showQ=${showQ} noDate=${noDate}/>
      </div>
      <div class="t-acts only-d" onClick=${stop}>
        <button class="ibtn" title="Edit" aria-label="Edit task" onClick=${() => setEditing(true)}><${Ic} n="edit" s=${20}/></button>
        <button class="ibtn" title="Set date" aria-label="Set date" onClick=${e => UI.pop(e.currentTarget, c => html`<${Scheduler} due=${t.due} close=${c} onPick=${d => A.updateTask(t.id, { due: d })}/>`, { align: 'right' })}><${Ic} n="cal" s=${20}/></button>
        <button class="ibtn" title="More" aria-label="More actions" onClick=${e => openTaskMenu(e.currentTarget, t)}><${Ic} n="more" s=${20}/></button>
      </div>
    </div>
    ${nest && !shut ? kids.map(k => html`<${TaskItem} key=${k.id} t=${k} depth=${depth + 1} nest sortable=${sortable} showQ=${showQ} showDone=${showDone}/>`) : null}`;
}

function TaskCard({ t, showProj, noDate, showQ }) {
  const [going, go] = useComplete(t), head = isHeading(t);
  const dnd = isPhone() ? {} : {
    draggable: true,
    onDragStart: e => { DRAG = { id: t.id }; e.dataTransfer.effectAllowed = 'move'; try { e.dataTransfer.setData('text/plain', t.id); } catch (_) { /* ignore */ } e.currentTarget.classList.add('dragging'); },
    onDragEnd: e => { DRAG = null; e.currentTarget.classList.remove('dragging'); },
  };
  return html`<div class=${cx('card', going && 'going', t.checked && 'done')} ...${dnd} onContextMenu=${head ? null : taskCtx(t)} onClick=${e => { onLinkClick(e); if (!e.defaultPrevented) UI.openTask(t.id); }}>
    ${head ? null : html`<${Chk} t=${t} onClick=${go}/>`}
    <div class="t-body">
      <div class="t-content" style=${head ? { fontWeight: 700 } : null}>${mdInline(titleOf(t))}</div>
      ${t.description && !t.checked ? html`<div class="t-desc">${mdInline(firstLine(t.description))}</div>` : null}
      <${WhyLine} t=${t}/>
      <${Meta} t=${t} showProj=${showProj} showQ=${showQ} noDate=${noDate}/>
    </div></div>`;
}
/** A board column that accepts dropped task cards. */
function BoardCol({ title, count, extra, onDropTask, children, footer }) {
  const [on, setOn] = useState(false);
  return html`<section class=${cx('bcol', on && 'dropon')}
    onDragOver=${e => { if (DRAG && onDropTask) { e.preventDefault(); if (!on) setOn(true); } }} onDragLeave=${e => { if (!e.currentTarget.contains(e.relatedTarget)) setOn(false); }}
    onDrop=${e => { e.preventDefault(); setOn(false); const d = DRAG; DRAG = null; if (d && onDropTask) onDropTask(d.id); }}>
    <div class="bcol-h"><span>${title}</span><span class="n">${count}</span><span class="sp"></span>${extra}</div>
    ${children}${footer}</section>`;
}
/** "+ Add task" line that turns into the inline editor. */
function AddLine({ defaults, label }) {
  const [open, setOpen] = useState(false);
  if (open) return html`<${TaskEditor} defaults=${defaults} keepOpen onDone=${() => setOpen(false)}/>`;
  return html`<button class="addline" onClick=${() => setOpen(true)}><span class="plus"><${Ic} n="plus" s=${14}/></span>${label || 'Add task'}</button>`;
}
const Empty = ({ icon, title, children }) => html`<div class="empty"><${Ic} n=${icon || 'done'} s=${44}/><b>${title}</b>${children}</div>`;

/* ===== Quick add / inline editor with natural-language recognition, and the scheduler ===== */
function parseQuick(text, ctx) {
  const ign = ctx.ignored || new Set(), toks = [], lower = text.toLowerCase();
  const B0 = i => i === 0 || /\s/.test(text[i - 1]), B1 = i => i >= text.length || /\s/.test(text[i]);
  let m;
  const reP = /(^|\s)(p[1-4]|!![1-4])(?=\s|$)/gi;
  while ((m = reP.exec(text))) { const start = m.index + m[1].length; toks.push({ start, end: start + m[2].length, type: 'priority', value: +m[2].slice(-1) }); }
  const reL = /(^|\s)@([^\s@#]+)/g;
  while ((m = reL.exec(text))) { const start = m.index + m[1].length; toks.push({ start, end: start + 1 + m[2].length, type: 'label', value: m[2] }); }
  const projs = [projOf('inbox'), ...ix().projects];
  for (let i = text.indexOf('#'); i >= 0; i = text.indexOf('#', i + 1)) {
    if (!B0(i)) continue; let best = null;
    for (const p of projs) { const n = (p.name || '').toLowerCase(); if (n && lower.startsWith(n, i + 1) && B1(i + 1 + n.length) && (!best || n.length > best.name.length)) best = p; }
    if (best) toks.push({ start: i, end: i + 1 + best.name.length, type: 'project', value: best.id });
  }
  const pid = (toks.find(t => t.type === 'project') || {}).value || ctx.projectId || 'inbox';
  const secs = sectionsOf(pid);
  for (let i = text.indexOf('/'); i >= 0 && secs.length; i = text.indexOf('/', i + 1)) {
    if (!B0(i)) continue; let best = null;
    for (const s of secs) { const n = (s.name || '').toLowerCase(); if (n && lower.startsWith(n, i + 1) && B1(i + 1 + n.length) && (!best || n.length > best.name.length)) best = s; }
    if (best) toks.push({ start: i, end: i + 1 + best.name.length, type: 'section', value: best.id });
  }
  for (const d of DateNL.scan(text, dateOpts())) toks.push({ start: d.start, end: d.end, type: d.type, value: d.value });
  const keep = [];
  for (const t of toks) {
    const tx = text.slice(t.start, t.end).toLowerCase();
    if (ign.has(tx) || keep.some(k => t.start < k.end && k.start < t.end)) continue;
    keep.push({ ...t, text: tx });
  }
  const dues = keep.filter(t => t.type === 'due'); let due = null;
  if (dues.length) { const endT = text.replace(/\s+$/, '').length; due = dues.find(t => t.end === endT) || dues.find(t => t.start === 0) || dues[0]; }
  const act = keep.filter(t => t.type !== 'due' || t === due).sort((a, b) => a.start - b.start);
  let content = '', last = 0;
  for (const t of act) { content += text.slice(last, t.start); last = t.end; }
  content = (content + text.slice(last)).replace(/[ \t]{2,}/g, ' ').replace(/ +([,.;])/g, '$1').trim();
  const out = { toks: act, content, labels: [] };
  for (const t of act) {
    if (t.type === 'due') { out.due = { date: t.value.date, time: t.value.time || null, string: t.value.recur ? t.value.string : '', recurring: !!t.value.recur }; if (t.value.duration) out.duration = t.value.duration; }
    else if (t.type === 'deadline') out.deadline = t.value.date;
    else if (t.type === 'priority') out.priority = t.value;
    else if (t.type === 'label') out.labels.push(t.value);
    else if (t.type === 'project') out.projectId = t.value;
    else if (t.type === 'section') out.sectionId = t.value;
  }
  return out;
}

function DuePill({ due, onOpen, onClear, label, icon }) {
  const di = due ? dueInfo(due, S.settings) : null;
  return html`<button class="pill" onClick=${onOpen} style=${di ? { color: 'var(--d-' + (di.cls === 'over' ? 'over' : di.cls === 'today' ? 'today' : di.cls === 'tom' ? 'tom' : di.cls === 'week' ? 'week' : 'later') + ')' } : null}>
    <${Ic} n=${icon || 'cal'} s=${16}/><span>${di ? di.text : label || 'Date'}</span>${due && due.recurring ? html`<${Ic} n="repeat" s=${13}/>` : null}
    ${due ? html`<span class="x" role="button" aria-label="Remove date" onClick=${e => { e.stopPropagation(); onClear(); }}><${Ic} n="close" s=${13}/></span>` : null}</button>`;
}

function TaskEditor({ task, defaults, big, keepOpen, onDone }) {
  const d0 = defaults || {}, src = task || d0;
  const [text, setText] = useState(task ? task.content || '' : d0.content || '');
  const [desc, setDesc] = useState(task ? task.description || '' : '');
  const [due, setDue] = useState(src.due || null);
  const [prio, setPrio] = useState(src.priority || 4);
  const [labels, setLabels] = useState(src.labels || []);
  const [deadline, setDeadline] = useState(task ? task.deadline || null : null);
  const [where, setWhere] = useState({ projectId: src.projectId || 'inbox', sectionId: src.sectionId || null, parentId: src.parentId || null });
  const [ignored, setIgnored] = useState(() => new Set(task ? parseQuick(task.content || '', { projectId: task.projectId }).toks.map(t => t.text) : []));
  const [caret, setCaret] = useState(0), [sugIdx, setSugIdx] = useState(0), [hid, setHid] = useState(null);   // hid: the text at which Esc put the suggestions away; they stay away until the text changes, wherever the cursor goes
  const ta = useRef(null), da = useRef(null);
  const p = parseQuick(text, { ignored, projectId: where.projectId });
  const eDue = p.due !== undefined ? p.due : due, ePrio = p.priority || prio, eLabels = [...new Set([...labels, ...p.labels])], eDeadline = p.deadline || deadline;
  const eWhere = p.projectId ? { projectId: p.projectId, sectionId: p.sectionId || null, parentId: null } : p.sectionId ? { ...where, sectionId: p.sectionId, parentId: null } : where;
  const grow = el => { if (el) { el.style.height = 'auto'; el.style.height = el.scrollHeight + 'px'; } };
  useLayoutEffect(() => { grow(ta.current); grow(da.current); }, [text, desc]);
  useLayoutEffect(() => { const el = ta.current; if (el) { el.focus(); const n = el.value.length; try { el.setSelectionRange(n, n); } catch (e) { /* not focusable yet */ } } }, []);
  const dueTok = () => p.toks.find(t => t.type === 'due');
  const ignoreDueTok = () => { const tk = dueTok(); if (tk) setIgnored(new Set([...ignored, tk.text])); };
  const can = p.content.trim().length > 0;
  const submit = () => {
    if (!can) return;
    A.ensureLabels(eLabels);
    const fields = { content: p.content.trim(), description: desc.trim(), due: eDue || null, priority: ePrio, labels: eLabels, deadline: eDeadline || null };
    if (p.duration) fields.duration = p.duration;
    if (task) {
      A.updateTask(task.id, fields);
      if (eWhere.projectId !== (task.projectId || 'inbox') || (eWhere.sectionId || null) !== (task.sectionId || null)) A.moveTask(task.id, { projectId: eWhere.projectId, sectionId: eWhere.sectionId });
      if (fields.content !== task.content || fields.description !== (task.description || '')) queueClassify(task.id);
      if (onDone) onDone();
      return;
    }
    const id = A.addTask({ ...fields, projectId: eWhere.projectId, sectionId: eWhere.sectionId, parentId: eWhere.parentId });
    if (d0.quadrant) setQuadrant(id, d0.quadrant); else queueClassify(id);
    if (big) UI.toast('Task added to ' + projName(eWhere.projectId), () => UI.openTask(id), 'Open');
    if (keepOpen) { setText(''); setHid(null); setDesc(''); setIgnored(new Set()); setLabels(d0.labels || []); setPrio(d0.priority || 4); setDue(d0.due || null); setDeadline(null); if (ta.current) ta.current.focus(); }
    else if (onDone) onDone(id);
  };
  const sm = hid === text ? null : /(?:^|\s)([#@])([^\s#@]*)$/.exec(text.slice(0, caret)); let sug = [];
  if (sm) {
    const f = sm[2].toLowerCase();
    sug = sm[1] === '#' ? [projOf('inbox'), ...ix().projects].filter(x => x.name.toLowerCase().includes(f)).map(x => ({ label: x.name, ins: '#' + x.name, p: x }))
      : labelList().filter(l => l.name.toLowerCase().includes(f)).map(l => ({ label: l.name, ins: '@' + l.name, l }));
    if (sug.length === 1 && sug[0].ins.toLowerCase() === (sm[1] + sm[2]).toLowerCase()) sug = [];
  }
  const accept = s => {
    const start = caret - sm[2].length - 1, nx = text.slice(0, start) + s.ins + ' ' + text.slice(caret), pos = start + s.ins.length + 1;
    setText(nx); setCaret(pos); setSugIdx(0);
    requestAnimationFrame(() => { if (ta.current) { ta.current.focus(); ta.current.setSelectionRange(pos, pos); } });
  };
  const onKey = e => {
    if (e.isComposing || e.keyCode === 229) return;
    if (sug.length && (e.key === 'ArrowDown' || e.key === 'ArrowUp')) { e.preventDefault(); setSugIdx(i => (i + (e.key === 'ArrowDown' ? 1 : sug.length - 1)) % sug.length); return; }
    if (sug.length && (e.key === 'Enter' || e.key === 'Tab')) { e.preventDefault(); accept(sug[Math.min(sugIdx, sug.length - 1)]); return; }
    if (sug.length && e.key === 'Escape') { e.preventDefault(); e.stopPropagation(); setHid(text); return; }   // Esc puts the suggestions away first: the text stays
    if (e.key === 'Enter' && !e.shiftKey) { e.preventDefault(); submit(); }
    else if (e.key === 'Escape') { e.stopPropagation(); if (onDone) onDone(); }
  };
  const segs = []; let last = 0;
  for (const t of p.toks) { if (t.start > last) segs.push(text.slice(last, t.start)); segs.push(html`<mark>${text.slice(t.start, t.end)}</mark>`); last = t.end; }
  segs.push(text.slice(last) + '\u200b');
  const wp = projOf(eWhere.projectId), ws = eWhere.sectionId && S.sections.get(eWhere.sectionId), par = eWhere.parentId && S.tasks.get(eWhere.parentId);
  return html`<div class="ed" onClick=${stop}>
    <div class="ed-in">
      <div class="hlwrap"><div class="back" aria-hidden="true">${segs}</div>
        <textarea ref=${ta} id=${big ? 'qa-name' : null} rows="1" value=${text} aria-label="Task name" data-enter="send"
          placeholder=${task ? 'Task name' : 'Task name, e.g. Email Linh tomorrow 9am p1'}
          onInput=${e => { setText(e.target.value); setCaret(e.target.selectionStart); setHid(null); }} onKeyDown=${onKey}
          onKeyUp=${e => setCaret(e.target.selectionStart)} onClick=${e => setCaret(e.target.selectionStart)}></textarea></div>
      ${sug.length ? html`<div class="menu" style="border:1px solid var(--line);border-radius:8px;margin-top:6px;max-height:190px;overflow:auto">
        ${sug.slice(0, 8).map((s, i) => html`<button class=${cx('mi', i === Math.min(sugIdx, sug.length - 1) && 'act')} onMouseDown=${e => { e.preventDefault(); accept(s); }}>
          <span class="ic">${s.p ? html`<${ProjIcon} p=${s.p}/>` : html`<${Ic} n="tag" s=${18}/>`}</span><span class="tx">${s.label}</span></button>`)}</div>` : null}
      <textarea ref=${da} id=${big ? 'qa-desc' : null} class="ed-desc" rows="1" placeholder="Description" value=${desc} aria-label="Description" onInput=${e => setDesc(e.target.value)}
        onKeyDown=${e => { if (e.isComposing || e.keyCode === 229) return; if (e.key === 'Enter' && (e.metaKey || e.ctrlKey)) { e.preventDefault(); submit(); } else if (e.key === 'Escape') { e.stopPropagation(); if (onDone) onDone(); } }}></textarea>
    </div>
    <div class="pills">
      <${DuePill} due=${eDue} onClear=${() => { ignoreDueTok(); setDue(null); }}
        onOpen=${e => UI.pop(e.currentTarget, c => html`<${Scheduler} due=${eDue} close=${c} onPick=${d => { ignoreDueTok(); setDue(d); }}/>`)}/>
      <button class="pill" onClick=${e => UI.pop(e.currentTarget, c => html`<${PriorityMenu} value=${ePrio} close=${c} onPick=${setPrio}/>`)}><${Flag} p=${ePrio} s=${16}/><span>${ePrio < 4 ? 'P' + ePrio : 'Priority'}</span></button>
      <button class="pill" onClick=${e => UI.pop(e.currentTarget, () => html`<${LabelPicker} value=${eLabels} onChange=${setLabels}/>`)}><${Ic} n="tag" s=${16}/><span>${eLabels.length ? eLabels.join(', ') : 'Labels'}</span></button>
      <${DuePill} due=${eDeadline ? { date: eDeadline } : null} label="Deadline" icon="target" onClear=${() => setDeadline(null)}
        onOpen=${e => UI.pop(e.currentTarget, c => html`<${Scheduler} plain due=${eDeadline ? { date: eDeadline } : null} close=${c} onPick=${d => setDeadline(d ? d.date : null)}/>`)}/>
    </div>
    <div class="ed-foot">
      ${par ? html`<span class="projbtn" style="pointer-events:none"><${Ic} n="sub" s=${16}/><span>${clip(par.content || '', 40)}</span></span>`
        : html`<button class="projbtn" onClick=${e => UI.pop(e.currentTarget, c => html`<${ProjectPicker} value=${eWhere} close=${c} onPick=${w => setWhere({ ...w, parentId: null })}/>`)}>
        <${ProjIcon} p=${wp} s=${16}/><span>${(wp ? wp.name : 'Inbox') + (ws ? ' / ' + ws.name : '')}</span><${Ic} n="down" s=${14}/></button>`}
      <span class="sp"></span>
      <button class="btn sec" onClick=${() => onDone && onDone()}>Cancel</button>
      <button class="btn pri" disabled=${!can} onClick=${submit}>${task ? 'Save' : 'Add task'}</button>
    </div></div>`;
}

/* ---- scheduler ---- */
function Scheduler({ due, onPick, close, plain }) {
  const st = S.settings, today = todayYmd(), ref = useFocus();
  const [q, setQ] = useState(''), [month, setMonth] = useState((due && due.date ? due.date : today).slice(0, 7));
  const parsed = q.trim() ? DateNL.parse(q, dateOpts()) : null;
  const toDue = v => (!v || v.none ? null : { date: v.date, time: plain ? null : v.time || null, string: !plain && v.recur ? v.string : '', recurring: !plain && !!v.recur });
  const pick = d => { onPick(d); close(); };
  const pickDate = date => pick(plain ? { date, time: null, string: '', recurring: false } : keepDue({ due }, date) && { ...keepDue({ due }, date), time: due ? due.time || null : null });
  const [y, mo] = month.split('-').map(Number), lead = (new Date(y, mo - 1, 1, 12).getDay() + 6) % 7, days = new Date(y, mo, 0).getDate();
  const has = useMemo(() => { const m = {}; for (const t of ix().active) if (t.due && t.due.date && t.due.date.startsWith(month)) m[t.due.date] = 1; return m; }, [month, S.v]);
  const shift = n => { const d = new Date(y, mo - 1 + n, 1, 12); setMonth(d.getFullYear() + '-' + pad2(d.getMonth() + 1)); };
  const cells = []; for (let i = 0; i < lead; i++) cells.push(html`<span></span>`);
  for (let d = 1; d <= days; d++) {
    const s = month + '-' + pad2(d);
    cells.push(html`<button class=${cx(s < today && 'past', s === today && 'tod', due && due.date === s && 'sel', has[s] && 'has')} aria-label=${fmtDay(s, st, true)} onClick=${() => pickDate(s)}>${d}</button>`);
  }
  const pv = parsed ? (parsed.none ? 'Removes the date' : dayHeader(parsed.date, st) + (parsed.time && !plain ? ' at ' + parsed.time : '') + (parsed.recur && !plain ? ', repeats' : '')) : null;
  return html`<div class="sch">
    <input ref=${ref} id="sch-in" class="pin" placeholder="Type a date" value=${q} aria-label="Type a date" onInput=${e => setQ(e.target.value)}
      onKeyDown=${e => { if (e.isComposing || e.keyCode === 229) return; if (e.key === 'Enter' && parsed) { e.preventDefault(); pick(toDue(parsed)); } }}/>
    ${q.trim() ? html`<div class="prev">${pv ? html`<b>${pv}</b>. Press Enter.` : 'Keep typing: tomorrow, fri 5pm, nov 20, every mon…'}</div>` : null}
    <div class="menu">
      ${quickDates().filter(o => !(due && due.date === o.date)).map(o => html`<${MI} key=${o.k} icon=${html`<span style=${{ color: o.color, display: 'inline-grid' }}><${Ic} n=${o.icon} s=${18}/></span>`} label=${o.label} right=${WD3[fromYmd(o.date).getDay()] + (o.k === 'nextwk' || o.k === 'wkend' ? ' ' + fmtDay(o.date, st) : '')} onClick=${() => pickDate(o.date)}/>`)}
      ${due ? html`<${MI} icon="nodate" label="No date" onClick=${() => pick(null)}/>` : null}
    </div>
    <div class="msep" style="margin:0"></div>
    <div class="cal">
      <div class="cal-h"><span>${MON[mo - 1]} ${y}</span><span class="sp"></span>
        <button class="ibtn" aria-label="Previous month" onClick=${() => shift(-1)}><${Ic} n="left" s=${16}/></button>
        <button class="ibtn" aria-label="This month" onClick=${() => setMonth(today.slice(0, 7))}><${Ic} n="nodate" s=${12}/></button>
        <button class="ibtn" aria-label="Next month" onClick=${() => shift(1)}><${Ic} n="right" s=${16}/></button></div>
      <div class="cal-g">${['M', 'T', 'W', 'T', 'F', 'S', 'S'].map(w => html`<span class="wd">${w}</span>`)}${cells}</div>
    </div>
    ${plain ? null : html`<div class="sch-foot">
      <button class="pill" onClick=${e => UI.pop(e.currentTarget, c => html`<${TimeBox} due=${due} close=${c} onPick=${d => pick(d)}/>`)}><${Ic} n="clock" s=${16}/><span>${due && due.time ? due.time : 'Time'}</span></button>
      <button class="pill" onClick=${e => UI.pop(e.currentTarget, c => html`<${RepeatMenu} due=${due} close=${c} onPick=${d => pick(d)}/>`)}><${Ic} n="repeat" s=${16}/><span>${due && due.recurring ? clip(due.string, 14) : 'Repeat'}</span></button>
    </div>`}
  </div>`;
}
function TimeBox({ due, onPick, close }) {
  const [v, setV] = useState((due && due.time) || '09:00'), base = due || { date: todayYmd(), string: '', recurring: false };
  return html`<div class="timebox">
    <label for="time-in">Time</label><input id="time-in" class="fld" type="time" value=${v} onInput=${e => setV(e.target.value)}/>
    <div class="row">${due && due.time ? html`<button class="btn ghost" onClick=${() => { onPick({ ...base, time: null }); close(); }}>Remove</button>` : null}
      <button class="btn sec" onClick=${close}>Cancel</button><button class="btn pri" disabled=${!/^\d\d:\d\d$/.test(v)} onClick=${() => { onPick({ ...base, time: v }); close(); }}>Save</button></div></div>`;
}
function RepeatMenu({ due, onPick, close }) {
  const base = (due && due.date) || todayYmd(), d = fromYmd(base), [q, setQ] = useState(due && due.recurring ? due.string : 'every ');
  const ord = n => n + (n % 10 === 1 && n !== 11 ? 'st' : n % 10 === 2 && n !== 12 ? 'nd' : n % 10 === 3 && n !== 13 ? 'rd' : 'th');
  const opts = [['Every day', 'every day'], ['Every week on ' + WDN[d.getDay()], 'every ' + WDN[d.getDay()].toLowerCase()], ['Every weekday (Mon to Fri)', 'every weekday'],
    ['Every month on the ' + ord(d.getDate()), 'every ' + ord(d.getDate())], ['Every year on ' + d.getDate() + ' ' + MON[d.getMonth()], 'every ' + MON[d.getMonth()].toLowerCase() + ' ' + d.getDate()]];
  const apply = str => {
    const v = DateNL.parse(str, { ...dateOpts(), today: base < todayYmd() ? todayYmd() : base });
    if (!v || !v.recur) return false;
    onPick({ date: v.date, time: v.time || (due && due.time) || null, string: v.string, recurring: true }); close(); return true;
  };
  const ok = (() => { const v = DateNL.parse(q, dateOpts()); return !!(v && v.recur); })();
  return html`<div style="width:250px"><div class="menu">
      ${opts.map(([l, s]) => html`<${MI} key=${s} icon="repeat" label=${l} on=${due && due.recurring && due.string === s} onClick=${() => apply(s)}/>`)}
      ${due && due.recurring ? html`<${MI} icon="nodate" label="Does not repeat" onClick=${() => { onPick({ ...due, string: '', recurring: false }); close(); }}/>` : null}
    </div>
    <div class="timebox" style="width:auto;border-top:1px solid var(--line-2)"><label for="rep-in">Custom</label>
      <input id="rep-in" class="fld" value=${q} placeholder="every 2 weeks, every 3rd fri…" onInput=${e => setQ(e.target.value)} onKeyDown=${e => { if (e.isComposing || e.keyCode === 229) return; if (e.key === 'Enter' && ok) apply(q); }}/>
      <div class="row"><button class="btn pri" disabled=${!ok} onClick=${() => apply(q)}>Set repeat</button></div></div></div>`;
}

/* ===== Views: sidebar, lists, boards, upcoming, filters and labels, closed, matrix ===== */
const VIEWS = ['inbox', 'today', 'upcoming', 'matrix', 'filters-labels', 'completed'];
function parseHash() {
  const hs = (location.hash || '').replace(/^#/, ''), m = /^(project|label|filter)-(.+)$/.exec(hs);
  if (m) return { view: m[1], id: m[2] };
  return { view: VIEWS.includes(hs) ? hs : 'today' };
}
function go(view, id) {
  const hs = id ? view + '-' + id : view;
  if (location.hash !== '#' + hs) location.hash = hs; else emit();
  if (UI.closeSide) UI.closeSide();
}
const layoutOf = key => (S.settings.layouts && S.settings.layouts[key]) || 'list';
const prioSort = (a, b) => (a.priority || 4) - (b.priority || 4) || byOrder(a, b);
const dueSort = (a, b) => String(a.due.date + (a.due.time || '99')).localeCompare(String(b.due.date + (b.due.time || '99'))) || prioSort(a, b);
const timeSort = (a, b) => String(a.due.time || '99').localeCompare(String(b.due.time || '99')) || prioSort(a, b);
const sortOf = key => (S.settings.sorts && S.settings.sorts[key]) || 'smart';
const nameSort = (a, b) => titleOf(a).localeCompare(titleOf(b), undefined, { numeric: true, sensitivity: 'base' });
const sorter = (key, smart) => { const m = sortOf(key); return m === 'name' ? nameSort : m === 'priority' ? prioSort : m === 'date' ? dueSort : smart; };
const dueTasks = () => ix().active.filter(t => t.due && t.due.date && !isHeading(t));

function NavItem({ on, icon, label, count, onClick, onDropTask, menu }) {
  const [d, setD] = useState(false);
  return html`<button class=${cx('nav', on && 'on', d && 'dropon')} onClick=${onClick} aria-current=${on ? 'page' : null}
    onDragOver=${e => { if (DRAG && onDropTask) { e.preventDefault(); if (!d) setD(true); } }} onDragLeave=${() => setD(false)}
    onDrop=${e => { e.preventDefault(); setD(false); const x = DRAG; DRAG = null; if (x && onDropTask) onDropTask(x.id); }}
    onContextMenu=${menu ? e => { e.preventDefault(); menu(e.currentTarget); } : null}>
    <span class="ic">${icon}</span><span class="tx">${label}</span>${count ? html`<span class="ct">${count}</span>` : null}</button>`;
}
function projectMenu(anchor, p) {
  UI.pop(anchor, close => html`<div class="menu">
    <${MI} icon="edit" label="Edit project" close=${close} onClick=${() => UI.form(projectForm(p))}/>
    <${MI} icon=${p.isFavorite ? 'starf' : 'star'} label=${p.isFavorite ? 'Remove from favorites' : 'Add to favorites'} close=${close} onClick=${() => A.updateProject(p.id, { isFavorite: !p.isFavorite })}/>
    ${p.id === 'inbox' ? null : html`<div class="msep"></div><${MI} icon="trash" label="Delete project" danger close=${close} onClick=${() => UI.confirm({ title: 'Delete "' + p.name + '"?', text: 'This deletes the project with its ' + (ix().byProj.get(p.id) || []).length + ' tasks and all sections. It cannot be undone.', ok: 'Delete', danger: true, onOk: () => { A.deleteProject(p.id); go('inbox'); } })}/>`}
  </div>`, { width: 230 });
}
const colorField = { key: 'color', label: 'Color', type: 'select', options: Object.keys(COLORS).map(c => [c, COLOR_NAMES[c]]) };
function projectForm(p) {
  return { title: p ? 'Edit project' : 'Add project', ok: p ? 'Save' : 'Add', initial: p ? { name: p.name, color: p.color || 'charcoal', viewStyle: p.viewStyle || 'list', isFavorite: !!p.isFavorite } : { name: '', color: 'charcoal', viewStyle: 'list', isFavorite: false },
    fields: [{ key: 'name', label: 'Name', required: true }, colorField, { key: 'viewStyle', label: 'Layout', type: 'select', options: [['list', 'List'], ['board', 'Board']] }, { key: 'isFavorite', label: 'Add to favorites', type: 'check' }],
    onOk: v => { if (p) A.updateProject(p.id, v); else go('project', A.addProject(v)); } };
}
const labelForm = l => ({ title: l ? 'Edit label' : 'Add label', ok: l ? 'Save' : 'Add', initial: l ? { name: l.name, color: l.color || 'charcoal', isFavorite: !!l.isFavorite } : { name: '', color: 'charcoal', isFavorite: false },
  fields: [{ key: 'name', label: 'Name', required: true }, colorField, { key: 'isFavorite', label: 'Add to favorites', type: 'check' }],
  onOk: v => { v.name = v.name.trim().replace(/\s+/g, '_'); if (l) A.updateLabel(l.id, v); else A.addLabel(v.name, v); } });
const filterForm = f => ({ title: f ? 'Edit filter' : 'Add filter', ok: f ? 'Save' : 'Add', initial: f ? { name: f.name, query: f.query, isFavorite: !!f.isFavorite } : { name: '', query: '', isFavorite: false },
  fields: [{ key: 'name', label: 'Name', required: true }, { key: 'query', label: 'Query', required: true, placeholder: '(today | overdue) & p1, #Inbox & no date, @Gmail' }, { key: 'isFavorite', label: 'Add to favorites', type: 'check' }],
  onOk: v => { if (f) patch('filters', f.id, v); else put('filters', newId('filters'), { ...v, color: 'charcoal', order: S.filters.size + 1 }); } });

function Sidebar({ route, toggle }) {
  const I = ix(), today = I.today, st = S.settings, name = st.displayName || 'My tasks';
  const nToday = I.active.filter(t => !isHeading(t) && t.due && t.due.date && t.due.date <= today).length;
  const dueTo = date => id => { const t = S.tasks.get(id); if (t) A.updateTask(id, { due: keepDue(t, date) }); };
  const favP = I.projects.filter(p => p.isFavorite), favL = labelList().filter(l => l.isFavorite), favF = [...S.filters.values()].filter(f => f.isFavorite);
  const rv = S.review, unseen = rv && rv.at && rv.at !== ls.get('rvseen', '');
  const projItem = p => html`<${NavItem} key=${p.id} on=${route.view === 'project' && route.id === p.id} icon=${html`<${Hash} color=${p.color}/>`} label=${p.name} count=${activeCount(p.id)}
    onClick=${() => go('project', p.id)} onDropTask=${id => A.moveTask(id, { projectId: p.id, sectionId: null })} menu=${a => projectMenu(a, p)}/>`;
  return html`<aside class="side" aria-label="Navigation">
    <div class="side-top">
      <button class="me" onClick=${e => UI.pop(e.currentTarget, close => html`<div class="menu">
          <${MI} icon="gear" label="Settings" close=${close} onClick=${() => UI.settings('general')}/>
          <${MI} icon="matrix" label="Matrix rules" close=${close} onClick=${() => UI.settings('rules')}/>
          ${GSD ? html`<${MI} icon="person" label="Account and sync" close=${close} onClick=${() => UI.settings('account')}/>` : html`<${MI} icon="sync" label="Pull new tasks from Todoist" close=${close} onClick=${() => UI.settings('todoist')}/>`}
          <${MI} icon="help" label="Shortcuts and date words" close=${close} onClick=${() => UI.settings('help')}/></div>`, { width: 250 })}>
        <span class="av">${(name[0] || 'G').toUpperCase()}</span><span class="nm">${name}</span><${Ic} n="down" s=${16}/></button>
      <span class="sp"></span>
      <button class="ibtn" aria-label="Latest matrix review" title="Latest matrix review" style="position:relative" onClick=${e => { if (rv && rv.at) { ls.set('rvseen', rv.at); emit(); } UI.pop(e.currentTarget, () => html`<${ReviewNote}/>`, { align: 'right', width: 320 }); }}>
        <${Ic} n="bell" s=${22}/>${unseen ? html`<span style="position:absolute;top:5px;right:6px;width:8px;height:8px;border-radius:50%;background:var(--accent)"></span>` : null}</button>
      <button class="ibtn only-d" aria-label="Close sidebar" title="Close sidebar (M)" onClick=${toggle}><${Ic} n="side" s=${22}/></button>
    </div>
    <div class="addrow"><button class="addtask" onClick=${() => UI.quickAdd()}><span class="plus"><${Ic} n="plus" s=${18}/></span>Add task</button></div>
    <div class="side-scroll">
      <${NavItem} icon=${html`<${Ic} n="search"/>`} label="Search" onClick=${() => UI.search()}/>
      <${NavItem} on=${route.view === 'inbox'} icon=${html`<${Ic} n="inbox"/>`} label="Inbox" count=${activeCount('inbox')} onClick=${() => go('inbox')} onDropTask=${id => A.moveTask(id, { projectId: 'inbox', sectionId: null })}/>
      <${NavItem} on=${route.view === 'today'} icon=${html`<${TodayIcon}/>`} label="Today" count=${nToday} onClick=${() => go('today')} onDropTask=${dueTo(today)}/>
      <${NavItem} on=${route.view === 'upcoming'} icon=${html`<${Ic} n="upcoming"/>`} label="Upcoming" onClick=${() => go('upcoming')} onDropTask=${dueTo(addDays(today, 1))}/>
      <${NavItem} on=${route.view === 'matrix'} icon=${html`<${Ic} n="matrix"/>`} label="Matrix" onClick=${() => go('matrix')}/>
      <${NavItem} on=${route.view === 'filters-labels' || route.view === 'label' || route.view === 'filter'} icon=${html`<${Ic} n="filters"/>`} label="Filters & Labels" onClick=${() => go('filters-labels')}/>
      <${NavItem} on=${route.view === 'completed'} icon=${html`<${Ic} n="done"/>`} label="Closed" onClick=${() => go('completed')}/>
      ${favP.length + favL.length + favF.length ? html`<div class="side-h"><span class="tx">Favorites</span></div>
        ${favP.map(projItem)}
        ${favL.map(l => html`<${NavItem} key=${l.id} on=${route.view === 'label' && route.id === l.id} icon=${html`<span style=${{ color: colorOf(l.color), display: 'inline-grid' }}><${Ic} n="tag"/></span>`} label=${l.name} onClick=${() => go('label', l.id)}/>`)}
        ${favF.map(f => html`<${NavItem} key=${f.id} on=${route.view === 'filter' && route.id === f.id} icon=${html`<${Ic} n="drop"/>`} label=${f.name} onClick=${() => go('filter', f.id)}/>`)}` : null}
      <div class="side-h"><span class="tx">My Projects</span><button class="ibtn" aria-label="Add project" title="Add project" onClick=${() => UI.form(projectForm(null))}><${Ic} n="plus" s=${18}/></button></div>
      ${I.projects.map(projItem)}
      ${I.projects.length ? null : html`<div class="sync">No projects yet. Use the plus to add one.</div>`}
    </div>
    <div class="side-foot">
      ${GSD ? html`<${NetStatus}/>` : S.phase === 'nodb' ? html`<div class="sync off"><span class="dot"></span>Not connected to your tasks</div>` : S.dead ? html`<div class="sync off"><span class="dot"></span>Sync stopped. Reload the page.</div>`
        : S.slow ? html`<div class="sync warn"><span class="dot"></span>Trying to reach your tasks…</div>` : null}
      <${NavItem} icon=${html`<${Ic} n="help"/>`} label="Help & resources" onClick=${() => UI.settings('help')}/>
    </div>
  </aside>`;
}
/** Standalone app: one quiet line about saving. Nothing is shown when everything is saved. */
function netLine() {
  const n = GSD.status(), p = n.pending, ch = p === 1 ? ' change' : ' changes';
  if (!n.online) return { cls: 'warn', text: p ? 'Offline. ' + p + ch + ' kept on this device' : 'Offline. Showing saved tasks', short: 'Offline' };
  if (n.error) return { cls: 'off', text: p ? p + ch + ' not saved yet. Retrying' : 'Sync problem. Retrying', short: 'Not saved', tip: n.error };
  if (p > 3 || (p && !n.syncing && !n.live && n.fresh)) return { cls: 'warn', text: 'Saving ' + p + ch + '…', short: 'Saving' };
  return null;
}
function NetStatus() {
  const l = netLine();
  return l ? html`<button class=${'sync ' + l.cls} title=${l.tip || 'Open sync details'} onClick=${() => UI.settings('account')}><span class="dot"></span>${l.text}</button>` : null;
}
function ReviewNote() {
  const r = S.review;
  if (!r || !r.at) return html`<div class="timebox" style="width:auto"><b>No matrix review yet</b><span style="color:var(--fg-2);font-size:13px">Claude's scheduled review writes a short note here after each run: what it pulled from Todoist and what it moved between quadrants.</span></div>`;
  return html`<div class="timebox" style="width:auto;max-height:60vh;overflow:auto"><b>Matrix review, ${fmtStamp(r.at)}</b>
    <div class="md" style="font-size:13px">${mdBlocks(r.summary || '')}</div>
    ${(r.changes || []).slice(0, 30).map(c => html`<button class="mi" style="align-items:flex-start;padding:6px 4px" onClick=${() => S.tasks.has(c.id) && UI.openTask(c.id)}>
      <span class="tx" style="white-space:normal"><b>${clip(c.title || (S.tasks.get(c.id) || {}).content || 'Task', 70)}</b><br/><span style="color:var(--fg-2)">${c.note || ''}</span></span></button>`)}</div>`;
}

function Topbar({ sideOpen, toggle, right }) {
  return html`<header class="topbar">
    <button class="ibtn only-m" aria-label="Open menu" onClick=${toggle}><${Ic} n="menu" s=${24}/></button>
    ${sideOpen ? null : html`<button class="ibtn only-d" aria-label="Open sidebar" title="Open sidebar (M)" onClick=${toggle}><${Ic} n="side" s=${22}/></button>`}
    <span class="sp"></span>${GSD && netLine() ? html`<button class=${'netchip ' + netLine().cls} onClick=${() => UI.settings('account')}><span class="dot"></span>${netLine().short}</button>` : null}${right}</header>`;
}
function DisplayBtn({ layout, onLayout, doneKey, sortKey }) {
  const n = (layout !== 'list' ? 1 : 0) + (sortKey && sortOf(sortKey) !== 'smart' ? 1 : 0) + (doneKey && (S.settings.showDone || {})[doneKey] ? 1 : 0);
  const open = e => UI.pop(e.currentTarget, close => html`<div class="menu" style="min-width:230px">
    <div class="mlab">Layout</div>
    <${MI} icon="list" label="List" on=${layout === 'list'} close=${close} onClick=${() => onLayout('list')}/>
    <${MI} icon="board" label="Board" on=${layout === 'board'} close=${close} onClick=${() => onLayout('board')}/>
    ${sortKey ? html`<div class="msep"></div><div class="mlab">Sort by</div>${[['smart', 'Smart'], ['name', 'Name'], ['date', 'Date'], ['priority', 'Priority']].map(([k, l]) => html`<${MI} key=${k} icon="list" label=${l} on=${sortOf(sortKey) === k} close=${close} onClick=${() => setSettings({ sorts: { [sortKey]: k } })}/>`)}` : null}
    ${doneKey ? html`<div class="msep"></div><${MI} icon="done" label="Closed tasks" on=${!!(S.settings.showDone || {})[doneKey]} close=${close} onClick=${() => setSettings({ showDone: { [doneKey]: !(S.settings.showDone || {})[doneKey] } })}/>` : null}
  </div>`, { align: 'right' });
  return html`<button class="tbtn" onClick=${open}><${Ic} n="sliders" s=${20}/><span class="only-d">Display${n ? ': ' + n : ''}</span></button>`;
}
const Head = ({ title, sub, children }) => html`<div class="vh"><h1>${title}</h1>${sub != null ? html`<div class="sub">${sub}</div>` : null}${children}</div>`;
const countSub = n => html`<${Ic} n="done" s=${16}/><span>${n} ${n === 1 ? 'task' : 'tasks'}</span>`;
const SecHead = ({ title, n, right, shutKey }) => html`<div class="sec-h">
  ${shutKey ? html`<button class=${cx('ibtn tog only-d', SHUT.has(shutKey) && 'shut')} aria-label="Collapse section" onClick=${() => toggleShut(shutKey)}><${Ic} n="down" s=${16}/></button>` : null}
  <span>${title}</span>${n != null ? html`<span class="n">${n}</span>` : null}<span class="sp"></span>${right}</div>`;

/* ---- project / inbox ---- */
function sectionMenu(anchor, s) {
  UI.pop(anchor, close => html`<div class="menu">
    <${MI} icon="edit" label="Rename section" close=${close} onClick=${() => UI.form({ title: 'Rename section', ok: 'Save', initial: { name: s.name }, fields: [{ key: 'name', label: 'Name', required: true }], onOk: v => A.updateSection(s.id, v) })}/>
    <${MI} icon="trash" label="Delete section" danger close=${close} onClick=${() => UI.confirm({ title: 'Delete "' + s.name + '"?', text: 'Its tasks stay in the project, without a section.', ok: 'Delete', danger: true, onOk: () => A.deleteSection(s.id) })}/></div>`, { align: 'right' });
}
const addSection = pid => UI.form({ title: 'Add section', ok: 'Add', initial: { name: '' }, fields: [{ key: 'name', label: 'Name', required: true }], onOk: v => A.addSection(pid, v.name.trim()) });
function ProjectView({ pid, sideOpen, toggle }) {
  const p = projOf(pid), I = ix();
  if (!p) return html`<${Topbar} sideOpen=${sideOpen} toggle=${toggle}/><div class="view"><${Empty} icon="nodate" title="This project no longer exists">Pick another one from the sidebar.<//></div>`;
  const all = (I.byProj.get(pid) || []).filter(isTop), showDone = !!(S.settings.showDone || {})[pid], layout = p.viewStyle === 'board' ? 'board' : 'list', phone = isPhone();
  const secs = sectionsOf(pid), groups = [{ s: null, key: pid + ':none' }, ...secs.map(s => ({ s, key: s.id }))];
  for (const g of groups) {
    const mine = all.filter(t => (t.sectionId && S.sections.has(t.sectionId) ? t.sectionId : null) === (g.s ? g.s.id : null));
    g.open = mine.filter(t => !t.checked); g.done = showDone ? mine.filter(t => t.checked).sort((a, b) => String(b.completedAt).localeCompare(String(a.completedAt))) : [];
  }
  const nOpen = (I.byProj.get(pid) || []).filter(t => !t.checked && !isHeading(t)).length;
  const bar = html`<${Topbar} sideOpen=${sideOpen} toggle=${toggle} right=${html`
    <${DisplayBtn} layout=${layout} onLayout=${v => A.updateProject(pid, { viewStyle: v })} doneKey=${pid}/>
    <button class="ibtn" aria-label="Project actions" onClick=${e => projectMenu(e.currentTarget, p)}><${Ic} n="more" s=${22}/></button>`}/>`;
  if (layout === 'board' && !phone) {
    return html`${bar}<div class="view"><${Head} title=${p.name}/>
      <div class="board">
        ${groups.filter(g => g.s || g.open.length || g.done.length || !secs.length).map(g => html`<${BoardCol} key=${g.key} title=${g.s ? g.s.name : '(No section)'} count=${g.open.length}
            extra=${g.s ? html`<button class="ibtn" style="width:26px;height:26px" aria-label="Section actions" onClick=${e => sectionMenu(e.currentTarget, g.s)}><${Ic} n="more" s=${18}/></button>` : null}
            onDropTask=${id => A.moveTask(id, { projectId: pid, sectionId: g.s ? g.s.id : null })}
            footer=${html`<${AddLine} defaults=${{ projectId: pid, sectionId: g.s ? g.s.id : null }}/>`}>
          ${g.open.map(t => html`<${TaskCard} key=${t.id} t=${t} showQ/>`)}${g.done.map(t => html`<${TaskCard} key=${t.id} t=${t}/>`)}<//>`)}
        <section class="bcol"><div class="bcol-h"><button class="addline" onClick=${() => addSection(pid)}><span class="plus"><${Ic} n="plus" s=${14}/></span>Add section</button></div></section>
      </div></div>`;
  }
  return html`${bar}<div class="view"><div class="col800">
    <${Head} title=${p.name} sub=${p.description ? p.description : null}/>
    ${groups.map(g => {
      if (!g.s && !g.open.length && !g.done.length && secs.length) return html`<${AddLine} key=${g.key} defaults=${{ projectId: pid, sectionId: null }}/>`;
      const shut = g.s && SHUT.has(g.key);
      return html`<div key=${g.key}>
        ${g.s ? html`<${SecHead} title=${g.s.name} n=${g.open.length} shutKey=${g.key} right=${html`<button class="ibtn" aria-label="Section actions" onClick=${e => sectionMenu(e.currentTarget, g.s)}><${Ic} n="more" s=${18}/></button>`}/>` : null}
        ${shut ? null : html`${g.open.map(t => html`<${TaskItem} key=${t.id} t=${t} nest sortable showQ showDone=${showDone}/>`)}
          <${AddLine} defaults=${{ projectId: pid, sectionId: g.s ? g.s.id : null }}/>
          ${g.done.map(t => html`<${TaskItem} key=${t.id} t=${t}/>`)}`}
      </div>`;
    })}
    ${!nOpen && !all.length ? html`<${Empty} icon="inbox" title=${pid === 'inbox' ? 'Your Inbox is empty' : 'No tasks here yet'}>Press <span class="kbd">Q</span> or use Add task. Type a date in the name, like "tomorrow 9am", and it is set for you.<//>` : null}
    <button class="addline" style="margin-top:14px" onClick=${() => addSection(pid)}><span class="plus"><${Ic} n="plus" s=${14}/></span>Add section</button>
  </div></div>`;
}

/* ---- today ---- */
function rescheduleAll(anchor, list) {
  UI.pop(anchor, c => html`<${Scheduler} due=${null} close=${c} onPick=${d => { if (d) list.forEach(t => A.updateTask(t.id, { due: { ...keepDue(t, d.date), time: d.time || null } })); }}/>`, { align: 'right' });
}
function TodayView({ sideOpen, toggle }) {
  const today = ix().today, st = S.settings, all = dueTasks(), over = all.filter(t => t.due.date < today).sort(sorter('today', dueSort)), now = all.filter(t => t.due.date === today).sort(sorter('today', timeSort));
  const layout = layoutOf('today'), board = layout === 'board' && !isPhone(), n = over.length + now.length;
  const resched = html`<button class="lnk" onClick=${e => rescheduleAll(e.currentTarget, over)}>Reschedule</button>`;
  const dueToday = id => { const t = S.tasks.get(id); if (t) A.updateTask(id, { due: keepDue(t, today) }); };
  const bar = html`<${Topbar} sideOpen=${sideOpen} toggle=${toggle} right=${html`<${DisplayBtn} layout=${layout} sortKey="today" onLayout=${v => setSettings({ layouts: { today: v } })}/>`}/>`;
  if (board) return html`${bar}<div class="view"><${Head} title="Today" sub=${countSub(n)}/>
    <div class="board">
      ${over.length ? html`<${BoardCol} title="Overdue" count=${over.length} extra=${resched}>${over.map(t => html`<${TaskCard} key=${t.id} t=${t} showProj/>`)}<//>` : null}
      <${BoardCol} title=${fmtDay(today, st) + ' ‧ Today'} count=${now.length} onDropTask=${dueToday} footer=${html`<${AddLine} defaults=${{ due: { date: today, time: null, string: '', recurring: false } }}/>`}>
        ${now.map(t => html`<${TaskCard} key=${t.id} t=${t} showProj noDate/>`)}<//>
    </div></div>`;
  return html`${bar}<div class="view"><div class="col800">
    <${Head} title="Today" sub=${countSub(n)}/>
    ${over.length ? html`<${SecHead} title="Overdue" right=${resched} shutKey="today:over"/>${SHUT.has('today:over') ? null : over.map(t => html`<${TaskItem} key=${t.id} t=${t} showProj/>`)}` : null}
    <${SecHead} title=${dayHeader(today, st)}/>
    ${now.map(t => html`<${TaskItem} key=${t.id} t=${t} showProj noDate/>`)}
    <${AddLine} defaults=${{ due: { date: today, time: null, string: '', recurring: false } }}/>
    ${!n ? html`<${Empty} icon="sun" title="Nothing due today">Enjoy the open day, or pull something forward from the Matrix.<//>` : null}
  </div></div>`;
}

/* ---- upcoming ---- */
function UpcomingView({ sideOpen, toggle }) {
  const today = ix().today, st = S.settings, [start, setStart] = useState(today), all = dueTasks();
  const from = start < today ? today : start, days = []; for (let i = 0; i < 14; i++) days.push(addDays(from, i));
  const by = {}; for (const t of all) (by[t.due.date] || (by[t.due.date] = [])).push(t);
  const over = all.filter(t => t.due.date < today).sort(dueSort), end = days[days.length - 1];
  const later = Object.keys(by).filter(d => d > end).sort();
  const layout = layoutOf('upcoming'), board = layout === 'board' && !isPhone();
  const wkStart = addDays(from, -((fromYmd(from).getDay() + 6) % 7)), wk = []; for (let i = 0; i < 7; i++) wk.push(addDays(wkStart, i));
  const jump = d => { const el = document.getElementById('day-' + d); if (el) el.scrollIntoView({ block: 'start', behavior: 'smooth' }); };
  const dueOn = d => id => { const t = S.tasks.get(id); if (t) A.updateTask(id, { due: keepDue(t, d) }); };
  const fd = fromYmd(from), mkDue = d => ({ due: { date: d, time: null, string: '', recurring: false } });
  const strip = html`<div class="wk"><div class="wk-top"><b>${MONL[fd.getMonth()]} ${fd.getFullYear()}</b><span class="sp"></span>
      <button class="ibtn" aria-label="Previous week" disabled=${from <= today} style=${from <= today ? { opacity: .35 } : null} onClick=${() => setStart(addDays(from, -7) < today ? today : addDays(from, -7))}><${Ic} n="left" s=${18}/></button>
      <button class="tbtn" onClick=${() => setStart(today)}>Today</button>
      <button class="ibtn" aria-label="Next week" onClick=${() => setStart(addDays(wkStart, 7))}><${Ic} n="right" s=${18}/></button></div>
    <div class="wk-days">${wk.map(d => html`<button class=${cx(d < today && 'past', d === today && 'tod')} onClick=${() => (d >= from && d <= end ? jump(d) : setStart(d < today ? today : d))}><span>${WD3[fromYmd(d).getDay()]}</span><b>${fromYmd(d).getDate()}</b></button>`)}</div></div>`;
  const bar = html`<${Topbar} sideOpen=${sideOpen} toggle=${toggle} right=${html`<${DisplayBtn} layout=${layout} onLayout=${v => setSettings({ layouts: { upcoming: v } })}/>`}/>`;
  if (board) return html`${bar}<div class="view"><${Head} title="Upcoming"/>${strip}
    <div class="board" style="padding-top:8px">
      ${over.length && from === today ? html`<${BoardCol} title="Overdue" count=${over.length} extra=${html`<button class="lnk" onClick=${e => rescheduleAll(e.currentTarget, over)}>Reschedule</button>`}>${over.map(t => html`<${TaskCard} key=${t.id} t=${t} showProj/>`)}<//>` : null}
      ${days.map(d => html`<${BoardCol} key=${d} title=${dayHeader(d, st)} count=${(by[d] || []).length} onDropTask=${dueOn(d)} footer=${html`<${AddLine} defaults=${mkDue(d)}/>`}>
        ${(by[d] || []).sort(timeSort).map(t => html`<${TaskCard} key=${t.id} t=${t} showProj noDate/>`)}<//>`)}
    </div></div>`;
  return html`${bar}<div class="view"><div class="col800">
    <${Head} title="Upcoming"/>${strip}
    ${over.length && from === today ? html`<${SecHead} title="Overdue" shutKey="up:over" right=${html`<button class="lnk" onClick=${e => rescheduleAll(e.currentTarget, over)}>Reschedule</button>`}/>${SHUT.has('up:over') ? null : over.map(t => html`<${TaskItem} key=${t.id} t=${t} showProj/>`)}` : null}
    ${days.map(d => html`<div key=${d} id=${'day-' + d} style="scroll-margin-top:96px"><${SecHead} title=${dayHeader(d, st)}/>
      ${(by[d] || []).sort(timeSort).map(t => html`<${TaskItem} key=${t.id} t=${t} showProj noDate/>`)}<${AddLine} defaults=${mkDue(d)}/></div>`)}
    ${later.length ? html`<${SecHead} title="Later"/>${later.map(d => html`<div key=${d}><div class="mq-g" style="padding-left:0">${dayHeader(d, st)}</div>${by[d].sort(timeSort).map(t => html`<${TaskItem} key=${t.id} t=${t} showProj noDate/>`)}</div>`)}` : null}
  </div></div>`;
}

/* ---- filters and labels ---- */
function filterFn(query) {
  const src = String(query || ''), today = todayYmd(); let i = 0, bad = false;
  const ws = () => { while (/\s/.test(src[i] || '')) i++; };
  const wild = (pat, s) => new RegExp('^' + pat.trim().toLowerCase().replace(/[.+?^${}()|[\]\\]/g, '\\$&').replace(/\*/g, '.*') + '$').test(String(s || '').toLowerCase());
  const atom = a => {
    a = a.trim().toLowerCase(); let m;
    if (!a) { bad = true; return () => false; }
    if (a === 'today') return t => !!t.due && t.due.date === today;
    if (a === 'tomorrow') return t => !!t.due && t.due.date === addDays(today, 1);
    if (a === 'overdue' || a === 'over due' || a === 'od') return t => !!t.due && t.due.date < today;
    if (a === 'no date' || a === 'no due date') return t => !t.due;
    if (a === '!no date') return t => !!t.due;
    if (a === 'recurring') return t => !!(t.due && t.due.recurring);
    if (a === 'no labels') return t => !(t.labels || []).length;
    if (a === 'view all' || a === 'all') return () => true;
    if (/^assigned (to|by):/.test(a)) return () => a.endsWith('others') ? false : a.startsWith('assigned to: me');
    if ((m = /^(?:next )?(\d+) days?$/.exec(a))) { const e = addDays(today, +m[1] - 1); return t => !!t.due && t.due.date >= today && t.due.date <= e; }
    if ((m = /^(?:p|priority )([1-4])$/.exec(a))) return t => (t.priority || 4) === +m[1];
    if ((m = /^##?(.+)$/.exec(a))) return t => wild(m[1], projName(t.projectId));
    if ((m = /^@(.+)$/.exec(a))) return t => (t.labels || []).some(l => wild(m[1], l));
    if ((m = /^\/(.+)$/.exec(a))) return t => !!t.sectionId && wild(m[1], (S.sections.get(t.sectionId) || {}).name);
    if ((m = /^search:\s*(.+)$/.exec(a))) return t => (t.content || '').toLowerCase().includes(m[1]);
    if ((m = /^(?:due|date) (before|after):\s*(.+)$/.exec(a))) { const v = DateNL.parse(m[2], dateOpts()); if (v && v.date) return t => !!t.due && (m[1] === 'before' ? t.due.date < v.date : t.due.date > v.date); }
    const v = DateNL.parse(a, dateOpts()); if (v && v.date) return t => !!t.due && t.due.date === v.date;
    bad = true; return () => false;
  };
  const factor = () => {
    ws();
    if (src[i] === '!') { i++; const f = factor(); return t => !f(t); }
    if (src[i] === '(') { i++; const f = expr(); ws(); if (src[i] === ')') i++; return f; }
    let j = i; while (j < src.length && !'&|)'.includes(src[j])) j++;
    const a = src.slice(i, j); i = j; return atom(a);
  };
  const term = () => { let f = factor(); ws(); while (src[i] === '&') { i++; const g = factor(), h0 = f; f = t => h0(t) && g(t); ws(); } return f; };
  function expr() { let f = term(); ws(); while (src[i] === '|' || src[i] === ',') { i++; const g = term(), h0 = f; f = t => h0(t) || g(t); ws(); } return f; }
  const f = expr();
  return bad ? null : f;
}
function FiltersLabelsView({ sideOpen, toggle }) {
  const filters = [...S.filters.values()].sort(byOrder), labels = labelList(), act = ix().active;
  const rowMenu = (a, items) => UI.pop(a, close => html`<div class="menu">${items.map(([ic, lb, fn, dg]) => html`<${MI} icon=${ic} label=${lb} danger=${dg} close=${close} onClick=${fn}/>`)}</div>`, { align: 'right' });
  return html`<${Topbar} sideOpen=${sideOpen} toggle=${toggle}/><div class="view"><div class="col800">
    <${Head} title="Filters & Labels"/>
    <${SecHead} title="Filters" right=${html`<button class="ibtn" aria-label="Add filter" onClick=${() => UI.form(filterForm(null))}><${Ic} n="plus" s=${18}/></button>`}/>
    ${filters.map(f => { const fn = filterFn(f.query); return html`<div class="list-row" key=${f.id}><button class="list-row" style="border:0;flex:1;min-width:0" onClick=${() => go('filter', f.id)}><${Ic} n="drop" s=${20}/><span class="tx">${f.name}</span><span class="ct">${fn ? act.filter(t => !isHeading(t) && fn(t)).length : ''}</span></button>
      <button class="ibtn" aria-label="Filter actions" onClick=${e => rowMenu(e.currentTarget, [['edit', 'Edit filter', () => UI.form(filterForm(f))], [f.isFavorite ? 'starf' : 'star', f.isFavorite ? 'Remove from favorites' : 'Add to favorites', () => patch('filters', f.id, { isFavorite: !f.isFavorite })], ['trash', 'Delete filter', () => del('filters', f.id), true]])}><${Ic} n="more" s=${18}/></button></div>`; })}
    ${filters.length ? null : html`<div class="showdone">Filters are saved searches, such as (today | overdue) & p1.</div>`}
    <${SecHead} title="Labels" right=${html`<button class="ibtn" aria-label="Add label" onClick=${() => UI.form(labelForm(null))}><${Ic} n="plus" s=${18}/></button>`}/>
    ${labels.map(l => html`<div class="list-row" key=${l.id}><button class="list-row" style="border:0;flex:1;min-width:0" onClick=${() => go('label', l.id)}><span style=${{ color: colorOf(l.color), display: 'inline-grid' }}><${Ic} n="tag" s=${20}/></span><span class="tx">${l.name}</span><span class="ct">${act.filter(t => (t.labels || []).includes(l.name)).length || ''}</span></button>
      <button class="ibtn" aria-label="Label actions" onClick=${e => rowMenu(e.currentTarget, [['edit', 'Edit label', () => UI.form(labelForm(l))], [l.isFavorite ? 'starf' : 'star', l.isFavorite ? 'Remove from favorites' : 'Add to favorites', () => A.updateLabel(l.id, { isFavorite: !l.isFavorite })], ['trash', 'Delete label', () => UI.confirm({ title: 'Delete "' + l.name + '"?', text: 'The label is removed from its tasks. The tasks stay.', ok: 'Delete', danger: true, onOk: () => A.deleteLabel(l.id) }), true]])}><${Ic} n="more" s=${18}/></button></div>`)}
    ${labels.length ? null : html`<div class="showdone">Type @name while adding a task to create a label.</div>`}
  </div></div>`;
}
function TaskListView({ title, tasks, note, defaults, sideOpen, toggle }) {
  const list = tasks.slice().sort((a, b) => (a.due && b.due ? dueSort(a, b) : a.due ? -1 : b.due ? 1 : prioSort(a, b)));
  return html`<${Topbar} sideOpen=${sideOpen} toggle=${toggle}/><div class="view"><div class="col800">
    <${Head} title=${title} sub=${note || countSub(list.length)}/>
    ${list.map(t => html`<${TaskItem} key=${t.id} t=${t} showProj showQ/>`)}
    ${defaults ? html`<${AddLine} defaults=${defaults}/>` : null}
    ${list.length ? null : html`<${Empty} icon="filters" title="No tasks match">Nothing fits this view right now.<//>`}
  </div></div>`;
}

/* ---- closed: every task that left the list, as done or as not needed (the address stays #completed) ---- */
function ClosedView({ sideOpen, toggle }) {
  const st = S.settings, [f, setF0] = useState(() => { const v = ls.get('closedf', 'all'); return v === 'done' || v === 'notneeded' ? v : 'all'; }), setF = v => { setF0(v); ls.set('closedf', v); };
  const all = [...S.tasks.values()].filter(t => t.checked), nDone = all.filter(t => closedAs(t) === 'done').length, nNn = all.length - nDone;
  const list = all.filter(t => f === 'all' || closedAs(t) === f).sort((a, b) => String(b.completedAt || '').localeCompare(String(a.completedAt || ''))), shown = list.slice(0, 300), by = [];
  for (const t of shown) { const d = t.completedAt ? ymd(new Date(t.completedAt)) : 'Earlier'; if (!by.length || by[by.length - 1].d !== d) by.push({ d, list: [] }); by[by.length - 1].list.push(t); }
  return html`<${Topbar} sideOpen=${sideOpen} toggle=${toggle}/><div class="view"><div class="col800">
    <${Head} title="Closed" sub=${html`<${Ic} n="done" s=${16}/><span>${nDone} done · ${nNn} not needed</span>`}/>
    <div class="seg closed-f" role="group" aria-label="Which closed tasks to show">
      ${[['all', 'All', all.length], ['done', 'Done', nDone], ['notneeded', 'Not needed', nNn]].map(([k, l, n]) => html`<button key=${k} class=${cx(f === k && 'on')} aria-pressed=${f === k ? 'true' : 'false'} onClick=${() => setF(k)}><span>${l}</span><span class="n">${n}</span></button>`)}</div>
    ${by.map(g => html`<div key=${g.d}><${SecHead} title=${g.d === 'Earlier' ? 'Earlier' : dayHeader(g.d, st)} n=${g.list.length}/>${g.list.map(t => html`<${TaskItem} key=${t.id} t=${t} showProj/>`)}</div>`)}
    ${list.length > shown.length ? html`<div class="showdone">Showing the newest ${shown.length} of ${list.length}.</div>` : null}
    ${list.length ? null : html`<${Empty} icon=${f === 'notneeded' ? 'notneeded' : 'done'} title=${f === 'notneeded' ? 'Nothing was closed as not needed' : f === 'done' ? 'Nothing done yet' : 'Nothing closed yet'}>Every task that leaves the list is kept here, as done or as not needed, so it is always clear why it is gone.<//>`}
  </div></div>`;
}

/* ---- matrix ---- */
// Wording of the 4-block picture: [what to do, when it applies]
const BLOCK = { 1: ['Do it immediately', 'urgent and important'], 2: ['Decide when you will do it', 'important, but not urgent'], 3: ['Delegate to somebody else', 'urgent, but not important'], 4: ['Do it later', 'not important, not urgent'] };
function MatrixTask({ r, no }) {
  const { t, e } = r, [going, go] = useComplete(t), di = dueInfo(t.due, S.settings), cat = CATS[e.cat][0], par = t.parentId && S.tasks.get(t.parentId);
  const dnd = isPhone() ? {} : {
    draggable: true,
    onDragStart: ev => { DRAG = { id: t.id }; ev.dataTransfer.effectAllowed = 'move'; try { ev.dataTransfer.setData('text/plain', t.id); } catch (_) { /* ignore */ } ev.currentTarget.classList.add('dragging'); },
    onDragEnd: ev => { DRAG = null; ev.currentTarget.classList.remove('dragging'); },
  };
  return html`<div class=${cx('mt', going && 'going')} ...${dnd} title=${e.reason || null} onContextMenu=${taskCtx(t)} onClick=${() => UI.openTask(t.id)}>
    ${no ? html`<span class="no" aria-label=${'Do number ' + no}>${no}</span>` : null}
    <span class=${'pd p' + (t.priority || 4)} aria-hidden="true"></span>
    <${Chk} t=${t} onClick=${go}/>
    <div class="t-body">
      <div class="t-content">${mdInline(titleOf(t))}</div>
      <div class="t-meta">
        ${di ? html`<span class=${'m due ' + di.cls}><${Ic} n="cal" s=${12}/><span>${di.text}</span>${t.due.recurring ? html`<${Ic} n="repeat" s=${11}/>` : null}</span>` : null}
        ${cat ? html`<span class="tag">${cat}</span>` : null}
        ${e.mode === 'yes' && e.tier === 1 && e.cat !== 'money' && e.cat !== 'father' ? html`<span class="tag">Urgent by rule</span>` : null}
        ${e.start ? html`<span class="tag">Start now</span>` : null}${e.rule === 'buy' ? html`<span class="tag">Buy</span>` : null}
        ${e.by === 'user' ? html`<span class="tag lock" title="You placed this one. Claude will not move it."><${Ic} n="lock" s=${12}/></span>` : null}
        ${par ? html`<span class="m"><${Ic} n="sub" s=${12}/><span>${clip(par.content || '', 28)}</span></span>` : null}
        ${t.projectId && t.projectId !== 'inbox' ? html`<span class="m"><span>${projName(t.projectId)}</span></span>` : null}
      </div>
    </div>
    <button class="mv" aria-label="Move to another quadrant" onClick=${ev => { ev.stopPropagation(); openTaskMenu(ev.currentTarget, t); }}><${Ic} n="more" s=${18}/></button>
  </div>`;
}
// One quadrant. `block` = a square of the 4-block picture (also used enlarged), otherwise a section of the list.
function Quadrant({ q, rows, focus, onFocus, block }) {
  const [on, setOn] = useState(false), key = 'mq' + q, shut = !block && SHUT.has(key), win = S.settings.urgentDays == null ? 1 : S.settings.urgentDays;
  const urgentQ = q === 1 || q === 3, groups = [];
  if (urgentQ) { const names = { 0: 'Today and overdue', 1: 'Urgent by your rules', 2: win === 0 ? 'Time to start' : win === 1 ? 'Tomorrow, or time to start' : 'Within ' + win + ' days, or time to start' }; for (const r of rows) { const g = groups[groups.length - 1]; if (g && g.k === r.e.tier) g.list.push(r); else groups.push({ k: r.e.tier, name: names[r.e.tier], list: [r] }); } }
  else { const dated = rows.filter(r => r.e.n != null), rest = rows.filter(r => r.e.n == null); if (dated.length) groups.push({ k: 'd', name: rest.length ? 'Has a date' : null, list: dated }); if (rest.length) groups.push({ k: 'n', name: dated.length ? 'No date yet' : null, list: rest }); }
  let no = 0;
  const add = e => { e.stopPropagation(); UI.quickAdd({ quadrant: q }); }, name = block ? BLOCK[q][0] : QUAD[q].name;
  const zoom = e => { if (e) e.stopPropagation(); onFocus(focus ? 0 : q); };
  return html`<section class=${cx('mq q' + q, on && 'dropon', shut && 'shut')} aria-label=${name + ', ' + rows.length + (rows.length === 1 ? ' task' : ' tasks')}
    onDragOver=${e => { if (DRAG) { e.preventDefault(); if (!on) setOn(true); } }} onDragLeave=${e => { if (!e.currentTarget.contains(e.relatedTarget)) setOn(false); }}
    onDrop=${e => { e.preventDefault(); setOn(false); const d = DRAG; DRAG = null; if (d) setQuadrant(d.id, q); }}>
    ${block ? html`<div class="mq-h bh" onClick=${zoom} title=${focus ? 'Back to all four blocks' : 'Enlarge this block'}>
        <span class="cap"><span class="ds">${BLOCK[q][1]}</span><span class="nm">${BLOCK[q][0]}</span></span><span class="sp"></span><span class="n">${rows.length}</span>
        <button class="ibtn add" aria-label=${'Add a task to ' + name} onClick=${add}><${Ic} n="plus" s=${18}/></button>
        <button class="ibtn zm" aria-label=${focus ? 'Back to all four blocks' : 'Enlarge ' + name} onClick=${zoom}><${Ic} n=${focus ? 'shrink' : 'expand'} s=${18}/></button></div>`
      : html`<div class="mq-h" onClick=${() => toggleShut(key)}>
        <span class="nm"><${Ic} n=${QUAD[q].icon} s=${18}/>${QUAD[q].name}</span><span class="ds">${QUAD[q].desc}</span><span class="sp"></span><span class="n">${rows.length}</span>
        <button class="ibtn" aria-label=${'Add a task to ' + name} onClick=${add}><${Ic} n="plus" s=${18}/></button>
        <span class="fold"><${Ic} n="down" s=${18}/></span></div>`}
    <div class="mq-l">
      ${groups.map(g => html`${g.name ? html`<div class="mq-g" key=${'g' + g.k}>${g.name}</div>` : null}${g.list.map(r => html`<${MatrixTask} key=${r.t.id} r=${r} no=${q === 1 ? ++no : 0}/>`)}`)}
      ${rows.length ? null : html`<div class="mq-e">${q === 1 ? (block ? 'Nothing urgent and important right now.' : 'Nothing urgent and important. Pull one from Schedule it.') : QUAD[q].hint}</div>`}
    </div></section>`;
}
function MatrixView({ sideOpen, toggle }) {
  const I = ix(), today = I.today, [hide, setHide] = useState(() => new Set(ls.get('mxhide', []))), [busy, setBusy] = useState(null), [focus, setFocus] = useState(0);
  const [mode, setMode0] = useState(() => (ls.get('mxmode', 'blocks') === 'list' ? 'list' : 'blocks')), blocks = mode === 'blocks';
  const setMode = m => { setMode0(m); ls.set('mxmode', m); setFocus(0); };
  const [all, setAll0] = useState(() => !!ls.get('mxall', false)), setAll = v => { setAll0(v); ls.set('mxall', v); };
  const places = I.active.map(t => [t, matrixPlace(t, today)]).filter(p => p[1]);
  const nLater = places.filter(p => p[1] === 'later').length, nNo = places.filter(p => p[1] === 'nodate').length, hd = S.settings.matrixDays == null ? 14 : S.settings.matrixDays;
  const base = places.filter(p => all || p[1] === 'in').map(p => p[0]), projIds = [...new Set(base.map(t => t.projectId || 'inbox'))];
  const rows = base.filter(t => !hide.has(t.projectId || 'inbox')).map(t => ({ t, e: eisOf(t, today) })), Q = { 1: [], 2: [], 3: [], 4: [] };
  rows.forEach(r => Q[r.e.q].push(r)); [1, 2, 3, 4].forEach(k => Q[k].sort(eisCmp));
  const loose = rows.filter(r => !r.e.sorted).length, first = Q[1][0] || Q[2][0];
  const flip = pid => { const nx = new Set(hide); if (nx.has(pid)) nx.delete(pid); else nx.add(pid); setHide(nx); ls.set('mxhide', [...nx]); };
  const sortAll = () => {
    if (busy) return; setBusy('Asking Claude…');
    classifyTasks(base.map(t => t.id), { onProgress: (a, b) => setBusy(a + ' of ' + b) })
      .then(n => UI.toast('Claude sorted ' + n + ' tasks by your rules.'), e => UI.toast(sampleError(e))).then(() => setBusy(null));
  };
  const quad = (q, block) => html`<${Quadrant} key=${q} q=${q} rows=${Q[q]} block=${block} focus=${focus === q} onFocus=${setFocus}/>`;
  return html`<${Topbar} sideOpen=${sideOpen} toggle=${toggle} right=${html`
      ${S.caps.sample ? html`<button class="tbtn" onClick=${sortAll} disabled=${!!busy}>${busy ? html`<span class="spin"></span><span>${busy}</span>` : html`<${Ic} n="spark" s=${20}/><span>Sort with Claude</span>`}</button>` : null}
      <button class="tbtn" onClick=${() => UI.settings('rules')}><${Ic} n="sliders" s=${20}/><span class="only-d">Rules</span></button>`}/>
    <div class=${cx('view full', blocks && 'fit')}><div class=${cx('mx-wrap', blocks ? 'blk' : 'lst')}>
      <div class="mx-bar"><h1>Matrix</h1>
        <div class="seg" role="group" aria-label="Matrix layout">
          <button class=${cx(blocks && 'on')} aria-pressed=${blocks ? 'true' : 'false'} onClick=${() => setMode('blocks')}><${Ic} n="matrix" s=${16}/><span>4 blocks</span></button>
          <button class=${cx(!blocks && 'on')} aria-pressed=${blocks ? 'false' : 'true'} onClick=${() => setMode('list')}><${Ic} n="list" s=${16}/><span>List</span></button></div>
        <div class="chips">${projIds.length > 1 ? html`<span class="lb">Showing</span>` : null}${projIds.length > 1 ? projIds.map(pid => html`<button key=${pid} class=${cx('chip', !hide.has(pid) && 'on')} aria-pressed=${!hide.has(pid) ? 'true' : 'false'} onClick=${() => flip(pid)}>${projName(pid)}</button>`) : null}</div>
      </div>
      ${nLater + nNo ? html`<div class="mx-hidden">${all ? html`<span>Showing everything, also ${nLater} later than ${hd === 14 ? '2 weeks' : hd + ' days'} and ${nNo} without a date.</span><button onClick=${() => setAll(false)}>Hide them</button>`
        : html`<span>${[nLater ? nLater + ' later than ' + (hd === 14 ? '2 weeks' : hd + ' days') : '', nNo ? nNo + ' without a date' : ''].filter(Boolean).join(' · ')} not shown.</span><button onClick=${() => setAll(true)}>Show them</button>`}</div>` : null}
      ${first ? html`<div class="first"><span class="lb">${Q[1][0] ? 'Do this first' : 'Nothing urgent. Next best'}</span>
        <span class="tt" onClick=${() => UI.openTask(first.t.id)}>${titleOf(first.t)}</span>
        ${Q[1].length > 1 ? html`<span class="then">Then: ${Q[1].slice(1, 3).map(r => clip(titleOf(r.t), 38)).join(' ‧ ')}</span>` : null}</div>` : null}
      ${loose && S.caps.sample && !busy ? html`<div class="banner"><span><b>${loose} ${loose === 1 ? 'task is' : 'tasks are'} placed by keyword rules only.</b> Claude can read them against your rules.</span><span class="sp"></span><button class="btn sec" onClick=${sortAll}>Sort with Claude</button></div>` : null}
      ${!blocks ? html`<div class="mx list">${[1, 2, 3, 4].map(q => quad(q, false))}</div>`
        : focus ? html`<div class="mx one">${quad(focus, true)}</div>`
        : html`<div class="bx" role="group" aria-label="Importance from bottom to top, urgency from left to right">
            <div class="bx-y" aria-hidden="true"><span>Important</span></div>
            ${quad(2, true)}${quad(1, true)}${quad(4, true)}${quad(3, true)}
            <div class="bx-x" aria-hidden="true"><span>Urgent</span></div>
          </div>`}
    </div></div>`;
}

/* ===== Task detail ===== */
function TaskDetail({ id, close }) {
  const t = S.tasks.get(id), st = S.settings, today = todayYmd();
  const [edit, setEdit] = useState(null), [ti, setTi] = useState(''), [de, setDe] = useState(''), [cm, setCm] = useState(''), [hist, setHist] = useState(false);
  const tRef = useRef(null), dRef = useRef(null), cRef = useRef(null);
  const grow = el => { if (el) { el.style.height = 'auto'; el.style.height = el.scrollHeight + 'px'; } };
  useLayoutEffect(() => { grow(tRef.current); grow(dRef.current); grow(cRef.current); });
  useLayoutEffect(() => { if (edit) { const el = edit === 'desc' ? dRef.current : tRef.current; if (el) { el.focus(); const n = el.value.length; try { el.setSelectionRange(n, n); } catch (e) { /* ignore */ } } } }, [edit]);
  useEffect(() => { if (!t) close(); }, [!t]);
  if (!t) return null;
  const p = projOf(t.projectId), sec = t.sectionId && S.sections.get(t.sectionId), par = t.parentId && S.tasks.get(t.parentId), kids = kidsOf(id), head = isHeading(t);
  const e = eisOf(t, today), di = dueInfo(t.due, st), win = st.urgentDays == null ? 1 : st.urgentDays;
  const startEdit = which => { setTi(t.content || ''); setDe(t.description || ''); setEdit(which); };
  const save = () => {
    if (!edit) return; const c = ti.trim() || t.content, d = de.trim();
    if (c !== t.content || d !== (t.description || '')) { A.updateTask(id, { content: c, description: d }); queueClassify(id); }
    setEdit(null);
  };
  const shut = () => { save(); close(); };
  const keys = ev => { if (ev.isComposing || ev.keyCode === 229) return; if (ev.key === 'Escape') { ev.stopPropagation(); setEdit(null); } else if (ev.key === 'Enter' && (ev.metaKey || ev.ctrlKey || ev.target === tRef.current)) { ev.preventDefault(); save(); } };
  const post = () => { if (cm.trim()) { A.addComment(id, cm); setCm(''); } };
  const why = e.by === 'user' ? 'You placed it here, so Claude leaves it alone.'
    : e.rule === 'buy' ? 'Something to buy or book: always urgent and important by your rules.'
    : e.rule === 'habit' ? 'A repeating habit: it sits in "Do it later" by your rules.'
    : (e.reason ? e.reason.replace(/\.$/, '') + '. ' : '') + (e.tier === 0 ? 'Urgent: due today or overdue.' : e.tier === 1 ? 'Urgent by your rules, whatever the date.' : e.tier === 2 && e.start ? 'Urgent: time to start, so the deadline does not surprise you (start date ' + fmtDay(e.start, st, true) + ').' : e.tier === 2 ? (win === 1 ? 'Urgent: due tomorrow.' : 'Urgent: due within ' + win + ' days.') : e.mode === 'no' ? 'Marked not time-critical.' : e.n != null ? 'Not urgent yet: due in ' + e.n + ' days.' : 'Not urgent: no date.');
  const [going, go2] = [false, e => { if (!kinGoing(t)) askClose(e, t); }];
  const stat = statusOf(t), tl = head ? [] : timelineOf(t), stale = head ? 0 : storyStale(t);
  const cAs = closedAs(t), cWhy = closedWhy(t);
  const statMenu = ev => UI.pop(ev.currentTarget, c => html`<div class="menu">
      ${t.checked ? closeItems(t, c) : html`${[[null, 'Automatic'], ['todo', STATUS.todo], ['doing', STATUS.doing], ['waiting', STATUS.waiting]].map(([k, l]) => html`<${MI} key=${l} label=${l} on=${(t.status || null) === k} close=${c} onClick=${() => A.updateTask(id, { status: k })}/>`)}
        <div class="msep"></div><div class="mlab">Close it as</div>${closeItems(t, c)}`}</div>`, { width: 250 });
  return html`<div class="scrim" onMouseDown=${ev => { if (ev.target === ev.currentTarget) shut(); }}>
    <div class="detail" role="dialog" aria-label="Task details" onClick=${onLinkClick}>
      <div class="dt-h">
        <div class="where">
          <button onClick=${() => { shut(); go(p && p.id !== 'inbox' ? 'project' : 'inbox', p && p.id !== 'inbox' ? p.id : undefined); }}><${ProjIcon} p=${p} s=${16}/><span>${p ? p.name : 'Inbox'}</span></button>
          ${sec ? html`<span>/</span><span>${sec.name}</span>` : null}
          ${par ? html`<span>/</span><button onClick=${() => { save(); UI.openTask(par.id); }}><${Ic} n="sub" s=${14}/><span>${clip(par.content || '', 40)}</span></button>` : null}
        </div>
        <button class="ibtn" aria-label="More actions" onClick=${ev => openTaskMenu(ev.currentTarget, t)}><${Ic} n="more" s=${22}/></button>
        <button class="ibtn" aria-label="Close" onClick=${shut}><${Ic} n="close" s=${22}/></button>
      </div>
      <div class="dt-b">
        <div class="dt-main">
          <div class="dt-top">
            ${head ? null : html`<${Chk} t=${t} onClick=${go2}/>`}
            <div style="flex:1;min-width:0">
              ${edit ? html`<div class="dt-edit">
                  <textarea ref=${tRef} id="dt-title" class="ti" rows="1" value=${ti} placeholder="Task name" aria-label="Task name" data-enter="send" onInput=${ev => setTi(ev.target.value)} onKeyDown=${keys}></textarea>
                  <textarea ref=${dRef} id="dt-desc" class="de" rows="2" value=${de} placeholder="Description" aria-label="Description" onInput=${ev => setDe(ev.target.value)} onKeyDown=${keys}></textarea>
                  <div class="row"><button class="btn sec" onClick=${() => setEdit(null)}>Cancel</button><button class="btn pri" onClick=${save}>Save</button></div></div>`
                : html`<div class="dt-title" style=${t.checked ? { textDecoration: 'line-through', color: 'var(--fg-3)' } : null} onClick=${ev => { if (!ev.target.closest('a')) startEdit('title'); }}>${mdInline(titleOf(t))}</div>
                  ${t.checked && !head ? html`<div class=${cx('dt-out', cAs === 'notneeded' && 'nn')}><${Ic} n=${cAs === 'notneeded' ? 'notneeded' : 'done'} s=${18}/>
                    <div><b>${STATUS[cAs]}</b>${t.completedAt ? ' · ' + fmtStamp(t.completedAt) : ''}${t.closedBy === 'claude' ? ' · closed by Claude' : ''}${cWhy ? html`<div class="why">${(cAs === 'notneeded' ? 'Why: ' : 'Result: ') + cWhy}</div>` : null}</div></div>` : null}
                  <div class=${cx('dt-descv', !t.description && 'ph')} onClick=${ev => { if (!ev.target.closest('a')) startEdit('desc'); }}>
                    ${t.description ? html`<${Md} text=${t.description}/>` : html`<span style="display:inline-flex;gap:6px;align-items:center"><${Ic} n="desc" s=${16}/>Description</span>`}</div>`}
            </div>
          </div>
          ${head ? null : html`<div class="dt-sec story">
            <h3>What happened and why<span class="sp"></span>${GSD ? html`<button class="lnk" onClick=${() => openInObsidian(t)} title="Open this task's note in your Obsidian vault"><${Ic} n="link" s=${14}/>Open in Obsidian</button>` : null}</h3>
            ${t.story && t.story.text ? html`<${Md} text=${t.story.text}/><div class="st-by">Summary by ${t.story.by === 'you' ? 'you' : 'Claude'}, ${fmtStamp(t.story.at)}${stale ? '. ' + stale + (stale === 1 ? ' newer entry' : ' newer entries') + ' in the full history' : ''}</div>`
              : html`<ul class="st-out">${outlineOf(t).map((x, i) => html`<li key=${i}>${x}</li>`)}</ul><div class="st-by">Automatic outline. Claude adds the reasons in the nightly review.</div>`}
            <button class="st-more" aria-expanded=${hist ? 'true' : 'false'} onClick=${() => setHist(!hist)}><${Ic} n="down" s=${14}/>${hist ? 'Hide the full history' : 'Show the full history (' + tl.length + ')'}</button>
            ${hist ? html`<ol class="tl">${tl.map((x, i) => html`<li key=${i}><span class="when">${fmtStamp(x.at)}</span>${WHO[x.by] ? html`<span class="who">${WHO[x.by]}</span>` : null}
              <div class="what">${x.note ? html`<${Md} text=${x.text}/>` : x.text}${x.link ? html` <a href=${x.link} target="_blank" rel="noopener noreferrer" data-ext="1">link</a>` : null}</div></li>`)}</ol>` : null}
          </div>`}
          <div class="dt-sec">
            ${kids.length ? html`<h3>Sub-tasks <span class="n">${kids.filter(k => k.checked).length}/${kids.length}</span></h3>` : null}
            ${kids.map(k => html`<${TaskItem} key=${k.id} t=${k} nest sortable showDone/>`)}
            <${AddLine} label="Add sub-task" defaults=${{ parentId: id, projectId: t.projectId || 'inbox', sectionId: t.sectionId || null }}/>
          </div>
          <div class="dt-sec">
            <h3>Comments <span class="n">${(t.comments || []).length || ''}</span></h3>
            ${(t.comments || []).map(c => html`<div class="cm" key=${c.id}>
              <span class="av">${((st.displayName || 'G')[0] || 'G').toUpperCase()}</span>
              <div class="bd"><div class="hd"><b>${st.displayName || 'You'}</b><span>${fmtStamp(c.postedAt)}</span><span class="sp"></span>
                  <button class="ibtn del" style="width:24px;height:24px" aria-label="Delete comment" onClick=${() => UI.confirm({ title: 'Delete this comment?', text: 'It cannot be brought back.', ok: 'Delete', danger: true, onOk: () => A.deleteComment(id, c.id) })}><${Ic} n="trash" s=${16}/></button></div>
                <${Md} text=${c.content}/>
                ${c.attachment && c.attachment.url ? html`<a class="att" href=${c.attachment.url} target="_blank" rel="noopener noreferrer"><${Ic} n="link" s=${14}/><span>${c.attachment.title || c.attachment.url}</span></a>` : null}
              </div></div>`)}
            <div class="cm-new"><textarea ref=${cRef} id="dt-comment" rows="1" value=${cm} placeholder="Comment" aria-label="Write a comment" onInput=${ev => setCm(ev.target.value)}
                onKeyDown=${ev => { if (ev.isComposing || ev.keyCode === 229) return; if (ev.key === 'Enter' && (ev.metaKey || ev.ctrlKey)) { ev.preventDefault(); post(); } }}></textarea>
              ${cm.trim() ? html`<div class="row"><button class="btn sec" onClick=${() => setCm('')}>Cancel</button><button class="btn pri" onClick=${post}>Comment</button></div>` : null}</div>
          </div>
        </div>
        <div class="dt-side">
          <div class="sf"><div class="lb">Project</div>
            <button class="val" onClick=${ev => UI.pop(ev.currentTarget, c => html`<${ProjectPicker} value=${t} close=${c} onPick=${w => A.moveTask(id, w)}/>`)}><${ProjIcon} p=${p} s=${16}/><span class="tx">${(p ? p.name : 'Inbox') + (sec ? ' / ' + sec.name : '')}</span></button></div>
          <div class="sf"><div class="lb">Date</div>
            <button class="val" onClick=${ev => UI.pop(ev.currentTarget, c => html`<${Scheduler} due=${t.due} close=${c} onPick=${d => A.updateTask(id, { due: d })}/>`)}>
              <span class=${di ? 'due ' + di.cls : 'ph'} style="display:inline-grid"><${Ic} n="cal" s=${16}/></span>
              <span class=${cx('tx', di ? 'due ' + di.cls : 'ph')}>${di ? di.text + (t.due.recurring ? ' (' + t.due.string + ')' : '') : 'Add date'}</span>
              ${t.due ? html`<span class="x" role="button" aria-label="Remove date" onClick=${ev => { ev.stopPropagation(); A.updateTask(id, { due: null }); }}><${Ic} n="close" s=${14}/></span>` : null}</button></div>
          <div class="sf"><div class="lb">Deadline</div>
            <button class="val" onClick=${ev => UI.pop(ev.currentTarget, c => html`<${Scheduler} plain due=${t.deadline ? { date: t.deadline } : null} close=${c} onPick=${d => A.updateTask(id, { deadline: d ? d.date : null })}/>`)}>
              <span class=${t.deadline ? '' : 'ph'} style="display:inline-grid"><${Ic} n="target" s=${16}/></span><span class=${cx('tx', !t.deadline && 'ph')}>${t.deadline ? fmtDay(t.deadline, st, true) : 'Add deadline'}</span>
              ${t.deadline ? html`<span class="x" role="button" aria-label="Remove deadline" onClick=${ev => { ev.stopPropagation(); A.updateTask(id, { deadline: null }); }}><${Ic} n="close" s=${14}/></span>` : null}</button></div>
          <div class="sf"><div class="lb">Priority</div>
            <button class="val" onClick=${ev => UI.pop(ev.currentTarget, c => html`<${PriorityMenu} value=${t.priority} close=${c} onPick=${v => A.updateTask(id, { priority: v })}/>`)}><${Flag} p=${t.priority || 4} s=${16}/><span class="tx">P${t.priority || 4}</span></button></div>
          ${head ? null : html`<div class="sf"><div class="lb">Status</div>
            <button class="val" id="dt-status" onClick=${statMenu}><span class=${'stdot ' + stat}></span><span class="tx">${STATUS[stat]}${t.checked || t.status ? '' : ' (automatic)'}</span></button>
            ${cWhy ? html`<div class="qwhy">${(cAs === 'notneeded' ? 'Why: ' : 'Result: ') + cWhy}</div>` : null}</div>`}
          <div class="sf"><div class="lb">Labels<span class="sp"></span>
              <button class="ibtn" style="width:22px;height:22px" aria-label="Edit labels" onClick=${ev => UI.pop(ev.currentTarget, () => html`<${LabelPicker} value=${t.labels || []} onChange=${v => { A.ensureLabels(v); A.updateTask(id, { labels: v }); }}/>`, { align: 'right' })}><${Ic} n="plus" s=${16}/></button></div>
            ${(t.labels || []).length ? html`<div class="lchips">${t.labels.map(l => html`<span class="lchip" key=${l}>${l}<button class="x" aria-label=${'Remove label ' + l} onClick=${() => A.updateTask(id, { labels: t.labels.filter(x => x !== l) })}><${Ic} n="close" s=${12}/></button></span>`)}</div>` : null}</div>
          ${head ? null : html`<div class="sf"><div class="lb">Matrix</div>
            <div class="qgrid">${[1, 2, 3, 4].map(q => html`<button key=${q} class=${cx('qv q' + q, e.q === q && 'on')} aria-pressed=${e.q === q ? 'true' : 'false'} onClick=${() => setQuadrant(id, q)}>${QUAD[q].name}<br/><span style="font-weight:400;opacity:.85">${QUAD[q].desc}</span></button>`)}</div>
            <div class="qwhy">${why} ${e.by === 'user' ? html`<button onClick=${() => clearQuadrant(id)}>Let the rules decide</button>` : e.by === 'claude' ? '(Sorted by Claude.)' : '(Keyword rule, not yet read by Claude.)'}</div></div>`}
          <div class="sf" style="font-size:12px;color:var(--fg-2)">
            ${t.createdAt ? html`<div>Added ${fmtStamp(t.createdAt)}</div>` : null}
            ${t.checked && t.completedAt ? html`<div>${cAs === 'notneeded' ? 'Closed as not needed' : 'Done'} ${fmtStamp(t.completedAt)}${t.closedBy === 'claude' ? ', by Claude' : ''}</div>` : null}
            ${t.duration ? html`<div>Takes about ${fmtDur(t.duration)}</div>` : null}
            ${t.todoistId ? html`<div><a data-ext="1" href=${'https://app.todoist.com/app/task/' + t.todoistId} target="_blank" rel="noopener noreferrer" style="text-decoration:underline">Open the original in Todoist</a></div>` : null}
          </div>
        </div>
      </div>
    </div></div>`;
}

/* ===== App shell: dialogs, search, settings, keyboard, phone navigation ===== */
/* A question that is open over the page lies above the messages (300) and below cards and menus (310): a message about
   the task closed before must never cover one of its buttons or take a tap that was meant for it. */
/** The dimmed surround of such a question covers the messages, and a tap on it closes the question. A message that is
    still drawn there is not part of that surround: a tap on its button presses the button (the Undo of the task closed
    before), a tap elsewhere on it does nothing, and the question stays open with what was typed into it. */
function toastUnder(e) {
  if (!document.elementsFromPoint) return false;
  for (const el of document.elementsFromPoint(e.clientX, e.clientY)) {
    if (!el.closest || !el.closest('.toast')) continue;
    const b = el.closest('.toast button'); if (b) b.click();
    return true;
  }
  return false;
}
const offBox = (e, close) => { if (e.target === e.currentTarget && !toastUnder(e)) close(); };
function ConfirmDialog({ o, close }) {
  return html`<div class="scrim" style="z-index:305" onMouseDown=${e => offBox(e, close)}><div class="dlg" role="alertdialog" aria-label=${o.title}>
    <h2>${o.title}</h2><p>${o.text}</p>
    <div class="row"><button class="btn sec" onClick=${close}>Cancel</button>${o.alt ? html`<button class="btn sec" onClick=${() => { close(); o.alt.fn(); }}>${o.alt.label}</button>` : null}<button class=${cx('btn pri')} onClick=${() => { close(); o.onOk(); }}>${o.ok || 'OK'}</button></div></div></div>`;
}
/** "Not needed": the task leaves the list without being done. The reason is optional: one tap on a ready one, a few words, or nothing.
    A repeating task is skipped for this time unless he stops it for good. On a task already closed as not needed it edits the reason. */
function NotNeededDialog({ id, close, then }) {
  const t = S.tasks.get(id), edit = !!t && t.closedAs === 'notneeded' && t.checked, cur = edit ? closedWhy(t) : '';
  const c0 = CLOSE_REASONS.find(r => cur === r || cur.startsWith(r + ': ')) || '';
  const [chip, setChip] = useState(c0), [txt, setTxt] = useState(c0 ? cur.slice(c0.length + 2) : cur), [once, setOnce] = useState(true), [, again] = useState(0), ref = useFocus();
  useEffect(() => { if (!t) { close(); UI.toast('This task was deleted elsewhere while this box was open. Nothing was saved.'); } }, [!t]);
  useEffect(() => () => { if (then) then(); }, []);      // the close step that opened this box gets the keyboard back when it closes
  if (!t) return null;
  const rec = !t.checked && !!nextDate(t), why = [chip, txt.trim()].filter(Boolean).join(': ');      // on its last date a repeating task closes like any other
  // what else saving does, said before he saves: open sub-tasks close with it, and a change of outcome takes along the sub-tasks that were closed with it
  const kids = !t.checked && !(rec && once) ? descendants(id).filter(k => !k.checked).length : 0, along = t.checked && !edit ? turnedWith(t).length : 0;
  const also = kids ? 'Also closes its ' + kids + (kids === 1 ? ' open sub-task.' : ' open sub-tasks.') : along ? 'Also changes the ' + along + (along === 1 ? ' sub-task' : ' sub-tasks') + ' closed with it.' : '';
  const submit = e => {
    e.preventDefault();
    // "Skip this time" was offered because the task had a next date. When that is gone at the moment of saving (the day
    // has turned, its last date has come), nothing is saved: the box shows what saving means now, and he decides again.
    if (rec && once && !nextDate(S.tasks.get(id))) { again(n => n + 1); UI.toast('It does not repeat after this time any more. Look again before you save.'); return; }
    close(); if (!(rec && once && A.nextRound(id, 'skip', why))) A.closeTask(id, 'notneeded', why);
  };
  return html`<div class="scrim" style="z-index:305" onMouseDown=${e => offBox(e, close)}><form class="dlg nn-dlg" role="dialog" aria-label="Not needed" onSubmit=${submit}>
    <h2>${edit ? 'Why it was not needed' : 'Not needed'}</h2>
    <p><b>${clip(plainText(titleOf(t)) || 'This task', 90)}</b>${edit ? '' : t.checked ? ' changes from done to not needed.' : rec ? ' repeats (' + t.due.string + ').' : ' leaves the list without being done. It stays under Closed, marked as not needed.'}</p>
    ${rec ? html`<div class="seg" role="group" aria-label="How long">
        <button type="button" class=${cx(once && 'on')} aria-pressed=${once ? 'true' : 'false'} onClick=${() => setOnce(true)}>Skip this time</button>
        <button type="button" class=${cx(!once && 'on')} aria-pressed=${once ? 'false' : 'true'} onClick=${() => setOnce(false)}>Stop for good</button></div>
      <p class="nn-note">${once ? 'It moves to its next date and keeps repeating.' : 'It stops repeating and stays under Closed, marked as not needed.'}</p>` : null}
    ${also ? html`<p class="nn-note nn-also">${also}</p>` : null}
    <div class="nn-lb">Why? <span>Optional</span></div>
    <div class="chips">${CLOSE_REASONS.map(r => html`<button type="button" key=${r} class=${cx('chip', chip === r && 'on')} aria-pressed=${chip === r ? 'true' : 'false'} onClick=${() => setChip(chip === r ? '' : r)}>${r}</button>`)}</div>
    <input ref=${ref} id="nn-why" class="fld" value=${txt} maxlength="200" autocomplete="off" aria-label="Reason in your own words" placeholder=${chip ? 'Add a few words' : 'Or say it in your own words'} onInput=${e => setTxt(e.target.value)}/>
    <div class="row" style="margin-top:16px"><button type="button" class="btn sec" onClick=${close}>Cancel</button><button type="submit" class="btn pri">${edit ? 'Save' : rec && once ? 'Skip this time' : 'Mark not needed'}</button></div>
  </form></div>`;
}
function FormDialog({ f, close }) {
  const [v, setV] = useState({ ...f.initial }), ref = useFocus();
  const ok = f.fields.every(x => !x.required || String(v[x.key] || '').trim());
  const submit = e => { e.preventDefault(); if (!ok) return; close(); f.onOk(v); };
  return html`<div class="scrim" style="z-index:305" onMouseDown=${e => offBox(e, close)}><form class="dlg" onSubmit=${submit}>
    <h2>${f.title}</h2>
    ${f.fields.map((x, i) => (x.type === 'check'
      ? html`<label style="display:flex;gap:8px;align-items:center;margin:12px 0"><input id=${'f-' + x.key} type="checkbox" checked=${!!v[x.key]} onChange=${e => setV({ ...v, [x.key]: e.target.checked })}/>${x.label}</label>`
      : html`<div style="margin:10px 0"><label for=${'f-' + x.key} style="display:block;font-size:12px;font-weight:600;color:var(--fg-2);margin-bottom:4px">${x.label}</label>
        ${x.type === 'select'
          ? html`<select id=${'f-' + x.key} class="fld" onChange=${e => setV({ ...v, [x.key]: e.target.value })}>${x.options.map(([val, lb]) => html`<option value=${val} selected=${v[x.key] === val}>${lb}</option>`)}</select>`
          : html`<input id=${'f-' + x.key} ref=${i === 0 ? ref : null} class="fld" type=${x.type === 'password' ? 'password' : 'text'} autocomplete=${x.type === 'password' ? 'new-password' : 'off'} value=${v[x.key] || ''} placeholder=${x.placeholder || ''} onInput=${e => setV({ ...v, [x.key]: e.target.value })}/>`}</div>`))}
    <div class="row" style="margin-top:16px"><button type="button" class="btn sec" onClick=${close}>Cancel</button><button type="submit" class="btn pri" disabled=${!ok}>${f.ok || 'Save'}</button></div>
  </form></div>`;
}

function SearchModal({ close }) {
  const [q, setQ] = useState(''), [idx, setIdx] = useState(0), ref = useRef(null), I = ix();
  useLayoutEffect(() => { if (ref.current) ref.current.focus(); }, []);   // before it is drawn: keys typed right after "/" never go lost
  const f = q.trim().toLowerCase(), items = [];
  const navs = [['Inbox', 'inbox', 'inbox'], ['Today', 'today', 'cal'], ['Upcoming', 'upcoming', 'upcoming'], ['Matrix', 'matrix', 'matrix'], ['Filters & Labels', 'filters-labels', 'filters'], ['Closed', 'completed', 'done']];
  if (!f) {
    navs.forEach(([l, v, ic]) => items.push({ icon: html`<${Ic} n=${ic} s=${18}/>`, label: 'Go to ' + l, fn: () => go(v) }));
    I.projects.forEach(p => items.push({ icon: html`<${Hash} color=${p.color} s=${18}/>`, label: p.name, fn: () => go('project', p.id) }));
  } else {
    const words = f.split(/\s+/), hit = s => { s = String(s || '').toLowerCase(); return words.every(w => s.includes(w)); };
    navs.filter(n => hit(n[0])).forEach(([l, v, ic]) => items.push({ icon: html`<${Ic} n=${ic} s=${18}/>`, label: 'Go to ' + l, fn: () => go(v) }));
    I.projects.filter(p => hit(p.name)).forEach(p => items.push({ icon: html`<${Hash} color=${p.color} s=${18}/>`, label: p.name, right: 'Project', fn: () => go('project', p.id) }));
    labelList().filter(l => hit(l.name)).forEach(l => items.push({ icon: html`<${Ic} n="tag" s=${18}/>`, label: l.name, right: 'Label', fn: () => go('label', l.id) }));
    const all = [...S.tasks.values()], seen = new Set(), add = t => { if (seen.has(t.id) || seen.size >= 40) return; seen.add(t.id); items.push({ icon: html`<${Chk} t=${t} onClick=${e => { if (!kinGoing(t)) askClose(e, t); }}/>`, label: titleOf(t), right: projName(t.projectId), done: t.checked, fn: () => UI.openTask(t.id) }); };
    all.filter(t => !t.checked && hit(t.content)).forEach(add);
    all.filter(t => !t.checked && hit((t.content || '') + ' ' + (t.description || '') + ' ' + (t.labels || []).join(' ') + ' ' + (t.comments || []).map(c => c.content).join(' '))).forEach(add);
    all.filter(t => t.checked && hit(t.content)).forEach(add);
  }
  const cur = Math.min(idx, Math.max(0, items.length - 1)), run = it => { close(); it.fn(); };
  return html`<div class="scrim" onMouseDown=${e => { if (e.target === e.currentTarget) close(); }}><div class="find" role="dialog" aria-label="Search">
    <div class="find-in"><${Ic} n="search" s=${20}/><input ref=${ref} id="search-in" value=${q} placeholder="Search tasks, projects and labels" aria-label="Search" onInput=${e => { setQ(e.target.value); setIdx(0); }}
      onKeyDown=${e => { if (e.isComposing || e.keyCode === 229) return; if (e.key === 'ArrowDown') { e.preventDefault(); setIdx(Math.min(items.length - 1, cur + 1)); } else if (e.key === 'ArrowUp') { e.preventDefault(); setIdx(Math.max(0, cur - 1)); } else if (e.key === 'Enter' && items[cur]) run(items[cur]); }}/>
      <button class="ibtn" aria-label="Close search" onClick=${close}><${Ic} n="close" s=${20}/></button></div>
    <div class="find-l">${items.map((it, i) => html`<button class=${cx('mi', i === cur && 'act')} onClick=${() => run(it)} onMouseMove=${() => i !== cur && setIdx(i)}>
        <span class="ic">${it.icon}</span><span class="tx" style=${it.done ? { textDecoration: 'line-through', color: 'var(--fg-3)' } : null}>${it.label}</span>${it.right ? html`<span class="rt">${it.right}</span>` : null}</button>`)}
      ${items.length ? null : html`<div class="empty" style="padding:28px 16px"><b>No results</b>Try fewer or different words.</div>`}</div></div></div>`;
}


/* ---- standalone app only: sign-in, account, install ---- */
const Logo = ({ s }) => html`<svg width=${s || 40} height=${s || 40} viewBox="0 0 64 64" aria-hidden="true"><rect width="64" height="64" rx="14" fill="#dc4c3e"/>
  <g fill="#fff"><rect x="11" y="11" width="19" height="19" rx="5" opacity=".6"/><rect x="11" y="34" width="19" height="19" rx="5" opacity=".6"/><rect x="34" y="34" width="19" height="19" rx="5" opacity=".6"/><rect x="34" y="11" width="19" height="19" rx="5"/></g>
  <path d="M38.500 20.500l3.600 3.700 6.600-7.200" fill="none" stroke="#dc4c3e" stroke-width="3" stroke-linecap="round" stroke-linejoin="round"/></svg>`;
function AuthScreen() {
  const a = GSD.status(), create = !!a.setupCode && a.open === true, again = create && a.owner === true;
  const [email, setEmail] = useState(a.email || ''), [pw, setPw] = useState(''), [pw2, setPw2] = useState(''), [busy, setBusy] = useState(false), [err, setErr] = useState('');
  useEffect(() => { if (a.owner == null) GSD.checkSetup(); const on = () => GSD.checkSetup(); window.addEventListener('online', on); return () => window.removeEventListener('online', on); }, []);
  const submit = e => {
    e.preventDefault(); if (busy) return; setErr('');
    if (create && pw.length < 8) { setErr('Use a password with at least 8 characters.'); return; }
    if (create && pw !== pw2) { setErr('The two passwords are not the same.'); return; }
    setBusy(true);
    (create ? GSD.claim(email, pw) : GSD.signIn(email, pw)).catch(x => { setErr((x && x.message) || 'Something went wrong. Try again.'); setBusy(false); });
  };
  let body;
  if (a.auth === 'checking') body = html`<div class="auth-wait"><span class="spin"></span>Opening GSD list</div>`;
  else if (!a.configured) body = html`<p class="auth-note"><b>Not connected yet.</b><br/>This copy of the app has no database set. Ask Claude to finish the setup.</p>`;
  else if (a.owner === false && !create) body = html`<p class="auth-note"><b>This app is not set up yet.</b><br/>Open the one-time setup link from your Claude chat on this device. It lets you choose your own email and password.</p>`;
  else body = html`<form onSubmit=${submit}>
      <h1>${again ? 'Set a new sign-in' : create ? 'Create your sign-in' : 'Sign in'}</h1>
      <p class="auth-note">${again ? 'Choose a new email and password. Your tasks stay as they are.' : create ? 'You do this once. It becomes the only account: nobody else can sign up.' : 'Your tasks are private to your account.'}</p>
      <label for="au-email">Email</label>
      <input id="au-email" class="fld" type="email" name="email" autocomplete="username" inputmode="email" autocapitalize="off" spellcheck=${false} required value=${email} onInput=${e => setEmail(e.target.value)}/>
      <label for="au-pw">${create ? 'Choose a password (8 characters or more)' : 'Password'}</label>
      <input id="au-pw" class="fld" type="password" name="password" autocomplete=${create ? 'new-password' : 'current-password'} required value=${pw} onInput=${e => setPw(e.target.value)}/>
      ${create ? html`<label for="au-pw2">Type the password again</label>
        <input id="au-pw2" class="fld" type="password" name="password2" autocomplete="new-password" required value=${pw2} onInput=${e => setPw2(e.target.value)}/>` : null}
      ${err ? html`<div class="auth-err" role="alert">${err}</div>` : null}
      <button type="submit" class="btn pri" disabled=${busy}>${busy ? html`<span class="spin"></span>` : null}${again ? 'Save and open' : create ? 'Create and open' : 'Sign in'}</button>
      ${create ? null : html`<p class="auth-foot">Forgot the password? Ask Claude in your GSD list chat to reset it.</p>`}
    </form>`;
  return html`<div class="auth"><div class="auth-card"><div class="auth-logo"><${Logo}/><span>GSD list</span></div>${body}</div></div>`;
}
const standaloneMode = () => { try { return window.matchMedia('(display-mode: standalone)').matches || navigator.standalone === true; } catch (e) { return false; } };
/* The version this page was built as. The standalone app carries it in its page (tools/build.py writes it); the Claude page has none. */
const APP_VERSION = (() => { const m = document.querySelector('meta[name="gsd-version"]'), v = m && m.getAttribute('content'); return v && /^[0-9a-f]{6,40}$/.test(v) ? v : ''; })();
// busy: a check is running. ready: a newer version is on this device and starts with the next start of the app. wait: the
// time limit of the running check. n: counts the checks and their ends, so that a late answer to an ended check does
// nothing. at: when "ready" was said (the restart button takes no tap in its first second, see AccountSettings).
const UPD = { busy: false, ready: false, wait: 0, n: 0, at: 0 };
const updEnd = msg => { clearTimeout(UPD.wait); UPD.wait = 0; UPD.busy = false; UPD.n++; if (msg) UI.toast(msg, null, null, 'version'); emit(); };
/** A newer version is on this device. The app never restarts by itself, also not when he asked for the newer version:
    a restart takes whatever is being typed with it. It says so and offers the restart, here and in the settings. */
const updReady = () => { UPD.ready = true; UPD.at = performance.now(); setTimeout(emit, 1050); updEnd(); UI.toast('A new version of GSD list is ready.', () => location.reload(), 'Reload', 'version'); };
/** Looks for a newer version of the app and fetches it. The app does the same by itself each time it opens; this is for
    "do I have the newest one?". Every check ends with a message and a free button: its time limit runs from his tap, so
    a connection that takes a request and never answers ends there too. */
function checkVersion() {
  if (UPD.busy) return;
  const my = ++UPD.n, mine = () => UPD.busy && UPD.n === my, sw = 'serviceWorker' in navigator ? navigator.serviceWorker : null;
  const NOT_YET = 'The newer version is not ready yet. Close GSD list and open it again in a minute.', NO_CHECK = 'The version could not be checked. This needs a connection.';
  let newer = false;                                                            // this check has read that a newer version is out
  UPD.busy = true;
  UPD.wait = setTimeout(() => { if (mine()) updEnd(newer ? NOT_YET : NO_CHECK); }, window.__YK_UPD_WAIT__ > 0 ? window.__YK_UPD_WAIT__ : 45000);
  emit();
  fetch('sw.js', { cache: 'no-store' }).then(r => r.ok ? r.text() : Promise.reject(new Error('status ' + r.status))).then(t => {
    if (!mine()) return;                                                        // the time was up: a late answer says nothing
    const m = /VERSION = '([0-9a-f]{6,40})'/.exec(t), v = m && m[1];
    if (!v) throw new Error('no version');
    if (v === APP_VERSION) { UPD.ready = false; updEnd('This is the newest version of GSD list.'); return; }
    newer = true;
    // The browser fetches the newer version (or goes on with a fetch that is under way).
    return (sw ? sw.getRegistration() : Promise.resolve(null)).then(reg => reg ? reg.update().then(() => reg) : null).then(reg => {
      if (!mine()) return;                                                      // ended meanwhile: the newer version took over (the listener at the start said so), or the time was up
      const w = reg && (reg.installing || reg.waiting);
      if (w) {
        UI.toast('A newer version is loading.', null, null, 'version');
        // Its fetch can fail (a file did not arrive). The listener belongs to this check alone: a worker also ends as
        // "redundant" when a later version replaces it, long after this check.
        w.addEventListener('statechange', () => { if (w.state === 'redundant' && mine()) updEnd('The newer version could not be loaded. Try again in a minute.'); });
        return;
      }
      // Nothing is being fetched. The newer version is on the device when nothing keeps an older copy here (a restart
      // reads the page from the server), or when its files are here completely: its cache holds the page. The cache's
      // name alone tells nothing: a cache is there, empty, from the first moment of a fetch and stays after a failed
      // one. Otherwise the browser was handed the older version file once more (right after a release two servers can
      // disagree for a moment), and nothing newer is here yet.
      if (!reg) { updReady(); return; }
      const name = 'gsd-list-' + v;
      return caches.has(name).then(has => has ? caches.open(name).then(c => c.match('index.html')) : null).then(hit => { if (mine()) { if (hit) updReady(); else updEnd(NOT_YET); } });
    });
  }).catch(() => { if (mine()) updEnd(NO_CHECK); });
}
function AccountSettings() {
  const n = GSD.status(), file = useRef(null), p = n.pending;
  const line = !n.online ? 'You are offline. ' + (p ? p + (p === 1 ? ' change is' : ' changes are') + ' kept on this device and will be sent when you are back online.' : 'You see the tasks saved on this device.')
    : n.error ? 'The server did not accept the last sync: ' + n.error
    : p ? 'Saving ' + p + (p === 1 ? ' change' : ' changes') + '.'
    : 'Everything is saved' + (n.lastSync ? ' (last checked ' + fmtStamp(new Date(n.lastSync).toISOString()) + ').' : '.');
  const save = () => {
    const blob = new Blob([JSON.stringify(GSD.exportAll(), null, 1)], { type: 'application/json' }), a = document.createElement('a');
    a.href = URL.createObjectURL(blob); a.download = 'gsd-list-backup-' + todayYmd() + '.json'; document.body.appendChild(a); a.click(); a.remove(); setTimeout(() => URL.revokeObjectURL(a.href), 5000);
  };
  const load = e => {
    const f = e.target.files && e.target.files[0]; e.target.value = ''; if (!f) return;
    f.text().then(t => { const k = GSD.importAll(JSON.parse(t)); UI.toast('Loaded ' + k + ' items from the backup.'); }).catch(x => UI.toast((x && x.message && /backup/.test(x.message)) ? x.message : 'That file could not be read as a GSD list backup.'));
  };
  const newPw = () => UI.form({ title: 'Change password', ok: 'Change', initial: { pw: '' }, fields: [{ key: 'pw', label: 'New password (8 characters or more)', type: 'password', required: true }],
    onOk: v => { if (String(v.pw).length < 8) { UI.toast('The password needs at least 8 characters. Nothing was changed.'); return; } GSD.changePassword(v.pw).then(() => UI.toast('Password changed.'), x => UI.toast(x.message || 'The password was not changed.')); } });
  const out = () => UI.confirm({ title: 'Sign out on this device?', text: p ? p + (p === 1 ? ' change has' : ' changes have') + ' not reached the server yet and will be lost if you sign out now.' : 'Your tasks stay in your account. This device forgets its saved copy.', ok: 'Sign out', onOk: () => GSD.signOut() });
  return html`<h3 id="set-account">Account and sync</h3>
    <p>Signed in as <b>${n.email || 'your account'}</b>. ${line}</p>
    <div class="row"><button class="btn sec" onClick=${() => { GSD.syncNow(); UI.toast('Checking for changes.'); }}><${Ic} n="sync" s=${16}/>Sync now</button>
      <button class="btn sec" onClick=${newPw}>Change password</button><button class="btn sec" onClick=${out}>Sign out</button></div>
    <h3>Backup</h3>
    <p>A backup file holds every task, project, label and setting. Loading one adds or replaces items with the same id and never deletes anything.</p>
    <div class="row"><button class="btn sec" onClick=${save}>Save a backup file</button><button class="btn sec" onClick=${() => file.current && file.current.click()}>Load a backup file</button>
      <input ref=${file} type="file" accept="application/json,.json" style="display:none" aria-label="Backup file" onChange=${load}/></div>
    ${APP_VERSION ? html`<h3>Version</h3>
      <p id="set-version">This device runs version <b>${APP_VERSION}</b>. ${UPD.ready ? 'A newer one is ready: it starts when GSD list is restarted.' : 'GSD list looks for a newer one each time it opens.'}</p>
      <div class="row">${UPD.ready
        // The restart button comes where the check button was. In its first second it takes no tap: a second tap that
        // was meant for "Check for a new version" must not restart the app.
        ? html`<button key="restart" class="btn pri" disabled=${performance.now() - UPD.at < 1000} onClick=${() => { if (performance.now() - UPD.at >= 1000) location.reload(); }}>Restart GSD list</button>`
        : html`<button key="check" class="btn sec" disabled=${UPD.busy} onClick=${checkVersion}>${UPD.busy ? html`<span class="spin"></span>` : null}Check for a new version</button>`}</div>` : null}
    ${standaloneMode() ? null : html`<h3>Install on this device</h3>
      <p>Android (Chrome): open the browser menu and choose "Add to Home screen" or "Install app". Computer (Chrome or Edge): use the install icon at the right end of the address bar. iPhone and iPad (Safari): Share, then "Add to Home Screen".</p>
      ${S.install ? html`<div class="row"><button class="btn pri" onClick=${installApp}>Install GSD list</button></div>` : null}`}`;
}
function ObsidianSettings() {
  const o = obsCfg(), v = Vault.state(), [vault, setVault] = useState(o.vault), [folder, setFolder] = useState(o.folder);
  useEffect(() => { setVault(o.vault); }, [o.vault]);
  const save = () => {
    const nv = vault.trim(), nf = folder.trim().replace(/^[\\/]+|[\\/]+$/g, '') || 'GSD list';
    if (nv === o.vault && nf === o.folder) return;
    setSettings({ obsidian: { vault: nv, folder: nf } });
    if (nf !== o.folder && v.connected) setTimeout(() => Vault.rewrite(), 300);
  };
  return html`<h3 id="set-obsidian">Obsidian</h3>
    <p>Every task has a note in your vault: its status, a short story of what happened and why, and the full history behind a fold. Claude sessions that read the vault see the same notes.</p>
    <div class="line"><label for="ob-vault">Vault name</label><input id="ob-vault" class="fld" style="width:200px" value=${vault} placeholder="SecondBrain" onInput=${e => setVault(e.target.value)} onBlur=${save}/></div>
    <div class="line"><label for="ob-folder">Folder inside the vault</label><input id="ob-folder" class="fld" style="width:200px" value=${folder} placeholder="GSD list" onInput=${e => setFolder(e.target.value)} onBlur=${save}/></div>
    ${!v.supported ? html`<p class="note">This device cannot write files into a folder. Connect the vault from GSD list on your computer (Chrome or Edge), where the notes are then kept up to date. Here, "Open in Obsidian" on a task copies its note and hands it to the Obsidian app.</p>`
      : !v.connected ? html`<p>On this computer the app can write the notes straight into the vault folder and keep them up to date while it is open.</p>
        <div class="row"><button class="btn pri" onClick=${() => Vault.connect()}>Choose the vault folder</button></div>`
      : html`<p>${v.paused ? 'Writing is paused: this computer asks again before the app may write into ' + v.name + '.' : 'Writing notes to ' + v.name + '/' + o.folder + (v.last ? ' (' + v.count + ' files, last checked ' + fmtStamp(new Date(v.last).toISOString()) + ').' : '.')}${v.error ? ' Last problem: ' + v.error : ''}</p>
        <div class="row">${v.paused ? html`<button class="btn pri" onClick=${() => Vault.resume()}>Resume</button>` : html`<button class="btn sec" disabled=${v.busy} onClick=${() => Vault.syncNow().then(() => UI.toast('All notes were written again.'))}>${v.busy ? html`<span class="spin"></span>` : null}Write all notes again</button>`}
          <button class="btn sec" onClick=${() => Vault.connect()}>Choose another folder</button><button class="btn sec" onClick=${() => Vault.disconnect()}>Stop writing notes</button></div>`}`;
}
function installApp() { const ev = S.install; if (!ev) return; S.install = null; emit(); try { ev.prompt(); } catch (e) { /* ignore */ } }

function SettingsModal({ section, close }) {
  const st = S.settings, [crit, setCrit] = useState(st.criteria || DEFAULT_CRITERIA), [name, setName] = useState(st.displayName || '');
  const [pull, setPull] = useState(null), [sorting, setSorting] = useState(null), body = useRef(null);
  useEffect(() => { const el = document.getElementById('set-' + section); if (el && body.current) body.current.scrollTop = el.offsetTop - 60; }, []);
  const doPull = () => {
    if (pull && pull.busy) return; setPull({ busy: true, msg: 'Asking Todoist…' });
    pullTodoist(msg => setPull({ busy: true, msg })).then(m => setPull({ msg: (m.tasks ? 'Added ' + m.tasks + (m.tasks === 1 ? ' task' : ' tasks') : 'Nothing new in Todoist') + (m.projects ? ', ' + m.projects + ' projects' : '') + '.' + (m.partial ? ' Todoist has more than this page could read in one go; the scheduled review brings in the rest.' : '') }),
      e => setPull({ msg: mcpError(e), err: true }));
  };
  const sortAll = () => {
    if (sorting && sorting.busy) return; setSorting({ busy: true, msg: 'Asking Claude…' });
    classifyTasks(ix().active.filter(inMatrix).map(t => t.id), { onProgress: (a, b) => setSorting({ busy: true, msg: a + ' of ' + b }) })
      .then(n => setSorting({ msg: 'Sorted ' + n + ' tasks.' }), e => setSorting({ msg: sampleError(e) }));
  };
  const K = (k, d) => html`<tr><td><span class="kbd">${k}</span></td><td>${d}</td></tr>`;
  return html`<div class="scrim" onMouseDown=${e => { if (e.target === e.currentTarget) close(); }}><div class="set" role="dialog" aria-label="Settings">
    <div class="set-h"><span>Settings</span><span class="sp"></span><button class="ibtn" aria-label="Close settings" onClick=${close}><${Ic} n="close" s=${22}/></button></div>
    <div class="set-b" ref=${body}>
      ${GSD ? html`<${AccountSettings}/><${ObsidianSettings}/>` : null}
      <h3 id="set-general">General</h3>
      <div class="line"><label for="set-name">Name shown in the sidebar</label><input id="set-name" class="fld" style="width:200px" value=${name} onInput=${e => setName(e.target.value)} onBlur=${() => name.trim() !== (st.displayName || '') && setSettings({ displayName: name.trim() })}/></div>
      <div class="line"><label for="set-df">Date format</label><select id="set-df" class="fld" onChange=${e => setSettings({ dateFormat: e.target.value })}>
        <option value="DMY" selected=${st.dateFormat !== 'MDY'}>10 Nov</option><option value="MDY" selected=${st.dateFormat === 'MDY'}>Nov 10</option></select></div>
      <div class="line"><label for="set-ud">A task counts as urgent when it is due within</label><select id="set-ud" class="fld" onChange=${e => setSettings({ urgentDays: +e.target.value })}>
        ${[[0, 'today only'], [1, 'today and tomorrow'], [3, '3 days'], [7, '7 days'], [14, '14 days']].map(([n, l]) => html`<option value=${n} selected=${(st.urgentDays == null ? 1 : st.urgentDays) === n}>${l}</option>`)}</select></div>
      <div class="line"><label for="set-md">The Matrix shows dated tasks from this long before their date</label><select id="set-md" class="fld" onChange=${e => setSettings({ matrixDays: +e.target.value })}>
        ${[[7, '7 days'], [14, '14 days'], [30, '30 days'], [3650, 'always']].map(([n, l]) => html`<option value=${n} selected=${(st.matrixDays == null ? 14 : st.matrixDays) === n}>${l}</option>`)}</select></div>
      ${GSD ? null : html`<div class="line"><label for="set-ac">Let Claude sort each task you add or rename</label><input id="set-ac" type="checkbox" checked=${st.autoClassify !== false} onChange=${e => setSettings({ autoClassify: e.target.checked })}/></div>`}

      <h3 id="set-rules">Matrix rules</h3>
      <p>${GSD ? 'These are your rules, in your words. Claude follows them in the nightly review. Until then a new task is placed by its date and by keywords. Edit the rules any time. A task you place by hand stays where you put it.'
        : 'These are your rules, in your words. Claude follows them when it sorts tasks, here and in the scheduled review. Edit them any time. A task you place by hand stays where you put it.'}</p>
      <textarea id="set-crit" class="fld" value=${crit} onInput=${e => setCrit(e.target.value)} aria-label="Matrix rules"></textarea>
      <div class="row"><button class="btn pri" disabled=${crit.trim() === (st.criteria || DEFAULT_CRITERIA).trim()} onClick=${() => { setSettings({ criteria: crit.trim() }); UI.toast('Rules saved.'); }}>Save rules</button>
        <button class="btn sec" onClick=${() => setCrit(DEFAULT_CRITERIA)}>Restore the starting rules</button>
        ${S.caps.sample ? html`<button class="btn sec" disabled=${!!(sorting && sorting.busy)} onClick=${sortAll}>${sorting && sorting.busy ? html`<span class="spin"></span>` : html`<${Ic} n="spark" s=${16}/>`}Sort all tasks now</button>` : null}
        ${sorting ? html`<span class="note">${sorting.msg}</span>` : null}</div>

      <h3 id="set-todoist">Todoist</h3>
      <p>${GSD ? 'Your Todoist tasks were copied here when this app started. Nothing is copied from Todoist any more: new tasks are added here, by you or by Claude. Nothing in Todoist was changed or deleted.'
        : 'Brings in tasks that exist in Todoist and not here, with their comments. It only reads: nothing in Todoist is changed or deleted. Tasks you deleted here stay deleted.'}</p>
      <div class="row" style=${GSD ? { display: 'none' } : null}>${S.caps.mcp ? html`<button class="btn sec" disabled=${!!(pull && pull.busy)} onClick=${doPull}>${pull && pull.busy ? html`<span class="spin"></span>` : html`<${Ic} n="sync" s=${16}/>`}Pull new tasks from Todoist</button>` : html`<span class="note">Connectors are not available in this view. Open the page on claude.ai to use this.</span>`}
        ${pull ? html`<span class="note" style=${pull.err ? { color: 'var(--p1)' } : null}>${pull.msg}</span>` : st.todoistPulledAt ? html`<span class="note">Last pulled ${fmtStamp(st.todoistPulledAt)}</span>` : null}</div>

      <h3 id="set-help">Keyboard shortcuts</h3>
      <table><tbody>${K('Q', 'Add a task')}${K('/ or Ctrl K', 'Search')}${K('M', 'Open or close the sidebar')}${K('G then I', 'Go to Inbox')}${K('G then T', 'Go to Today')}${K('G then U', 'Go to Upcoming')}${K('G then X', 'Go to Matrix')}${K('Enter', 'Save the task you are typing')}${K('Esc', 'Close or cancel')}</tbody></table>
      <h3>Words you can type in a task name</h3>
      <table><tbody>
        ${K('today, tom, fri, next mon', 'Sets the date')}${K('nov 20, 20 nov, 11/20, 2027-01-05', 'A specific day or year')}${K('tomorrow 5pm, fri 17:30, at 9', 'Adds a time')}
        ${K('in 3 days, next week, this weekend', 'Counted from today')}${K('every day, every mon, every 15th', 'Repeats')}${K('今日, 明日, 来週, 11月20日, 毎週月曜', 'Japanese works too')}
        ${K('p1 to p4', 'Priority')}${K('@label', 'Label')}${K('#Project', 'Project')}${K('{nov 30}', 'Deadline')}</tbody></table>
      <p style="margin-top:14px">The date words are recognized as you type and removed from the name when you save. Use the x on the date chip to keep a word as plain text.</p>
    </div></div></div>`;
}

let wantTask = null;
function takeTaskHash() {
  const m = /^#task-(.+)$/.exec(location.hash || ''); if (!m) return false;
  try { wantTask = decodeURIComponent(m[1]); } catch (e) { wantTask = m[1]; }
  try { history.replaceState(null, '', location.pathname + location.search + '#today'); } catch (e) { location.hash = 'today'; }
  return true;
}
function App() {
  useStore();
  const [route, setRoute] = useState(parseHash()), [sideOpen, setSideOpen] = useState(() => ls.get('side', true)), [drawer, setDrawer] = useState(false);
  const [pops, setPops] = useState([]), [toasts, setToasts] = useState([]);
  const [qa, setQa] = useState(null), [detail, setDetail] = useState(null), [find, setFind] = useState(false), [prefs, setPrefs] = useState(null), [dlg, setDlg] = useState(null), [form, setForm] = useState(null), [nn, setNn] = useState(null);
  const live = useRef({}), nnThen = useRef(null); live.current = { pops, qa, detail, find, prefs, dlg, form, nn, drawer, sideOpen, route };
  UI.pop = (anchor, renderFn, opts) => {
    const r = anchor && anchor.getBoundingClientRect ? anchor.getBoundingClientRect() : anchor || { left: 80, right: 80, top: 80, bottom: 80 };
    setPops(p => [...p, { id: uid(), rect: { left: r.left, right: r.right, top: r.top, bottom: r.bottom }, render: renderFn, opts: opts || {} }]);
  };
  // key: the task a message with an Undo is about. A newer message about the same task replaces the older one, so two Undo buttons for one task are never on the screen.
  // step: when the step behind the message was made. For a choice that faded out first that is the moment of the choice (KB.as), not of the message.
  UI.toast = (msg, fn, label, key) => { const id = uid(), step = KB.as || ++KB.step; setToasts(t => [...(key ? t.filter(x => x.key !== key) : t).slice(-2), { id, msg, fn, label, key, step }]); setTimeout(() => setToasts(t => t.filter(x => x.id !== id)), fn ? 7000 : 4500); };
  UI.openTask = id => setDetail(id); UI.quickAdd = d => setQa(d || {}); UI.confirm = o => setDlg(o); UI.form = f => setForm(f); UI.notNeeded = (id, then) => { nnThen.current = then || null; setNn(id); };
  UI.settings = sec => setPrefs(sec || 'general'); UI.search = () => setFind(true); UI.closeSide = () => setDrawer(false);
  const toggleSide = () => { if (isPhone()) setDrawer(d => !d); else setSideOpen(o => { ls.set('side', !o); return !o; }); };
  useEffect(() => {
    const onHash = () => { takeTaskHash(); setRoute(parseHash()); setPops([]); };
    let gAt = 0, zUndid = false;
    const onKey = e => {
      const s = live.current;
      // A key that belongs to text being composed with an input method (Japanese) is the input method's own: the Esc
      // that cancels the composition closes nothing here, and no shortcut runs on such a key.
      if (e.isComposing || e.keyCode === 229) return;
      if (e.key === 'Escape') {
        if (e.repeat) return;                                                                // a held Esc closes one layer, not everything under it
        if (s.pops.length) setPops(p => p.slice(0, -1)); else if (s.dlg) setDlg(null); else if (s.nn) setNn(null); else if (s.form) setForm(null); else if (s.find) setFind(false);
        else if (s.qa) setQa(null); else if (s.prefs) setPrefs(null); else if (s.detail) setDetail(null); else if (s.drawer) setDrawer(false);
        return;
      }
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === 'k') { e.preventDefault(); if (!s.pops.length && !s.dlg && !s.nn && !s.form) setFind(true); return; }   // not underneath a card, a menu or a question that is open
      const el = e.target, typing = el && (el.tagName === 'INPUT' || el.tagName === 'TEXTAREA' || el.tagName === 'SELECT' || el.isContentEditable);
      if (e.key === 'Tab' && (s.dlg || s.nn || s.form) && !s.pops.length) {                 // Tab stays inside a question that is open over the page
        const d = [...document.querySelectorAll('.dlg')].pop(), els = d ? [...d.querySelectorAll('button,input,select,textarea,a[href]')].filter(x => !x.disabled && x.tabIndex >= 0 && x.getClientRects().length) : [];
        const i = els.indexOf(document.activeElement), n = els.length;
        if (n && (i < 0 || i === (e.shiftKey ? 0 : n - 1))) { e.preventDefault(); els[e.shiftKey ? n - 1 : 0].focus(); }
        return;
      }
      if ((e.metaKey || e.ctrlKey) && !e.shiftKey && !e.altKey && e.key.toLowerCase() === 'z') {
        // Ctrl+Z presses the Undo of the newest message that has one, as long as nothing was typed since that message
        // came: then it is still the step made last, also when a field only holds the keyboard (after a close in search).
        // Once he has typed, Ctrl+Z is the text's own undo again, as everywhere, and no older step is taken back behind
        // his back. Not under a card or a question that is open, and not while a choice is still fading out (its message
        // is not there yet, and the one before it is not what he means).
        // A held Ctrl+Z takes back one step: where its press was an Undo the repeats do nothing more (and eat no text).
        // Outside a text field there is no text of its own to take back: the browser must not reach into a field that
        // does not hold the keyboard and empty it.
        if (e.repeat) { if (zUndid) e.preventDefault(); return; }
        zUndid = false;
        const b = s.pops.length || s.dlg || s.nn || s.form || KB.fading ? null : [...document.querySelectorAll('.toast button[data-undo]')].pop();
        if (b && +b.dataset.step > KB.typed) { e.preventDefault(); zUndid = true; b.click(); }
        else if (!isText(el)) e.preventDefault();                                           // a select or a checkbox that holds the keyboard is no text field either
        return;
      }
      if (typing || e.metaKey || e.ctrlKey || e.altKey || s.qa || s.find || s.prefs || s.dlg || s.form || s.nn || s.pops.length) return;
      const k = e.key.toLowerCase();
      if (Date.now() - gAt < 1200) { gAt = 0; const to = { i: 'inbox', t: 'today', u: 'upcoming', x: 'matrix', c: 'completed', f: 'filters-labels' }[k]; if (to) { e.preventDefault(); setDetail(null); go(to); } return; }
      if (k === 'g') { gAt = Date.now(); return; }
      if (s.detail) return;
      if (k === 'q') { e.preventDefault(); setQa({}); } else if (k === '/' || k === 'f') { e.preventDefault(); setFind(true); } else if (k === 'm') { e.preventDefault(); toggleSide(); }
    };
    const tick = setInterval(() => { if (IX && IX.today !== todayYmd()) emit(); }, 60000);
    const vis = () => { if (!document.hidden) emit(); };
    window.addEventListener('hashchange', onHash); window.addEventListener('keydown', onKey); document.addEventListener('visibilitychange', vis);
    return () => { window.removeEventListener('hashchange', onHash); window.removeEventListener('keydown', onKey); document.removeEventListener('visibilitychange', vis); clearInterval(tick); };
  }, []);
  useEffect(() => {
    if (!wantTask || S.phase !== 'ready' || (GSD && S.auth !== 'in')) return;
    const id = wantTask; wantTask = null;
    if (S.tasks.has(id)) setDetail(id); else UI.toast('That task is not on this list any more.');
  });
  if (GSD && S.auth !== 'in') return html`<${AuthScreen}/>`;
  const today = todayYmd(), vp = { sideOpen, toggle: toggleSide };
  const qaDefaults = () => {
    const d = { ...(qa || {}) };
    if (!d.quadrant) {
      if (route.view === 'today') d.due = { date: today, time: null, string: '', recurring: false };
      else if (route.view === 'project') d.projectId = route.id;
      else if (route.view === 'label') { const l = S.labels.get(route.id); if (l) d.labels = [l.name]; }
    }
    return d;
  };
  let view;
  if (S.phase === 'boot') view = html`<${Topbar} ...${vp}/><div class="view"><div class="empty"><span class="spin" style="width:22px;height:22px;margin:0 auto 14px;display:block"></span><b>${S.slow ? 'Still trying to reach your tasks' : 'Loading your tasks'}</b>${S.slow ? 'Check your connection. This page keeps trying on its own.' : ''}</div></div>`;
  else if (route.view === 'inbox') view = html`<${ProjectView} pid="inbox" ...${vp}/>`;
  else if (route.view === 'project') view = html`<${ProjectView} pid=${route.id} ...${vp}/>`;
  else if (route.view === 'upcoming') view = html`<${UpcomingView} ...${vp}/>`;
  else if (route.view === 'matrix') view = html`<${MatrixView} ...${vp}/>`;
  else if (route.view === 'filters-labels') view = html`<${FiltersLabelsView} ...${vp}/>`;
  else if (route.view === 'completed') view = html`<${ClosedView} ...${vp}/>`;
  else if (route.view === 'label') { const l = S.labels.get(route.id); view = html`<${TaskListView} title=${l ? l.name : 'Label'} tasks=${l ? ix().active.filter(t => (t.labels || []).includes(l.name)) : []} defaults=${l ? { labels: [l.name] } : null} ...${vp}/>`; }
  else if (route.view === 'filter') {
    const f = S.filters.get(route.id), fn = f ? filterFn(f.query) : null;
    view = html`<${TaskListView} title=${f ? f.name : 'Filter'} tasks=${fn ? ix().active.filter(t => !isHeading(t) && fn(t)) : []} note=${f && !fn ? 'This filter uses a query this app cannot read yet: ' + f.query : f ? f.query : null} ...${vp}/>`;
  } else view = html`<${TodayView} ...${vp}/>`;
  const tab = (v, icon, label) => html`<button class=${cx(route.view === v && 'on')} onClick=${() => go(v)}>${icon}<span>${label}</span></button>`;
  return html`<div class=${cx('app', !sideOpen && 'side-closed', drawer && 'side-open')}>
    <${Sidebar} route=${route} toggle=${toggleSide}/>
    <div class="side-scrim" onClick=${() => setDrawer(false)}></div>
    <main class="main" key=${route.view + (route.id || '')}>
      ${GSD && Vault.state().paused ? html`<div class="banner" style="margin:8px 16px 0"><span><b>Obsidian notes are paused.</b> This computer asks again before the app may write into ${Vault.state().name}.</span><span class="sp"></span><button class="btn pri" onClick=${() => Vault.resume()}>Resume</button></div>` : null}
      ${GSD && S.install && !standaloneMode() && !ls.get('noinstall', false) ? html`<div class="banner" style="margin:8px 16px 0"><span><b>Put GSD list on this device.</b> It opens like any other app, also without a connection.</span><span class="sp"></span>
        <button class="btn pri" onClick=${installApp}>Install</button><button class="ibtn" aria-label="Not now" onClick=${() => { ls.set('noinstall', true); emit(); }}><${Ic} n="close" s=${18}/></button></div>` : null}
      ${!GSD && /^https:\/\//.test(S.settings.movedTo || '') ? html`<div class="banner" style="margin:8px 16px 0"><span><b>GSD list now has its own app.</b> This Claude page is the old copy${S.settings.movedAt ? ' from ' + fmtDay(String(S.settings.movedAt).slice(0, 10), S.settings, true) : ''}: changes made here do not reach the app.</span><span class="sp"></span>
        <a class="btn pri" href=${S.settings.movedTo} target="_blank" rel="noopener noreferrer">Open the app</a></div>` : null}
      ${S.phase === 'nodb' ? html`<div class="banner" style="margin:8px 16px 0"><span><b>Your tasks are not connected in this view.</b> Open this page on claude.ai or in the Claude app while signed in, and they load and save there.</span></div>` : null}
      ${view}
    </main>
    <nav class="tabs" aria-label="Main views">
      ${tab('inbox', html`<${Ic} n="inbox"/>`, 'Inbox')}${tab('today', html`<${TodayIcon}/>`, 'Today')}${tab('upcoming', html`<${Ic} n="upcoming"/>`, 'Upcoming')}${tab('matrix', html`<${Ic} n="matrix"/>`, 'Matrix')}
      <button onClick=${() => setDrawer(true)}><${Ic} n="menu"/><span>Browse</span></button></nav>
    <button class="fab" aria-label="Add task" onClick=${() => setQa({})}><${Ic} n="plus" s=${28}/></button>
    ${detail ? html`<${TaskDetail} key=${detail} id=${detail} close=${() => setDetail(null)}/>` : null}
    ${qa ? html`<div class="scrim" onMouseDown=${e => { if (e.target === e.currentTarget) setQa(null); }}><div class="qa" role="dialog" aria-label="Add task"><${TaskEditor} big defaults=${qaDefaults()} onDone=${() => setQa(null)}/></div></div>` : null}
    ${find ? html`<${SearchModal} close=${() => setFind(false)}/>` : null}
    ${prefs ? html`<${SettingsModal} section=${prefs} close=${() => setPrefs(null)}/>` : null}
    ${form ? html`<${FormDialog} f=${form} close=${() => setForm(null)}/>` : null}
    ${nn ? html`<${NotNeededDialog} key=${nn} id=${nn} then=${nnThen.current} close=${() => setNn(null)}/>` : null}
    ${dlg ? html`<${ConfirmDialog} o=${dlg} close=${() => setDlg(null)}/>` : null}
    ${pops.map(p => html`<${PopView} key=${p.id} p=${p} close=${() => setPops(x => x.filter(y => y.id !== p.id))}/>`)}
    <div class="toastbox" role="status" aria-live="polite">${toasts.map(t => html`<div class="toast" key=${t.id}><span>${t.msg}</span>
      ${t.fn ? html`<button data-undo=${t.label ? null : '1'} data-step=${t.step} title=${t.label ? null : 'Undo (Ctrl+Z)'} aria-keyshortcuts=${t.label ? null : 'Control+Z Meta+Z'} onClick=${() => { t.fn(); setToasts(x => x.filter(y => y.id !== t.id)); }}>${t.label || 'Undo'}</button>` : null}</div>`)}</div>
  </div>`;
}

window.__yk_place = matrixPlace;
window.__yk = { S, A, DateNL, go, eisOf, parseQuick, GSD, Vault, noteOf, vaultFiles, statusOf, timelineOf, outlineOf, closedAs, UI };
takeTaskHash();
if (GSD) {
  // Standalone app: wait for the sign-in, then run on the synced local database.
  let begun = false; S.auth = 'checking';
  window.addEventListener('beforeinstallprompt', e => { e.preventDefault(); S.install = e; emit(); });
  window.addEventListener('appinstalled', () => { S.install = null; emit(); });
  let vaultUp = false;
  S.onData = () => { if (S.phase !== 'ready') return; if (!vaultUp) { vaultUp = true; Vault.restore(); } else Vault.schedule(); };
  GSD.start({
    onChange: () => { const a = GSD.status(); S.auth = a.auth; if (a.auth === 'in' && !begun) { begun = true; window.__YK_DB__ = GSD.db; startStore(); } emit(); },
    toast: (m, fn, label) => UI.toast(m, fn, label),
  });
  if (/[?&]add=1\b/.test(location.search)) { try { history.replaceState(null, '', location.pathname + (location.hash || '#today')); } catch (e) { /* ignore */ } setTimeout(() => UI.quickAdd && UI.quickAdd(), 600); }
  if ('serviceWorker' in navigator && /^https:$|^http:$/.test(location.protocol) && window.GSD_CONFIG && window.GSD_CONFIG.sw !== false) {
    const had = !!navigator.serviceWorker.controller;
    navigator.serviceWorker.register('sw.js').catch(() => {});
    navigator.serviceWorker.addEventListener('controllerchange', () => { if (had || UPD.busy) updReady(); });   // a newer version has taken over: said once, with the restart on offer
  }
} else startStore();
render(html`<${App}/>`, document.getElementById('root'));

})();
