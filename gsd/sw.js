/* GSD list service worker: keeps the app itself on the device so it opens instantly and without a connection.
   Tasks are not handled here: the app keeps them in its own local database and syncs them itself. */
const VERSION = '085764919a48', CACHE = 'gsd-list-' + VERSION;
const FILES = ["app.js", "config.js", "icons/apple-touch-icon.png", "icons/favicon.svg", "icons/icon-192.png", "icons/icon-32.png", "icons/icon-512.png", "icons/icon-96.png", "icons/maskable-192.png", "icons/maskable-512.png", "index.html", "lib/preact-htm.js", "lib/supabase.js", "manifest.webmanifest"];
self.addEventListener('install', e => {
  e.waitUntil(caches.open(CACHE).then(c => c.addAll(FILES.map(f => new Request(f, { cache: 'reload' })))).then(() => self.skipWaiting()));
});
self.addEventListener('activate', e => {
  e.waitUntil(caches.keys().then(ks => Promise.all(ks.filter(k => k.indexOf('gsd-list-') === 0 && k !== CACHE).map(k => caches.delete(k)))).then(() => self.clients.claim()));
});
self.addEventListener('fetch', e => {
  const r = e.request;
  if (r.method !== 'GET') return;
  const u = new URL(r.url), scope = new URL(self.registration.scope);
  if (u.origin !== scope.origin || u.pathname.indexOf(scope.pathname) !== 0) return;     // the database is reached directly
  e.respondWith((async () => {
    const c = await caches.open(CACHE);
    const hit = await c.match(r.mode === 'navigate' ? 'index.html' : r, { ignoreSearch: true });
    if (hit) return hit;
    try { return await fetch(r); } catch (err) { return (r.mode === 'navigate' && (await c.match('index.html'))) || Response.error(); }
  })());
});
