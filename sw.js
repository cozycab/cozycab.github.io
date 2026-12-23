// COZYCAB service worker: makes the app installable and lets it open without network.
// App files: network first, always revalidated (updates arrive on the next start), cache as fallback.
// Pinned CDN libraries and fonts: cache first (their URLs never change content).
const VERSION = 'cozycab-1.12.8';
const SHELL = [
  './',
  './index.html',
  './app.js',
  './manifest.webmanifest',
  './fonts/inter.woff2',
  './fonts/manrope.woff2',
  './fonts/outfit.woff2',
  './fonts/jetbrains-mono.woff2',
  './icons/icon-192.png',
  './icons/icon-512.png',
  './icons/apple-touch-icon.png',
];
const CDN_HOSTS = ['cdn.jsdelivr.net'];

self.addEventListener('install', (e) => {
  e.waitUntil(caches.open(VERSION).then((c) => c.addAll(SHELL)).then(() => self.skipWaiting()));
});

self.addEventListener('activate', (e) => {
  e.waitUntil(
    caches
      .keys()
      .then((keys) => Promise.all(keys.filter((k) => k !== VERSION).map((k) => caches.delete(k))))
      .then(() => self.clients.claim()),
  );
});

self.addEventListener('fetch', (e) => {
  const req = e.request;
  if (req.method !== 'GET') return;
  const url = new URL(req.url);

  if (CDN_HOSTS.includes(url.hostname) || (url.origin === self.location.origin && url.pathname.endsWith('.woff2'))) {
    e.respondWith(
      caches.match(req).then(
        (hit) =>
          hit ||
          fetch(req).then((res) => {
            if (res.ok || res.type === 'opaque') {
              const copy = res.clone();
              caches.open(VERSION).then((c) => c.put(req, copy));
            }
            return res;
          }),
      ),
    );
    return;
  }

  if (url.origin !== self.location.origin) return;

  // ask GitHub every time (no-cache = revalidate, a tiny 304 if nothing changed) instead of trusting the
  // browser's own 10-minute cache, so a new version arrives at the very next start. By URL, because a
  // request of mode "navigate" cannot be copied with new options.
  e.respondWith(
    fetch(req.url, { cache: 'no-cache', credentials: 'same-origin' })
      .then((res) => {
        if (res.ok) {
          const copy = res.clone();
          caches.open(VERSION).then((c) => c.put(req, copy));
        }
        return res;
      })
      .catch(() =>
        caches
          .match(req, { ignoreSearch: true })
          .then((hit) => hit || (req.mode === 'navigate' ? caches.match('./index.html') : Response.error())),
      ),
  );
});
