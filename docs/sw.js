self.addEventListener('install', (e) => {
  e.waitUntil(caches.open('gainers-cache').then((cache) => cache.addAll(['/top20-monthly-gainers/'])));
});
self.addEventListener('fetch', (e) => {
  e.respondWith(caches.match(e.request).then((response) => response || fetch(e.request)));
});