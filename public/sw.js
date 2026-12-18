self.addEventListener('install', () => {
    self.skipWaiting();
});

self.addEventListener('activate', (event) => {
    event.waitUntil(self.clients.claim());
});

self.addEventListener('push', (event) => {
    let data = {};
    try {
        data = event.data ? event.data.json() : {};
    } catch {
        data = { body: event.data ? event.data.text() : '' };
    }

    const title = data.title || '收到新消息';
    const body = data.body || '点击查看详情';
    const url = data.url || '/';
    const tag = data.tag || 'kefu-push';
    const role = data.role || 'user';
    const email = data.email || '';
    const forceShow = Boolean(data.forceShow);

    event.waitUntil((async () => {
        if (!forceShow) {
            const windowClients = await self.clients.matchAll({
                type: 'window',
                includeUncontrolled: true
            });
            const hasFocusedMatchingTab = windowClients.some((client) => {
                if (!client.focused || client.visibilityState !== 'visible') return false;
                try {
                    const pathname = new URL(client.url).pathname;
                    const isAdminTab = pathname.startsWith('/carmin') || pathname.endsWith('/admin.html');
                    return role === 'admin' ? isAdminTab : !isAdminTab;
                } catch {
                    return false;
                }
            });
            if (hasFocusedMatchingTab) return;
        }

        await self.registration.showNotification(title, {
            body,
            icon: '/icon-192.png',
            badge: '/icon-192.png',
            tag,
            renotify: true,
            vibrate: [160, 70, 160],
            data: { url, role, email }
        });
    })());
});

self.addEventListener('notificationclick', (event) => {
    event.notification.close();
    const info = event.notification.data || {};
    const targetUrl = info.url || '/';
    const role = info.role || 'user';
    const email = info.email || '';

    event.waitUntil((async () => {
        const windowClients = await self.clients.matchAll({
            type: 'window',
            includeUncontrolled: true
        });

        for (const client of windowClients) {
            try {
                const pathname = new URL(client.url).pathname;
                const isAdminTab = pathname.startsWith('/carmin') || pathname.endsWith('/admin.html');
                if ((role === 'admin' && isAdminTab) || (role !== 'admin' && !isAdminTab)) {
                    await client.focus();
                    if (email) {
                        client.postMessage({ type: 'open_chat', email });
                    }
                    return;
                }
            } catch {}
        }

        if (self.clients.openWindow) {
            await self.clients.openWindow(targetUrl);
        }
    })());
});
