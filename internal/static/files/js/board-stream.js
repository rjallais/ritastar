// Board SSE stream lifecycle helper loaded before Datastar (script-src 'self').
// Keeps @get(...) inside Datastar attributes while centralizing URL cursor sync,
// visibility pause/resume, health clocks, and jittered reconnect backoff.

function syncURL(host, region) {
	if (!host || !region) return;
	const raw = host.getAttribute('data-stream-url');
	if (!raw) return;
	const u = new URL(raw, window.location.href);
	u.searchParams.set('s', region.dataset.seq || '0');
	u.searchParams.set('g', region.dataset.gen || '0');
	u.searchParams.set('src', region.dataset.src || '0');
	const next = u.pathname + u.search;
	if (raw !== next) host.setAttribute('data-stream-url', next);
}

function bindVisibility(host) {
	if (!host || host.id !== 'board-stream-host' || host._streamVisBound) return;
	host._streamVisBound = true;
	document.addEventListener('visibilitychange', () => {
		if (!host.isConnected) return;
		if (document.hidden) {
			if ((host._streamInflight || 0) > 0 && !host._streamPaused) {
				host._streamPaused = true;
				host._streamController?.abort();
			}
		} else if (host._streamPaused && (host._streamInflight || 0) === 0) {
			host._streamPaused = false;
			host.dispatchEvent(new Event('ritastar-stream-reconnect'));
		}
	});
}

function handleFetch(host, type, argsRaw, accessMismatch, setState) {
	if (!host || host.id !== 'board-stream-host') return;
	const updateState = typeof setState === 'function' ? setState : () => {};
	if (accessMismatch && (type === 'finished' || type === 'error' || type === 'retries-failed')) {
		window.location.href = '/';
		return;
	}
	if (type === 'started') {
		host._streamInflight = (host._streamInflight || 0) + 1;
		host._streamOpenedAt = 0;
		host._streamSignalOpenedAt = 0;
		host._streamSawBoard = false;
		host._streamSawSignal = false;
		host._streamConfirmedAt = 0;
		clearTimeout(host._streamTimer);
		host._streamTimer = null;
		updateState('connecting');
	} else if (type === 'datastar-patch-elements') {
		host._streamSawBoard = true;
		if (!host._streamOpenedAt) host._streamOpenedAt = Date.now();
		if (!host._streamConfirmedAt) host._streamConfirmedAt = Date.now();
	} else if (type === 'datastar-patch-signals') {
		host._streamSawSignal = true;
		if (!host._streamOpenedAt) host._streamOpenedAt = Date.now();
		if (!host._streamSignalOpenedAt) host._streamSignalOpenedAt = Date.now();
	} else if (type === 'retrying') {
		updateState('reconnecting');
	} else if (type === 'error' || type === 'retries-failed') {
		host._streamBadStatus = type === 'error' ? String(argsRaw?.status ?? '') : '';
		updateState('offline');
	} else if (type === 'finished') {
		host._streamInflight = Math.max(0, (host._streamInflight || 0) - 1);
		const badStatus = host._streamBadStatus || '';
		host._streamBadStatus = '';
		const streamHealthy = (host._streamSawBoard && host._streamConfirmedAt > 0 && host._streamOpenedAt > 0 && Date.now() - host._streamOpenedAt >= 1000) || (host._streamSawSignal && host._streamSignalOpenedAt > 0 && Date.now() - host._streamSignalOpenedAt > 5000);
		const boardConfirmed = host._streamSawBoard && host._streamConfirmedAt > 0;
		host._streamSawBoard = false;
		host._streamSawSignal = false;
		host._streamConfirmedAt = 0;
		host._streamOpenedAt = 0;
		host._streamSignalOpenedAt = 0;
		if (streamHealthy) host._streamRetry = 0;
		if (host._streamPaused) {
			// Update state before dispatching reconnect so synchronous 'started'
			// handling ('connecting') is not overwritten.
			updateState('reconnecting');
			if (!document.hidden && host.isConnected) {
				host._streamPaused = false;
				host.dispatchEvent(new Event('ritastar-stream-reconnect'));
			}
			return;
		}
		updateState('offline');
		const statusCode = Number(badStatus);
		const nonRetryable4xx = statusCode >= 400 && statusCode < 500 && statusCode !== 408 && statusCode !== 429;
		if ((host._streamInflight || 0) === 0 && !nonRetryable4xx) {
			const attempt = (host._streamRetry = Math.min((host._streamRetry || 0) + 1, 11));
			const delay = Math.max(boardConfirmed ? 1000 : 0, (attempt > 10 ? 60000 : Math.min(500 * Math.pow(1.5, attempt - 1), 5000)) * (0.5 + Math.random()));
			updateState('reconnecting');
			clearTimeout(host._streamTimer);
			host._streamTimer = setTimeout(() => {
				host._streamTimer = null;
				if (!host.isConnected || (host._streamInflight || 0) > 0) return;
				if (document.hidden) {
					if (!host._streamVisWait) {
						host._streamVisWait = true;
						document.addEventListener('visibilitychange', () => {
							host._streamVisWait = false;
							if (!document.hidden && host.isConnected && !(host._streamInflight > 0)) {
								host.dispatchEvent(new Event('ritastar-stream-reconnect'));
							}
						}, { once: true });
					}
					return;
				}
				host.dispatchEvent(new Event('ritastar-stream-reconnect'));
			}, delay);
		}
	}
}

window.__ritastarBoardStream = Object.freeze({ syncURL, bindVisibility, handleFetch });
