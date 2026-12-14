        // ── Persistent state cache ─────────────────────────────────────────────
        const STATE_CACHE_KEY = 'pbs_monitor_cache_v1';
        const PLATFORM_OVERVIEW_KEY = 'pbs_monitor_platform_overview_open';

        const ERROR_DESCRIPTIONS = {
            401: 'Unauthenticated – No valid API token was provided.',
            403: 'Access denied – The API token is invalid or lacks read permissions.',
            404: 'Endpoint not found – The requested API resource does not exist (possibly an outdated URL).',
            429: 'Too many requests – The server rate limit was reached. Please wait a moment and try again.',
            500: 'Internal server error – The server reported an unexpected error.',
            502: 'Bad gateway – The API server is unreachable (proxy error or server restart).',
            503: 'Service unavailable – The server is temporarily overloaded or under maintenance.',
            504: 'Gateway timeout – The API server did not respond in time.',
            no_network: 'No network connection – The server is unreachable (network error, DNS issue, or no internet).',
        };

        let refreshTimer = null;
        let currentDatastores = [];
        let currentPlatformStats = null;
        const backupBrowserCache = new Map();
        const loadingBackupBrowsers = new Set();
        const openBackupBrowsers = new Set();
        const openAlertingPanels = new Set();
        const openUsageHistoryPanels = new Set();
        const openRescalePanels = new Set();
        const usageHistoryCache = new Map();          // dsId → { range, data }
        const loadingUsageHistory = new Set();
        const usageHistoryRanges = new Map();         // dsId → "30d" (default)
        const usageHistoryHiddenSeries = new Map();   // dsId → Set<"percent"|"used-bytes"|"total-bytes"|"points"|"warn"|"crit">
        const USAGE_HISTORY_DEFAULT_HIDDEN_SERIES = ['points'];
        const usageHistoryZoom = new Map();           // dsId → { from, to } (unix seconds)
        const FORECAST_PREFS_KEY = 'pbs_monitor_forecast_v1';
        const FORECAST_HORIZON_OPTIONS = [30, 90, 180, 365];
        const FORECAST_BASIS_OPTIONS = [
            { value: 'visible', label: 'Visible range' },
            { value: '7d', label: 'Last 7d' },
            { value: '14d', label: 'Last 14d' },
            { value: '30d', label: 'Last 30d' },
            { value: '90d', label: 'Last 90d' },
            { value: 'custom', label: 'Custom' },
        ];
        const usageForecastPrefs = new Map();         // dsId → { enabled, basisMode, fitFrom, fitTo, horizonDays, dragMode }
        const usageForecastCache = new Map();         // dsId → { key, data }
        const loadingUsageForecast = new Set();
        let chartDragState = null;
        let _statusBannerTimer = null;

        // ── Cache helpers ──────────────────────────────────────────────────────
        function saveStateToCache(datastores, stats) {
            try {
                localStorage.setItem(STATE_CACHE_KEY, JSON.stringify({
                    timestamp: new Date().toISOString(),
                    datastores,
                    stats: stats || null,
                }));
            } catch (_) { /* quota exceeded or unavailable — ignore */ }
        }

        function loadStateFromCache() {
            try {
                const raw = localStorage.getItem(STATE_CACHE_KEY);
                return raw ? JSON.parse(raw) : null;
            } catch (_) { return null; }
        }

        function showCachedBanner(timestamp) {
            document.getElementById('cachedTimestamp').textContent =
                new Date(timestamp).toLocaleString('de-DE');
            document.getElementById('cachedBanner').style.display = '';
        }

        function hideCachedBanner() {
            document.getElementById('cachedBanner').style.display = 'none';
        }

        // ── Error categorisation ───────────────────────────────────────────────
        function categorizeError(message) {
            const m = String(message || '');
            const statusMatch = m.match(/\bHTTP (\d{3})\b/);
            if (statusMatch) {
                const code = parseInt(statusMatch[1]);
                return { code, description: ERROR_DESCRIPTIONS[code] || null };
            }
            if (/failed to fetch|network error|networkerror|api unreachable/i.test(m) ||
                /typeerror/i.test(m)) {
                return { code: 'no_network', description: ERROR_DESCRIPTIONS['no_network'] };
            }
            return { code: null, description: null };
        }

        // ── Blocking error modal (for loadAll failures) ────────────────────────
        function showRefreshError(errorMessage) {
            const { code, description } = categorizeError(errorMessage);
            const descEl = document.getElementById('errorDescriptionBox');
            let html = '';
            if (code !== null) {
                html += `<span class="error-code-badge">${code}</span>`;
            }
            html += description || 'An unknown error occurred.';
            descEl.innerHTML = html;
            document.getElementById('errorRawText').textContent = errorMessage;
            // Auto-expand raw details only when no known description is available
            document.getElementById('errorRawDetails').open = !description;
            document.getElementById('errorModal').style.display = 'flex';
        }

        function retryLoadAll() {
            document.getElementById('errorModal').style.display = 'none';
            loadAll();
        }

        function dismissError() {
            document.getElementById('errorModal').style.display = 'none';
            if (!currentDatastores.length) {
                const cached = loadStateFromCache();
                if (cached && Array.isArray(cached.datastores) && cached.datastores.length) {
                    currentDatastores = cached.datastores;
                    currentPlatformStats = cached.stats || null;
                    renderPlatformStats(currentPlatformStats);
                    renderDatastoreGrid();
                    showCachedBanner(cached.timestamp);
                } else {
                    document.getElementById('content').innerHTML =
                        '<div class="error-msg">No cached data available. Please retry once a connection is established.</div>';
                }
            } else {
                // Live data already visible — just ensure the banner shows the cache timestamp
                const cached = loadStateFromCache();
                if (cached) showCachedBanner(cached.timestamp);
            }
        }

        // ── Non-blocking error strip (for loadLight failures) ─────────────────
        function showRefreshErrorBanner(message) {
            const { code } = categorizeError(message);
            let text = '⚠ Auto-refresh failed';
            if (code === 'no_network') {
                text += ' · No network connection';
            } else if (typeof code === 'number') {
                text += ` · HTTP ${code}`;
            }
            document.getElementById('refreshErrorMsg').textContent = text;
            const banner = document.getElementById('refreshErrorBanner');
            banner.title = message;
            banner.style.display = '';
        }

        function hideRefreshErrorBanner() {
            const banner = document.getElementById('refreshErrorBanner');
            banner.style.display = 'none';
            banner.title = '';
        }

        function retryLoadLight() {
            hideRefreshErrorBanner();
            loadLight();
        }

        function gaugeColor(pct, warnPct, critPct) {
            if (pct >= (critPct ?? 90)) return 'red';
            if (pct >= (warnPct ?? 80)) return 'yellow';
            return 'green';
        }

        function statusBadge(status) {
            const s = (status || 'unknown').toLowerCase();
            const icons = { ok: '✓', error: '✗', running: '⟳', never: '–' };
            return `<span class="badge ${s}">${icons[s] || '?'} ${escHtml(s)}</span>`;
        }

        function enabledBadge(enabled) {
            return enabled
                ? '<span class="badge enabled">✓ enabled</span>'
                : '<span class="badge disabled">— disabled</span>';
        }

        function pruneGrid(job) {
            const cell = (v) => (v === null || v === undefined ? '–' : v);
            return `
                <div class="prune-grid">
                    <div class="prune-item"><div class="num">${cell(job.keep_last)}</div><div class="lbl">Last</div></div>
                    <div class="prune-item"><div class="num">${cell(job.keep_hourly)}</div><div class="lbl">Hourly</div></div>
                    <div class="prune-item"><div class="num">${cell(job.keep_daily)}</div><div class="lbl">Daily</div></div>
                    <div class="prune-item"><div class="num">${cell(job.keep_weekly)}</div><div class="lbl">Weekly</div></div>
                    <div class="prune-item"><div class="num">${cell(job.keep_monthly)}</div><div class="lbl">Monthly</div></div>
                    <div class="prune-item"><div class="num">${cell(job.keep_yearly)}</div><div class="lbl">Yearly</div></div>
                </div>`;
        }

        function renderPruneSection(prune) {
            const jobs = Array.isArray(prune.jobs) ? prune.jobs : [];
            if (jobs.length <= 1) {
                return `
                    <div class="section-title">Retention (Prune: ${escHtml(prune.schedule)})</div>
                    ${pruneGrid(prune)}`;
            }
            const rendered = jobs.map((job) => {
                const nsLabel = job.ns ? escHtml(job.ns) : '(root)';
                const schedule = escHtml(job.schedule || '–');
                return `
                    <div class="prune-job">
                        <div class="prune-job-head">Namespace <strong>${nsLabel}</strong> · Schedule <strong>${schedule}</strong></div>
                        ${pruneGrid(job)}
                    </div>`;
            }).join('');
            return `
                <div class="section-title">Retention (${jobs.length} prune jobs)</div>
                ${rendered}`;
        }

        function alertPriorityLabel(priority) {
            const labels = {
                5: 'urgent',
                4: 'high',
                3: 'default',
                2: 'low',
                1: 'min',
            };
            return labels[priority] || `p${priority}`;
        }

        function scheduleKindLabel(kind) {
            return {
                interval: 'Interval',
                weekly: 'Weekly',
                none: 'None',
            }[kind] || kind || 'None';
        }

        function scheduleToText(schedule) {
            if (!schedule) return '';
            if (schedule.kind === 'interval' && schedule.interval_minutes) {
                return schedule.interval_human || `${schedule.interval_minutes}m`;
            }
            if (schedule.kind === 'daily' && (schedule.slots || []).length) {
                return (schedule.slots || []).map(slot => slot.time).join(', ');
            }
            if (schedule.kind === 'weekly' && (schedule.slots || []).length) {
                return schedule.slots.map(slot => `${slot.weekday_name} ${slot.time}`).join(', ');
            }
            return 'none';
        }

        function scheduleSlotsToInput(schedule) {
            if (!schedule || schedule.kind !== 'weekly') return '';
            return (schedule.slots || []).map(slot => `${slot.weekday_name} ${slot.time}`).join(', ');
        }

        function dailySlotsToInput(schedule) {
            if (!schedule || schedule.kind !== 'daily') return '';
            return (schedule.slots || []).map(slot => slot.time).join(', ');
        }

        function makeGroupDomId(dsId, group) {
            return `${dsId}__${group.namespace || 'root'}__${group.backup_type || 'other'}__${group.backup_id || 'unknown'}`
                .replace(/[^a-zA-Z0-9_-]/g, '_');
        }

        function parseWeeklySlotsInput(text) {
            const weekdayMap = {
                mon: 0,
                tue: 1,
                wed: 2,
                thu: 3,
                fri: 4,
                sat: 5,
                sun: 6,
            };
            if (!text.trim()) return [];
            return text.split(',').map(part => part.trim()).filter(Boolean).map(entry => {
                const match = entry.match(/^(Mon|Tue|Wed|Thu|Fri|Sat|Sun)\s+(\d{1,2}):(\d{2})$/i);
                if (!match) {
                    throw new Error(`Invalid weekly slot: ${entry}`);
                }
                const weekday = weekdayMap[match[1].slice(0, 3).toLowerCase()];
                const hour = Number(match[2]);
                const minute = Number(match[3]);
                if (hour > 23 || minute > 59) {
                    throw new Error(`Invalid time in slot: ${entry}`);
                }
                return {
                    weekday,
                    minute_of_day: (hour * 60) + minute,
                };
            });
        }

        function parseDailySlotsInput(text) {
            if (!text.trim()) return [];
            return text.split(',').map(part => part.trim()).filter(Boolean).map(entry => {
                const match = entry.match(/^(\d{1,2}):(\d{2})$/);
                if (!match) {
                    throw new Error(`Invalid daily slot: ${entry}`);
                }
                const hour = Number(match[1]);
                const minute = Number(match[2]);
                if (hour > 23 || minute > 59) {
                    throw new Error(`Invalid time in slot: ${entry}`);
                }
                return { minute_of_day: (hour * 60) + minute };
            });
        }

        function formatDate(iso) {
            if (!iso) return 'N/A';
            return new Date(iso).toLocaleString('de-DE', {
                day: '2-digit', month: '2-digit', year: 'numeric',
                hour: '2-digit', minute: '2-digit'
            });
        }

        function formatBytes(value) {
            if (value === null || value === undefined) return 'N/A';
            let size = Number(value);
            if (size === 0) return '0 B';
            const units = ['B', 'KiB', 'MiB', 'GiB', 'TiB', 'PiB'];
            let unitIndex = 0;
            while (Math.abs(size) >= 1024 && unitIndex < units.length - 1) {
                size /= 1024;
                unitIndex += 1;
            }
            return `${size.toFixed(1)} ${units[unitIndex]}`;
        }

        // SI/decimal byte formatter, matching the Python-side format_bytes in webui/normalizers.py
        // so chart tick/tooltip units line up with the datastore-card "used/free/total" values.
        function formatBytesSI(value) {
            if (value === null || value === undefined || Number.isNaN(Number(value))) return 'N/A';
            let size = Number(value);
            if (size === 0) return '0 B';
            const units = ['B', 'KB', 'MB', 'GB', 'TB', 'PB'];
            let unitIndex = 0;
            while (Math.abs(size) >= 1000 && unitIndex < units.length - 1) {
                size /= 1000;
                unitIndex += 1;
            }
            return `${size.toFixed(1)} ${units[unitIndex]}`;
        }

        // Pick a single SI/decimal unit for a whole chart axis so all tick labels share one scale.
        function pickBytesScale(maxBytes) {
            const units = ['B', 'KB', 'MB', 'GB', 'TB', 'PB'];
            let scale = 1;
            let unitIndex = 0;
            while (maxBytes / scale >= 1000 && unitIndex < units.length - 1) {
                scale *= 1000;
                unitIndex += 1;
            }
            return { scale, label: units[unitIndex] };
        }

        // Format bytes with a fixed scale/unit (so chart tooltip values match the chart's y-axis unit).
        function formatBytesInUnit(value, scale, unit) {
            if (value === null || value === undefined || Number.isNaN(Number(value))) return 'N/A';
            const v = Number(value) / scale;
            const digits = Math.abs(v) < 10 ? 2 : 1;
            return `${v.toFixed(digits)} ${unit}`;
        }

        function formatUnixDate(timestamp) {
            if (!timestamp && timestamp !== 0) return 'N/A';
            return formatDate(new Date(timestamp * 1000).toISOString());
        }

        async function fetchJsonWithMeta(url) {
            const response = await fetch(url);
            const data = await response.json();
            if (!response.ok) {
                throw new Error(data.error || data.message || `HTTP ${response.status}`);
            }
            return { data, response };
        }

        function fetchJson(url) {
            return fetchJsonWithMeta(url).then(result => result.data);
        }

        function sourceErrorsFromResponse(response) {
            if (!response || !response.headers) return [];
            const raw = response.headers.get('X-Source-Errors');
            if (!raw) return [];
            try {
                const parsed = JSON.parse(raw);
                if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) return [];
                return Object.entries(parsed)
                    .filter(([sourceId]) => sourceId)
                    .map(([sourceId, error]) => ({
                        source_id: sourceId,
                        error: String(error || 'Source unavailable'),
                    }));
            } catch (_) {
                return [];
            }
        }

        function mergeDatastoresAfterPartialRefresh(fresh, previous, sourceErrors) {
            const failedSources = new Set(sourceErrors.map(error => error.source_id));
            if (!failedSources.size || !Array.isArray(previous) || !previous.length) {
                return fresh;
            }
            const freshIds = new Set(fresh.map(ds => ds.id));
            const retained = previous.filter(ds =>
                ds && failedSources.has(ds.source_id) && !freshIds.has(ds.id)
            );
            return [...fresh, ...retained];
        }

        function showSourceErrorBanner(sourceErrors) {
            const ids = sourceErrors.map(error => error.source_id).join(', ');
            const noun = sourceErrors.length === 1 ? 'Source' : 'Sources';
            document.getElementById('refreshErrorMsg').textContent =
                `⚠ ${noun} unavailable: ${ids} · retaining last known data for affected sources`;
            const banner = document.getElementById('refreshErrorBanner');
            banner.title = sourceErrors
                .map(error => `${error.source_id}: ${error.error}`)
                .join('\n');
            banner.style.display = '';
        }

        function getCsrfToken() {
            return document.querySelector('meta[name="csrf-token"]')?.content || '';
        }

        // Use fetchWrite for all state-changing requests — automatically injects
        // the per-session CSRF token so the server-side require_csrf check passes.
        function fetchWrite(url, options = {}) {
            const headers = { 'X-CSRF-Token': getCsrfToken(), ...(options.headers || {}) };
            return fetch(url, { ...options, headers });
        }

        function protocolLabel(key) {
            return {
                rsync: 'Rsync',
                sftp: 'SFTP',
                zfs_recv: 'ZFS Receive',
            }[key] || key;
        }

        function formatGenericValue(key, value) {
            if (value === null || value === undefined || value === '') return '—';
            if (typeof value === 'number' && /(Bytes|size)$/i.test(key)) {
                return `${formatBytes(value)} (${value})`;
            }
            if (typeof value === 'number' && /(time|creation)$/i.test(key)) {
                return `${formatUnixDate(value)} (${value})`;
            }
            if (Array.isArray(value)) {
                return value.length ? value.join(', ') : '—';
            }
            if (typeof value === 'object') {
                return JSON.stringify(value);
            }
            return value;
        }

        function renderMetaCard(label, value) {
            return `<div class="browser-meta-card">
                <div class="browser-meta-label">${label}</div>
                <div class="browser-meta-value">${escHtml(value) || '—'}</div>
            </div>`;
        }

        function renderProtocolEntry(entry, index) {
            const title = entry.name || entry.filename || entry.fullDataset || `Entry ${index + 1}`;
            const rows = Object.entries(entry).map(([key, value]) => `<div class="status-row">
                <span class="status-label">${escHtml(key)}</span>
                <span class="status-value">${escHtml(String(formatGenericValue(key, value)))}</span>
            </div>`).join('');
            return `<div class="browser-entry">
                <div class="browser-entry-title">${escHtml(title)}</div>
                ${rows}
            </div>`;
        }

        function renderProtocolSection(key, entries) {
            if (!entries) return '';
            const list = Array.isArray(entries) ? entries : [entries];
            if (!list.length) return '';
            return `<div class="browser-section">
                <div class="section-title">${escHtml(protocolLabel(key))}</div>
                ${list.map((entry, index) => renderProtocolEntry(entry, index)).join('')}
            </div>`;
        }

        function renderVerificationPill(state) {
            if (state === 'ok') {
                return '<span class="browser-pill browser-pill--verified">✓ verified</span>';
            }
            if (state === 'failed') {
                return '<span class="browser-pill browser-pill--verify-failed">✗ verify failed</span>';
            }
            // API does not return per-snapshot verification data; show nothing rather than
            // a misleading "unverified" label.
            return '';
        }

        function renderSnapshot(snapshot) {
            return `<details class="browser-snapshot">
                <summary>
                    <div class="browser-snapshot-line">
                        <span class="browser-snapshot-title">${formatUnixDate(snapshot.backup_time)}</span>
                        <div class="browser-pills">
                            <span class="browser-pill">${snapshot.size_human}</span>
                            <span class="browser-pill">${snapshot.file_count} files</span>
                            ${snapshot.protected ? '<span class="browser-pill">protected</span>' : ''}
                            ${renderVerificationPill(snapshot.verification_state)}
                        </div>
                    </div>
                </summary>
                <div class="browser-snapshot-body">
                    ${snapshot.comment ? `<div class="browser-note">${escHtml(snapshot.comment)}</div>` : ''}
                    <table class="browser-file-table">
                        <thead>
                            <tr>
                                <th>File</th>
                                <th>Size</th>
                            </tr>
                        </thead>
                        <tbody>
                            ${snapshot.files.map(file => `<tr>
                                <td>${escHtml(file.filename)}</td>
                                <td>${file.size_human}</td>
                            </tr>`).join('')}
                        </tbody>
                    </table>
                </div>
            </details>`;
        }

        function renderGroup(group) {
            const lastBackup = group.last_backup_iso ? formatDate(group.last_backup_iso) : 'N/A';
            const title = group.display_name || `${group.backup_type}/${group.backup_id}`;
            const subtitle = group.display_name ? `${group.backup_type}/${group.backup_id}` : '';
            return `<details class="browser-group">
                <summary>
                    <div class="browser-group-line">
                        <span class="browser-group-heading">
                            <span class="browser-group-title">${escHtml(title)}</span>
                            ${subtitle ? `<span class="browser-group-subtitle">${escHtml(subtitle)}</span>` : ''}
                        </span>
                        <div class="browser-pills">
                            <span class="browser-pill" title="Showing up to the configured 'Snapshot retention' count per group. Raise it under Options → Schedule Learning to see more.">${group.snapshot_count} snapshots</span>
                            <span class="browser-pill">last backup ${lastBackup}</span>
                        </div>
                    </div>
                </summary>
                <div class="browser-group-body">
                    <div class="browser-meta-grid">
                        ${group.display_name ? renderMetaCard('Label', group.display_name) : ''}
                        ${renderMetaCard('Type', group.backup_type || '—')}
                        ${renderMetaCard('Backup ID', group.backup_id || '—')}
                        ${renderMetaCard('Last Backup', lastBackup)}
                        ${renderMetaCard('Snapshot Count', String(group.snapshot_count))}
                    </div>
                    ${group.comment ? `<div class="browser-note">${escHtml(group.comment)}</div>` : ''}
                    ${group.snapshots.length
                        ? group.snapshots.map(renderSnapshot).join('')
                        : '<div class="browser-empty">No snapshots in this group.</div>'}
                </div>
            </details>`;
        }

        function renderNamespace(namespace) {
            const shouldOpen = namespace.ns === '';
            const counts = `<div class="browser-pills">
                <span class="browser-pill">${namespace.group_count} groups</span>
                <span class="browser-pill">${namespace.snapshot_count} snapshots</span>
            </div>`;
            return `<details class="browser-namespace" ${shouldOpen ? 'open' : ''}>
                <summary>
                    <div class="browser-summary-line">
                        <span class="browser-namespace-name">${escHtml(namespace.label)}</span>
                        ${counts}
                    </div>
                </summary>
                <div class="browser-namespace-body">
                    ${namespace.comment ? `<div class="browser-note">${escHtml(namespace.comment)}</div>` : ''}
                    ${namespace.error
                        ? `<div class="browser-error">${escHtml(namespace.error)}</div>`
                        : namespace.groups.length
                            ? namespace.groups.map(renderGroup).join('')
                            : '<div class="browser-empty">No backups in this namespace.</div>'}
                </div>
            </details>`;
        }

        function renderBackupBrowser(browser) {
            const summary = browser.summary || {};
            const protocolSections = Object.entries(browser.protocols || {})
                .map(([key, entries]) => renderProtocolSection(key, entries))
                .filter(Boolean)
                .join('');

            return `<div class="browser-shell">
                <div class="browser-summary">
                    <div class="browser-stat">
                        <div class="browser-stat-label">Namespaces</div>
                        <div class="browser-stat-value">${summary.namespace_count || 0}</div>
                    </div>
                    <div class="browser-stat">
                        <div class="browser-stat-label">Groups</div>
                        <div class="browser-stat-value">${summary.group_count || 0}</div>
                    </div>
                    <div class="browser-stat">
                        <div class="browser-stat-label">Snapshots</div>
                        <div class="browser-stat-value">${summary.snapshot_count || 0}</div>
                    </div>
                </div>
                <div class="browser-sections">
                    <div class="browser-section">
                        <div class="section-title">PBS Backup Browser</div>
                        ${browser.namespaces.map(renderNamespace).join('')}
                    </div>
                    ${protocolSections}
                </div>
            </div>`;
        }

        function renderBackupBrowserPanel(dsId) {
            if (!openBackupBrowsers.has(dsId)) {
                return '';
            }

            if (loadingBackupBrowsers.has(dsId)) {
                return `<div class="backup-browser-panel"><div class="browser-shell"><div class="browser-loading">Loading backup browser...</div></div></div>`;
            }

            const payload = backupBrowserCache.get(dsId);
            if (!payload) {
                return `<div class="backup-browser-panel"><div class="browser-shell"><div class="browser-loading">Preparing backup browser...</div></div></div>`;
            }

            if (payload.error) {
                return `<div class="backup-browser-panel"><div class="browser-shell"><div class="browser-error">${escHtml(payload.error)}</div></div></div>`;
            }

            return `<div class="backup-browser-panel">${renderBackupBrowser(payload)}</div>`;
        }

        function togglePlatformOverview() {
            const wrap = document.getElementById('platformOverview');
            const toggle = document.getElementById('platformOverviewToggle');
            const open = wrap.dataset.open !== 'true';
            wrap.dataset.open = open ? 'true' : 'false';
            if (toggle) toggle.setAttribute('aria-expanded', open ? 'true' : 'false');
            try { localStorage.setItem(PLATFORM_OVERVIEW_KEY, open ? '1' : '0'); } catch (_) { /* ignore */ }
        }

        function initPlatformOverview() {
            const wrap = document.getElementById('platformOverview');
            if (!wrap) return;
            let open = false;
            try { open = localStorage.getItem(PLATFORM_OVERVIEW_KEY) === '1'; } catch (_) { /* ignore */ }
            wrap.dataset.open = open ? 'true' : 'false';
            const toggle = document.getElementById('platformOverviewToggle');
            if (toggle) toggle.setAttribute('aria-expanded', open ? 'true' : 'false');
        }

        function renderPlatformStats(data) {
            const el = document.getElementById('platformStats');
            if (!data) { el.innerHTML = ''; return; }

            let html = '';
            if (data.storage) {
                html += `<div class="stat-card">
                    <div class="label">Platform Storage</div>
                    <div class="value">${(data.storage.totalStorage / 1000).toFixed(0)} TB</div>
                    <div class="sub">${data.storage.hosts} hosts online</div>
                </div>`;
            }
            if (data.backups_30d) {
                html += `<div class="stat-card">
                    <div class="label">Backups (30d)</div>
                    <div class="value">${data.backups_30d.count.toLocaleString('de-DE')}</div>
                    <div class="sub">platform-wide</div>
                </div>`;
            }
            if (data.traffic_30d) {
                html += `<div class="stat-card">
                    <div class="label">Traffic (30d)</div>
                    <div class="value">${(data.traffic_30d.total / 1000).toFixed(1)} TB</div>
                    <div class="sub">total transfer</div>
                </div>`;
            }
            el.innerHTML = html;
        }

        function renderRescaleLog(log) {
            if (!log || log.length === 0) return '<div style="color:var(--text-dim);font-size:0.85rem">No resize events</div>';
            return '<div class="rescale-timeline">' + log.map(e => {
                const dir = e.to_gb > e.from_gb ? 'up' : 'down';
                const arrow = dir === 'up' ? '↑' : '↓';
                return `<div class="rescale-entry">
                    <span class="rescale-arrow ${dir}">${arrow}</span>
                    <strong>${e.from_gb}</strong> → <strong>${e.to_gb} GB</strong>
                    <span class="rescale-reason">${escHtml(e.reason || 'unknown')}</span>
                    <span class="rescale-date">${formatDate(e.timestamp)}</span>
                </div>`;
            }).join('') + '</div>';
        }

        function renderAlertItem(alert) {
            const ack = alert.acknowledgement;
            const alertKey = alert.key || '';
            const alertTitle = alert.title || '';
            let badge = '';
            if (ack) {
                if (ack.until_resolved) {
                    badge = '<span class="alert-ack-badge" title="Acknowledged until the alarm resolves itself.">Acknowledged (until resolved)</span>';
                } else if (ack.expires_at) {
                    const whenText = formatExpiry(ack.expires_at);
                    const absolute = formatDate(ack.expires_at);
                    const label = whenText && whenText.remaining ? `Acknowledged (${whenText.remaining})` : `Acknowledged until ${absolute}`;
                    badge = `<span class="alert-ack-badge" title="${escHtml(absolute)}">${escHtml(label)}</span>`;
                }
            }
            const ackBtn = alertKey
                ? (ack
                    ? `<button type="button" class="btn btn-secondary alert-action-btn" onclick='unacknowledgeAlarm(${jsonAttr(alertKey)})'>Unacknowledge</button>`
                    : `<button type="button" class="btn btn-secondary alert-action-btn" onclick='acknowledgeAlarm(${jsonAttr(alertKey)}, ${jsonAttr(alertTitle)})'>Acknowledge</button>`)
                : '';
            const displayPriority = alert.effective_priority ?? alert.priority;
            return `<div class="alert-item priority-${displayPriority}${ack ? ' is-acknowledged' : ''}">
                <div class="alert-head">
                    <span class="alert-title">${escHtml(alert.title)}${badge ? ' ' + badge : ''}</span>
                    <span class="alert-head-right">
                        <span class="alert-priority">${alertPriorityLabel(alert.priority)}</span>
                        ${ackBtn}
                    </span>
                </div>
                <div class="alert-message">${escHtml(alert.message)}</div>
            </div>`;
        }

        async function acknowledgeAlarm(alertKey, alertTitle) {
            if (!alertKey) return;
            const headingName = alertTitle || 'this alarm';
            const choice = await pickDuration({
                title: `Acknowledge &ldquo;${escHtml(headingName)}&rdquo;`,
                hint: 'Suppress notifications for this alarm. It stays visible in the dashboard.',
                confirmLabel: 'Acknowledge',
                allowForever: false,
                allowUntilResolved: true,
            });
            if (!choice) return;
            if (choice.expiresAt === null && !choice.untilResolved) {
                // "forever" is not offered here; ignore for safety.
                return;
            }
            const response = await fetchWrite('/api/alerting/acknowledge-alarm', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({
                    alert_key: alertKey,
                    expires_at: choice.untilResolved ? null : choice.expiresAt,
                    until_resolved: !!choice.untilResolved,
                    title: alertTitle || null,
                }),
            });
            const data = await response.json();
            if (!response.ok) {
                window.alert(data.error || 'Failed to acknowledge alarm');
                return;
            }
            await loadAll();
        }

        async function unacknowledgeAlarm(alertKey) {
            if (!alertKey) return;
            const response = await fetchWrite('/api/alerting/unacknowledge-alarm', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ alert_key: alertKey }),
            });
            const data = await response.json();
            if (!response.ok) {
                window.alert(data.error || 'Failed to unacknowledge alarm');
                return;
            }
            await loadAll();
        }

        function renderLearnedGroup(group) {
            const slots = (group.slots || []).map(slot =>
                `<span class="browser-pill">${escHtml(slot.weekday_name)} ${escHtml(slot.time)} · ${slot.sample_count}x</span>`
            ).join('');
            return `<div class="learned-group">
                <div class="learned-group-title">${escHtml(group.label)}</div>
                <div class="learned-group-subtitle">namespace ${escHtml(group.namespace)}</div>
                <div class="browser-pills">${slots}</div>
            </div>`;
        }

        function renderGroupRuleEditor(dsId, group, syncGroup) {
            const domId = makeGroupDomId(dsId, group);
            const configured = group.group_rule || {};
            const effective = group.effective_schedule || {};
            const learned = group.learned_schedule || {};
            const effectiveText = scheduleToText(effective);
            const learnedText = scheduleToText(learned);
            const configuredText = scheduleToText(group.configured_schedule || {});
            const scheduleKind = configured.schedule_kind && configured.schedule_kind !== 'none'
                ? configured.schedule_kind
                : (effective.kind && effective.kind !== 'none' ? effective.kind : 'daily');
            const dailyValue = configured.daily_slots && configured.daily_slots.length
                ? configured.daily_slots.map(slot => slot.time).join(', ')
                : dailySlotsToInput(effective);
            const weeklyValue = configured.weekly_slots && configured.weekly_slots.length
                ? configured.weekly_slots.map(slot => `${slot.weekday_name} ${slot.time}`).join(', ')
                : scheduleSlotsToInput(effective);
            const intervalValue = configured.interval_minutes || effective.interval_minutes || '';
            const intervalAnchorValue = configured.interval_anchor_minute != null
                ? `${String(Math.floor(configured.interval_anchor_minute / 60)).padStart(2, '0')}:${String(configured.interval_anchor_minute % 60).padStart(2, '0')}`
                : (effective.interval_anchor_minute != null
                    ? `${String(Math.floor(effective.interval_anchor_minute / 60)).padStart(2, '0')}:${String(effective.interval_anchor_minute % 60).padStart(2, '0')}`
                    : '');
            const timezoneValue = configured.timezone || effective.timezone || 'local';
            const isExpanded = group.group_alert_count > 0;
            const syncStatus = syncGroup ? (syncGroup.status || '') : '';
            const syncStatusCls = SYNC_GROUP_STATUS_CLASS[syncStatus] || 'missing';
            const syncStatusLabel = SYNC_GROUP_STATUS_LABELS[syncStatus] || syncStatus;
            const compactSummaryItems = [
                { label: 'Effective', value: effectiveText },
                { label: 'Configured', value: configuredText },
                { label: 'Learned', value: learnedText },
                { label: 'Last Backup', value: formatDate(group.last_backup_at) },
            ];
            if (syncGroup) {
                compactSummaryItems.push({
                    label: 'Sync status',
                    html: `<span class="sync-status-pill ${syncStatusCls}">${escHtml(syncStatusLabel)}</span>`,
                });
                compactSummaryItems.push({
                    label: 'Source last',
                    value: syncGroup.source_last_backup_at ? formatDate(syncGroup.source_last_backup_at) : '—',
                });
                compactSummaryItems.push({
                    label: 'Target last',
                    value: syncGroup.target_last_backup_at ? formatDate(syncGroup.target_last_backup_at) : '—',
                });
                compactSummaryItems.push({
                    label: 'Next push',
                    value: syncGroup.next_push_at ? formatDate(syncGroup.next_push_at) : '—',
                });
            } else {
                compactSummaryItems.push({
                    label: 'Next Backup',
                    value: group.next_expected_at ? formatDate(group.next_expected_at) : '—',
                });
            }
            const compactSummary = compactSummaryItems.map(item => {
                const inner = item.html != null ? item.html : escHtml(item.value);
                return `<div class="learned-group-compact-item"><div class="learned-group-compact-label">${item.label}</div><div class="learned-group-compact-value">${inner}</div></div>`;
            }).join('');

            return `<details class="learned-group" ${isExpanded ? 'open' : ''}>
                <summary>
                    <div class="browser-summary-line">
                        <span class="learned-group-title"><span class="toggle-arrow">&#9658;</span>${escHtml(group.label)}</span>
                        <div class="browser-pills">
                            <span class="browser-pill">namespace ${escHtml(group.namespace)}</span>
                            ${group.group_alert_count ? `<span class="browser-pill">${group.group_alert_count} alerts</span>` : ''}
                            ${group.locked ? '<span class="browser-pill">locked</span>' : '<span class="browser-pill">auto</span>'}
                        </div>
                    </div>
                    <div class="learned-group-compact-grid">${compactSummary}</div>
                </summary>
                <div class="browser-group-body">
                    <div class="soft-note" style="margin-bottom:0.8rem;">When locked, the saved schedule stays authoritative. Learned timing is still shown for comparison, but it is no longer applied automatically.</div>
                    <div class="status-row">
                        <span class="status-label">Lock Configuration</span>
                        <label><input type="checkbox" id="lock-${domId}" ${group.locked ? 'checked' : ''}> lock</label>
                    </div>
                    <div class="status-row">
                        <span class="status-label">Schedule Type</span>
                        <select id="kind-${domId}" class="header-select">
                            <option value="daily" ${scheduleKind === 'daily' ? 'selected' : ''}>daily</option>
                            <option value="weekly" ${scheduleKind === 'weekly' ? 'selected' : ''}>weekly</option>
                            <option value="interval" ${scheduleKind === 'interval' ? 'selected' : ''}>interval</option>
                            <option value="none" ${scheduleKind === 'none' ? 'selected' : ''}>none</option>
                        </select>
                    </div>
                    <div class="status-row">
                        <span class="status-label">Daily Slots</span>
                        <input id="daily-${domId}" class="header-select" style="min-width:220px;" value="${dailyValue}" placeholder="02:00, 14:00">
                    </div>
                    <div class="status-row">
                        <span class="status-label">Weekly Slots</span>
                        <input id="weekly-${domId}" class="header-select" style="min-width:320px;" value="${weeklyValue}" placeholder="Mon 02:00, Tue 02:30">
                    </div>
                    <div class="status-row">
                        <span class="status-label">Interval Minutes</span>
                        <input id="interval-${domId}" class="header-select" style="width:120px;" type="number" min="1" step="1" value="${intervalValue}">
                    </div>
                    <div class="status-row">
                        <span class="status-label">Interval Start (HH:MM)</span>
                        <input id="interval-start-${domId}" class="header-select" style="width:120px;" value="${intervalAnchorValue}" placeholder="06:00" title="Optional start/anchor time for the interval (e.g. 06:00 → backups at 06:00, 08:00, …)">
                    </div>
                    <div class="status-row">
                        <span class="status-label">Timezone</span>
                        <input id="timezone-${domId}" class="header-select" style="min-width:180px;" value="${timezoneValue}">
                    </div>
                    <div style="display:flex;gap:0.6rem;justify-content:flex-end;margin-top:0.9rem;flex-wrap:wrap;">
                        <button class="btn btn-secondary" onclick='applyLearnedToForm("${domId}", ${jsonAttr(learned)})'>Use Learned</button>
                        <button class="btn btn-secondary" onclick='ignoreGroup(${jsonAttr({
                            datastore_id: group.datastore_id,
                            namespace: group.namespace === 'root' ? '' : group.namespace,
                            backup_type: group.backup_type,
                            backup_id: group.backup_id,
                            display_name: group.label,
                        })})'>Ignore</button>
                        <button class="btn" onclick='saveGroupRule(${jsonAttr({
                            datastore_id: group.datastore_id,
                            namespace: group.namespace === 'root' ? '' : group.namespace,
                            backup_type: group.backup_type,
                            backup_id: group.backup_id,
                            display_name: group.label,
                            domId,
                        })})'>Save</button>
                    </div>
                </div>
            </details>`;
        }

        function applyLearnedToForm(domId, learned) {
            if (!learned || !learned.kind || learned.kind === 'none') {
                return;
            }
            document.getElementById(`kind-${domId}`).value = learned.kind;
            document.getElementById(`timezone-${domId}`).value = learned.timezone || 'local';
            if (learned.kind === 'interval') {
                document.getElementById(`interval-${domId}`).value = learned.interval_minutes || '';
                document.getElementById(`interval-start-${domId}`).value = '';
                document.getElementById(`daily-${domId}`).value = '';
                document.getElementById(`weekly-${domId}`).value = '';
            } else if (learned.kind === 'daily') {
                document.getElementById(`daily-${domId}`).value = dailySlotsToInput(learned);
                document.getElementById(`interval-${domId}`).value = '';
                document.getElementById(`weekly-${domId}`).value = '';
            } else {
                document.getElementById(`daily-${domId}`).value = '';
                document.getElementById(`weekly-${domId}`).value = scheduleSlotsToInput(learned);
                document.getElementById(`interval-${domId}`).value = '';
            }
        }

        async function saveGroupRule(meta) {
            const kind = document.getElementById(`kind-${meta.domId}`).value;
            const locked = document.getElementById(`lock-${meta.domId}`).checked;
            const timezoneValue = document.getElementById(`timezone-${meta.domId}`).value || 'local';
            const dailyText = document.getElementById(`daily-${meta.domId}`).value;
            const weeklyText = document.getElementById(`weekly-${meta.domId}`).value;
            const intervalValue = document.getElementById(`interval-${meta.domId}`).value;
            const intervalStartText = document.getElementById(`interval-start-${meta.domId}`).value.trim();

            // Parse interval anchor time (HH:MM → minute_of_day)
            let intervalAnchorMinute = null;
            if (kind === 'interval' && intervalStartText) {
                const anchorMatch = intervalStartText.match(/^(\d{1,2}):(\d{2})$/);
                if (!anchorMatch) {
                    window.alert(`Invalid Interval Start time: "${intervalStartText}". Expected HH:MM (e.g. 06:00).`);
                    return;
                }
                const anchorH = Number(anchorMatch[1]);
                const anchorM = Number(anchorMatch[2]);
                if (anchorH > 23 || anchorM > 59) {
                    window.alert(`Invalid Interval Start time: "${intervalStartText}".`);
                    return;
                }
                intervalAnchorMinute = anchorH * 60 + anchorM;
            }

            let dailySlots = [];
            try {
                dailySlots = parseDailySlotsInput(dailyText);
            } catch (error) {
                window.alert(error.message);
                return;
            }

            let weeklySlots = [];
            try {
                weeklySlots = parseWeeklySlotsInput(weeklyText);
            } catch (error) {
                window.alert(error.message);
                return;
            }

            const payload = {
                datastore_id: meta.datastore_id,
                namespace: meta.namespace,
                backup_type: meta.backup_type,
                backup_id: meta.backup_id,
                display_name: meta.display_name,
                locked,
                schedule_kind: kind,
                timezone: timezoneValue,
                daily_slots: dailySlots,
                weekly_slots: weeklySlots,
                interval_minutes: intervalValue ? Number(intervalValue) : null,
                interval_anchor_minute: intervalAnchorMinute,
            };

            const response = await fetchWrite('/api/alerting/group-rule', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify(payload),
            });
            const data = await response.json();
            if (!response.ok) {
                window.alert(data.error || 'Failed to save group rule');
                return;
            }
            await loadAll();
        }

        // Open a small modal asking the user to pick a duration.
        // Resolves on confirm with:
        //   { expiresAt: ISO|null, untilResolved: bool }
        // where expiresAt === null + untilResolved === false → "forever" mode,
        // untilResolved === true → ack until the alarm resolves itself.
        // Resolves with null on cancel.
        //
        // Options:
        //   title             — modal heading (string, pre-escaped if HTML needed)
        //   hint              — one-line explanation shown under the title
        //   confirmLabel      — primary button label (default: 'Confirm')
        //   allowForever      — show "permanent / no expiry" option (default: true)
        //   allowUntilResolved — show "until the alarm resolves" option (default: false)
        function pickDuration(options) {
            const {
                title = 'Pick a duration',
                hint = 'Pick a duration.',
                confirmLabel = 'Confirm',
                allowForever = true,
                allowUntilResolved = false,
            } = options || {};
            return new Promise(resolve => {
                const backdrop = document.createElement('div');
                backdrop.className = 'ignore-duration-modal__backdrop';
                const modal = document.createElement('div');
                modal.className = 'ignore-duration-modal';

                const presets = [
                    { label: '1h', hours: 1 },
                    { label: '6h', hours: 6 },
                    { label: '24h', hours: 24 },
                    { label: '3d', hours: 72 },
                    { label: '7d', hours: 168 },
                    { label: '30d', hours: 720 },
                ];

                let selectedHours = 24;   // default preset
                let selectionMode = 'preset'; // 'preset' | 'custom' | 'forever' | 'until_resolved'

                const untilResolvedRow = allowUntilResolved ? `
                    <div class="ignore-duration-modal__forever">
                        <label><input type="radio" name="ignore-duration-mode" value="until_resolved"> Until the alarm resolves itself</label>
                    </div>` : '';
                const foreverRow = allowForever ? `
                    <div class="ignore-duration-modal__forever">
                        <label><input type="radio" name="ignore-duration-mode" value="forever"> No expiry (permanent)</label>
                    </div>` : '';

                modal.innerHTML = `
                    <div class="ignore-duration-modal__title">${title}</div>
                    <div class="ignore-duration-modal__hint">${hint}</div>
                    <div class="ignore-duration-modal__presets">
                        ${presets.map(p => `<button type="button" class="btn btn-secondary ignore-duration-modal__preset" data-hours="${p.hours}">${p.label}</button>`).join('')}
                    </div>
                    <div class="ignore-duration-modal__custom">
                        <label class="ignore-duration-modal__custom-label">
                            <input type="radio" name="ignore-duration-mode" value="custom"> Custom:
                        </label>
                        <input type="number" min="1" step="1" value="2" class="ignore-duration-modal__custom-value">
                        <select class="ignore-duration-modal__custom-unit">
                            <option value="hours">hours</option>
                            <option value="days" selected>days</option>
                        </select>
                    </div>
                    ${untilResolvedRow}
                    ${foreverRow}
                    <div class="ignore-duration-modal__actions">
                        <button type="button" class="btn btn-secondary ignore-duration-modal__cancel">Cancel</button>
                        <button type="button" class="btn btn-primary ignore-duration-modal__confirm">${escHtml(confirmLabel)}</button>
                    </div>
                `;

                backdrop.appendChild(modal);
                document.body.appendChild(backdrop);

                const presetBtns = modal.querySelectorAll('.ignore-duration-modal__preset');
                const customValue = modal.querySelector('.ignore-duration-modal__custom-value');
                const customUnit = modal.querySelector('.ignore-duration-modal__custom-unit');
                const modeRadios = modal.querySelectorAll('input[name="ignore-duration-mode"]');
                const confirmBtn = modal.querySelector('.ignore-duration-modal__confirm');
                const cancelBtn = modal.querySelector('.ignore-duration-modal__cancel');

                function markPresetActive() {
                    presetBtns.forEach(btn => {
                        const h = parseInt(btn.dataset.hours, 10);
                        btn.classList.toggle('is-selected', selectionMode === 'preset' && h === selectedHours);
                    });
                }
                markPresetActive();

                presetBtns.forEach(btn => {
                    btn.addEventListener('click', () => {
                        selectedHours = parseInt(btn.dataset.hours, 10);
                        selectionMode = 'preset';
                        modeRadios.forEach(r => { r.checked = false; });
                        markPresetActive();
                    });
                });

                function activateCustom() {
                    selectionMode = 'custom';
                    const radio = modal.querySelector('input[name="ignore-duration-mode"][value="custom"]');
                    if (radio) radio.checked = true;
                    markPresetActive();
                }
                customValue.addEventListener('focus', activateCustom);
                customValue.addEventListener('input', activateCustom);
                customUnit.addEventListener('change', activateCustom);

                modeRadios.forEach(radio => {
                    radio.addEventListener('change', () => {
                        if (radio.checked) {
                            selectionMode = radio.value;
                            markPresetActive();
                        }
                    });
                });

                function cleanup() {
                    document.removeEventListener('keydown', onKey);
                    backdrop.remove();
                }
                function finishCancel() {
                    cleanup();
                    resolve(null);
                }
                function finishConfirm() {
                    let hours;
                    if (selectionMode === 'forever') {
                        cleanup();
                        resolve({ expiresAt: null, untilResolved: false });
                        return;
                    }
                    if (selectionMode === 'until_resolved') {
                        cleanup();
                        resolve({ expiresAt: null, untilResolved: true });
                        return;
                    }
                    if (selectionMode === 'custom') {
                        const n = parseInt(customValue.value, 10);
                        if (!Number.isFinite(n) || n < 1) {
                            customValue.focus();
                            return;
                        }
                        hours = customUnit.value === 'days' ? n * 24 : n;
                    } else {
                        hours = selectedHours;
                    }
                    const iso = new Date(Date.now() + hours * 3600 * 1000).toISOString();
                    cleanup();
                    resolve({ expiresAt: iso, untilResolved: false });
                }

                function onKey(e) {
                    if (e.key === 'Escape') { e.preventDefault(); finishCancel(); }
                    else if (e.key === 'Enter') {
                        if (document.activeElement === customValue) {
                            // let number input swallow Enter — treat as confirm anyway
                        }
                        e.preventDefault();
                        finishConfirm();
                    }
                }
                document.addEventListener('keydown', onKey);
                backdrop.addEventListener('click', e => {
                    if (e.target === backdrop) finishCancel();
                });
                cancelBtn.addEventListener('click', finishCancel);
                confirmBtn.addEventListener('click', finishConfirm);
            });
        }

        async function ignoreGroup(meta) {
            const choice = await pickDuration({
                title: `Ignore &ldquo;${escHtml(meta.display_name || 'this group')}&rdquo;`,
                hint: 'Pick a duration. Alerting will resume automatically after it expires.',
                confirmLabel: 'Ignore',
                allowForever: true,
                allowUntilResolved: false,
            });
            if (!choice) return;

            const response = await fetchWrite('/api/alerting/ignore-group', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({
                    datastore_id: meta.datastore_id,
                    namespace: meta.namespace,
                    backup_type: meta.backup_type,
                    backup_id: meta.backup_id,
                    display_name: meta.display_name,
                    expires_at: choice.expiresAt,
                }),
            });
            const data = await response.json();
            if (!response.ok) {
                window.alert(data.error || 'Failed to ignore group');
                return;
            }
            await loadAll();
        }

        async function unignoreGroup(meta) {
            const label = meta.backup_id ? `${meta.backup_type}/${meta.backup_id}` : meta.backup_type;
            const confirmed = window.confirm(`Re-enable alerting for backup group "${label}"?`);
            if (!confirmed) return;
            const response = await fetchWrite('/api/alerting/unignore-group', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({
                    datastore_id: meta.datastore_id,
                    namespace: meta.namespace,
                    backup_type: meta.backup_type,
                    backup_id: meta.backup_id,
                }),
            });
            const data = await response.json();
            if (!response.ok) {
                window.alert(data.error || 'Failed to unignore group');
                return;
            }
            await loadAll();
        }

        function formatExpiry(iso) {
            if (!iso) return null;
            const target = new Date(iso);
            if (Number.isNaN(target.getTime())) return null;
            const diffMs = target.getTime() - Date.now();
            if (diffMs <= 0) return { remaining: 'expired', absolute: target.toLocaleString() };
            const totalMinutes = Math.floor(diffMs / 60000);
            let remaining;
            if (totalMinutes < 60) {
                remaining = `expires in ${totalMinutes}m`;
            } else if (totalMinutes < 60 * 24) {
                const h = Math.floor(totalMinutes / 60);
                const m = totalMinutes % 60;
                remaining = `expires in ${h}h ${m}m`;
            } else {
                const d = Math.floor(totalMinutes / (60 * 24));
                const h = Math.floor((totalMinutes % (60 * 24)) / 60);
                remaining = `expires in ${d}d ${h}h`;
            }
            return { remaining, absolute: target.toLocaleString() };
        }

        function renderIgnoredGroups(dsId, ignoredGroups) {
            if (!ignoredGroups || !ignoredGroups.length) return '';
            const items = ignoredGroups.map(ig => {
                const techId = `${ig.backup_type || '?'}/${ig.backup_id || '?'}`;
                const niceName = ig.display_name || techId;
                const ns = ig.namespace || 'root';
                const subtitle = ig.display_name ? techId : null;
                const expiry = formatExpiry(ig.expires_at);
                const expiryLine = expiry
                    ? `<div class="learned-group-subtitle">${escHtml(expiry.remaining)} <span style="opacity:0.7;">(${escHtml(expiry.absolute)})</span></div>`
                    : '';
                return `<div class="learned-group" style="display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:0.5rem;">
                    <div>
                        <div class="learned-group-title">${escHtml(niceName)}</div>
                        ${subtitle ? `<div class="learned-group-subtitle">${escHtml(subtitle)}</div>` : ''}
                        <div class="learned-group-subtitle">namespace ${escHtml(ns)}</div>
                        ${expiryLine}
                    </div>
                    <button class="btn btn-secondary" onclick='unignoreGroup(${jsonAttr({
                        datastore_id: ig.datastore_id,
                        namespace: ig.namespace || '',
                        backup_type: ig.backup_type,
                        backup_id: ig.backup_id,
                    })})'>Unignore</button>
                </div>`;
            }).join('');
            return `<details style="margin-top:0.6rem;">
                <summary style="cursor:pointer;font-size:0.8rem;color:var(--text-dim);padding:0.4rem 0;list-style:none;display:flex;align-items:center;gap:0.4rem;">
                    <span>&#9658;</span> Ignored Groups (${ignoredGroups.length})
                </summary>
                <div class="learned-group-list" style="margin-top:0.6rem;">${items}</div>
            </details>`;
        }

        function renderAlertingSection(dsId, alerting, syncInfo) {
            const alerts = alerting.alerts || [];
            const schedule = alerting.schedule_learning || {};
            const groups = schedule.groups || [];
            const syncByKey = (syncInfo && syncInfo.groups_by_key) || {};
            const groupsHtml = groups.length
                ? groups.map(group => renderGroupRuleEditor(dsId, group, syncByKey[group.rule_key] || null)).join('')
                : '';
            const existingKeys = new Set(groups.map(g => g.rule_key));
            const ghostRowsHtml = Object.entries(syncByKey)
                .filter(([key, g]) => !existingKeys.has(key) && g.status && g.status !== 'synced')
                .map(([_key, g]) => renderSyncGhostRow(g)).join('');
            return `<div class="section">
                <div class="section-title">Visual Alerting</div>
                <div class="alert-summary-grid">
                    <div class="alert-summary-card">
                        <div class="alert-summary-label">Active Alerts</div>
                        <div class="alert-summary-value">${alerting.alert_count || 0}</div>
                    </div>
                    <div class="alert-summary-card">
                        <div class="alert-summary-label">Learned Groups</div>
                        <div class="alert-summary-value">${schedule.learned_group_count || 0}</div>
                    </div>
                    <div class="alert-summary-card">
                        <div class="alert-summary-label">Active Slots</div>
                        <div class="alert-summary-value">${schedule.active_slot_count || 0}</div>
                    </div>
                    <div class="alert-summary-card">
                        <div class="alert-summary-label">Alerting State</div>
                        <div class="alert-summary-value">${escHtml(alerting.state_source || 'ephemeral')}</div>
                    </div>
                    <div class="alert-summary-card">
                        <div class="alert-summary-label">Rule Config</div>
                        <div class="alert-summary-value">${escHtml(alerting.rules_source || 'ephemeral')}</div>
                    </div>
                </div>
                <div class="soft-note" style="margin-bottom:0.9rem;">Backup evaluation: ${escHtml(alerting.backup_status || 'inventory unavailable')}</div>
                ${alerting.inventory_error ? `<div class="browser-error" style="margin-bottom:0.9rem;">Backup inventory unavailable: ${escHtml(alerting.inventory_error)}</div>` : ''}
                ${alerts.length
                    ? `<div class="alert-list">${alerts.map(renderAlertItem).join('')}</div>`
                    : '<div class="soft-note" style="margin-bottom:0.9rem;">No active alerts for this datastore.</div>'}
                ${(groupsHtml || ghostRowsHtml)
                    ? `<div class="learned-group-list">${groupsHtml}${ghostRowsHtml}</div>`
                    : '<div class="soft-note">No backup groups available for schedule configuration yet.</div>'}
                ${renderIgnoredGroups(dsId, alerting.ignored_groups)}
            </div>`;
        }

        function renderSyncGhostRow(g) {
            const statusCls = SYNC_GROUP_STATUS_CLASS[g.status] || 'missing';
            const statusLabel = SYNC_GROUP_STATUS_LABELS[g.status] || (g.status || '—');
            const label = g.display_name || `${g.backup_type || '?'}/${g.backup_id || '?'}`;
            const srcTs = g.source_last_backup_at ? formatDate(g.source_last_backup_at) : '—';
            const tgtTs = g.target_last_backup_at ? formatDate(g.target_last_backup_at) : '—';
            return `<div class="learned-group" style="opacity:0.92;">
                <div class="browser-summary-line">
                    <span class="learned-group-title">${escHtml(label)} <span class="browser-pill">managed by ${escHtml(g.link_name || g.managed_by_link_id || '')}</span></span>
                    <span class="sync-status-pill ${statusCls}">${escHtml(statusLabel)}</span>
                </div>
                <div class="sync-group-status-row" style="display:flex;flex-wrap:wrap;gap:0.9rem;margin-top:0.4rem;font-size:0.78rem;color:var(--text-dim);">
                    <span>namespace ${escHtml(g.target_namespace || 'root')}</span>
                    <span>Source last: ${escHtml(srcTs)}</span>
                    <span>Target last: ${escHtml(tgtTs)}</span>
                </div>
            </div>`;
        }

        function renderSourceBadge(ds) {
            if (!ds || !ds.source_type || !ds.source_id) return '';
            const sourceId = String(ds.source_id).trim();
            if (!sourceId) return '';

            const isCloud = ds.source_type === 'remote_backups';
            const isPbs = ds.source_type === 'pbs';
            if (!isCloud && !isPbs) return '';

            // PbsAdapter uses the configured source label as the datastore name,
            // falling back to the PBS store name when no label is configured.
            const sourceLabel = isCloud
                ? 'remote-backups.com'
                : (String(ds.name ?? '').trim() || 'PBS');
            const tooltip = `${sourceLabel} · Source ID: ${sourceId}`;
            const badgeClass = isCloud ? 'source-badge-cloud' : 'source-badge-local';
            const icon = isCloud
                ? '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true" focusable="false"><path d="M17.5 19H9a7 7 0 1 1 6.71-9h1.79a4.5 4.5 0 1 1 0 9Z"/></svg>'
                : '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true" focusable="false"><rect x="2" y="2" width="20" height="8" rx="2"/><rect x="2" y="14" width="20" height="8" rx="2"/><path d="M6 6h.01M6 18h.01"/></svg>';

            return `<span class="source-badge ${badgeClass}" role="img" title="${escHtml(tooltip)}" aria-label="${escHtml(tooltip)}">${icon}</span>`;
        }

        function _pushBadgeSeverity(links) {
            // Worst status across a role's link list → '', 'warn', 'error'.
            let severity = '';
            for (const l of links) {
                const st = l.status;
                if (st === 'broken_reference' || st === 'behind') return 'error';
                if (st === 'paused_source_unavailable' || st === 'paused_target_unavailable' || st === 'disabled' || st === 'pending') {
                    severity = 'warn';
                }
            }
            return severity;
        }

        function renderPushBadges(ds) {
            const info = ds && ds.sync_info;
            if (!info) return '';
            const srcLinks = Array.isArray(info.as_source_links) ? info.as_source_links : [];
            const tgtLinks = Array.isArray(info.as_target_links) ? info.as_target_links : [];
            if (!srcLinks.length && !tgtLinks.length) return '';
            const srcSev = _pushBadgeSeverity(srcLinks);
            const tgtSev = _pushBadgeSeverity(tgtLinks);
            const srcTip = srcLinks.map(l => `${l.name || l.link_id} (${l.status})`).join('\n');
            const tgtTip = tgtLinks.map(l => `${l.name || l.link_id} (${l.status})`).join('\n');
            const parts = [];
            if (srcLinks.length) {
                parts.push(`<span class="badge push-source ${srcSev}" title="${escHtml('Push source for:\n' + srcTip)}">Push → ${srcLinks.length}</span>`);
            }
            if (tgtLinks.length) {
                parts.push(`<span class="badge push-target ${tgtSev}" title="${escHtml('Push target for:\n' + tgtTip)}">Push ← ${tgtLinks.length}</span>`);
            }
            return parts.join('');
        }

        function renderLinkStatusBanner(ds) {
            const info = ds && ds.sync_info;
            if (!info) return '';
            const all = [...(info.as_source_links || []), ...(info.as_target_links || [])];
            if (!all.length) return '';
            const broken = all.filter(l => l.status === 'broken_reference' || l.status === 'behind');
            const paused = all.filter(l => l.status === 'paused_source_unavailable' || l.status === 'paused_target_unavailable');
            if (!broken.length && !paused.length) return '';
            const items = [];
            if (broken.length) {
                const names = broken.map(l => l.name || l.link_id).join(', ');
                items.push(`<div class="sync-link-banner error">Push links with issues: <strong>${escHtml(names)}</strong>. Check the Push Links tab.</div>`);
            }
            if (paused.length) {
                const names = paused.map(l => l.name || l.link_id).join(', ');
                items.push(`<div class="sync-link-banner">Push links paused: <strong>${escHtml(names)}</strong>. One side is currently unreachable.</div>`);
            }
            return items.join('');
        }

        function formatGb(gb) {
            if (gb === null || gb === undefined || Number.isNaN(Number(gb))) return 'N/A';
            const n = Number(gb);
            const isWhole = Math.abs(n - Math.round(n)) < 0.05;
            const text = isWhole
                ? Math.round(n).toLocaleString('en-US')
                : n.toLocaleString('en-US', { minimumFractionDigits: 1, maximumFractionDigits: 1 });
            return `${text} GB`;
        }

        function renderGaugeAutoscalingMarkers(ds) {
            if (ds.source_type === 'pbs' || !ds.autoscaling || !ds.autoscaling.enabled) return '';
            const lower = Number(ds.autoscaling.lower_threshold);
            const upper = Number(ds.autoscaling.upper_threshold);
            const markers = [];
            if (!ds.autoscaling.scale_up_only && Number.isFinite(lower) && lower > 0 && lower < 100) {
                markers.push(`<span class="gauge-marker lower" style="left:${lower}%" title="${escHtml(`Scale-down threshold: ${lower}%`)}"></span>`);
            }
            if (Number.isFinite(upper) && upper > 0 && upper <= 100) {
                markers.push(`<span class="gauge-marker upper" style="left:${upper}%" title="${escHtml(`Scale-up threshold: ${upper}%`)}"></span>`);
            }
            return markers.join('');
        }

        function renderStorageAutoscalingSummary(ds) {
            if (ds.source_type === 'pbs' || !ds.autoscaling || !ds.autoscaling.enabled) return '';
            const proj = ds.autoscaling.projection;
            if (!proj) return '';
            const up = proj.scale_up || {};
            const down = proj.scale_down || {};

            let upValue;
            if (up.possible) {
                if (up.triggered) {
                    upValue = `<span style="color:var(--yellow);font-weight:600">Triggered (≥ ${escHtml(formatGb(up.trigger_gb))})</span>`;
                } else {
                    upValue = `${escHtml(formatGb(up.trigger_gb))} <span style="color:var(--text-dim)">(+${escHtml(formatGb(up.delta_gb))})</span>`;
                }
            } else if (up.reason === 'max_reached') {
                upValue = `<span style="color:var(--text-dim)">Max (${escHtml(formatGb(proj.max_gb))})</span>`;
            } else {
                upValue = `<span style="color:var(--text-dim)">—</span>`;
            }

            let downValue;
            if (down.possible) {
                if (down.triggered) {
                    downValue = `<span style="color:var(--cyan);font-weight:600">Triggered (≤ ${escHtml(formatGb(down.trigger_gb))})</span>`;
                } else {
                    downValue = `${escHtml(formatGb(down.trigger_gb))} <span style="color:var(--text-dim)">(−${escHtml(formatGb(down.delta_gb))})</span>`;
                }
            } else if (down.reason === 'scale_up_only') {
                downValue = `<span style="color:var(--text-dim)">Disabled (Up only)</span>`;
            } else if (down.reason === 'min_reached') {
                downValue = `<span style="color:var(--text-dim)">Min (${escHtml(formatGb(proj.min_gb))})</span>`;
            } else {
                downValue = `<span style="color:var(--text-dim)">—</span>`;
            }

            return `
                <div class="status-row" style="margin-top:0.5rem;padding-top:0.5rem;border-top:1px solid rgba(var(--rgb-text),0.06)">
                    <span class="status-label">Scale Up</span>
                    <span class="status-value">${upValue}</span>
                </div>
                <div class="status-row">
                    <span class="status-label">Scale Down</span>
                    <span class="status-value">${downValue}</span>
                </div>
                <button type="button" class="scaling-details-btn" onclick="openAutoscalingModal(${escHtml(JSON.stringify(ds.id))})">
                    Scaling details ▸
                </button>`;
        }

        function openAutoscalingModal(dsId) {
            const ds = (currentDatastores || []).find(d => d.id === dsId);
            if (!ds || !ds.autoscaling || !ds.autoscaling.projection) return;
            const proj = ds.autoscaling.projection;
            const up = proj.scale_up || {};
            const down = proj.scale_down || {};
            const m = ds.metrics || {};

            const titleEl = document.getElementById('autoscalingModalTitle');
            const bodyEl = document.getElementById('autoscalingModalBody');
            if (!titleEl || !bodyEl) return;

            titleEl.textContent = `⚖️ Autoscaling Details — ${ds.name || ds.id}`;

            const currentBar = `
                <div class="autoscale-current-bar">
                    <span>Current: <strong>${escHtml(formatGb(proj.current_used_gb))} / ${escHtml(formatGb(proj.current_size_gb))} (${proj.current_used_percent}%)</strong></span>
                    <span>Thresholds: <strong>${proj.lower_threshold}% – ${proj.upper_threshold}%</strong></span>
                    <span>Mode: <strong>${proj.scale_up_only ? 'Scale up only' : 'Up & down'}</strong></span>
                    <span>Step: <strong>±${escHtml(formatGb(proj.step_gb))}</strong></span>
                </div>`;

            let upCard;
            if (up.possible) {
                const postColor = gaugeColor(up.post_scale_percent, m.storage_warn_percent, m.storage_crit_percent);
                const triggerNote = up.triggered
                    ? `<span style="color:var(--yellow);font-weight:600">Threshold reached — scale-up pending</span>`
                    : `+${escHtml(formatGb(up.delta_gb))} remaining`;
                const nextUpText = up.next_scale_up_gb != null
                    ? `${escHtml(formatGb(up.next_scale_up_gb))} <span style="color:var(--text-dim)">(+${escHtml(formatGb(up.next_scale_up_headroom_gb))})</span>`
                    : `<span style="color:var(--text-dim)">Max reached (${escHtml(formatGb(proj.max_gb))})</span>`;
                const backDownText = up.scale_back_down_gb != null
                    ? `below ${escHtml(formatGb(up.scale_back_down_gb))} (${proj.lower_threshold}%)`
                    : `<span style="color:var(--text-dim)">${proj.scale_up_only ? 'Disabled (Up only)' : '—'}</span>`;
                const hystWarn = up.hysteresis_warning
                    ? `<div class="autoscale-warn">⚠ After scaling up to ${escHtml(formatGb(up.next_size_gb))}, utilization (${up.post_scale_percent}%) would already be at or below the lower threshold (${proj.lower_threshold}%). Consider widening the threshold band to avoid oscillation.</div>`
                    : '';
                upCard = `
                    <div class="autoscale-sim-card">
                        <div class="autoscale-sim-title up">
                            <span>▲ Next Scale-Up</span>
                            <span>${escHtml(formatGb(proj.current_size_gb))} → ${escHtml(formatGb(up.next_size_gb))}</span>
                        </div>
                        <div class="status-row">
                            <span class="status-label">Triggers at (${proj.upper_threshold}%)</span>
                            <span class="status-value">${escHtml(formatGb(up.trigger_gb))}</span>
                        </div>
                        <div class="status-row">
                            <span class="status-label">Headroom</span>
                            <span class="status-value">${triggerNote}</span>
                        </div>
                        <div class="status-row">
                            <span class="status-label">Usage after scale-up</span>
                            <span class="status-value" style="font-weight:700">${up.post_scale_percent}%</span>
                        </div>
                        <div class="autoscale-post-bar">
                            <div class="autoscale-post-fill gauge-bar-fill ${postColor}" style="width:${Math.min(up.post_scale_percent, 100)}%"></div>
                        </div>
                        <div class="status-row">
                            <span class="status-label">Following scale-up</span>
                            <span class="status-value">${nextUpText}</span>
                        </div>
                        <div class="status-row">
                            <span class="status-label">Would scale back down</span>
                            <span class="status-value">${backDownText}</span>
                        </div>
                        ${hystWarn}
                    </div>`;
            } else {
                upCard = `
                    <div class="autoscale-sim-card">
                        <div class="autoscale-sim-title up"><span>▲ Next Scale-Up</span></div>
                        <div class="soft-note">Maximum datastore size reached (${escHtml(formatGb(proj.max_gb))}). Automatic scale-up is not possible beyond this limit.</div>
                    </div>`;
            }

            let downCard;
            if (down.possible) {
                const postColor = gaugeColor(down.post_scale_percent, m.storage_warn_percent, m.storage_crit_percent);
                const triggerNote = down.triggered
                    ? `<span style="color:var(--cyan);font-weight:600">Threshold reached — scale-down pending</span>`
                    : `−${escHtml(formatGb(down.delta_gb))} to free`;
                const nextDownText = down.next_scale_down_gb != null
                    ? `below ${escHtml(formatGb(down.next_scale_down_gb))} (${proj.lower_threshold}%)`
                    : `<span style="color:var(--text-dim)">Min reached (${escHtml(formatGb(proj.min_gb))})</span>`;
                const backUpText = down.scale_back_up_gb != null
                    ? `at ${escHtml(formatGb(down.scale_back_up_gb))} (${proj.upper_threshold}%)`
                    : `<span style="color:var(--text-dim)">—</span>`;
                const hystWarn = down.hysteresis_warning
                    ? `<div class="autoscale-warn">⚠ After scaling down to ${escHtml(formatGb(down.next_size_gb))}, utilization (${down.post_scale_percent}%) would immediately meet or exceed the upper threshold (${proj.upper_threshold}%).</div>`
                    : '';
                downCard = `
                    <div class="autoscale-sim-card">
                        <div class="autoscale-sim-title down">
                            <span>▼ Next Scale-Down</span>
                            <span>${escHtml(formatGb(proj.current_size_gb))} → ${escHtml(formatGb(down.next_size_gb))}</span>
                        </div>
                        <div class="status-row">
                            <span class="status-label">Triggers below (${proj.lower_threshold}%)</span>
                            <span class="status-value">${escHtml(formatGb(down.trigger_gb))}</span>
                        </div>
                        <div class="status-row">
                            <span class="status-label">Distance</span>
                            <span class="status-value">${triggerNote}</span>
                        </div>
                        <div class="status-row">
                            <span class="status-label">Usage after scale-down</span>
                            <span class="status-value" style="font-weight:700">${down.post_scale_percent}%</span>
                        </div>
                        <div class="autoscale-post-bar">
                            <div class="autoscale-post-fill gauge-bar-fill ${postColor}" style="width:${Math.min(down.post_scale_percent, 100)}%"></div>
                        </div>
                        <div class="status-row">
                            <span class="status-label">Following scale-down</span>
                            <span class="status-value">${nextDownText}</span>
                        </div>
                        <div class="status-row">
                            <span class="status-label">Would scale back up</span>
                            <span class="status-value">${backUpText}</span>
                        </div>
                        ${hystWarn}
                    </div>`;
            } else {
                const downReason = down.reason === 'scale_up_only'
                    ? 'Automatic downscaling is disabled (Scale Up Only is active).'
                    : down.reason === 'min_reached'
                        ? `Minimum datastore size reached (${escHtml(formatGb(proj.min_gb))}). Cannot scale down further.`
                        : 'No lower threshold configured.';
                downCard = `
                    <div class="autoscale-sim-card">
                        <div class="autoscale-sim-title down"><span>▼ Next Scale-Down</span></div>
                        <div class="soft-note">${downReason}</div>
                    </div>`;
            }

            bodyEl.innerHTML = `${currentBar}<div class="autoscale-sim-grid">${upCard}${downCard}</div>`;
            openModal('autoscalingModal');
        }

        function renderDatastore(ds) {
            const m = ds.metrics;
            const pct = m.used_percent;
            const color = gaugeColor(pct, m.storage_warn_percent, m.storage_crit_percent);
            const browserLabel = openBackupBrowsers.has(ds.id) ? 'Hide Backups' : 'Browse Backups';
            const alertingLabel = openAlertingPanels.has(ds.id) ? 'Hide Alerting' : 'Show Alerting';
            const usageHistoryLabel = openUsageHistoryPanels.has(ds.id) ? 'Hide Usage History' : 'Show Usage History';
            const rescaleLabel = openRescalePanels.has(ds.id) ? 'Hide Rescale History' : 'Show Rescale History';
            const alerting = ds.alerting || { alerts: [], schedule_learning: {} };

            const panelsHtml = [
                openRescalePanels.has(ds.id) && ds.source_type !== 'pbs'
                    ? `<div class="section">
                        <div class="section-title">Rescale History (${document.getElementById('rescaleRange').value})</div>
                        ${renderRescaleLog(ds.rescale_log)}
                    </div>`
                    : '',
                openUsageHistoryPanels.has(ds.id) ? renderUsageHistoryPanel(ds.id) : '',
                openAlertingPanels.has(ds.id) ? renderAlertingSection(ds.id, alerting, ds.sync_info) : '',
            ].filter(Boolean).join('');

            const issuesHtml = ds.issues.map(i => {
                const cls = ds.health === 'critical' ? 'critical' : 'warning';
                return `<span class="issue-badge ${cls}">${escHtml(i)}</span>`;
            }).join('');

            const pushBadgesHtml = renderPushBadges(ds);
            const linkBannerHtml = renderLinkStatusBanner(ds);

            return `
            <div class="ds-card health-${ds.health}">
                <div class="ds-header">
                    <div class="ds-header-main">
                        <div class="ds-title">
                            <span class="health-dot ${ds.health}"></span>
                            ${escHtml(ds.name)}
                            ${renderSourceBadge(ds)}
                            ${pushBadgesHtml}
                        </div>
                        <div class="ds-id">${escHtml(ds.id)} · ${ds.size_gb} GB${ds.created_at ? ` · Created ${formatDate(ds.created_at)}` : ''}</div>
                    </div>
                    <div class="ds-header-side">
                        <div class="ds-issues">${issuesHtml}</div>
                        <button class="btn btn-secondary" onclick="toggleAlertingPanel(${escHtml(JSON.stringify(ds.id))})">${alertingLabel}</button>
                        <button class="btn btn-secondary" onclick="toggleUsageHistoryPanel(${escHtml(JSON.stringify(ds.id))})">${usageHistoryLabel}</button>
                        ${ds.source_type !== 'pbs' ? `<button class="btn btn-secondary" onclick="toggleRescalePanel(${escHtml(JSON.stringify(ds.id))})">${rescaleLabel}</button>` : ''}
                        <button class="btn btn-secondary" onclick="toggleBackupBrowser(${escHtml(JSON.stringify(ds.id))})">${browserLabel}</button>
                    </div>
                </div>
                <div class="ds-body">
                    ${linkBannerHtml}
                    <div class="ds-grid">
                        <!-- Storage -->
                        <div class="section">
                            <div class="section-title">Storage</div>
                            <div class="gauge-percent ${color}">${pct}%</div>
                            <div class="gauge-container">
                                <div class="gauge-bar-bg">
                                    <div class="gauge-bar-fill ${color}" style="width:${Math.min(pct, 100)}%"></div>
                                    ${renderGaugeAutoscalingMarkers(ds)}
                                </div>
                                <div class="gauge-labels">
                                    <span>${m.used_human} used</span>
                                    <span>${m.available_human} free</span>
                                </div>
                            </div>
                            <div class="status-row">
                                <span class="status-label">Total</span>
                                <span class="status-value">${m.total_human}</span>
                            </div>
                            <div class="status-row">
                                <span class="status-label">Backups</span>
                                <span class="status-value" style="color:var(--cyan);font-weight:700">${m.backup_count}</span>
                            </div>
                            ${renderStorageAutoscalingSummary(ds)}
                        </div>

                        <!-- Jobs -->
                        <div class="section">
                            <div class="section-title">Jobs</div>
                            <div class="status-row">
                                <span class="status-label">GC Status</span>
                                ${statusBadge(ds.gc.status)}
                            </div>
                            <div class="status-row">
                                <span class="status-label">GC Last Run</span>
                                <span class="status-value">${ds.gc.last_run_ago}</span>
                            </div>
                            <div class="status-row">
                                <span class="status-label">GC Next</span>
                                <span class="status-value">${ds.gc.next_in}</span>
                            </div>
                            <div class="status-row" style="margin-top:0.5rem;padding-top:0.5rem;border-top:1px solid rgba(255,255,255,0.06)">
                                <span class="status-label">Verify Status</span>
                                ${statusBadge(ds.verification.status)}
                            </div>
                            <div class="status-row">
                                <span class="status-label">Verify Last Run</span>
                                <span class="status-value">${ds.verification.last_run_ago}</span>
                            </div>
                            <div class="status-row">
                                <span class="status-label">Verify Next</span>
                                <span class="status-value">${ds.verification.next_in}</span>
                            </div>
                        </div>

                        <!-- Retention -->
                        <div class="section">
                            ${renderPruneSection(ds.prune)}
                        </div>

                        <!-- Features (cloud-only) -->
                        ${ds.source_type !== 'pbs' ? `
                        <div class="section">
                            <div class="section-title">Features</div>
                            <div class="status-row">
                                <span class="status-label">Autoscaling</span>
                                ${enabledBadge(ds.autoscaling.enabled)}
                            </div>
                            ${ds.autoscaling.enabled ? `
                            <div class="status-row">
                                <span class="status-label">Thresholds</span>
                                <span class="status-value">${ds.autoscaling.lower_threshold}% – ${ds.autoscaling.upper_threshold}%</span>
                            </div>
                            <div class="status-row">
                                <span class="status-label">Scale Up Only</span>
                                <span class="status-value">${ds.autoscaling.scale_up_only ? 'Yes' : 'No'}</span>
                            </div>` : ''}
                            <div class="status-row" style="margin-top:0.5rem;padding-top:0.5rem;border-top:1px solid rgba(255,255,255,0.06)">
                                <span class="status-label">Immutable Backups</span>
                                ${enabledBadge(ds.immutable_backup.enabled)}
                            </div>
                            ${ds.immutable_backup.disable_requested ? '<div class="status-row"><span class="status-label">⚠️ Disable requested</span></div>' : ''}
                            <div class="status-row" style="margin-top:0.5rem;padding-top:0.5rem;border-top:1px solid rgba(255,255,255,0.06)">
                                <span class="status-label">Replication</span>
                                ${enabledBadge(ds.replication.enabled)}
                            </div>
                            ${ds.replication.enabled ? `
                            <div class="status-row">
                                <span class="status-label">Factor</span>
                                <span class="status-value">${ds.replication.factor}x</span>
                            </div>` : ''}
                        </div>` : ''}
                    </div>
                    ${panelsHtml ? `<div class="ds-panels">${panelsHtml}</div>` : ''}
                    ${renderBackupBrowserPanel(ds.id)}
                </div>
            </div>`;
        }

        function renderDatastoreGrid() {
            const content = document.getElementById('content');

            if (!currentDatastores.length) {
                content.innerHTML = `<div class="loading" style="color:var(--text-dim)">No datastores found</div>`;
                return;
            }

            content.innerHTML = '<div class="datastores-grid">' +
                currentDatastores.map(renderDatastore).join('') + '</div>';
        }

        async function toggleBackupBrowser(dsId) {
            if (openBackupBrowsers.has(dsId)) {
                openBackupBrowsers.delete(dsId);
                renderDatastoreGrid();
                return;
            }

            openBackupBrowsers.add(dsId);
            renderDatastoreGrid();

            if (backupBrowserCache.has(dsId) || loadingBackupBrowsers.has(dsId)) {
                return;
            }

            loadingBackupBrowsers.add(dsId);
            renderDatastoreGrid();

            try {
                const payload = await fetchJson(`/api/datastores/${dsId}/backups`);
                backupBrowserCache.set(dsId, payload);
            } catch (error) {
                backupBrowserCache.set(dsId, { error: error.message });
            } finally {
                loadingBackupBrowsers.delete(dsId);
                renderDatastoreGrid();
            }
        }

        function toggleAlertingPanel(dsId) {
            if (openAlertingPanels.has(dsId)) {
                openAlertingPanels.delete(dsId);
            } else {
                openAlertingPanels.add(dsId);
            }
            renderDatastoreGrid();
        }

        function toggleRescalePanel(dsId) {
            if (openRescalePanels.has(dsId)) {
                openRescalePanels.delete(dsId);
            } else {
                openRescalePanels.add(dsId);
            }
            renderDatastoreGrid();
        }

        // ── Usage history panel ────────────────────────────────────────────────

        const USAGE_HISTORY_RANGES = ['7d', '30d', '90d', '365d', 'all'];
        const USAGE_HISTORY_RANGE_LABELS = { '7d': '7 days', '30d': '30 days', '90d': '90 days', '365d': '1 year', 'all': 'All' };

        function usageHistoryRangeFor(dsId) {
            return usageHistoryRanges.get(dsId) || '30d';
        }

        async function toggleUsageHistoryPanel(dsId) {
            if (openUsageHistoryPanels.has(dsId)) {
                openUsageHistoryPanels.delete(dsId);
                renderDatastoreGrid();
                return;
            }
            openUsageHistoryPanels.add(dsId);
            renderDatastoreGrid();
            await loadUsageHistory(dsId, usageHistoryRangeFor(dsId));
        }

        function loadForecastPrefsFromStorage() {
            try {
                const raw = localStorage.getItem(FORECAST_PREFS_KEY);
                if (!raw) return;
                const parsed = JSON.parse(raw);
                if (!parsed || typeof parsed !== 'object') return;
                for (const [dsId, p] of Object.entries(parsed)) {
                    if (!p || typeof p !== 'object') continue;
                    usageForecastPrefs.set(dsId, {
                        enabled: Boolean(p.enabled),
                        basisMode: typeof p.basisMode === 'string' ? p.basisMode : 'visible',
                        fitFrom: Number.isFinite(p.fitFrom) ? p.fitFrom : null,
                        fitTo: Number.isFinite(p.fitTo) ? p.fitTo : null,
                        horizonDays: FORECAST_HORIZON_OPTIONS.includes(Number(p.horizonDays)) ? Number(p.horizonDays) : 30,
                        dragMode: p.dragMode === 'basis' ? 'basis' : 'zoom',
                    });
                }
            } catch (_) { /* ignore storage errors */ }
        }

        function saveForecastPrefsToStorage() {
            try {
                const obj = {};
                for (const [dsId, pref] of usageForecastPrefs.entries()) {
                    obj[dsId] = pref;
                }
                localStorage.setItem(FORECAST_PREFS_KEY, JSON.stringify(obj));
            } catch (_) { /* ignore storage errors */ }
        }

        function forecastPrefFor(dsId) {
            let pref = usageForecastPrefs.get(dsId);
            if (!pref) {
                pref = {
                    enabled: false,
                    basisMode: 'visible',
                    fitFrom: null,
                    fitTo: null,
                    horizonDays: 30,
                    dragMode: 'zoom',
                };
                usageForecastPrefs.set(dsId, pref);
            }
            return pref;
        }

        function resolveForecastBasisWindow(dsId, pref) {
            const cached = usageHistoryCache.get(dsId);
            const data = cached && cached.data;
            const zoom = usageHistoryZoom.get(dsId) || null;
            if (pref.basisMode === 'custom' && pref.fitFrom && pref.fitTo && pref.fitFrom < pref.fitTo) {
                return { from: pref.fitFrom, to: pref.fitTo };
            }
            if (pref.basisMode === 'visible') {
                if (zoom && zoom.from < zoom.to) {
                    return { from: zoom.from, to: zoom.to };
                }
                if (data && data.oldest_ts && data.newest_ts && data.oldest_ts < data.newest_ts) {
                    return { from: data.oldest_ts, to: data.newest_ts };
                }
                return null;
            }
            const daysMatch = /^(\d+)d$/.exec(pref.basisMode || '');
            if (daysMatch) {
                const days = parseInt(daysMatch[1], 10);
                const endTs = (!zoom && data && data.newest_ts) ? data.newest_ts : Math.floor(Date.now() / 1000);
                return { from: Math.max(1, endTs - days * 86400), to: endTs };
            }
            return null;
        }

        function buildForecastRequestUrl(dsId, pref) {
            const basis = resolveForecastBasisWindow(dsId, pref);
            const params = new URLSearchParams();
            params.set('horizon_days', String(pref.horizonDays || 30));
            if (basis && basis.from < basis.to) {
                params.set('fit_from', String(Math.floor(basis.from)));
                params.set('fit_to', String(Math.floor(basis.to)));
            }
            const ds = (currentDatastores || []).find(d => d.id === dsId);
            if (ds) {
                if (ds.source_type !== 'pbs' && ds.autoscaling && ds.autoscaling.enabled) {
                    params.set('autoscale_enabled', '1');
                    params.set('autoscale_up_only', ds.autoscaling.scale_up_only ? '1' : '0');
                    if (ds.autoscaling.lower_threshold != null) {
                        params.set('autoscale_lower', String(ds.autoscaling.lower_threshold));
                    }
                    if (ds.autoscaling.upper_threshold != null) {
                        params.set('autoscale_upper', String(ds.autoscaling.upper_threshold));
                    }
                    if (ds.size_gb) {
                        params.set('size_gb', String(ds.size_gb));
                    }
                } else if (ds.metrics) {
                    const totalB = (Number(ds.metrics.used_bytes) || 0) + (Number(ds.metrics.available_bytes) || 0);
                    if (totalB > 0) params.set('total_bytes', String(totalB));
                }
            }
            const qs = params.toString();
            return {
                key: `${dsId}:${qs}`,
                url: `/api/datastores/${encodeURIComponent(dsId)}/storage-history/forecast?${qs}`,
            };
        }

        async function loadUsageForecast(dsId, { silent = false } = {}) {
            const pref = forecastPrefFor(dsId);
            if (!pref.enabled) return;
            const { key, url } = buildForecastRequestUrl(dsId, pref);
            if (loadingUsageForecast.has(key)) return;
            loadingUsageForecast.add(key);
            if (!silent) renderDatastoreGrid();
            try {
                const data = await fetchJson(url);
                usageForecastCache.set(dsId, { key, data });
            } catch (error) {
                if (!silent) {
                    usageForecastCache.set(dsId, { key, data: { error: error.message } });
                }
            } finally {
                loadingUsageForecast.delete(key);
                renderDatastoreGrid();
            }
        }

        function toggleUsageForecast(dsId) {
            const pref = forecastPrefFor(dsId);
            pref.enabled = !pref.enabled;
            if (!pref.enabled) {
                pref.dragMode = 'zoom';
            }
            saveForecastPrefsToStorage();
            renderDatastoreGrid();
            if (pref.enabled) {
                loadUsageForecast(dsId);
            }
        }

        function setForecastBasisMode(dsId, mode) {
            const pref = forecastPrefFor(dsId);
            if (mode === 'custom' && (!pref.fitFrom || !pref.fitTo)) {
                const resolved = resolveForecastBasisWindow(dsId, pref);
                if (resolved) {
                    pref.fitFrom = resolved.from;
                    pref.fitTo = resolved.to;
                }
            }
            pref.basisMode = mode;
            saveForecastPrefsToStorage();
            loadUsageForecast(dsId);
        }

        function setForecastHorizon(dsId, daysRaw) {
            const days = parseInt(daysRaw, 10);
            if (!FORECAST_HORIZON_OPTIONS.includes(days)) return;
            const pref = forecastPrefFor(dsId);
            pref.horizonDays = days;
            saveForecastPrefsToStorage();
            loadUsageForecast(dsId);
        }

        function setForecastDragMode(dsId, mode) {
            const pref = forecastPrefFor(dsId);
            pref.dragMode = mode === 'basis' ? 'basis' : 'zoom';
            saveForecastPrefsToStorage();
            renderDatastoreGrid();
        }

        function tsToDateInput(ts) {
            if (!ts) return '';
            const d = new Date(ts * 1000);
            const yyyy = d.getFullYear();
            const mm = String(d.getMonth() + 1).padStart(2, '0');
            const dd = String(d.getDate()).padStart(2, '0');
            return `${yyyy}-${mm}-${dd}`;
        }

        function onForecastDateChange(dsId, which, dateStr) {
            if (!dateStr) return;
            const parts = dateStr.split('-').map(Number);
            if (parts.length !== 3 || parts.some(Number.isNaN)) return;
            const pref = forecastPrefFor(dsId);
            const existing = resolveForecastBasisWindow(dsId, pref) || { from: null, to: null };
            let fromTs = pref.basisMode === 'custom' && pref.fitFrom ? pref.fitFrom : existing.from;
            let toTs = pref.basisMode === 'custom' && pref.fitTo ? pref.fitTo : existing.to;
            if (which === 'from') {
                fromTs = Math.floor(new Date(parts[0], parts[1] - 1, parts[2], 0, 0, 0).getTime() / 1000);
            } else {
                toTs = Math.floor(new Date(parts[0], parts[1] - 1, parts[2], 23, 59, 59).getTime() / 1000);
            }
            if (!fromTs || !toTs || fromTs >= toTs) return;
            pref.basisMode = 'custom';
            pref.fitFrom = fromTs;
            pref.fitTo = toTs;
            saveForecastPrefsToStorage();
            loadUsageForecast(dsId);
        }

        function formatForecastShortDate(ts) {
            if (!ts) return '—';
            return new Date(ts * 1000).toLocaleDateString('de-DE', {
                day: '2-digit', month: '2-digit', year: 'numeric',
            });
        }

        function formatEtaDays(days) {
            if (days === null || days === undefined) return '—';
            if (days <= 0) return 'now';
            if (days < 1) return '< 1d';
            if (days < 90) return `~${Math.round(days)}d`;
            const months = days / 30;
            if (months < 18) return `~${months.toFixed(1)} mo`;
            return `~${(days / 365).toFixed(1)} yr`;
        }

        loadForecastPrefsFromStorage();

        async function loadUsageHistory(dsId, range, { silent = false } = {}) {
            const zoom = usageHistoryZoom.get(dsId) || null;
            const key = zoom ? `${dsId}:zoom:${zoom.from}-${zoom.to}` : `${dsId}:${range}`;
            if (loadingUsageHistory.has(key)) return;
            loadingUsageHistory.add(key);
            if (!silent) renderDatastoreGrid();
            try {
                const url = zoom
                    ? `/api/datastores/${encodeURIComponent(dsId)}/storage-history?from=${zoom.from}&to=${zoom.to}`
                    : `/api/datastores/${encodeURIComponent(dsId)}/storage-history?range=${encodeURIComponent(range)}`;
                const data = await fetchJson(url);
                usageHistoryCache.set(dsId, { range, zoom, data });
            } catch (error) {
                // On silent refresh, keep the stale chart visible rather than
                // replacing it with an error message — the next retry may succeed.
                if (!silent) {
                    usageHistoryCache.set(dsId, { range, zoom, data: { error: error.message } });
                }
            } finally {
                loadingUsageHistory.delete(key);
                renderDatastoreGrid();
                const pref = forecastPrefFor(dsId);
                if (pref.enabled) {
                    loadUsageForecast(dsId, { silent });
                }
            }
        }

        function zoomsEqual(a, b) {
            if (!a && !b) return true;
            if (!a || !b) return false;
            return a.from === b.from && a.to === b.to;
        }

        function resetUsageHistoryZoom(dsId) {
            if (!usageHistoryZoom.has(dsId)) return;
            usageHistoryZoom.delete(dsId);
            loadUsageHistory(dsId, usageHistoryRangeFor(dsId));
        }

        function formatZoomTimestamp(ts) {
            const d = new Date(ts * 1000);
            const dd = String(d.getDate()).padStart(2, '0');
            const mm = String(d.getMonth() + 1).padStart(2, '0');
            const hh = String(d.getHours()).padStart(2, '0');
            const mi = String(d.getMinutes()).padStart(2, '0');
            return `${dd}.${mm}. ${hh}:${mi}`;
        }

        function refreshOpenUsageHistoryPanels() {
            if (!openUsageHistoryPanels.size) return Promise.resolve();
            return Promise.all(
                [...openUsageHistoryPanels].map(dsId =>
                    loadUsageHistory(dsId, usageHistoryRangeFor(dsId), { silent: true })
                )
            );
        }

        function switchUsageHistoryRange(dsId, range) {
            if (!USAGE_HISTORY_RANGES.includes(range)) return;
            usageHistoryRanges.set(dsId, range);
            usageHistoryZoom.delete(dsId);
            loadUsageHistory(dsId, range);
        }

        async function triggerStorageBackfill(dsId) {
            try {
                const resp = await fetchWrite(
                    `/api/datastores/${encodeURIComponent(dsId)}/storage-history/backfill`,
                    { method: 'POST' }
                );
                const data = await resp.json().catch(() => ({}));
                if (resp.ok) {
                    const mins = Math.max(1, Math.round((data.next_cycle_in_s || 1800) / 60));
                    window.alert(`Backfill scheduled. It will run on the next monitor cycle (within ~${mins} min).`);
                } else {
                    window.alert(data.error || `Failed to schedule backfill (HTTP ${resp.status})`);
                }
            } catch (e) {
                window.alert(e.message || 'Failed to schedule backfill');
            }
        }

        function toggleChartSeries(el, series) {
            const section = el.closest('.section');
            const wrap = section && section.querySelector('.chart-wrap');
            if (!wrap) return;
            let dsId;
            try { dsId = JSON.parse(wrap.dataset.dsId); } catch (_) { return; }
            let hidden = usageHistoryHiddenSeries.get(dsId);
            if (!hidden) { hidden = new Set(USAGE_HISTORY_DEFAULT_HIDDEN_SERIES); usageHistoryHiddenSeries.set(dsId, hidden); }
            if (hidden.has(series)) hidden.delete(series); else hidden.add(series);
            const willBeHidden = hidden.has(series);
            wrap.querySelectorAll(`.chart-series-${series}`).forEach(n => {
                const anyHidden = [...n.classList].some(
                    cls => cls.startsWith('chart-series-') && hidden.has(cls.slice('chart-series-'.length))
                );
                n.style.display = anyHidden ? 'none' : '';
            });
            el.classList.toggle('off', willBeHidden);
        }

        function renderUsageHistoryPanel(dsId) {
            const range = usageHistoryRangeFor(dsId);
            const zoom = usageHistoryZoom.get(dsId) || null;
            const key = zoom ? `${dsId}:zoom:${zoom.from}-${zoom.to}` : `${dsId}:${range}`;
            const dsIdAttr = escHtml(JSON.stringify(dsId));
            const rangeOptions = USAGE_HISTORY_RANGES.map(r =>
                `<option value="${r}" ${r === range ? 'selected' : ''}>${USAGE_HISTORY_RANGE_LABELS[r]}</option>`
            ).join('');
            const resetBtn = zoom
                ? `<button type="button" class="header-select chart-zoom-reset-btn" onclick="resetUsageHistoryZoom(${dsIdAttr})" title="Clear zoom and return to the selected range">Reset zoom</button>`
                : '';
            const pref = forecastPrefFor(dsId);
            const forecastBtn = `<button type="button" class="header-select forecast-toggle-btn${pref.enabled ? ' active' : ''}" onclick="toggleUsageForecast(${dsIdAttr})" title="Toggle optional storage growth forecast over a selectable basis range">Forecast${pref.enabled ? ' ✓' : ''}</button>`;
            const isPbs = typeof dsId === 'string' && dsId.startsWith('pbs:');
            const backfillBtn = (isPbs && !_sourcesReadOnly)
                ? `<button type="button" class="header-select" onclick="triggerStorageBackfill(${dsIdAttr})" title="Re-import the datastore's RRD history from PBS on the next monitor cycle">Reimport history</button>`
                : '';
            const header = `
                <div class="section-title" style="display:flex;justify-content:space-between;align-items:center;gap:0.6rem;flex-wrap:wrap;">
                    <span>Usage History</span>
                    <div style="display:flex;gap:0.4rem;align-items:center;flex-wrap:wrap;">
                        <select class="header-select" onchange="switchUsageHistoryRange(${dsIdAttr}, this.value)">
                            ${rangeOptions}
                        </select>
                        ${forecastBtn}
                        ${resetBtn}
                        ${backfillBtn}
                    </div>
                </div>`;

            let body;
            const cached = usageHistoryCache.get(dsId);
            const cacheStale = !cached || cached.range !== range || !zoomsEqual(cached.zoom, zoom);
            if (loadingUsageHistory.has(key) || cacheStale) {
                body = `<div class="browser-loading">Loading usage history…</div>`;
            } else if (cached.data && cached.data.error) {
                body = `<div class="browser-error">${escHtml(cached.data.error)}</div>`;
            } else {
                body = renderUsageHistoryBody(cached.data, dsId);
            }
            return `<div class="section">${header}${body}</div>`;
        }

        function renderForecastControls(dsId, forecast) {
            const pref = forecastPrefFor(dsId);
            if (!pref.enabled) return '';
            const dsIdAttr = escHtml(JSON.stringify(dsId));
            const resolved = (forecast && forecast.status === 'ok' && forecast.basis)
                ? { from: forecast.basis.from_ts, to: forecast.basis.to_ts }
                : resolveForecastBasisWindow(dsId, pref);
            const fromDate = resolved ? tsToDateInput(resolved.from) : '';
            const toDate = resolved ? tsToDateInput(resolved.to) : '';

            const basisOpts = FORECAST_BASIS_OPTIONS.map(o =>
                `<option value="${o.value}" ${o.value === pref.basisMode ? 'selected' : ''}>${escHtml(o.label)}</option>`
            ).join('');
            const horizonOpts = FORECAST_HORIZON_OPTIONS.map(d =>
                `<option value="${d}" ${d === pref.horizonDays ? 'selected' : ''}>${d === 365 ? '1 year' : `${d} days`}</option>`
            ).join('');

            return `
                <div class="forecast-controls">
                    <span class="forecast-control-group">
                        <span>Basis:</span>
                        <select class="header-select" onchange="setForecastBasisMode(${dsIdAttr}, this.value)">
                            ${basisOpts}
                        </select>
                        <input type="date" class="forecast-date-input" value="${escHtml(fromDate)}" aria-label="Forecast basis start date" onchange="onForecastDateChange(${dsIdAttr}, 'from', this.value)">
                        <span>–</span>
                        <input type="date" class="forecast-date-input" value="${escHtml(toDate)}" aria-label="Forecast basis end date" onchange="onForecastDateChange(${dsIdAttr}, 'to', this.value)">
                    </span>
                    <span class="forecast-control-group">
                        <span>Drag:</span>
                        <span class="forecast-drag-switch">
                            <button type="button" class="${pref.dragMode !== 'basis' ? 'active' : ''}" onclick="setForecastDragMode(${dsIdAttr}, 'zoom')" title="Drag across the chart to zoom">Zoom</button>
                            <button type="button" class="${pref.dragMode === 'basis' ? 'active' : ''}" onclick="setForecastDragMode(${dsIdAttr}, 'basis')" title="Drag across the chart to pick the forecast basis range">Select basis</button>
                        </span>
                    </span>
                    <span class="forecast-control-group">
                        <span>Horizon:</span>
                        <select class="header-select" onchange="setForecastHorizon(${dsIdAttr}, this.value)">
                            ${horizonOpts}
                        </select>
                    </span>
                    <span class="tooltip-icon">i<span class="tooltip-text">Linear projection based on used bytes inside the selected basis window. Pick a clean date range (or drag in "Select basis" mode) to skip unusual spikes or initial fills.</span></span>
                </div>`;
        }

        function renderForecastSummary(forecast, dsId) {
            const pref = forecastPrefFor(dsId);
            if (!pref.enabled) return '';
            const { key } = buildForecastRequestUrl(dsId, pref);
            if (loadingUsageForecast.has(key) && (!forecast || forecast.status !== 'ok')) {
                return `<div class="soft-note" style="margin-top:0.5rem;">Calculating forecast…</div>`;
            }
            if (!forecast) return '';
            if (forecast.error) {
                return `<div class="browser-error" style="margin-top:0.5rem;">Forecast failed: ${escHtml(forecast.error)}</div>`;
            }
            if (forecast.status !== 'ok') {
                return `<div class="soft-note" style="margin-top:0.5rem;">${escHtml(forecast.message || 'Not enough history data for a forecast.')}</div>`;
            }

            const reg = forecast.regression || {};
            const end = forecast.projected_end || {};
            const sim = forecast.autoscaling_simulation || null;
            const ms = forecast.milestones || {};
            const basis = forecast.basis || {};

            let rateHeadline;
            let rateColor = 'var(--text)';
            if (reg.trend === 'flat') {
                rateHeadline = 'Stable (~0 GB/day)';
                rateColor = 'var(--green)';
            } else {
                const sign = reg.slope_gb_per_day >= 0 ? '+' : '−';
                rateHeadline = `${sign}${formatGb(Math.abs(reg.slope_gb_per_day))} / day`;
                rateColor = reg.slope_gb_per_day > 0 ? 'var(--cyan)' : 'var(--green)';
            }
            const monthSign = reg.slope_gb_per_month >= 0 ? '+' : '−';
            const r2Text = reg.r_squared !== null && reg.r_squared !== undefined
                ? `R² ${reg.r_squared.toFixed(2)}`
                : 'R² —';
            const rateSub = `${monthSign}${formatGb(Math.abs(reg.slope_gb_per_month))} / mo · ${r2Text} · ${basis.span_days}d (${basis.bucket_point_count} pts)`;

            const horizonLabel = forecast.horizon_days === 365 ? '1 year' : `${forecast.horizon_days}d`;
            const endValue = `${formatBytesSI(end.used_bytes)} (${Number(end.used_percent || 0).toFixed(1)}%)`;
            let endSub = `Capacity: ${formatBytesSI(end.total_bytes)}`;
            if (sim && sim.enabled) {
                const stepCount = (sim.events || []).length;
                const stepDelta = stepCount ? ` (${stepCount} step${stepCount === 1 ? '' : 's'})` : ' (no rescale)';
                endSub = `Provisioned: ${formatGb(sim.start_size_gb)} → ${formatGb(sim.end_size_gb)}${stepDelta}`;
            }

            let autoscaleCard = '';
            if (sim && sim.enabled) {
                const ev = sim.next_event;
                let asVal = 'None projected';
                let asSub = reg.trend === 'flat' ? 'Usage is stable' : 'No threshold hit within 5 years';
                if (ev) {
                    const arrow = ev.direction === 'up' ? '▲ Scale up' : '▼ Scale down';
                    asVal = `${arrow} ${formatEtaDays(ev.days_from_now)}`;
                    asSub = `${formatForecastShortDate(ev.ts)} · ${formatGb(ev.from_gb)} → ${formatGb(ev.to_gb)} (${ev.post_percent}% after)`;
                }
                autoscaleCard = `
                    <div class="forecast-summary-card">
                        <div class="forecast-summary-label">Next Autoscaling Step</div>
                        <div class="forecast-summary-value">${escHtml(asVal)}</div>
                        <div class="forecast-summary-sub">${escHtml(asSub)}</div>
                    </div>`;
            }

            const fmtMilestone = (label, m) => {
                if (!m) return null;
                if (m.status === 'reached') return `${label} (${m.threshold_percent}%): reached`;
                if (m.status === 'projected') return `${label} (${m.threshold_percent}%): ${formatEtaDays(m.eta_days)} (${formatForecastShortDate(m.eta_ts)})`;
                if (m.status === 'beyond_cap') return `${label} (${m.threshold_percent}%): > 5 yr`;
                return null;
            };
            const etaLines = [
                fmtMilestone('Warn', ms.warn),
                fmtMilestone('Crit', ms.crit),
                fmtMilestone('Full', ms.full),
            ].filter(Boolean);
            const etaCard = `
                <div class="forecast-summary-card">
                    <div class="forecast-summary-label">Current-Capacity ETAs</div>
                    <div class="forecast-summary-sub" style="margin-top:0;color:var(--text);">
                        ${etaLines.length ? etaLines.map(l => `<div>${escHtml(l)}</div>`).join('') : '<div style="color:var(--text-dim);">No thresholds approached</div>'}
                    </div>
                </div>`;

            const warnLabels = {
                short_basis_window: 'Basis window is shorter than 7 days — forecast may be noisy.',
                few_samples: 'Few aggregated data points in the selected basis window.',
                low_r_squared: 'Low linear fit (R² < 0.5) — consider selecting a cleaner basis window without spikes or drops.',
            };
            const warnMsgs = (forecast.warnings || []).map(w => warnLabels[w]).filter(Boolean);
            const warnHtml = warnMsgs.length
                ? `<div class="forecast-warn-bar">⚠ ${escHtml(warnMsgs.join(' '))}</div>`
                : '';

            return `
                <div class="forecast-summary-grid">
                    <div class="forecast-summary-card">
                        <div class="forecast-summary-label">Growth Rate</div>
                        <div class="forecast-summary-value" style="color:${rateColor}">${escHtml(rateHeadline)}</div>
                        <div class="forecast-summary-sub">${escHtml(rateSub)}</div>
                    </div>
                    <div class="forecast-summary-card">
                        <div class="forecast-summary-label">Projected in ${escHtml(horizonLabel)}</div>
                        <div class="forecast-summary-value">${escHtml(endValue)}</div>
                        <div class="forecast-summary-sub">${escHtml(endSub)}</div>
                    </div>
                    ${autoscaleCard}
                    ${etaCard}
                </div>
                ${warnHtml}`;
        }

        function renderUsageHistoryBody(data, dsId) {
            const points = (data && data.points) || [];
            const zoom = usageHistoryZoom.get(dsId) || null;
            const dsIdAttr = escHtml(JSON.stringify(dsId));
            if (!points.length) {
                const emptyHint = zoom
                    ? `<div class="soft-note">No samples in the selected zoom window. <button type="button" class="chart-zoom-reset-inline" onclick="resetUsageHistoryZoom(${dsIdAttr})">Reset zoom</button></div>`
                    : `<div class="soft-note">No usage history yet — the alerting daemon has not recorded any samples for this range. History grows from the first daemon run onward.</div>`;
                return emptyHint;
            }
            const pref = forecastPrefFor(dsId);
            const cachedFc = usageForecastCache.get(dsId);
            const forecast = (pref.enabled && cachedFc) ? cachedFc.data : null;
            const thresholds = data.thresholds || {};
            const warn = typeof thresholds.storage_warn_percent === 'number' ? thresholds.storage_warn_percent : null;
            const crit = typeof thresholds.storage_crit_percent === 'number' ? thresholds.storage_crit_percent : null;
            const latest = points[points.length - 1];
            const rangeText = `oldest ${formatUnixDate(data.oldest_ts)} – newest ${formatUnixDate(data.newest_ts)}`;
            const latestText = latest.used_percent != null
                ? `latest ${latest.used_percent.toFixed(1)}% · ${formatBytesSI(latest.used_bytes)}`
                : null;
            const sampleCountText = `${data.sample_count} point${data.sample_count === 1 ? '' : 's'}`;
            const tiersText = `tiers: ${(data.tiers || []).join('+')}`;
            const zoomText = zoom
                ? `Zoom: ${formatZoomTimestamp(zoom.from)} – ${formatZoomTimestamp(zoom.to)}`
                : null;
            const metaParts = [
                `<span class="chart-meta-range">${escHtml(rangeText)}</span>`,
                latestText ? `<span class="chart-meta-latest">${escHtml(latestText)}</span>` : null,
                zoomText ? `<span class="chart-meta-zoom">${escHtml(zoomText)}<button type="button" class="chart-zoom-reset-inline" onclick="resetUsageHistoryZoom(${dsIdAttr})" title="Reset zoom">×</button></span>` : null,
                `<span class="tooltip-icon">i<span class="tooltip-text">${escHtml(sampleCountText)} · ${escHtml(tiersText)}</span></span>`,
            ].filter(Boolean).join('');
            const controlsHtml = renderForecastControls(dsId, forecast);
            const legend = renderUsageHistoryLegend(warn, crit, dsId, Boolean(pref.enabled && forecast && forecast.status === 'ok'));
            const bf = data.backfill_status;
            let backfillNote = '';
            if (bf && (bf.status === 'unavailable' || bf.status === 'error')) {
                const label = bf.status === 'unavailable' ? 'Backfill unavailable' : 'Backfill failed';
                backfillNote = `<div class="soft-note">${escHtml(label)}: ${escHtml(bf.reason || 'see monitor log')}</div>`;
            }
            return `
                ${controlsHtml}
                <div class="chart-meta">${metaParts}</div>
                ${legend}
                ${renderUsageHistoryChart(points, warn, crit, dsId, pref.enabled ? forecast : null)}
                ${renderForecastSummary(forecast, dsId)}
                ${backfillNote}
            `;
        }

        function renderUsageHistoryLegend(warnPct, critPct, dsId, hasForecast = false) {
            const hidden = usageHistoryHiddenSeries.get(dsId) || new Set(USAGE_HISTORY_DEFAULT_HIDDEN_SERIES);
            const mk = (series, swatch, label) =>
                `<span class="chart-legend-item${hidden.has(series) ? ' off' : ''}" data-series="${series}" title="Click to show/hide" onclick="toggleChartSeries(this, '${series}')">${swatch}${label}</span>`;
            const items = [
                mk('percent', `<span class="chart-legend-swatch" style="background:var(--cyan);"></span>`, 'Used %'),
                mk('points', `<span class="chart-legend-swatch dot" style="background:var(--cyan);"></span>`, 'Points'),
                mk('used-bytes', `<span class="chart-legend-swatch" style="background:var(--purple);"></span>`, 'Used (bytes)'),
                mk('total-bytes', `<span class="chart-legend-swatch dashed" style="color:var(--text-dim);"></span>`, 'Total (bytes)'),
                mk('backfill', `<span class="chart-legend-swatch dashed" style="color:var(--cyan);"></span>`, 'Backfill (PBS RRD)'),
            ];
            if (hasForecast) {
                items.push(mk('forecast', `<span class="chart-legend-swatch dashed" style="color:var(--purple);"></span>`, 'Forecast'));
            }
            if (typeof warnPct === 'number' && warnPct > 0) {
                items.push(mk('warn', `<span class="chart-legend-swatch dashed" style="color:var(--yellow);"></span>`, `Warn ${warnPct}%`));
            }
            if (typeof critPct === 'number' && critPct > 0) {
                items.push(mk('crit', `<span class="chart-legend-swatch dashed" style="color:var(--red);"></span>`, `Crit ${critPct}%`));
            }
            const hint = `<span class="tooltip-icon">i<span class="tooltip-text">Click any legend entry to show or hide that series. Toggles are kept per datastore and reset when you reload the page.</span></span>`;
            return `<div class="chart-legend">${items.join('')}${hint}</div>`;
        }

        function renderUsageHistoryChart(points, warnPct, critPct, dsId, forecast = null) {
            // Logical SVG coordinate space; the <svg> stretches to the parent width.
            const vbW = 1000;
            const vbH = 220;
            const padL = 48, padR = 56, padT = 12, padB = 28;
            const plotW = vbW - padL - padR;
            const plotH = vbH - padT - padB;

            const activeForecast = (forecast && forecast.status === 'ok' && Array.isArray(forecast.series) && forecast.series.length)
                ? forecast
                : null;

            const times = points.map(p => p.ts);
            const tMin = times[0];
            const histTMax = times[times.length - 1];
            const tMax = activeForecast ? Math.max(histTMax, activeForecast.horizon_end_ts) : histTMax;
            const tSpan = Math.max(1, tMax - tMin);
            const percents = points.map(p => p.used_percent).filter(v => typeof v === 'number');
            // Give the chart some headroom; always include the warn/crit thresholds in the Y range.
            const dataMax = percents.length ? Math.max(...percents) : 0;
            const thresholdMax = Math.max(warnPct ?? 0, critPct ?? 0);
            const yMax = Math.min(100, Math.max(10, Math.ceil(Math.max(dataMax, thresholdMax) * 1.1 / 10) * 10));

            const totalBytesFor = p => (Number(p.used_bytes) || 0) + (Number(p.available_bytes) || 0);
            const totalMaxRaw = points.reduce((m, p) => Math.max(m, totalBytesFor(p)), 0);
            let maxBytesObserved = totalMaxRaw;
            if (activeForecast) {
                const fcMax = activeForecast.series.reduce(
                    (m, p) => Math.max(m, Number(p.total_bytes) || 0, Number(p.used_bytes) || 0),
                    0
                );
                // Allow headroom for stepped future capacity without crushing historical curves.
                const cappedFcMax = totalMaxRaw > 0 ? Math.min(fcMax, totalMaxRaw * 2.5) : fcMax;
                maxBytesObserved = Math.max(maxBytesObserved, cappedFcMax);
            }
            const bytesMax = maxBytesObserved > 0 ? maxBytesObserved * 1.05 : 1;
            const { scale: bytesScale, label: bytesUnit } = pickBytesScale(bytesMax);

            const xFor = ts => padL + ((ts - tMin) / tSpan) * plotW;
            const yFor = pct => padT + (1 - (pct / yMax)) * plotH;
            const yForBytes = bytes => padT + (1 - (bytes / bytesMax)) * plotH;

            const gridlines = [];
            const yTickCount = 4;
            for (let i = 0; i <= yTickCount; i++) {
                const pct = (yMax / yTickCount) * i;
                const y = yFor(pct);
                gridlines.push(`<line x1="${padL}" y1="${y}" x2="${padL + plotW}" y2="${y}" stroke="rgba(255,255,255,0.08)" stroke-width="1"/>`);
                gridlines.push(`<text x="${padL - 8}" y="${y + 4}" fill="var(--text-dim)" font-size="11" text-anchor="end">${pct.toFixed(0)}%</text>`);
                // Right axis: byte labels aligned with the same gridline positions.
                const bytesValue = (bytesMax / yTickCount) * i;
                const bytesLabel = `${(bytesValue / bytesScale).toFixed(1)} ${bytesUnit}`;
                gridlines.push(`<text x="${padL + plotW + 8}" y="${y + 4}" fill="var(--text-dim)" font-size="11" text-anchor="start">${escHtml(bytesLabel)}</text>`);
            }

            const xTickCount = 5;
            const xTicks = [];
            for (let i = 0; i <= xTickCount; i++) {
                const t = tMin + (tSpan * i / xTickCount);
                const x = xFor(t);
                xTicks.push(`<line x1="${x}" y1="${padT + plotH}" x2="${x}" y2="${padT + plotH + 4}" stroke="rgba(255,255,255,0.3)" stroke-width="1"/>`);
                const label = formatChartTimestamp(t, tSpan);
                xTicks.push(`<text x="${x}" y="${padT + plotH + 18}" fill="var(--text-dim)" font-size="11" text-anchor="middle">${escHtml(label)}</text>`);
            }

            // Chart series are split at the first polled sample so RRD-backfill
            // points (older) can be rendered as a dashed/dim segment to signal
            // they came from PBS's own history rather than live polling.
            const isBackfill = p => p.sample_source === 'backfill_rrd';
            const polyAt = (filter, yFn) => points
                .filter(p => filter(p))
                .map(p => `${xFor(p.ts).toFixed(2)},${yFn(p).toFixed(2)}`)
                .join(' ');

            const pctFilter = p => typeof p.used_percent === 'number';
            const usedFilter = p => typeof p.used_bytes === 'number';
            const totalFilter = p => totalBytesFor(p) > 0;
            const yPct = p => yFor(p.used_percent);
            const yUsed = p => yForBytes(p.used_bytes);
            const yTotal = p => yForBytes(totalBytesFor(p));

            const percentPolyline      = polyAt(p => pctFilter(p)   && !isBackfill(p), yPct);
            const usedBytesPolyline    = polyAt(p => usedFilter(p)  && !isBackfill(p), yUsed);
            const totalBytesPolyline   = polyAt(p => totalFilter(p) && !isBackfill(p), yTotal);
            const percentPolylineBF    = polyAt(p => pctFilter(p)   &&  isBackfill(p), yPct);
            const usedBytesPolylineBF  = polyAt(p => usedFilter(p)  &&  isBackfill(p), yUsed);
            const totalBytesPolylineBF = polyAt(p => totalFilter(p) &&  isBackfill(p), yTotal);

            const hidden = usageHistoryHiddenSeries.get(dsId) || new Set(USAGE_HISTORY_DEFAULT_HIDDEN_SERIES);
            const hideStyle = s => hidden.has(s) ? ' style="display:none;"' : '';

            const thresholdLines = [];
            if (typeof warnPct === 'number' && warnPct > 0 && warnPct <= yMax) {
                const y = yFor(warnPct);
                thresholdLines.push(`<line class="chart-series-warn" x1="${padL}" y1="${y}" x2="${padL + plotW}" y2="${y}" stroke="var(--yellow)" stroke-width="1" stroke-dasharray="4 4" opacity="0.7"${hideStyle('warn')}/>`);
            }
            if (typeof critPct === 'number' && critPct > 0 && critPct <= yMax) {
                const y = yFor(critPct);
                thresholdLines.push(`<line class="chart-series-crit" x1="${padL}" y1="${y}" x2="${padL + plotW}" y2="${y}" stroke="var(--red)" stroke-width="1" stroke-dasharray="4 4" opacity="0.7"${hideStyle('crit')}/>`);
            }

            const dotHide = hideStyle('points');
            const backfillHide = hidden.has('backfill') ? ' style="display:none;"' : '';
            // Hover-targets live on the used-% line; the interactive HTML tooltip reads the full point from the cache.
            const dots = points.map(p => {
                if (typeof p.used_percent !== 'number') return '';
                const cx = xFor(p.ts).toFixed(2);
                const cy = yFor(p.used_percent).toFixed(2);
                if (isBackfill(p)) {
                    const hide = hidden.has('backfill') ? ' style="display:none;"' : dotHide;
                    return `<circle class="chart-series-points chart-series-backfill" cx="${cx}" cy="${cy}" r="2.5" fill="var(--text-dim)"${hide}/>`;
                }
                return `<circle class="chart-series-points" cx="${cx}" cy="${cy}" r="2.5" fill="var(--cyan)"${dotHide}/>`;
            }).join('');

            const clipId = `chart-clip-${String(dsId).replace(/[^a-zA-Z0-9_-]/g, '_')}`;
            let forecastBgHtml = '';
            let forecastFgHtml = '';
            if (activeForecast) {
                const fcHide = hideStyle('forecast');
                const clampX = x => Math.max(padL, Math.min(padL + plotW, x));
                const bFromX = clampX(xFor(activeForecast.basis.from_ts));
                const bToX = clampX(xFor(activeForecast.basis.to_ts));
                if (bToX > bFromX) {
                    forecastBgHtml += `<rect class="chart-series-forecast" x="${bFromX.toFixed(2)}" y="${padT}" width="${(bToX - bFromX).toFixed(2)}" height="${plotH}" fill="rgba(168,85,247,0.10)"${fcHide}/>`;
                    forecastBgHtml += `<line class="chart-series-forecast" x1="${bFromX.toFixed(2)}" y1="${padT}" x2="${bFromX.toFixed(2)}" y2="${padT + plotH}" stroke="rgba(168,85,247,0.45)" stroke-width="1" stroke-dasharray="3 3"${fcHide}/>`;
                    forecastBgHtml += `<line class="chart-series-forecast" x1="${bToX.toFixed(2)}" y1="${padT}" x2="${bToX.toFixed(2)}" y2="${padT + plotH}" stroke="rgba(168,85,247,0.45)" stroke-width="1" stroke-dasharray="3 3"${fcHide}/>`;
                }
                const nowX = clampX(xFor(activeForecast.anchor_ts));
                if (padL + plotW > nowX) {
                    forecastBgHtml += `<rect class="chart-series-forecast" x="${nowX.toFixed(2)}" y="${padT}" width="${(padL + plotW - nowX).toFixed(2)}" height="${plotH}" fill="rgba(6,182,212,0.035)"${fcHide}/>`;
                }

                const fitPts = (activeForecast.fit_line || [])
                    .map(p => `${xFor(p.ts).toFixed(2)},${yForBytes(p.used_bytes).toFixed(2)}`)
                    .join(' ');
                const fcUsedPts = activeForecast.series
                    .map(p => `${xFor(p.ts).toFixed(2)},${yForBytes(p.used_bytes).toFixed(2)}`)
                    .join(' ');
                const fcTotalPts = activeForecast.series
                    .filter(p => p.total_bytes > 0)
                    .map(p => `${xFor(p.ts).toFixed(2)},${yForBytes(p.total_bytes).toFixed(2)}`)
                    .join(' ');
                const fcPctPts = activeForecast.series
                    .map(p => `${xFor(p.ts).toFixed(2)},${yFor(p.used_percent).toFixed(2)}`)
                    .join(' ');

                const simEvents = (activeForecast.autoscaling_simulation && activeForecast.autoscaling_simulation.events) || [];
                const eventMarkers = simEvents.map(ev => {
                    const ex = xFor(ev.ts).toFixed(2);
                    const ey = yForBytes(ev.to_gb * 1e9).toFixed(2);
                    const col = ev.direction === 'up' ? 'var(--green)' : 'var(--yellow)';
                    return `<line class="chart-series-forecast" x1="${ex}" y1="${padT}" x2="${ex}" y2="${padT + plotH}" stroke="${col}" stroke-width="1" stroke-dasharray="2 3" opacity="0.45"${fcHide}/>`
                        + `<circle class="chart-series-forecast" cx="${ex}" cy="${ey}" r="3.2" fill="${col}"${fcHide}/>`;
                }).join('');

                const fcHideFor = (...seriesList) =>
                    seriesList.some(s => hidden.has(s)) ? ' style="display:none;"' : '';
                forecastFgHtml = `
                    <g clip-path="url(#${clipId})">
                        ${fitPts ? `<polyline class="chart-series-forecast" fill="none" stroke="rgba(192,132,252,0.75)" stroke-width="1.2" stroke-dasharray="2 3" points="${fitPts}"${fcHide}/>` : ''}
                        ${fcTotalPts ? `<polyline class="chart-series-forecast chart-series-total-bytes" fill="none" stroke="var(--text-dim)" stroke-width="1.3" stroke-dasharray="5 4" opacity="0.75" points="${fcTotalPts}"${fcHideFor('forecast', 'total-bytes')}/>` : ''}
                        ${fcUsedPts ? `<polyline class="chart-series-forecast chart-series-used-bytes" fill="none" stroke="var(--purple)" stroke-width="1.8" stroke-dasharray="6 4" opacity="0.9" points="${fcUsedPts}"${fcHideFor('forecast', 'used-bytes')}/>` : ''}
                        ${fcPctPts ? `<polyline class="chart-series-forecast chart-series-percent" fill="none" stroke="var(--cyan)" stroke-width="1.6" stroke-dasharray="6 4" opacity="0.85" points="${fcPctPts}"${fcHideFor('forecast', 'percent')}/>` : ''}
                        ${eventMarkers}
                    </g>
                    <line class="chart-series-forecast" x1="${nowX.toFixed(2)}" y1="${padT}" x2="${nowX.toFixed(2)}" y2="${padT + plotH}" stroke="rgba(255,255,255,0.4)" stroke-width="1" stroke-dasharray="3 3"${fcHide}/>
                    <text class="chart-series-forecast" x="${(nowX + 4).toFixed(2)}" y="${padT + 10}" fill="var(--text-dim)" font-size="10"${fcHide}>Now</text>
                `;
            }

            const dsIdAttr = escHtml(JSON.stringify(dsId));
            return `
            <div class="chart-wrap" data-ds-id='${dsIdAttr}' data-vb-w="${vbW}" data-t-min="${tMin}" data-t-max="${tMax}" data-hist-t-max="${histTMax}" data-pad-l="${padL}" data-pad-t="${padT}" data-plot-w="${plotW}" data-plot-h="${plotH}" data-bytes-scale="${bytesScale}" data-bytes-unit="${bytesUnit}">
                <svg viewBox="0 0 ${vbW} ${vbH}" preserveAspectRatio="none" width="100%" role="img" aria-label="Storage usage history chart">
                    <defs>
                        <clipPath id="${clipId}">
                            <rect x="${padL}" y="${padT}" width="${plotW}" height="${plotH}"/>
                        </clipPath>
                    </defs>
                    <rect x="${padL}" y="${padT}" width="${plotW}" height="${plotH}" fill="rgba(255,255,255,0.02)" stroke="rgba(255,255,255,0.08)"/>
                    ${forecastBgHtml}
                    ${gridlines.join('')}
                    ${xTicks.join('')}
                    ${thresholdLines.join('')}
                    <polyline class="chart-series-total-bytes chart-series-backfill" fill="none" stroke="var(--text-dim)" stroke-width="1" stroke-dasharray="4 4" opacity="0.5" points="${totalBytesPolylineBF}"${backfillHide}/>
                    <polyline class="chart-series-used-bytes chart-series-backfill" fill="none" stroke="var(--purple)" stroke-width="1.5" stroke-dasharray="4 4" opacity="0.7" points="${usedBytesPolylineBF}"${backfillHide}/>
                    <polyline class="chart-series-percent chart-series-backfill" fill="none" stroke="var(--cyan)" stroke-width="1.5" stroke-dasharray="4 4" opacity="0.7" points="${percentPolylineBF}"${backfillHide}/>
                    <polyline class="chart-series-total-bytes" fill="none" stroke="var(--text-dim)" stroke-width="1" stroke-dasharray="2 4" opacity="0.5" points="${totalBytesPolyline}"${hideStyle('total-bytes')}/>
                    <polyline class="chart-series-used-bytes" fill="none" stroke="var(--purple)" stroke-width="1.5" points="${usedBytesPolyline}"${hideStyle('used-bytes')}/>
                    <polyline class="chart-series-percent" fill="none" stroke="var(--cyan)" stroke-width="1.5" points="${percentPolyline}"${hideStyle('percent')}/>
                    ${dots}
                    ${forecastFgHtml}
                    <line class="chart-crosshair" x1="0" y1="${padT}" x2="0" y2="${padT + plotH}" stroke="rgba(255,255,255,0.25)" stroke-width="1" stroke-dasharray="2 3" style="display:none;pointer-events:none;"/>
                    <rect class="chart-zoom-rect" x="0" y="${padT}" width="0" height="${plotH}" fill="rgba(100,200,255,0.12)" stroke="rgba(100,200,255,0.5)" stroke-width="1" style="display:none;pointer-events:none;"/>
                </svg>
                <div class="chart-tooltip" aria-hidden="true"></div>
            </div>`;
        }

        function formatChartTimestamp(ts, spanSeconds) {
            const d = new Date(ts * 1000);
            if (spanSeconds <= 2 * 86400) {
                return d.toLocaleTimeString('de-DE', { hour: '2-digit', minute: '2-digit' });
            }
            if (spanSeconds <= 60 * 86400) {
                return d.toLocaleDateString('de-DE', { day: '2-digit', month: '2-digit' });
            }
            return d.toLocaleDateString('de-DE', { month: '2-digit', year: '2-digit' });
        }

        async function loadAll() {
            const content = document.getElementById('content');

            // Only show full-screen loader when there is nothing to display yet
            if (!currentDatastores.length) {
                content.innerHTML = `<div class="loading"><div class="spinner"></div>Loading datastores...</div>`;
            }

            try {
                const rescaleRange = document.getElementById('rescaleRange').value;
                const [datastoreResult, stats] = await Promise.all([
                    fetchJsonWithMeta(`/api/datastores?rescale_range=${rescaleRange}`),
                    fetch('/api/platform-stats').then(r => r.json())
                ]);
                const sourceErrors = sourceErrorsFromResponse(datastoreResult.response);
                const datastores = mergeDatastoresAfterPartialRefresh(
                    datastoreResult.data, currentDatastores, sourceErrors,
                );

                currentPlatformStats = stats;
                renderPlatformStats(stats);

                currentDatastores = datastores;
                renderDatastoreGrid();

                saveStateToCache(currentDatastores, stats);
                hideCachedBanner();
                if (sourceErrors.length) {
                    showSourceErrorBanner(sourceErrors);
                } else {
                    hideRefreshErrorBanner();
                }

                document.getElementById('lastUpdated').textContent =
                    'Updated ' + new Date().toLocaleTimeString('de-DE') + ' (full)';

                refreshOpenUsageHistoryPanels();

            } catch (e) {
                showRefreshError(e.message);
            }
        }

        /**
         * Lightweight refresh — only fetches frequently-changing data
         * (metrics, health, GC/verification timestamps, alerting).
         * Skips rescale-log and live backup-inventory calls.
         * Static fields (prune config, autoscaling, rescale-log, platform stats)
         * are kept from the last full load.
         */
        async function loadLight() {
            const spinner = document.getElementById('lightSpinner');
            if (spinner) spinner.classList.add('active');
            try {
                const datastoreResult = await fetchJsonWithMeta('/api/datastores/metrics');
                const sourceErrors = sourceErrorsFromResponse(datastoreResult.response);
                const datastores = datastoreResult.data;
                if (currentDatastores && currentDatastores.length) {
                    const byId = Object.fromEntries(datastores.map(d => [d.id, d]));
                    currentDatastores = currentDatastores.map(full => {
                        const light = byId[full.id];
                        if (!light) return full;
                        return {
                            ...full,
                            size_gb: light.size_gb !== undefined ? light.size_gb : full.size_gb,
                            health: light.health,
                            issues: light.issues,
                            metrics: light.metrics,
                            autoscaling: light.autoscaling ? { ...full.autoscaling, ...light.autoscaling } : full.autoscaling,
                            gc: light.gc,
                            verification: light.verification,
                            replication: { ...full.replication, ...light.replication },
                            alerting: light.alerting,
                        };
                    });
                } else {
                    currentDatastores = datastores;
                }
                renderDatastoreGrid();
                saveStateToCache(currentDatastores, currentPlatformStats);
                if (sourceErrors.length) {
                    showSourceErrorBanner(sourceErrors);
                } else {
                    hideRefreshErrorBanner();
                }
                document.getElementById('lastUpdated').textContent =
                    'Updated ' + new Date().toLocaleTimeString('de-DE') + ' (light)';
                refreshOpenUsageHistoryPanels();
            } catch (e) {
                showRefreshErrorBanner(e.message);
            } finally {
                if (spinner) spinner.classList.remove('active');
            }
        }

        function getRefreshMs() {
            return parseInt(document.getElementById('refreshInterval').value) * 1000;
        }

        function updateRefreshInterval() {
            if (refreshTimer) {
                clearInterval(refreshTimer);
                refreshTimer = setInterval(loadLight, getRefreshMs());
            }
        }

        // Auto-refresh toggle
        document.getElementById('autoRefresh').addEventListener('change', function() {
            if (this.checked) {
                refreshTimer = setInterval(loadLight, getRefreshMs());
            } else {
                clearInterval(refreshTimer);
                refreshTimer = null;
            }
        });

        initPlatformOverview();

        // Initial load – show cached state immediately, then attempt live refresh
        (function() {
            const cached = loadStateFromCache();
            if (cached && Array.isArray(cached.datastores) && cached.datastores.length) {
                currentDatastores = cached.datastores;
                currentPlatformStats = cached.stats || null;
                renderPlatformStats(currentPlatformStats);
                renderDatastoreGrid();
                showCachedBanner(cached.timestamp);
            }
        })();
        loadAll();
        initWebuiInfo();
        startStatusBannerPolling();

        // ── Modal helpers ──────────────────────────────────────────────────────
        function openModal(id) {
            document.getElementById(id).style.display = 'flex';
        }

        function closeModal(id) {
            document.getElementById(id).style.display = 'none';
        }

        document.addEventListener('keydown', function(e) {
            if (e.key === 'Escape') {
                ['settingsModal', 'testModal', 'logModal', 'errorModal', 'statusFeedModal', 'autoscalingModal'].forEach(closeModal);
            }
        });

        function switchTab(panelId, btn) {
            const modal = btn.closest('.modal-box');
            modal.querySelectorAll('.tab-panel').forEach(p => p.classList.remove('active'));
            modal.querySelectorAll('.tab-btn').forEach(b => b.classList.remove('active'));
            document.getElementById(panelId).classList.add('active');
            btn.classList.add('active');
        }

        // ── WebUI info (read-only flag) ─────────────────────────────────────────
        async function initWebuiInfo() {
            try {
                const info = await fetchJson('/api/webui/info');
                _webuiAlertingPath = info.alerting_path || null;
                _webuiPythonExec = info.python_executable || null;
                _isDocker = info.is_docker || false;
                _webuiVersion = info.version || 'unknown';
                if (info.read_only) {
                    document.getElementById('readOnlyBadge').style.display = '';
                    document.getElementById('saveConfigBtn').disabled = true;
                    document.getElementById('btnLiveTest').disabled = true;
                    document.getElementById('btnPingTest').disabled = true;
                }
                if (info.version && info.version !== "unknown") {
                    checkForUpdates(info.version);
                }
            } catch (_) { /* ignore */ }
        }

        async function checkForUpdates(currentVersion) {
            try {
                const isPreRelease = currentVersion.includes('-') || currentVersion.includes('beta') || currentVersion.includes('alpha') || currentVersion.includes('rc');
                const url = isPreRelease 
                    ? 'https://api.github.com/repos/maschkef/PBS_monitor/releases'
                    : 'https://api.github.com/repos/maschkef/PBS_monitor/releases/latest';
                
                const response = await fetch(url);
                if (!response.ok) return;
                
                const data = await response.json();
                let latestRelease = Array.isArray(data) ? data[0] : data;
                
                if (!latestRelease || !latestRelease.tag_name) return;
                
                let latestVersion = latestRelease.tag_name;
                
                // Compare versions
                if (compareSemver(latestVersion, currentVersion) > 0) {
                    const badge = document.getElementById('updateBadge');
                    const vSpan = document.getElementById('updateVersion');
                    vSpan.textContent = latestVersion;
                    badge.href = latestRelease.html_url;
                    badge.style.display = '';
                }
            } catch (_) { /* ignore */ }
        }

        function renderAboutTab() {
            const verEl = document.getElementById('about-version');
            const envEl = document.getElementById('about-env-badge');
            if (verEl) verEl.textContent = _webuiVersion !== 'unknown' ? _webuiVersion : '—';
            if (envEl) envEl.textContent = _isDocker ? 'Docker' : 'Native';
        }

        async function checkForUpdatesManual() {
            const statusEl = document.getElementById('about-update-status');
            if (!statusEl) return;
            statusEl.textContent = 'Checking…';
            statusEl.style.color = 'var(--text-dim)';
            if (_webuiVersion === 'unknown') {
                statusEl.textContent = 'Version unknown — cannot check for updates.';
                return;
            }
            try {
                const isPreRelease = _webuiVersion.includes('-') || _webuiVersion.includes('beta') || _webuiVersion.includes('alpha') || _webuiVersion.includes('rc');
                const url = isPreRelease
                    ? 'https://api.github.com/repos/maschkef/PBS_monitor/releases'
                    : 'https://api.github.com/repos/maschkef/PBS_monitor/releases/latest';
                const response = await fetch(url);
                if (!response.ok) { statusEl.textContent = 'Could not reach GitHub.'; return; }
                const data = await response.json();
                const latestRelease = Array.isArray(data) ? data[0] : data;
                if (!latestRelease || !latestRelease.tag_name) { statusEl.textContent = 'No release data found.'; return; }
                const latestVersion = latestRelease.tag_name;
                if (compareSemver(latestVersion, _webuiVersion) > 0) {
                    statusEl.innerHTML = `Update available: <a href="${escHtml(latestRelease.html_url)}" target="_blank" rel="noopener" style="color:var(--cyan)">${escHtml(latestVersion)}</a>`;
                    statusEl.style.color = 'var(--yellow,#e5c07b)';
                } else {
                    statusEl.textContent = `Up to date (latest: ${latestVersion})`;
                    statusEl.style.color = 'var(--green,#98c379)';
                }
            } catch (_) {
                statusEl.textContent = 'Update check failed.';
            }
        }

        function compareSemver(a, b) {
            a = a.replace(/^v/, '');
            b = b.replace(/^v/, '');
            const [aVer, aPre] = a.split('-');
            const [bVer, bPre] = b.split('-');
            const aParts = aVer.split('.').map(Number);
            const bParts = bVer.split('.').map(Number);
            for (let i = 0; i < Math.max(aParts.length, bParts.length); i++) {
                const aVal = aParts[i] || 0;
                const bVal = bParts[i] || 0;
                if (aVal > bVal) return 1;
                if (aVal < bVal) return -1;
            }
            if (!aPre && bPre) return 1;
            if (aPre && !bPre) return -1;
            if (aPre && bPre) return aPre > bPre ? 1 : (aPre < bPre ? -1 : 0);
            return 0;
        }

        // ── Alerting config ────────────────────────────────────────────────────
        async function openTestModal() {
            openModal('testModal');
            updateTestPrioLabel();
        }

        // ── Notification Log ───────────────────────────────────────────────────
        let _logEntries = [];
        let _sources = [];
        let _sourceEnvStatus = {};
        let _sourcesDirty = false;
        let _sourcesReadOnly = false;

        let _syncLinks = [];
        let _syncLinksDirty = false;
        let _syncLinksReadOnly = false;
        let _lastSyncLinksPreview = null;
        let _syncLinksAutoLoaded = false;

        async function openLogModal() {
            openModal('logModal');
            document.getElementById('logModalCount').textContent = 'Loading…';
            document.getElementById('logModalEmpty').style.display = 'none';
            document.getElementById('logModalError').style.display = 'none';
            document.getElementById('logModalTable').innerHTML = '';
            try {
                const data = await fetchJson('/api/alerting/notification-log');
                renderLogModal(data.entries || []);
            } catch (e) {
                document.getElementById('logModalCount').textContent = '';
                const errEl = document.getElementById('logModalError');
                errEl.textContent = 'Failed to load log: ' + (e.message || e);
                errEl.style.display = '';
            }
        }

        function renderLogModal(entries) {
            _logEntries = entries;
            const countEl = document.getElementById('logModalCount');
            const tbody = document.getElementById('logModalTable');
            const emptyEl = document.getElementById('logModalEmpty');
            tbody.innerHTML = '';
            if (!entries.length) {
                countEl.textContent = '0 entries';
                emptyEl.style.display = '';
                return;
            }
            countEl.textContent = entries.length + ' entr' + (entries.length === 1 ? 'y' : 'ies') + ' (newest first)';
            emptyEl.style.display = 'none';
            const prioColor = p => p >= 5 ? 'var(--red,#e06c75)' : p >= 4 ? 'var(--yellow,#e5c07b)' : 'var(--text-dim)';
            const srcLabel = s => s === 'webui-test' ? 'test' : s || '—';
            // newest-first
            const sorted = [...entries].reverse();
            for (const e of sorted) {
                const tr = document.createElement('tr');
                tr.style.borderBottom = '1px solid var(--border)';
                tr.innerHTML = `
                  <td style="padding:0.3rem 0.5rem;white-space:nowrap;color:var(--text-dim)">${formatDate(e.timestamp)}</td>
                  <td style="padding:0.3rem 0.5rem;white-space:nowrap">${escHtml(srcLabel(e.source))}</td>
                  <td style="padding:0.3rem 0.5rem;color:${prioColor(e.priority)};font-weight:600;white-space:nowrap">${e.priority ?? '—'}</td>
                  <td style="padding:0.3rem 0.5rem">${escHtml(e.title || '—')}</td>
                  <td style="padding:0.3rem 0.5rem;color:var(--text-dim);max-width:28rem;white-space:pre-wrap;word-break:break-word">${escHtml(e.message || '—')}</td>
                  <td style="padding:0.3rem 0.5rem;white-space:nowrap;color:var(--text-dim)">${escHtml(e.datastore_name || '—')}</td>
                  <td style="padding:0.3rem 0.2rem;white-space:nowrap"><button class="btn" style="padding:0.15rem 0.4rem;font-size:0.75rem;border-color:var(--red,#e06c75);color:var(--red,#e06c75)" onclick='deleteLogEntry(${jsonAttr(e.timestamp)})' title="Delete this entry">✕</button></td>`;
                tbody.appendChild(tr);
            }
        }

        async function clearNotificationLog() {
            if (!confirm('Clear all notification log entries?')) return;
            try {
                const res = await fetchWrite('/api/alerting/notification-log', { method: 'DELETE' });
                const data = await res.json();
                if (data.ok) {
                    renderLogModal([]);
                } else {
                    alert('Failed to clear log: ' + (data.error || 'Unknown error'));
                }
            } catch (e) {
                alert('Failed to clear log: ' + (e.message || e));
            }
        }

        async function deleteLogEntry(timestamp) {
            try {
                const res = await fetchWrite('/api/alerting/notification-log/entry', {
                    method: 'DELETE',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ timestamp }),
                });
                const data = await res.json();
                if (data.ok) {
                    renderLogModal(_logEntries.filter(e => e.timestamp !== timestamp));
                } else {
                    alert('Failed to delete entry: ' + (data.error || 'Unknown error'));
                }
            } catch (e) {
                alert('Failed to delete entry: ' + (e.message || e));
            }
        }

        function escHtml(str) {
            return String(str ?? '').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;');
        }

        // Serialize an object to JSON safe for single-quote-delimited onclick attributes.
        // Encodes &, <, > in addition to ' so that embedded HTML tags cannot break
        // out of the attribute or mislead the HTML parser.
        function jsonAttr(obj) {
            return JSON.stringify(obj)
                .replace(/&/g, '&amp;')
                .replace(/'/g, '&apos;')
                .replace(/</g, '&lt;')
                .replace(/>/g, '&gt;');
        }

        async function loadConfig() {
            try {
                const res = await fetchJson('/api/alerting/config');
                const c = res.config;
                _ntfyUrl = c.ntfy_url || null;
                document.getElementById('cfg-ntfy_url').value = c.ntfy_url || '';
                document.getElementById('cfg-ntfy_topic').value = c.ntfy_topic || '';
                document.getElementById('cfg-heartbeat_url').value = c.heartbeat_url || '';
                document.getElementById('cfg-heartbeat_fail_url').value = c.heartbeat_fail_url || '';
                // Never pre-fill the token field with the sentinel — keep it empty and
                // show a hint instead. The server will preserve the existing token when
                // the field is submitted empty.
                const tokenField = document.getElementById('cfg-ntfy_token');
                const tokenHint = document.getElementById('cfg-ntfy_token_hint');
                tokenField.value = '';
                tokenField.placeholder = c.ntfy_token_set ? '(configured — leave blank to keep, type to replace)' : 'empty = no token';
                if (tokenHint) tokenHint.style.display = c.ntfy_token_set ? '' : 'none';
                document.getElementById('cfg-cooldown').value = c.alert_cooldown_minutes ?? 60;
                document.getElementById('cfg-daemon-interval').value = Math.round((c.daemon_interval_seconds ?? 1800) / 60);

                _notifPriorities = c.notification_priorities || { warning: 4, critical: 5 };
                document.getElementById('cfg-prio-warning').value = _notifPriorities.warning ?? 4;
                document.getElementById('cfg-prio-critical').value = _notifPriorities.critical ?? 5;
                const perAlert = (_notifPriorities.per_alert) || {};
                [
                    'gc_failed','gc_never_ran','gc_overdue',
                    'verification_failed','verification_never_ran','verification_overdue',
                    'storage_warning','storage_critical',
                    'missed_backup_window','missed_backup_interval','snapshots_unexpectedly_removed','all_backups_gone','datastore_missing',
                    'replication_stale','replication_never_synced','immutable_disable_pending',
                    'host_offline','api_unreachable','api_unhealthy','monitoring_api_error',
                    'heartbeat_failed','ntfy_delivery_failed',
                    'push_sync_missed','push_group_missing','push_sync_failed',
                ].forEach(key => {
                    const el = document.getElementById('cfg-prio-alert-' + key);
                    if (el) el.value = (perAlert[key] != null) ? String(perAlert[key]) : '';
                });

                const t = c.thresholds || {};
                document.getElementById('cfg-thr-warn').value = t.storage_warn_percent ?? 80;
                document.getElementById('cfg-thr-crit').value = t.storage_crit_percent ?? 90;
                document.getElementById('cfg-thr-gc').value = t.gc_max_age_hours ?? 36;
                document.getElementById('cfg-thr-verify').value = t.verification_max_age_days ?? 14;
                document.getElementById('cfg-thr-replication-mult').value = t.replication_stale_multiplier ?? 2.0;
                document.getElementById('cfg-thr-replication-grace').value = t.replication_stale_grace_minutes ?? 30;

                const qh = c.quiet_hours || {};
                document.getElementById('cfg-qh-enabled').value = qh.enabled ? 'true' : 'false';
                document.getElementById('cfg-qh-start').value = qh.start || '22:00';
                document.getElementById('cfg-qh-end').value = qh.end || '07:00';
                document.getElementById('cfg-qh-prio').value = qh.min_priority ?? 4;

                const sl = c.schedule_learning || {};
                document.getElementById('cfg-sl-enabled').value = sl.enabled === false ? 'false' : 'true';
                document.getElementById('cfg-sl-tz').value = sl.timezone || 'local';
                document.getElementById('cfg-sl-history').value = sl.history_window_days ?? 60;
                document.getElementById('cfg-sl-minocc').value = sl.min_occurrences ?? 2;
                document.getElementById('cfg-sl-tolerance').value = sl.time_tolerance_minutes ?? 30;
                document.getElementById('cfg-sl-grace').value = sl.due_grace_minutes ?? 30;
                document.getElementById('cfg-sl-stale').value = sl.stale_after_days ?? 8;
                document.getElementById('cfg-sl-retention').value = sl.snapshot_retention_count ?? 50;
                document.getElementById('cfg-sl-observed-max').value = sl.observed_snapshot_history_max ?? 1000;
                document.getElementById('cfg-sl-downgrade').value = sl.downgrade_when_offschedule === false ? 'false' : 'true';

                const sh = c.storage_history || {};
                document.getElementById('cfg-sh-raw').value = sh.raw_retention_days ?? 7;
                document.getElementById('cfg-sh-hourly').value = sh.hourly_retention_days ?? 30;
                document.getElementById('cfg-sh-sixhour').value = sh.sixhour_retention_days ?? 90;
                document.getElementById('cfg-sh-daily').value = sh.daily_retention_days == null ? '' : sh.daily_retention_days;
                document.getElementById('cfg-sh-interval').value = sh.min_sample_interval_seconds ?? 300;
                document.getElementById('cfg-sh-rescale-max').value = sh.rescale_history_max_entries ?? 1000;

                const sf = c.status_feed || {};
                document.getElementById('cfg-sf-enabled').value = sf.enabled === false ? 'false' : 'true';
                document.getElementById('cfg-sf-url').value = sf.url || '';
                document.getElementById('cfg-sf-cache-minutes').value = sf.cache_minutes ?? 10;
                document.getElementById('cfg-sf-lookback-minutes').value = sf.lookback_minutes ?? 120;
                document.getElementById('cfg-sf-default-host').value = sf.default_host || '';
                renderHostOverridesTable(c.host_overrides || []);

                window._alertingConfig = {
                    __loaded: true,
                    status_feed: {
                        default_host: sf.default_host || '',
                    },
                    host_overrides: Array.isArray(c.host_overrides) ? c.host_overrides.slice() : [],
                };

                if (res.read_only) {
                    document.getElementById('saveConfigBtn').disabled = true;
                    document.querySelectorAll('#settingsModal input, #settingsModal select')
                        .forEach(el => el.disabled = true);
                }

                renderSources(c.sources || [], res.source_env_status || {}, res.read_only);
                _sourcesDirty = false;

                renderSyncLinks(c.sync_links || [], res.read_only);
                _syncLinksDirty = false;
                _syncLinksAutoLoaded = false;
                _lastSyncLinksPreview = null;
                renderSyncLinksOverview(null);

                updatePerAlertDefaultLabels();
                setSettingsMsg('');
            } catch (e) {
                setSettingsMsg('Error loading config: ' + e.message, 'error');
            }
        }

        // ── Sources editor ─────────────────────────────────────────────────────
        function _sourceTypeLabel(type) {
            return type === 'remote_backups' ? 'Cloud' : 'PBS';
        }

        function renderSources(sources, envStatus, readOnly) {
            _sources = Array.isArray(sources) ? sources : [];
            _sourceEnvStatus = envStatus || {};
            _sourcesReadOnly = !!readOnly;
            const list = document.getElementById('sourcesList');
            if (!list) return;
            list.innerHTML = '';
            const empty = document.getElementById('sourcesEmpty');
            if (empty) empty.style.display = _sources.length ? 'none' : 'block';
            _sources.forEach(source => list.appendChild(createSourceEditor(source, false)));
            const addCloud = document.getElementById('addCloudSourceBtn');
            const addPbs = document.getElementById('addPbsSourceBtn');
            if (addCloud) addCloud.disabled = _sourcesReadOnly;
            if (addPbs) addPbs.disabled = _sourcesReadOnly;
        }

        function createSourceEditor(source, isNew) {
            const tpl = document.getElementById('sourceEditorTemplate');
            const clone = tpl.content.cloneNode(true);
            const root = clone.querySelector('.source-editor');
            const persistedId = (source && source.id) || '';
            root.dataset.sourceId = persistedId || 'new';

            const idInput = root.querySelector('.src-id');
            idInput.value = persistedId;
            if (!isNew) {
                idInput.readOnly = true;
                idInput.title = 'Source ID cannot be changed after saving.';
            }

            const typeSelect = root.querySelector('.src-type');
            typeSelect.value = (source && source.type) || 'pbs';
            typeSelect.addEventListener('change', () => {
                _toggleSourceFields(root);
                _sourcesDirty = true;
            });
            _toggleSourceFields(root);

            if (isNew && typeSelect.value === 'pbs') {
                root.querySelector('.src-node').value = 'localhost';
            }

            if (source) {
                if (source.type === 'remote_backups') {
                    root.querySelector('.src-api_base').value = source.api_base || '';
                    root.querySelector('.src-api_key_env').value = source.api_key_env || 'API_KEY';
                } else if (source.type === 'pbs') {
                    root.querySelector('.src-label').value = source.label || '';
                    root.querySelector('.src-base_url').value = source.base_url || '';
                    root.querySelector('.src-node').value = source.node || '';
                    root.querySelector('.src-token_env').value = source.token_env || '';
                    root.querySelector('.src-verify_tls').checked = source.verify_tls !== false;
                    root.querySelector('.src-fingerprint').value = source.fingerprint || '';
                    root.querySelector('.src-datastores').value = (source.datastores || []).join(', ');
                    root.querySelector('.src-timezone').value = source.timezone || '';
                }
            } else {
                root.querySelector('.src-api_key_env').value = 'API_KEY';
                root.querySelector('.src-verify_tls').checked = true;
            }

            const statusSpan = root.querySelector('.source-env-status');
            if (persistedId && _sourceEnvStatus[persistedId]) {
                const s = _sourceEnvStatus[persistedId];
                statusSpan.textContent = s.is_set ? `✓ ${s.env_name} set` : `✗ ${s.env_name} not set`;
                statusSpan.classList.add(s.is_set ? 'set' : 'unset');
            } else if (isNew) {
                statusSpan.textContent = 'unsaved';
            } else {
                statusSpan.textContent = '';
            }

            const idSpan = root.querySelector('.source-id');
            idSpan.textContent = persistedId || '(new source)';
            root.querySelector('.source-type-badge').textContent = _sourceTypeLabel(typeSelect.value);

            const delBtn = root.querySelector('.source-delete-btn');
            delBtn.addEventListener('click', () => removeSourceCard(delBtn));

            const testBtn = root.querySelector('.source-test-btn');
            testBtn.addEventListener('click', () => runSourceConnectionTest(root, testBtn));

            root.querySelectorAll('input, select').forEach(el => {
                el.addEventListener('input', () => { _sourcesDirty = true; });
                el.addEventListener('change', () => { _sourcesDirty = true; });
            });

            if (_sourcesReadOnly) {
                root.querySelector('.source-fieldset').disabled = true;
                delBtn.disabled = true;
                testBtn.disabled = true;
            }

            return root;
        }

        function _toggleSourceFields(root) {
            const type = root.querySelector('.src-type').value;
            const isCloud = type === 'remote_backups';
            root.querySelector('.src-cloud-fields').style.display = isCloud ? '' : 'none';
            root.querySelector('.src-pbs-fields').style.display = isCloud ? 'none' : '';
            root.querySelector('.source-type-badge').textContent = _sourceTypeLabel(type);
        }

        function addSource(type) {
            if (_sourcesReadOnly) return;
            const list = document.getElementById('sourcesList');
            const empty = document.getElementById('sourcesEmpty');
            if (empty) empty.style.display = 'none';
            list.appendChild(createSourceEditor({ type }, true));
            _sourcesDirty = true;
        }

        function removeSourceCard(btn) {
            if (_sourcesReadOnly) return;
            const root = btn.closest('.source-editor');
            const id = root.querySelector('.src-id').value.trim() || 'this source';
            // Warn if any configured push link references datastores from this source.
            const linkRefs = _syncLinks
                .filter(l => _syncLinkReferencesSource(l, id))
                .map(l => l.name || l.id);
            let warning = '';
            if (linkRefs.length) {
                warning = `\n\n⚠ The following push links reference datastores from this source and will become broken references:\n  • ${linkRefs.join('\n  • ')}`;
            }
            if (!confirm(`Remove source '${id}'?${warning}`)) return;
            root.remove();
            _sourcesDirty = true;
            const list = document.getElementById('sourcesList');
            const empty = document.getElementById('sourcesEmpty');
            if (empty && !list.children.length) empty.style.display = 'block';
        }

        function _syncLinkReferencesSource(link, sourceId) {
            // A datastore ID originates from a source when its source_id matches
            // (currentDatastores carries source_id); use currentDatastores to
            // resolve both source_datastore_id and target_datastore_id.
            if (!link || !sourceId) return false;
            const bySource = new Set(
                (currentDatastores || [])
                    .filter(ds => String(ds.source_id || '') === String(sourceId))
                    .map(ds => String(ds.id || ''))
            );
            const src = String(link.source_datastore_id || '');
            const tgt = String(link.target_datastore_id || '');
            return bySource.has(src) || bySource.has(tgt);
        }

        function _collectSingleSource(row, index) {
            const id = row.querySelector('.src-id').value.trim();
            const type = row.querySelector('.src-type').value;
            if (!id) throw new Error(`Source ${index + 1}: ID is required.`);
            if (!/^[a-z0-9][a-z0-9-]*$/.test(id)) {
                throw new Error(`Source '${id}': ID may only contain lower-case letters, numbers and dashes.`);
            }

            if (type === 'remote_backups') {
                const api_base = row.querySelector('.src-api_base').value.trim();
                const api_key_env = row.querySelector('.src-api_key_env').value.trim();
                if (!api_base) throw new Error(`Source '${id}': API Base URL is required.`);
                if (!api_key_env) throw new Error(`Source '${id}': API Key environment variable is required.`);
                if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(api_key_env)) {
                    throw new Error(`Source '${id}': API Key environment variable must be a valid env-var name.`);
                }
                _validateSourceUrl(api_base, `Source '${id}' API Base URL`);
                return { id, type, api_base, api_key_env };
            } else if (type === 'pbs') {
                const base_url = row.querySelector('.src-base_url').value.trim();
                const node = row.querySelector('.src-node').value.trim();
                const token_env = row.querySelector('.src-token_env').value.trim();
                const verify_tls = row.querySelector('.src-verify_tls').checked;
                const fingerprint = row.querySelector('.src-fingerprint').value.trim();
                const datastoresRaw = row.querySelector('.src-datastores').value;
                const label = row.querySelector('.src-label').value.trim();
                if (!base_url) throw new Error(`Source '${id}': Base URL is required.`);
                if (!node) throw new Error(`Source '${id}': Node name is required.`);
                if (node.includes('.') || node.includes('://') || node.includes('/')) {
                    throw new Error(`Source '${id}': Node name must be a short hostname, not an FQDN or URL.`);
                }
                if (!token_env) throw new Error(`Source '${id}': Token environment variable is required.`);
                if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(token_env)) {
                    throw new Error(`Source '${id}': Token environment variable must be a valid env-var name.`);
                }
                _validateSourceUrl(base_url, `Source '${id}' Base URL`);
                if (!verify_tls && !fingerprint) {
                    throw new Error(`Source '${id}': TLS verification disabled requires a fingerprint.`);
                }
                const datastores = datastoresRaw.split(',').map(s => s.trim()).filter(Boolean);
                const timezone = row.querySelector('.src-timezone').value.trim();
                const obj = { id, type, base_url, node, token_env, verify_tls, datastores };
                if (label) obj.label = label;
                if (fingerprint) obj.fingerprint = fingerprint;
                if (timezone) obj.timezone = timezone;
                return obj;
            }
            throw new Error(`Source '${id}': unsupported type '${type}'.`);
        }

        function collectSources() {
            const rows = document.querySelectorAll('#sourcesList .source-editor');
            const out = [];
            const ids = new Set();
            rows.forEach((row, idx) => {
                const entry = _collectSingleSource(row, idx);
                if (ids.has(entry.id)) throw new Error(`Duplicate source ID '${entry.id}'.`);
                ids.add(entry.id);
                out.push(entry);
            });
            return out;
        }

        function _validateSourceUrl(url, label) {
            try {
                const u = new URL(url);
                if (u.protocol !== 'http:' && u.protocol !== 'https:') throw new Error();
                if (!u.hostname) throw new Error();
                if (u.username || u.password) throw new Error();
            } catch (_) {
                throw new Error(`${label} must be a valid http(s) URL without credentials.`);
            }
        }

        // ── Push Links editor (Phase 5) ────────────────────────────────────────
        const SYNC_LINK_SCHEDULE_KINDS = ['daily', 'weekly', 'interval'];
        const SYNC_LINK_STATUS_LABELS = {
            ok: 'OK',
            pending: 'Pending',
            behind: 'Behind',
            paused_source_unavailable: 'Paused (source unavailable)',
            paused_target_unavailable: 'Paused (target unavailable)',
            broken_reference: 'Broken reference',
            disabled: 'Disabled',
        };
        const SYNC_LINK_STATUS_CLASS = {
            ok: 'ok',
            pending: 'pending-push',
            behind: 'behind',
            paused_source_unavailable: 'paused',
            paused_target_unavailable: 'paused',
            broken_reference: 'broken_reference',
            disabled: 'disabled',
        };
        const SYNC_GROUP_STATUS_LABELS = {
            synced: 'Synced',
            pending_push: 'Pending push',
            behind: 'Behind',
            missing_group: 'Missing',
        };
        const SYNC_GROUP_STATUS_CLASS = {
            synced: 'synced',
            pending_push: 'pending-push',
            behind: 'behind',
            missing_group: 'missing',
        };

        function _datastoreOptions(selectedId) {
            const items = (currentDatastores || []).map(ds => {
                const id = String(ds.id ?? '');
                const name = ds.name || id;
                const label = name && name !== id ? `${name} (${id})` : id;
                const sel = id === String(selectedId || '') ? ' selected' : '';
                return `<option value="${escHtml(id)}"${sel}>${escHtml(label)}</option>`;
            }).join('');
            const placeholderSel = !selectedId ? ' selected' : '';
            return `<option value=""${placeholderSel} disabled>— Select datastore —</option>${items}`;
        }

        function _syncLinkDatastoreType(dsId) {
            if (!dsId) return '';
            const ds = (currentDatastores || []).find(d => String(d.id ?? '') === String(dsId));
            return ds ? (ds.source_type || '') : '';
        }

        function _syncLinkTargetImmutable(dsId) {
            if (!dsId) return false;
            const ds = (currentDatastores || []).find(d => String(d.id ?? '') === String(dsId));
            return !!(ds && ds.immutable_backup && ds.immutable_backup.enabled);
        }

        function renderSyncLinks(links, readOnly) {
            _syncLinks = Array.isArray(links) ? links : [];
            _syncLinksReadOnly = !!readOnly;
            const list = document.getElementById('syncLinksList');
            if (!list) return;
            list.innerHTML = '';
            _syncLinks.forEach(link => list.appendChild(createSyncLinkEditor(link, false)));
            const empty = document.getElementById('syncLinksEmpty');
            if (empty) empty.style.display = _syncLinks.length ? 'none' : 'block';
            const addBtn = document.getElementById('addSyncLinkBtn');
            if (addBtn) addBtn.disabled = _syncLinksReadOnly;
            const refreshBtn = document.getElementById('syncLinksRefreshBtn');
            if (refreshBtn) refreshBtn.disabled = false;
        }

        function _syncLinkWeeklyToInput(slots) {
            if (!Array.isArray(slots) || !slots.length) return '';
            return slots.map(s => {
                const name = s.weekday_name
                    || ['Mon','Tue','Wed','Thu','Fri','Sat','Sun'][s.weekday] || '';
                const time = s.time
                    || (typeof s.minute_of_day === 'number'
                        ? `${String(Math.floor(s.minute_of_day/60)).padStart(2,'0')}:${String(s.minute_of_day%60).padStart(2,'0')}`
                        : '');
                return `${name} ${time}`.trim();
            }).filter(Boolean).join(', ');
        }

        function _syncLinkDailyToInput(slots) {
            if (!Array.isArray(slots) || !slots.length) return '';
            return slots.map(s => {
                if (s.time) return s.time;
                if (typeof s.minute_of_day === 'number') {
                    return `${String(Math.floor(s.minute_of_day/60)).padStart(2,'0')}:${String(s.minute_of_day%60).padStart(2,'0')}`;
                }
                return '';
            }).filter(Boolean).join(', ');
        }

        function createSyncLinkEditor(link, isNew) {
            const root = document.createElement('div');
            root.className = 'source-editor sync-link-editor';
            const persistedId = (link && link.id) || '';
            root.dataset.linkId = persistedId || 'new';

            const l = link || {};
            const schedule = l.schedule || {};
            const scheduleKind = SYNC_LINK_SCHEDULE_KINDS.includes(schedule.kind) ? schedule.kind : 'daily';
            const dailyText = _syncLinkDailyToInput(schedule.daily_slots);
            const weeklyText = _syncLinkWeeklyToInput(schedule.weekly_slots);
            const intervalMinutes = schedule.interval_minutes || '';
            const intervalAnchor = schedule.interval_anchor_minute != null
                ? `${String(Math.floor(schedule.interval_anchor_minute/60)).padStart(2,'0')}:${String(schedule.interval_anchor_minute%60).padStart(2,'0')}`
                : '';
            const timezone = schedule.timezone || 'local';
            const includeFilter = ((l.group_filter || {}).include || []).join('\n');
            const excludeFilter = ((l.group_filter || {}).exclude || []).join('\n');
            const excludeNs = Array.isArray(l.exclude_namespaces) ? l.exclude_namespaces.join(', ') : '';
            const nameVal = l.name || '';
            const enabled = l.enabled !== false;
            const sourceId = l.source_datastore_id || '';
            const targetId = l.target_datastore_id || '';
            const srcNs = l.source_namespace || '';
            const tgtNs = l.target_namespace || '';
            const syncMode = l.sync_mode === 'latest' ? 'latest' : 'all';
            const transferLast = l.transfer_last || '';
            const maxDepth = (l.max_depth != null) ? String(l.max_depth) : '';
            const settle = (l.source_settle_minutes != null) ? l.source_settle_minutes : 20;
            const grace = (l.push_grace_minutes != null) ? l.push_grace_minutes : 90;
            const alertMissing = l.alert_on_missing_group !== false;
            const removeVanished = !!l.remove_vanished;
            const pbsJob = l.pbs_sync_job_id || '';

            root.innerHTML = `
                <div class="source-editor-header">
                    <span class="source-id">${escHtml(persistedId || '(new push link)')}</span>
                    <span class="source-type-badge" style="background:var(--blue-bg);color:var(--blue);">Push</span>
                    <label style="display:flex;align-items:center;gap:0.3rem;font-size:0.78rem;margin-left:0.6rem;">
                        <input type="checkbox" class="sl-enabled" ${enabled ? 'checked' : ''}> Enabled
                    </label>
                    <span style="flex:1;"></span>
                    <button type="button" class="btn btn-secondary source-delete-btn" style="font-size:0.78rem;padding:0.3rem 0.65rem">Remove</button>
                </div>
                <fieldset class="source-fieldset" style="border:none;padding:0;margin:0;">
                    <div class="sync-link-grid">
                        <div class="form-group">
                            <label>Link ID</label>
                            <input type="text" class="sl-id" value="${escHtml(persistedId)}" ${isNew ? '' : 'readonly'} placeholder="dus1-push" title="Lower-case letters, numbers, dashes. Cannot be changed after saving.">
                        </div>
                        <div class="form-group">
                            <label>Display Name</label>
                            <input type="text" class="sl-name" value="${escHtml(nameVal)}" placeholder="dus1 → cloud push">
                        </div>
                        <div class="form-group">
                            <label>PBS Sync Job ID <span style="color:var(--text-dim);font-weight:400">(optional)</span></label>
                            <input type="text" class="sl-pbs-job" value="${escHtml(pbsJob)}" placeholder="s-abcdef12">
                        </div>
                    </div>

                    <p class="sync-link-section-title">Source</p>
                    <div class="sync-link-grid">
                        <div class="form-group">
                            <label>Source datastore</label>
                            <select class="sl-source-ds">${_datastoreOptions(sourceId)}</select>
                        </div>
                        <div class="form-group">
                            <label>Source namespace <span style="color:var(--text-dim);font-weight:400">(blank = root)</span></label>
                            <input type="text" class="sl-source-ns" value="${escHtml(srcNs)}" placeholder="">
                        </div>
                        <div class="form-group">
                            <label>Max depth <span style="color:var(--text-dim);font-weight:400">(0–7, blank = all)</span></label>
                            <input type="number" class="sl-max-depth" min="0" max="7" step="1" value="${escHtml(maxDepth)}">
                        </div>
                        <div class="form-group" style="grid-column:1 / -1;">
                            <label>Exclude namespaces <span style="color:var(--text-dim);font-weight:400">(comma-separated)</span></label>
                            <input type="text" class="sl-exclude-ns" value="${escHtml(excludeNs)}" placeholder="legacy, scratch/tmp">
                        </div>
                    </div>

                    <p class="sync-link-section-title">Target</p>
                    <div class="sync-link-grid">
                        <div class="form-group">
                            <label>Target datastore</label>
                            <select class="sl-target-ds">${_datastoreOptions(targetId)}</select>
                        </div>
                        <div class="form-group">
                            <label>Target namespace <span style="color:var(--text-dim);font-weight:400">(blank = root)</span></label>
                            <input type="text" class="sl-target-ns" value="${escHtml(tgtNs)}" placeholder="">
                        </div>
                    </div>
                    <div class="sync-link-immutable-warning" style="display:none;"></div>

                    <p class="sync-link-section-title">Mode</p>
                    <div class="sync-link-grid">
                        <div class="form-group">
                            <label>Sync mode</label>
                            <select class="sl-sync-mode">
                                <option value="all" ${syncMode === 'all' ? 'selected' : ''}>all snapshots</option>
                                <option value="latest" ${syncMode === 'latest' ? 'selected' : ''}>latest only</option>
                            </select>
                        </div>
                        <div class="form-group">
                            <label>Transfer last <span style="color:var(--text-dim);font-weight:400">(blank = unlimited)</span></label>
                            <input type="number" class="sl-transfer-last" min="1" step="1" value="${escHtml(transferLast)}">
                        </div>
                        <div class="form-group">
                            <label>Remove vanished</label>
                            <label style="display:flex;align-items:center;gap:0.4rem;"><input type="checkbox" class="sl-remove-vanished" ${removeVanished ? 'checked' : ''}> delete snapshots on target that are gone on source</label>
                        </div>
                    </div>

                    <p class="sync-link-section-title">Schedule</p>
                    <div class="sync-link-grid">
                        <div class="form-group">
                            <label>Schedule kind</label>
                            <select class="sl-sched-kind">
                                <option value="daily" ${scheduleKind === 'daily' ? 'selected' : ''}>daily</option>
                                <option value="weekly" ${scheduleKind === 'weekly' ? 'selected' : ''}>weekly</option>
                                <option value="interval" ${scheduleKind === 'interval' ? 'selected' : ''}>interval</option>
                            </select>
                        </div>
                        <div class="form-group">
                            <label>Timezone</label>
                            <input type="text" class="sl-sched-tz" value="${escHtml(timezone)}" placeholder="local (= Schedule Learning TZ) or Europe/Berlin" title="Use 'local' to inherit the Schedule Learning timezone (or host timezone), or enter an IANA zone like Europe/Berlin.">
                        </div>
                        <div class="form-group">
                            <label>Daily slots <span style="color:var(--text-dim);font-weight:400">(HH:MM, comma-separated)</span></label>
                            <input type="text" class="sl-sched-daily" value="${escHtml(dailyText)}" placeholder="04:30, 16:30">
                        </div>
                        <div class="form-group">
                            <label>Weekly slots <span style="color:var(--text-dim);font-weight:400">(Mon 02:00, Fri 02:00 …)</span></label>
                            <input type="text" class="sl-sched-weekly" value="${escHtml(weeklyText)}" placeholder="Mon 02:00, Fri 02:00">
                        </div>
                        <div class="form-group">
                            <label>Interval minutes</label>
                            <input type="number" class="sl-sched-interval" min="1" step="1" value="${escHtml(intervalMinutes)}">
                        </div>
                        <div class="form-group">
                            <label>Interval anchor <span style="color:var(--text-dim);font-weight:400">(HH:MM, optional)</span></label>
                            <input type="text" class="sl-sched-interval-anchor" value="${escHtml(intervalAnchor)}" placeholder="06:00">
                        </div>
                    </div>

                    <p class="sync-link-section-title">Timing</p>
                    <div class="sync-link-grid">
                        <div class="form-group">
                            <label>Source settle minutes</label>
                            <input type="number" class="sl-settle" min="0" step="1" value="${escHtml(settle)}" title="Grace window after the source backup time to let the local run finish before expecting a push.">
                        </div>
                        <div class="form-group">
                            <label>Push grace minutes</label>
                            <input type="number" class="sl-grace" min="1" step="1" value="${escHtml(grace)}" title="How long after the scheduled push slot before the group is flagged as missed.">
                        </div>
                    </div>

                    <p class="sync-link-section-title">Group filter <span style="color:var(--text-dim);font-weight:400">(one entry per line, prefix type:, group:, or regex:)</span></p>
                    <div class="sync-link-grid">
                        <div class="form-group">
                            <label>Include</label>
                            <textarea class="sl-filter-include" rows="3" placeholder="type:vm&#10;group:vm/100&#10;regex:^host/web-.*">${escHtml(includeFilter)}</textarea>
                        </div>
                        <div class="form-group">
                            <label>Exclude</label>
                            <textarea class="sl-filter-exclude" rows="3" placeholder="type:host&#10;group:ct/999">${escHtml(excludeFilter)}</textarea>
                        </div>
                    </div>

                    <p class="sync-link-section-title">Flags</p>
                    <div class="sync-link-grid">
                        <div class="form-group">
                            <label>Alert on missing group</label>
                            <label style="display:flex;align-items:center;gap:0.4rem;"><input type="checkbox" class="sl-alert-missing" ${alertMissing ? 'checked' : ''}> raise an alert if a source group has no counterpart on the target</label>
                        </div>
                    </div>

                    <details class="sync-link-status-detail" style="margin-top:0.9rem;">
                        <summary style="cursor:pointer;font-size:0.82rem;color:var(--text-dim);">Live status</summary>
                        <div class="sync-link-status"><div class="soft-note" style="margin-top:0.6rem;">Save to refresh status.</div></div>
                    </details>
                </fieldset>
            `;

            const delBtn = root.querySelector('.source-delete-btn');
            delBtn.addEventListener('click', () => removeSyncLinkCard(delBtn));

            root.querySelectorAll('input, select, textarea').forEach(el => {
                el.addEventListener('input', () => { _syncLinksDirty = true; _refreshSyncLinkImmutableWarning(root); });
                el.addEventListener('change', () => { _syncLinksDirty = true; _refreshSyncLinkImmutableWarning(root); });
            });

            if (_syncLinksReadOnly) {
                root.querySelector('.source-fieldset').disabled = true;
                delBtn.disabled = true;
            }

            _refreshSyncLinkImmutableWarning(root);
            return root;
        }

        function _refreshSyncLinkImmutableWarning(root) {
            const warn = root.querySelector('.sync-link-immutable-warning');
            if (!warn) return;
            const targetId = root.querySelector('.sl-target-ds').value;
            const removeVanished = root.querySelector('.sl-remove-vanished').checked;
            if (removeVanished && _syncLinkTargetImmutable(targetId)) {
                warn.className = 'sync-link-warning';
                warn.style.display = '';
                warn.textContent = '⚠ Target has immutable backups enabled. "Remove vanished" will likely fail against immutable snapshots — the push will keep reporting failures until you turn it off or disable immutability.';
            } else {
                warn.style.display = 'none';
                warn.textContent = '';
            }
        }

        function addSyncLink() {
            if (_syncLinksReadOnly) return;
            const list = document.getElementById('syncLinksList');
            if (!list) return;
            const defaultLink = {
                id: '',
                name: '',
                enabled: true,
                source_datastore_id: '',
                target_datastore_id: '',
                source_namespace: '',
                target_namespace: '',
                exclude_namespaces: [],
                max_depth: null,
                sync_mode: 'all',
                transfer_last: null,
                source_settle_minutes: 20,
                push_grace_minutes: 90,
                schedule: {
                    kind: 'daily',
                    timezone: 'local',
                    daily_slots: [],
                    weekly_slots: [],
                    interval_minutes: null,
                    interval_anchor_minute: null,
                },
                group_filter: { include: [], exclude: [] },
                alert_on_missing_group: true,
                remove_vanished: false,
                pbs_sync_job_id: null,
            };
            const node = createSyncLinkEditor(defaultLink, true);
            list.appendChild(node);
            const empty = document.getElementById('syncLinksEmpty');
            if (empty) empty.style.display = 'none';
            _syncLinksDirty = true;
            const idInput = node.querySelector('.sl-id');
            if (idInput) idInput.focus();
        }

        function removeSyncLinkCard(btn) {
            if (_syncLinksReadOnly) return;
            const root = btn.closest('.sync-link-editor');
            if (!root) return;
            const id = (root.querySelector('.sl-id').value || '').trim() || 'this push link';
            if (!confirm(`Remove push link '${id}'?`)) return;
            root.remove();
            _syncLinksDirty = true;
            const list = document.getElementById('syncLinksList');
            const empty = document.getElementById('syncLinksEmpty');
            if (empty && list && !list.children.length) empty.style.display = 'block';
        }

        function _collectFilterLines(textarea, label) {
            const raw = (textarea.value || '').split(/\r?\n/).map(s => s.trim()).filter(Boolean);
            raw.forEach(entry => {
                if (!/^(type:|group:|regex:)/.test(entry)) {
                    throw new Error(`${label}: '${entry}' must start with 'type:', 'group:' or 'regex:'.`);
                }
                if (entry.startsWith('regex:')) {
                    const pattern = entry.slice(6);
                    try { new RegExp(pattern); }
                    catch (_) { throw new Error(`${label}: invalid regex '${pattern}'.`); }
                }
            });
            return raw;
        }

        function _collectSingleSyncLink(root, index) {
            const id = (root.querySelector('.sl-id').value || '').trim();
            const name = (root.querySelector('.sl-name').value || '').trim();
            if (!id) throw new Error(`Push link ${index + 1}: ID is required.`);
            if (!/^[a-z0-9][a-z0-9-]*$/.test(id) || id.length > 64) {
                throw new Error(`Push link '${id}': ID may only contain lower-case letters, numbers and dashes (max 64).`);
            }

            const sourceDs = (root.querySelector('.sl-source-ds').value || '').trim();
            const targetDs = (root.querySelector('.sl-target-ds').value || '').trim();
            if (!sourceDs) throw new Error(`Push link '${id}': source datastore is required.`);
            if (!targetDs) throw new Error(`Push link '${id}': target datastore is required.`);
            if (sourceDs === targetDs) throw new Error(`Push link '${id}': source and target datastore must differ.`);

            const sourceNs = (root.querySelector('.sl-source-ns').value || '').trim().replace(/^\/+|\/+$/g, '');
            const targetNs = (root.querySelector('.sl-target-ns').value || '').trim().replace(/^\/+|\/+$/g, '');

            const excludeNs = (root.querySelector('.sl-exclude-ns').value || '')
                .split(',').map(s => s.trim().replace(/^\/+|\/+$/g, '')).filter(Boolean);

            const maxDepthRaw = (root.querySelector('.sl-max-depth').value || '').trim();
            let maxDepth = null;
            if (maxDepthRaw !== '') {
                const parsed = parseInt(maxDepthRaw, 10);
                if (Number.isNaN(parsed) || parsed < 0 || parsed > 7) {
                    throw new Error(`Push link '${id}': max_depth must be an integer between 0 and 7.`);
                }
                maxDepth = parsed;
            }

            const syncMode = root.querySelector('.sl-sync-mode').value === 'latest' ? 'latest' : 'all';
            const transferLastRaw = (root.querySelector('.sl-transfer-last').value || '').trim();
            let transferLast = null;
            if (transferLastRaw !== '') {
                const parsed = parseInt(transferLastRaw, 10);
                if (Number.isNaN(parsed) || parsed < 1) {
                    throw new Error(`Push link '${id}': transfer_last must be a positive integer.`);
                }
                transferLast = parsed;
            }

            const settleRaw = (root.querySelector('.sl-settle').value || '').trim();
            let settle = 0;
            if (settleRaw !== '') {
                const parsed = parseInt(settleRaw, 10);
                if (Number.isNaN(parsed) || parsed < 0) {
                    throw new Error(`Push link '${id}': source_settle_minutes must be ≥ 0.`);
                }
                settle = parsed;
            }

            const graceRaw = (root.querySelector('.sl-grace').value || '').trim();
            let grace = 90;
            if (graceRaw !== '') {
                const parsed = parseInt(graceRaw, 10);
                if (Number.isNaN(parsed) || parsed < 1) {
                    throw new Error(`Push link '${id}': push_grace_minutes must be a positive integer.`);
                }
                grace = parsed;
            }

            const schedKind = root.querySelector('.sl-sched-kind').value || 'daily';
            if (!SYNC_LINK_SCHEDULE_KINDS.includes(schedKind)) {
                throw new Error(`Push link '${id}': unsupported schedule kind '${schedKind}'.`);
            }
            const timezone = (root.querySelector('.sl-sched-tz').value || 'local').trim() || 'local';
            if (timezone !== 'local') {
                try { new Intl.DateTimeFormat('en-US', { timeZone: timezone }); }
                catch (_) { throw new Error(`Push link '${id}': unknown timezone '${timezone}'.`); }
            }

            const dailyText = root.querySelector('.sl-sched-daily').value || '';
            const weeklyText = root.querySelector('.sl-sched-weekly').value || '';
            const dailySlotsRaw = parseDailySlotsInput(dailyText);
            const weeklySlotsRaw = parseWeeklySlotsInput(weeklyText);

            const intervalRaw = (root.querySelector('.sl-sched-interval').value || '').trim();
            let intervalMinutes = null;
            if (intervalRaw !== '') {
                const parsed = parseInt(intervalRaw, 10);
                if (Number.isNaN(parsed) || parsed <= 0) {
                    throw new Error(`Push link '${id}': interval_minutes must be a positive integer.`);
                }
                intervalMinutes = parsed;
            }

            const anchorText = (root.querySelector('.sl-sched-interval-anchor').value || '').trim();
            let intervalAnchorMinute = null;
            if (anchorText) {
                const m = anchorText.match(/^(\d{1,2}):(\d{2})$/);
                if (!m) throw new Error(`Push link '${id}': interval anchor must be HH:MM.`);
                const h = Number(m[1]), mm = Number(m[2]);
                if (h > 23 || mm > 59) throw new Error(`Push link '${id}': invalid interval anchor time.`);
                intervalAnchorMinute = h * 60 + mm;
            }

            if (schedKind === 'daily' && dailySlotsRaw.length === 0) {
                throw new Error(`Push link '${id}': daily schedule needs at least one slot.`);
            }
            if (schedKind === 'weekly' && weeklySlotsRaw.length === 0) {
                throw new Error(`Push link '${id}': weekly schedule needs at least one slot.`);
            }
            if (schedKind === 'interval' && !intervalMinutes) {
                throw new Error(`Push link '${id}': interval schedule needs interval_minutes.`);
            }

            const include = _collectFilterLines(root.querySelector('.sl-filter-include'), `Push link '${id}' include filter`);
            const exclude = _collectFilterLines(root.querySelector('.sl-filter-exclude'), `Push link '${id}' exclude filter`);

            const pbsJobRaw = (root.querySelector('.sl-pbs-job').value || '').trim();

            return {
                id,
                name: name || id,
                enabled: root.querySelector('.sl-enabled').checked,
                source_datastore_id: sourceDs,
                source_namespace: sourceNs,
                target_datastore_id: targetDs,
                target_namespace: targetNs,
                exclude_namespaces: excludeNs,
                max_depth: maxDepth,
                sync_mode: syncMode,
                transfer_last: transferLast,
                source_settle_minutes: settle,
                push_grace_minutes: grace,
                schedule: {
                    kind: schedKind,
                    timezone,
                    daily_slots: dailySlotsRaw,
                    weekly_slots: weeklySlotsRaw,
                    interval_minutes: intervalMinutes,
                    interval_anchor_minute: intervalAnchorMinute,
                },
                group_filter: { include, exclude },
                alert_on_missing_group: root.querySelector('.sl-alert-missing').checked,
                remove_vanished: root.querySelector('.sl-remove-vanished').checked,
                pbs_sync_job_id: pbsJobRaw || null,
            };
        }

        function collectSyncLinks() {
            const rows = document.querySelectorAll('#syncLinksList .sync-link-editor');
            const out = [];
            const ids = new Set();
            rows.forEach((row, idx) => {
                const entry = _collectSingleSyncLink(row, idx);
                if (ids.has(entry.id)) throw new Error(`Duplicate push-link ID '${entry.id}'.`);
                ids.add(entry.id);
                out.push(entry);
            });
            return out;
        }

        function onSyncLinksTabOpened() {
            if (_syncLinksAutoLoaded) return;
            _syncLinksAutoLoaded = true;
            refreshSyncLinksStatus(false);
        }

        async function refreshSyncLinksStatus(live = false) {
            const btn = document.getElementById('syncLinksRefreshBtn');
            if (btn) {
                btn.disabled = true;
                btn.textContent = live ? '⟳ Fetching live…' : '⟳ Loading…';
            }
            try {
                const url = live
                    ? '/api/alerting/sync-links/preview?live=1'
                    : '/api/alerting/sync-links/preview';
                const preview = await fetchJson(url);
                _lastSyncLinksPreview = preview;
                renderSyncLinksOverview(preview);
                renderSyncLinksDetails(preview);
            } catch (e) {
                _lastSyncLinksPreview = null;
                renderSyncLinksOverview({ error: e.message });
            } finally {
                if (btn) { btn.disabled = false; btn.textContent = '⟳ Refresh status'; }
            }
        }

        function renderSyncLinksOverview(preview) {
            const el = document.getElementById('syncLinksOverview');
            if (!el) return;
            if (!preview) { el.innerHTML = ''; return; }
            if (preview.error) {
                el.innerHTML = `<div class="browser-error" style="margin-bottom:0.6rem;">Preview failed: ${escHtml(preview.error)}</div>`;
                return;
            }
            const sourceErrors = preview.source_errors || {};
            const errKeys = Object.keys(sourceErrors);
            const errBanner = errKeys.length
                ? `<div class="sync-link-warning" style="margin-bottom:0.6rem;">Live fetch error: ${errKeys.map(k => `${escHtml(k)}: ${escHtml(sourceErrors[k])}`).join('; ')}</div>`
                : '';
            const links = preview.links || [];
            if (!links.length) { el.innerHTML = errBanner; return; }
            const modeHint = preview.mode === 'live'
                ? '<div class="soft-note" style="margin-bottom:0.4rem;font-size:0.75rem;">Live check — fetched current inventories from source and target.</div>'
                : '<div class="soft-note" style="margin-bottom:0.4rem;font-size:0.75rem;">Cached daemon state — click "Refresh status" to fetch live inventories.</div>';
            const rows = links.map(l => {
                const statusCls = SYNC_LINK_STATUS_CLASS[l.status] || 'disabled';
                const statusLabel = SYNC_LINK_STATUS_LABELS[l.status] || (l.status || '—');
                const nextPush = l.next_push_at ? formatDate(l.next_push_at) : '—';
                const groups = Array.isArray(l.groups) ? l.groups : [];
                const groupSummary = groups.length
                    ? groups.reduce((acc, g) => { acc[g.status] = (acc[g.status] || 0) + 1; return acc; }, {})
                    : {};
                const summaryText = Object.keys(groupSummary).length
                    ? Object.entries(groupSummary).map(([k,v]) => `${v} ${SYNC_GROUP_STATUS_LABELS[k] || k}`).join(', ')
                    : '—';
                const caps = (l.cap_warnings || []).length
                    ? `<span class="sync-link-overview-hint">${escHtml((l.cap_warnings || []).join('; '))}</span>`
                    : '';
                return `<tr>
                    <td>${escHtml(l.name || l.link_id || '')}</td>
                    <td>${escHtml(l.source_datastore_id || '')} → ${escHtml(l.target_datastore_id || '')}</td>
                    <td><span class="sync-status-pill ${statusCls}">${escHtml(statusLabel)}</span></td>
                    <td>${escHtml(nextPush)}</td>
                    <td>${escHtml(summaryText)}${caps ? '<br>' + caps : ''}</td>
                </tr>`;
            }).join('');
            el.innerHTML = `${errBanner}${modeHint}<table class="sync-link-overview-table">
                <thead><tr><th>Link</th><th>Route</th><th>Status</th><th>Next push</th><th>Groups</th></tr></thead>
                <tbody>${rows}</tbody>
            </table>`;
        }

        function renderSyncLinksDetails(preview) {
            const previewLinks = (preview && preview.links) || [];
            const mode = (preview && preview.mode) || 'cached';
            const byId = {};
            previewLinks.forEach(l => { if (l.link_id) byId[l.link_id] = l; });
            document.querySelectorAll('#syncLinksList .sync-link-editor').forEach(root => {
                const linkId = (root.querySelector('.sl-id').value || '').trim();
                const detail = root.querySelector('.sync-link-status');
                if (!detail) return;
                const data = linkId ? byId[linkId] : null;
                if (!linkId) { detail.innerHTML = '<div class="soft-note" style="margin-top:0.6rem;">Save to refresh status.</div>'; return; }
                if (!data) { detail.innerHTML = '<div class="soft-note" style="margin-top:0.6rem;">No status yet — save and refresh.</div>'; return; }
                detail.innerHTML = _renderSyncLinkStatusBody(data, mode);
            });
        }

        function _renderSyncLinkStatusBody(link, mode = 'cached') {
            const statusCls = SYNC_LINK_STATUS_CLASS[link.status] || 'disabled';
            const statusLabel = SYNC_LINK_STATUS_LABELS[link.status] || (link.status || '—');
            const reason = link.status_reason ? ` <span style="color:var(--text-dim);">(${escHtml(link.status_reason)})</span>` : '';
            const nextPush = link.next_push_at ? formatDate(link.next_push_at) : '—';
            const tzHint = link.effective_timezone ? ` (${escHtml(link.effective_timezone)})` : '';
            const srcInv = link.source_last_inventory_at ? formatDate(link.source_last_inventory_at) : '—';
            const tgtInv = link.target_last_inventory_at ? formatDate(link.target_last_inventory_at) : '—';
            const modeLabel = mode === 'live' ? 'Live check' : 'Cached state';
            const caps = (link.cap_warnings || []).length
                ? `<div class="sync-link-warning" style="margin-top:0.6rem;">${escHtml((link.cap_warnings || []).join('; '))}</div>`
                : '';
            const groups = Array.isArray(link.groups) ? link.groups : [];
            const groupRows = groups.length
                ? groups.map(g => {
                    const gStatusCls = SYNC_GROUP_STATUS_CLASS[g.status] || 'disabled';
                    const gStatusLabel = SYNC_GROUP_STATUS_LABELS[g.status] || (g.status || '—');
                    const label = g.display_name || `${g.backup_type || '?'}/${g.backup_id || '?'}`;
                    const srcTs = g.source_last_backup_at ? formatDate(g.source_last_backup_at) : '—';
                    const tgtTs = g.target_last_backup_at ? formatDate(g.target_last_backup_at) : '—';
                    const nextTs = g.next_push_at ? formatDate(g.next_push_at) : '—';
                    return `<tr>
                        <td>${escHtml(label)}</td>
                        <td>${escHtml(g.source_namespace || 'root')} → ${escHtml(g.target_namespace || 'root')}</td>
                        <td><span class="sync-status-pill ${gStatusCls}">${escHtml(gStatusLabel)}</span></td>
                        <td>${escHtml(srcTs)}</td>
                        <td>${escHtml(tgtTs)}</td>
                        <td>${escHtml(nextTs)}</td>
                    </tr>`;
                }).join('')
                : '';
            const table = groupRows
                ? `<table class="sync-link-status-table">
                    <thead><tr><th>Group</th><th>Namespaces</th><th>Status</th><th>Source last</th><th>Target last</th><th>Next push</th></tr></thead>
                    <tbody>${groupRows}</tbody>
                </table>`
                : '<div class="soft-note" style="margin-top:0.6rem;">No groups observed yet for this link.</div>';
            return `
                <div style="margin-top:0.6rem;display:flex;flex-wrap:wrap;gap:0.9rem;align-items:center;">
                    <span><span class="sync-status-pill ${statusCls}">${escHtml(statusLabel)}</span>${reason}</span>
                    <span style="color:var(--text-dim);font-size:0.78rem;">Next push: ${escHtml(nextPush)}${tzHint}</span>
                    <span style="color:var(--text-dim);font-size:0.75rem;">${escHtml(modeLabel)} · Inventories: source ${escHtml(srcInv)}, target ${escHtml(tgtInv)}</span>
                </div>
                ${caps}
                <div style="margin-top:0.6rem;">${table}</div>
            `;
        }

        // On mouseenter, measure the tooltip, pick above/below based on available space, pin with fixed coords.
        document.addEventListener('mouseenter', function(e) {
            if (!e.target || typeof e.target.closest !== 'function') return;
            const icon = e.target.closest('.tooltip-icon');
            if (!icon) return;
            const tip = icon.querySelector('.tooltip-text');
            if (!tip) return;

            // Measure tooltip dimensions while off-screen
            Object.assign(tip.style, { display: 'block', visibility: 'hidden', position: 'fixed', left: '-9999px', top: '0' });
            const tipH = tip.offsetHeight;
            const tipW = tip.offsetWidth;
            Object.assign(tip.style, { display: '', visibility: '' });

            const r = icon.getBoundingClientRect();
            let topVal = (r.top >= tipH + 10) ? (r.top - tipH - 6) : (r.bottom + 6);
            let leftVal = Math.min(r.left + 5, window.innerWidth - tipW - 10);

            Object.assign(tip.style, { position: 'fixed', top: topVal + 'px', left: leftVal + 'px', bottom: 'auto' });
        }, true);

        document.addEventListener('mouseleave', function(e) {
            if (!e.target || typeof e.target.closest !== 'function') return;
            const icon = e.target.closest('.tooltip-icon');
            if (!icon) return;
            const tip = icon.querySelector('.tooltip-text');
            if (!tip) return;
            tip.style.cssText = '';
        }, true);

        // ── Usage-history chart tooltip (interactive) ─────────────────────────
        function renderChartTooltipContent(point, bytesScale, bytesUnit) {
            const date = formatUnixDate(point.ts);
            const usedPct = typeof point.used_percent === 'number' ? point.used_percent : null;
            const freePct = usedPct !== null ? Math.max(0, 100 - usedPct) : null;
            const total = (Number(point.used_bytes) || 0) + (Number(point.available_bytes) || 0);
            // Use the chart's y-axis unit so tooltip values match the right-axis labels.
            const fmt = (b) => (bytesScale && bytesUnit)
                ? formatBytesInUnit(b, bytesScale, bytesUnit)
                : formatBytesSI(b);
            const usedLine = usedPct !== null
                ? `Used: ${fmt(point.used_bytes)} (${usedPct.toFixed(1)}%)`
                : `Used: ${fmt(point.used_bytes)}`;
            const freeLine = freePct !== null
                ? `Free: ${fmt(point.available_bytes)} (${freePct.toFixed(1)}%)`
                : `Free: ${fmt(point.available_bytes)}`;
            const totalLine = total > 0 ? `Total: ${fmt(total)}` : '';
            return [
                `<div style="font-weight:600;margin-bottom:2px;">${escHtml(date)}</div>`,
                `<div>${escHtml(usedLine)}</div>`,
                `<div>${escHtml(freeLine)}</div>`,
                totalLine ? `<div style="color:var(--text-dim);">${escHtml(totalLine)}</div>` : '',
            ].join('');
        }

        function renderForecastTooltipContent(point, bytesScale, bytesUnit, hasAutoscale) {
            const date = formatForecastShortDate(point.ts);
            const fmt = (b) => (bytesScale && bytesUnit)
                ? formatBytesInUnit(b, bytesScale, bytesUnit)
                : formatBytesSI(b);
            const usedPct = typeof point.used_percent === 'number' ? point.used_percent : null;
            const total = Number(point.total_bytes) || 0;
            const freeBytes = Math.max(0, total - (Number(point.used_bytes) || 0));
            const usedLine = usedPct !== null
                ? `Used: ~${fmt(point.used_bytes)} (~${usedPct.toFixed(1)}%)`
                : `Used: ~${fmt(point.used_bytes)}`;
            const freeLine = total > 0 ? `Free: ~${fmt(freeBytes)}` : '';
            const totalLine = total > 0
                ? `${hasAutoscale ? 'Projected total' : 'Total'}: ${fmt(total)}`
                : '';
            return [
                `<div style="font-weight:600;margin-bottom:2px;color:var(--cyan);">Forecast · ${escHtml(date)}</div>`,
                `<div>${escHtml(usedLine)}</div>`,
                freeLine ? `<div>${escHtml(freeLine)}</div>` : '',
                totalLine ? `<div style="color:var(--text-dim);">${escHtml(totalLine)}</div>` : '',
            ].join('');
        }

        function findNearestChartPoint(points, targetTs) {
            if (!points.length) return null;
            let lo = 0, hi = points.length - 1;
            while (lo < hi) {
                const mid = (lo + hi) >> 1;
                if (points[mid].ts < targetTs) lo = mid + 1; else hi = mid;
            }
            const cand = points[lo];
            const prev = lo > 0 ? points[lo - 1] : null;
            if (prev && Math.abs(prev.ts - targetTs) < Math.abs(cand.ts - targetTs)) return prev;
            return cand;
        }

        document.addEventListener('mousedown', function(e) {
            if (e.button !== 0) return;
            const wrap = e.target.closest && e.target.closest('.chart-wrap');
            if (!wrap) return;
            const vbW = Number(wrap.dataset.vbW) || 1000;
            const padL = Number(wrap.dataset.padL);
            const padT = Number(wrap.dataset.padT);
            const plotW = Number(wrap.dataset.plotW);
            const plotH = Number(wrap.dataset.plotH);
            const rect = wrap.getBoundingClientRect();
            const svgX = (e.clientX - rect.left) * (vbW / rect.width);
            if (svgX < padL || svgX > padL + plotW) return;
            const zoomRect = wrap.querySelector('.chart-zoom-rect');
            if (!zoomRect) return;
            let dsId;
            try { dsId = JSON.parse(wrap.dataset.dsId); } catch (_) { return; }
            const pref = forecastPrefFor(dsId);
            const dragMode = (pref.enabled && pref.dragMode === 'basis') ? 'basis' : 'zoom';
            chartDragState = {
                dsId, wrap, zoomRect, dragMode,
                startSvgX: svgX,
                endSvgX: svgX,
                startClientX: e.clientX,
                padL, plotW, vbW,
            };
            if (dragMode === 'basis') {
                zoomRect.setAttribute('fill', 'rgba(168,85,247,0.18)');
                zoomRect.setAttribute('stroke', 'rgba(168,85,247,0.65)');
            } else {
                zoomRect.setAttribute('fill', 'rgba(100,200,255,0.12)');
                zoomRect.setAttribute('stroke', 'rgba(100,200,255,0.5)');
            }
            zoomRect.setAttribute('x', svgX);
            zoomRect.setAttribute('y', padT);
            zoomRect.setAttribute('width', 0);
            zoomRect.setAttribute('height', plotH);
            zoomRect.style.display = '';
            const tip = wrap.querySelector('.chart-tooltip');
            const crosshair = wrap.querySelector('.chart-crosshair');
            if (tip) tip.style.display = 'none';
            if (crosshair) crosshair.style.display = 'none';
            e.preventDefault();
        });

        document.addEventListener('mouseup', function(e) {
            if (!chartDragState) return;
            const state = chartDragState;
            chartDragState = null;
            state.zoomRect.style.display = 'none';
            const pxDist = Math.abs(e.clientX - state.startClientX);
            if (pxDist < 5) return;
            const tMin = Number(state.wrap.dataset.tMin);
            const tMax = Number(state.wrap.dataset.tMax);
            const histTMax = Number(state.wrap.dataset.histTMax) || tMax;
            const tSpan = Math.max(1, tMax - tMin);
            const svgLo = Math.min(state.startSvgX, state.endSvgX);
            const svgHi = Math.max(state.startSvgX, state.endSvgX);
            const fromTs = Math.round(tMin + ((svgLo - state.padL) / state.plotW) * tSpan);
            const toTs = Math.min(histTMax, Math.round(tMin + ((svgHi - state.padL) / state.plotW) * tSpan));
            if (fromTs >= toTs) return;
            if (state.dragMode === 'basis') {
                const pref = forecastPrefFor(state.dsId);
                pref.basisMode = 'custom';
                pref.fitFrom = fromTs;
                pref.fitTo = toTs;
                saveForecastPrefsToStorage();
                loadUsageForecast(state.dsId);
                return;
            }
            usageHistoryZoom.set(state.dsId, { from: fromTs, to: toTs });
            loadUsageHistory(state.dsId, usageHistoryRangeFor(state.dsId));
        });

        document.addEventListener('mousemove', function(e) {
            if (chartDragState) {
                const { wrap, zoomRect, startSvgX, padL, plotW, vbW } = chartDragState;
                const rect = wrap.getBoundingClientRect();
                if (rect.width <= 0) return;
                let svgX = (e.clientX - rect.left) * (vbW / rect.width);
                svgX = Math.max(padL, Math.min(padL + plotW, svgX));
                chartDragState.endSvgX = svgX;
                const x = Math.min(startSvgX, svgX);
                const width = Math.abs(svgX - startSvgX);
                zoomRect.setAttribute('x', x);
                zoomRect.setAttribute('width', width);
                return;
            }
            if (!e.target || typeof e.target.closest !== 'function') return;
            const wrap = e.target.closest('.chart-wrap');
            if (!wrap) return;
            const tip = wrap.querySelector('.chart-tooltip');
            const crosshair = wrap.querySelector('.chart-crosshair');
            if (!tip) return;
            let dsId;
            try { dsId = JSON.parse(wrap.dataset.dsId); } catch (_) { return; }
            const cached = usageHistoryCache.get(dsId);
            const points = (cached && cached.data && cached.data.points) || [];
            if (!points.length) { tip.style.display = 'none'; if (crosshair) crosshair.style.display = 'none'; return; }

            const vbW = Number(wrap.dataset.vbW) || 1000;
            const tMin = Number(wrap.dataset.tMin);
            const tMax = Number(wrap.dataset.tMax);
            const padL = Number(wrap.dataset.padL);
            const plotW = Number(wrap.dataset.plotW);
            const rect = wrap.getBoundingClientRect();
            // SVG uses preserveAspectRatio="none", so the chart stretches to the wrap width.
            const svgX = (e.clientX - rect.left) * (vbW / rect.width);
            if (svgX < padL || svgX > padL + plotW) { tip.style.display = 'none'; if (crosshair) crosshair.style.display = 'none'; return; }
            const tSpan = Math.max(1, tMax - tMin);
            const targetTs = tMin + ((svgX - padL) / plotW) * tSpan;
            const pref = forecastPrefFor(dsId);
            const cachedFc = usageForecastCache.get(dsId);
            const activeFc = (pref.enabled && cachedFc && cachedFc.data && cachedFc.data.status === 'ok' && Array.isArray(cachedFc.data.series) && cachedFc.data.series.length)
                ? cachedFc.data
                : null;
            const bytesScale = Number(wrap.dataset.bytesScale) || null;
            const bytesUnit = wrap.dataset.bytesUnit || null;

            let point;
            let tipHtml;
            if (activeFc && targetTs > activeFc.anchor_ts) {
                point = findNearestChartPoint(activeFc.series, targetTs);
                if (!point) { tip.style.display = 'none'; if (crosshair) crosshair.style.display = 'none'; return; }
                tipHtml = renderForecastTooltipContent(
                    point,
                    bytesScale,
                    bytesUnit,
                    Boolean(activeFc.autoscaling_simulation && activeFc.autoscaling_simulation.enabled)
                );
            } else {
                point = findNearestChartPoint(points, targetTs);
                if (!point) { tip.style.display = 'none'; if (crosshair) crosshair.style.display = 'none'; return; }
                tipHtml = renderChartTooltipContent(point, bytesScale, bytesUnit);
            }

            if (crosshair) {
                const pointX = (padL + ((point.ts - tMin) / tSpan) * plotW).toFixed(2);
                crosshair.setAttribute('x1', pointX);
                crosshair.setAttribute('x2', pointX);
                crosshair.style.display = 'block';
            }

            tip.innerHTML = tipHtml;
            // Position: measure once in a hidden state, then clamp to the viewport.
            Object.assign(tip.style, { display: 'block', visibility: 'hidden', left: '0px', top: '0px' });
            const tipW = tip.offsetWidth;
            const tipH = tip.offsetHeight;
            let leftVal = e.clientX + 12;
            if (leftVal + tipW + 10 > window.innerWidth) leftVal = e.clientX - tipW - 12;
            let topVal = e.clientY + 12;
            if (topVal + tipH + 10 > window.innerHeight) topVal = e.clientY - tipH - 12;
            Object.assign(tip.style, { left: leftVal + 'px', top: topVal + 'px', visibility: 'visible' });
        });

        document.addEventListener('mouseleave', function(e) {
            const wrap = e.target.closest && e.target.closest('.chart-wrap');
            if (!wrap) return;
            const tip = wrap.querySelector('.chart-tooltip');
            if (tip) tip.style.display = 'none';
            const crosshair = wrap.querySelector('.chart-crosshair');
            if (crosshair) crosshair.style.display = 'none';
        }, true);

        // Load config when settings modal opens
        document.getElementById('settingsModal').addEventListener('transitionend', function() {}, false);
        document.querySelector('[onclick="openModal(\'settingsModal\')"]')
            .addEventListener('click', function() { loadConfig(); updateCronEntry(); });

        // Re-compute per-alert default labels when the tier selects change
        ['cfg-prio-warning', 'cfg-prio-critical'].forEach(id => {
            document.getElementById(id)?.addEventListener('change', updatePerAlertDefaultLabels);
        });

        async function saveConfig() {
            const tokenFieldValue = document.getElementById('cfg-ntfy_token').value;
            let sourcesPayload = null;
            const hadSourcesDirty = _sourcesDirty;
            if (_sourcesDirty) {
                try {
                    sourcesPayload = collectSources();
                } catch (e) {
                    setSettingsMsg('Error: ' + e.message, 'error');
                    return;
                }
            }
            let syncLinksPayload = null;
            const hadSyncLinksDirty = _syncLinksDirty;
            if (_syncLinksDirty) {
                try {
                    syncLinksPayload = collectSyncLinks();
                } catch (e) {
                    setSettingsMsg('Error: ' + e.message, 'error');
                    return;
                }
            }
            const payload = {
                ntfy_url: document.getElementById('cfg-ntfy_url').value.trim(),
                ntfy_topic: document.getElementById('cfg-ntfy_topic').value.trim(),
                heartbeat_url: document.getElementById('cfg-heartbeat_url').value.trim(),
                heartbeat_fail_url: document.getElementById('cfg-heartbeat_fail_url').value.trim(),
                // Only include ntfy_token when the user has actually typed something;
                // omitting it preserves the previously stored secret on the server.
                ...(tokenFieldValue !== '' ? { ntfy_token: tokenFieldValue } : {}),
                alert_cooldown_minutes: parseInt(document.getElementById('cfg-cooldown').value) || 60,
                daemon_interval_seconds: (parseInt(document.getElementById('cfg-daemon-interval').value) || 30) * 60,
                thresholds: {
                    storage_warn_percent: parseInt(document.getElementById('cfg-thr-warn').value),
                    storage_crit_percent: parseInt(document.getElementById('cfg-thr-crit').value),
                    gc_max_age_hours: parseInt(document.getElementById('cfg-thr-gc').value),
                    verification_max_age_days: parseInt(document.getElementById('cfg-thr-verify').value),
                    replication_stale_multiplier: parseFloat(document.getElementById('cfg-thr-replication-mult').value),
                    replication_stale_grace_minutes: parseInt(document.getElementById('cfg-thr-replication-grace').value),
                },
                quiet_hours: {
                    enabled: document.getElementById('cfg-qh-enabled').value === 'true',
                    start: document.getElementById('cfg-qh-start').value.trim(),
                    end: document.getElementById('cfg-qh-end').value.trim(),
                    min_priority: parseInt(document.getElementById('cfg-qh-prio').value),
                },
                notification_priorities: {
                    warning: parseInt(document.getElementById('cfg-prio-warning').value),
                    critical: parseInt(document.getElementById('cfg-prio-critical').value),
                    per_alert: Object.fromEntries(
                        [
                            'gc_failed','gc_never_ran','gc_overdue',
                            'verification_failed','verification_never_ran','verification_overdue',
                            'storage_warning','storage_critical',
                            'missed_backup_window','missed_backup_interval','snapshots_unexpectedly_removed','all_backups_gone','datastore_missing',
                            'replication_stale','replication_never_synced','immutable_disable_pending',
                            'host_offline','api_unreachable','api_unhealthy','monitoring_api_error',
                            'heartbeat_failed','ntfy_delivery_failed',
                            'push_sync_missed','push_group_missing','push_sync_failed',
                        ].map(key => {
                            const el = document.getElementById('cfg-prio-alert-' + key);
                            const v = el ? el.value : '';
                            return [key, v === '' ? null : (v === 'ignore' ? 'ignore' : parseInt(v))];
                        })
                    ),
                },
                schedule_learning: {
                    enabled: document.getElementById('cfg-sl-enabled').value === 'true',
                    timezone: document.getElementById('cfg-sl-tz').value.trim(),
                    history_window_days: parseInt(document.getElementById('cfg-sl-history').value),
                    min_occurrences: parseInt(document.getElementById('cfg-sl-minocc').value),
                    time_tolerance_minutes: parseInt(document.getElementById('cfg-sl-tolerance').value),
                    due_grace_minutes: parseInt(document.getElementById('cfg-sl-grace').value),
                    stale_after_days: parseInt(document.getElementById('cfg-sl-stale').value),
                    snapshot_retention_count: parseInt(document.getElementById('cfg-sl-retention').value),
                    observed_snapshot_history_max: parseInt(document.getElementById('cfg-sl-observed-max').value),
                    downgrade_when_offschedule: document.getElementById('cfg-sl-downgrade').value === 'true',
                },
                storage_history: (() => {
                    const dailyRaw = document.getElementById('cfg-sh-daily').value.trim();
                    return {
                        raw_retention_days: parseInt(document.getElementById('cfg-sh-raw').value),
                        hourly_retention_days: parseInt(document.getElementById('cfg-sh-hourly').value),
                        sixhour_retention_days: parseInt(document.getElementById('cfg-sh-sixhour').value),
                        daily_retention_days: dailyRaw === '' ? null : parseInt(dailyRaw),
                        min_sample_interval_seconds: parseInt(document.getElementById('cfg-sh-interval').value),
                        rescale_history_max_entries: parseInt(document.getElementById('cfg-sh-rescale-max').value),
                    };
                })(),
                status_feed: {
                    enabled: document.getElementById('cfg-sf-enabled').value === 'true',
                    url: document.getElementById('cfg-sf-url').value.trim(),
                    cache_minutes: parseInt(document.getElementById('cfg-sf-cache-minutes').value) || 10,
                    lookback_minutes: parseInt(document.getElementById('cfg-sf-lookback-minutes').value) || 120,
                    default_host: document.getElementById('cfg-sf-default-host').value.trim(),
                },
                host_overrides: collectHostOverridesFromTable(),
                ...(sourcesPayload ? { sources: sourcesPayload } : {}),
                ...(syncLinksPayload ? { sync_links: syncLinksPayload } : {}),
            };

            try {
                const res = await fetchWrite('/api/alerting/config', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify(payload),
                });
                const data = await res.json();
                if (!res.ok) throw new Error(data.error || `HTTP ${res.status}`);
                if (hadSourcesDirty || hadSyncLinksDirty) {
                    await loadConfig();
                    if (hadSyncLinksDirty) {
                        const syncTab = document.getElementById('tab-sync-links');
                        if (syncTab && syncTab.classList.contains('active')) {
                            _syncLinksAutoLoaded = true;
                            refreshSyncLinksStatus(true);
                        }
                    }
                }
                setSettingsMsg('✓ Saved.', 'ok');
                window._alertingConfig = {
                    __loaded: true,
                    status_feed: {
                        default_host: payload.status_feed.default_host || '',
                    },
                    host_overrides: Array.isArray(payload.host_overrides) ? payload.host_overrides.slice() : [],
                };
            } catch (e) {
                setSettingsMsg('Error: ' + e.message, 'error');
            }
        }

        function setSettingsMsg(text, type) {
            const el = document.getElementById('settingsMsg');
            el.textContent = text;
            el.style.display = text ? '' : 'none';
            el.style.color = type === 'error' ? 'var(--red)' : 'var(--green)';
        }

        // ── Host-override table (status-feed enrichment) ───────────────────
        function _hostOverrideDatastoreOptions(selectedId) {
            const items = (currentDatastores || []).map(ds => {
                const id = String(ds.id ?? ds.datastore_id ?? '');
                const name = ds.name || ds.display_name || id;
                const label = name && name !== id ? `${name} (${id})` : id;
                const sel = id === String(selectedId || '') ? ' selected' : '';
                return `<option value="${escapeFeedHtml(id)}"${sel}>${escapeFeedHtml(label)}</option>`;
            }).join('');
            const placeholderSelected = !selectedId ? ' selected' : '';
            return `<option value=""${placeholderSelected} disabled>— Select datastore —</option>${items}`;
        }

        function _hostOverrideRowHtml(entry) {
            const ds = (entry && entry.datastore_id) || '';
            const ns = (entry && entry.namespace) || '';
            const host = (entry && entry.host) || '';
            return `
              <tr class="host-override-row">
                <td><select class="ho-ds">${_hostOverrideDatastoreOptions(ds)}</select></td>
                <td><input type="text" class="ho-ns" placeholder="(whole datastore)" value="${escapeFeedHtml(ns)}"></td>
                <td><input type="text" class="ho-host" placeholder="dus1-1.pbs-host.de" value="${escapeFeedHtml(host)}"></td>
                <td><button class="btn btn-secondary" style="font-size:0.78rem;padding:0.3rem 0.55rem" onclick="removeHostOverrideRow(this)">✕</button></td>
              </tr>`;
        }

        function renderHostOverridesTable(entries) {
            const body = document.getElementById('hostOverridesBody');
            if (!body) return;
            const list = Array.isArray(entries) ? entries : [];
            if (!list.length) {
                body.innerHTML = '<tr class="host-override-empty"><td colspan="4" style="padding:0.6rem 0.3rem;color:var(--text-dim);font-style:italic">No overrides yet.</td></tr>';
                return;
            }
            body.innerHTML = list.map(_hostOverrideRowHtml).join('');
        }

        function addHostOverrideRow() {
            const body = document.getElementById('hostOverridesBody');
            if (!body) return;
            const empty = body.querySelector('.host-override-empty');
            if (empty) empty.remove();
            body.insertAdjacentHTML('beforeend', _hostOverrideRowHtml({}));
        }

        function removeHostOverrideRow(btn) {
            const row = btn.closest('tr');
            const body = document.getElementById('hostOverridesBody');
            if (!row || !body) return;
            row.remove();
            if (!body.querySelector('tr.host-override-row')) {
                body.innerHTML = '<tr class="host-override-empty"><td colspan="4" style="padding:0.6rem 0.3rem;color:var(--text-dim);font-style:italic">No overrides yet.</td></tr>';
            }
        }

        function collectHostOverridesFromTable() {
            const rows = document.querySelectorAll('#hostOverridesBody tr.host-override-row');
            const out = [];
            rows.forEach(row => {
                const ds = row.querySelector('.ho-ds')?.value?.trim() || '';
                const ns = row.querySelector('.ho-ns')?.value?.trim() || '';
                const host = row.querySelector('.ho-host')?.value?.trim() || '';
                if (!ds || !host) return;
                out.push({ datastore_id: ds, namespace: ns, host });
            });
            return out;
        }

        function priorityLabel(p) {
            return {1: 'min', 2: 'low', 3: 'default', 4: 'high', 5: 'urgent'}[p] || String(p);
        }

        // Base (unconfigured) priority for each alert type — used to compute tier default.
        // 5 = critical tier, 4 = warning tier, 3 = falls through (no tier mapping).
        const ALERT_BASE_PRIORITY = {
            gc_failed: 4, gc_never_ran: 3, gc_overdue: 3,
            verification_failed: 5, verification_never_ran: 3, verification_overdue: 3,
            storage_warning: 3, storage_critical: 5,
            all_backups_gone: 5, snapshots_unexpectedly_removed: 4, datastore_missing: 5,
            missed_backup_window: 4, missed_backup_interval: 4,
            host_offline: 4, api_unreachable: 5, api_unhealthy: 4, monitoring_api_error: 4,
            ntfy_delivery_failed: 5, heartbeat_failed: 5,
            immutable_disable_pending: 4, replication_never_synced: 4, replication_stale: 4,
        };

        function effectiveTierDefault(typeKey) {
            const base = ALERT_BASE_PRIORITY[typeKey];
            const warn = parseInt(document.getElementById('cfg-prio-warning')?.value) || 4;
            const crit = parseInt(document.getElementById('cfg-prio-critical')?.value) || 5;
            if (base >= 5) return crit;
            if (base >= 4) return warn;
            return base;
        }

        function updatePerAlertDefaultLabels() {
            document.querySelectorAll('.per-alert-prio-select').forEach(sel => {
                const typeKey = sel.id.replace('cfg-prio-alert-', '');
                const eff = effectiveTierDefault(typeKey);
                const opt = sel.querySelector('option[value=""]');
                if (opt) opt.textContent = `— tier default (${eff} – ${priorityLabel(eff)})`;
            });
        }

        function updateTestPrioLabel() {
            const el = document.getElementById('test-prio-label');
            if (!el) return;
            const sv = document.getElementById('test-severity')?.value || 'warning';
            const p = (_notifPriorities || {})[sv] ?? (sv === 'warning' ? 4 : 5);
            el.textContent = `→ ntfy priority ${p} (${priorityLabel(p)})`;
        }

        // ── Cron entry builder ─────────────────────────────────────────────────
        let _webuiAlertingPath = null;
        let _webuiPythonExec = null;
        let _ntfyUrl = null;
        let _notifPriorities = null;
        let _isDocker = false;
        let _webuiVersion = 'unknown';

        function updateCronEntry() {
            if (_isDocker) {
                document.getElementById('docker-notice').style.display = 'block';
                document.getElementById('cron-setup').style.display = 'none';
            } else {
                document.getElementById('docker-notice').style.display = 'none';
                document.getElementById('cron-setup').style.display = 'block';
                
                const schedule = document.getElementById('cron-interval').value;
                const alertDir = _webuiAlertingPath || '/path/to/PBS_monitor/alerting';
                const python = _webuiPythonExec || 'python3';
                const entry = `${schedule} cd ${alertDir} && ${python} monitor.py`;
                document.getElementById('cronEntryText').textContent = entry;
            }
        }

        function copyCronEntry() {
            const text = document.getElementById('cronEntryText').textContent;
            navigator.clipboard.writeText(text).then(() => {
                const btn = event.target;
                const orig = btn.textContent;
                btn.textContent = '✓ Kopiert';
                setTimeout(() => { btn.textContent = orig; }, 1800);
            }).catch(() => {
                // Fallback for older browsers
                const ta = document.createElement('textarea');
                ta.value = text;
                document.body.appendChild(ta);
                ta.select();
                document.execCommand('copy');
                document.body.removeChild(ta);
            });
        }

        // ── Alerting test ──────────────────────────────────────────────────────
        function showTestOutput(label, content) {
            document.getElementById('testOutputLabel').textContent = label;
            document.getElementById('testOutputPre').textContent = content;
            document.getElementById('testOutput').style.display = '';
        }

        function formatDryRunResult(data) {
            if (data.error) return 'Error: ' + data.error;
            let out = `Datastores checked: ${data.datastores_checked}\n`;
            out += `Alerts found: ${data.total_alerts} | Would send: ${data.would_send}\n`;
            out += data.quiet_hours_active ? '\u26a0 Quiet hours active\n' : '';
            out += '\n';
            for (const r of data.results) {
                out += `\u2500\u2500 ${r.datastore} (backup status: ${r.backup_status})\n`;
                if (r.inventory_error) {
                    out += `   \u26a0 Inventory unavailable: ${r.inventory_error}\n`;
                }
                if (!r.alerts.length) {
                    out += '   \u2713 No alerts\n';
                }
                for (const a of r.alerts) {
                    const send = a.would_send ? '\u2192 SEND' : `\u21b7 suppressed (${a.suppressed_by})`;
                    const prio = ['','','','default','high','urgent'][a.priority] || a.priority;
                    out += `   [${prio}] ${a.title}: ${a.message}\n`;
                    out += `   ${send}\n`;
                }
                out += '\n';
            }
            return out.trim();
        }

        async function runDryTest() {
            const btn = document.getElementById('btnDryRun');
            btn.disabled = true;
            btn.textContent = '⏳ Running…';
            showTestOutput('Dry run running…', '');
            try {
                const res = await fetchWrite('/api/alerting/test/dry-run', { method: 'POST' });
                const data = await res.json();
                if (!res.ok) {
                    const { description } = categorizeError(`HTTP ${res.status}`);
                    const detail = description ? `${description}\n\n${data.error || ''}` : (data.error || `HTTP ${res.status}`);
                    showTestOutput('Dry run failed', detail.trim());
                } else {
                    showTestOutput('Dry run result', formatDryRunResult(data));
                }
            } catch (e) {
                const { description } = categorizeError(e.message);
                showTestOutput('Error', description ? `${description}\n\n${e.message}` : e.message);
            } finally {
                btn.disabled = false;
                btn.textContent = '🧪 Dry run';
            }
        }

        async function runLiveTest() {
            // Fetch ntfy URL for the confirm message if not yet cached
            if (_ntfyUrl === null) {
                try {
                    const info = await fetchJson('/api/alerting/config');
                    _ntfyUrl = info.config?.ntfy_url || '';
                } catch (_) { _ntfyUrl = ''; }
            }
            const serverHint = _ntfyUrl ? ` (${_ntfyUrl})` : '';
            if (!confirm(`Run full test? Real ntfy notifications will be sent${serverHint}.`)) return;
            const btn = document.getElementById('btnLiveTest');
            btn.disabled = true;
            btn.textContent = '⏳ Running…';
            showTestOutput('Full test running…', '');
            try {
                const res = await fetchWrite('/api/alerting/test/live', { method: 'POST' });
                const data = await res.json();
                const label = data.ok ? '✓ Test complete' : '✗ Test failed';
                let out = data.output || '';
                if (data.error) {
                    const { description } = categorizeError(data.error);
                    out = 'Error: ' + data.error
                        + (description ? `\n       (${description})` : '')
                        + (out ? '\n\n' + out : '');
                }
                showTestOutput(label, out.trim() || '(no output)');
            } catch (e) {
                const { description } = categorizeError(e.message);
                showTestOutput('Error', description ? `${description}\n\n${e.message}` : e.message);
            } finally {
                btn.disabled = false;
                btn.textContent = '🚀 Full test';
            }
        }

        async function runPingTest() {
            const btn = document.getElementById('btnPingTest');
            const severity = document.getElementById('test-severity')?.value || 'warning';
            btn.disabled = true;
            btn.textContent = '⏳ Sending…';
            showTestOutput('Sending test notification…', '');
            try {
                const res = await fetchWrite('/api/alerting/test/notify', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ severity }),
                });
                const data = await res.json();
                if (data.ok) {
                    showTestOutput('✓ Test notification sent',
                        `Notification delivered to ${data.url}\nPriority: ${data.priority} (${priorityLabel(data.priority)})`);
                } else {
                    const { description } = categorizeError(
                        data.status_code ? `HTTP ${data.status_code}` : (data.error || '')
                    );
                    let out = 'Error: ' + (data.error || 'Unknown error');
                    if (description) out += `\n       (${description})`;
                    showTestOutput('✗ Delivery failed', out);
                }
            } catch (e) {
                const { description } = categorizeError(e.message);
                showTestOutput('Error', description ? `${description}\n\n${e.message}` : e.message);
            } finally {
                btn.disabled = false;
                btn.textContent = '📬 Send test notification';
            }
        }

        // ── Per-source connection test ────────────────────────────────────
        const SOURCE_TEST_STEP_LABEL = {
            settings:   'Settings',
            reachable:  'API reachable',
            auth:       'Credentials & permissions',
            datastores: 'Datastore discovery',
        };
        const SOURCE_TEST_GLYPH = { ok: '✓', warn: '⚠', fail: '✗', skipped: '…' };

        function showSourceTestOutput(label, content) {
            const panel = document.getElementById('sourceTestOutput');
            const labelEl = document.getElementById('sourceTestOutputLabel');
            const preEl = document.getElementById('sourceTestOutputPre');
            if (!panel || !labelEl || !preEl) return;
            labelEl.textContent = label;
            preEl.textContent = content;
            panel.style.display = '';
            panel.scrollIntoView({ behavior: 'smooth', block: 'nearest' });
        }

        function formatSourceTestResult(data) {
            const lines = [];
            for (const s of data.steps || []) {
                const glyph = SOURCE_TEST_GLYPH[s.status] || '?';
                const label = SOURCE_TEST_STEP_LABEL[s.name] || s.name;
                const msg = s.message ? ': ' + s.message : '';
                lines.push(`${glyph} ${label}${msg}`);
            }
            lines.push('');
            lines.push(data.summary || (data.ok ? 'Connection successful' : 'Connection failed'));
            return lines.join('\n');
        }

        async function runSourceConnectionTest(row, btn) {
            let entry;
            try {
                entry = _collectSingleSource(row, 0);
            } catch (e) {
                showSourceTestOutput('Test connection - invalid settings', e.message);
                return;
            }
            const originalText = btn.textContent;
            btn.disabled = true;
            btn.textContent = '⏳ Testing…';
            showSourceTestOutput(`Testing source '${entry.id}'…`, '');
            try {
                const res = await fetchWrite('/api/alerting/test/source', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ source: entry }),
                });
                const data = await res.json().catch(() => ({}));
                if (!res.ok) {
                    const { description } = categorizeError(`HTTP ${res.status}`);
                    const detail = data.error || `HTTP ${res.status}`;
                    showSourceTestOutput(
                        'Test connection failed',
                        description ? `${description}\n\n${detail}` : detail
                    );
                    return;
                }
                const label = data.ok
                    ? `✓ Connection OK — ${entry.id}`
                    : `✗ Connection failed — ${entry.id}`;
                showSourceTestOutput(label, formatSourceTestResult(data));
            } catch (e) {
                const { description } = categorizeError(e.message);
                showSourceTestOutput('Error', description ? `${description}\n\n${e.message}` : e.message);
            } finally {
                btn.disabled = false;
                btn.textContent = originalText;
            }
        }

        // ── Status Feed Modal ──────────────────────────────────────────────
        const STATUS_FEED_ESCAPE = { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' };
        function escapeFeedHtml(s) {
            return String(s == null ? '' : s).replace(/[&<>"']/g, c => STATUS_FEED_ESCAPE[c]);
        }

        function formatFeedDate(raw) {
            if (!raw) return '';
            const d = new Date(raw);
            if (isNaN(d.getTime())) return raw;
            return d.toLocaleString(undefined, {
                year: 'numeric', month: 'short', day: '2-digit',
                hour: '2-digit', minute: '2-digit'
            });
        }

        let _statusFeedItems = [];

        async function ensureAlertingConfigLoaded() {
            if (window._alertingConfig && window._alertingConfig.__loaded) return;
            try {
                const res = await fetchJson('/api/alerting/config');
                const c = (res && res.config) || {};
                const sf = c.status_feed || {};
                window._alertingConfig = {
                    __loaded: true,
                    status_feed: { default_host: sf.default_host || '' },
                    host_overrides: Array.isArray(c.host_overrides) ? c.host_overrides.slice() : [],
                };
            } catch (_) {
                window._alertingConfig = { __loaded: true, status_feed: {}, host_overrides: [] };
            }
        }

        async function openStatusFeedModal() {
            openModal('statusFeedModal');
            await ensureAlertingConfigLoaded();
            loadStatusFeed(false);
        }

        async function loadStatusFeed(forceRefresh) {
            const body = document.getElementById('statusFeedBody');
            const meta = document.getElementById('statusFeedMeta');
            body.innerHTML = '<div class="loading"><div class="spinner"></div>Loading…</div>';
            try {
                const url = '/api/status/feed' + (forceRefresh ? '?refresh=1' : '');
                const resp = await fetch(url, { credentials: 'same-origin' });
                if (!resp.ok) {
                    let errText = 'HTTP ' + resp.status;
                    try { const j = await resp.json(); if (j && j.error) errText = j.error; } catch (_) {}
                    throw new Error(errText);
                }
                const data = await resp.json();
                _statusFeedItems = data.items || [];
                renderStatusFeedPill(data.aggregate_state);
                renderStatusFeed();
                if (meta) {
                    if (data.fetched_at) {
                        const d = new Date(data.fetched_at * 1000);
                        const tag = data.cached ? 'cached' : 'fresh';
                        meta.textContent = `${tag} · last fetch ${d.toLocaleTimeString()}`;
                    } else {
                        meta.textContent = 'cached max. 10 min';
                    }
                }
            } catch (e) {
                body.innerHTML = '<div style="color:var(--red);text-align:center;padding:1rem">' +
                    'Failed to load status feed: ' + escapeFeedHtml(e.message || String(e)) + '</div>';
            }
        }

        function renderStatusFeedPill(aggregateState) {
            const pill = document.getElementById('statusFeedPill');
            const text = document.getElementById('statusFeedPillText');
            if (!pill || !text) return;
            const state = (aggregateState || 'unknown').toLowerCase();
            const map = {
                operational: { cls: 'state-operational', label: 'Operational' },
                degraded: { cls: 'state-degraded', label: 'Degraded' },
                down: { cls: 'state-down', label: 'Down' }
            };
            const cfg = map[state] || { cls: '', label: state.charAt(0).toUpperCase() + state.slice(1) };
            pill.className = 'status-pill ' + cfg.cls;
            text.textContent = cfg.label;
            pill.style.display = 'inline-flex';
        }

        function getConfiguredHostsLower() {
            try {
                const cfg = window._alertingConfig || {};
                const hosts = new Set();
                const sf = cfg.status_feed || {};
                if (sf.default_host) hosts.add(String(sf.default_host).trim().toLowerCase());
                for (const ov of (cfg.host_overrides || [])) {
                    if (ov && ov.host) hosts.add(String(ov.host).trim().toLowerCase());
                }
                return hosts;
            } catch (_) { return new Set(); }
        }

        // Mirrors alerting.status_feed.host_matches_public_name — exact
        // match OR "<configured> - " prefix (handles multi-instance resources
        // like "<host> - Instance 1").
        function statusFeedHostMatches(configuredSetLower, publicName) {
            const pn = String(publicName || '').trim().toLowerCase();
            if (!pn || !configuredSetLower) return false;
            if (configuredSetLower.has(pn)) return true;
            for (const h of configuredSetLower) {
                if (h && pn.startsWith(h + ' - ')) return true;
            }
            return false;
        }

        function renderStatusFeed() {
            const body = document.getElementById('statusFeedBody');
            if (!body) return;
            const items = _statusFeedItems || [];
            const filterEl = document.getElementById('statusFeedFilterMine');
            const filterMine = !!(filterEl && filterEl.checked);
            const hosts = filterMine ? getConfiguredHostsLower() : null;

            const filtered = filterMine
                ? items.filter(it => (it.affected_hosts || []).some(h => statusFeedHostMatches(hosts, h)))
                : items;

            if (!filtered.length) {
                const msg = filterMine
                    ? 'No incidents affecting your configured hosts.'
                    : 'No entries.';
                body.innerHTML = `<div class="sf-empty">${escapeFeedHtml(msg)}</div>`;
                return;
            }

            const rows = filtered.map(it => {
                const ongoing = !!it.is_ongoing;
                const stateCls = ongoing ? 'state-ongoing' : 'state-resolved';
                const stateLbl = ongoing ? 'ONGOING' : 'RESOLVED';
                const kind = (it.report_type || '').toLowerCase();
                const kindCls = kind === 'maintenance' ? 'kind-maintenance' : 'kind-incident';
                const kindLbl = kind === 'maintenance' ? 'Maintenance' : (kind === 'automatic' ? 'Incident' : (kind || 'Incident'));
                const starts = formatFeedDate(it.starts_at);
                const ends = it.ends_at ? formatFeedDate(it.ends_at) : (ongoing ? 'ongoing' : '—');
                const rawRange = `${it.starts_at || ''} → ${it.ends_at || (ongoing ? 'ongoing' : '')}`;
                const hostChips = (it.affected_hosts || []).map(h => {
                    const hl = statusFeedHostMatches(hosts || getConfiguredHostsLower(), h);
                    return `<span class="sf-chip${hl ? ' highlight' : ''}">${escapeFeedHtml(h)}</span>`;
                }).join('');
                return `
                  <div class="sf-item">
                    <div class="sf-item-head">
                      <span class="sf-badge ${stateCls}">${stateLbl}</span>
                      <span class="sf-badge ${kindCls}">${escapeFeedHtml(kindLbl)}</span>
                      <span class="sf-item-title">${escapeFeedHtml(it.title || '(no title)')}</span>
                    </div>
                    <div class="sf-item-meta" title="${escapeFeedHtml(rawRange)}">
                      ${escapeFeedHtml(starts)} → ${escapeFeedHtml(ends)}
                    </div>
                    ${hostChips ? `<div class="sf-chip-row">${hostChips}</div>` : ''}
                  </div>`;
            }).join('');
            body.innerHTML = rows;
        }

        // ── Dashboard status banner ────────────────────────────────────────
        async function loadStatusBanner() {
            const banner = document.getElementById('statusBanner');
            const text = document.getElementById('statusBannerText');
            const icon = document.getElementById('statusBannerIcon');
            if (!banner || !text) return;
            try {
                const resp = await fetch('/api/status/summary', { credentials: 'same-origin' });
                if (!resp.ok) { banner.style.display = 'none'; return; }
                const data = await resp.json();
                const state = (data.aggregate_state || 'operational').toLowerCase();
                const relevant = Array.isArray(data.relevant_incidents) ? data.relevant_incidents : [];
                const hasRelevant = !!data.has_relevant_incident && relevant.length > 0;
                const showForState = state && state !== 'operational';
                if (!hasRelevant && !showForState) {
                    banner.style.display = 'none';
                    return;
                }

                let label;
                if (hasRelevant) {
                    const first = relevant[0] || {};
                    const title = first.title || 'Platform incident';
                    const hosts = (first.affected_hosts || []).join(', ');
                    const more = relevant.length > 1 ? ` (+${relevant.length - 1} more)` : '';
                    label = `Platform incident affecting your host${hosts ? ' ' + hosts : ''}: ${title}${more}`;
                } else {
                    label = `remote-backups.com platform status: ${state}`;
                }
                text.textContent = label;
                if (icon) icon.textContent = state === 'down' ? '⛔' : '⚠';
                banner.classList.toggle('severity-down', state === 'down');
                banner.style.display = 'flex';
            } catch (_) {
                banner.style.display = 'none';
            }
        }

        function startStatusBannerPolling() {
            if (_statusBannerTimer) clearInterval(_statusBannerTimer);
            loadStatusBanner();
            _statusBannerTimer = setInterval(loadStatusBanner, 10 * 60 * 1000);
        }
