'use strict';

// ---------- Constants ----------
const PHASES = ['Running', 'Pending', 'Failed', 'Partial', 'Succeeded'];
const PHASE_RANK = { Running: 0, Pending: 1, Failed: 2, Partial: 3, Succeeded: 4 };
// Partial is a phase of groups only: finished, with some members succeeded and some failed.
const viewPhases = view => view === 'groups' ? PHASES : PHASES.filter(p => p !== 'Partial');
// Shown when the URL names no phase: what is in progress.
const DEFAULT_PHASES = ['Running', 'Pending'];
const defaultPhases = () => new Set(DEFAULT_PHASES);
const isDefaultPhases = set => set.size === DEFAULT_PHASES.length && DEFAULT_PHASES.every(p => set.has(p));
// Kinds listed by the items view; groups have a view of their own.
const KINDS = ['blob', 'chunk'];
const VIEWS = ['items', 'groups'];
// Sorts that only make sense in one view.
const VIEW_SORTS = { items: ['priority', 'retry'], groups: ['members'] };
const sortAllowed = (sort, view) => !Object.entries(VIEW_SORTS).some(([v, list]) => v !== view && list.includes(sort));
const OVERSCAN = 8;
const TAG_COLORS = ['#607D8B', '#795548', '#00897B', '#388E3C', '#1976D2', '#7B1FA2', '#C2185B', '#F57C00'];
const DEFAULT_ORDER = {
    status: 'asc', name: 'asc', created: 'desc', updated: 'desc', progress: 'desc', size: 'desc', speed: 'desc',
    duration: 'desc', priority: 'desc', retry: 'desc', members: 'desc',
};

const $ = id => document.getElementById(id);
// apiURL is relative to the page, so the UI works under any path prefix (e.g. behind a proxy at /cidn/).
const apiURL = path => 'api/' + path;

// getJSON fetches an API path, failing with the HTTP status instead of a JSON parse error.
const getJSON = path => fetch(apiURL(path)).then(r => {
    if (!r.ok) throw new Error(`${r.status} ${r.statusText}`);
    return r.json();
});
const els = {
    list: $('list'), empty: $('empty'), conn: $('conn'), summary: $('summary'), views: $('views'),
    phaseTabs: $('phase-tabs'), kinds: $('kinds'), q: $('q'), tagSelect: $('tag-select'),
    handlerSelect: $('handler-select'), sourceSelect: $('source-select'), codeSelect: $('code-select'), retried: $('retried'),
    runners: $('runners'), runnersSummary: $('runners-summary'), runnerRows: $('runner-rows'),
    group: $('group'), groupList: $('group-list'), errors: $('errors'),
    sort: $('sort'), order: $('order'), clear: $('clear'), active: $('active-filters'),
    resultInfo: $('result-info'), filters: $('filters'),
    drawer: $('drawer'), dTitle: $('d-title'), dIcon: $('d-icon'), dBody: $('d-body'), dClose: $('d-close'),
};
const ROW_H = parseFloat(getComputedStyle(document.documentElement).getPropertyValue('--row-h')) || 64;

// ---------- Filter state (mirrored in the URL) ----------
const state = {
    view: 'items', phases: defaultPhases(), kinds: new Set(), tags: [], handlers: [], sources: [], codes: [], group: '', q: '',
    errors: false, retried: false, sort: 'status', order: 'asc', id: '',
};
const groupsView = () => state.view === 'groups';

// The state lives in the URL fragment, e.g. #phase=Running&q=nginx&id=blob:x.
// A bare fragment without '=' (#group:foo, the old anchor format) selects an item.
function readURL() {
    let raw = location.hash.slice(1);
    if (!raw && location.search) raw = location.search.slice(1); // links from before the fragment format
    let p;
    if (raw && !raw.includes('=')) {
        p = new URLSearchParams();
        p.set('id', decodeURIComponent(raw));
    } else {
        p = new URLSearchParams(raw);
    }
    const list = k => p.getAll(k).flatMap(v => v.split(',')).map(s => s.trim()).filter(Boolean);
    state.phases = new Set(list('phase').filter(v => PHASES.includes(v)));
    if (!state.phases.size) state.phases = defaultPhases();
    const kinds = list('kind');
    state.kinds = new Set(kinds.filter(v => KINDS.includes(v)));
    state.id = p.get('id') || '';
    state.group = p.get('group') || '';
    if (VIEWS.includes(p.get('view'))) {
        state.view = p.get('view');
    } else {
        // Links from before the views: collapsed groups, only groups, or a selected group.
        const onlyGroups = kinds.length > 0 && kinds.every(k => k === 'group');
        state.view = p.get('collapse') === '1' || p.get('partial') === '1' || onlyGroups ||
            (state.id.startsWith('group:') && !state.group) ? 'groups' : 'items';
    }
    // The Partial switch from before the Partial phase.
    if (p.get('partial') === '1') state.phases = new Set(['Partial']);
    fitPhases();
    state.tags = [...new Set(list('tag'))];
    state.handlers = [...new Set(list('handler'))];
    state.sources = [...new Set(list('source'))];
    state.codes = [...new Set(list('code'))];
    state.retried = p.get('retried') === '1';
    state.q = p.get('q') || '';
    state.errors = p.get('error') === '1';
    state.sort = DEFAULT_ORDER[p.get('sort')] && sortAllowed(p.get('sort'), state.view) ? p.get('sort') : 'status';
    state.order = p.get('order') === 'asc' || p.get('order') === 'desc' ? p.get('order') : DEFAULT_ORDER[state.sort];
}

// serverQuery returns the parameters that select entries on the server.
// Each view sends only the filters it shows; the others are kept for when it comes back.
function serverQuery() {
    const p = new URLSearchParams();
    p.set('view', state.view);
    p.set('phase', PHASES.filter(ph => state.phases.has(ph)).join(','));
    if (!groupsView()) {
        if (state.kinds.size) p.set('kind', [...state.kinds].join(','));
        for (const t of state.tags) p.append('tag', t);
        if (state.handlers.length) p.set('handler', state.handlers.join(','));
        if (state.sources.length) p.set('source', state.sources.join(','));
        if (state.codes.length) p.set('code', state.codes.join(','));
        if (state.retried) p.set('retried', '1');
        if (state.group) p.set('group', state.group);
        if (state.errors) p.set('error', '1');
    }
    if (state.q.trim()) p.set('q', state.q.trim());
    return p;
}

function writeURL() {
    const p = serverQuery();
    if (!groupsView()) p.delete('view');
    if (isDefaultPhases(state.phases)) p.delete('phase');
    if (state.sort !== 'status') p.set('sort', state.sort);
    if (state.order !== DEFAULT_ORDER[state.sort]) p.set('order', state.order);
    if (selectedId || state.id) p.set('id', selectedId || state.id);
    const qs = p.toString();
    history.replaceState(null, '', location.pathname + (qs ? '#' + qs : ''));
}

// ---------- Data ----------
const items = new Map();      // id -> entry
const speeds = new Map();     // id -> {p, t, speed, eta}
let order = [];               // sorted ids
let needSort = false;
let facets = null;
let ready = false;
let selectedId = null;
let selectedEntry = null;     // entry shown in the drawer when it is not in the list

function trackSpeed(e) {
    if (e.phase !== 'Running') {
        speeds.delete(e.id);
        return;
    }
    const now = performance.now();
    const prev = speeds.get(e.id);
    const progress = e.progress || 0;
    if (!prev) {
        speeds.set(e.id, { p: progress, t: now, speed: 0, eta: 0 });
        return;
    }
    const dt = (now - prev.t) / 1000;
    const dp = progress - prev.p;
    if (dt <= 0 || dp < 0) {
        prev.p = progress; prev.t = now;
        return;
    }
    let speed = dp / dt;
    speed = prev.speed ? speed * 0.7 + prev.speed * 0.3 : speed;
    let eta = 0;
    if (e.total > 0 && speed > 0) {
        eta = (e.total - progress) / speed;
        if (prev.eta) eta = eta * 0.7 + prev.eta * 0.3;
    }
    speeds.set(e.id, { p: progress, t: now, speed, eta: Math.round(eta) });
}

// sortKey returns what the active sort compares, to skip re-sorting when it did not change.
function sortKey(e) {
    switch (state.sort) {
        case 'status': return e.phase;
        case 'progress': return pct(e);
        case 'speed': return e.progress; // speed follows progress
        case 'updated': return e.updated;
        case 'size': return e.total;
        case 'duration': return duration(e);
        case 'retry': return e.retry;
        case 'members': return e.members ? e.members.total : 0;
        default: return 0; // name, created and priority do not change
    }
}

function upsert(list) {
    for (const e of list) {
        const prev = items.get(e.id);
        trackSpeed(e);
        items.set(e.id, e);
        if (!needSort && (!prev || !Object.is(sortKey(prev), sortKey(e)))) needSort = true;
        if (e.id === selectedId) selectedEntry = e;
    }
    schedule();
}

function remove(ids) {
    for (const id of ids) {
        if (items.delete(id)) needSort = true;
        speeds.delete(id);
    }
    schedule();
}

const pct = e => e.total > 0 ? (e.progress || 0) / e.total : (e.phase === 'Succeeded' ? 1 : 0);
// duration is the time from creation to completion, in seconds; 0 if unknown.
const duration = e => e.completed && e.created ? Math.max(0, e.completed - e.created) : 0;
const avgSpeed = e => {
    const d = duration(e);
    return d > 0 && e.phase === 'Succeeded' ? (e.total || e.progress || 0) / d : 0;
};
// sortKeys map an entry to the value the list is sorted by (ascending). Keys are computed once
// per entry before sorting rather than in every comparison.
const sortKeys = {
    status: e => PHASE_RANK[e.phase] * 1e11 - (e.created || 0), // phase, then newest first
    name: e => e.name,
    created: e => e.created || 0,
    updated: e => e.updated,
    progress: pct,
    size: e => e.total || 0,
    speed: e => (speeds.get(e.id) || {}).speed || avgSpeed(e),
    duration,
    priority: e => e.priority || 0,
    retry: e => e.retry || 0,
    members: e => (e.members && e.members.total) || 0,
};

function sortOrder() {
    const key = sortKeys[state.sort];
    const dir = state.order === 'desc' ? -1 : 1;
    const arr = new Array(items.size);
    let i = 0;
    for (const e of items.values()) arr[i++] = { k: key(e), id: e.id };
    arr.sort((a, b) => a.k < b.k ? -dir : a.k > b.k ? dir : a.id < b.id ? -1 : a.id > b.id ? 1 : 0);
    order = arr.map(x => x.id);
    needSort = false;
}

// ---------- Formatting ----------
const UNITS = ['B', 'KiB', 'MiB', 'GiB', 'TiB', 'PiB'];
// Narrow screens get one decimal less so that names keep more room.
const narrow = window.matchMedia('(max-width: 700px)');
function fmtBytes(n) {
    if (!n || n < 0) return '0 B';
    const i = Math.min(Math.floor(Math.log(n) / Math.log(1024)), UNITS.length - 1);
    return (n / 1024 ** i).toFixed(i ? (narrow.matches ? 1 : 2) : 0) + ' ' + UNITS[i];
}
function fmtDuration(s) {
    s = Math.max(0, Math.round(s));
    const h = Math.floor(s / 3600), m = Math.floor((s % 3600) / 60), sec = s % 60;
    return (h ? h + 'h ' : '') + (h || m ? m + 'm ' : '') + sec + 's';
}
const HTTP_STATUS = {
    300: 'Multiple Choices', 301: 'Moved Permanently', 302: 'Found', 304: 'Not Modified', 307: 'Temporary Redirect',
    308: 'Permanent Redirect', 400: 'Bad Request', 401: 'Unauthorized', 403: 'Forbidden', 404: 'Not Found',
    405: 'Method Not Allowed', 408: 'Request Timeout', 409: 'Conflict', 410: 'Gone', 416: 'Range Not Satisfiable',
    429: 'Too Many Requests', 500: 'Internal Server Error', 501: 'Not Implemented', 502: 'Bad Gateway',
    503: 'Service Unavailable', 504: 'Gateway Timeout',
};
const httpStatus = code => code + (HTTP_STATUS[code] ? ' ' + HTTP_STATUS[code] : '');
// fmtSpan formats seconds with the two largest units, e.g. "2d 3h", "45m", "30s".
function fmtSpan(s) {
    s = Math.max(0, Math.round(s));
    const units = [['d', 86400], ['h', 3600], ['m', 60], ['s', 1]];
    const out = [];
    for (const [u, n] of units) {
        if (s >= n || (u === 's' && !out.length)) {
            out.push(Math.floor(s / n) + u);
            s %= n;
            if (out.length === 2) break;
        } else if (out.length) {
            break;
        }
    }
    return out.join(' ');
}

const finished = e => e.phase === 'Succeeded' || e.phase === 'Failed' || e.phase === 'Partial';
// removalIn returns the seconds until a finished item is removed, or null if it is not scheduled.
function removalIn(e) {
    if (!e.ttl || !finished(e) || e.kind === 'group') return null;
    const done = e.completed || Math.floor(e.updated / 1000);
    return done + e.ttl - Date.now() / 1000;
}

function retentionOf(e) {
    if (e.kind === 'group') return 'follows its members';
    if (!e.ttl) return 'kept until deleted (no release TTL)';
    const keep = `kept ${fmtSpan(e.ttl)} after finishing`;
    const rm = removalIn(e);
    if (rm === null) return keep;
    const at = new Date(Date.now() + rm * 1000).toLocaleString();
    return rm > 0 ? `${keep}, removed at ${at} (in ${fmtSpan(rm)})` : `${keep}, removal due`;
}

function fmtTime(unixSec) {
    return unixSec ? new Date(unixSec * 1000).toLocaleString() : '-';
}
function tagColor(tag) {
    let h = 0;
    for (let i = 0; i < tag.length; i++) h = ((h << 5) - h + tag.charCodeAt(i)) | 0;
    return TAG_COLORS[Math.abs(h) % TAG_COLORS.length];
}
function el(tag, cls, text) {
    const n = document.createElement(tag);
    if (cls) n.className = cls;
    if (text !== undefined) n.textContent = text;
    return n;
}
function icon(name, cls = 'ico') {
    const svg = document.createElementNS('http://www.w3.org/2000/svg', 'svg');
    svg.setAttribute('class', cls);
    const use = document.createElementNS('http://www.w3.org/2000/svg', 'use');
    use.setAttribute('href', '#icon-' + name);
    svg.appendChild(use);
    return svg;
}

// Chunk / member breakdown as [class, text] pairs.
function breakdown(e) {
    const parts = [];
    if (e.members) {
        const m = e.members;
        parts.push(['c-ok', `${m.succeeded || 0}/${m.total} succeeded`]);
        if (m.failed) parts.push(['c-fail', m.failed + ' failed']);
        if (m.running) parts.push(['c-run', m.running + ' running']);
        if (m.pending) parts.push(['c-pen', m.pending + ' pending']);
        return parts;
    }
    const n = e.chunksNumber || 0;
    if (n > 1 || e.runningChunks || e.failedChunks) {
        if (e.runningChunks) parts.push(['c-run', e.runningChunks + ' running']);
        if (e.pendingChunks) parts.push(['c-pen', e.pendingChunks + ' pending']);
        if (e.failedChunks) parts.push(['c-fail', e.failedChunks + ' failed']);
        parts.push(['c-ok', (e.succeededChunks || 0) + '/' + n + ' chunks']);
    }
    return parts;
}

// memberBar paints a group's bar in segments: succeeded, failed, running, pending.
function memberBar(m) {
    const t = m.total || 1;
    let at = 0;
    const stops = [];
    for (const [n, color] of [[m.succeeded, 'var(--c-succeeded)'], [m.failed, 'var(--c-failed)'],
        [m.running, 'var(--c-running)'], [m.pending, 'var(--c-pending)']]) {
        if (!n) continue;
        const end = at + n / t * 100;
        stops.push(`${color} ${at.toFixed(2)}% ${end.toFixed(2)}%`);
        at = end;
    }
    stops.push(`var(--track) ${at.toFixed(2)}%`);
    return `linear-gradient(to right, ${stops.join(', ')})`;
}

function sizeText(e) {
    if (e.phase === 'Succeeded') return fmtBytes(e.total || e.progress);
    if (e.total > 0) return fmtBytes(e.progress) + ' / ' + fmtBytes(e.total);
    return e.progress ? fmtBytes(e.progress) : '';
}

// ---------- Virtual list ----------
const pool = [];

function makeRow() {
    const row = el('div', 'item');
    row.setAttribute('role', 'listitem');
    const top = el('div', 'line');
    const ic = icon('Pending');
    const kind = el('span', 'kind');
    const retry = el('span', 'retry');
    const code = el('span', 'code');
    const name = el('span', 'name');
    const tags = el('span', 'tags');
    const grp = el('span', 'grp');
    const right = el('span', 'right');
    top.append(ic, kind, code, retry, name, tags, grp, right);
    const bottom = el('div', 'line');
    const bar = el('div', 'bar');
    const fill = el('div', 'fill');
    bar.appendChild(fill);
    const err = el('span', 'err');
    const meta = el('span', 'meta');
    bottom.append(bar, err, meta);
    row.append(top, bottom);
    row._r = { use: ic.firstChild, kind, code, retry, name, tags, grp, right, bar, fill, err, meta };
    row._e = null;
    els.list.appendChild(row);
    return row;
}

function fillRow(row, e) {
    const r = row._r;
    const prev = row._e;
    row._e = e;
    row.dataset.id = e.id;
    // Rows are recycled: when this one now shows another entry, its bar jumps to the new
    // width instead of sliding from the old entry's, which made bars look swapped.
    row.classList.toggle('fresh', !prev || prev.id !== e.id);
    if (!prev || prev.phase !== e.phase) {
        row.dataset.phase = e.phase;
        r.use.setAttribute('href', '#icon-' + e.phase);
    }
    if (!prev || prev.kind !== e.kind) {
        r.kind.textContent = e.kind;
        row.classList.toggle('k-group', e.kind === 'group');
    }
    const showCode = e.statusCode && (e.phase === 'Failed' || e.retry || e.phase === 'Running') ? e.statusCode : 0;
    if (r.code._v !== showCode) {
        r.code._v = showCode;
        r.code.hidden = !showCode;
        r.code.textContent = showCode ? 'HTTP ' + showCode : '';
        r.code.title = showCode ? `Source answered ${httpStatus(showCode)}` : '';
        r.code.dataset.code = showCode || '';
    }
    if (!prev || prev.retry !== e.retry || prev.maxRetry !== e.maxRetry) {
        r.retry.hidden = !e.retry;
        r.retry.textContent = e.retry ? '↻ ' + e.retry + (e.maxRetry ? '/' + e.maxRetry : '') : '';
        r.retry.title = e.retry ? `Retried ${e.retry} times` + (e.maxRetry ? ` of at most ${e.maxRetry}` : '') : '';
    }
    if (!prev || prev.name !== e.name) {
        r.name.textContent = e.name;
        r.name.title = e.name;
    }
    const tagKey = (e.tags || []).join('\u0000');
    if (r.tags._key !== tagKey) {
        r.tags._key = tagKey;
        r.tags.replaceChildren(...(e.tags || []).map(t => {
            const s = el('span', 'tag', t);
            s.style.backgroundColor = tagColor(t);
            s.dataset.tag = t;
            s.title = 'Filter by tag ' + t;
            return s;
        }));
    }
    if (!prev || prev.group !== e.group) {
        r.grp.textContent = e.group ? '⊂ ' + e.group : '';
        r.grp.dataset.group = e.group || '';
        r.grp.title = e.group ? 'Filter by group ' + e.group : '';
    }
    r.right.textContent = sizeText(e);

    const errText = (e.errors || []).join(' | ');
    const showErr = !!errText;
    r.err.hidden = !showErr;
    r.bar.hidden = showErr || !(e.total > 0 || e.members);
    let width = '0';
    if (e.members) {
        // Groups show how their members are doing rather than bytes.
        r.bar.style.background = memberBar(e.members);
        r.bar.title = breakdown(e).map(p => p[1]).join(', ');
    } else if (r.bar.style.background) {
        r.bar.style.background = '';
        r.bar.title = '';
    }
    if (showErr) {
        if (r.err.textContent !== errText) {
            r.err.textContent = errText;
            r.err.title = errText;
        }
    } else if (e.total > 0 && !e.members) {
        let p = Math.round(pct(e) * 1000) / 10;
        if (p >= 100 && e.progress !== e.total) p = 99.9;
        width = p + '%';
    }
    // Always set, so that a hidden bar does not keep the width of the entry shown before.
    if (r.fill.style.width !== width) r.fill.style.width = width;

    const parts = [];
    const sp = speeds.get(e.id);
    if (e.phase === 'Running' && sp && sp.speed > 0) {
        if (sp.eta) parts.push(['eta', '⏱ ' + fmtDuration(sp.eta)]);
        parts.push(['speed', '↓ ' + fmtBytes(sp.speed) + '/s']);
    }
    if (e.phase === 'Running' && e.total > 0) parts.push(['', (Math.min(pct(e), 0.999) * 100).toFixed(1) + '%']);
    if (e.phase === 'Succeeded' && duration(e)) {
        parts.push(['eta', fmtDuration(duration(e))]);
        if (avgSpeed(e)) parts.push(['speed', 'avg ' + fmtBytes(avgSpeed(e)) + '/s']);
    }
    if (e.handler && (e.phase === 'Running' || e.phase === 'Failed')) parts.push(['handler', '@' + e.handler]);
    const rm = removalIn(e);
    if (rm !== null) parts.push(['expire', rm > 0 ? 'removed in ' + fmtSpan(rm) : 'removal due']);
    parts.push(...breakdown(e));
    const metaKey = parts.map(p => p[0] + ':' + p[1]).join('|');
    if (r.meta._key !== metaKey) {
        r.meta._key = metaKey;
        r.meta.replaceChildren(...parts.map(([c, t]) => el('span', c, t)));
    }
    row.classList.toggle('sel', e.id === selectedId);
}

let listTop = 0;
function measure() {
    listTop = els.list.getBoundingClientRect().top + window.scrollY;
}

function renderList() {
    const n = order.length;
    els.list.style.height = (n * ROW_H) + 'px';
    els.empty.hidden = !(ready && n === 0);
    const viewTop = window.scrollY - listTop;
    const start = Math.max(0, Math.floor(viewTop / ROW_H) - OVERSCAN);
    const end = Math.min(n, Math.ceil((viewTop + window.innerHeight) / ROW_H) + OVERSCAN);
    const count = Math.max(0, end - start);
    while (pool.length < count) pool.push(makeRow());
    for (let i = 0; i < pool.length; i++) {
        const row = pool[i];
        if (i >= count) {
            if (!row.hidden) { row.hidden = true; row._e = null; }
            continue;
        }
        const idx = start + i;
        const e = items.get(order[idx]);
        row.hidden = false;
        if (row._idx !== idx) {
            row._idx = idx;
            row.style.transform = `translateY(${idx * ROW_H}px)`;
        }
        if (row._e !== e) fillRow(row, e);
        else row.classList.toggle('sel', e.id === selectedId);
    }
}

// ---------- Summary, facets and filter bar ----------
function renderSummary() {
    const html = facets ? `<span>Total <b>${facets.global.total.toLocaleString()}</b></span>` : '';
    if (els.summary._html !== html) {
        els.summary._html = html;
        els.summary.innerHTML = html;
    }
}

// runnerRank puts runners that take chunks first and lost ones last.
const RUNNER_RANK = { Ready: 0, '': 0, Draining: 1, Unknown: 2 };
const runnerRank = r => (RUNNER_RANK[r.phase || ''] ?? 1) + (r.unschedulable && r.phase === 'Ready' ? 1 : 0);

// runnerState is the label of a runner's phase, or '' for a runner too old to report itself.
function runnerState(r) {
    if (!r.phase) return '';
    if (r.phase === 'Ready' && r.unschedulable) return 'Cordoned';
    return r.phase;
}

function runnerTitle(r) {
    const lines = [r.name];
    if (!r.phase) {
        lines.push('Reports no Runner object (older runner); claims chunks itself');
    } else {
        lines.push('Phase: ' + r.phase + (r.unschedulable ? ' (unschedulable)' : ''));
        if (r.phase === 'Unknown') lines.push('Stopped reporting itself; its chunks were handed back');
        if (r.capacity) lines.push(`Capacity: ${r.capacity} chunks` + (r.lightCapacity ? `, ${r.lightCapacity} light` : ', light chunks shared'));
        if (r.bandwidth) lines.push(`Bandwidth: ${fmtBytes(r.bandwidth)}/s, using ${Math.round(r.speed / r.bandwidth * 100)}%`);
        if (r.upload) lines.push(`Upload: ${fmtBytes(r.upload)}/s`);
        for (const h of r.hosts || []) {
            let line = `  ${h.upload ? '↑' : '↓'} ${h.host}: ${fmtBytes(h.speed || 0)}/s`;
            if (h.running) line += `, ${h.running} in flight`;
            if (h.throttled > Date.now()) line += `, throttled for ${fmtSpan((h.throttled - Date.now()) / 1000)}`;
            lines.push(line);
        }
        if (r.version) lines.push('Version: ' + r.version);
        if (r.heartbeat) lines.push(`Last heartbeat: ${new Date(r.heartbeat).toLocaleString()} (${fmtSpan((Date.now() - r.heartbeat) / 1000)} ago)`);
    }
    lines.push(state.handlers.includes(r.name) ? 'Click to remove filter' : 'Click to filter by ' + r.name);
    return lines.join('\n');
}

function renderRunners() {
    const runners = [...((facets && facets.global.runners) || [])].sort((a, b) =>
        runnerRank(a) - runnerRank(b) || b.speed - a.speed || (a.name < b.name ? -1 : 1));
    let speed = 0, running = 0, lost = 0;
    for (const r of runners) {
        speed += r.speed;
        running += r.running;
        if (r.phase === 'Unknown') lost++;
    }
    els.runners.hidden = runners.length === 0;
    els.runnersSummary.innerHTML = `Runners <b>${runners.length}</b>` +
        (lost ? ` · <span class="runner-lost"><b>${lost}</b> unknown</span>` : '') +
        `<span class="wide"> · ${running} running</span> · <span class="speed">↓ <b>${fmtBytes(speed)}/s</b></span>`;
    const max = Math.max(1, ...runners.map(r => r.speed));
    els.runnerRows.replaceChildren(...runners.map(r => {
        const tr = el('tr');
        tr.classList.toggle('on', state.handlers.includes(r.name));
        const st = runnerState(r);
        tr.dataset.phase = st;
        const name = el('td', 'rname');
        name.append(el('span', '', r.name));
        if (st) name.append(el('span', 'rphase', st));
        if ((r.hosts || []).some(h => h.throttled > Date.now())) name.append(el('span', 'rphase rthrottled', 'Throttled'));
        const bar = el('div', 'rbar');
        bar.style.width = (r.speed / max * 100).toFixed(1) + '%';
        const sp = el('td', 'speed');
        sp.append(el('span', '', fmtBytes(r.speed) + '/s' + (r.bandwidth ? ' / ' + fmtBytes(r.bandwidth) + '/s' : '')), bar);
        tr.append(name, el('td', '', r.capacity ? `${r.running} / ${r.capacity}` : String(r.running)), sp);
        tr.title = runnerTitle(r);
        tr.onclick = () => {
            state.handlers = state.handlers.includes(r.name)
                ? state.handlers.filter(v => v !== r.name)
                : [...state.handlers, r.name];
            els.runners.open = false;
            filtersChanged();
        };
        return tr;
    }));
}

function renderFacets() {
    if (!facets) return;
    const counts = facets.counts || {};
    for (const b of els.phaseTabs.querySelectorAll('button')) {
        const ph = b.dataset.phase;
        b.querySelector('.count').textContent = (counts[ph] || 0).toLocaleString();
    }
    const kinds = facets.global.kinds || {};
    const viewCounts = { items: (kinds.blob || 0) + (kinds.chunk || 0), groups: kinds.group || 0 };
    for (const b of els.views.querySelectorAll('button')) {
        b.querySelector('.count').textContent = viewCounts[b.dataset.view].toLocaleString();
    }
    for (const b of els.kinds.querySelectorAll('button')) {
        b.querySelector('.count').textContent = (kinds[b.dataset.kind] || 0).toLocaleString();
    }

    fillSelect(els.tagSelect, facets.global.tags, state.tags, 'Tag');
    fillSelect(els.handlerSelect, facets.global.handlers, state.handlers, 'Handler');
    fillSelect(els.sourceSelect, facets.global.sources, state.sources, 'Source');
    fillSelect(els.codeSelect, facets.global.codes, state.codes, 'Status code');
    renderRunners();
    // Group suggestions
    const groups = facets.global.groups || [];
    const groupKey = groups.map(g => g.name + g.count).join('|');
    if (els.groupList._key !== groupKey) {
        els.groupList._key = groupKey;
        els.groupList.replaceChildren(...groups.map(g => {
            const o = document.createElement('option');
            o.value = g.name;
            o.label = `${g.count} members`;
            return o;
        }));
    }
    renderResultInfo();
}

// fillSelect lists facet values not selected yet as options of an "add filter" select.
function fillSelect(select, values, selected, label) {
    values = values || [];
    const key = values.map(v => v.name + '=' + v.count).join('|') + '#' + selected.join('|');
    if (select._key === key) return;
    select._key = key;
    const opts = [new Option(values.length ? '+ ' + label : 'No ' + label.toLowerCase(), '')];
    for (const v of values) {
        if (!selected.includes(v.name)) opts.push(new Option(`${v.name} (${v.count})`, v.name));
    }
    select.replaceChildren(...opts);
    select.disabled = values.length === 0 && selected.length === 0;
}

// retentionText describes how long finished items stay, from the release TTLs of all items.
function retentionText() {
    const ttls = (facets && facets.global.ttls) || [];
    let without = 0;
    const secs = [];
    for (const t of ttls) {
        const n = Number(t.name);
        if (n > 0) secs.push(n); else without += t.count;
    }
    const detail = ttls.slice().sort((a, b) => Number(a.name) - Number(b.name))
        .map(t => `${Number(t.name) > 0 ? 'removed ' + fmtSpan(Number(t.name)) + ' after finishing' : 'kept until deleted'}: ${t.count.toLocaleString()} items`)
        .join('\n');
    if (!secs.length) {
        return { text: 'finished items are kept until deleted (no release TTL set)', detail };
    }
    const lo = Math.min(...secs), hi = Math.max(...secs);
    let text = `finished items are removed ${fmtSpan(lo)}${hi > lo ? '–' + fmtSpan(hi) : ''} after they finish`;
    if (without) text += `, ${without.toLocaleString()} without a TTL are kept until deleted`;
    return { text, detail };
}

function renderResultInfo() {
    const shown = items.size;
    if (!ready) {
        els.resultInfo.textContent = 'Loading…';
        return;
    }
    let text = `${shown.toLocaleString()} matching ${groupsView() ? 'groups' : 'items'}, as currently stored in the cluster`;
    if (oldestCreated) text += ` (oldest created ${fmtSpan(Date.now() / 1000 - oldestCreated)} ago)`;
    let title = 'The list only holds Blobs and Chunks that still exist; removed ones are gone from it.';
    if (facets) {
        const r = retentionText();
        text += ' · ' + r.text;
        if (r.detail) title += '\n\n' + r.detail;
    }
    if (els.resultInfo.textContent !== text) els.resultInfo.textContent = text;
    els.resultInfo.title = title;
}

const SEARCH_HINT = {
    items: 'Search name, group, tag, source, handler, error   ( -word excludes, / to focus )',
    groups: 'Search group name   ( -word excludes, / to focus )',
};

function renderFilterBar() {
    document.body.dataset.view = state.view;
    for (const b of els.views.querySelectorAll('button')) {
        b.setAttribute('aria-selected', b.dataset.view === state.view);
    }
    els.q.placeholder = SEARCH_HINT[state.view];
    for (const o of els.sort.options) o.disabled = !sortAllowed(o.value, state.view);
    for (const b of els.phaseTabs.querySelectorAll('button')) {
        const ph = b.dataset.phase;
        b.classList.toggle('on', state.phases.has(ph));
        b.setAttribute('aria-pressed', b.classList.contains('on'));
    }
    for (const b of els.kinds.querySelectorAll('button')) {
        b.classList.toggle('on', state.kinds.has(b.dataset.kind));
        b.setAttribute('aria-pressed', b.classList.contains('on'));
    }
    if (document.activeElement !== els.q) els.q.value = state.q;
    if (document.activeElement !== els.group) els.group.value = state.group;
    els.errors.setAttribute('aria-pressed', state.errors);
    els.retried.setAttribute('aria-pressed', state.retried);
    els.sort.value = state.sort;
    els.order.textContent = state.order === 'asc' ? '↑' : '↓';

    const pill = (text, color, onRemove) => {
        const p = el('span', 'pill', text);
        p.style.backgroundColor = color;
        const x = el('button', '', '×');
        x.type = 'button';
        x.title = 'Remove filter';
        x.onclick = () => { onRemove(); filtersChanged(); };
        p.appendChild(x);
        return p;
    };
    const pills = groupsView() ? [] : [
        ...state.tags.map(t => pill(t, tagColor(t), () => { state.tags = state.tags.filter(v => v !== t); })),
        ...state.handlers.map(h => pill('handler: ' + h, '#5D4037', () => { state.handlers = state.handlers.filter(v => v !== h); })),
        ...state.sources.map(h => pill('source: ' + h, '#00695C', () => { state.sources = state.sources.filter(v => v !== h); })),
        ...state.codes.map(c => pill('HTTP ' + c, '#B71C1C', () => { state.codes = state.codes.filter(v => v !== c); })),
    ];
    if (state.group && !groupsView()) {
        const p = el('span', 'pill', 'group: ');
        p.style.backgroundColor = '#546E7A';
        const open = el('a', 'pill-link', state.group);
        open.href = '#';
        open.title = 'Open the group in the Groups view';
        open.onclick = ev => { ev.preventDefault(); openGroup(state.group); };
        const x = el('button', '', '×');
        x.type = 'button';
        x.title = 'Remove filter';
        x.onclick = () => { state.group = ''; filtersChanged(); };
        p.append(open, x);
        pills.push(p);
    }
    els.active.replaceChildren(...pills);
    requestAnimationFrame(updateFades);
}

// ---------- Rendering loop ----------
let frame = 0;
function schedule() {
    if (!frame) frame = requestAnimationFrame(flushRender);
}
let oldestCreated = 0;
function flushRender() {
    frame = 0;
    if (needSort) {
        // Membership may have changed: recompute how far back the list goes.
        oldestCreated = 0;
        for (const e of items.values()) {
            if (e.created > 0 && (!oldestCreated || e.created < oldestCreated)) oldestCreated = e.created;
        }
        sortOrder();
    }
    renderList();
    renderSummary();
    renderResultInfo();
    if (selectedId && !els.drawer.hidden) renderDrawer(false);
}
window.addEventListener('scroll', schedule, { passive: true });
narrow.addEventListener('change', () => {
    for (const row of pool) row._e = null;
    schedule();
});
// Countdowns and "ago" texts depend on the clock: refresh visible rows twice a minute.
setInterval(() => {
    for (const row of pool) row._e = null;
    drawerEntry = null;
    schedule();
}, 30000);
window.addEventListener('resize', () => { measure(); schedule(); });
new ResizeObserver(() => { measure(); schedule(); updateFades(); }).observe(els.filters);

// Rows of controls scroll sideways when they do not fit; mark the sides that hide controls.
function updateFades() {
    for (const row of els.filters.querySelectorAll('.frow')) {
        const max = row.scrollWidth - row.clientWidth;
        row.classList.toggle('more-left', max > 1 && row.scrollLeft > 1);
        row.classList.toggle('more-right', max > 1 && row.scrollLeft < max - 1);
    }
}
for (const row of els.filters.querySelectorAll('.frow')) {
    row.addEventListener('scroll', updateFades, { passive: true });
}

// ---------- Drawer ----------
let membersFor = null;
let membersCache = null; // members of membersFor; null while loading
let membersError = null; // why loading them failed
let membersBox = null;   // the element showing them; replaced on every drawer render

function openDrawer(id, entry) {
    selectedId = id;
    selectedEntry = entry || items.get(id) || null;
    membersFor = null;
    els.drawer.hidden = false;
    renderDrawer(true);
    schedule();
}

function closeDrawer() {
    els.drawer.hidden = true;
    selectedId = null;
    selectedEntry = null;
    state.id = '';
    writeURL();
    schedule();
}

let drawerEntry = null;
function renderDrawer(force) {
    const e = items.get(selectedId) || selectedEntry;
    if (!e) {
        els.dTitle.textContent = selectedId + ' (no longer available)';
        return;
    }
    if (!force && e === drawerEntry) return;
    drawerEntry = e;
    els.dTitle.textContent = e.name;
    els.dIcon.firstElementChild.setAttribute('href', '#icon-' + e.phase);

    const dl = el('dl');
    const row = (k, v) => { dl.append(el('dt', '', k)); const d = el('dd'); d.append(v); dl.append(d); };
    row('ID', e.id);
    row('Kind', e.kind);
    row('Phase', e.phase);
    if (e.group) {
        const a = el('a', 'link-btn', e.group);
        a.href = '#';
        a.title = 'Open the group in the Groups view';
        a.onclick = ev => { ev.preventDefault(); openGroup(e.group); };
        const members = el('a', 'link-btn', 'list members');
        members.href = '#';
        members.title = 'List the members of the group in the Items view';
        members.onclick = ev => { ev.preventDefault(); setGroup(e.group); };
        const box = el('span');
        box.append(a, ' · ', members);
        row('Group', box);
    }
    if (e.tags && e.tags.length) row('Tags', e.tags.join(', '));
    if (e.total) row('Size', fmtBytes(e.total));
    if (e.progress || e.total) row('Progress', `${fmtBytes(e.progress)}${e.total ? ` (${(pct(e) * 100).toFixed(1)}%)` : ''}`);
    const sp = speeds.get(e.id);
    if (sp && sp.speed) row('Speed', `${fmtBytes(sp.speed)}/s${sp.eta ? ', ETA ' + fmtDuration(sp.eta) : ''}`);
    if (e.sources && e.sources.length) row('Source', e.sources.join(', '));
    if (e.handler) row('Handler', e.handler);
    if (e.priority) row('Priority', String(e.priority));
    if (e.statusCode) row('Source status', httpStatus(e.statusCode));
    if (e.retry || e.maxRetry) row('Retries', `${e.retry || 0}${e.maxRetry ? ' of ' + e.maxRetry : ''}`);
    if (e.chunksNumber) row('Chunks', `${e.succeededChunks || 0} succeeded, ${e.runningChunks || 0} running, ${e.pendingChunks || 0} pending, ${e.failedChunks || 0} failed of ${e.chunksNumber}`);
    if (e.members) row('Members', breakdown(e).map(p => p[1]).join(', '));
    row('Created', fmtTime(e.created));
    if (e.completed) row('Completed', fmtTime(e.completed));
    if (duration(e)) row('Duration', fmtDuration(duration(e)) + (avgSpeed(e) ? `, avg ${fmtBytes(avgSpeed(e))}/s` : ''));
    row('Updated', new Date(e.updated).toLocaleString());
    row('Retention', retentionOf(e));

    const nodes = [dl];
    if (e.errors && e.errors.length) {
        nodes.push(el('h3', '', 'Errors'), el('pre', '', e.errors.join('\n')));
    }
    if (e.kind === 'group') {
        const bar = el('div', 'bar members-bar');
        bar.style.background = memberBar(e.members || {});
        const actions = el('div', 'member-actions');
        const btn = (label, phases) => {
            const b = el('button', 'ctl', label);
            b.type = 'button';
            b.onclick = () => showGroup(e.name, phases);
            return b;
        };
        if (e.members && e.members.failed) actions.append(btn(`List failed members (${e.members.failed})`, ['Failed']));
        actions.append(btn('List all members in Items', viewPhases('items')));
        const box = el('div', 'members');
        nodes.push(el('h3', '', 'Members'), bar, actions, box);
        renderMembers(box, e.name);
    }
    els.dBody.replaceChildren(...nodes);
}

// renderMembers lists a group's members by phase, failed first, with the failure of each.
function renderMembers(box, name) {
    membersBox = box;
    const fill = () => {
        const box = membersBox;
        // A re-render while loading or after a failure keeps showing that state.
        if (membersError) { box.replaceChildren(el('p', 'err', String(membersError))); return; }
        if (!membersCache) { box.replaceChildren(el('p', '', 'Loading…')); return; }
        const byPhase = { Failed: [], Running: [], Pending: [], Succeeded: [] };
        // Parts of another member (chunks of a blob) are not listed, unless there is nothing else.
        const primary = membersCache.filter(m => !m.part);
        const list = primary.length ? primary : membersCache;
        for (const m of list) (byPhase[m.phase] || byPhase.Pending).push(m);
        const sections = [];
        for (const [phase, list] of Object.entries(byPhase)) {
            if (!list.length) continue;
            const ul = el('ul');
            ul.append(...list.map(m => {
                const li = el('li');
                const main = el('div', 'line');
                main.append(icon(m.phase), el('span', 'name', m.name));
                if (m.statusCode) main.append(el('span', 'code', 'HTTP ' + m.statusCode));
                main.append(el('span', 'right', sizeText(m)));
                li.append(main);
                if (m.errors && m.errors.length) {
                    const err = el('div', 'err', m.errors.join(' | '));
                    err.title = m.errors.join('\n');
                    li.append(err);
                }
                li.onclick = () => selectItem(m.id, m);
                return li;
            }));
            sections.push(el('h4', 'c-' + { Failed: 'fail', Running: 'run', Pending: 'pen', Succeeded: 'ok' }[phase], `${phase} · ${list.length}`), ul);
        }
        box.replaceChildren(...sections);
    };
    if (membersFor === name) { fill(); return; }
    membersFor = name;
    membersCache = null;
    membersError = null;
    fill();
    getJSON('group?name=' + encodeURIComponent(name))
        .then(list => { if (membersFor === name) { membersCache = list; fill(); } })
        .catch(err => { if (membersFor === name) { membersError = err; fill(); } });
}

// showGroup lists the members of a group in the given phases, in the items view.
function showGroup(name, phases) {
    state.view = 'items';
    state.group = name;
    state.phases = new Set(phases);
    state.kinds = new Set();
    filtersChanged();
    window.scrollTo({ top: 0 });
}

// openGroup switches to the groups view and selects a group there.
function openGroup(name) {
    setView('groups', false);
    state.phases = new Set(PHASES);
    state.q = '';
    state.id = 'group:' + name;
    appliedId = null;
    filtersChanged();
}

// fitPhases drops the phases the view has no tab for, falling back to the default.
function fitPhases() {
    const allowed = viewPhases(state.view);
    for (const ph of [...state.phases]) if (!allowed.includes(ph)) state.phases.delete(ph);
    if (!state.phases.size) state.phases = defaultPhases();
}

// setView switches between the items and the groups view.
function setView(view, reconnect = true) {
    if (view === state.view) return;
    state.view = view;
    fitPhases();
    if (!sortAllowed(state.sort, view)) {
        state.sort = 'status';
        state.order = DEFAULT_ORDER.status;
    }
    if (!els.drawer.hidden) closeDrawer();
    if (reconnect) {
        filtersChanged();
        window.scrollTo({ top: 0 });
    }
}

function selectItem(id, fallback) {
    state.id = id;
    appliedId = id;
    openDrawer(id, fallback);
    writeURL();
    scrollToItem(id);
}

function scrollToItem(id) {
    if (needSort) sortOrder();
    const idx = order.indexOf(id);
    if (idx < 0) return false;
    const y = listTop + idx * ROW_H;
    const headerH = els.filters.getBoundingClientRect().height;
    if (y < window.scrollY + headerH || y + ROW_H > window.scrollY + window.innerHeight) {
        window.scrollTo({ top: y - headerH - 8, behavior: 'instant' });
    }
    return true;
}

// applySelection opens the item named by the URL, once per id.
let appliedId = null;
function applySelection() {
    const id = state.id;
    if (!id) { appliedId = null; return; }
    if (appliedId === id || !ready) return;
    appliedId = id;
    if (items.has(id)) {
        scrollToItem(id);
        openDrawer(id);
    } else if (id.startsWith('group:')) {
        openDrawer(id, null);
        getJSON('group?name=' + encodeURIComponent(id.slice(6))).then(list => {
            if (selectedId === id && list.length) {
                const done = list.filter(m => m.phase === 'Succeeded').length;
                selectedEntry = { id, kind: 'group', name: id.slice(6), phase: done === list.length ? 'Succeeded' : 'Running', updated: Date.now(), members: { total: list.length } };
                renderDrawer(true);
            }
        }).catch(err => console.error('group', id, err));
    }
}

// Back/forward or an edited URL: adopt the new state, reconnecting only if the server filter changed.
window.addEventListener('hashchange', () => {
    const before = serverQuery().toString();
    readURL();
    writeURL(); // normalize, e.g. a bare #group:x anchor; replaceState fires no hashchange
    renderFilterBar();
    if (serverQuery().toString() !== before) connect();
    else { needSort = true; schedule(); }
    if (!state.id && !els.drawer.hidden) {
        els.drawer.hidden = true;
        selectedId = null;
        selectedEntry = null;
    }
    appliedId = null;
    applySelection();
});

// ---------- Streaming ----------
let es = null;
let retryDelay = 1000;
let retryTimer = 0;

function setConn(s, text) {
    els.conn.dataset.state = s;
    els.conn.textContent = text || s;
    els.conn.title = text || s;
}

// While a new snapshot loads, the old list stays on screen (dimmed after a moment)
// and the new entries are staged; they replace the list in one frame on READY.
let staging = null;
let stagingFacets = null;
let dimTimer = 0;

function beginLoad() {
    staging = new Map();
    stagingFacets = null;
    clearTimeout(dimTimer);
    dimTimer = setTimeout(() => els.list.classList.add('loading'), 200);
}

function finishLoad() {
    items.clear();
    for (const [id, e] of staging) {
        items.set(id, e);
        trackSpeed(e);
        if (id === selectedId) selectedEntry = e;
    }
    for (const id of speeds.keys()) {
        if (!staging.has(id)) speeds.delete(id);
    }
    staging = null;
    if (stagingFacets) {
        facets = stagingFacets;
        stagingFacets = null;
        renderFacets();
    }
    needSort = true;
    ready = true;
    clearTimeout(dimTimer);
    els.list.classList.remove('loading');
    schedule();
}

function connect() {
    clearTimeout(retryTimer);
    if (es) es.close();
    beginLoad();
    setConn('connecting', 'loading');
    const src = new EventSource(apiURL('events?' + serverQuery().toString()));
    es = src;
    const json = fn => ev => {
        if (es !== src) return;
        let data;
        try { data = JSON.parse(ev.data); } catch (err) { console.error('bad event', ev.type, err); return; }
        fn(data);
    };
    src.addEventListener('HELLO', json(beginLoad));
    src.addEventListener('SNAPSHOT', json(list => {
        if (!staging) return upsert(list);
        for (const e of list) staging.set(e.id, e);
    }));
    src.addEventListener('READY', json(() => {
        finishLoad();
        retryDelay = 1000;
        setConn('live');
        requestAnimationFrame(applySelection);
    }));
    src.addEventListener('UPSERT', json(upsert));
    src.addEventListener('REMOVE', json(remove));
    src.addEventListener('FACETS', json(f => {
        if (staging) { stagingFacets = f; return; }
        facets = f; renderFacets(); renderSummary();
    }));
    src.addEventListener('RESET', () => setConn('connecting', 'resyncing'));
    src.onerror = () => {
        if (es !== src) return;
        if (src.readyState === EventSource.CLOSED) {
            setConn('error', `disconnected, retrying in ${Math.round(retryDelay / 1000)}s`);
            retryTimer = setTimeout(connect, retryDelay);
            retryDelay = Math.min(retryDelay * 2, 30000);
        } else {
            setConn('connecting', 'reconnecting');
        }
    };
}

// ---------- Filter interactions ----------
let connectTimer = 0;
function filtersChanged(delay = 0) {
    writeURL();
    renderFilterBar();
    clearTimeout(connectTimer);
    connectTimer = setTimeout(connect, delay);
}

function setGroup(name) {
    setView('items', false);
    state.group = name;
    filtersChanged();
    window.scrollTo({ top: 0 });
}

els.phaseTabs.addEventListener('click', ev => {
    const b = ev.target.closest('button');
    if (!b) return;
    const ph = b.dataset.phase;
    if (ev.ctrlKey || ev.metaKey || ev.shiftKey) {
        state.phases.has(ph) ? state.phases.delete(ph) : state.phases.add(ph);
    } else if (state.phases.size === 1 && state.phases.has(ph)) {
        state.phases = defaultPhases(); // clicking the only selected phase goes back to the default
    } else {
        state.phases = new Set([ph]);
    }
    if (!state.phases.size) state.phases = defaultPhases();
    filtersChanged();
});

els.views.addEventListener('click', ev => {
    const b = ev.target.closest('button');
    if (b) setView(b.dataset.view);
});

els.kinds.addEventListener('click', ev => {
    const b = ev.target.closest('button');
    if (!b) return;
    const k = b.dataset.kind;
    state.kinds.has(k) ? state.kinds.delete(k) : state.kinds.add(k);
    if (state.kinds.size === KINDS.length) state.kinds.clear();
    filtersChanged();
});

els.q.addEventListener('input', () => { state.q = els.q.value; filtersChanged(250); });
els.group.addEventListener('change', () => { state.group = els.group.value.trim(); filtersChanged(); });
els.group.addEventListener('keydown', ev => { if (ev.key === 'Enter') els.group.blur(); });
for (const [select, key] of [[els.tagSelect, 'tags'], [els.handlerSelect, 'handlers'], [els.sourceSelect, 'sources'], [els.codeSelect, 'codes']]) {
    select.addEventListener('change', () => {
        const v = select.value;
        if (v && !state[key].includes(v)) { state[key].push(v); filtersChanged(); }
        select.value = '';
    });
}
els.retried.addEventListener('click', () => { state.retried = !state.retried; filtersChanged(); });
els.errors.addEventListener('click', () => { state.errors = !state.errors; filtersChanged(); });
els.sort.addEventListener('change', () => {
    state.sort = els.sort.value;
    state.order = DEFAULT_ORDER[state.sort];
    writeURL(); renderFilterBar();
    needSort = true; schedule();
});
els.order.addEventListener('click', () => {
    state.order = state.order === 'asc' ? 'desc' : 'asc';
    writeURL(); renderFilterBar();
    needSort = true; schedule();
});
els.clear.addEventListener('click', () => {
    Object.assign(state, {
        phases: defaultPhases(), kinds: new Set(), tags: [], handlers: [], sources: [], codes: [], group: '', q: '',
        errors: false, retried: false,
    });
    filtersChanged();
});

els.list.addEventListener('click', ev => {
    const tag = ev.target.closest('.tag');
    if (tag) {
        ev.stopPropagation();
        if (!state.tags.includes(tag.dataset.tag)) { state.tags.push(tag.dataset.tag); filtersChanged(); }
        return;
    }
    const code = ev.target.closest('.code');
    if (code && code.dataset.code) {
        ev.stopPropagation();
        if (!state.codes.includes(code.dataset.code)) { state.codes.push(code.dataset.code); filtersChanged(); }
        return;
    }
    const grp = ev.target.closest('.grp');
    if (grp && grp.dataset.group) {
        setGroup(grp.dataset.group);
        return;
    }
    const row = ev.target.closest('.item');
    if (row && row.dataset.id) selectItem(row.dataset.id);
});

els.dClose.addEventListener('click', closeDrawer);
document.addEventListener('click', ev => {
    if (els.runners.open && !els.runners.contains(ev.target)) els.runners.open = false;
});
document.addEventListener('keydown', ev => {
    if (ev.key === 'Escape' && els.runners.open) { els.runners.open = false; return; }
    if (ev.key === 'Escape' && !els.drawer.hidden) closeDrawer();
    if (ev.key === '/' && document.activeElement.tagName !== 'INPUT') {
        ev.preventDefault();
        els.q.focus();
    }
});

// ---------- Boot ----------
readURL();
writeURL();
renderFilterBar();
measure();
connect();
