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
// On a touch screen there is no Ctrl+Click to pick several phases with: a tap adds or removes one.
const coarsePointer = window.matchMedia('(pointer: coarse)');
// Kinds listed by the items view; groups have a view of their own.
const KINDS = ['blob', 'chunk'];
const VIEWS = ['items', 'groups', 'runners'];
// Sorts each view offers besides the common ones. A group outlives its members, so it
// has no creation time, progress or duration to sort by, but work left and a last activity.
const COMMON_SORTS = ['status', 'name', 'speed'];
const VIEW_SORTS = {
    items: ['created', 'updated', 'progress', 'size', 'duration', 'priority', 'retry'],
    groups: ['size', 'members', 'remaining', 'active'],
    runners: ['created', 'load', 'heartbeat'],
};
const sortAllowed = (sort, view) => COMMON_SORTS.includes(sort) || VIEW_SORTS[view].includes(sort);
// What a runner is doing: its phase, Cordoned for a Ready one that is unschedulable,
// Legacy for a runner too old to report a Runner object.
const RUNNER_STATUSES = ['Ready', 'Cordoned', 'Draining', 'Unknown', 'Legacy'];
const OVERSCAN = 8;
const TAG_COLORS = ['#607D8B', '#795548', '#00897B', '#388E3C', '#1976D2', '#7B1FA2', '#C2185B', '#F57C00'];
const DEFAULT_ORDER = {
    status: 'asc', name: 'asc', created: 'desc', updated: 'desc', progress: 'desc', size: 'desc', speed: 'desc',
    duration: 'desc', priority: 'desc', retry: 'desc', members: 'desc', load: 'desc', heartbeat: 'desc',
    remaining: 'desc', active: 'desc',
};

const $ = id => document.getElementById(id);
// apiURL is relative to the page, so the UI works under any path prefix (e.g. behind a proxy at /cidn/).
const apiURL = path => 'api/' + path;

// getText fetches an API path, failing with the HTTP status of an answer that is an error.
const getText = path => fetch(apiURL(path)).then(r => {
    if (!r.ok) throw Object.assign(new Error(`${r.status} ${r.statusText}`.trim()), { status: r.status });
    return r.text();
});
const getJSON = path => getText(path).then(JSON.parse);
const els = {
    list: $('list'), empty: $('empty'), conn: $('conn'), views: $('views'),
    phaseTabs: $('phase-tabs'), kinds: $('kinds'), q: $('q'), tagSelect: $('tag-select'),
    handlerSelect: $('handler-select'), sourceSelect: $('source-select'), codeSelect: $('code-select'), retried: $('retried'),
    runnerStates: $('runner-states'), runnerGrid: $('runner-grid'), runnerEmpty: $('runner-empty'),
    group: $('group'), groupList: $('group-list'), groupHead: $('group-head'), errors: $('errors'),
    sort: $('sort'), order: $('order'), clear: $('clear'), active: $('active-filters'),
    resultInfo: $('result-info'), filters: $('filters'),
    drawer: $('drawer'), dTitle: $('d-title'), dIcon: $('d-icon'), dBody: $('d-body'), dClose: $('d-close'),
};
// Rows take a slot each: an entry of its own a tall one, a chunk listed with its blob a
// short one. The gap after an entry, or after the last chunk of a blob, is part of the slot.
// The sizes come from the stylesheet, where they depend on the view and the width.
let rowH = 64, subH = 32, rowGap = 6;
const cssPx = (name, fallback) => parseFloat(getComputedStyle(document.body).getPropertyValue(name)) || fallback;
// readRowH takes the row sizes from the stylesheet again, and lays the list out anew if they changed.
function readRowH() {
    const h = cssPx('--row-h', 64), sub = cssPx('--sub-h', 32), gap = cssPx('--row-gap', 6);
    if (h === rowH && sub === subH && gap === rowGap) return;
    rowH = h; subH = sub; rowGap = gap;
    needSort = true;
    schedule();
}

// The rows follow listView, the view the loaded entries belong to, rather than state.view:
// while another view loads, the entries of the previous one stay on screen.
let listView = 'items';
function setListView(view) {
    if (view === listView) return;
    listView = view;
    document.body.dataset.list = view;
    // Each view has rows of its own.
    for (const row of pool) row.remove();
    pool.length = 0;
    readRowH();
    measure();
}

// ---------- Filter state (mirrored in the URL) ----------
const state = {
    view: 'items', phases: defaultPhases(), kinds: new Set(), tags: [], handlers: [], sources: [], codes: [], group: '', q: '',
    errors: false, retried: false, sort: 'status', order: 'asc', id: '',
    // The runners view has a search and a state filter of its own.
    runnerQ: '', runnerStatuses: new Set(),
};
const groupsView = () => state.view === 'groups';
// allPhases tells whether every phase of the view is shown, which the All tab stands for.
const allPhases = () => viewPhases(state.view).every(p => state.phases.has(p));
const runnersView = () => state.view === 'runners';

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
    if (runnersView()) state.runnerQ = p.get('q') || '';
    else state.q = p.get('q') || '';
    state.runnerStatuses = new Set(list('state').filter(v => RUNNER_STATUSES.includes(v)));
    state.errors = p.get('error') === '1';
    state.sort = DEFAULT_ORDER[p.get('sort')] && sortAllowed(p.get('sort'), state.view) ? p.get('sort') : 'status';
    state.order = p.get('order') === 'asc' || p.get('order') === 'desc' ? p.get('order') : DEFAULT_ORDER[state.sort];
}

// serverQuery returns the parameters that select entries on the server.
// Each view sends only the filters it shows; the others are kept for when it comes back.
function serverQuery() {
    const p = new URLSearchParams();
    p.set('view', state.view);
    // Runners are few and all streamed: they are filtered here, not by the server.
    if (runnersView()) return p;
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

// stateHash returns the URL fragment that holds the state.
function stateHash() {
    const p = serverQuery();
    if (state.view === 'items') p.delete('view');
    if (runnersView()) {
        if (state.runnerQ.trim()) p.set('q', state.runnerQ.trim());
        if (state.runnerStatuses.size) p.set('state', RUNNER_STATUSES.filter(st => state.runnerStatuses.has(st)).join(','));
    }
    if (isDefaultPhases(state.phases)) p.delete('phase');
    if (state.sort !== 'status') p.set('sort', state.sort);
    if (state.order !== DEFAULT_ORDER[state.sort]) p.set('order', state.order);
    if (selectedId || state.id) p.set('id', selectedId || state.id);
    const qs = p.toString();
    return qs ? '#' + qs : '';
}

// What goes to another place, another view or a drawer that opens, sets pushNext: the
// URL written next is a new entry of the history, which Back returns from. Anything
// else, a filter or a sort, rewrites the entry it is on. pushNext is true, or what the
// new entry is to remember.
let pushNext = false;
let writtenHash = location.hash; // the fragment written last, to tell a change made here from one made by the browser
function writeURL() {
    const hash = stateHash();
    if (pushNext && hash !== location.hash) history.pushState(pushNext === true ? null : pushNext, '', location.pathname + hash);
    else history.replaceState(history.state, '', location.pathname + hash);
    pushNext = false;
    writtenHash = location.hash;
}

// ---------- Data ----------
const items = new Map();      // id -> entry
const speeds = new Map();     // id -> {p, t, dt, speed, eta}
let order = [];               // sorted ids
let rows = [];                // the list as laid out: see layoutRows
const rowIndex = new Map();   // id -> index in rows
const collapsed = new Set();  // ids of the blobs whose chunks are folded away
const ghosts = new Map();     // blob id -> the stand-in heading the chunks of a blob not listed
let needSort = false;
let facets = null;
let ready = false;
let selectedId = null;
let selectedEntry = null;     // entry shown in the drawer when it is not in the list
let runners = null;           // every runner, as streamed in the runners view; null until then
let shownRunners = [];        // those matching the filters of the view

function trackSpeed(e) {
    if (e.phase !== 'Running') {
        speeds.delete(e.id);
        return;
    }
    const now = performance.now();
    const prev = speeds.get(e.id);
    const progress = e.progress || 0;
    if (!prev) {
        speeds.set(e.id, { p: progress, t: now, dt: 0, speed: 0, eta: 0 });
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
    // A group is done when its unfinished members are: what failed members lack does not count.
    const left = e.kind === 'group' ? e.remaining || 0 : e.total > 0 ? e.total - progress : 0;
    if (left > 0 && speed > 0) {
        eta = left / speed;
        if (prev.eta) eta = eta * 0.7 + prev.eta * 0.3;
    }
    speeds.set(e.id, { p: progress, t: now, dt, speed, eta: Math.round(eta) });
}

// An entry that stops making progress is not updated any more, so nothing would take its
// speed back: it is dropped once the entry stayed silent well past the pace of its updates.
const STALL_MS = 15000;
function dropStalledSpeeds() {
    const now = performance.now();
    const stalled = new Set();
    for (const [id, sp] of speeds) {
        if (!sp.speed || now - sp.t <= Math.max(STALL_MS, sp.dt * 3000)) continue;
        sp.speed = 0;
        sp.eta = 0;
        stalled.add(id);
    }
    if (!stalled.size) return;
    for (const row of pool) if (row._e && stalled.has(row._e.id)) row._e = null;
    if (stalled.has(selectedId)) drawerEntry = null;
    if (state.sort === 'speed') needSort = true;
    schedule();
}

// sortKey returns what the active sort compares, to skip re-sorting when it did not change.
function sortKey(e) {
    switch (state.sort) {
        case 'status': return e.active ? e.phase + e.active : e.phase;
        case 'progress': return pct(e);
        case 'speed': return e.progress; // speed follows progress
        case 'updated': return e.updated;
        case 'size': return e.total;
        case 'duration': return duration(e);
        case 'retry': return e.retry;
        case 'members': return e.members ? e.members.total : 0;
        case 'remaining': return e.remaining;
        case 'active': return lastActive(e);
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
// lastActive is when a group last saw a member arrive or finish, in unix seconds;
// a running group is active now.
const lastActive = e => e.phase === 'Running' ? Infinity : e.active || 0;
// duration is the time from creation to completion, in seconds; 0 if unknown.
const duration = e => e.completed && e.created ? Math.max(0, e.completed - e.created) : 0;
// A skipped chunk transferred nothing, so it has no speed.
const avgSpeed = e => {
    const d = duration(e);
    return d > 0 && e.phase === 'Succeeded' && !e.skipped ? (e.total || e.progress || 0) / d : 0;
};
// sortKeys map an entry to the value the list is sorted by (ascending). Keys are computed once
// per entry before sorting rather than in every comparison.
const sortKeys = {
    // Phase, then newest first; groups, which have no age, most recently active first.
    status: e => PHASE_RANK[e.phase] * 1e11 - (e.active || e.created || 0),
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
    remaining: e => e.remaining || 0,
    active: e => lastActive(e),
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
    layoutRows();
}

// Chunks are listed with the blob they are parts of, unless only chunks are asked for:
// then the list is flat and every chunk sorts on its own.
const nestsChunks = () => state.view === 'items' && !(state.kinds.size === 1 && state.kinds.has('chunk'));

// A chunk is named "Part 03/12 of <blob>" (partDisplayName in the controller).
const PART_NAME = /^(Part \d+(?:\/\d+)?) of (.+)$/s;
// partLabel is how a chunk is named under its blob, which already says the rest.
const partLabel = name => (PART_NAME.exec(name) || [0, name])[1];

// ghostOf returns the stand-in for a blob that is not listed and whose chunks are: the
// filters left the blob out, or it has no display name. The same object is returned as
// long as it reads the same, so that rows showing it are not filled again.
function ghostOf(id, first) {
    const m = PART_NAME.exec(first.name);
    const name = m ? m[2] : id.replace(/^blob:/, '');
    const group = first.group || '';
    let g = ghosts.get(id);
    if (!g || g.name !== name || g.group !== group) {
        g = { id, kind: 'blob', ghost: true, name, group, phase: '', updated: 0 };
        ghosts.set(id, g);
    }
    return g;
}

// layoutRows turns the sorted ids into the rows of the list. A blob is followed by its
// chunks, in part order, and reads as one box with them:
//
//   solo   an entry of its own
//   head   a blob listed with chunks; open while they are shown
//   ghost  the stand-in for a blob that is not listed, heading its chunks
//   sub    a chunk under its head or ghost; last closes the box
//
// A row holds the id rather than the entry, which is replaced on every update.
function layoutRows() {
    rows = [];
    rowIndex.clear();
    let top = 0;
    const push = (id, role, h, more) => {
        rowIndex.set(id, rows.length);
        rows.push({ id, role, top, h, key: role, ...more });
        top += h;
    };
    const nest = nestsChunks();
    const parts = new Map(); // blob id -> its chunks
    if (nest) {
        for (const e of items.values()) {
            if (e.kind !== 'chunk' || !e.parent) continue;
            const list = parts.get(e.parent);
            if (list) list.push(e); else parts.set(e.parent, [e]);
        }
        for (const list of parts.values()) {
            list.sort((a, b) => a.name < b.name ? -1 : a.name > b.name ? 1 : a.id < b.id ? -1 : 1);
        }
    }
    const box = (id, ghost) => {
        const list = parts.get(id);
        const open = !collapsed.has(id);
        const h = (ghost ? subH : rowH - rowGap) + (open ? 0 : rowGap);
        push(id, ghost ? 'ghost' : 'head', h, { ghost, count: list.length, open, key: `${ghost ? 'ghost' : 'head'}:${list.length}:${open}` });
        if (!open) return;
        list.forEach((c, i) => {
            const last = i === list.length - 1;
            push(c.id, 'sub', subH + (last ? rowGap : 0), { last, key: last ? 'sub:last' : 'sub' });
        });
    };
    const seen = new Set();
    for (const id of order) {
        const e = items.get(id);
        if (nest && e.kind === 'chunk' && e.parent) {
            // Listed under its blob; under a stand-in, placed where the first of them sorts.
            if (items.has(e.parent) || seen.has(e.parent)) continue;
            seen.add(e.parent);
            box(e.parent, ghostOf(e.parent, parts.get(e.parent)[0]));
        } else if (parts.has(id)) {
            box(id, null);
        } else {
            push(id, 'solo', rowH);
        }
    }
    for (const id of ghosts.keys()) if (!seen.has(id)) ghosts.delete(id);
    // A blob stays folded while it or its chunks are around.
    if (nest) for (const id of collapsed) if (!parts.has(id) && !items.has(id)) collapsed.delete(id);
}

// ---------- Formatting ----------
const UNITS = ['B', 'KiB', 'MiB', 'GiB', 'TiB', 'PiB'];
// Narrow screens get one decimal less so that names keep more room.
const narrow = window.matchMedia('(max-width: 700px)');
function fmtBytes(n) {
    if (!n || n < 0) return '0 B';
    // Less than a byte, as of a speed fading out, is still counted in bytes.
    const i = Math.max(0, Math.min(Math.floor(Math.log(n) / Math.log(1024)), UNITS.length - 1));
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
    const row = listView === 'groups' ? makeGroupRow() : makeItemRow();
    row._e = null;
    row._key = '';
    els.list.appendChild(row);
    return row;
}

const fillRow = (row, e, d) => (listView === 'groups' ? fillGroupRow : fillItemRow)(row, e, d);

// setSelected marks a row as the one the drawer shows, or no longer.
function setSelected(row, on) {
    if (row._sel === on) return;
    row._sel = on;
    row.classList.toggle('sel', on);
    if (on) row.setAttribute('aria-current', 'true'); else row.removeAttribute('aria-current');
}

// setText changes the text of a node only when it differs from what was set last.
function setText(node, text) {
    if (node._t === text) return false;
    node._t = text;
    node.textContent = text;
    return true;
}
function setTitle(node, title) {
    if (node._tip === title) return;
    node._tip = title;
    node.title = title;
}

// A group is one line of the groups table; the cells match the column headers.
function makeGroupRow() {
    const row = el('div', 'item grow');
    row.setAttribute('role', 'listitem');
    const ic = icon('Pending');
    const name = el('span', 'name');
    const members = el('span', 'g-members');
    const bar = el('span', 'bar');
    const count = el('span', 'g-count');
    const failed = el('span', 'c-fail');
    members.append(bar, count, failed);
    const left = el('span', 'num g-left');
    const speed = el('span', 'num g-speed speed');
    const eta = el('span', 'num g-eta eta');
    const size = el('span', 'num g-size');
    const active = el('span', 'num g-active');
    row.append(ic, name, members, left, speed, eta, size, active);
    row._r = { use: ic.firstChild, name, members, bar, count, failed, left, speed, eta, size, active };
    return row;
}

// remainingText is what the unfinished members of a group still have to transfer;
// a + stands for members whose size is not known yet.
function remainingText(e) {
    if (e.remaining) return fmtBytes(e.remaining) + (e.unsized ? '+' : '');
    return e.unsized ? 'unknown' : '';
}
function remainingTitle(e) {
    const m = e.members || {};
    const n = (m.running || 0) + (m.pending || 0);
    if (!n) return '';
    const members = `${n} unfinished member${n === 1 ? '' : 's'}`;
    if (!e.remaining && e.unsized) return `${members}, size not known yet`;
    let t = `${fmtBytes(e.remaining || 0)} left to transfer by ${members}`;
    if (e.unsized) t += `, not counting ${e.unsized} whose size is not known yet`;
    return t;
}
// activeText is how long ago a group last saw a member arrive or finish. Rows refresh
// twice a minute, so it does not count seconds.
function activeText(e) {
    if (e.phase === 'Running') return 'now';
    if (!e.active) return '';
    const s = Date.now() / 1000 - e.active;
    return s < 60 ? 'just now' : fmtSpan(s - s % 60) + ' ago';
}

function fillGroupRow(row, e, d) {
    const r = row._r;
    const prev = row._e;
    row._e = e;
    row._key = d.key; // every group is a row of its own
    row.dataset.id = e.id;
    if (!prev || prev.phase !== e.phase) {
        row.dataset.phase = e.phase;
        r.use.setAttribute('href', '#icon-' + e.phase);
    }
    setText(r.name, e.name);
    setTitle(r.name, e.name);

    const m = e.members || { total: 0 };
    const bg = memberBar(m);
    if (r.bar._bg !== bg) {
        r.bar._bg = bg;
        r.bar.style.background = bg;
    }
    setText(r.count, `${m.succeeded || 0}/${m.total}`);
    setText(r.failed, m.failed ? m.failed + ' failed' : '');
    setTitle(r.members, breakdown(e).map(p => p[1]).join(', '));

    // Cells without a value are left empty; the stylesheet shows a dash there.
    setText(r.left, remainingText(e));
    setTitle(r.left, remainingTitle(e));
    r.left.classList.toggle('unknown', !e.remaining && !!e.unsized);
    const sp = e.phase === 'Running' ? speeds.get(e.id) : null;
    setText(r.speed, sp && sp.speed > 0 ? '↓ ' + fmtBytes(sp.speed) + '/s' : '');
    setText(r.eta, sp && sp.speed > 0 && sp.eta ? '⏱ ' + fmtDuration(sp.eta) : '');
    setText(r.size, e.total ? fmtBytes(e.total) : '');
    setText(r.active, activeText(e));
    setTitle(r.active, e.phase === 'Running' ? 'Members are running'
        : e.active ? 'A member last arrived or finished ' + fmtTime(e.active) : '');
    setSelected(row, e.id === selectedId);
}

function makeItemRow() {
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
    const fold = el('button', 'fold');
    fold.type = 'button';
    fold.hidden = true;
    top.append(ic, kind, code, retry, name, tags, grp, right, fold);
    const bottom = el('div', 'line');
    const bar = el('div', 'bar');
    const fill = el('div', 'fill');
    bar.appendChild(fill);
    const err = el('span', 'err');
    const meta = el('span', 'meta');
    bottom.append(bar, err, meta);
    row.append(top, bottom);
    row._r = { use: ic.firstChild, kind, code, retry, name, tags, grp, right, fold, bar, fill, err, meta };
    return row;
}

function fillItemRow(row, e, d) {
    const r = row._r;
    const prev = row._e;
    row._e = e;
    row.dataset.id = e.id;
    // Rows are recycled: when this one now shows another entry, its bar jumps to the new
    // width instead of sliding from the old entry's, which made bars look swapped.
    row.classList.toggle('fresh', !prev || prev.id !== e.id);
    if (row._key !== d.key) {
        row._key = d.key;
        // Its place in the box of a blob and its chunks.
        const boxed = d.role === 'head' || d.role === 'ghost';
        for (const role of ['head', 'ghost', 'sub']) row.classList.toggle(role, d.role === role);
        row.classList.toggle('open', boxed && d.open);
        row.classList.toggle('last', !!d.last);
        r.fold.hidden = !boxed;
        if (boxed) {
            const what = `${d.count} chunk${d.count === 1 ? '' : 's'} listed`;
            r.fold.textContent = (d.open ? '▾ ' : '▸ ') + d.count;
            r.fold.title = d.open ? `Hide the ${what} of this blob` : `Show the ${what} of this blob`;
            r.fold.setAttribute('aria-expanded', d.open);
        }
    }
    if (!prev || prev.phase !== e.phase || prev.ghost !== e.ghost) {
        row.dataset.phase = e.phase;
        r.use.setAttribute('href', '#icon-' + (e.ghost ? 'idle' : e.phase));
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
    // Under its blob a chunk is named by its part alone.
    const label = d.role === 'sub' ? partLabel(e.name) : e.name;
    if (r.name._v !== label) {
        r.name._v = label;
        r.name.textContent = label;
    }
    if (!prev || prev.name !== e.name) r.name.title = e.name;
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
    const right = e.ghost ? 'not listed' : sizeText(e);
    if (r.right.textContent !== right) r.right.textContent = right;
    if (!prev || prev.ghost !== e.ghost) {
        r.right.title = e.ghost ? 'The list holds chunks of this blob and not the blob: the filters leave it out, or it has no display name. Click to open it.' : '';
    }

    const errText = (e.errors || []).join(' | ');
    const showErr = !!errText;
    r.err.hidden = !showErr;
    // A skipped chunk moved no bytes: a bar would only show an empty transfer.
    r.bar.hidden = showErr || e.skipped || !(e.total > 0 || e.members);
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
    if (e.skipped) parts.push(['skipped', 'skipped, already at destination']);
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
    setSelected(row, e.id === selectedId);
}

let listTop = 0;
function measure() {
    listTop = els.list.getBoundingClientRect().top + window.scrollY;
}

function renderList() {
    const n = rows.length;
    els.list.style.height = (n ? rows[n - 1].top + rows[n - 1].h : 0) + 'px';
    els.empty.hidden = !(ready && n === 0);
    const viewTop = window.scrollY - listTop;
    const viewBottom = viewTop + window.innerHeight;
    // Rows differ in height: search the first one that reaches into the viewport.
    let lo = 0, hi = n;
    while (lo < hi) {
        const mid = (lo + hi) >> 1;
        if (rows[mid].top + rows[mid].h <= viewTop) lo = mid + 1; else hi = mid;
    }
    let end = lo;
    while (end < n && rows[end].top < viewBottom) end++;
    const start = Math.max(0, lo - OVERSCAN);
    end = Math.min(n, end + OVERSCAN);
    const count = Math.max(0, end - start);
    while (pool.length < count) pool.push(makeRow());
    for (let i = 0; i < pool.length; i++) {
        const row = pool[i];
        if (i >= count) {
            if (!row.hidden) { row.hidden = true; row._e = null; }
            continue;
        }
        const d = rows[start + i];
        const e = d.ghost || items.get(d.id);
        row.hidden = false;
        if (row._top !== d.top) {
            row._top = d.top;
            row.style.transform = `translateY(${d.top}px)`;
        }
        if (row._e !== e || row._key !== d.key) fillRow(row, e, d);
        else setSelected(row, e.id === selectedId);
    }
}

// ---------- Facets and filter bar ----------
// ---------- Runners ----------
const runnerId = name => 'runner:' + name;
const RUNNER_STATUS_TEXT = {
    Ready: 'Takes chunks',
    Cordoned: 'Unschedulable: finishes its chunks and gets no new ones',
    Draining: 'Shutting down: accepts no new chunks',
    Unknown: 'Stopped reporting itself; its chunks were handed back',
    Legacy: 'Reports no Runner object (older runner); claims chunks itself',
};

// runnerRank puts runners that take chunks first and lost ones last.
const RUNNER_RANK = { Ready: 0, Legacy: 0, Cordoned: 1, Draining: 1, Unknown: 2 };
const runnerRank = r => RUNNER_RANK[r.status] ?? 1;

// runnerStatus is what a runner is doing, one of RUNNER_STATUSES unless its phase is a newer one.
function runnerStatus(r) {
    if (!r.phase) return 'Legacy';
    if (r.phase === 'Ready' && r.unschedulable) return 'Cordoned';
    return r.phase;
}

// runnerIcon is the icon of a runner: busy or idle while it takes chunks.
function runnerIcon(r) {
    if (r.status === 'Unknown') return 'Failed';
    if (r.status === 'Ready' || r.status === 'Legacy') return r.running ? 'Running' : 'idle';
    return 'Pending';
}

// Runners are sorted here, by what the sort means for a runner.
const runnerSortKeys = {
    status: r => runnerRank(r) * 1e15 - r.speed, // those taking chunks first, then the fastest
    name: r => r.name,
    created: r => r.created || 0,
    speed: r => Math.max(r.speed, r.upload || 0),
    load: r => r.running + (r.assigned || 0),
    heartbeat: r => r.heartbeat || 0,
};

// runnerSlots returns the runner's two kinds of slots: those for chunks with a
// destination and those for light chunks, each with the chunks running in them and
// the ones assigned that did not start yet. Light chunks have slots of their own
// if the runner says so, else they take chunk slots.
function runnerSlots(r) {
    const light = { label: 'Light', used: r.light || 0, held: r.assignedLight || 0, slots: r.lightCapacity || 0 };
    const chunks = { label: 'Chunks', used: r.running, held: r.assigned || 0, slots: r.capacity || 0 };
    if (!light.slots) return [chunks];
    chunks.used -= light.used;
    chunks.held -= light.held;
    return [chunks, light];
}

// Past this many slots a row of cells no longer reads: a plain meter stands in.
const MAX_SLOT_CELLS = 32;

// slotMeter draws slots one cell each: running, assigned and not started, free.
function slotMeter({ label, used, held, slots }) {
    const total = Math.max(slots, used + held);
    const free = Math.max(0, slots - used - held);
    const box = el('span', 'slots');
    box.title = `${label}: ${used} running` + (held ? `, ${held} assigned and not started` : '') + (slots ? `, ${free} of ${slots} free` : '');
    if (total > MAX_SLOT_CELLS) {
        box.className = 'meter';
        const fill = el('span', 'fill');
        fill.style.width = (used / total * 100).toFixed(1) + '%';
        const hold = el('span', 'fill held');
        hold.style.width = (held / total * 100).toFixed(1) + '%';
        box.append(fill, hold);
        return box;
    }
    for (let i = 0; i < total; i++) box.append(el('i', i < used ? 'on' : i < used + held ? 'held' : ''));
    return box;
}

// runnerMeters lists what limits a runner, one meter a row: its slots and its bandwidth.
function runnerMeters(r) {
    const list = el('div', 'meters');
    const row = (label, bar, figure, note) => {
        const fig = el('span', 'fig', figure);
        if (note) fig.append(el('small', '', note));
        list.append(el('span', 'label', label), bar, fig);
    };
    for (const s of runnerSlots(r)) {
        if (!s.slots && !s.used && !s.held && s.label !== 'Chunks') continue;
        row(s.label, slotMeter(s), s.slots ? `${s.used}/${s.slots}` : String(s.used), s.held ? ` +${s.held} assigned` : '');
    }
    if (r.bandwidth) {
        const share = r.speed / r.bandwidth;
        const bar = el('span', 'meter');
        const fill = el('span', 'fill');
        fill.style.width = Math.min(100, share * 100).toFixed(1) + '%';
        bar.append(fill);
        bar.title = `Downloads ${fmtBytes(r.speed)}/s of the ${fmtBytes(r.bandwidth)}/s it can`;
        // A limit is a round figure: 100 MiB/s, not 100.00 MiB/s.
        row('Bandwidth', bar, Math.round(share * 100) + '%', ` of ${fmtBytes(r.bandwidth).replace(/\.0+ /, ' ')}/s`);
    }
    return list;
}

// hostLine shows what a runner does with one host; onClick, if given, makes it a link.
function hostLine(h, now) {
    const line = el('div', 'host-line');
    const dir = el('span', 'dir', h.upload ? '↑' : '↓');
    dir.title = h.upload ? 'Uploads to this host' : 'Downloads from this host';
    line.append(dir, el('span', 'host', h.host));
    if (h.throttled > now) {
        const note = el('span', 'throttle', `throttled ${fmtSpan((h.throttled - now) / 1000)}`);
        note.title = `Answered 429 Too Many Requests; taken again at ${new Date(h.throttled).toLocaleString()}`;
        line.append(note);
    }
    line.append(el('span', 'fig', fmtBytes(h.speed || 0) + '/s'));
    return line;
}

// Hosts a card names before it sums the rest up; the drawer lists them all.
const CARD_HOSTS = 3;

// fillCard draws a runner as a card: who it is, how fast it transfers, how full
// its slots are and which hosts it talks to.
function fillCard(card, r, now) {
    card.dataset.status = r.status;
    const head = el('div', 'rc-head');
    const name = el('span', 'name', r.name);
    name.title = r.name;
    head.append(icon(runnerIcon(r)), name);
    const badge = el('span', 'rphase s-' + r.status, r.status);
    badge.title = RUNNER_STATUS_TEXT[r.status] || '';
    head.append(badge);
    const throttled = r.hosts.filter(h => h.throttled > now).length;
    if (throttled) {
        const b = el('span', 'rphase s-Throttled', 'Throttled');
        b.title = `${throttled} of its hosts answered 429 Too Many Requests`;
        head.append(b);
    }

    const sub = [];
    if (r.version) sub.push(r.version);
    if (r.created) sub.push(`registered ${fmtSpan(now / 1000 - r.created)} ago`);
    const subLine = el('div', 'rc-sub', sub.join(' · '));
    if (r.heartbeat) {
        // A heartbeat is only worth a warning when it is late.
        const silent = (now - r.heartbeat) / 1000;
        const beat = el('span', silent >= 30 && r.status !== 'Draining' ? 'late' : '', silent >= 30 ? `silent for ${fmtSpan(silent)}` : `heartbeat ${fmtSpan(silent)} ago`);
        beat.title = 'Last heartbeat: ' + new Date(r.heartbeat).toLocaleString();
        if (sub.length) subLine.append(' · ');
        subLine.append(beat);
    } else if (!r.phase) {
        subLine.textContent = RUNNER_STATUS_TEXT.Legacy;
    }

    const stats = el('div', 'rc-stats');
    const stat = (label, value, title) => {
        const box = el('div', 'stat');
        const [num, unit] = value.split(' ');
        const v = el('span', 'value', num);
        v.append(el('small', '', ' ' + unit + '/s'));
        box.append(el('span', 'label', label), v);
        if (title) box.title = title;
        stats.append(box);
    };
    stat('↓ Download', fmtBytes(r.speed), r.phase ? '' : 'Measured from the progress of its chunks');
    stat('↑ Upload', fmtBytes(r.upload || 0), r.phase ? '' : 'Older runners do not report their upload speed');

    const nodes = [head, subLine, stats, runnerMeters(r)];
    const errText = r.conditions.join(' | ') || (r.status === 'Unknown' ? RUNNER_STATUS_TEXT.Unknown : '');
    if (errText) {
        const err = el('div', 'rc-err', errText);
        err.title = errText;
        nodes.push(err);
    }
    if (r.hosts.length) {
        const hosts = el('div', 'rc-hosts');
        hosts.append(...r.hosts.slice(0, CARD_HOSTS).map(h => hostLine(h, now)));
        const more = r.hosts.length - CARD_HOSTS;
        if (more > 0) hosts.append(el('div', 'more', `+${more} more host${more === 1 ? '' : 's'}`));
        nodes.push(hosts);
    }
    card.replaceChildren(...nodes);
}

// renderRunners lays the matching runners out as cards, in the order of the sort.
const cards = new Map(); // runner id -> card
let runnerClock = 0;     // bumped when texts that follow the clock are due
function renderRunners() {
    const key = runnerSortKeys[state.sort] || runnerSortKeys.status;
    const dir = state.order === 'desc' ? -1 : 1;
    const list = shownRunners.map(r => ({ k: key(r), r }))
        .sort((a, b) => a.k < b.k ? -dir : a.k > b.k ? dir : a.r.name < b.r.name ? -1 : a.r.name > b.r.name ? 1 : 0)
        .map(x => x.r);
    const now = Date.now();
    const seen = new Set();
    for (const r of list) {
        seen.add(r.id);
        let card = cards.get(r.id);
        if (!card) {
            card = el('div', 'rcard');
            card.setAttribute('role', 'listitem');
            card.tabIndex = 0;
            card.dataset.id = r.id;
            cards.set(r.id, card);
        }
        if (card._r !== r || card._clock !== runnerClock) {
            card._r = r;
            card._clock = runnerClock;
            fillCard(card, r, now);
        }
        card.classList.toggle('sel', r.id === selectedId);
    }
    for (const id of cards.keys()) if (!seen.has(id)) cards.delete(id);
    const orderKey = list.map(r => r.id).join('\n');
    if (els.runnerGrid._key !== orderKey) {
        els.runnerGrid._key = orderKey;
        els.runnerGrid.replaceChildren(...list.map(r => cards.get(r.id)));
    }
    els.runnerEmpty.hidden = !(runners && list.length === 0);
}

// prepareRunner fills in what the view derives of a streamed runner.
function prepareRunner(r) {
    r.id = runnerId(r.name);
    r.kind = 'runner';
    r.hosts = r.hosts || [];
    r.conditions = r.conditions || [];
    r.status = runnerStatus(r);
    r.search = [r.name, r.version || '', r.status, ...r.hosts.map(h => h.host), ...r.conditions].join('\n').toLowerCase();
    return r;
}

// A RUNNERS event lists every runner, changed or not. A runner that reads the same keeps
// the object it had: cards and the drawer draw a runner again only when it is another one.
const knownRunners = new Map(); // name -> {sig, r}
function prepareRunners(list) {
    const seen = new Set();
    const out = list.map(raw => {
        seen.add(raw.name);
        const sig = JSON.stringify(raw);
        const known = knownRunners.get(raw.name);
        if (known && known.sig === sig) return known.r;
        const r = prepareRunner(raw);
        knownRunners.set(raw.name, { sig, r });
        return r;
    });
    for (const name of knownRunners.keys()) if (!seen.has(name)) knownRunners.delete(name);
    return out;
}

// applyRunners picks the runners matching the search and the selected states.
function applyRunners() {
    const terms = [], excludes = [];
    for (const t of state.runnerQ.toLowerCase().split(/\s+/)) {
        if (t.startsWith('-')) { if (t.length > 1) excludes.push(t.slice(1)); } else if (t) terms.push(t);
    }
    const counts = {};
    shownRunners = [];
    for (const r of runners || []) {
        if (r.id === selectedId) selectedEntry = r;
        if (!terms.every(t => r.search.includes(t)) || excludes.some(t => r.search.includes(t))) continue;
        counts[r.status] = (counts[r.status] || 0) + 1;
        if (state.runnerStatuses.size && !state.runnerStatuses.has(r.status)) continue;
        shownRunners.push(r);
    }
    for (const b of els.runnerStates.querySelectorAll('button')) {
        b.querySelector('.count').textContent = (counts[b.dataset.status] || 0).toLocaleString();
    }
    schedule();
}

// showRunnerItems lists what a runner handles in the items view, of one source if given.
function showRunnerItems(name, phases, source) {
    pushNext = true;
    setView('items', false);
    Object.assign(state, {
        handlers: [name], sources: source ? [source] : [], phases: new Set(phases), kinds: new Set(),
        tags: [], codes: [], group: '', q: '', errors: false, retried: false,
    });
    filtersChanged();
    window.scrollTo({ top: 0 });
}

// openRunner switches to the runners view and selects a runner there.
function openRunner(name) {
    pushNext = true;
    setView('runners', false);
    state.runnerQ = '';
    state.runnerStatuses = new Set();
    state.id = runnerId(name);
    appliedId = null;
    filtersChanged();
}

// VIEW_TITLES is what each view tab says of itself before the figures of the view.
const VIEW_TITLES = {};
for (const b of els.views.querySelectorAll('button')) VIEW_TITLES[b.dataset.view] = b.title;

// renderViewTabs shows on each view tab what the view holds: how many entries and how
// many of them run, or how many runners and how fast they download.
function renderViewTabs() {
    const g = facets.global;
    const kinds = g.kinds || {};
    const phases = g.phases || {};
    const running = kind => (phases[kind] || {}).Running || 0;
    const rs = g.runnerSummary || {};
    const tabs = {
        items: { total: (kinds.blob || 0) + (kinds.chunk || 0), running: running('blob') + running('chunk'), what: 'blobs and chunks' },
        groups: { total: kinds.group || 0, running: running('group'), what: 'groups' },
        runners: { total: rs.total || 0 },
    };
    for (const b of els.views.querySelectorAll('button')) {
        const view = b.dataset.view;
        const t = tabs[view];
        setText(b.querySelector('.count'), t.total.toLocaleString());
        let title;
        if (view === 'runners') {
            const speed = b.querySelector('.speed');
            speed.hidden = !t.total;
            setText(speed, '↓ ' + fmtBytes(rs.speed || 0) + '/s');
            title = `${t.total.toLocaleString()} runners, ${(rs.running || 0).toLocaleString()} chunks running, ↓ ${fmtBytes(rs.speed || 0)}/s`;
            if (rs.upload) title += ` ↑ ${fmtBytes(rs.upload)}/s`;
        } else {
            const live = b.querySelector('.live');
            live.hidden = !t.running;
            setText(live.querySelector('.n'), t.running.toLocaleString());
            title = `${t.running.toLocaleString()} running of ${t.total.toLocaleString()} ${t.what}`;
        }
        setTitle(b, `${VIEW_TITLES[view]}\n${title}`);
    }
}

function renderFacets() {
    if (!facets) return;
    const counts = facets.counts || {};
    for (const b of els.phaseTabs.querySelectorAll('button')) {
        const ph = b.dataset.phase;
        const n = ph === '*' ? viewPhases(state.view).reduce((sum, p) => sum + (counts[p] || 0), 0) : counts[ph] || 0;
        b.querySelector('.count').textContent = n.toLocaleString();
    }
    const kinds = facets.global.kinds || {};
    renderViewTabs();
    for (const b of els.kinds.querySelectorAll('button')) {
        b.querySelector('.count').textContent = (kinds[b.dataset.kind] || 0).toLocaleString();
    }

    fillSelect(els.tagSelect, facets.global.tags, state.tags, 'Tag');
    fillSelect(els.handlerSelect, facets.global.handlers, state.handlers, 'Handler');
    fillSelect(els.sourceSelect, facets.global.sources, state.sources, 'Source');
    fillSelect(els.codeSelect, facets.global.codes, state.codes, 'Status code');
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
    if (!ready) {
        els.resultInfo.textContent = waitingForAPI ? 'Loading… the server is waiting for the API server to list what it stores.' : 'Loading…';
        return;
    }
    if (runnersView()) {
        if (!runners) {
            els.resultInfo.textContent = 'Loading…';
            return;
        }
        let used = 0, slots = 0, down = 0, up = 0;
        for (const r of shownRunners) {
            const chunks = runnerSlots(r)[0];
            if (chunks.slots) { used += chunks.used; slots += chunks.slots; }
            down += r.speed;
            up += r.upload || 0;
        }
        const n = shownRunners.length;
        let text = n === runners.length ? `${n.toLocaleString()} runners` : `${n.toLocaleString()} of ${runners.length.toLocaleString()} runners`;
        if (slots) text += ` · ${used}/${slots} chunk slots in use`;
        text += ` · ↓ ${fmtBytes(down)}/s`;
        if (up) text += ` ↑ ${fmtBytes(up)}/s`;
        if (els.resultInfo.textContent !== text) els.resultInfo.textContent = text;
        els.resultInfo.title = 'Runners that report themselves, and older ones as long as they hold chunks.';
        return;
    }
    const shown = items.size;
    let text = `${shown.toLocaleString()} matching ${groupsView() ? 'groups' : 'items'}, as currently stored in the cluster`;
    if (oldestCreated && !groupsView()) text += ` (oldest created ${fmtSpan(Date.now() / 1000 - oldestCreated)} ago)`;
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
    runners: 'Search runner name, version, host   ( -word excludes, / to focus )',
};

function renderFilterBar() {
    document.body.dataset.view = state.view;
    for (const b of els.views.querySelectorAll('button')) {
        b.setAttribute('aria-selected', b.dataset.view === state.view);
    }
    els.q.placeholder = SEARCH_HINT[state.view];
    for (const o of els.sort.options) o.disabled = !sortAllowed(o.value, state.view);
    // With every phase shown, the All tab is the one that is on.
    const all = allPhases();
    for (const b of els.phaseTabs.querySelectorAll('button')) {
        const ph = b.dataset.phase;
        b.classList.toggle('on', ph === '*' ? all : !all && state.phases.has(ph));
        b.setAttribute('aria-pressed', b.classList.contains('on'));
    }
    for (const b of els.kinds.querySelectorAll('button')) {
        b.classList.toggle('on', state.kinds.has(b.dataset.kind));
        b.setAttribute('aria-pressed', b.classList.contains('on'));
    }
    for (const b of els.runnerStates.querySelectorAll('button')) {
        b.classList.toggle('on', state.runnerStatuses.has(b.dataset.status));
        b.setAttribute('aria-pressed', b.classList.contains('on'));
    }
    const q = runnersView() ? state.runnerQ : state.q;
    if (document.activeElement !== els.q || els.q._view !== state.view) els.q.value = q;
    els.q._view = state.view;
    if (document.activeElement !== els.group) els.group.value = state.group;
    els.errors.setAttribute('aria-pressed', state.errors);
    els.retried.setAttribute('aria-pressed', state.retried);
    els.sort.value = state.sort;
    els.order.textContent = state.order === 'asc' ? '↑' : '↓';
    for (const b of els.groupHead.querySelectorAll('button')) {
        const on = b.dataset.sort === state.sort;
        b.classList.toggle('on', on);
        b.setAttribute('aria-pressed', on);
        if (on) b.dataset.order = state.order; else delete b.dataset.order;
    }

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
    const pills = state.view !== 'items' ? [] : [
        ...state.tags.map(t => pill(t, tagColor(t), () => { state.tags = state.tags.filter(v => v !== t); })),
        ...state.handlers.map(h => pill('handler: ' + h, '#5D4037', () => { state.handlers = state.handlers.filter(v => v !== h); })),
        ...state.sources.map(h => pill('source: ' + h, '#00695C', () => { state.sources = state.sources.filter(v => v !== h); })),
        ...state.codes.map(c => pill('HTTP ' + c, '#B71C1C', () => { state.codes = state.codes.filter(v => v !== c); })),
    ];
    if (state.group && state.view === 'items') {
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
    if (runnersView()) {
        // Runners are cards in a grid of their own; the list waits for its view.
        renderRunners();
    } else {
        if (needSort) {
            // Membership may have changed: recompute how far back the list goes.
            oldestCreated = 0;
            for (const e of items.values()) {
                if (e.created > 0 && (!oldestCreated || e.created < oldestCreated)) oldestCreated = e.created;
            }
            sortOrder();
        }
        renderList();
    }
    renderResultInfo();
    if (selectedId && !els.drawer.hidden) renderDrawer(false);
}
window.addEventListener('scroll', schedule, { passive: true });
narrow.addEventListener('change', () => {
    readRowH();
    for (const row of pool) row._e = null;
    schedule();
});
// Countdowns and "ago" texts depend on the clock: refresh visible rows twice a minute.
setInterval(() => {
    for (const row of pool) row._e = null;
    drawerEntry = null;
    schedule();
}, 30000);
setInterval(dropStalledSpeeds, 5000);
// The runners view shows how long hosts stay throttled and runners silent: keep those current.
setInterval(() => {
    if (!runnersView()) return;
    runnerClock++;
    drawerEntry = null;
    schedule();
}, 5000);
window.addEventListener('resize', () => { readRowH(); measure(); schedule(); });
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
const MEMBERS_REFRESH = 2000; // least time, in ms, between two loads of a group's members
let membersFor = null;
let membersCache = null; // what the server lists of membersFor: {total, counts, members}; null until it loaded once
let membersText = '';    // the answer membersCache was read from
let membersError = null; // why loading them failed
let membersBox = null;   // the element showing them
let memberParts = new Map(); // key -> {sig, node, member}: what the list is made of
let membersSeq = 0;      // changes with membersFor, to drop answers for another group
let membersLoading = false;
let membersNext = 0;     // earliest time of the next load
let membersTimer = 0;

function openDrawer(id, entry) {
    selectedId = id;
    entryError = '';
    selectedEntry = entry || items.get(id) || null;
    membersFor = null;
    els.drawer.hidden = false;
    renderDrawer(true);
    schedule();
    // An entry the filters left out of the list, e.g. the blob of listed chunks or a group named by a link.
    if (!selectedEntry && /^(blob|chunk|group):/.test(id)) {
        loadingEntry = id;
        renderDrawer(true);
        getJSON('entry?id=' + encodeURIComponent(id))
            .then(e => { if (selectedId === id && !items.has(id)) selectedEntry = e; })
            .catch(err => {
                // 404: it is not stored any more. Anything else is worth telling.
                if (err.status === 404) return;
                console.error('entry', id, err);
                if (selectedId === id) entryError = String(err.message || err);
            })
            .finally(() => {
                if (loadingEntry === id) loadingEntry = null;
                if (selectedId === id) renderDrawer(true);
            });
    }
}

function closeDrawer() {
    els.drawer.hidden = true;
    selectedId = null;
    selectedEntry = null;
    state.id = '';
    // Opening the drawer made an entry of the history. Closing it goes back to the one
    // before, unless the list changed since: Back would then undo that as well.
    const st = history.state;
    if (!pushNext && st && st.from === stateHash()) history.back();
    else writeURL();
    schedule();
}

let drawerEntry = null;
let loadingEntry = null; // id of the entry being fetched for the drawer
let entryError = '';     // why fetching the selected entry failed, unless it is just gone

// The drawer of an entry is made of parts, each with a key and a text that tells what it
// shows. An update draws the parts that read differently again and leaves the others
// alone, with what is selected in them: a running entry changes every second.
let drawerParts = new Map(); // key -> {sig, nodes}
let drawerFor = null;        // id of the entry the parts are of

// syncChildren makes nodes the children of parent without moving those already in place.
function syncChildren(parent, nodes) {
    const keep = new Set(nodes);
    for (const n of [...parent.childNodes]) if (!keep.has(n)) n.remove();
    nodes.forEach((n, i) => {
        if (parent.childNodes[i] !== n) parent.insertBefore(n, parent.childNodes[i] || null);
    });
}

function renderDrawer(force) {
    const e = items.get(selectedId) || selectedEntry;
    if (!e) {
        const loading = loadingEntry === selectedId;
        els.dTitle.textContent = loading || entryError ? (ghosts.get(selectedId) || {}).name || selectedId : selectedId + ' (no longer available)';
        els.dIcon.firstElementChild.setAttribute('href', '#icon-idle');
        // Not left as it was: it showed another entry, or that this one was loading.
        els.dBody.replaceChildren(loading ? el('p', '', 'Loading…')
            : entryError ? el('p', 'err', 'Could not load it: ' + entryError)
                : el('p', 'hint', 'It is not stored any more: removed, or released after it finished.'));
        drawerFor = null;
        drawerEntry = null;
        return;
    }
    if (!force && e === drawerEntry) return;
    drawerEntry = e;
    if (els.dTitle.textContent !== e.name) els.dTitle.textContent = e.name;
    if (e.kind === 'runner') {
        drawerFor = null;
        renderRunnerDrawer(e);
        return;
    }
    els.dIcon.firstElementChild.setAttribute('href', '#icon-' + e.phase);

    if (drawerFor !== e.id) {
        drawerFor = e.id;
        drawerParts.clear();
    }
    const parts = new Map();
    // part returns the nodes of a part: those it had if sig is what it was, else new ones.
    const part = (key, sig, build) => {
        let p = drawerParts.get(key);
        if (!p || p.sig !== sig) p = { sig, nodes: build() };
        parts.set(key, p);
        return p.nodes;
    };
    const rows = [];
    // row adds a line to the description: a text, or what build returns for sig, which
    // names everything build reads.
    const row = (k, v, sig) => {
        const text = typeof v === 'string';
        rows.push(...part('row:' + k, text ? v : sig, () => {
            const d = el('dd');
            d.append(text ? v : v());
            return [el('dt', '', k), d];
        }));
    };
    const link = (text, title, action) => {
        const a = el('a', 'link-btn', text);
        a.href = '#';
        a.title = title;
        a.onclick = ev => { ev.preventDefault(); action(); };
        return a;
    };

    row('ID', e.id);
    row('Kind', e.kind);
    row('Phase', e.phase);
    if (e.parent) {
        // The blob may not be listed under the current filters; it is fetched then.
        const parent = e.parent;
        const blob = items.get(parent);
        const m = PART_NAME.exec(e.name);
        const label = blob ? blob.name : m ? m[2] : parent.replace(/^blob:/, '');
        row('Blob', () => link(label, 'Open the blob this chunk is a part of', () => selectItem(parent)), parent + '\n' + label);
    }
    if (e.group) {
        const group = e.group;
        row('Group', () => {
            const box = el('span');
            box.append(link(group, 'Open the group in the Groups view', () => openGroup(group)), ' · ',
                link('list members', 'List the members of the group in the Items view', () => setGroup(group)));
            return box;
        }, group);
    }
    if (e.tags && e.tags.length) row('Tags', e.tags.join(', '));
    if (e.total) row('Size', fmtBytes(e.total));
    const isGroup = e.kind === 'group';
    // A group mixes in members that finished long ago: it shows the work left, not a progress.
    if (isGroup) {
        if (remainingTitle(e)) row('Remaining', remainingTitle(e));
    } else if (!e.skipped && (e.progress || e.total)) row('Progress', `${fmtBytes(e.progress)}${e.total ? ` (${(pct(e) * 100).toFixed(1)}%)` : ''}`);
    const sp = speeds.get(e.id);
    if (sp && sp.speed) row('Speed', `${fmtBytes(sp.speed)}/s${sp.eta ? ', ETA ' + fmtDuration(sp.eta) : ''}`);
    if (e.sources && e.sources.length) row('Source', e.sources.join(', '));
    if (e.handler && e.kind === 'chunk') {
        // Chunks are handled by runners.
        const handler = e.handler;
        row('Handler', () => link(handler, 'Open the runner in the Runners view', () => openRunner(handler)), 'runner:' + handler);
    } else if (e.handler) {
        row('Handler', e.handler);
    }
    if (e.priority) row('Priority', String(e.priority));
    if (e.statusCode) row('Source status', httpStatus(e.statusCode));
    if (e.skipped) row('Transfer', 'Skipped: every destination already held the content');
    if (e.retry || e.maxRetry) row('Retries', `${e.retry || 0}${e.maxRetry ? ' of ' + e.maxRetry : ''}`);
    if (e.chunksNumber) row('Chunks', `${e.succeededChunks || 0} succeeded, ${e.runningChunks || 0} running, ${e.pendingChunks || 0} pending, ${e.failedChunks || 0} failed of ${e.chunksNumber}`);
    if (e.members) row('Members', breakdown(e).map(p => p[1]).join(', '));
    if (isGroup) {
        // Members come and go: a group has a last activity rather than a creation time.
        if (e.phase === 'Running') row('Last active', 'now, members are running');
        else if (e.active) row('Last active', `${fmtTime(e.active)} (${activeText(e)}), when a member last arrived or finished`);
    } else {
        row('Created', fmtTime(e.created));
        if (e.completed) row('Completed', fmtTime(e.completed));
        if (duration(e)) row('Duration', fmtDuration(duration(e)) + (avgSpeed(e) ? `, avg ${fmtBytes(avgSpeed(e))}/s` : ''));
        row('Updated', new Date(e.updated).toLocaleString());
    }
    row('Retention', retentionOf(e));

    const dl = part('dl', '', () => [el('dl')])[0];
    const nodes = [dl];
    if (e.errors && e.errors.length) {
        const text = e.errors.join('\n');
        nodes.push(...part('errors', text, () => [el('h3', '', 'Errors'), el('pre', '', text)]));
    }
    if (isGroup) {
        const name = e.name;
        const m = e.members || {};
        const bg = memberBar(m);
        nodes.push(...part('members', '', () => [el('h3', '', 'Members')]));
        nodes.push(...part('members:bar', bg, () => {
            const bar = el('div', 'bar members-bar');
            bar.style.background = bg;
            return [bar];
        }));
        nodes.push(...part('members:actions', name + '\n' + (m.failed || 0), () => {
            const actions = el('div', 'member-actions');
            const btn = (label, phases) => {
                const b = el('button', 'ctl', label);
                b.type = 'button';
                b.onclick = () => showGroup(name, phases);
                return b;
            };
            if (m.failed) actions.append(btn(`List failed members (${m.failed})`, ['Failed']));
            actions.append(btn('List all members in Items', viewPhases('items')));
            return [actions];
        }));
        // The list of the members stays, and is filled again when it loaded anew.
        membersBox = part('members:list', name, () => [el('div', 'members')])[0];
        nodes.push(membersBox);
    }
    drawerParts = parts;
    syncChildren(dl, rows);
    syncChildren(els.dBody, nodes);
    if (isGroup) renderMembers(e.name);
}

// renderRunnerDrawer shows everything a runner reports and what it holds.
function renderRunnerDrawer(r) {
    els.dIcon.firstElementChild.setAttribute('href', '#icon-' + runnerIcon(r));
    const now = Date.now();
    const ago = ms => `${fmtSpan((now - ms) / 1000)} ago`;

    const dl = el('dl');
    const row = (k, v) => { dl.append(el('dt', '', k)); const d = el('dd'); d.append(v); dl.append(d); };
    const status = el('span');
    status.append(el('span', 'rphase s-' + r.status, r.status), ' ' + (RUNNER_STATUS_TEXT[r.status] || ''));
    row('State', status);
    if (r.version) row('Version', r.version);
    if (r.created) row('Registered', `${fmtTime(r.created)} (${ago(r.created * 1000)})`);
    if (r.heartbeat) row('Last heartbeat', `${new Date(r.heartbeat).toLocaleString()} (${ago(r.heartbeat)})`);
    row('Download', fmtBytes(r.speed) + '/s' + (r.phase ? '' : ', measured from its chunks'));
    if (r.upload) row('Upload', fmtBytes(r.upload) + '/s');

    const nodes = [dl, el('h3', '', 'Load'), runnerMeters(r)];
    const notes = [];
    if (r.phase && !r.lightCapacity) notes.push(`Light chunks, ${r.light || 0} running, take chunk slots.`);
    if (r.assigned) notes.push(`${r.assigned} assigned chunk${r.assigned === 1 ? ' has' : 's have'} not started yet.`);
    if (notes.length) nodes.push(el('p', 'hint', notes.join(' ')));
    const actions = el('div', 'member-actions');
    const btn = (label, phases) => {
        const b = el('button', 'ctl', label);
        b.type = 'button';
        b.onclick = () => showRunnerItems(r.name, phases);
        return b;
    };
    actions.append(btn('List running items', ['Running']), btn('List all its items', viewPhases('items')));
    nodes.push(actions);

    if (r.conditions.length) nodes.push(el('h3', '', 'Conditions'), el('pre', '', r.conditions.join('\n')));

    if (r.hosts.length) {
        const table = el('table', 'hosts');
        const head = el('tr');
        head.append(el('th', '', ''), el('th', '', 'Host'), el('th', 'num', 'Speed'));
        const body = el('tbody');
        for (const h of r.hosts) {
            const tr = el('tr');
            const dir = el('td', 'dir', h.upload ? '↑' : '↓');
            dir.title = h.upload ? 'Uploads to this host' : 'Downloads from this host';
            const left = h.throttled > now ? (h.throttled - now) / 1000 : 0;
            const host = el('td', 'host', h.host);
            if (left) {
                const note = el('div', 'c-pen', `throttled for ${fmtSpan(left)}`);
                note.title = `Answered 429 Too Many Requests; taken again at ${new Date(h.throttled).toLocaleString()}`;
                host.append(note);
            }
            tr.append(dir, host, el('td', 'num', fmtBytes(h.speed || 0) + '/s'));
            if (!h.upload) {
                tr.className = 'link';
                tr.title = `List the items ${r.name} fetches from ${h.host}`;
                tr.onclick = () => showRunnerItems(r.name, viewPhases('items'), h.host);
            }
            body.append(tr);
        }
        const thead = el('thead');
        thead.append(head);
        table.append(thead, body);
        nodes.push(el('h3', '', `Hosts · ${r.hosts.length}`), table);
        nodes.push(el('p', 'hint', 'The hosts the runner talked to lately, the throttled and the busiest first.'));
    }
    els.dBody.replaceChildren(...nodes);
}

// renderMembers lists a group's members by phase, failed first, with the failure of each,
// in membersBox. It is called whenever the group changed, and loads the members again
// each time; the list is drawn again when what loaded differs from what it shows.
function renderMembers(name) {
    if (membersFor !== name) {
        membersFor = name;
        membersCache = null;
        memberParts.clear();
        membersText = '';
        membersError = null;
        membersSeq++;
        membersLoading = false;
        membersNext = 0;
        clearTimeout(membersTimer);
        membersTimer = 0;
        fillMembers();
    } else if (!membersBox.firstChild) {
        fillMembers();
    }
    loadMembers();
}

function fillMembers() {
    const box = membersBox;
    // A re-render while loading or after a failure keeps showing that state.
    if (membersError || !membersCache) {
        memberParts.clear();
        box.replaceChildren(membersError ? el('p', 'err', String(membersError)) : el('p', '', 'Loading…'));
        return;
    }
    // Like the drawer, the list keeps the nodes that read the same: a member that runs
    // changes with every load, the hundreds listed with it do not.
    const parts = new Map();
    const part = (key, sig, build) => {
        let p = memberParts.get(key);
        if (!p || p.sig !== sig) p = { sig, node: build() };
        parts.set(key, p);
        return p;
    };
    const byPhase = { Failed: [], Running: [], Pending: [], Succeeded: [] };
    // The server leaves out the parts of another member (the chunks of a blob), and lists
    // no more than a few hundred members of each phase: counts tells how many there are.
    const counts = membersCache.counts || {};
    for (const m of membersCache.members) (byPhase[m.phase] || byPhase.Pending).push(m);
    const sections = [];
    for (const [phase, list] of Object.entries(byPhase)) {
        const total = Math.max(counts[phase] || 0, list.length);
        if (!total) continue;
        const lines = list.map(m => {
            const size = sizeText(m);
            const errors = m.errors || [];
            const p = part(m.id, [m.phase, m.name, m.statusCode || '', size, ...errors].join('\n'), () => {
                const li = el('li');
                const main = el('div', 'line');
                main.append(icon(m.phase), el('span', 'name', m.name));
                if (m.statusCode) main.append(el('span', 'code', 'HTTP ' + m.statusCode));
                main.append(el('span', 'right', size));
                li.append(main);
                if (errors.length) {
                    const err = el('div', 'err', errors.join(' | '));
                    err.title = errors.join('\n');
                    li.append(err);
                }
                li.onclick = () => selectItem(m.id, parts.get(m.id).member);
                return li;
            });
            p.member = m; // what a click opens the drawer with, should the list not hold it
            return p.node;
        });
        if (total > list.length) {
            const group = membersFor;
            const text = `${(total - list.length).toLocaleString()} more: list them in Items`;
            lines.push(part('more:' + phase, group + '\n' + text, () => {
                const more = el('li', 'more', text);
                more.title = `List the ${phase.toLowerCase()} members of the group in the Items view`;
                more.onclick = () => showGroup(group, [phase]);
                return more;
            }).node);
        }
        const head = `${phase} · ${total.toLocaleString()}`;
        const ul = part('list:' + phase, '', () => el('ul')).node;
        syncChildren(ul, lines);
        sections.push(part('head:' + phase, head, () => el('h4', 'c-' + { Failed: 'fail', Running: 'run', Pending: 'pen', Succeeded: 'ok' }[phase], head)).node, ul);
    }
    memberParts = parts;
    syncChildren(box, sections);
}

// loadMembers fetches the members of the group in the drawer. Requests do not overlap and
// are spaced by MEMBERS_REFRESH, or longer for a group whose members take long to load.
function loadMembers() {
    if (membersLoading || membersTimer || !membersFor || els.drawer.hidden) return;
    const wait = membersNext - performance.now();
    if (wait > 0) {
        membersTimer = setTimeout(() => { membersTimer = 0; loadMembers(); }, wait);
        return;
    }
    const seq = membersSeq;
    const started = performance.now();
    membersLoading = true;
    let changed = false;
    getText('group?name=' + encodeURIComponent(membersFor)).then(text => {
        if (seq !== membersSeq) return;
        changed = text !== membersText || !!membersError;
        if (text !== membersText) {
            membersCache = JSON.parse(text);
            membersText = text;
        }
        membersError = null;
    }).catch(err => {
        // A list that loaded before stays; the next change of the group tries again.
        if (seq !== membersSeq || membersCache) return;
        membersError = err;
        changed = true;
    }).then(() => {
        if (seq !== membersSeq) return;
        membersLoading = false;
        const now = performance.now();
        membersNext = now + Math.max(MEMBERS_REFRESH, (now - started) * 10);
        if (changed) fillMembers();
    });
}

// showGroup lists the members of a group in the given phases, in the items view.
function showGroup(name, phases) {
    pushNext = true;
    state.view = 'items';
    state.group = name;
    state.phases = new Set(phases);
    state.kinds = new Set();
    filtersChanged();
    window.scrollTo({ top: 0 });
}

// openGroup switches to the groups view and selects a group there.
function openGroup(name) {
    pushNext = true;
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

// setView switches between the items, the groups and the runners view.
function setView(view, reconnect = true) {
    if (view === state.view) return;
    pushNext = true;
    const all = allPhases();
    state.view = view;
    if (all) state.phases = new Set(viewPhases(view)); // every phase of this view, then
    fitPhases();
    if (!sortAllowed(state.sort, view)) {
        state.sort = 'status';
        state.order = DEFAULT_ORDER.status;
    }
    if (!els.drawer.hidden) closeDrawer();
    schedule(); // what the view shows of its last visit goes at once
    if (reconnect) {
        filtersChanged();
        window.scrollTo({ top: 0 });
    }
}

function selectItem(id, fallback) {
    // Back closes the drawer; going from one entry to another in it is no place to go back to.
    if (els.drawer.hidden) pushNext = { from: location.hash };
    state.id = id;
    appliedId = id;
    openDrawer(id, fallback);
    writeURL();
    scrollToItem(id);
}

function scrollToItem(id) {
    // A chunk folded away with its blob comes back first.
    const e = items.get(id);
    if (e && e.parent && collapsed.delete(e.parent)) needSort = true;
    if (needSort) sortOrder();
    const d = rows[rowIndex.get(id)];
    if (!d) return false;
    const y = listTop + d.top;
    const headerH = els.filters.getBoundingClientRect().height;
    if (y < window.scrollY + headerH || y + d.h > window.scrollY + window.innerHeight) {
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
    } else if (id.startsWith('runner:')) {
        // Not listed under the current filters, but streamed all the same.
        const r = (runners || []).find(r => r.id === id);
        if (r) {
            openDrawer(id, r);
            requestAnimationFrame(() => { const card = cards.get(id); if (card) card.scrollIntoView({ block: 'nearest' }); });
        }
    } else if (/^(blob|chunk|group):/.test(id)) {
        // Not listed under the current filters: the drawer fetches it. The blob of
        // listed chunks has a row all the same.
        scrollToItem(id);
        openDrawer(id);
    }
}

// Back/forward or an edited URL: adopt the new state, reconnecting only if the server filter changed.
function urlChanged() {
    if (location.hash === writtenHash) return; // written here, or already adopted
    pushNext = false;
    const before = serverQuery().toString();
    readURL();
    // The drawer follows the URL: closed when it names no entry, opened below for another one.
    if (state.id !== selectedId) {
        selectedId = null;
        selectedEntry = null;
        if (!state.id) els.drawer.hidden = true;
    }
    writeURL(); // normalize, e.g. a bare #group:x anchor
    renderFilterBar();
    if (serverQuery().toString() !== before) connect();
    else if (runnersView()) applyRunners();
    else { needSort = true; schedule(); }
    appliedId = null;
    applySelection();
}
// Going through the history fires both, an edited URL the second at least.
window.addEventListener('popstate', urlChanged);
window.addEventListener('hashchange', urlChanged);

// ---------- Streaming ----------
let es = null;
let retryDelay = 1000;
let retryTimer = 0;

function setConn(s, text, title) {
    els.conn.dataset.state = s;
    els.conn.textContent = text || s;
    els.conn.title = title || text || s;
}

// While a new snapshot loads, the old list stays on screen (dimmed after a moment)
// and the new entries are staged; they replace the list in one frame on READY.
let staging = null;
let stagingFacets = null;
let stagingRunners = null;
let stagingView = 'items'; // view of the entries being staged
let dimTimer = 0;

function beginLoad() {
    staging = new Map();
    stagingFacets = null;
    stagingRunners = null;
    clearTimeout(dimTimer);
    dimTimer = setTimeout(() => els.list.classList.add('loading'), 200);
}

function finishLoad() {
    setListView(stagingView);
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
    // Only the runners view is streamed the runners.
    runners = stagingRunners;
    stagingRunners = null;
    applyRunners();
    needSort = true;
    ready = true;
    clearTimeout(dimTimer);
    els.list.classList.remove('loading');
    schedule();
}

// A tab left in the background keeps its stream open, and the server watching for it,
// with nobody looking; a browser also allows only a few connections to one host, which
// forgotten tabs use up. A tab hidden for a while closes its stream and keeps what it
// shows; back in view it loads the list again.
const HIDDEN_PAUSE_MS = 60000;
let paused = false;
let pauseTimer = 0;
function pause() {
    paused = true;
    clearTimeout(retryTimer);
    clearTimeout(connectTimer);
    clearTimeout(dimTimer);
    els.list.classList.remove('loading');
    if (es) es.close();
    es = null;
    setConn('paused', 'paused', 'Paused while the tab is in the background; it loads again when shown');
}
document.addEventListener('visibilitychange', () => {
    clearTimeout(pauseTimer);
    if (document.hidden) pauseTimer = setTimeout(pause, HIDDEN_PAUSE_MS);
    else if (paused) connect();
});

let waitingForAPI = false;  // the stream said that the server waits for the API server
let connectedQuery = null; // the server query of the current stream
function connect() {
    clearTimeout(retryTimer);
    if (es) es.close();
    // Paused: the tab connects, with the filters it has by then, when it is shown again.
    if (paused && document.hidden) return;
    paused = false;
    stagingView = state.view;
    beginLoad();
    setConn('connecting', 'loading');
    connectedQuery = serverQuery().toString();
    const src = new EventSource(apiURL('events?' + connectedQuery));
    es = src;
    const json = fn => ev => {
        if (es !== src) return;
        let data;
        try { data = JSON.parse(ev.data); } catch (err) { console.error('bad event', ev.type, err); return; }
        fn(data);
    };
    src.addEventListener('HELLO', json(() => { waitingForAPI = false; beginLoad(); }));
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
        // The global facets come with the first event and then only when they changed.
        const last = staging ? stagingFacets : facets;
        if (!f.global && last) f.global = last.global;
        if (!f.global) return;
        if (staging) { stagingFacets = f; return; }
        facets = f; renderFacets();
    }));
    // The runner summary changes with every tick of a busy runner; the other facets do not.
    src.addEventListener('SUMMARY', json(sum => {
        const f = staging ? stagingFacets : facets;
        if (!f) return;
        f.global.runnerSummary = sum;
        if (staging) return;
        renderViewTabs();
    }));
    src.addEventListener('RUNNERS', json(list => {
        list = prepareRunners(list);
        if (staging) { stagingRunners = list; return; }
        runners = list;
        if (runnersView()) applyRunners();
    }));
    src.addEventListener('RESET', () => setConn('connecting', 'resyncing'));
    // No snapshot yet: the server lists what the API server stores, or cannot reach it.
    src.addEventListener('WAITING', () => {
        if (es !== src) return;
        waitingForAPI = true;
        setConn('connecting', 'waiting for the API server', 'The server is still listing Blobs and Chunks from the API server, or cannot reach it');
        renderResultInfo();
    });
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
    // The runners view filters what it already holds.
    if (runnersView() && connectedQuery === serverQuery().toString()) {
        applyRunners();
        return;
    }
    connectTimer = setTimeout(connect, delay);
}

function setGroup(name) {
    pushNext = true;
    setView('items', false);
    state.group = name;
    filtersChanged();
    window.scrollTo({ top: 0 });
}

els.phaseTabs.addEventListener('click', ev => {
    const b = ev.target.closest('button');
    if (!b) return;
    const ph = b.dataset.phase;
    const all = allPhases();
    if (ph === '*') {
        state.phases = all ? defaultPhases() : new Set(viewPhases(state.view)); // All again goes back to the default
    } else if (ev.ctrlKey || ev.metaKey || ev.shiftKey || (coarsePointer.matches && !all)) {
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

els.runnerGrid.addEventListener('click', ev => {
    const card = ev.target.closest('.rcard');
    if (card) selectItem(card.dataset.id, card._r);
});
els.runnerGrid.addEventListener('keydown', ev => {
    if (ev.key !== 'Enter' || !ev.target.classList.contains('rcard')) return;
    selectItem(ev.target.dataset.id, ev.target._r);
});

els.runnerStates.addEventListener('click', ev => {
    const b = ev.target.closest('button');
    if (!b) return;
    const st = b.dataset.status;
    state.runnerStatuses.has(st) ? state.runnerStatuses.delete(st) : state.runnerStatuses.add(st);
    if (state.runnerStatuses.size === RUNNER_STATUSES.length) state.runnerStatuses.clear();
    filtersChanged();
});

els.kinds.addEventListener('click', ev => {
    const b = ev.target.closest('button');
    if (!b) return;
    const k = b.dataset.kind;
    state.kinds.has(k) ? state.kinds.delete(k) : state.kinds.add(k);
    if (state.kinds.size === KINDS.length) state.kinds.clear();
    filtersChanged();
});

els.q.addEventListener('input', () => {
    if (runnersView()) state.runnerQ = els.q.value;
    else state.q = els.q.value;
    filtersChanged(250);
});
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
// setSort orders the list by a key, in its default direction unless one is given.
function setSort(sort, order) {
    state.sort = sort;
    state.order = order || DEFAULT_ORDER[sort];
    writeURL(); renderFilterBar();
    needSort = true; schedule();
}
const flipOrder = () => state.order === 'asc' ? 'desc' : 'asc';
els.sort.addEventListener('change', () => setSort(els.sort.value));
els.order.addEventListener('click', () => setSort(state.sort, flipOrder()));
// A column header sorts by its column; the header of the active column flips the direction.
els.groupHead.addEventListener('click', ev => {
    const b = ev.target.closest('button');
    if (!b) return;
    const sort = b.dataset.sort;
    setSort(sort, sort === state.sort ? flipOrder() : undefined);
});
els.clear.addEventListener('click', () => {
    if (runnersView()) {
        state.runnerQ = '';
        state.runnerStatuses = new Set();
        filtersChanged();
        return;
    }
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
    if (!row || !row.dataset.id) return;
    if (ev.target.closest('.fold')) {
        // Fold the chunks of the blob away, or bring them back.
        const id = row.dataset.id;
        if (!collapsed.delete(id)) collapsed.add(id);
        needSort = true;
        schedule();
        return;
    }
    selectItem(row.dataset.id);
});

els.dClose.addEventListener('click', closeDrawer);
// moveSelection selects the row below (1) or above (-1) the selected one. It tells
// whether there is a selected row to go from.
function moveSelection(step) {
    const i = rowIndex.get(selectedId);
    if (i === undefined) return false;
    const d = rows[i + step];
    if (d) selectItem(d.id);
    return true;
}
const SELECTION_KEYS = { ArrowDown: 1, j: 1, ArrowUp: -1, k: -1 };

document.addEventListener('keydown', ev => {
    if (ev.key === 'Escape' && !els.drawer.hidden) closeDrawer();
    const typing = /^(INPUT|SELECT|TEXTAREA)$/.test(document.activeElement.tagName);
    if (ev.key === '/' && !typing) {
        ev.preventDefault();
        els.q.focus();
    }
    // With an entry open in the drawer, the arrow keys, or j and k, go through the list;
    // without one they scroll the page as they do anywhere.
    const step = SELECTION_KEYS[ev.key];
    if (!step || typing || ev.ctrlKey || ev.metaKey || ev.altKey || runnersView() || els.drawer.hidden) return;
    if (moveSelection(step)) ev.preventDefault();
});

// ---------- Boot ----------
readURL();
writeURL();
renderFilterBar();
setListView(state.view); // nothing is listed yet
readRowH();
measure();
connect();
