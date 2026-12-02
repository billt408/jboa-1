// JBOA-RSI Operational Dashboard — Option Contract Drill-Down, Decision Audit & Trade Logs Modals
// Loaded 3rd after charts.js.

// =========================================================================================
// OPTION BUYER / SELLER CONTRACT DRILL-DOWN & MINUTE-BY-MINUTE P/L CHART
// =========================================================================================
let optionDrilldownMode = 'buyer'; // 'buyer' | 'seller'
let selectedBuyerContract = null;
let selectedSellerTradeId = null;
let latestOptionHistory = null;
let latestOptionSellerStatus = null;
let latestOptionLogs = null;

function _normalizeDynMode(mode) {
    const m = String(mode || 'off').trim().toLowerCase();
    if (m === 'view_and_act') return 'view_and_act';
    if (m === 'view_only') return 'view_only';
    return 'off';
}

function _fmtDynamicModeBadge(mode) {
    const m = _normalizeDynMode(mode);
    if (m === 'view_and_act') {
        return {
            label: 'VIEW & ACT',
            cls: 'bg-emerald-500/20 text-emerald-300 border-emerald-500/40',
            desc: 'Live dynamic overrides active on Trailing Stop, Breakeven, and Soft Stop-Loss',
        };
    }
    if (m === 'view_only') {
        return {
            label: 'VIEW-ONLY (SHADOW)',
            shortLabel: 'VIEW-ONLY',
            cls: 'bg-amber-500/20 text-amber-300 border-amber-500/40',
            desc: 'Shadow telemetry only — live sell execution uses static parms.ini rules',
        };
    }
    return {
        label: 'OFF',
        shortLabel: 'OFF',
        cls: 'bg-slate-800 text-slate-400 border-slate-700',
        desc: 'Disabled — set [option_seller] dynamic_rules_mode = view_only or view_and_act',
    };
}

function _fmtDynamicStatusBadge(status, mode) {
    const st = String(status || 'UNARMED').toUpperCase();
    const isShadow = _normalizeDynMode(mode) !== 'view_and_act';
    if (st === 'TRIGGERED') {
        return { label: 'TRIGGERED', cls: 'bg-emerald-500/25 text-emerald-200 border-emerald-400/50' };
    }
    if (st === 'WOULD_EXIT') {
        return { label: isShadow ? 'WOULD EXIT [SHADOW]' : 'WOULD EXIT', cls: 'bg-amber-500/25 text-amber-200 border-amber-400/50' };
    }
    if (st === 'RATCHET_ARMED') {
        return { label: 'RATCHET ARMED', cls: 'bg-cyan-500/20 text-cyan-200 border-cyan-400/40' };
    }
    if (st === 'RATCHET_HOLD_VEL') {
        return { label: 'RATCHET · WAIT v<0', cls: 'bg-indigo-500/20 text-indigo-200 border-indigo-400/40' };
    }
    if (st === 'BE_ARMED') {
        return { label: 'BE FLOOR ARMED', cls: 'bg-teal-500/20 text-teal-200 border-teal-400/40' };
    }
    if (st === 'BE_HOLD_VEL') {
        return { label: 'BE · WAIT v<0', cls: 'bg-indigo-500/20 text-indigo-200 border-indigo-400/40' };
    }
    if (st === 'SL_READY') {
        return { label: 'DYN SL READY', cls: 'bg-rose-500/25 text-rose-200 border-rose-400/50' };
    }
    if (st === 'SL_WATCH') {
        return { label: 'DYN SL WATCH', cls: 'bg-rose-500/15 text-rose-300 border-rose-500/35' };
    }
    if (st === 'SL_GRACE') {
        return { label: 'DYN SL GRACE', cls: 'bg-slate-800 text-amber-300 border-amber-500/30' };
    }
    return { label: 'UNARMED', cls: 'bg-slate-800 text-slate-400 border-slate-700' };
}

function renderOptionSellerDynamicRulesCard(os) {
    const rowEl = document.getElementById('optionSellerDynamicRulesRow');
    const badgeEl = document.getElementById('optionSellerDynamicRulesBadge');
    const metaEl = document.getElementById('optionSellerDynamicRulesMeta');
    const bodyEl = document.getElementById('optionSellerDynamicRulesBody');
    if (!rowEl || !badgeEl || !metaEl || !bodyEl) return;

    const mode = _normalizeDynMode(os && os.dynamic_rules_mode);
    const mb = _fmtDynamicModeBadge(mode);
    badgeEl.textContent = mb.shortLabel || mb.label;
    badgeEl.className = `text-[9px] px-1.5 py-0.5 rounded border font-semibold uppercase tracking-wide shrink-0 ${mb.cls}`;
    badgeEl.title = mb.desc;

    if (mode === 'off') {
        rowEl.className = 'p-2 rounded-xl bg-slate-950/50 border border-slate-800/80 space-y-1';
        metaEl.textContent = 'static rules';
        metaEl.className = 'mono text-[10px] text-slate-500 truncate text-right';
        bodyEl.innerHTML = '';
        bodyEl.classList.add('hidden');
        return;
    }

    rowEl.className = mode === 'view_and_act'
        ? 'p-2 rounded-xl bg-emerald-950/15 border border-emerald-700/40 space-y-1.5'
        : 'p-2 rounded-xl bg-amber-950/15 border border-amber-700/40 space-y-1.5';
    bodyEl.classList.remove('hidden');

    const dynMap = (os && os.dynamic_rules_by_symbol) || {};
    const entries = Object.entries(dynMap);
    const shadowAlerts = Number((os && os.dynamic_shadow_alerts) || 0);
    const actionOrders = Number((os && os.dynamic_action_orders) || 0);

    if (mode === 'view_and_act') {
        metaEl.textContent = `${entries.length} live · ${actionOrders} act`;
        metaEl.className = 'mono text-[10px] text-emerald-300 truncate text-right';
    } else {
        metaEl.textContent = `${entries.length} live · ${shadowAlerts} shadow`;
        metaEl.className = 'mono text-[10px] text-amber-300 truncate text-right';
    }

    if (entries.length === 0) {
        const tiersStr = (os && os.dynamic_ratchet_tiers) ? String(os.dynamic_ratchet_tiers) : '--';
        bodyEl.innerHTML = `<div class="text-[9.5px] text-slate-500 truncate" title="Tiers: ${escSvg(tiersStr)}">No open contracts evaluated yet · tiers ${escSvg(tiersStr)}</div>`;
        return;
    }

    bodyEl.innerHTML = entries.map(([sym, st]) => {
        const sb = _fmtDynamicStatusBadge(st.status, mode);
        const effDd = safeNum(st.eff_ts_drawdown_pct);
        const effSl = safeNum(st.eff_sl_pct);
        const mult = safeNum(st.adapt_mult);
        const pk = safeNum(st.peak_pnl_pct);
        const dd = safeNum(st.drawdown_pct);
        const pnl = safeNum(st.pnl_pct);
        const tierTxt = st.active_ratchet_tier ? `T≥${Number(st.active_ratchet_tier.peak_pct).toFixed(0)}%` : 'Base';
        const tooltip = `${sym} | ${sb.label} | P/L ${pnl !== null ? (pnl >= 0 ? '+' : '') + pnl.toFixed(2) + '%' : '--'} | Peak ${pk !== null ? (pk >= 0 ? '+' : '') + pk.toFixed(2) + '%' : '--'} (dd ${dd !== null ? dd.toFixed(2) : '0.00'}%) | Dyn TS DD -${effDd !== null ? effDd.toFixed(2) : '--'}% (static -${safeNum(st.static_ts_drawdown_pct) !== null ? safeNum(st.static_ts_drawdown_pct).toFixed(1) : '--'}%) | Dyn SL -${effSl !== null ? effSl.toFixed(2) : '--'}% | Adapt x${mult !== null ? mult.toFixed(2) : '1.00'}${st.trigger_reason ? ' | ' + st.trigger_reason : ''}`;
        return `
            <div role="button" tabindex="0" onclick="openOptionDrilldown('buyer','${escSvg(sym)}')" onkeydown="if(event.key==='Enter'||event.key===' '){event.preventDefault();openOptionDrilldown('buyer','${escSvg(sym)}');}" title="${escSvg(tooltip)}" class="cursor-pointer px-2 py-1 rounded-lg bg-slate-950/75 hover:bg-slate-900 border border-slate-800/80 hover:border-cyan-500/40 transition space-y-0.5">
                <div class="flex items-center justify-between gap-1.5">
                    <span class="text-slate-200 font-semibold truncate">${escSvg(sym)}</span>
                    <span class="text-[8.5px] px-1.5 py-0.5 rounded border font-bold whitespace-nowrap shrink-0 ${sb.cls}">${escSvg(sb.label)}</span>
                </div>
                <div class="flex items-center justify-between gap-1 text-[9.5px] text-slate-400">
                    <span>${escSvg(tierTxt)} · TS -${effDd !== null ? effDd.toFixed(1) : '--'}% · SL -${effSl !== null ? effSl.toFixed(1) : '--'}%</span>
                    <span class="text-cyan-300 shrink-0">x${mult !== null ? mult.toFixed(2) : '1.00'}</span>
                </div>
            </div>
        `;
    }).join('');
}
let optionLogStreamFilter = 'all'; // 'all' | 'BUY' | 'SELL'
let optionLogDecisionFilter = 'all'; // 'all' | 'QUALIFIED' | 'REJECTED'
let optionLogSearchFilter = '';
let optionLogStartFilter = ''; // 'YYYY-MM-DDTHH:MM' in browser local timezone
let optionLogStopFilter = ''; // 'YYYY-MM-DDTHH:MM' in browser local timezone
let optionLogFocusEpochMs = null; // target epoch ms to highlight & scroll into view (e.g. selected trade buy time)
let _optionLogTimeFromDrilldown = false;
let _optionLogsAbortCtrl = null;
let _optionLogsReqSeq = 0;
let _optionLogsInFlight = false;
let _optionLogSearchDebounce = null;
let _optionLogTimeDebounce = null;
const OPTION_LOGS_PAGE_SIZE = 500;
const OPTION_LOGS_MAX_LIMIT = 5000;
let optionLogDisplayLimit = OPTION_LOGS_PAGE_SIZE;
let _cachedBrowserTzInfo = null;
let _lastRenderedOptionLogRows = [];
let _lastRenderedOptionLogMeta = null;
let _exportOptionLogsResetTimer = null;
let activeOptionHistoryPoints = [];
let _optLedgerLogsAbortCtrl = null;
let _optLedgerLogsReqSeq = 0;


function fmtSignedDollars(v) {
    const n = safeNum(v);
    if (n === null) return '--';
    const sign = n >= 0 ? '+' : '-';
    return `${sign}$${Math.abs(n).toFixed(2)}`;
}

function fmtDurationMin(mins) {
    const m = safeNum(mins);
    if (m === null) return '--';
    if (m < 60) return `${Math.round(m)}m`;
    const h = Math.floor(m / 60);
    const rem = Math.round(m % 60);
    return `${h}h ${rem}m`;
}

function fmtShortLocalTs(iso) {
    if (!iso) return '--';
    const d = new Date(iso);
    if (Number.isNaN(d.getTime())) return String(iso);
    const opts = { month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit', hour12: false };
    try {
        if (displayTzIana) {
            return `${new Intl.DateTimeFormat('en-US', { ...opts, timeZone: displayTzIana }).format(d)} ${displayTzAbbr}`;
        }
    } catch (_) {
        // fallback below
    }
    return d.toLocaleString([], opts);
}

function _localDateKey(iso) {
    if (!iso) return '';
    const d = new Date(iso);
    if (Number.isNaN(d.getTime())) return '';
    try {
        if (displayTzIana) {
            return new Intl.DateTimeFormat('en-CA', {
                timeZone: displayTzIana,
                year: 'numeric',
                month: '2-digit',
                day: '2-digit',
            }).format(d);
        }
    } catch (_) {}
    return `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, '0')}-${String(d.getDate()).padStart(2, '0')}`;
}

function fmtDateWithYear(iso) {
    if (!iso) return '--';
    const d = new Date(iso);
    if (Number.isNaN(d.getTime())) return '--';
    const opts = { month: 'short', day: 'numeric', year: 'numeric' };
    try {
        if (displayTzIana) {
            return new Intl.DateTimeFormat('en-US', { ...opts, timeZone: displayTzIana }).format(d);
        }
    } catch (_) {}
    return d.toLocaleDateString('en-US', opts);
}

function fmtShortDateOnly(iso) {
    if (!iso) return '';
    const d = new Date(iso);
    if (Number.isNaN(d.getTime())) return '';
    const opts = { month: 'short', day: 'numeric' };
    try {
        if (displayTzIana) {
            return new Intl.DateTimeFormat('en-US', { ...opts, timeZone: displayTzIana }).format(d);
        }
    } catch (_) {}
    return d.toLocaleDateString('en-US', opts);
}

function fmtDateRangeSpan(startIso, endIso) {
    const sDate = fmtDateWithYear(startIso);
    const eDate = fmtDateWithYear(endIso);
    if (sDate === '--') return eDate;
    if (eDate === '--' || _localDateKey(startIso) === _localDateKey(endIso)) return sDate;
    const sShort = fmtShortDateOnly(startIso);
    const sYear = (sDate.split(',').pop() || '').trim();
    const eYear = (eDate.split(',').pop() || '').trim();
    if (sYear && eYear && sYear === eYear && sShort) {
        return `${sShort} – ${eDate}`;
    }
    return `${sDate} – ${eDate}`;
}

function fmtShortLocalTsWithYear(iso) {
    if (!iso) return '--';
    const d = new Date(iso);
    if (Number.isNaN(d.getTime())) return String(iso);
    const opts = { month: 'short', day: 'numeric', year: 'numeric', hour: '2-digit', minute: '2-digit', hour12: false };
    try {
        if (displayTzIana) {
            return `${new Intl.DateTimeFormat('en-US', { ...opts, timeZone: displayTzIana }).format(d)} ${displayTzAbbr}`;
        }
    } catch (_) {}
    return d.toLocaleString([], opts);
}

function fmtClockShort(iso) {
    if (!iso) return '--';
    return fmtTzClock(iso, { hour: '2-digit', minute: '2-digit' });
}

function resetOptPanView(newContractKey = null) {
    window._optPanState.panOffset = 0;
    window._optPanState.anchorTs = null;
    window._optPanState.hoverIdx = null;
    window._optPanState.dragState.active = false;
    window._optPanState.rangeDragging = false;
    if (newContractKey !== null) {
        window._optPanState.activeContractKey = newContractKey;
    }
}

async function openOptionDrilldown(mode = 'buyer', focusContract = null) {
    const nextMode = mode === 'seller' ? 'seller' : 'buyer';
    if (optionDrilldownMode !== nextMode) {
        resetOptPanView();
    }
    optionDrilldownMode = nextMode;
    if (focusContract && nextMode === 'buyer') {
        selectedBuyerContract = String(focusContract);
    }
    const modal = document.getElementById('optionDrilldownModal');
    if (modal) modal.classList.remove('hidden');
    await fetchOptionHistory();
}

function closeOptionDrilldown() {
    window._optPanState.dragState.active = false;
    window._optPanState.rangeDragging = false;
    if (_optLedgerLogsAbortCtrl) {
        try { _optLedgerLogsAbortCtrl.abort(); } catch (_) {}
        _optLedgerLogsAbortCtrl = null;
    }
    const modal = document.getElementById('optionDrilldownModal');
    if (modal) modal.classList.add('hidden');
}

function switchOptionDrilldownMode(mode) {
    const nextMode = mode === 'seller' ? 'seller' : 'buyer';
    if (optionDrilldownMode !== nextMode) {
        resetOptPanView();
    }
    optionDrilldownMode = nextMode;
    renderOptionDrilldown();
}

function selectOptionContractItem(key) {
    if (optionDrilldownMode === 'buyer') {
        if (selectedBuyerContract !== key) resetOptPanView(`buyer:${key}`);
        selectedBuyerContract = key;
    } else {
        if (selectedSellerTradeId !== key) resetOptPanView(`seller:${key}`);
        selectedSellerTradeId = key;
    }
    renderOptionDrilldown();
}

function _getBrowserTzInfo() {
    if (_cachedBrowserTzInfo) return _cachedBrowserTzInfo;
    let tzName = 'Local';
    let tzAbbr = 'LOCAL';
    try {
        tzName = Intl.DateTimeFormat().resolvedOptions().timeZone || 'Local';
    } catch (_) {}
    try {
        const parts = new Intl.DateTimeFormat(undefined, { timeZoneName: 'short' }).formatToParts(new Date());
        const tzPart = parts.find(p => p.type === 'timeZoneName');
        if (tzPart && tzPart.value) tzAbbr = tzPart.value;
    } catch (_) {}
    _cachedBrowserTzInfo = { tzName, tzAbbr };
    return _cachedBrowserTzInfo;
}

function _parseLocalDateTimeInputToEpochMs(val, isStop = false) {
    const raw = String(val || '').trim();
    if (!raw) return null;
    const m = raw.match(/^(\d{4})-(\d{2})-(\d{2})[T\s](\d{2}):(\d{2})(?::(\d{2}))?$/);
    if (!m) {
        const parsed = Date.parse(raw);
        return Number.isFinite(parsed) ? parsed : null;
    }
    const year = Number(m[1]);
    const month = Number(m[2]) - 1;
    const day = Number(m[3]);
    const hour = Number(m[4]);
    const minute = Number(m[5]);
    const hasSeconds = typeof m[6] === 'string' && m[6].length > 0;
    const second = hasSeconds ? Number(m[6]) : (isStop ? 59 : 0);
    const ms = isStop ? 999 : 0;
    const d = new Date(year, month, day, hour, minute, second, ms);
    const t = d.getTime();
    return Number.isFinite(t) ? t : null;
}

function _formatEpochMsToLocalDateTimeInput(epochMs) {
    if (typeof epochMs !== 'number' || !Number.isFinite(epochMs) || epochMs <= 0) return '';
    const d = new Date(epochMs);
    if (!Number.isFinite(d.getTime())) return '';
    const pad2 = (n) => String(n).padStart(2, '0');
    return `${d.getFullYear()}-${pad2(d.getMonth() + 1)}-${pad2(d.getDate())}T${pad2(d.getHours())}:${pad2(d.getMinutes())}`;
}

function _formatLogTimeInBrowserTz(entry, cachedTzAbbr = null) {
    const epMs = entry && typeof entry.timestamp_epoch_ms === 'number' && Number.isFinite(entry.timestamp_epoch_ms) && entry.timestamp_epoch_ms > 0
        ? entry.timestamp_epoch_ms
        : null;
    if (epMs === null) {
        const fallback = (entry && (entry.timestamp_short || entry.timestamp)) || '--';
        return { shortLabel: fallback, title: (entry && entry.timestamp) || fallback };
    }
    const d = new Date(epMs);
    const pad2 = (n) => String(n).padStart(2, '0');
    const shortLabel = `${pad2(d.getMonth() + 1)}-${pad2(d.getDate())} ${pad2(d.getHours())}:${pad2(d.getMinutes())}:${pad2(d.getSeconds())}`;
    const fullLocal = `${d.getFullYear()}-${shortLabel}`;
    const tzAbbr = cachedTzAbbr || _getBrowserTzInfo().tzAbbr;
    return {
        shortLabel,
        title: `${fullLocal} ${tzAbbr} (UTC: ${d.toISOString()})`,
    };
}

function buildOptionLogsQueryUrl(limit = optionLogDisplayLimit) {
    const safeLimit = Math.max(20, Math.min(OPTION_LOGS_MAX_LIMIT, Number(limit) || OPTION_LOGS_PAGE_SIZE));
    const params = new URLSearchParams();
    params.set('limit', String(safeLimit));
    params.set('limit_per_file', '50000');
    params.set('stream', optionLogStreamFilter || 'all');
    params.set('decision', optionLogDecisionFilter || 'all');
    const q = (optionLogSearchFilter || '').trim();
    if (q) {
        params.set('q', q);
    }
    const startMs = _parseLocalDateTimeInputToEpochMs(optionLogStartFilter, false);
    const stopMs = _parseLocalDateTimeInputToEpochMs(optionLogStopFilter, true);
    if (startMs !== null) {
        params.set('start_ms', String(startMs));
    }
    if (stopMs !== null) {
        params.set('stop_ms', String(stopMs));
    }
    params.set('_ts', String(Date.now()));
    return `/api/option-logs?${params.toString()}`;
}

let latestOptionLogDetails = null;
let optionLogDetailsTarget = null;
let _optLogDetailsAbortCtrl = null;
let _optLogDetailsReqSeq = 0;

function _getSelectedDrilldownContract() {
    const data = latestOptionHistory || { open_contracts: [], closed_contracts: [] };
    const isBuyer = optionDrilldownMode === 'buyer';
    const items = isBuyer ? (data.open_contracts || []) : (data.closed_contracts || []);
    const getKey = (c) => isBuyer ? c.contract : c.trade_id;
    const activeKey = isBuyer ? selectedBuyerContract : selectedSellerTradeId;
    return {
        isBuyer,
        selectedItem: items.find(c => getKey(c) === activeKey) || items[0] || null,
    };
}

function openOptionLogDetailsFromDrilldown() {
    const { isBuyer, selectedItem } = _getSelectedDrilldownContract();
    if (!selectedItem) {
        openOptionLogsFromDrilldown();
        return;
    }
    const sym = String(selectedItem.underlying || selectedItem.contract || '').trim().toUpperCase();
    const contract = String(selectedItem.contract || '').trim().toUpperCase();
    const buyUtc = selectedItem.purchased_at_utc || selectedItem.purchased_minute_utc || '';
    const sellUtc = !isBuyer ? (selectedItem.sold_at_utc || selectedItem.closed_at_utc || '') : '';
    optionLogDetailsTarget = {
        symbol: sym,
        contract,
        buyUtc,
        sellUtc,
        mode: isBuyer ? 'buyer' : 'seller',
        entryPrice: safeNum(selectedItem.entry_price),
        exitPrice: safeNum(isBuyer ? selectedItem.current_price : selectedItem.exit_price),
        pnlPct: safeNum(isBuyer ? selectedItem.pnl_pct : selectedItem.total_pnl_pct),
        pnlDollars: safeNum(isBuyer ? selectedItem.pnl_dollars : selectedItem.total_pnl_dollars),
    };
    latestOptionLogDetails = null;

    const badge = document.getElementById('optLogDetailsBadge');
    if (badge) badge.textContent = contract || sym || '--';
    const sub = document.getElementById('optLogDetailsSubtitle');
    if (sub) {
        const buyLbl = buyUtc ? `Bought ${fmtShortLocalTs(buyUtc)}` : 'Buy time n/a';
        const sellLbl = sellUtc ? ` · Sold ${fmtShortLocalTs(sellUtc)}` : ' · Open Position';
        sub.textContent = `${sym}${contract && contract !== sym ? ' · ' + contract : ''} · ${buyLbl}${sellLbl} · ±3 entries around triggering BUY/SELL`;
    }
    const fullBtn = document.getElementById('btnOptDetailsOpenFullLog');
    if (fullBtn) {
        fullBtn.title = sym
            ? `Open full Buy/Sell Decision & Execution Logs for ${sym} jumped to buy time`
            : 'Open full Buy/Sell Decision & Execution Logs';
    }

    const modal = document.getElementById('optionLogDetailsModal');
    if (modal) modal.classList.remove('hidden');
    fetchOptionLogDetails();
}

function closeOptionLogDetailsModal() {
    if (_optLogDetailsAbortCtrl) {
        try { _optLogDetailsAbortCtrl.abort(); } catch (_) {}
        _optLogDetailsAbortCtrl = null;
    }
    const modal = document.getElementById('optionLogDetailsModal');
    if (modal) modal.classList.add('hidden');
}

function openOptionLogsFromDetailsModal() {
    const t = optionLogDetailsTarget;
    if (!t) {
        openOptionLogsFromDrilldown();
        return;
    }
    const sym = String(t.symbol || t.contract || '').trim().toUpperCase();
    const buyMs = t.buyUtc ? Date.parse(t.buyUtc) : NaN;
    if (Number.isFinite(buyMs) && buyMs > 0) {
        const WINDOW_BEFORE_MS = 5 * 60 * 1000;
        const WINDOW_AFTER_MS = 5 * 60 * 1000;
        openOptionLogsPanel(sym, {
            startFilter: _formatEpochMsToLocalDateTimeInput(buyMs - WINDOW_BEFORE_MS),
            stopFilter: _formatEpochMsToLocalDateTimeInput(buyMs + WINDOW_AFTER_MS),
            focusEpochMs: buyMs,
            resetFilters: true,
            fromDrilldown: true,
        });
    } else {
        openOptionLogsPanel(sym, {
            startFilter: '',
            stopFilter: '',
            focusEpochMs: null,
            resetFilters: true,
            fromDrilldown: true,
        });
    }
}

async function fetchOptionLogDetails() {
    const pane = document.getElementById('optLogDetailsPane');
    const t = optionLogDetailsTarget;
    if (!pane || !t) return;
    pane.innerHTML = `<div class="text-xs text-slate-400 text-center py-12 mono">Loading triggering BUY &amp; SELL log entries (±3 context rows) for ${escSvg(t.contract || t.symbol)}...</div>`;

    if (_optLogDetailsAbortCtrl) {
        try { _optLogDetailsAbortCtrl.abort(); } catch (_) {}
    }
    _optLogDetailsAbortCtrl = typeof AbortController !== 'undefined' ? new AbortController() : null;
    const reqSeq = ++_optLogDetailsReqSeq;

    try {
        const params = new URLSearchParams();
        if (t.symbol) params.set('symbol', t.symbol);
        if (t.contract) params.set('contract', t.contract);
        const buyMs = t.buyUtc ? Date.parse(t.buyUtc) : NaN;
        const sellMs = t.sellUtc ? Date.parse(t.sellUtc) : NaN;
        if (Number.isFinite(buyMs) && buyMs > 0) params.set('buy_ms', String(buyMs));
        if (Number.isFinite(sellMs) && sellMs > 0) params.set('sell_ms', String(sellMs));
        params.set('context', '3');
        params.set('_ts', String(Date.now()));

        const fetchOpts = { cache: 'no-store' };
        if (_optLogDetailsAbortCtrl) fetchOpts.signal = _optLogDetailsAbortCtrl.signal;
        const res = await fetch(`/api/option-log-details?${params.toString()}`, fetchOpts);
        const data = await res.json();
        if (reqSeq !== _optLogDetailsReqSeq) return;
        if (res.ok && data && data.status === 'ok') {
            latestOptionLogDetails = data;
            renderOptionLogDetailsPanel();
        } else {
            pane.innerHTML = `<div class="text-xs text-rose-400 text-center py-10 mono">Failed to load log details: ${escSvg((data && data.message) || 'Unknown error')}</div>`;
        }
    } catch (err) {
        if (err && err.name === 'AbortError') return;
        pane.innerHTML = `<div class="text-xs text-rose-400 text-center py-10 mono">Error loading log details: ${escSvg(err.message)}</div>`;
    }
}

function _renderOptionLogDetailRow(e) {
    const isBuy = e.stream === 'BUY';
    const isTrigger = !!e.is_trigger;
    const offset = Number(e.offset || 0);
    const streamBadge = isBuy
        ? `<span class="px-1.5 py-0.5 rounded bg-cyan-500/15 text-cyan-300 border border-cyan-500/30 text-[10px] font-bold">BUY</span>`
        : `<span class="px-1.5 py-0.5 rounded bg-amber-500/15 text-amber-300 border border-amber-500/30 text-[10px] font-bold">SELL</span>`;

    const dec = String(e.decision || e.event || 'INFO');
    const decUpper = dec.toUpperCase();
    let decCls = 'bg-slate-800 text-slate-300 border-slate-700';
    if (decUpper.includes('QUALIFIED_SUBMITTED') || decUpper.includes('QUALIFIED_DRY_RUN') || decUpper.includes('SUBMITTED') || decUpper.includes('DRY_RUN')) {
        decCls = 'bg-emerald-500/15 text-emerald-300 border-emerald-500/40';
    } else if (decUpper.includes('REJECTED') || decUpper.includes('FAILED')) {
        decCls = 'bg-rose-500/15 text-rose-300 border-rose-500/40';
    } else if (decUpper.includes('HOLD') || decUpper.includes('WATCH') || decUpper.includes('SKIPPED')) {
        decCls = 'bg-amber-500/15 text-amber-300 border-amber-500/40';
    }

    const pnlVal = e.pnl_pct && e.pnl_pct !== 'n/a' ? String(e.pnl_pct) : '--';
    const pnlCls = pnlVal.startsWith('+') ? 'text-emerald-400' : (pnlVal.startsWith('-') ? 'text-rose-400' : 'text-slate-400');
    const vVal = e.v && e.v !== 'n/a' ? String(e.v) : '--';
    const vCls = vVal.startsWith('+') ? 'text-emerald-300' : (vVal.startsWith('-') ? 'text-rose-300' : 'text-slate-400');
    const aVal = e.a && e.a !== 'n/a' ? String(e.a) : '--';
    const pdVal = e.projected_delta && e.projected_delta !== 'n/a' ? String(e.projected_delta) : '--';
    const symLabel = e.symbol && e.symbol !== 'none' ? e.symbol : '--';
    const contractLabel = e.contract && e.contract !== 'n/a' && e.contract !== 'none' && e.contract !== symLabel ? e.contract : '';
    const reasonText = e.reason || e.raw_message || e.event || '';
    const timeFmt = _formatLogTimeInBrowserTz(e);

    const offsetBadge = isTrigger
        ? (isBuy
            ? '<span class="ml-1.5 px-1.5 py-0.5 rounded bg-emerald-500/25 text-emerald-200 border border-emerald-400/50 text-[9px] font-bold">BUY TRIGGER</span>'
            : '<span class="ml-1.5 px-1.5 py-0.5 rounded bg-amber-500/25 text-amber-200 border border-amber-400/50 text-[9px] font-bold">SELL TRIGGER</span>')
        : `<span class="ml-1.5 px-1 py-0.5 rounded bg-slate-800/90 text-slate-400 border border-slate-700/80 text-[9px] font-semibold">${offset > 0 ? '+' + offset : String(offset)}</span>`;

    const rowCls = isTrigger
        ? (isBuy
            ? 'bg-emerald-500/15 hover:bg-emerald-500/20 align-top border-b border-emerald-500/40 ring-1 ring-inset ring-emerald-400/40'
            : 'bg-amber-500/15 hover:bg-amber-500/20 align-top border-b border-amber-500/40 ring-1 ring-inset ring-amber-400/40')
        : 'hover:bg-slate-900/70 align-top border-b border-slate-800/50';

    return `
        <tr class="${rowCls}">
            <td class="px-2.5 py-2 text-slate-300 whitespace-nowrap" title="${escSvg(timeFmt.title)}">${escSvg(timeFmt.shortLabel)}${offsetBadge}</td>
            <td class="px-2 py-2 whitespace-nowrap">${streamBadge}</td>
            <td class="px-2.5 py-2 whitespace-nowrap">
                <div class="font-bold text-white">${escSvg(symLabel)}</div>
                ${contractLabel ? `<div class="text-[9.5px] text-slate-400">${escSvg(contractLabel)}</div>` : ''}
            </td>
            <td class="px-2 py-2 text-indigo-300 whitespace-nowrap">${escSvg(e.provider || '--')}</td>
            <td class="px-2 py-2 text-right text-slate-200 whitespace-nowrap">${escSvg(e.rsi && e.rsi !== 'n/a' ? e.rsi : '--')}</td>
            <td class="px-2 py-2 text-right font-semibold ${_rsi30ColorClass(e.rsi_30d)} whitespace-nowrap">${escSvg(e.rsi_30d && e.rsi_30d !== 'n/a' ? e.rsi_30d : '--')}</td>
            <td class="px-2 py-2 text-right ${vCls} whitespace-nowrap">${escSvg(vVal)}</td>
            <td class="px-2 py-2 text-right text-slate-300 whitespace-nowrap">${escSvg(aVal)}</td>
            <td class="px-2 py-2 text-right text-slate-300 whitespace-nowrap">${escSvg(pdVal)}</td>
            <td class="px-2 py-2 text-right font-semibold ${pnlCls} whitespace-nowrap">${escSvg(pnlVal)}</td>
            <td class="px-2 py-2 whitespace-nowrap">
                <span class="inline-block px-1.5 py-0.5 rounded border text-[9.5px] font-semibold ${decCls}">${escSvg(dec)}</span>
            </td>
            <td class="px-2.5 py-2 text-slate-300 break-words min-w-[240px]">${escSvg(reasonText)}</td>
        </tr>
    `;
}

function renderOptionLogDetailsPanel() {
    const pane = document.getElementById('optLogDetailsPane');
    const badge = document.getElementById('optLogDetailsBadge');
    const sub = document.getElementById('optLogDetailsSubtitle');
    if (!pane || !latestOptionLogDetails) return;

    const { tzName: browserTzName, tzAbbr: browserTzAbbr } = _getBrowserTzInfo();
    const payload = latestOptionLogDetails;
    const t = optionLogDetailsTarget || {};
    const buyWin = payload.buy_window || { matched: false, entries: [] };
    const sellWin = payload.sell_window || { applicable: false, matched: false, entries: [] };
    const buyEntries = Array.isArray(buyWin.entries) ? buyWin.entries : [];
    const sellEntries = Array.isArray(sellWin.entries) ? sellWin.entries : [];
    const totalRows = buyEntries.length + sellEntries.length;

    if (badge) {
        badge.textContent = `${totalRows} ${totalRows === 1 ? 'row' : 'rows'} (BUY ${buyEntries.length} · SELL ${sellEntries.length})`;
    }
    if (sub) {
        const fileParts = [];
        if (payload.provider) fileParts.push(`Provider: ${payload.provider}`);
        if (Array.isArray(payload.buyer_log_files) && payload.buyer_log_files.length) {
            fileParts.push(`Buyer: ${payload.buyer_log_files[0]}`);
        }
        if (Array.isArray(payload.seller_log_files) && payload.seller_log_files.length) {
            fileParts.push(`Seller: ${payload.seller_log_files[0]}`);
        }
        sub.textContent = fileParts.join(' · ') || 'Triggering BUY & SELL log entries (±3 context rows)';
    }

    const pnlColor = t.pnlPct !== null && t.pnlPct !== undefined
        ? (t.pnlPct >= 0 ? 'text-emerald-400' : 'text-rose-400')
        : 'text-slate-300';
    const summaryStripHtml = `
        <div class="flex flex-wrap items-center justify-between gap-2 px-3 py-2 rounded-xl bg-slate-950/70 border border-slate-800 text-[11px] mono shrink-0">
            <div class="flex flex-wrap items-center gap-3">
                <span class="font-bold text-white">${escSvg(t.symbol || payload.symbol || '--')}</span>
                ${t.contract ? `<span class="text-cyan-300">${escSvg(t.contract)}</span>` : ''}
                <span class="text-slate-400">Entry: <strong class="text-slate-200">${t.entryPrice !== null && t.entryPrice !== undefined ? '$' + t.entryPrice.toFixed(2) : '--'}</strong></span>
                <span class="text-slate-400">${t.mode === 'buyer' ? 'Current' : 'Exit'}: <strong class="text-slate-200">${t.exitPrice !== null && t.exitPrice !== undefined ? '$' + t.exitPrice.toFixed(2) : '--'}</strong></span>
                ${t.pnlPct !== null && t.pnlPct !== undefined ? `<span class="font-semibold ${pnlColor}">P/L: ${t.pnlPct >= 0 ? '+' : ''}${t.pnlPct.toFixed(2)}%${t.pnlDollars !== null && t.pnlDollars !== undefined ? ` (${fmtSignedDollars(t.pnlDollars)})` : ''}</span>` : ''}
            </div>
            <div class="flex flex-wrap items-center gap-2 text-[10px]">
                <span class="px-2 py-0.5 rounded bg-emerald-500/10 text-emerald-300 border border-emerald-500/30">BUY: ${buyEntries.length} rows (±${payload.context ?? 3})</span>
                <span class="px-2 py-0.5 rounded ${sellWin.applicable ? 'bg-amber-500/10 text-amber-300 border-amber-500/30' : 'bg-slate-800 text-slate-400 border-slate-700'} border">SELL: ${sellWin.applicable ? `${sellEntries.length} rows (±${payload.context ?? 3})` : 'Open Position'}</span>
            </div>
        </div>
    `;

    const buySectionHeader = `
        <tr class="bg-emerald-950/45 border-y border-emerald-500/30">
            <td colspan="12" class="px-3 py-1.5 text-[10px] font-bold uppercase tracking-wider text-emerald-300">
                BUY TRANSACTION WINDOW — Triggering BUY Entry &amp; ±${payload.context ?? 3} Surrounding Entries
                ${t.buyUtc ? `<span class="ml-2 font-normal text-slate-400 normal-case">(Bought ${escSvg(fmtShortLocalTs(t.buyUtc))})</span>` : ''}
            </td>
        </tr>
    `;
    const buyRowsHtml = buyEntries.length > 0
        ? buyEntries.map(_renderOptionLogDetailRow).join('')
        : `<tr><td colspan="12" class="px-4 py-5 text-center text-slate-500">No matching BUY log entry found in option_buyer logs for ${escSvg(t.symbol || payload.symbol || '--')}.</td></tr>`;

    const sellSectionHeader = `
        <tr class="bg-amber-950/40 border-y border-amber-500/30">
            <td colspan="12" class="px-3 py-1.5 text-[10px] font-bold uppercase tracking-wider text-amber-300">
                SELL TRANSACTION WINDOW — Triggering SELL Entry &amp; ±${payload.context ?? 3} Surrounding Entries
                ${t.sellUtc ? `<span class="ml-2 font-normal text-slate-400 normal-case">(Sold ${escSvg(fmtShortLocalTs(t.sellUtc))})</span>` : '<span class="ml-2 font-normal text-slate-400 normal-case">(Open contract — no sell transaction yet)</span>'}
            </td>
        </tr>
    `;
    const sellRowsHtml = sellEntries.length > 0
        ? sellEntries.map(_renderOptionLogDetailRow).join('')
        : (sellWin.applicable
            ? `<tr><td colspan="12" class="px-4 py-5 text-center text-slate-500">No matching SELL log entry found in option_seller logs for ${escSvg(t.contract || t.symbol || '--')}.</td></tr>`
            : `<tr><td colspan="12" class="px-4 py-4 text-center text-slate-500">Contract is currently open — SELL log entries will appear once Option Seller exits this position.</td></tr>`);

    pane.innerHTML = `
        ${summaryStripHtml}
        <div class="flex-1 min-h-0 overflow-auto rounded-xl border border-slate-800/80 bg-slate-950/60">
            <table class="w-full text-left text-[11px] mono border-collapse">
                <thead class="sticky top-0 z-10 bg-slate-950 text-slate-400 border-b border-slate-800 text-[10px] uppercase">
                    <tr>
                        <th class="px-2.5 py-2 whitespace-nowrap" title="Timestamps displayed in browser timezone (${escSvg(browserTzName)})">Time (${escSvg(browserTzAbbr)})</th>
                        <th class="px-2 py-2">Side</th>
                        <th class="px-2.5 py-2">Symbol / Contract</th>
                        <th class="px-2 py-2">Provider</th>
                        <th class="px-2 py-2 text-right">RSI</th>
                        <th class="px-2 py-2 text-right">30D RSI</th>
                        <th class="px-2 py-2 text-right">v</th>
                        <th class="px-2 py-2 text-right">a</th>
                        <th class="px-2 py-2 text-right">&Delta;P&#770;</th>
                        <th class="px-2 py-2 text-right">P/L %</th>
                        <th class="px-2 py-2">Decision</th>
                        <th class="px-2.5 py-2">Reason / Details</th>
                    </tr>
                </thead>
                <tbody>
                    ${buySectionHeader}
                    ${buyRowsHtml}
                    ${sellSectionHeader}
                    ${sellRowsHtml}
                </tbody>
            </table>
        </div>
    `;
}

function openOptionLogsFromDrilldown() {
    const { selectedItem } = _getSelectedDrilldownContract();
    const sym = selectedItem ? String(selectedItem.underlying || selectedItem.contract || '').trim().toUpperCase() : '';
    const buyRaw = selectedItem ? (selectedItem.purchased_at_utc || selectedItem.purchased_minute_utc || '') : '';
    const buyMs = buyRaw ? Date.parse(buyRaw) : NaN;
    if (Number.isFinite(buyMs) && buyMs > 0) {
        const WINDOW_BEFORE_MS = 5 * 60 * 1000;
        const WINDOW_AFTER_MS = 5 * 60 * 1000;
        openOptionLogsPanel(sym, {
            startFilter: _formatEpochMsToLocalDateTimeInput(buyMs - WINDOW_BEFORE_MS),
            stopFilter: _formatEpochMsToLocalDateTimeInput(buyMs + WINDOW_AFTER_MS),
            focusEpochMs: buyMs,
            resetFilters: true,
            fromDrilldown: true,
        });
    } else {
        openOptionLogsPanel(sym, {
            startFilter: '',
            stopFilter: '',
            focusEpochMs: null,
            resetFilters: true,
            fromDrilldown: true,
        });
    }
}

async function openOptionLogsPanel(symbolFilter = '', opts = null) {
    if (typeof symbolFilter === 'string') {
        optionLogSearchFilter = symbolFilter.trim().toUpperCase();
    }
    const hasOpts = opts && typeof opts === 'object';
    if (hasOpts) {
        if (opts.resetFilters) {
            optionLogStreamFilter = 'all';
            optionLogDecisionFilter = 'all';
        }
        if (typeof opts.startFilter === 'string') {
            optionLogStartFilter = opts.startFilter.trim();
        }
        if (typeof opts.stopFilter === 'string') {
            optionLogStopFilter = opts.stopFilter.trim();
        }
        optionLogFocusEpochMs = (typeof opts.focusEpochMs === 'number' && Number.isFinite(opts.focusEpochMs) && opts.focusEpochMs > 0)
            ? opts.focusEpochMs
            : null;
        _optionLogTimeFromDrilldown = !!opts.fromDrilldown;
    } else {
        optionLogFocusEpochMs = null;
        if (_optionLogTimeFromDrilldown) {
            optionLogStartFilter = '';
            optionLogStopFilter = '';
            _optionLogTimeFromDrilldown = false;
        }
    }
    if (_optionLogTimeDebounce) {
        clearTimeout(_optionLogTimeDebounce);
        _optionLogTimeDebounce = null;
    }
    const startInp = document.getElementById('optLogStartInput');
    const stopInp = document.getElementById('optLogStopInput');
    if (startInp) startInp.value = optionLogStartFilter;
    if (stopInp) stopInp.value = optionLogStopFilter;
    optionLogDisplayLimit = OPTION_LOGS_PAGE_SIZE;
    const modal = document.getElementById('optionLogsModal');
    if (modal) {
        modal.classList.remove('hidden');
    }
    if (latestOptionLogs) {
        renderOptionLogsPanel(false, true);
    }
    await fetchOptionLogs(true);
}

function closeOptionLogsModal() {
    if (_optionLogSearchDebounce) {
        clearTimeout(_optionLogSearchDebounce);
        _optionLogSearchDebounce = null;
    }
    if (_optionLogTimeDebounce) {
        clearTimeout(_optionLogTimeDebounce);
        _optionLogTimeDebounce = null;
    }
    if (_optionLogsAbortCtrl) {
        try { _optionLogsAbortCtrl.abort(); } catch (_) {}
        _optionLogsAbortCtrl = null;
    }
    const modal = document.getElementById('optionLogsModal');
    if (modal) modal.classList.add('hidden');
}

async function fetchOptionLogs(resetScroll = false) {
    const logsEl = document.getElementById('optLogsPane');
    if (logsEl && !latestOptionLogs) {
        logsEl.innerHTML = `<div class="text-xs text-slate-400 text-center py-12 mono">Retrieving buy &amp; sell analysis logs...</div>`;
    }
    if (_optionLogsAbortCtrl) {
        try { _optionLogsAbortCtrl.abort(); } catch (_) {}
    }
    const ctrl = typeof AbortController !== 'undefined' ? new AbortController() : null;
    _optionLogsAbortCtrl = ctrl;
    const reqSeq = ++_optionLogsReqSeq;
    _optionLogsInFlight = true;
    let timedOut = false;
    const timeoutId = ctrl ? setTimeout(() => { timedOut = true; try { ctrl.abort(); } catch (_) {} }, 25000) : null;
    try {
        const fetchOpts = { cache: 'no-store' };
        if (ctrl) fetchOpts.signal = ctrl.signal;
        const res = await fetch(buildOptionLogsQueryUrl(optionLogDisplayLimit), fetchOpts);
        const data = await res.json();
        if (reqSeq !== _optionLogsReqSeq) return;
        if (res.ok && data && data.status === 'ok') {
            latestOptionLogs = data;
            renderOptionLogsPanel(false, !!resetScroll);
        } else if (logsEl) {
            logsEl.innerHTML = `<div class="text-xs text-rose-400 text-center py-10">Failed to load logs: ${escSvg((data && data.message) || 'Unknown error')}</div>`;
        }
    } catch (err) {
        if (err && err.name === 'AbortError' && !timedOut) return;
        if (logsEl && !latestOptionLogs) {
            const msg = timedOut ? 'Request timed out while reading log files — click Refresh Logs to retry.' : (err.message || 'Network error');
            logsEl.innerHTML = `<div class="text-xs text-rose-400 text-center py-10">Error loading logs: ${escSvg(msg)}</div>`;
        }
    } finally {
        if (timeoutId) clearTimeout(timeoutId);
        if (reqSeq === _optionLogsReqSeq) {
            _optionLogsInFlight = false;
            if (_optionLogsAbortCtrl === ctrl) _optionLogsAbortCtrl = null;
        }
    }
}

function loadMoreOptionLogs() {
    if (optionLogDisplayLimit >= OPTION_LOGS_MAX_LIMIT) return;
    optionLogDisplayLimit = Math.min(OPTION_LOGS_MAX_LIMIT, optionLogDisplayLimit + OPTION_LOGS_PAGE_SIZE);
    fetchOptionLogs(false);
}

function exportOptionLogsJson() {
    const btn = document.getElementById('btnExportOptionLogsJson');
    const flashBtn = (label) => {
        if (!btn) return;
        if (_exportOptionLogsResetTimer) {
            clearTimeout(_exportOptionLogsResetTimer);
            _exportOptionLogsResetTimer = null;
        }
        btn.textContent = label;
        _exportOptionLogsResetTimer = setTimeout(() => {
            btn.textContent = 'Export JSON';
            _exportOptionLogsResetTimer = null;
        }, 1800);
    };

    const rows = Array.isArray(_lastRenderedOptionLogRows) ? _lastRenderedOptionLogRows : [];
    if (!rows.length) {
        flashBtn('No Rows');
        return;
    }

    const now = new Date();
    const pad2 = (n) => String(n).padStart(2, '0');
    const tsFile = `${now.getFullYear()}${pad2(now.getMonth() + 1)}${pad2(now.getDate())}-${pad2(now.getHours())}${pad2(now.getMinutes())}${pad2(now.getSeconds())}`;
    const tsLocal = `${now.getFullYear()}-${pad2(now.getMonth() + 1)}-${pad2(now.getDate())} ${pad2(now.getHours())}:${pad2(now.getMinutes())}:${pad2(now.getSeconds())}`;
    const { tzName: browserTzName, tzAbbr: browserTzAbbr } = _getBrowserTzInfo();

    const tagParts = [];
    if (optionLogStreamFilter && optionLogStreamFilter !== 'all') {
        tagParts.push(String(optionLogStreamFilter).toUpperCase().replace(/[^A-Z0-9_-]/g, ''));
    }
    if (optionLogDecisionFilter && optionLogDecisionFilter !== 'all') {
        tagParts.push(String(optionLogDecisionFilter).toUpperCase().replace(/[^A-Z0-9_-]/g, ''));
    }
    const cleanQ = String(optionLogSearchFilter || '').trim().toUpperCase().replace(/[^A-Z0-9_-]+/g, '_').replace(/^_+|_+$/g, '').slice(0, 24);
    if (cleanQ) {
        tagParts.push(cleanQ);
    }
    const filterTag = tagParts.length ? `-${tagParts.join('-')}` : '';
    const filename = `jboa-buy-sell-logs${filterTag}-${tsFile}.json`;

    const meta = _lastRenderedOptionLogMeta || {};
    const exportPayload = {
        exported_at_utc: now.toISOString(),
        exported_at_local: `${tsLocal} ${browserTzAbbr}`,
        browser_timezone: browserTzName,
        provider: meta.provider || null,
        run_id: meta.run_id || null,
        filters: meta.filters || {
            stream: optionLogStreamFilter || 'all',
            decision: optionLogDecisionFilter || 'all',
            search: optionLogSearchFilter || '',
            start_local: optionLogStartFilter || '',
            stop_local: optionLogStopFilter || '',
            display_limit: optionLogDisplayLimit,
        },
        counts: {
            exported_rows: rows.length,
            ...(meta.counts || {}),
        },
        source_files: meta.source_files || {
            buyer_log_files: [],
            seller_log_files: [],
        },
        entries: rows.map((e) => {
            const timeFmt = _formatLogTimeInBrowserTz(e, browserTzAbbr);
            return {
                time_local: timeFmt.shortLabel,
                time_local_full: timeFmt.title,
                ...e,
            };
        }),
    };

    try {
        const jsonText = JSON.stringify(exportPayload, null, 2);
        const blob = new Blob([jsonText], { type: 'application/json;charset=utf-8' });
        const url = URL.createObjectURL(blob);
        const a = document.createElement('a');
        a.href = url;
        a.download = filename;
        document.body.appendChild(a);
        a.click();
        a.remove();
        setTimeout(() => {
            try { URL.revokeObjectURL(url); } catch (_) {}
        }, 1000);
        flashBtn(`Exported (${rows.length})`);
    } catch (err) {
        console.error('Export option logs JSON failed:', err);
        flashBtn('Export Failed');
    }
}

function setOptionLogStreamFilter(val) {
    optionLogStreamFilter = val || 'all';
    optionLogDisplayLimit = OPTION_LOGS_PAGE_SIZE;
    renderOptionLogsPanel(false, true);
    fetchOptionLogs(true);
}

function setOptionLogDecisionFilter(val) {
    optionLogDecisionFilter = val || 'all';
    optionLogDisplayLimit = OPTION_LOGS_PAGE_SIZE;
    renderOptionLogsPanel(false, true);
    fetchOptionLogs(true);
}

function setOptionLogSearchFilter(val) {
    optionLogSearchFilter = String(val || '').trim().toUpperCase();
    optionLogDisplayLimit = OPTION_LOGS_PAGE_SIZE;
    renderOptionLogsPanel(true, true);
    if (_optionLogSearchDebounce) {
        clearTimeout(_optionLogSearchDebounce);
        _optionLogSearchDebounce = null;
    }
    if (!optionLogSearchFilter) {
        fetchOptionLogs(true);
    } else {
        _optionLogSearchDebounce = setTimeout(() => {
            _optionLogSearchDebounce = null;
            fetchOptionLogs(true);
        }, 180);
    }
}

function _scheduleOptionLogTimeFetch() {
    if (_optionLogTimeDebounce) {
        clearTimeout(_optionLogTimeDebounce);
        _optionLogTimeDebounce = null;
    }
    _optionLogTimeDebounce = setTimeout(() => {
        _optionLogTimeDebounce = null;
        fetchOptionLogs(true);
    }, 150);
}

function setOptionLogStartFilter(val) {
    optionLogStartFilter = String(val || '').trim();
    optionLogFocusEpochMs = null;
    _optionLogTimeFromDrilldown = false;
    optionLogDisplayLimit = OPTION_LOGS_PAGE_SIZE;
    renderOptionLogsPanel(false, true);
    _scheduleOptionLogTimeFetch();
}

function setOptionLogStopFilter(val) {
    optionLogStopFilter = String(val || '').trim();
    optionLogFocusEpochMs = null;
    _optionLogTimeFromDrilldown = false;
    optionLogDisplayLimit = OPTION_LOGS_PAGE_SIZE;
    renderOptionLogsPanel(false, true);
    _scheduleOptionLogTimeFetch();
}

function clearOptionLogTimeFilters() {
    optionLogStartFilter = '';
    optionLogStopFilter = '';
    optionLogFocusEpochMs = null;
    _optionLogTimeFromDrilldown = false;
    optionLogDisplayLimit = OPTION_LOGS_PAGE_SIZE;
    const startInp = document.getElementById('optLogStartInput');
    const stopInp = document.getElementById('optLogStopInput');
    if (startInp) startInp.value = '';
    if (stopInp) stopInp.value = '';
    if (_optionLogTimeDebounce) {
        clearTimeout(_optionLogTimeDebounce);
        _optionLogTimeDebounce = null;
    }
    renderOptionLogsPanel(false, true);
    fetchOptionLogs(true);
}

function renderOptionLogsPanel(preserveInputFocus = false, resetScroll = false) {
    const logsEl = document.getElementById('optLogsPane');
    if (!logsEl) return;
    const existingScrollBox = document.getElementById('optLogsScrollContainer');
    const prevScrollTop = resetScroll ? 0 : (existingScrollBox ? existingScrollBox.scrollTop : 0);
    const prevScrollLeft = resetScroll ? 0 : (existingScrollBox ? existingScrollBox.scrollLeft : 0);
    const activeEl = document.activeElement;
    const wasSearchFocused = !!(activeEl && activeEl.id === 'optLogSearchInput');
    const wasStartFocused = !!(activeEl && activeEl.id === 'optLogStartInput');
    const wasStopFocused = !!(activeEl && activeEl.id === 'optLogStopInput');
    const selStart = wasSearchFocused ? activeEl.selectionStart : null;
    const selEnd = wasSearchFocused ? activeEl.selectionEnd : null;
    const shouldFocusSearch = preserveInputFocus || wasSearchFocused;
    const payload = latestOptionLogs || { entries: [], buyer_log_file: null, seller_log_file: null, counts: {}, filters: {} };
    const allEntries = Array.isArray(payload.entries) ? payload.entries : [];
    const q = optionLogSearchFilter.trim().toUpperCase();
    const startMs = _parseLocalDateTimeInputToEpochMs(optionLogStartFilter, false);
    const stopMs = _parseLocalDateTimeInputToEpochMs(optionLogStopFilter, true);
    const { tzName: browserTzName, tzAbbr: browserTzAbbr } = _getBrowserTzInfo();

    const isEntryQualified = (e) => {
        const dec = String(e.decision || '').toUpperCase();
        const ev = String(e.event || '').toUpperCase();
        if (dec.includes('FAILED') || ev.includes('FAILED')) return false;
        return dec.includes('QUALIFIED') || ev.includes('SUBMITTED') || ev.includes('DRY_RUN');
    };
    const isEntryRejected = (e) => {
        const dec = String(e.decision || '').toUpperCase();
        const ev = String(e.event || '').toUpperCase();
        return (
            dec.includes('REJECTED') ||
            dec.includes('SKIPPED') ||
            dec.includes('HOLD') ||
            dec.includes('WATCH') ||
            dec.includes('FAILED') ||
            ev.includes('SKIPPED') ||
            ev.includes('HOLD') ||
            ev.includes('FAILED')
        );
    };
    const matchesDecisionFilter = (e, filterVal) => {
        if (filterVal === 'QUALIFIED') return isEntryQualified(e);
        if (filterVal === 'REJECTED') return isEntryRejected(e);
        return true;
    };

    const matchesTimeFilter = (e) => {
        if (startMs === null && stopMs === null) return true;
        const epMs = typeof e.timestamp_epoch_ms === 'number' && Number.isFinite(e.timestamp_epoch_ms) && e.timestamp_epoch_ms > 0
            ? e.timestamp_epoch_ms
            : null;
        if (epMs === null) return false;
        if (startMs !== null && epMs < startMs) return false;
        if (stopMs !== null && epMs > stopMs) return false;
        return true;
    };

    const searchMatched = allEntries.filter(e => {
        if (!matchesTimeFilter(e)) return false;
        if (q) {
            const hay = `${e.symbol || ''} ${e.contract || ''} ${e.provider || ''} ${e.reason || ''} ${e.event || ''}`.toUpperCase();
            if (!hay.includes(q)) return false;
        }
        return true;
    });

    const sidePool = optionLogDecisionFilter === 'all'
        ? searchMatched
        : searchMatched.filter(e => matchesDecisionFilter(e, optionLogDecisionFilter));
    const decPool = optionLogStreamFilter === 'all'
        ? searchMatched
        : searchMatched.filter(e => e.stream === optionLogStreamFilter);

    const srvFilters = payload.filters || {};
    const srvCounts = payload.counts || {};
    const srvStartMs = typeof srvFilters.start_ms === 'number' ? srvFilters.start_ms : null;
    const srvStopMs = typeof srvFilters.stop_ms === 'number' ? srvFilters.stop_ms : null;
    const hasServerCounts = typeof srvCounts.total === 'number'
        && String(srvFilters.q || '').trim().toUpperCase() === q
        && String(srvFilters.stream || 'all').toUpperCase() === String(optionLogStreamFilter || 'all').toUpperCase()
        && String(srvFilters.decision || 'all').toUpperCase() === String(optionLogDecisionFilter || 'all').toUpperCase()
        && srvStartMs === startMs
        && srvStopMs === stopMs;

    const countAllSide = hasServerCounts ? Number(srvCounts.total || 0) : sidePool.length;
    const countBuySide = hasServerCounts ? Number(srvCounts.buy || 0) : sidePool.filter(e => e.stream === 'BUY').length;
    const countSellSide = hasServerCounts ? Number(srvCounts.sell || 0) : sidePool.filter(e => e.stream === 'SELL').length;
    const countQualified = hasServerCounts ? Number(srvCounts.qualified || 0) : decPool.filter(isEntryQualified).length;
    const countRejected = hasServerCounts ? Number(srvCounts.rejected || 0) : decPool.filter(isEntryRejected).length;

    const filtered = searchMatched.filter(e => {
        if (optionLogStreamFilter !== 'all' && e.stream !== optionLogStreamFilter) return false;
        if (!matchesDecisionFilter(e, optionLogDecisionFilter)) return false;
        return true;
    });

    let focusRowIdx = -1;
    if (typeof optionLogFocusEpochMs === 'number' && Number.isFinite(optionLogFocusEpochMs) && optionLogFocusEpochMs > 0 && filtered.length > 0) {
        let bestBuyIdx = -1;
        let bestBuyScore = Infinity;
        let bestAnyIdx = -1;
        let bestAnyDiff = Infinity;
        for (let idx = 0; idx < filtered.length; idx++) {
            const row = filtered[idx];
            const epMs = typeof row.timestamp_epoch_ms === 'number' && Number.isFinite(row.timestamp_epoch_ms) && row.timestamp_epoch_ms > 0
                ? row.timestamp_epoch_ms
                : null;
            if (epMs === null) continue;
            const diff = Math.abs(epMs - optionLogFocusEpochMs);
            if (diff < bestAnyDiff) {
                bestAnyDiff = diff;
                bestAnyIdx = idx;
            }
            if (row.stream === 'BUY' && diff <= 120000) {
                const qualBonus = isEntryQualified(row) ? -15000 : 0;
                const score = diff + qualBonus;
                if (score < bestBuyScore) {
                    bestBuyScore = score;
                    bestBuyIdx = idx;
                }
            }
        }
        focusRowIdx = bestBuyIdx >= 0 ? bestBuyIdx : bestAnyIdx;
    }

    const rowsHtml = filtered.map((e, rowIdx) => {
        const isBuy = e.stream === 'BUY';
        const isFocusRow = rowIdx === focusRowIdx;
        const streamBadge = isBuy
            ? `<span class="px-1.5 py-0.5 rounded bg-cyan-500/15 text-cyan-300 border border-cyan-500/30 text-[10px] font-bold">BUY</span>`
            : `<span class="px-1.5 py-0.5 rounded bg-amber-500/15 text-amber-300 border border-amber-500/30 text-[10px] font-bold">SELL</span>`;

        const dec = String(e.decision || e.event || 'INFO');
        const decUpper = dec.toUpperCase();
        let decCls = 'bg-slate-800 text-slate-300 border-slate-700';
        if (decUpper.includes('QUALIFIED_SUBMITTED') || decUpper.includes('QUALIFIED_DRY_RUN') || decUpper.includes('SUBMITTED') || decUpper.includes('DRY_RUN')) {
            decCls = 'bg-emerald-500/15 text-emerald-300 border-emerald-500/40';
        } else if (decUpper.includes('REJECTED') || decUpper.includes('FAILED')) {
            decCls = 'bg-rose-500/15 text-rose-300 border-rose-500/40';
        } else if (decUpper.includes('HOLD') || decUpper.includes('WATCH') || decUpper.includes('SKIPPED')) {
            decCls = 'bg-amber-500/15 text-amber-300 border-amber-500/40';
        }

        const pnlVal = e.pnl_pct && e.pnl_pct !== 'n/a' ? String(e.pnl_pct) : '--';
        const pnlCls = pnlVal.startsWith('+') ? 'text-emerald-400' : (pnlVal.startsWith('-') ? 'text-rose-400' : 'text-slate-400');
        const vVal = e.v && e.v !== 'n/a' ? String(e.v) : '--';
        const vCls = vVal.startsWith('+') ? 'text-emerald-300' : (vVal.startsWith('-') ? 'text-rose-300' : 'text-slate-400');
        const aVal = e.a && e.a !== 'n/a' ? String(e.a) : '--';
        const pdVal = e.projected_delta && e.projected_delta !== 'n/a' ? String(e.projected_delta) : '--';
        const symLabel = e.symbol && e.symbol !== 'none' ? e.symbol : '--';
        const contractLabel = e.contract && e.contract !== 'n/a' && e.contract !== 'none' && e.contract !== symLabel ? e.contract : '';
        const reasonText = e.reason || e.raw_message || e.event || '';
        const timeFmt = _formatLogTimeInBrowserTz(e, browserTzAbbr);
        const rowCls = isFocusRow
            ? 'bg-emerald-500/15 hover:bg-emerald-500/20 align-top border-b border-emerald-500/40 ring-1 ring-inset ring-emerald-400/40'
            : 'hover:bg-slate-900/70 align-top border-b border-slate-800/50';

        return `
            <tr${isFocusRow ? ' id="optLogFocusRow"' : ''} class="${rowCls}">
                <td class="px-2.5 py-2 text-slate-300 whitespace-nowrap" title="${escSvg(timeFmt.title)}">${escSvg(timeFmt.shortLabel)}${isFocusRow ? '<span class="ml-1.5 px-1 py-0.5 rounded bg-emerald-500/25 text-emerald-200 border border-emerald-400/40 text-[9px] font-bold">BUY TIME</span>' : ''}</td>
                <td class="px-2 py-2 whitespace-nowrap">${streamBadge}</td>
                <td class="px-2.5 py-2 whitespace-nowrap">
                    <div class="font-bold text-white">${escSvg(symLabel)}</div>
                    ${contractLabel ? `<div class="text-[9.5px] text-slate-400">${escSvg(contractLabel)}</div>` : ''}
                </td>
                <td class="px-2 py-2 text-indigo-300 whitespace-nowrap">${escSvg(e.provider || '--')}</td>
                <td class="px-2 py-2 text-right text-slate-200 whitespace-nowrap">${escSvg(e.rsi && e.rsi !== 'n/a' ? e.rsi : '--')}</td>
                <td class="px-2 py-2 text-right font-semibold ${_rsi30ColorClass(e.rsi_30d)} whitespace-nowrap optlog-rsi30-col">${escSvg(e.rsi_30d && e.rsi_30d !== 'n/a' ? e.rsi_30d : '--')}</td>
                <td class="px-2 py-2 text-right ${vCls} whitespace-nowrap">${escSvg(vVal)}</td>
                <td class="px-2 py-2 text-right text-slate-300 whitespace-nowrap">${escSvg(aVal)}</td>
                <td class="px-2 py-2 text-right text-slate-300 whitespace-nowrap">${escSvg(pdVal)}</td>
                <td class="px-2 py-2 text-right font-semibold ${pnlCls} whitespace-nowrap">${escSvg(pnlVal)}</td>
                <td class="px-2 py-2 whitespace-nowrap">
                    <span class="inline-block px-1.5 py-0.5 rounded border text-[9.5px] font-semibold ${decCls}">${escSvg(dec)}</span>
                </td>
                <td class="px-2.5 py-2 text-slate-300 break-words min-w-[240px]">${escSvg(reasonText)}</td>
            </tr>
        `;
    }).join('');

    const streamBtnCls = (k) => optionLogStreamFilter === k
        ? 'px-2.5 py-1 rounded-md bg-indigo-600 text-white font-semibold'
        : 'px-2.5 py-1 rounded-md text-slate-400 hover:text-white';
    const decBtnCls = (k) => optionLogDecisionFilter === k
        ? 'px-2.5 py-1 rounded-md bg-slate-700 text-white font-semibold'
        : 'px-2.5 py-1 rounded-md text-slate-400 hover:text-white';

    const buyerFiles = Array.isArray(payload.buyer_log_files)
        ? payload.buyer_log_files
        : (payload.buyer_log_file ? [payload.buyer_log_file] : []);
    const sellerFiles = Array.isArray(payload.seller_log_files)
        ? payload.seller_log_files
        : (payload.seller_log_file ? [payload.seller_log_file] : []);
    const fileInfoParts = [];
    const titleInfoParts = [];
    if (payload.provider) fileInfoParts.push(`Provider: ${payload.provider}`);
    if (buyerFiles.length > 1) {
        fileInfoParts.push(`Buyer: ${buyerFiles.length} files (latest: ${buyerFiles[0]})`);
        titleInfoParts.push(`Buyer (${buyerFiles.length}):\n${buyerFiles.join('\n')}`);
    } else if (buyerFiles.length === 1) {
        fileInfoParts.push(`Buyer: ${buyerFiles[0]}`);
        titleInfoParts.push(`Buyer: ${buyerFiles[0]}`);
    }
    if (sellerFiles.length > 1) {
        fileInfoParts.push(`Seller: ${sellerFiles.length} files (latest: ${sellerFiles[0]})`);
        titleInfoParts.push(`Seller (${sellerFiles.length}):\n${sellerFiles.join('\n')}`);
    } else if (sellerFiles.length === 1) {
        fileInfoParts.push(`Seller: ${sellerFiles[0]}`);
        titleInfoParts.push(`Seller: ${sellerFiles[0]}`);
    }

    const totalMatched = hasServerCounts ? Number(srvCounts.matched ?? filtered.length) : searchMatched.length;
    const hasMoreRows = hasServerCounts && Boolean(srvCounts.has_more) && totalMatched > filtered.length;
    const canLoadMore = hasMoreRows && optionLogDisplayLimit < OPTION_LOGS_MAX_LIMIT;
    _lastRenderedOptionLogRows = filtered;
    _lastRenderedOptionLogMeta = {
        provider: payload.provider || null,
        run_id: payload.run_id || null,
        filters: {
            stream: optionLogStreamFilter || 'all',
            decision: optionLogDecisionFilter || 'all',
            search: optionLogSearchFilter || '',
            start_local: optionLogStartFilter || '',
            stop_local: optionLogStopFilter || '',
            start_ms: startMs,
            stop_ms: stopMs,
            display_limit: optionLogDisplayLimit,
        },
        counts: {
            total_matched: totalMatched,
            all: countAllSide,
            buy: countBuySide,
            sell: countSellSide,
            qualified: countQualified,
            rejected: countRejected,
            has_more: hasMoreRows,
        },
        source_files: {
            buyer_log_files: buyerFiles,
            seller_log_files: sellerFiles,
        },
    };
    const rowBadge = document.getElementById('optLogsRowBadge');
    if (rowBadge) {
        rowBadge.textContent = filtered.length === totalMatched
            ? `${filtered.length.toLocaleString()} ${filtered.length === 1 ? 'row' : 'rows'}`
            : `Showing ${filtered.length.toLocaleString()} of ${totalMatched.toLocaleString()} rows`;
    }
    const fileSubtitle = document.getElementById('optLogsFileSubtitle');
    if (fileSubtitle) {
        const subTxt = fileInfoParts.join(' · ') || 'No option_buyer / option_seller log files found yet';
        fileSubtitle.textContent = subTxt;
        fileSubtitle.title = titleInfoParts.join('\n\n') || subTxt;
    }

    const filterPillsHtml = `
        <div class="inline-flex rounded-lg bg-slate-950 p-0.5 border border-slate-800">
            <button type="button" onclick="setOptionLogStreamFilter('all')" class="${streamBtnCls('all')}">All (${countAllSide.toLocaleString()})</button>
            <button type="button" onclick="setOptionLogStreamFilter('BUY')" class="${streamBtnCls('BUY')}">Buy (${countBuySide.toLocaleString()})</button>
            <button type="button" onclick="setOptionLogStreamFilter('SELL')" class="${streamBtnCls('SELL')}">Sell (${countSellSide.toLocaleString()})</button>
        </div>
        <div class="inline-flex rounded-lg bg-slate-950 p-0.5 border border-slate-800">
            <button type="button" onclick="setOptionLogDecisionFilter('all')" class="${decBtnCls('all')}">All Decisions</button>
            <button type="button" onclick="setOptionLogDecisionFilter('QUALIFIED')" class="${decBtnCls('QUALIFIED')}">Qualified / Orders (${countQualified.toLocaleString()})</button>
            <button type="button" onclick="setOptionLogDecisionFilter('REJECTED')" class="${decBtnCls('REJECTED')}">Rejected / Hold (${countRejected.toLocaleString()})</button>
        </div>
    `;
    const clearBtnHtml = optionLogSearchFilter
        ? `<button type="button" onclick="setOptionLogSearchFilter('')" class="px-2 py-1 rounded-lg bg-slate-800 hover:bg-slate-700 text-slate-300 text-[10px] font-semibold">Show All</button>`
        : '';
    const timeClearBtnHtml = (optionLogStartFilter || optionLogStopFilter)
        ? `<button type="button" onclick="clearOptionLogTimeFilters()" class="px-2 py-1 rounded-lg bg-slate-800 hover:bg-slate-700 text-slate-300 hover:text-white text-[10px] font-semibold whitespace-nowrap" title="Clear Start &amp; Stop date/time filters">Clear</button>`
        : '';
    const emptyMsg = (startMs !== null && stopMs !== null && startMs > stopMs)
        ? 'Start date/time is after Stop date/time — adjust the range to view rows.'
        : 'No log entries match the current filter.';
    const loadMoreRowHtml = hasMoreRows
        ? (canLoadMore
            ? `<tr class="bg-slate-950/80 border-t border-slate-800"><td colspan="12" class="px-4 py-3 text-center"><span class="text-slate-400 mr-3">Showing newest ${filtered.length.toLocaleString()} of ${totalMatched.toLocaleString()} matching rows</span><button type="button" onclick="loadMoreOptionLogs()" class="px-3 py-1 rounded-lg bg-indigo-600/25 hover:bg-indigo-600/45 text-indigo-200 border border-indigo-500/40 text-[11px] font-semibold transition">Load +${Math.min(OPTION_LOGS_PAGE_SIZE, OPTION_LOGS_MAX_LIMIT - optionLogDisplayLimit)} Older Rows</button></td></tr>`
            : `<tr class="bg-slate-950/80 border-t border-slate-800"><td colspan="12" class="px-4 py-3 text-center text-slate-400">Showing newest ${filtered.length.toLocaleString()} of ${totalMatched.toLocaleString()} matching rows (display cap reached — use Start/Stop or search filters to narrow older entries).</td></tr>`)
        : '';
    const finalRowsHtml = rowsHtml
        ? `${rowsHtml}${loadMoreRowHtml}`
        : `<tr><td colspan="12" class="px-4 py-10 text-center text-slate-500">${emptyMsg}</td></tr>`;

    const firstRow = filtered.length > 0 ? filtered[0] : null;
    const lastRow = filtered.length > 0 ? filtered[filtered.length - 1] : null;
    const renderSig = [
        filtered.length,
        totalMatched,
        hasMoreRows ? 1 : 0,
        optionLogDisplayLimit,
        focusRowIdx,
        optionLogStreamFilter,
        optionLogDecisionFilter,
        q,
        startMs ?? '',
        stopMs ?? '',
        firstRow ? `${firstRow.timestamp_epoch_ms}|${firstRow.stream}|${firstRow.symbol}|${firstRow.decision}` : '',
        lastRow ? `${lastRow.timestamp_epoch_ms}|${lastRow.stream}|${lastRow.symbol}|${lastRow.decision}` : '',
    ].join('::');

    const existingTbody = document.getElementById('optLogsTableBody');
    const existingFilterPills = document.getElementById('optLogsFilterPills');
    const existingClearWrap = document.getElementById('optLogsClearBtnWrap');
    const existingTimeClearWrap = document.getElementById('optLogsTimeClearWrap');

    if (existingScrollBox && existingTbody && existingFilterPills && existingClearWrap && existingTimeClearWrap) {
        // Keep #optLogsScrollContainer and filter inputs mounted across live 2.5s polls
        // so active horizontal/vertical scrollbar drags and date/time pickers are never interrupted.
        const thRsi30 = document.getElementById('optLogsThRsi30');
        if (thRsi30) thRsi30.classList.remove('hidden');
        if (existingFilterPills.dataset.lastHtml !== filterPillsHtml) {
            existingFilterPills.innerHTML = filterPillsHtml;
            existingFilterPills.dataset.lastHtml = filterPillsHtml;
        }
        if (existingClearWrap.dataset.lastHtml !== clearBtnHtml) {
            existingClearWrap.innerHTML = clearBtnHtml;
            existingClearWrap.dataset.lastHtml = clearBtnHtml;
        }
        if (existingTimeClearWrap.dataset.lastHtml !== timeClearBtnHtml) {
            existingTimeClearWrap.innerHTML = timeClearBtnHtml;
            existingTimeClearWrap.dataset.lastHtml = timeClearBtnHtml;
        }
        const inp = document.getElementById('optLogSearchInput');
        if (inp && !wasSearchFocused && inp.value !== optionLogSearchFilter) {
            inp.value = optionLogSearchFilter;
        }
        const startInp = document.getElementById('optLogStartInput');
        if (startInp && !wasStartFocused && startInp.value !== optionLogStartFilter) {
            startInp.value = optionLogStartFilter;
        }
        const stopInp = document.getElementById('optLogStopInput');
        if (stopInp && !wasStopFocused && stopInp.value !== optionLogStopFilter) {
            stopInp.value = optionLogStopFilter;
        }
        if (existingTbody.dataset.renderSig !== renderSig) {
            existingTbody.innerHTML = finalRowsHtml;
            existingTbody.dataset.renderSig = renderSig;
        }
        if (resetScroll) {
            const focusRow = document.getElementById('optLogFocusRow');
            if (focusRow) {
                existingScrollBox.scrollTop = Math.max(0, focusRow.offsetTop - Math.floor(existingScrollBox.clientHeight / 2) + Math.floor(focusRow.offsetHeight / 2));
            } else {
                existingScrollBox.scrollTop = 0;
            }
            existingScrollBox.scrollLeft = 0;
        } else {
            existingScrollBox.scrollTop = prevScrollTop;
            existingScrollBox.scrollLeft = prevScrollLeft;
        }
    } else {
        logsEl.innerHTML = `

            <div class="flex flex-wrap items-center justify-between gap-2 text-[11px] shrink-0">
                <div class="flex flex-wrap items-center gap-2">
                    <div id="optLogsFilterPills" class="flex flex-wrap items-center gap-2">${filterPillsHtml}</div>
                    <div class="flex items-center gap-1.5 px-2.5 py-1 bg-slate-800/70 border border-slate-700/60 rounded-lg text-[11px]">
                        <span class="text-slate-400">Next Minute:</span>
                        <span id="optLogsMinuteCountdown" class="mono font-semibold text-amber-300">--s</span>
                    </div>
                </div>
                <div class="flex flex-wrap items-center gap-1.5">
                    <label class="inline-flex items-center gap-1 bg-slate-950 border border-slate-800 focus-within:border-indigo-500 rounded-lg px-2 py-0.5 text-[10.5px] text-slate-400" title="Filter rows from this Start date/time (${escSvg(browserTzName)} · ${escSvg(browserTzAbbr)})">
                        <span class="uppercase text-[9.5px] font-semibold tracking-wider text-slate-400">Start</span>
                        <input id="optLogStartInput" type="datetime-local" value="${escSvg(optionLogStartFilter)}" onchange="setOptionLogStartFilter(this.value)" oninput="setOptionLogStartFilter(this.value)" class="bg-transparent text-[11px] text-white mono focus:outline-none [color-scheme:dark]">
                    </label>
                    <label class="inline-flex items-center gap-1 bg-slate-950 border border-slate-800 focus-within:border-indigo-500 rounded-lg px-2 py-0.5 text-[10.5px] text-slate-400" title="Filter rows up through this Stop date/time (${escSvg(browserTzName)} · ${escSvg(browserTzAbbr)})">
                        <span class="uppercase text-[9.5px] font-semibold tracking-wider text-slate-400">Stop</span>
                        <input id="optLogStopInput" type="datetime-local" value="${escSvg(optionLogStopFilter)}" onchange="setOptionLogStopFilter(this.value)" oninput="setOptionLogStopFilter(this.value)" class="bg-transparent text-[11px] text-white mono focus:outline-none [color-scheme:dark]">
                    </label>
                    <span id="optLogsTzBadge" class="px-1.5 py-1 rounded-lg bg-slate-800/80 border border-slate-700/70 text-[10px] mono text-cyan-300 whitespace-nowrap" title="Browser local timezone: ${escSvg(browserTzName)}">${escSvg(browserTzAbbr)}</span>
                    <span id="optLogsTimeClearWrap">${timeClearBtnHtml}</span>
                    <input id="optLogSearchInput" type="text" value="${escSvg(optionLogSearchFilter)}" oninput="setOptionLogSearchFilter(this.value)" placeholder="Filter symbol / contract / reason..." class="bg-slate-950 border border-slate-800 rounded-lg px-2.5 py-1 text-[11px] text-white mono w-44 focus:outline-none focus:border-indigo-500">
                    <span id="optLogsClearBtnWrap">${clearBtnHtml}</span>
                </div>
            </div>

            <div id="optLogsScrollContainer" class="flex-1 min-h-0 overflow-auto rounded-xl border border-slate-800/80 bg-slate-950/60">
                <table class="w-full text-left text-[11px] mono border-collapse">
                    <thead class="sticky top-0 z-10 bg-slate-950 text-slate-400 border-b border-slate-800 text-[10px] uppercase">
                        <tr>
                            <th class="px-2.5 py-2 whitespace-nowrap" title="Timestamps displayed in browser timezone (${escSvg(browserTzName)})">Time (${escSvg(browserTzAbbr)})</th>
                            <th class="px-2 py-2">Side</th>
                            <th class="px-2.5 py-2">Symbol / Contract</th>
                            <th class="px-2 py-2">Provider</th>
                            <th class="px-2 py-2 text-right">RSI</th>
                            <th id="optLogsThRsi30" class="px-2 py-2 text-right">30D RSI</th>
                            <th class="px-2 py-2 text-right">v</th>
                            <th class="px-2 py-2 text-right">a</th>
                            <th class="px-2 py-2 text-right">&Delta;P&#770;</th>
                            <th class="px-2 py-2 text-right">P/L %</th>
                            <th class="px-2 py-2">Decision</th>
                            <th class="px-2.5 py-2">Reason / Details</th>
                        </tr>
                    </thead>
                    <tbody id="optLogsTableBody">
                        ${finalRowsHtml}
                    </tbody>
                </table>
            </div>
        `;
        const newFilterPills = document.getElementById('optLogsFilterPills');
        if (newFilterPills) newFilterPills.dataset.lastHtml = filterPillsHtml;
        const newClearWrap = document.getElementById('optLogsClearBtnWrap');
        if (newClearWrap) newClearWrap.dataset.lastHtml = clearBtnHtml;
        const newTimeClearWrap = document.getElementById('optLogsTimeClearWrap');
        if (newTimeClearWrap) newTimeClearWrap.dataset.lastHtml = timeClearBtnHtml;
        const newTbody = document.getElementById('optLogsTableBody');
        if (newTbody) newTbody.dataset.renderSig = renderSig;
        const scrollBox = document.getElementById('optLogsScrollContainer');
        if (scrollBox) {
            if (resetScroll) {
                const focusRow = document.getElementById('optLogFocusRow');
                if (focusRow) {
                    scrollBox.scrollTop = Math.max(0, focusRow.offsetTop - Math.floor(scrollBox.clientHeight / 2) + Math.floor(focusRow.offsetHeight / 2));
                } else {
                    scrollBox.scrollTop = 0;
                }
                scrollBox.scrollLeft = 0;
            } else {
                scrollBox.scrollTop = prevScrollTop;
                scrollBox.scrollLeft = prevScrollLeft;
            }
        }
    }

    updateCountdown();
    if (shouldFocusSearch) {
        const inp = document.getElementById('optLogSearchInput');
        if (inp) {
            inp.focus();
            const len = inp.value.length;
            const s = typeof selStart === 'number' ? Math.min(selStart, len) : len;
            const e = typeof selEnd === 'number' ? Math.min(selEnd, len) : len;
            inp.setSelectionRange(s, e);
        }
    }
}

async function fetchOptionHistory() {
    try {
        const res = await fetch('/api/option-history');
        const data = await res.json();
        if (res.ok && data && data.status === 'ok') {
            latestOptionHistory = data;
            renderOptionDrilldown();
        }
    } catch (err) {
        console.error('Option history fetch error:', err);
    }
}

function _formatBrokerSyncLabel(provider) {
    const p = String(provider || '').trim().toLowerCase();
    if (p === 'tastytrade') return 'Sync Tastytrade History';
    if (p === 'alpaca') return 'Sync Alpaca History';
    return 'Sync Broker History';
}

async function refreshOptionHistoryFromAlpaca() {
    const btn = document.getElementById('btnOptSyncAlpaca');
    if (btn) {
        btn.disabled = true;
        btn.textContent = 'Syncing...';
    }
    let syncedProv = latestOptionHistory && latestOptionHistory.provider;
    try {
        const res = await fetch('/api/option-history/refresh', { method: 'POST' });
        const data = await res.json();
        if (res.ok && data && data.status === 'ok') {
            latestOptionHistory = data;
            window._optLedgerLogsCache = {};
            syncedProv = data.provider || syncedProv;
            renderOptionDrilldown();
            const brokerName = syncedProv ? (syncedProv.charAt(0).toUpperCase() + syncedProv.slice(1)) : 'broker';
            if (data.backfill_status === 'error' || data.backfill_status === 'disabled') {
                showToast(`${brokerName} sync ${data.backfill_status}: ${data.backfill_error || 'Check credentials/logs'}`, 'error');
            } else {
                showToast(`Synced open & closed option contract histories from ${brokerName}.`);
            }
        } else {
            showToast(`Sync failed: ${(data && data.message) || 'Unknown error'}`, 'error');
        }
    } catch (err) {
        showToast(`Sync error: ${err.message}`, 'error');
    } finally {
        if (btn) {
            btn.disabled = false;
            btn.textContent = _formatBrokerSyncLabel(syncedProv);
        }
    }
}


function renderOptionDrilldown() {
    if (window._optPanState && (window._optPanState.dragState.active || window._optPanState.rangeDragging)) {
        return;
    }
    const data = latestOptionHistory || { open_contracts: [], closed_contracts: [], open_summary: {}, closed_summary: {} };
    const openList = data.open_contracts || [];
    const closedList = data.closed_contracts || [];
    const isBuyer = optionDrilldownMode === 'buyer';

    // Header tabs & styling
    document.getElementById('optTabOpenCount').textContent = openList.length;
    document.getElementById('optTabClosedCount').textContent = closedList.length;
    const tabBuyer = document.getElementById('tabOptBuyer');
    const tabSeller = document.getElementById('tabOptSeller');
    const modalDot = document.getElementById('optModalDot');
    const modalTitle = document.getElementById('optModalTitle');
    const listHeaderLabel = document.getElementById('optListHeaderLabel');

    if (isBuyer) {
        tabBuyer.className = 'px-2.5 py-1 rounded-md transition bg-cyan-600 text-white';
        tabSeller.className = 'px-2.5 py-1 rounded-md transition text-slate-400 hover:text-white';
        modalDot.className = 'w-2.5 h-2.5 rounded-full bg-cyan-400';
        modalTitle.textContent = 'Option Buyer (1m Sync) — Open Contracts';
        listHeaderLabel.textContent = 'Select Open Contract';
    } else {
        tabSeller.className = 'px-2.5 py-1 rounded-md transition bg-amber-600 text-white';
        tabBuyer.className = 'px-2.5 py-1 rounded-md transition text-slate-400 hover:text-white';
        modalDot.className = 'w-2.5 h-2.5 rounded-full bg-amber-400';
        modalTitle.textContent = 'Option Seller (1m Sync) — Closed Contracts';
        listHeaderLabel.textContent = 'Select Closed Contract';
    }

    const provBadge = document.getElementById('optProviderBadge');
    const activeProv = String(data.provider || '').trim().toLowerCase();
    const activeEnv = String(data.env || '').trim().toLowerCase();
    if (provBadge) {
        provBadge.textContent = activeProv ? `${activeProv.toUpperCase()}${activeEnv ? ' · ' + activeEnv.toUpperCase() : ''}` : 'BROKER';
    }
    const syncBtn = document.getElementById('btnOptSyncAlpaca');
    if (syncBtn && !syncBtn.disabled) {
        syncBtn.textContent = _formatBrokerSyncLabel(activeProv);
    }

    const bfBadge = document.getElementById('optBackfillBadge');
    if (bfBadge) {
        const st = data.backfill_status || 'idle';
        bfBadge.textContent = `backfill: ${st}`;
        bfBadge.title = data.backfill_error || '';
        bfBadge.className = `text-[10px] mono px-2 py-0.5 rounded border ${
            st === 'completed'
                ? 'bg-emerald-950/50 text-emerald-300 border-emerald-800/60'
                : (st === 'running'
                    ? 'bg-cyan-950/50 text-cyan-300 border-cyan-800/60'
                    : ((st === 'error' || st === 'disabled')
                        ? 'bg-rose-950/50 text-rose-300 border-rose-800/60'
                        : 'bg-slate-800 text-slate-300 border-slate-700'))
        }`;
    }

    const bfErrBanner = document.getElementById('optBackfillErrorBanner');
    if (bfErrBanner) {
        if (data.backfill_error && (data.backfill_status === 'error' || data.backfill_status === 'disabled')) {
            bfErrBanner.textContent = `${(activeProv || 'broker').toUpperCase()} backfill ${data.backfill_status}: ${data.backfill_error}`;
            bfErrBanner.classList.remove('hidden');
        } else {
            bfErrBanner.textContent = '';
            bfErrBanner.classList.add('hidden');
        }
    }

    // Aggregate Banner
    const sum = isBuyer ? (data.open_summary || {}) : (data.closed_summary || {});
    const aggCount = isBuyer ? (sum.open_count ?? openList.length) : (sum.closed_count ?? closedList.length);
    const aggCost = safeNum(sum.total_cost_basis) ?? 0;
    const aggVal = safeNum(isBuyer ? sum.total_market_value : sum.total_proceeds) ?? 0;
    const aggPnlD = safeNum(sum.total_pnl_dollars) ?? 0;
    const aggPnlP = safeNum(sum.total_pnl_pct) ?? 0;

    document.getElementById('optAggCount').textContent = aggCount;
    document.getElementById('optAggCost').textContent = `$${aggCost.toFixed(2)}`;
    document.getElementById('optAggValLabel').textContent = isBuyer ? 'Current Market Value:' : 'Total Sale Proceeds:';
    document.getElementById('optAggVal').textContent = `$${aggVal.toFixed(2)}`;
    document.getElementById('optAggPnlLabel').textContent = isBuyer ? 'Total Unrealized P/L:' : 'Total Realized Profit/Loss:';
    const aggPnlEl = document.getElementById('optAggPnl');
    aggPnlEl.textContent = `${fmtSignedDollars(aggPnlD)} (${aggPnlP >= 0 ? '+' : ''}${aggPnlP.toFixed(2)}%)`;
    aggPnlEl.className = `font-bold ml-1 ${aggPnlD >= 0 ? 'text-emerald-400' : 'text-rose-400'}`;
    const aggExtraEl = document.getElementById('optAggExtra');
    if (aggExtraEl) {
        aggExtraEl.textContent = isBuyer
            ? (data.backfill_last_utc ? `Last Sync: ${fmtShortLocalTs(data.backfill_last_utc)}` : '')
            : `Wins: ${sum.win_count ?? 0} · Losses: ${sum.loss_count ?? 0}`;
    }

    // Contract List & Selection (preserve vertical & horizontal scroll positions)
    const listEl = document.getElementById('optContractList');
    const detailEl = document.getElementById('optContractDetailPane');
    const items = isBuyer ? openList : closedList;
    const prevListTop = listEl ? listEl.scrollTop : 0;
    const prevListLeft = listEl ? listEl.scrollLeft : 0;
    const prevDetailTop = detailEl ? detailEl.scrollTop : 0;
    const prevDetailLeft = detailEl ? detailEl.scrollLeft : 0;
    const prevLedgerBox = document.getElementById('optLedgerScrollContainer');
    const prevLedgerTop = prevLedgerBox ? prevLedgerBox.scrollTop : 0;
    const prevLedgerLeft = prevLedgerBox ? prevLedgerBox.scrollLeft : 0;

    if (items.length === 0) {
        const drillLogBtn = document.getElementById('btnOptDrilldownBuySellLog');
        if (drillLogBtn) {
            drillLogBtn.title = 'View Buy/Sell Log Details (±3 entries around triggering buy/sell)';
        }
        const findBestBtn = document.getElementById('btnOptDrilldownFindBest');
        if (findBestBtn) {
            if (FINDBEST_ENABLED) {
                findBestBtn.classList.remove('hidden');
                findBestBtn.disabled = true;
                findBestBtn.classList.add('opacity-50', 'cursor-not-allowed');
                findBestBtn.title = isBuyer
                    ? 'Select an open contract to run Find Best & dynamic rules analysis'
                    : 'Select a closed contract to run Find Best analysis';
            } else {
                findBestBtn.classList.add('hidden');
            }
        }
        const syncLabel = _formatBrokerSyncLabel(activeProv);
        listEl.innerHTML = `
            <div class="p-4 rounded-xl bg-slate-950/60 border border-slate-800/70 text-center space-y-1.5">
                <div class="text-xs font-semibold text-slate-300">No ${isBuyer ? 'Open' : 'Closed'} Contracts Found</div>
                <p class="text-[11px] text-slate-500">${isBuyer ? 'Open option positions or newly placed Option Buyer orders will appear here and track minute by minute.' : 'Completed Option Seller exits or historical closed orders will appear here.'}</p>
            </div>`;
        delete listEl.dataset.lastHtml;
        detailEl.innerHTML = `<div class="text-xs text-slate-500 text-center py-12">No ${isBuyer ? 'open' : 'closed'} contracts available to chart. Click "${syncLabel}" if orders were placed outside this session.</div>`;
        delete detailEl.dataset.lastHtml;
        activeOptionHistoryPoints = [];
        window._optChartState = null;
        window._optActiveRenderParams = null;
        return;
    }

    const getKey = (c) => isBuyer ? c.contract : c.trade_id;
    let activeKey = isBuyer ? selectedBuyerContract : selectedSellerTradeId;
    let selectedItem = items.find(c => getKey(c) === activeKey) || items[0];
    activeKey = getKey(selectedItem);
    if (isBuyer) selectedBuyerContract = activeKey;
    else selectedSellerTradeId = activeKey;

    const drillLogBtn = document.getElementById('btnOptDrilldownBuySellLog');
    if (drillLogBtn) {
        const activeSym = String((selectedItem && (selectedItem.underlying || selectedItem.contract)) || '').trim().toUpperCase();
        drillLogBtn.title = activeSym
            ? `View Buy/Sell Log Details (±3 entries around buy/sell) for ${activeSym}`
            : 'View Buy/Sell Log Details (±3 entries around triggering buy/sell)';
    }
    const findBestBtn = document.getElementById('btnOptDrilldownFindBest');
    if (findBestBtn) {
        if (FINDBEST_ENABLED) {
            findBestBtn.classList.remove('hidden', 'opacity-50', 'cursor-not-allowed');
            findBestBtn.disabled = false;
            const cSym = String((selectedItem && selectedItem.contract) || '').trim().toUpperCase();
            findBestBtn.title = isBuyer
                ? (cSym
                    ? `Run live Find Best & dynamic exit rules analysis on open contract ${cSym}`
                    : 'Run live Find Best & dynamic exit rules analysis on this open contract')
                : (cSym
                    ? `Run Find Best exit & parms.ini tuning analysis for ${cSym}`
                    : 'Run Find Best exit & parms.ini tuning analysis');
        } else {
            findBestBtn.classList.add('hidden');
        }
    }

    const scopedKey = `${optionDrilldownMode}:${activeKey}`;
    const contractChanged = window._optPanState.activeContractKey !== scopedKey;
    if (contractChanged) {
        resetOptPanView(scopedKey);
    }

    const nextListHtml = items.map(c => {
        const k = getKey(c);
        const selected = k === activeKey;
        const pnlD = safeNum(isBuyer ? c.pnl_dollars : c.total_pnl_dollars) ?? 0;
        const pnlP = safeNum(isBuyer ? c.pnl_pct : c.total_pnl_pct) ?? 0;
        const endPrice = safeNum(isBuyer ? c.current_price : c.exit_price) ?? 0;
        const entryP = safeNum(c.entry_price) ?? 0;
        const pos = pnlD >= 0;
        const borderCls = selected
            ? (isBuyer ? 'border-cyan-500/80 bg-cyan-950/25 shadow-md shadow-cyan-950/40' : 'border-amber-500/80 bg-amber-950/25 shadow-md shadow-amber-950/40')
            : 'border-slate-800/80 bg-slate-950/60 hover:border-slate-700';
        const spec = c.strike ? `${c.underlying} $${Number(c.strike).toFixed(c.strike % 1 === 0 ? 0 : 2)} ${c.right}` : (c.underlying || '');
        const pts = c.history || [];

        return `
            <div role="button" tabindex="0" onclick="selectOptionContractItem('${escSvg(k)}')" onkeydown="if(event.key==='Enter'||event.key===' '){event.preventDefault();selectOptionContractItem('${escSvg(k)}');}" class="w-full text-left p-2.5 rounded-xl border transition cursor-pointer ${borderCls} space-y-1.5">
                <div class="flex items-start justify-between gap-2">
                    <div class="min-w-0">
                        <div class="mono text-[11px] font-bold text-white truncate">${escSvg(c.contract)}</div>
                        <div class="text-[10px] text-slate-400 mono truncate">${escSvg(spec)} · x${c.qty} ${c.expiry ? '· ' + escSvg(c.expiry) : ''}</div>
                    </div>
                    ${buildMiniSparklineSvg(pts, pos)}
                </div>
                <div class="flex items-center justify-between text-[11px] mono pt-1 border-t border-slate-800/60">
                    <span class="text-slate-300">$${entryP.toFixed(2)} &rarr; $${endPrice.toFixed(2)}</span>
                    <span class="font-bold ${pos ? 'text-emerald-400' : 'text-rose-400'}">${fmtSignedDollars(pnlD)} (${pnlP >= 0 ? '+' : ''}${pnlP.toFixed(2)}%)</span>
                </div>
                <div class="flex items-center justify-between text-[9.5px] text-slate-500 mono pt-0.5">
                    <span>${isBuyer ? 'Bought' : 'Sold'}: ${escSvg(fmtShortLocalTs(isBuyer ? c.purchased_at_utc : c.sold_at_utc))}</span>
                    <span>${pts.length}m tracked</span>
                </div>
            </div>
        `;
    }).join('');
    if (listEl.dataset.lastHtml !== nextListHtml) {
        listEl.innerHTML = nextListHtml;
        listEl.dataset.lastHtml = nextListHtml;
        listEl.scrollTop = prevListTop;
        listEl.scrollLeft = prevListLeft;
    }

    // Render Right Detail Pane for selectedItem
    const pts = selectedItem.history || [];
    const prePts = selectedItem.pre_entry_history || [];
    const allChartPts = _mergeOptionContractPoints(selectedItem);
    activeOptionHistoryPoints = allChartPts;

    const entryP = safeNum(selectedItem.entry_price) ?? 0;
    const endP = safeNum(isBuyer ? selectedItem.current_price : selectedItem.exit_price) ?? 0;
    const costB = safeNum(selectedItem.cost_basis) ?? 0;
    const endVal = safeNum(isBuyer ? selectedItem.market_value : selectedItem.proceeds) ?? 0;
    const totalPnlD = safeNum(isBuyer ? selectedItem.pnl_dollars : selectedItem.total_pnl_dollars) ?? 0;
    const totalPnlP = safeNum(isBuyer ? selectedItem.pnl_pct : selectedItem.total_pnl_pct) ?? 0;
    const isWin = totalPnlD >= 0;

    const pricesArr = pts.map(p => safeNum(p.price)).filter(v => v !== null);
    const pnlsArr = pts.map(p => safeNum(p.pnl_dollars)).filter(v => v !== null);
    const lowP = pricesArr.length ? Math.min(...pricesArr) : endP;
    const highP = pricesArr.length ? Math.max(...pricesArr) : endP;
    const peakPnlD = pnlsArr.length ? Math.max(...pnlsArr) : totalPnlD;
    const minPnlD = pnlsArr.length ? Math.min(...pnlsArr) : totalPnlD;
    const holdMins = isBuyer
        ? (selectedItem.purchased_at_utc ? Math.max(0, (Date.now() - Date.parse(selectedItem.purchased_at_utc)) / 60000) : pts.length)
        : (safeNum(selectedItem.hold_minutes) ?? pts.length);

    const ledgerRenderKey = `${scopedKey}|${allChartPts.length}|${allChartPts.length ? (allChartPts[0].minute_utc || allChartPts[0].timestamp || '') : ''}|${allChartPts.length ? (allChartPts[allChartPts.length - 1].minute_utc || allChartPts[allChartPts.length - 1].timestamp || '') : ''}`;
    window._optLedgerActiveRenderKey = ledgerRenderKey;
    const cachedLedgerLogs = _getCachedOptionLedgerLogs(ledgerRenderKey, isBuyer);
    const ledgerInitialEntries = cachedLedgerLogs ? cachedLedgerLogs.entries : null;
    const ledgerRows = _buildOptionLedgerRowsHtml(allChartPts, selectedItem, ledgerInitialEntries, !cachedLedgerLogs);
    const ledgerLogStatusText = cachedLedgerLogs
        ? _fmtLedgerLogStatusLabel(cachedLedgerLogs.entries, allChartPts, selectedItem)
        : 'Loading buy/sell logs...';

    const detailHeaderMeta = selectedItem.strike
        ? `${selectedItem.underlying} $${Number(selectedItem.strike).toFixed(selectedItem.strike % 1 === 0 ? 0 : 2)} ${selectedItem.right} · Exp ${selectedItem.expiry || '--'} · Qty ${selectedItem.qty}`
        : `${selectedItem.underlying} · Qty ${selectedItem.qty}`;

    const chartSvgHtml = buildOptionHistoryChartSvg(allChartPts, selectedItem, !isBuyer, false);
    const timelineHint = prePts.length > 0
        ? `${allChartPts.length}m (${prePts.length}m pre + ${pts.length}m hold)`
        : `${pts.length}m hold`;

    detailEl.innerHTML = `
        <div class="flex flex-wrap items-center justify-between gap-2 pb-3 border-b border-slate-800/80">
            <div>
                <div class="flex items-center gap-2">
                    <span class="mono text-base font-extrabold text-white">${escSvg(selectedItem.contract)}</span>
                    <span class="text-[10px] px-2 py-0.5 rounded-full font-semibold border ${isBuyer ? 'bg-cyan-500/10 text-cyan-300 border-cyan-500/30' : 'bg-amber-500/10 text-amber-300 border-amber-500/30'}">${isBuyer ? 'OPEN POSITION' : 'CLOSED TRADE'}</span>
                </div>
                <div class="text-[11px] text-slate-400 mono mt-0.5">
                    ${escSvg(detailHeaderMeta)} · Bought ${escSvg(fmtShortLocalTs(selectedItem.purchased_at_utc))}
                    ${isBuyer ? `· Holding ${fmtDurationMin(holdMins)}` : ` &rarr; Sold ${escSvg(fmtShortLocalTs(selectedItem.sold_at_utc))} (${fmtDurationMin(holdMins)})`}
                </div>
            </div>
            <div class="text-right mono text-[10px] text-slate-400">
                <div>Source: <span class="text-slate-200">${escSvg(selectedItem.history_source || 'live')}</span> · <span class="text-cyan-300">${escSvg(timelineHint)}</span></div>
                ${(isBuyer ? selectedItem.buy_reason : selectedItem.reason) ? `<div class="max-w-[240px] truncate" title="${escSvg(isBuyer ? selectedItem.buy_reason : selectedItem.reason)}">Trigger: <span class="text-slate-300">${escSvg(isBuyer ? selectedItem.buy_reason : selectedItem.reason)}</span></div>` : ''}
            </div>
        </div>

        <!-- 4 KPI Cards -->
        <div class="grid grid-cols-2 sm:grid-cols-4 gap-2.5 text-xs">
            <div class="p-3 rounded-xl bg-slate-950/60 border border-slate-800/80">
                <div class="text-[10px] uppercase tracking-wider text-slate-400">Entry / Cost Basis</div>
                <div class="mono text-sm font-bold text-white mt-1">$${entryP.toFixed(2)} <span class="text-[11px] font-normal text-slate-400">/ct</span></div>
                <div class="mono text-[10px] text-slate-400 mt-0.5">Cost: $${costB.toFixed(2)}</div>
            </div>
            <div class="p-3 rounded-xl bg-slate-950/60 border border-slate-800/80">
                <div class="text-[10px] uppercase tracking-wider text-slate-400">${isBuyer ? 'Current / Market Val' : 'Exit / Proceeds'}</div>
                <div class="mono text-sm font-bold text-cyan-300 mt-1">$${endP.toFixed(2)} <span class="text-[11px] font-normal text-slate-400">/ct</span></div>
                <div class="mono text-[10px] text-slate-400 mt-0.5">${isBuyer ? 'Value' : 'Proceeds'}: $${endVal.toFixed(2)}</div>
            </div>
            <div class="p-3 rounded-xl border ${isWin ? 'bg-emerald-950/20 border-emerald-800/60' : 'bg-rose-950/20 border-rose-800/60'}">
                <div class="text-[10px] uppercase tracking-wider ${isWin ? 'text-emerald-300' : 'text-rose-300'}">${isBuyer ? 'Unrealized P/L' : 'Total Profit / Loss'}</div>
                <div class="mono text-sm font-extrabold ${isWin ? 'text-emerald-400' : 'text-rose-400'} mt-1">${fmtSignedDollars(totalPnlD)}</div>
                <div class="mono text-[11px] font-bold ${isWin ? 'text-emerald-300' : 'text-rose-300'} mt-0.5">${totalPnlP >= 0 ? '+' : ''}${totalPnlP.toFixed(2)}%</div>
            </div>
            <div class="p-3 rounded-xl bg-slate-950/60 border border-slate-800/80">
                <div class="text-[10px] uppercase tracking-wider text-slate-400">Hold Range (${pts.length}m)</div>
                <div class="mono text-[11px] font-semibold text-slate-200 mt-1">$${lowP.toFixed(2)} – $${highP.toFixed(2)}</div>
                <div class="mono text-[10px] text-slate-400 mt-0.5">Peak ${fmtSignedDollars(peakPnlD)} · Low ${fmtSignedDollars(minPnlD)}</div>
            </div>
        </div>

        ${(() => {
            if (!isBuyer) return '';
            const osSt = latestOptionSellerStatus || {};
            const dMode = _normalizeDynMode(osSt.dynamic_rules_mode);
            const cSym = String(selectedItem.contract || '').trim();
            const dMap = osSt.dynamic_rules_by_symbol || {};
            const dyn = dMap[cSym] || dMap[cSym.toUpperCase()] || null;
            if (dMode === 'off' && !dyn) return '';
            const mb = _fmtDynamicModeBadge(dMode);
            const sb = dyn ? _fmtDynamicStatusBadge(dyn.status, dMode) : { label: 'AWAITING 1M BAR', cls: 'bg-slate-800 text-slate-400 border-slate-700' };
            const wrapCls = dMode === 'view_and_act'
                ? 'bg-emerald-950/15 border-emerald-500/35'
                : 'bg-amber-950/15 border-amber-500/35';
            if (!dyn) {
                return `
                    <div class="p-3 rounded-xl border ${wrapCls} mono text-[11px] flex flex-wrap items-center justify-between gap-2">
                        <div class="flex items-center gap-2">
                            <span class="text-[10px] font-bold uppercase tracking-wider text-slate-200">Dynamic Exit Rules</span>
                            <span class="text-[9px] px-1.5 py-0.5 rounded border font-bold ${mb.cls}">${escSvg(mb.label)}</span>
                            <span class="text-[9px] px-1.5 py-0.5 rounded border font-bold ${sb.cls}">${escSvg(sb.label)}</span>
                        </div>
                        <div class="text-[10px] text-slate-400">Tiers: ${escSvg(osSt.dynamic_ratchet_tiers || '--')} · Updates on next finalized 1m bar</div>
                    </div>
                `;
            }
            const effAct = safeNum(dyn.eff_ts_activation_pct);
            const effDd = safeNum(dyn.eff_ts_drawdown_pct);
            const stAct = safeNum(dyn.static_ts_activation_pct);
            const stDd = safeNum(dyn.static_ts_drawdown_pct);
            const effSl = safeNum(dyn.eff_sl_pct);
            const stSl = safeNum(dyn.static_sl_pct);
            const mult = safeNum(dyn.adapt_mult);
            const sig = safeNum(dyn.vol_sigma_pct);
            const spr = safeNum(dyn.spread_pct);
            const beAct = safeNum(dyn.breakeven_activation_pct);
            const beFlr = safeNum(dyn.breakeven_floor_pct);
            const tierTxt = dyn.active_ratchet_tier
                ? `Tier ≥ +${Number(dyn.active_ratchet_tier.peak_pct).toFixed(0)}% (base -${Number(dyn.active_ratchet_tier.base_dd_pct).toFixed(1)}%)`
                : 'Pre-tier (base)';
            const trigLine = dyn.would_trigger && dyn.trigger_reason
                ? `<div class="mt-2 px-2.5 py-1.5 rounded-lg border text-[10.5px] ${dMode === 'view_and_act' ? 'bg-emerald-950/40 border-emerald-500/40 text-emerald-200' : 'bg-amber-950/40 border-amber-500/40 text-amber-200'}"><strong>${dMode === 'view_and_act' ? 'ACTIVE OVERRIDE:' : 'SHADOW ALERT (NO ORDER):'}</strong> ${escSvg(dyn.trigger_reason)}</div>`
                : '';
            return `
                <div class="p-3 rounded-xl border ${wrapCls} mono text-[10.5px] space-y-2">
                    <div class="flex flex-wrap items-center justify-between gap-2">
                        <div class="flex flex-wrap items-center gap-2">
                            <span class="text-[10px] font-bold uppercase tracking-wider text-slate-100">Dynamic Exit Rules (Peak-Ratchet + Vol/Spread)</span>
                            <span class="text-[9px] px-1.5 py-0.5 rounded border font-bold ${mb.cls}" title="${escSvg(mb.desc)}">${escSvg(mb.label)}</span>
                            <span class="text-[9px] px-1.5 py-0.5 rounded border font-bold ${sb.cls}">${escSvg(sb.label)}</span>
                        </div>
                        ${FINDBEST_ENABLED ? `<button type="button" onclick="openFindBestFromDrilldown()" class="px-2 py-0.5 rounded bg-amber-600/20 hover:bg-amber-600/40 text-amber-300 border border-amber-500/40 text-[10px] font-semibold transition">Inspect in Find Best &rarr;</button>` : ''}
                    </div>
                    <div class="grid grid-cols-2 lg:grid-cols-4 gap-2">
                        <div class="px-2.5 py-1.5 rounded-lg bg-slate-950/70 border border-slate-800/80">
                            <div class="text-[9px] uppercase text-slate-400">Dynamic Trailing Stop</div>
                            <div class="text-white font-bold">+${effAct !== null ? effAct.toFixed(1) : '--'}% / -${effDd !== null ? effDd.toFixed(2) : '--'}%</div>
                            <div class="text-[9.5px] text-slate-400">Static: +${stAct !== null ? stAct.toFixed(1) : '--'}% / -${stDd !== null ? stDd.toFixed(1) : '--'}% · ${escSvg(tierTxt)}</div>
                        </div>
                        <div class="px-2.5 py-1.5 rounded-lg bg-slate-950/70 border border-slate-800/80">
                            <div class="text-[9px] uppercase text-slate-400">Adaptive Soft Stop-Loss</div>
                            <div class="font-bold ${dyn.dyn_sl_breached ? 'text-rose-400' : 'text-slate-100'}">${effSl !== null && effSl > 0 ? '-' + effSl.toFixed(2) + '%' : 'Disabled'}</div>
                            <div class="text-[9.5px] text-slate-400">Static: ${stSl !== null && stSl > 0 ? '-' + stSl.toFixed(1) + '%' : 'off'}${dyn.dyn_sl_breached ? ' · <span class="text-rose-300">BREACHED</span>' : ''}</div>
                        </div>
                        <div class="px-2.5 py-1.5 rounded-lg bg-slate-950/70 border border-slate-800/80">
                            <div class="text-[9px] uppercase text-slate-400">Breakeven Profit Lock</div>
                            <div class="font-bold ${dyn.breakeven_armed ? 'text-teal-300' : 'text-slate-300'}">${dyn.breakeven_armed ? 'ARMED (+' + (beFlr !== null ? beFlr.toFixed(1) : '0.5') + '%)' : (beAct !== null && beAct > 0 ? 'Arms @ +' + beAct.toFixed(1) + '%' : 'Disabled')}</div>
                            <div class="text-[9.5px] text-slate-400">Peak ${safeNum(dyn.peak_pnl_pct) !== null ? (safeNum(dyn.peak_pnl_pct) >= 0 ? '+' : '') + safeNum(dyn.peak_pnl_pct).toFixed(2) + '%' : '--'} · DD ${safeNum(dyn.drawdown_pct) !== null ? '-' + safeNum(dyn.drawdown_pct).toFixed(2) + '%' : '0.00%'}</div>
                        </div>
                        <div class="px-2.5 py-1.5 rounded-lg bg-slate-950/70 border border-slate-800/80">
                            <div class="text-[9px] uppercase text-slate-400">Vol / Spread Adaptation</div>
                            <div class="font-bold text-cyan-300">x${mult !== null ? mult.toFixed(2) : '1.00'} <span class="text-[9.5px] font-normal text-slate-400">(${Number(dyn.samples || 0)}m)</span></div>
                            <div class="text-[9.5px] text-slate-400">&sigma;=${sig !== null ? sig.toFixed(2) + '%' : '--'} · Spr=${spr !== null ? spr.toFixed(1) + '%' : '--'} · v=${safeNum(dyn.underlying_v) !== null ? (safeNum(dyn.underlying_v) >= 0 ? '+' : '') + safeNum(dyn.underlying_v).toFixed(3) : '--'}</div>
                        </div>
                    </div>
                    ${trigLine}
                </div>
            `;
        })()}

        <!-- 2-Panel Chart + Pan Toolbar + Hover Bar -->
        <div class="bg-slate-950/70 border border-slate-800/80 rounded-xl p-3.5 space-y-2">
            <div class="flex flex-wrap items-center justify-between gap-2">
                <div class="flex flex-wrap items-center gap-2">
                    <span id="optModeBadge" class="text-[9.5px] mono px-1.5 py-0.5 rounded bg-emerald-500/15 text-emerald-300 border border-emerald-500/30 font-semibold">LIVE</span>
                    <div id="optWindowButtons" class="inline-flex items-center rounded-lg bg-slate-900/90 border border-slate-800 p-0.5 text-[10px] mono">
                        <button type="button" data-opt-win="20" onclick="setOptWindowBars(20)" class="opt-win-btn px-1.5 py-0.5 rounded text-slate-400 hover:text-white transition">20m</button>
                        <button type="button" data-opt-win="60" onclick="setOptWindowBars(60)" class="opt-win-btn px-1.5 py-0.5 rounded bg-cyan-600 text-white font-semibold transition">1h</button>
                        <button type="button" data-opt-win="120" onclick="setOptWindowBars(120)" class="opt-win-btn px-1.5 py-0.5 rounded text-slate-400 hover:text-white transition">2h</button>
                        <button type="button" data-opt-win="240" onclick="setOptWindowBars(240)" class="opt-win-btn px-1.5 py-0.5 rounded text-slate-400 hover:text-white transition">4h</button>
                        <button type="button" data-opt-win="390" onclick="setOptWindowBars(390)" class="opt-win-btn px-1.5 py-0.5 rounded text-slate-400 hover:text-white transition">6.5h</button>
                        <button type="button" data-opt-win="0" onclick="setOptWindowBars(0)" class="opt-win-btn px-1.5 py-0.5 rounded text-slate-400 hover:text-white transition">All</button>
                    </div>
                </div>
                <div class="flex flex-wrap items-center gap-2.5 text-[10px] mono text-slate-400">
                    <span class="hidden sm:inline">Drag chart to slide history</span>
                    <span class="inline-flex items-center gap-1 text-cyan-300"><span class="w-2.5 h-0.5 bg-cyan-400 inline-block"></span>Option ($)</span>
                    <span class="inline-flex items-center gap-1 text-purple-300"><span class="w-2.5 h-0.5 bg-purple-400 inline-block"></span>${escSvg(selectedItem.underlying || 'Stock')} ($)</span>
                    <span class="inline-flex items-center gap-1 text-yellow-300"><span class="w-2.5 h-0.5 bg-yellow-400 inline-block border-t border-dashed"></span>Entry</span>
                </div>
            </div>
            <div id="optChartHoverReadout" class="text-[11px] mono bg-slate-900/90 border border-slate-800 rounded-lg px-3 py-1.5 min-h-[28px] flex items-center">
                <span class="text-slate-500">Hover over any minute on the chart to inspect exact option price, underlying stock price, and P/L ($ and %).</span>
            </div>
            <div id="optChartHost">
                ${chartSvgHtml}
            </div>
            <div id="optTimelineBar" class="pt-1.5 border-t border-slate-800/70 flex flex-wrap items-center gap-2 text-[10px] mono text-slate-400">
                <div class="flex items-center gap-1 shrink-0">
                    <button type="button" id="btnOptOldest" onclick="stepOptPan('oldest')" class="px-1.5 py-0.5 rounded bg-slate-900 hover:bg-slate-800 text-slate-300 border border-slate-800 transition disabled:opacity-35" title="Jump to earliest bar">|&lt;</button>
                    <button type="button" id="btnOptBack" onclick="stepOptPan('back')" class="px-1.5 py-0.5 rounded bg-slate-900 hover:bg-slate-800 text-slate-300 border border-slate-800 transition disabled:opacity-35" title="Slide older">&lt;</button>
                </div>
                <span id="optActiveDateBadge" class="px-2 py-0.5 rounded bg-slate-900 border border-slate-700/80 text-cyan-300 font-bold whitespace-nowrap shrink-0" title="Visible chart date range">--</span>
                <input id="optPanRange" type="range" min="0" max="0" value="0" step="1" onpointerdown="window._optPanState.rangeDragging=true" oninput="onOptRangeInput(this)" onpointerup="window._optPanState.rangeDragging=false" onchange="window._optPanState.rangeDragging=false" class="flex-1 min-w-[120px] h-1.5 bg-slate-800 rounded-lg appearance-none cursor-pointer accent-cyan-400" title="Slide through pre-entry and contract history" />
                <div class="flex items-center gap-1 shrink-0">
                    <button type="button" id="btnOptForward" onclick="stepOptPan('forward')" class="px-1.5 py-0.5 rounded bg-slate-900 hover:bg-slate-800 text-slate-300 border border-slate-800 transition disabled:opacity-35" title="Slide newer">&gt;</button>
                    <button type="button" id="btnOptLive" onclick="snapOptToLive()" class="px-2 py-0.5 rounded border font-semibold transition bg-slate-900 text-slate-400 border-slate-800" title="Snap back to live edge">Live</button>
                </div>
                <span id="optRangeSummary" class="text-[10px] text-slate-400 ml-auto truncate max-w-full"></span>
            </div>
        </div>

        <!-- Minute-by-Minute History + Merged Buy/Sell Log Table -->
        <div class="rounded-xl border border-slate-800/80 bg-slate-950/50 overflow-hidden">
            <div class="px-3.5 py-2 bg-slate-950/80 border-b border-slate-800 flex flex-wrap items-center justify-between gap-2 text-[10px] font-bold uppercase tracking-wider text-slate-400">
                <span>Minute-by-Minute History (${allChartPts.length} bars · ${pts.length}m hold${prePts.length ? ` · ${prePts.length}m pre-entry` : ''})</span>
                <span id="optLedgerLogStatus" class="font-normal text-slate-400 normal-case mono text-[10px]">${escSvg(ledgerLogStatusText)}</span>
            </div>
            <div id="optLedgerScrollContainer" class="max-h-72 overflow-auto">
                <table class="w-full text-left text-[10.5px] mono border-collapse">
                    <thead class="sticky top-0 z-10 bg-slate-950 text-slate-400 border-b border-slate-800 text-[9.5px] uppercase">
                        <tr>
                            <th class="px-1.5 py-1.5 whitespace-nowrap">Min (${escSvg(displayTzAbbr || 'TZ')})</th>
                            <th class="px-1.5 py-1.5 text-right whitespace-nowrap">Opt</th>
                            <th class="px-1.5 py-1.5 text-right text-purple-300 whitespace-nowrap">Stk</th>
                            <th class="px-1.5 py-1.5 text-right whitespace-nowrap">Opt &Delta;</th>
                            <th class="px-1.5 py-1.5 text-right whitespace-nowrap">Val</th>
                            <th class="px-1.5 py-1.5 text-right whitespace-nowrap">P/L $</th>
                            <th class="px-1.5 py-1.5 text-right whitespace-nowrap">P/L %</th>
                            <th class="px-1.5 py-1.5 text-center whitespace-nowrap">Src</th>
                            <th class="px-1.5 py-1.5 whitespace-nowrap border-l border-slate-800/90 text-emerald-300/90">Side</th>
                            <th class="px-1.5 py-1.5 whitespace-nowrap text-indigo-300/90">Provider</th>
                            <th class="px-1.5 py-1.5 whitespace-nowrap">Decision</th>
                            <th class="px-2 py-1.5 whitespace-nowrap">Reason / Details</th>
                        </tr>
                    </thead>
                    <tbody id="optLedgerTbody" class="divide-y divide-slate-800/50">
                        ${ledgerRows || `<tr><td colspan="12" class="px-3 py-4 text-center text-slate-500">No minute bars yet.</td></tr>`}
                    </tbody>
                </table>
            </div>
        </div>
    `;
    if (contractChanged) {
        detailEl.scrollTop = 0;
        detailEl.scrollLeft = 0;
    } else {
        detailEl.scrollTop = prevDetailTop;
        detailEl.scrollLeft = prevDetailLeft;
        const newLedgerBox = document.getElementById('optLedgerScrollContainer');
        if (newLedgerBox) {
            newLedgerBox.scrollTop = prevLedgerTop;
            newLedgerBox.scrollLeft = prevLedgerLeft;
        }
    }

    // Fetch & merge per-minute Buy/Sell log rows asynchronously if not freshly cached
    if (!cachedLedgerLogs) {
        fetchOptionLedgerLogsForItem(selectedItem, allChartPts, ledgerRenderKey, isBuyer);
    }

    // Sync pan bar state & mount interactive hover/drag/wheel overlay
    (() => {
        const tot = allChartPts.length;
        const reqW = window._optPanState.windowBars;
        const wSz = reqW === 0 ? tot : Math.min(tot, Math.max(2, reqW || 60));
        const maxOff = Math.max(0, tot - wSz);
        const off = Math.max(0, Math.min(maxOff, window._optPanState.panOffset || 0));
        const eIdx = tot - off;
        const sIdx = Math.max(0, eIdx - wSz);
        const vis = allChartPts.slice(sIdx, eIdx);
        _updateOptToolbarControls(tot, vis.length, maxOff, off, vis[0], vis[vis.length - 1]);
        mountOptionChartInteractions();
    })();
}

// =========================================================================================
// MERGED BUY/SELL LOGS FOR MINUTE-BY-MINUTE OPTION CONTRACT LEDGER
// =========================================================================================

function _getCachedOptionLedgerLogs(renderKey, isOpenContract) {
    const cache = window._optLedgerLogsCache || {};
    const hit = cache[renderKey];
    if (!hit) return null;
    const ttlMs = isOpenContract ? 8000 : 60000;
    if ((Date.now() - hit.fetchedAt) > ttlMs) return null;
    return hit;
}

function _abbreviateLedgerSource(src) {
    const s = String(src || '').trim().toLowerCase();
    if (!s) return '--';
    if (s === 'live_poll') return 'live';
    if (s === 'order_fill') return 'fill';
    if (s === 'pre_entry_bar') return 'pre';
    if (s === 'carry_forward') return 'carry';
    if (s === 'position_log') return 'pos';
    if (s.includes('chain')) return 'chain';
    if (s.includes('bar')) return 'bar';
    return s.length > 7 ? s.slice(0, 7) : s;
}

function _fmtCompactLedgerMinute(iso, showDate) {
    if (!iso) return '--';
    const d = new Date(iso);
    if (Number.isNaN(d.getTime())) return String(iso);
    const opts = showDate
        ? { month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit', hour12: false }
        : { hour: '2-digit', minute: '2-digit', hour12: false };
    try {
        if (displayTzIana) {
            return new Intl.DateTimeFormat('en-US', { ...opts, timeZone: displayTzIana }).format(d).replace(',', '');
        }
    } catch (_) {}
    return d.toLocaleString('en-US', opts).replace(',', '');
}

function _fmtCompactLedgerClockSec(epochMs) {
    if (!Number.isFinite(epochMs) || epochMs <= 0) return '';
    const d = new Date(epochMs);
    if (Number.isNaN(d.getTime())) return '';
    const opts = { hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false };
    try {
        if (displayTzIana) {
            return new Intl.DateTimeFormat('en-US', { ...opts, timeZone: displayTzIana }).format(d);
        }
    } catch (_) {}
    return d.toLocaleTimeString('en-US', opts);
}

function _isActionableLedgerBuy(entry, targetCon) {
    if (!entry) return false;
    const eCon = String(entry.contract || '').trim().toUpperCase();
    if (targetCon && eCon && eCon === targetCon) return true;
    const dec = String(entry.decision || '').toUpperCase();
    const ev = String(entry.event || '').toUpperCase();
    const blob = `${dec} ${ev}`;
    return (
        blob.includes('QUALIFIED') ||
        blob.includes('SUBMITTED') ||
        blob.includes('DRY_RUN') ||
        blob.includes('CANCEL') ||
        blob.includes('FAILED') ||
        blob.includes('FILLED')
    );
}

function _groupLedgerLogsByMinute(entries, selectedItem, allChartPts) {
    const byBarMin = new Map();
    if (!Array.isArray(entries) || !entries.length || !selectedItem) return byBarMin;

    const targetSym = String(selectedItem.underlying || '').trim().toUpperCase();
    const targetCon = String(selectedItem.contract || '').trim().toUpperCase();
    const buyMs = selectedItem.purchased_at_utc ? Date.parse(selectedItem.purchased_at_utc) : NaN;
    const buyMinKey = Number.isFinite(buyMs) ? Math.floor(buyMs / 60000) : null;

    const sellMap = new Map();
    const buyMap = new Map();

    for (const e of entries) {
        if (!e || typeof e !== 'object') continue;
        let epMs = typeof e.timestamp_epoch_ms === 'number' && Number.isFinite(e.timestamp_epoch_ms) && e.timestamp_epoch_ms > 0
            ? e.timestamp_epoch_ms
            : Date.parse(e.minute || e.timestamp || '');
        if (!Number.isFinite(epMs) || epMs <= 0) continue;
        const minKey = Math.floor(epMs / 60000);

        const stream = String(e.stream || '').trim().toUpperCase();
        const eSym = String(e.symbol || '').trim().toUpperCase();
        const eCon = String(e.contract || '').trim().toUpperCase();
        const hasRealCon = Boolean(eCon && eCon !== 'N/A' && eCon !== 'NONE');

        if (stream === 'SELL') {
            if (hasRealCon && targetCon && eCon !== targetCon) continue;
            if (!hasRealCon && targetSym && eSym !== targetSym) continue;
            if (!sellMap.has(minKey)) sellMap.set(minKey, []);
            sellMap.get(minKey).push(e);
        } else if (stream === 'BUY') {
            const symMatch = Boolean(targetSym && eSym === targetSym);
            const conMatch = Boolean(targetCon && hasRealCon && eCon === targetCon);
            if (!symMatch && !conMatch) continue;
            if (!buyMap.has(minKey)) buyMap.set(minKey, []);
            buyMap.get(minKey).push(e);
        }
    }

    const dedupe = (list) => {
        const seen = new Set();
        const out = [];
        for (const item of list) {
            const k = `${item.stream || ''}|${item.decision || item.event || ''}|${item.reason || item.raw_message || ''}`;
            if (seen.has(k)) continue;
            seen.add(k);
            out.push(item);
        }
        return out;
    };

    const barMinKeys = [];
    for (const pt of (allChartPts || [])) {
        const barMs = Date.parse(pt.minute_utc || pt.timestamp || '');
        if (!Number.isFinite(barMs)) continue;
        const minKey = Math.floor(barMs / 60000);
        barMinKeys.push(minKey);
        const sells = sellMap.get(minKey) || [];
        const buys = buyMap.get(minKey) || [];
        const isPre = !!pt.pre_entry;
        const isBuyMinute = buyMinKey !== null && minKey === buyMinKey;

        let chosen = [];
        if (isPre) {
            chosen = [...sells, ...buys];
        } else if (isBuyMinute) {
            chosen = [...sells, ...buys];
        } else {
            const actBuys = buys.filter(b => _isActionableLedgerBuy(b, targetCon));
            if (sells.length > 0) {
                chosen = [...sells, ...actBuys];
            } else if (actBuys.length > 0) {
                chosen = actBuys;
            } else if (buys.length > 0) {
                // Keep non-duplicate-held BUY entry if no SELL log existed for this minute
                const nonDup = buys.filter(b => !String(b.reason || '').toLowerCase().includes('duplicate_underlying'));
                chosen = nonDup.length ? nonDup.slice(0, 1) : [];
            }
        }

        const merged = dedupe(chosen).sort((a, b) => (Number(b.timestamp_epoch_ms) || 0) - (Number(a.timestamp_epoch_ms) || 0));
        if (merged.length > 0) {
            byBarMin.set(minKey, merged);
        }
    }

    // Boundary snap: if a triggering BUY occurred 1m before the earliest bar (e.g. submitted :58, filled :01)
    // or a triggering SELL occurred 1m after the latest bar, attach it so entry/exit triggers are never dropped.
    if (barMinKeys.length > 0) {
        const barKeySet = new Set(barMinKeys);
        const firstBarKey = Math.min(...barMinKeys);
        const lastBarKey = Math.max(...barMinKeys);

        const prevBuyKey = firstBarKey - 1;
        if (!barKeySet.has(prevBuyKey) && buyMap.has(prevBuyKey)) {
            const edgeBuys = buyMap.get(prevBuyKey).filter(b => _isActionableLedgerBuy(b, targetCon));
            if (edgeBuys.length > 0) {
                const existing = byBarMin.get(firstBarKey) || [];
                const merged = dedupe([...existing, ...edgeBuys])
                    .sort((a, b) => (Number(b.timestamp_epoch_ms) || 0) - (Number(a.timestamp_epoch_ms) || 0));
                byBarMin.set(firstBarKey, merged);
            }
        }

        const nextSellKey = lastBarKey + 1;
        if (!barKeySet.has(nextSellKey) && sellMap.has(nextSellKey)) {
            const edgeSells = sellMap.get(nextSellKey);
            if (edgeSells.length > 0) {
                const existing = byBarMin.get(lastBarKey) || [];
                const merged = dedupe([...existing, ...edgeSells])
                    .sort((a, b) => (Number(b.timestamp_epoch_ms) || 0) - (Number(a.timestamp_epoch_ms) || 0));
                byBarMin.set(lastBarKey, merged);
            }
        }
    }

    return byBarMin;
}

function _fmtLedgerLogStatusLabel(entries, allChartPts, selectedItem) {
    if (!Array.isArray(entries)) return 'Newest First';
    const byMin = _groupLedgerLogsByMinute(entries, selectedItem, allChartPts);
    let totalMatched = 0;
    for (const arr of byMin.values()) totalMatched += arr.length;
    return `${totalMatched} log ${totalMatched === 1 ? 'event' : 'events'} merged · Newest First`;
}

function _renderLedgerLogCellsHtml(entry, logsLoading) {
    if (!entry) {
        if (logsLoading) {
            return `<td colspan="4" class="px-2 py-1.5 border-l border-slate-800/80 text-slate-600 text-[10px]">...</td>`;
        }
        return `
            <td class="px-1.5 py-1.5 border-l border-slate-800/80 text-slate-600 whitespace-nowrap">--</td>
            <td class="px-1.5 py-1.5 text-slate-600 whitespace-nowrap">--</td>
            <td class="px-1.5 py-1.5 text-slate-600 whitespace-nowrap">--</td>
            <td class="px-2 py-1.5 text-slate-600">--</td>
        `;
    }

    const isBuy = String(entry.stream || '').toUpperCase() === 'BUY';
    const sideBadge = isBuy
        ? `<span class="inline-block px-1 py-0.5 rounded bg-cyan-500/15 text-cyan-300 border border-cyan-500/30 text-[9px] font-bold leading-none">BUY</span>`
        : `<span class="inline-block px-1 py-0.5 rounded bg-amber-500/15 text-amber-300 border border-amber-500/30 text-[9px] font-bold leading-none">SELL</span>`;

    const rawProv = String(entry.provider || '').trim();
    const provText = (rawProv && rawProv.toLowerCase() !== 'none' && rawProv.toLowerCase() !== 'n/a') ? rawProv : '--';

    const dec = String(entry.decision || entry.event || 'INFO');
    const decUpper = dec.toUpperCase();
    let decCls = 'bg-slate-800 text-slate-300 border-slate-700';
    if (decUpper.includes('QUALIFIED_SUBMITTED') || decUpper.includes('QUALIFIED_DRY_RUN') || decUpper.includes('ORDER_SUBMITTED') || decUpper.includes('SUBMITTED') || decUpper.includes('DRY_RUN')) {
        decCls = 'bg-emerald-500/15 text-emerald-300 border-emerald-500/40';
    } else if (decUpper.includes('REJECTED') || decUpper.includes('FAILED')) {
        decCls = 'bg-rose-500/15 text-rose-300 border-rose-500/40';
    } else if (decUpper.includes('HOLD') || decUpper.includes('WATCH') || decUpper.includes('SKIPPED') || decUpper.includes('CANCEL')) {
        decCls = 'bg-amber-500/15 text-amber-300 border-amber-500/40';
    }

    const reasonText = String(entry.reason || entry.raw_message || entry.event || '--');
    return `
        <td class="px-1.5 py-1.5 border-l border-slate-800/80 whitespace-nowrap align-top">${sideBadge}</td>
        <td class="px-1.5 py-1.5 text-indigo-300 text-[10px] whitespace-nowrap align-top">${escSvg(provText)}</td>
        <td class="px-1.5 py-1.5 whitespace-nowrap align-top">
            <span class="inline-block px-1 py-0.5 rounded border text-[9px] font-semibold leading-none ${decCls}">${escSvg(dec)}</span>
        </td>
        <td class="px-2 py-1.5 text-slate-300 text-[10px] break-words min-w-[240px] max-w-[460px] align-top" title="${escSvg(reasonText)}">${escSvg(reasonText)}</td>
    `;
}

function _buildOptionLedgerRowsHtml(allChartPts, selectedItem, logEntries, logsLoading) {
    if (!Array.isArray(allChartPts) || !allChartPts.length) return '';

    const byMin = Array.isArray(logEntries)
        ? _groupLedgerLogsByMinute(logEntries, selectedItem, allChartPts)
        : new Map();

    // Show MM/DD only when bars span multiple calendar dates in display timezone
    const dateSet = new Set();
    for (const pt of allChartPts) {
        const dk = _localDateKey(pt.timestamp || pt.minute_utc);
        if (dk) dateSet.add(dk);
        if (dateSet.size > 1) break;
    }
    const showDate = dateSet.size > 1;

    const rowsHtml = [];
    for (const pt of [...allChartPts].reverse()) {
        const stkP = safeNum(pt.stock_price);
        const optP = safeNum(pt.price);
        const isPre = !!pt.pre_entry;
        const dPnl = isPre ? null : safeNum(pt.pnl_dollars);
        const pPnl = isPre ? null : safeNum(pt.pnl_pct);
        const pDiff = isPre ? null : safeNum(pt.price_change_dollars);
        const pCls = (dPnl ?? 0) >= 0 ? 'text-emerald-400' : 'text-rose-400';

        const barIso = pt.timestamp || pt.minute_utc;
        const barMs = Date.parse(pt.minute_utc || pt.timestamp || '');
        const minKey = Number.isFinite(barMs) ? Math.floor(barMs / 60000) : null;
        const matchedLogs = (minKey !== null && byMin.has(minKey)) ? byMin.get(minKey) : [];
        const primaryLog = matchedLogs.length > 0 ? matchedLogs[0] : null;

        let rowBg = isPre ? 'bg-slate-900/35 hover:bg-slate-900/60' : 'hover:bg-slate-900/60';
        if (primaryLog) {
            const decU = String(primaryLog.decision || primaryLog.event || '').toUpperCase();
            if (decU.includes('SUBMITTED') || decU.includes('DRY_RUN')) {
                rowBg = String(primaryLog.stream || '').toUpperCase() === 'BUY'
                    ? 'bg-emerald-950/25 hover:bg-emerald-950/35'
                    : 'bg-amber-950/25 hover:bg-amber-950/35';
            }
        }

        const fullTsLabel = fmtShortLocalTs(barIso);
        const compactTs = _fmtCompactLedgerMinute(barIso, showDate);
        const srcFull = String(pt.source || '');
        const srcShort = _abbreviateLedgerSource(srcFull);

        rowsHtml.push(`
            <tr class="${rowBg}">
                <td class="px-1.5 py-1.5 text-slate-300 whitespace-nowrap align-top" title="${escSvg(fullTsLabel)}">
                    ${escSvg(compactTs)}${isPre ? `<span class="ml-1 px-1 py-0 rounded bg-emerald-950/70 text-emerald-300 border border-emerald-700/50 text-[8.5px] font-bold">PRE</span>` : ''}
                </td>
                <td class="px-1.5 py-1.5 text-right text-cyan-300 font-semibold whitespace-nowrap align-top">${optP !== null ? `$${optP.toFixed(2)}` : '--'}</td>
                <td class="px-1.5 py-1.5 text-right text-purple-300 font-semibold whitespace-nowrap align-top">${stkP !== null ? `$${stkP.toFixed(2)}` : '--'}</td>
                <td class="px-1.5 py-1.5 text-right whitespace-nowrap align-top ${pDiff === null ? 'text-slate-500' : (pDiff >= 0 ? 'text-emerald-300' : 'text-rose-300')}">${pDiff === null ? '--' : `${pDiff >= 0 ? '+' : '-'}$${Math.abs(pDiff).toFixed(2)}`}</td>
                <td class="px-1.5 py-1.5 text-right text-slate-200 whitespace-nowrap align-top">${(!isPre && pt.market_value != null) ? `$${Number(pt.market_value).toFixed(2)}` : '--'}</td>
                <td class="px-1.5 py-1.5 text-right font-bold whitespace-nowrap align-top ${dPnl === null ? 'text-slate-500' : pCls}">${dPnl === null ? '--' : fmtSignedDollars(dPnl)}</td>
                <td class="px-1.5 py-1.5 text-right font-bold whitespace-nowrap align-top ${pPnl === null ? 'text-slate-500' : pCls}">${pPnl === null ? '--' : `${pPnl >= 0 ? '+' : ''}${pPnl.toFixed(2)}%`}</td>
                <td class="px-1.5 py-1.5 text-center text-slate-500 text-[9.5px] whitespace-nowrap align-top" title="${escSvg(srcFull)}">${escSvg(srcShort)}</td>
                ${_renderLedgerLogCellsHtml(primaryLog, logsLoading)}
            </tr>
        `);

        // Render additional log events that occurred in the exact same minute cleanly aligned beneath
        for (let i = 1; i < matchedLogs.length; i++) {
            const subLog = matchedLogs[i];
            const subClock = _fmtCompactLedgerClockSec(Number(subLog.timestamp_epoch_ms));
            const subDecU = String(subLog.decision || subLog.event || '').toUpperCase();
            let subBg = 'bg-slate-950/35 hover:bg-slate-900/55';
            if (subDecU.includes('SUBMITTED') || subDecU.includes('DRY_RUN')) {
                subBg = String(subLog.stream || '').toUpperCase() === 'BUY'
                    ? 'bg-emerald-950/20 hover:bg-emerald-950/30'
                    : 'bg-amber-950/20 hover:bg-amber-950/30';
            }
            rowsHtml.push(`
                <tr class="${subBg}">
                    <td colspan="8" class="px-1.5 py-1 text-right text-[9.5px] text-slate-500 whitespace-nowrap align-top">
                        &lfloor; ${escSvg(subClock || compactTs)}
                    </td>
                    ${_renderLedgerLogCellsHtml(subLog, false)}
                </tr>
            `);
        }
    }
    return rowsHtml.join('');
}

async function fetchOptionLedgerLogsForItem(selectedItem, allChartPts, renderKey, isOpenContract) {
    if (!selectedItem || !Array.isArray(allChartPts) || !allChartPts.length) return;
    const sym = String(selectedItem.underlying || selectedItem.contract || '').trim().toUpperCase();
    if (!sym) return;

    const times = allChartPts
        .map(p => Date.parse(p.minute_utc || p.timestamp || ''))
        .filter(t => Number.isFinite(t) && t > 0);
    if (!times.length) return;
    const minMs = Math.min(...times) - 90000;
    const maxMs = Math.max(...times) + 90000;

    if (_optLedgerLogsAbortCtrl) {
        try { _optLedgerLogsAbortCtrl.abort(); } catch (_) {}
    }
    _optLedgerLogsAbortCtrl = typeof AbortController !== 'undefined' ? new AbortController() : null;
    const reqSeq = ++_optLedgerLogsReqSeq;

    try {
        const params = new URLSearchParams();
        params.set('exact_symbol', sym);
        params.set('start_ms', String(minMs));
        params.set('stop_ms', String(maxMs));
        params.set('limit', '2000');
        params.set('limit_per_file', '50000');
        params.set('_ts', String(Date.now()));

        const fetchOpts = { cache: 'no-store' };
        if (_optLedgerLogsAbortCtrl) fetchOpts.signal = _optLedgerLogsAbortCtrl.signal;
        const res = await fetch(`/api/option-logs?${params.toString()}`, fetchOpts);
        const data = await res.json();
        if (reqSeq !== _optLedgerLogsReqSeq) return;
        if (!res.ok || !data || data.status !== 'ok') {
            const stEl = document.getElementById('optLedgerLogStatus');
            if (stEl && window._optLedgerActiveRenderKey === renderKey) {
                stEl.textContent = 'Logs unavailable · Newest First';
            }
            return;
        }

        const entries = Array.isArray(data.entries) ? data.entries : [];
        window._optLedgerLogsCache = window._optLedgerLogsCache || {};
        window._optLedgerLogsCache[renderKey] = { entries, fetchedAt: Date.now() };

        // Update only the ledger tbody & status label if this contract/key is still active
        if (window._optLedgerActiveRenderKey !== renderKey) return;
        const tbody = document.getElementById('optLedgerTbody');
        const scrollBox = document.getElementById('optLedgerScrollContainer');
        const stEl = document.getElementById('optLedgerLogStatus');
        if (tbody) {
            const prevTop = scrollBox ? scrollBox.scrollTop : 0;
            const prevLeft = scrollBox ? scrollBox.scrollLeft : 0;
            tbody.innerHTML = _buildOptionLedgerRowsHtml(allChartPts, selectedItem, entries, false)
                || `<tr><td colspan="12" class="px-3 py-4 text-center text-slate-500">No minute bars yet.</td></tr>`;
            if (scrollBox) {
                scrollBox.scrollTop = prevTop;
                scrollBox.scrollLeft = prevLeft;
            }
        }
        if (stEl) {
            stEl.textContent = _fmtLedgerLogStatusLabel(entries, allChartPts, selectedItem);
        }
    } catch (err) {
        if (err && err.name === 'AbortError') return;
        const stEl = document.getElementById('optLedgerLogStatus');
        if (stEl && window._optLedgerActiveRenderKey === renderKey) {
            stEl.textContent = 'Newest First';
        }
    }
}


