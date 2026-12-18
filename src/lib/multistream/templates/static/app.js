// JBOA-RSI Operational Dashboard — Core Application Engine, Polling & Tables
// Loaded 1st after window.__DASHBOARD_CONFIG__ bootstrap in dashboard.html.

const _DASH_CFG = window.__DASHBOARD_CONFIG__ || {};
const DASHBOARD_AUTH_ENABLED = Boolean(_DASH_CFG.authEnabled);
const DASHBOARD_INACTIVITY_MINUTES = Math.max(0, Number(_DASH_CFG.inactivityMinutes) || 0);
const STRIKE_ANALYZER_ENABLED = Boolean(_DASH_CFG.strikeAnalyzerEnabled);
const FINDBEST_ENABLED = Boolean(_DASH_CFG.findbestEnabled);
const ANALYZE_DAY_ENABLED = Boolean(_DASH_CFG.analyzeDayEnabled);
const HIDE_LEGACY_MAIN_PNL = _DASH_CFG.hideLegacyMainPnl !== false;
const RSI_30D_ENABLED = Boolean(_DASH_CFG.rsi30dEnabled);
const RSI_30D_MIN = Number(_DASH_CFG.rsi30dMin) || 30.0;
const OPTION_BUY_RSI_LOW = Number(_DASH_CFG.optionBuyRsiLow) || 35.0;
const NASDAQ_MUST_BE_POSITIVE = Boolean(_DASH_CFG.nasdaqMustBePositive);
const NASDAQ_MUST_BE_ABOVE_OPEN = Boolean(_DASH_CFG.nasdaqMustBeAboveOpen);
const NASDAQ_SYMBOL = _DASH_CFG.nasdaqSymbol || 'QQQ';
const SQQQ_BUYER_ENABLED = Boolean(_DASH_CFG.sqqqBuyerEnabled);
const SQQQ_BUYER_TRACKING_SYMBOL = String(_DASH_CFG.sqqqBuyerTrackingSymbol || 'QQQ').trim().toUpperCase() || 'QQQ';
const SQQQ_BUYER_PURCHASE_SYMBOL = String(_DASH_CFG.sqqqBuyerPurchaseSymbol || 'SQQQ').trim().toUpperCase() || 'SQQQ';
const _ACTIVITY_STORAGE_KEY = 'msi_dashboard_last_activity';
let _lastUserActivityMs = Date.now();
let _lastServerHeartbeatMs = Date.now();
let _idleRedirecting = false;
let _idleWatchTimer = null;
let _fetchDataTimer = null;
let _fetchSummariesTimer = null;
let _tracker5sTimer = null;
let _fetchAllInFlight = false;
let _fetchSummariesInFlight = false;
let _kinematicsInFlight = false;
let _queuedKinematicsRefresh = false;
let _engineStatusPollFailures = 0;
let _gracefulRestartInFlight = false;
window._latestParmsWatcherStatus = null;

if (DASHBOARD_AUTH_ENABLED) {
    const logoutBtn = document.getElementById('btnLogout');
    if (logoutBtn) logoutBtn.classList.remove('hidden');
}
if (STRIKE_ANALYZER_ENABLED) {
    const strikeBtn = document.getElementById('btnDetailStrikeAnalyzer');
    if (strikeBtn) strikeBtn.classList.remove('hidden');
    const strikeRow = document.getElementById('telemetryStrikeAnalyzerRow');
    if (strikeRow) strikeRow.classList.remove('hidden');
    const hubStrikeRow = document.getElementById('hubTelemetryStrikeAnalyzerRow');
    if (hubStrikeRow) hubStrikeRow.classList.remove('hidden');
}
if (ANALYZE_DAY_ENABLED) {
    const taWrap = document.getElementById('hubTradeAnalyzerWrap');
    const trWrap = document.getElementById('hubTrackerWrap');
    const ctWrap = document.getElementById('hubContractsWrap');
    if (taWrap) taWrap.classList.remove('hidden');
    if (trWrap) { trWrap.classList.remove('lg:col-span-6'); trWrap.classList.add('lg:col-span-4'); }
    if (ctWrap) { ctWrap.classList.remove('lg:col-span-6'); ctWrap.classList.add('lg:col-span-4'); }
    const wsAnalyzeDayBtn = document.getElementById('wsContractBtnAnalyzeDay');
    if (wsAnalyzeDayBtn) wsAnalyzeDayBtn.classList.remove('hidden');
}
const legacyHubCard = document.getElementById('hubLegacyCard');
if (legacyHubCard) {
    legacyHubCard.classList.toggle('hidden', HIDE_LEGACY_MAIN_PNL);
}
// 30-Day RSI is always collected & displayed; RSI_30D_ENABLED only activates the OptionBuyer buy gate (startup config)
(function initRsi30HeaderUi() {
    const r30Badge = document.getElementById('rsi30HeaderBadge');
    const staticTagCls = 'inline-flex items-center px-2 py-0.5 rounded bg-slate-900/90 text-slate-300 border border-dashed border-slate-500/75 text-[10px] mono font-semibold uppercase tracking-wide cursor-default select-none whitespace-nowrap shrink-0';
    if (r30Badge) {
        r30Badge.classList.remove('hidden');
        if (RSI_30D_ENABLED) {
            r30Badge.textContent = `30D RSI GATE > ${RSI_30D_MIN.toFixed(1)}`;
            r30Badge.className = staticTagCls;
            r30Badge.title = `Startup config: 30-day daily RSI buy gate ENABLED (requires 30D RSI > ${RSI_30D_MIN.toFixed(1)})`;
        } else {
            r30Badge.textContent = '30D RSI MONITOR';
            r30Badge.className = staticTagCls;
            r30Badge.title = `Startup config: 30-day daily RSI always collected & displayed (buy gate OFF; threshold when enabled > ${RSI_30D_MIN.toFixed(1)})`;
        }
    }
    const r30DetailRow = document.getElementById('detailRsi30Row');
    if (r30DetailRow) r30DetailRow.classList.remove('hidden');
    const r30DetailLabel = document.getElementById('detailRsi30Label');
    if (r30DetailLabel) {
        r30DetailLabel.textContent = RSI_30D_ENABLED
            ? `30-Day RSI (Gate > ${RSI_30D_MIN.toFixed(1)}):`
            : '30-Day RSI (Monitor):';
    }
    document.querySelectorAll('.rsi30-col').forEach(el => el.classList.remove('hidden'));
})();

function _rsi30ColorClass(val) {
    const n = safeNum(val);
    if (n === null) return 'text-slate-500';
    return n > RSI_30D_MIN ? 'text-emerald-300' : 'text-rose-400';
}

function _hubId(id) {
    return id ? `hub${id.charAt(0).toUpperCase()}${id.slice(1)}` : id;
}

function _wsContractId(id) {
    return id ? `wsContract${id.charAt(0).toUpperCase()}${id.slice(1)}` : id;
}

function _getPairedEls(legacyId) {
    return [
        document.getElementById(legacyId),
        document.getElementById(_hubId(legacyId)),
        document.getElementById(_wsContractId(legacyId)),
    ].filter(Boolean);
}

function _syncLegacyQueueSummary() {
    const pending = window._latestPendingQueueSize ?? 0;
    const late = window._latestLateRecordsCount ?? 0;
    const qEl = document.getElementById('hubLegacyQueueSummary');
    if (qEl) qEl.textContent = `Queue: ${pending} · Late: ${late}`;
    const wsQlEl = document.getElementById('wsTrackerQueueLate');
    if (wsQlEl) wsQlEl.textContent = `${pending} / ${late}`;
}

let _latestNasdaqGateState = {
    gateOn: Boolean(typeof NASDAQ_MUST_BE_POSITIVE !== 'undefined' ? NASDAQ_MUST_BE_POSITIVE : false),
    isBlocked: false,
    isPos: false,
    openGateOn: Boolean(typeof NASDAQ_MUST_BE_ABOVE_OPEN !== 'undefined' ? NASDAQ_MUST_BE_ABOVE_OPEN : false),
    openIsBlocked: false,
    openIsPos: false,
    sym: (typeof NASDAQ_SYMBOL !== 'undefined' && NASDAQ_SYMBOL) ? NASDAQ_SYMBOL : 'QQQ',
    diff: null,
    diffPct: null,
    openDiff: null,
    openDiffPct: null,
};

function renderNasdaqAndRsi30Telemetry(nq, rsi30Info) {
    const hdrBadge = document.getElementById('nasdaqHeaderBadge');
    const openHdrBadge = document.getElementById('nasdaqOpenHeaderBadge');
    const symEls = _getPairedEls('telemetryNasdaqSym');
    const gateEls = _getPairedEls('telemetryNasdaqGateBadge');
    const diffEls = _getPairedEls('telemetryNasdaqDiff');
    const pxEls = _getPairedEls('telemetryNasdaqPrices');
    const metaEls = _getPairedEls('telemetryNasdaqMeta');

    const openSymEls = _getPairedEls('telemetryNasdaqOpenSym');
    const openGateEls = _getPairedEls('telemetryNasdaqOpenGateBadge');
    const openDiffEls = _getPairedEls('telemetryNasdaqOpenDiff');
    const openPxEls = _getPairedEls('telemetryNasdaqOpenPrices');
    const openMetaEls = _getPairedEls('telemetryNasdaqOpenMeta');

    if (nq && typeof nq === 'object') {
        const sym = nq.symbol || NASDAQ_SYMBOL || 'QQQ';
        const gateOn = Boolean(nq.gate_enabled ?? NASDAQ_MUST_BE_POSITIVE);
        const openGateOn = Boolean(nq.open_gate_enabled ?? NASDAQ_MUST_BE_ABOVE_OPEN);
        const refPx = safeNum(nq.prev_close ?? nq.reference_price ?? nq.open_price);
        const refLabel = (nq.prev_close != null || nq.reference_type === 'prev_close') ? 'Prev Close' : 'Open';
        const refDateTag = nq.prev_close_date ? ` (${nq.prev_close_date})` : '';
        const refSrc = nq.prev_close_source || nq.open_source || '--';
        const cPx = safeNum(nq.current_price);
        const diff = safeNum(nq.diff);
        const diffPct = safeNum(nq.diff_pct);
        const isPos = diff !== null && diff > 0;
        const isNeg = diff !== null && diff < 0;
        const isDown = diff !== null && diff <= 0;
        const dirArrow = diff !== null ? (isPos ? '▲' : (isNeg ? '▼' : '•')) : '';

        const openPx = safeNum(nq.open_price);
        let openDiff = safeNum(nq.open_diff);
        let openDiffPct = safeNum(nq.open_diff_pct);
        if (openDiff === null && openPx !== null && cPx !== null) {
            openDiff = cPx - openPx;
            if (openPx > 0) openDiffPct = (openDiff / openPx) * 100.0;
        }
        const openIsPos = openDiff !== null && openDiff > 0;
        const openIsNeg = openDiff !== null && openDiff < 0;
        const openIsDown = openDiff !== null && openDiff <= 0;
        const openArrow = openDiff !== null ? (openIsPos ? '▲' : (openIsNeg ? '▼' : '•')) : '';
        const openLiveMissing = Boolean(openGateOn && nq.status === 'live' && openDiff === null);

        _latestNasdaqGateState = {
            gateOn,
            isBlocked: Boolean(gateOn && (isDown || (nq.status === 'live' && diff === null))),
            isPos,
            openGateOn,
            openIsBlocked: Boolean(openGateOn && (openIsDown || openLiveMissing)),
            openIsPos,
            sym,
            diff,
            diffPct,
            openDiff,
            openDiffPct,
        };

        symEls.forEach(el => { el.textContent = sym; });
        openSymEls.forEach(el => { el.textContent = sym; });
        const staticBadgeCls = 'inline-flex items-center px-2 py-0.5 rounded bg-slate-900/90 text-slate-300 border border-dashed border-slate-500/75 text-[10px] mono font-semibold uppercase tracking-wide cursor-default select-none whitespace-nowrap';
        gateEls.forEach(gateEl => {
            if (gateOn) {
                gateEl.textContent = isPos ? 'GATE PASS' : (isDown ? 'GATE BLOCK' : 'GATE WAIT');
                gateEl.className = `inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full text-[10px] mono font-semibold uppercase tracking-wide border whitespace-nowrap ${
                    isPos
                        ? 'bg-emerald-500/15 text-emerald-300 border-emerald-500/40'
                        : (isDown ? 'bg-rose-500/15 text-rose-300 border-rose-500/45' : 'bg-slate-800/85 text-slate-200 border-slate-600/75')
                }`;
            } else {
                gateEl.textContent = 'MONITOR';
                gateEl.className = staticBadgeCls;
            }
        });
        openGateEls.forEach(gateEl => {
            if (openGateOn) {
                gateEl.textContent = openIsPos ? 'GATE PASS' : ((openIsDown || openLiveMissing) ? 'GATE BLOCK' : 'GATE WAIT');
                gateEl.className = `inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full text-[10px] mono font-semibold uppercase tracking-wide border whitespace-nowrap ${
                    openIsPos
                        ? 'bg-emerald-500/15 text-emerald-300 border-emerald-500/40'
                        : ((openIsDown || openLiveMissing) ? 'bg-rose-500/15 text-rose-300 border-rose-500/45' : 'bg-slate-800/85 text-slate-200 border-slate-600/75')
                }`;
            } else {
                gateEl.textContent = 'MONITOR';
                gateEl.className = staticBadgeCls;
            }
        });

        const diffTxt = diff !== null
            ? `${diff >= 0 ? '+' : ''}${diff.toFixed(2)}${diffPct !== null ? ` (${diffPct >= 0 ? '+' : ''}${diffPct.toFixed(2)}%)` : ''}`
            : (nq.status || 'awaiting RTH');
        diffEls.forEach(diffEl => {
            diffEl.textContent = diffTxt;
            diffEl.className = `mono text-[11px] font-semibold text-right ${
                isPos ? 'text-emerald-400' : (isDown ? 'text-rose-400' : 'text-slate-400')
            }`;
        });
        const openDiffTxt = openDiff !== null
            ? `${openDiff >= 0 ? '+' : ''}${openDiff.toFixed(2)}${openDiffPct !== null ? ` (${openDiffPct >= 0 ? '+' : ''}${openDiffPct.toFixed(2)}%)` : ''}`
            : (nq.status || 'awaiting RTH');
        openDiffEls.forEach(diffEl => {
            diffEl.textContent = openDiffTxt;
            diffEl.className = `mono text-[11px] font-semibold text-right ${
                openIsPos ? 'text-emerald-400' : (openIsDown ? 'text-rose-400' : 'text-slate-400')
            }`;
        });

        pxEls.forEach(pxEl => {
            pxEl.textContent = `${refLabel} ${refPx !== null ? '$' + refPx.toFixed(2) : '--'} · Now ${cPx !== null ? '$' + cPx.toFixed(2) : '--'}`;
        });
        openPxEls.forEach(pxEl => {
            pxEl.textContent = `09:30 Open ${openPx !== null ? '$' + openPx.toFixed(2) : '--'} · Now ${cPx !== null ? '$' + cPx.toFixed(2) : '--'}`;
        });

        const obsCount = nq.observations_today ?? nq.samples_today ?? 0;
        metaEls.forEach(metaEl => {
            metaEl.textContent = `${nq.trading_date || '--'} · ${obsCount}m`;
            metaEl.title = `Source: prev_close=${refSrc}, cur=${nq.current_source || '--'} | Log: ${nq.log_file || '--'}`;
        });
        openMetaEls.forEach(metaEl => {
            metaEl.textContent = `${nq.trading_date || '--'} · ${nq.open_source || '--'}`;
            metaEl.title = `Source: open=${nq.open_source || '--'}, cur=${nq.current_source || '--'} | Log: ${nq.log_file || '--'}`;
        });

        const tooltipText = `NASDAQ Tracker (${sym}) | ${refLabel}${refDateTag}: ${refPx !== null ? '$' + refPx.toFixed(2) : '--'} | Current: ${cPx !== null ? '$' + cPx.toFixed(2) : '--'} | Change: ${diffTxt} | Prev-Close Gate: ${gateOn ? 'ENABLED (must be > 0)' : 'MONITOR ONLY'}`;
        const badgeColorCls = isPos
            ? 'bg-emerald-500/15 text-emerald-300 border-emerald-500/40'
            : ((isNeg || (isDown && gateOn)) ? 'bg-rose-500/15 text-rose-300 border-rose-500/45' : 'bg-slate-800/85 text-slate-200 border-slate-600/75');
        const dotColorCls = isPos
            ? 'bg-emerald-400'
            : ((isNeg || (isDown && gateOn)) ? 'bg-rose-400' : 'bg-slate-400');

        const openTooltipText = `NASDAQ Intraday Open / Gap-Fade Tracker (${sym}) | 09:30 Open: ${openPx !== null ? '$' + openPx.toFixed(2) : '--'} (${nq.open_source || '--'}) | Current: ${cPx !== null ? '$' + cPx.toFixed(2) : '--'} | vs Open: ${openDiffTxt} | Intraday Open Gate (nasdaq_must_be_above_open): ${openGateOn ? 'ENABLED (must be > 09:30 open)' : 'MONITOR ONLY'}`;
        const openBadgeColorCls = openIsPos
            ? 'bg-emerald-500/15 text-emerald-300 border-emerald-500/40'
            : ((openIsNeg || ((openIsDown || openLiveMissing) && openGateOn)) ? 'bg-rose-500/15 text-rose-300 border-rose-500/45' : 'bg-slate-800/85 text-slate-200 border-slate-600/75');
        const openDotColorCls = openIsPos
            ? 'bg-emerald-400'
            : ((openIsNeg || ((openIsDown || openLiveMissing) && openGateOn)) ? 'bg-rose-400' : 'bg-slate-400');

        if (hdrBadge) {
            const pricePart = cPx !== null ? `$${cPx.toFixed(2)} ` : '';
            const pctPart = diff !== null
                ? `${dirArrow} ${diff >= 0 ? '+' : ''}${diff.toFixed(2)}${diffPct !== null ? ` (${diffPct >= 0 ? '+' : ''}${diffPct.toFixed(2)}%)` : ''}`
                : '--';
            const gateTag = gateOn ? (isPos ? ' · GATE ✓' : ' · GATE ✕') : '';
            const hdrHtml = `<span class="w-1.5 h-1.5 rounded-full ${dotColorCls} shrink-0"></span><span>${escSvg(`${sym} ${pricePart}${pctPart}${gateTag}`)}</span>`;
            if (hdrBadge.innerHTML !== hdrHtml) hdrBadge.innerHTML = hdrHtml;
            hdrBadge.className = `inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full text-[10px] mono font-semibold border whitespace-nowrap shrink-0 ${badgeColorCls}`;
            hdrBadge.title = tooltipText;
        }
        if (openHdrBadge) {
            const openPricePart = openPx !== null ? `$${openPx.toFixed(2)} ` : '';
            const openPctPart = openDiff !== null
                ? `${openArrow} ${openDiff >= 0 ? '+' : ''}${openDiff.toFixed(2)}${openDiffPct !== null ? ` (${openDiffPct >= 0 ? '+' : ''}${openDiffPct.toFixed(2)}%)` : ''}`
                : '--';
            const openGateTag = openGateOn ? (openIsPos ? ' · OPEN ✓' : ' · OPEN ✕') : '';
            const openHdrHtml = `<span class="w-1.5 h-1.5 rounded-full ${openDotColorCls} shrink-0"></span><span>${escSvg(`vs Open ${openPricePart}${openPctPart}${openGateTag}`)}</span>`;
            if (openHdrBadge.innerHTML !== openHdrHtml) openHdrBadge.innerHTML = openHdrHtml;
            openHdrBadge.className = `inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full text-[10px] mono font-semibold border whitespace-nowrap shrink-0 ${openBadgeColorCls}`;
            openHdrBadge.title = openTooltipText;
        }

        // Update compact QQQ price & up/down % chips on all panel and modal headers
        const chipPctPart = diffPct !== null
            ? `${dirArrow} ${diffPct >= 0 ? '+' : ''}${diffPct.toFixed(2)}%`
            : (diff !== null ? `${dirArrow} ${diff >= 0 ? '+' : ''}${diff.toFixed(2)}` : '');
        const chipText = cPx !== null
            ? `${sym} $${cPx.toFixed(2)}${chipPctPart ? ' ' + chipPctPart : ''}`
            : `${sym} --`;
        const chipCls = `nasdaq-panel-chip inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full text-[10px] mono font-semibold border whitespace-nowrap ${badgeColorCls}`;
        const chipHtml = `<span class="w-1.5 h-1.5 rounded-full ${dotColorCls} shrink-0"></span><span>${escSvg(chipText)}</span>`;
        document.querySelectorAll('.nasdaq-panel-chip').forEach(el => {
            if (el.innerHTML !== chipHtml) el.innerHTML = chipHtml;
            if (el.className !== chipCls) el.className = chipCls;
            if (el.title !== tooltipText) el.title = tooltipText;
        });

        // Update companion Intraday Open / Gap-Fade chips on all panel and modal headers
        const openChipPctPart = openDiffPct !== null
            ? `${openArrow} ${openDiffPct >= 0 ? '+' : ''}${openDiffPct.toFixed(2)}%`
            : (openDiff !== null ? `${openArrow} ${openDiff >= 0 ? '+' : ''}${openDiff.toFixed(2)}` : '');
        const openChipGateMark = openGateOn ? (openIsPos ? ' ✓' : ' ✕') : '';
        const openChipText = openPx !== null
            ? `vs Open $${openPx.toFixed(2)}${openChipPctPart ? ' ' + openChipPctPart : ''}${openChipGateMark}`
            : `vs Open --${openChipGateMark}`;
        const openChipCls = `nasdaq-open-panel-chip inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full text-[10px] mono font-semibold border whitespace-nowrap ${openBadgeColorCls}`;
        const openChipHtml = `<span class="w-1.5 h-1.5 rounded-full ${openDotColorCls} shrink-0"></span><span>${escSvg(openChipText)}</span>`;
        document.querySelectorAll('.nasdaq-open-panel-chip').forEach(el => {
            if (el.innerHTML !== openChipHtml) el.innerHTML = openChipHtml;
            if (el.className !== openChipCls) el.className = openChipCls;
            if (el.title !== openTooltipText) el.title = openTooltipText;
        });
    }

    const r30Els = _getPairedEls('telemetryRsi30Status');
    const r30Badge = document.getElementById('rsi30HeaderBadge');
    const enabled = Boolean((rsi30Info && rsi30Info.enabled) ?? RSI_30D_ENABLED);
    const minVal = safeNum(rsi30Info && rsi30Info.min_threshold) ?? RSI_30D_MIN;
    const seededCount = (rsi30Info && rsi30Info.seeded_count != null) ? Number(rsi30Info.seeded_count) : null;
    const seededTag = seededCount !== null ? ` (${seededCount} seeded)` : '';
    const staticTagCls = 'inline-flex items-center px-2 py-0.5 rounded bg-slate-900/90 text-slate-300 border border-dashed border-slate-500/75 text-[10px] mono font-semibold uppercase tracking-wide cursor-default select-none whitespace-nowrap';
    r30Els.forEach(r30El => {
        if (enabled) {
            r30El.textContent = `GATE ON (> ${minVal.toFixed(1)})`;
            r30El.className = staticTagCls;
            r30El.title = `Startup config: 30-day daily RSI buy gate ENABLED (> ${minVal.toFixed(1)})${seededTag}`;
        } else {
            r30El.textContent = 'MONITOR (GATE OFF)';
            r30El.className = staticTagCls;
            r30El.title = `Startup config: 30-day daily RSI monitor only (buy gate OFF)${seededTag}`;
        }
    });
    if (r30Badge) {
        if (enabled) {
            r30Badge.textContent = `30D RSI GATE > ${minVal.toFixed(1)}`;
            r30Badge.className = `${staticTagCls} shrink-0`;
            r30Badge.title = `Startup config: 30-day daily RSI buy gate ENABLED (requires 30D RSI > ${minVal.toFixed(1)})${seededTag}`;
        } else {
            r30Badge.textContent = '30D RSI MONITOR';
            r30Badge.className = `${staticTagCls} shrink-0`;
            r30Badge.title = `Startup config: 30-day daily RSI always collected & displayed (buy gate OFF; threshold when enabled > ${minVal.toFixed(1)})${seededTag}`;
        }
    }

    if (typeof _syncTrackerCandidatesIndicators === 'function' && latestData) {
        _syncTrackerCandidatesIndicators(latestData);
    }
    if (typeof syncCandidateToggleButton === 'function') {
        syncCandidateToggleButton();
    }
}

function _buildLoginRedirectUrl(reason = '') {
    const curPath = window.location.pathname || '/';
    const params = new URLSearchParams();
    if (reason) params.set('reason', reason);
    if (curPath && curPath !== '/' && !curPath.startsWith('/login')) {
        params.set('next', curPath);
    }
    const qs = params.toString();
    return qs ? `/login?${qs}` : '/login';
}

function _stopPollingTimers() {
    if (_fetchDataTimer) {
        clearInterval(_fetchDataTimer);
        _fetchDataTimer = null;
    }
    if (_fetchSummariesTimer) {
        clearInterval(_fetchSummariesTimer);
        _fetchSummariesTimer = null;
    }
    if (_tracker5sTimer) {
        clearInterval(_tracker5sTimer);
        _tracker5sTimer = null;
    }
    if (countdownTimer) {
        clearInterval(countdownTimer);
        countdownTimer = null;
    }
    if (_idleWatchTimer) {
        clearInterval(_idleWatchTimer);
        _idleWatchTimer = null;
    }
    if (_kinematicsRetryTimer) {
        clearTimeout(_kinematicsRetryTimer);
        _kinematicsRetryTimer = null;
    }
}

const _nativeFetch = window.fetch.bind(window);
window.fetch = async function(input, init) {
    const opts = init ? { ...init } : {};
    if (!opts.credentials) opts.credentials = 'same-origin';
    const res = await _nativeFetch(input, opts);
    if (res && res.status === 401 && !_idleRedirecting) {
        let reason = '';
        let authRequired = Boolean(DASHBOARD_AUTH_ENABLED);
        try {
            const body = await res.clone().json();
            if (body && body.auth_required) authRequired = true;
            if (body && body.reason === 'inactivity_timeout') {
                reason = 'idle';
            } else if (body && body.reason === 'password_changed') {
                reason = 'password_changed';
            }
        } catch (_) {
            // ignore JSON parse issues
        }
        if (authRequired) {
            _idleRedirecting = true;
            _stopPollingTimers();
            window.location.replace(_buildLoginRedirectUrl(reason));
        }
    }
    return res;
};

async function signOutDashboard(reason = '') {
    if (_idleRedirecting) return;
    _idleRedirecting = true;
    _stopPollingTimers();
    try {
        await _nativeFetch('/auth/logout', { method: 'POST', credentials: 'same-origin' });
    } catch (_) {
        // redirect to login regardless
    }
    window.location.replace(_buildLoginRedirectUrl(reason));
}

function _syncActivityStorage(tsMs) {
    try {
        localStorage.setItem(_ACTIVITY_STORAGE_KEY, String(tsMs));
    } catch (_) {
        // ignore storage access issues
    }
}

function _readSharedActivityMs() {
    try {
        const raw = Number(localStorage.getItem(_ACTIVITY_STORAGE_KEY) || 0);
        if (isFinite(raw) && raw > _lastUserActivityMs) {
            _lastUserActivityMs = raw;
        }
    } catch (_) {
        // ignore
    }
    return _lastUserActivityMs;
}

function _sendActivityHeartbeat() {
    if (!DASHBOARD_AUTH_ENABLED || _idleRedirecting) return;
    const now = Date.now();
    if (now - _lastServerHeartbeatMs < 20000) return;
    _lastServerHeartbeatMs = now;
    _nativeFetch('/auth/heartbeat', {
        method: 'POST',
        credentials: 'same-origin',
        cache: 'no-store'
    }).then(async (res) => {
        if (res && res.status === 401 && !_idleRedirecting) {
            _idleRedirecting = true;
            _stopPollingTimers();
            let reason = 'idle';
            try {
                const body = await res.clone().json();
                if (body && body.reason === 'password_changed') {
                    reason = 'password_changed';
                }
            } catch (_) {
                // ignore JSON parse issues
            }
            window.location.replace(_buildLoginRedirectUrl(reason));
        }
    }).catch(() => {});
}

function _recordUserActivity(fromPointerMove = false) {
    if (!DASHBOARD_AUTH_ENABLED || DASHBOARD_INACTIVITY_MINUTES <= 0 || _idleRedirecting) return;
    const now = Date.now();
    if (fromPointerMove && now - _lastUserActivityMs < 1000) return;
    const timeoutMs = DASHBOARD_INACTIVITY_MINUTES * 60 * 1000;
    if (now - _readSharedActivityMs() >= timeoutMs) {
        signOutDashboard('idle');
        return;
    }
    _lastUserActivityMs = now;
    _syncActivityStorage(now);
    _sendActivityHeartbeat();
}

function _checkInactivityTimeout() {
    if (!DASHBOARD_AUTH_ENABLED || DASHBOARD_INACTIVITY_MINUTES <= 0 || _idleRedirecting) return;
    const timeoutMs = DASHBOARD_INACTIVITY_MINUTES * 60 * 1000;
    const lastSeen = _readSharedActivityMs();
    if (Date.now() - lastSeen >= timeoutMs) {
        signOutDashboard('idle');
    }
}

if (DASHBOARD_AUTH_ENABLED && DASHBOARD_INACTIVITY_MINUTES > 0) {
    _lastUserActivityMs = Date.now();
    _syncActivityStorage(_lastUserActivityMs);
    ['pointerdown', 'mousedown', 'keydown', 'wheel', 'touchstart', 'scroll'].forEach(evt => {
        window.addEventListener(evt, () => _recordUserActivity(false), { passive: true });
    });
    window.addEventListener('mousemove', () => _recordUserActivity(true), { passive: true });
    window.addEventListener('storage', (ev) => {
        if (ev && ev.key === _ACTIVITY_STORAGE_KEY && ev.newValue) {
            const val = Number(ev.newValue);
            if (isFinite(val) && val > _lastUserActivityMs) {
                _lastUserActivityMs = val;
            }
        }
    });
    document.addEventListener('visibilitychange', () => {
        if (!document.hidden) {
            _checkInactivityTimeout();
        }
    });
    _idleWatchTimer = setInterval(_checkInactivityTimeout, 5000);
}

let currentFilter = 'all';
let currentViewMode = 'consolidated'; // 'consolidated' or 'streams'
let tableSortKey = 'rsi';
let tableSortDir = 'asc'; // 'asc' | 'desc' | null (default shows RSI BUY candidates at top)
let candidateBuyRowsEnabled = (() => {
    try {
        if (!window.localStorage) return true;
        return window.localStorage.getItem('jboa_tracker_candidate_rows') !== '0';
    } catch (_) {
        return true;
    }
})();
let latestBuyDecisionsBySymbol = {};
let _candidateBuyLogsLoaded = false;
let _candidateBuyLogsInFlight = false;
let _candidateBuyLogsReqSeq = 0;
let _candidateBuyDecisionSigBySymbol = {};
let _candidateBuyFlashStateBySymbol = {};
let _candidateBuyFlashCleanupTimer = null;
const _CANDIDATE_BUY_FLASH_MS = 2900;
let _serverTodayStartMs = null;
let _nextKinReqSeq = 0;
let _lastAppliedKinReqSeq = 0;
let _kinematicsConsecutiveFailures = 0;
let _kinematicsLastError = '';
let _kinematicsRetryTimer = null;
let _lastMissingCandLogFetchMs = 0;
let selectedSymbol = null;
let userSelectedSymbol = false;
let chartCaptureEnabledState = null;
let latestData = null;
window._trackerUpdateCadence = (() => {
    try {
        return window.localStorage && window.localStorage.getItem('jboa_tracker_cadence') === '5s'
            ? '5s'
            : '1m';
    } catch (_) {
        return '1m';
    }
})();
let _lastTracker5sKinFetchMs = 0;
let latestOptionBuyerStatus = null;
let latestSqqqBuyerStatus = null;
let _latestSqqqTrackingState = {
    gateOn: SQQQ_BUYER_ENABLED,
    isBlocked: false,
    isNegative: null,
    trackingSym: SQQQ_BUYER_TRACKING_SYMBOL,
    purchaseSym: SQQQ_BUYER_PURCHASE_SYMBOL,
    diff: null,
    diffPct: null,
};

function _syncSqqqTrackingState(payload) {
    if (!payload || typeof payload !== 'object') return false;
    const prevNeg = _latestSqqqTrackingState ? _latestSqqqTrackingState.isNegative : null;
    const prevGate = _latestSqqqTrackingState ? _latestSqqqTrackingState.gateOn : SQQQ_BUYER_ENABLED;
    const sqCfg = (payload.sqqq_buyer && typeof payload.sqqq_buyer === 'object')
        ? payload.sqqq_buyer
        : ((payload.sqqq_buyer_config && typeof payload.sqqq_buyer_config === 'object') ? payload.sqqq_buyer_config : null);
    const sqTrackingMkt = payload.sqqq_tracking_market || payload.nasdaq_market || null;
    const nextGateOn = Boolean(
        (sqCfg && sqCfg.enabled !== undefined)
            ? sqCfg.enabled
            : (_latestSqqqTrackingState ? _latestSqqqTrackingState.gateOn : SQQQ_BUYER_ENABLED)
    );
    const nextTrackSym = String(
        (sqCfg && sqCfg.tracking_symbol)
        || (sqTrackingMkt && sqTrackingMkt.symbol)
        || (_latestSqqqTrackingState && _latestSqqqTrackingState.trackingSym)
        || SQQQ_BUYER_TRACKING_SYMBOL
    ).trim().toUpperCase() || 'QQQ';
    const nextPurchaseSym = String(
        (sqCfg && sqCfg.purchase_symbol)
        || (_latestSqqqTrackingState && _latestSqqqTrackingState.purchaseSym)
        || SQQQ_BUYER_PURCHASE_SYMBOL
    ).trim().toUpperCase() || 'SQQQ';

    if (sqTrackingMkt && typeof sqTrackingMkt === 'object') {
        const sqDiff = safeNum(sqTrackingMkt.diff);
        const sqDiffPct = safeNum(sqTrackingMkt.diff_pct);
        const prevClose = safeNum(sqTrackingMkt.prev_close ?? sqTrackingMkt.reference_price);
        const curPx = safeNum(sqTrackingMkt.current_price);
        const hasPricePair = (
            sqTrackingMkt.prev_close === undefined
            && sqTrackingMkt.reference_price === undefined
            && sqTrackingMkt.current_price === undefined
        ) || (prevClose !== null && curPx !== null);
        const isNeg = sqDiff !== null && sqDiff < 0 && hasPricePair;
        const isWait = sqDiff === null || !hasPricePair;
        _latestSqqqTrackingState = {
            gateOn: nextGateOn,
            isBlocked: !isNeg && !isWait,
            isNegative: isWait ? null : isNeg,
            trackingSym: nextTrackSym,
            purchaseSym: nextPurchaseSym,
            diff: sqDiff,
            diffPct: sqDiffPct,
        };
    } else if (sqCfg) {
        _latestSqqqTrackingState = {
            ...(_latestSqqqTrackingState || {}),
            gateOn: nextGateOn,
            trackingSym: nextTrackSym,
            purchaseSym: nextPurchaseSym,
        };
    }
    return prevNeg !== _latestSqqqTrackingState.isNegative || prevGate !== _latestSqqqTrackingState.gateOn;
}

function _isSqqqBuyerSymbol(sym, explicitData = null) {
    const s = String(sym || '').trim().toUpperCase();
    if (!s) return false;
    const cfg = explicitData && (explicitData.sqqq_buyer_config || explicitData.sqqq_buyer);
    const enabled = (cfg && cfg.enabled !== undefined)
        ? Boolean(cfg.enabled)
        : (_latestSqqqTrackingState && _latestSqqqTrackingState.gateOn !== undefined ? Boolean(_latestSqqqTrackingState.gateOn) : SQQQ_BUYER_ENABLED);
    const purchaseSym = String(
        (cfg && cfg.purchase_symbol)
        || (_latestSqqqTrackingState && _latestSqqqTrackingState.purchaseSym)
        || SQQQ_BUYER_PURCHASE_SYMBOL
        || 'SQQQ'
    ).trim().toUpperCase();
    return Boolean(enabled && purchaseSym && s === purchaseSym);
}

function _isSqqqCandidateAllowed(explicitData = null) {
    const cfg = explicitData && (explicitData.sqqq_buyer_config || explicitData.sqqq_buyer);
    const enabled = (cfg && cfg.enabled !== undefined)
        ? Boolean(cfg.enabled)
        : (_latestSqqqTrackingState && _latestSqqqTrackingState.gateOn !== undefined ? Boolean(_latestSqqqTrackingState.gateOn) : SQQQ_BUYER_ENABLED);
    if (!enabled) return false;
    if (explicitData && (explicitData.sqqq_tracking_market || explicitData.nasdaq_market)) {
        const trk = explicitData.sqqq_tracking_market || explicitData.nasdaq_market;
        if (!trk || typeof trk !== 'object') return false;
        const diff = safeNum(trk.diff);
        const prevClose = safeNum(trk.prev_close ?? trk.reference_price);
        const curPx = safeNum(trk.current_price);
        const hasPricePair = (
            trk.prev_close === undefined
            && trk.reference_price === undefined
            && trk.current_price === undefined
        ) || (prevClose !== null && curPx !== null);
        return Boolean(diff !== null && diff < 0 && hasPricePair);
    }
    return Boolean(_latestSqqqTrackingState && _latestSqqqTrackingState.isNegative === true);
}

function _getBuyerStatusForSymbol(sym) {
    if (_isSqqqBuyerSymbol(sym) && latestSqqqBuyerStatus) {
        return latestSqqqBuyerStatus;
    }
    return latestOptionBuyerStatus || {};
}
let _buyNowTargetSymbol = null;
let _buyNowSelectedSide = 'CALL';
let _buyNowSelectedOrderType = 'limit';
let _buyNowSelectedContractMode = 'plus2_otm';
const _DEFAULT_VALID_CONTRACT_SELECTION_MODES = [
    'plus2_otm',
    'atm',
    'itm1',
    'itm2',
    'otm1',
    'atm_itm_low_spread',
    'delta_mid',
    'delta_itm_low_spread',
    'composite_score',
];
const _CONTRACT_SELECTION_MODE_LABELS = {
    plus2_otm: 'plus2_otm — +2 OTM (default heuristic)',
    atm: 'atm — Closest strike to spot',
    itm1: 'itm1 — 1 strike ITM',
    itm2: 'itm2 — 2 strikes ITM',
    otm1: 'otm1 — 1 strike OTM',
    atm_itm_low_spread: 'atm_itm_low_spread — ATM/ITM min spread%',
    delta_mid: 'delta_mid — Nearest target |delta|',
    delta_itm_low_spread: 'delta_itm_low_spread — |delta| range + min spread%',
    composite_score: 'composite_score — Combined delta/spread/liquidity',
};
let _buyNowInFlight = false;
let _buyNowPreviewData = null;
let _buyNowPreviewLoading = false;
let _buyNowPreviewReqSeq = 0;
let _buyNowLimitPriceDirty = false;
let _inspectorBuyNowBanner = null;
let nextMinuteUtc = null;
let nextBarCloseUtc = null;
let nextPollUtc = null;
let activePollIntervalSec = 15;
let fastPollActiveState = false;
let positionMonitorEnabled = true;
let positionMonitorStatus = 'uninitialized';
let positionMonitorError = '';
let _lastAutoFastFetchMs = 0;
let serverClockOffsetMs = 0;
let countdownTimer = null;
let expandedSymbols = new Set();
let displayTzIana = _DASH_CFG.displayTzIana || 'America/New_York';
let displayTzAbbr = _DASH_CFG.displayTzLabel || 'ET';
let currentWorkspaceView = 'hub'; // 'hub' | 'tracker' | 'contracts' | 'legacy'
const _WORKSPACE_VIEW_LABELS = {
    hub: 'RSI & Price Kinematics Engine',
    tracker: 'Symbol/Option Price Tracker',
    contracts: 'Contract Details',
    legacy: 'Legacy Main Panel',
};
const _WORKSPACE_VIEW_SUBTITLES = {
    hub: 'Multi-Stream Aggregation • 1m Velocities • Accelerations • Dynamic Phase Regimes',
    tracker: 'Cross-provider price kinematics, 4-quadrant velocity/acceleration regimes, and 1m RSI projections',
    contracts: 'Position monitor, Option Buyer & Seller telemetry, active watches, and contract lifecycle',
    legacy: 'Classic Full Dashboard • KPI Grid, 4-Quadrant Matrix, Table, Deep-Dive Inspector & Telemetry',
};

function _resolveInitialWorkspaceView() {
    try {
        const h = String(window.location.hash || '').replace(/^#/, '').trim().toLowerCase();
        if (h === 'tracker' || h === 'contracts') return h;
        if (h === 'legacy' && !HIDE_LEGACY_MAIN_PNL) return h;
    } catch (_) {
        // ignore hash access issues
    }
    return 'hub';
}

function openWorkspaceView(viewName, updateHash = true) {
    if (typeof closeAllActionMenus === 'function') {
        closeAllActionMenus();
    }
    const allowedViews = HIDE_LEGACY_MAIN_PNL
        ? ['hub', 'tracker', 'contracts']
        : ['hub', 'tracker', 'contracts', 'legacy'];
    const normalized = allowedViews.includes(viewName) ? viewName : 'hub';
    currentWorkspaceView = normalized;

    const panels = {
        hub: document.getElementById('mainHubPanel'),
        tracker: document.getElementById('trackerWorkspacePanel'),
        contracts: document.getElementById('contractWorkspacePanel'),
        legacy: document.getElementById('legacyMainPanel'),
    };
    Object.entries(panels).forEach(([key, el]) => {
        if (el) el.classList.toggle('hidden', key !== normalized);
    });

    const host = document.getElementById('kinematicsSharedHost');
    const trackerMount = document.getElementById('trackerKinematicsMount');
    const legacyMount = document.getElementById('legacyKinematicsMount');
    if (host) {
        if (normalized === 'tracker' && trackerMount && host.parentElement !== trackerMount) {
            trackerMount.appendChild(host);
        } else if (normalized !== 'tracker' && legacyMount && host.parentElement !== legacyMount) {
            legacyMount.appendChild(host);
        }
    }

    const hdrTitle = document.getElementById('mainHeaderTitle');
    const hdrSubtitle = document.getElementById('mainHeaderSubtitle');
    if (hdrTitle) hdrTitle.textContent = _WORKSPACE_VIEW_LABELS[normalized] || 'RSI & Price Kinematics Engine';
    if (hdrSubtitle) hdrSubtitle.textContent = _WORKSPACE_VIEW_SUBTITLES[normalized] || '';

    const bc = document.getElementById('workspaceHeaderBreadcrumb');
    const lbl = document.getElementById('workspaceActiveLabel');
    if (bc) bc.classList.toggle('hidden', normalized === 'hub');
    if (lbl) lbl.textContent = '';

    const trackerBar = document.getElementById('trackerHeaderInfoBar');
    const contractBar = document.getElementById('contractHeaderInfoBar');
    if (trackerBar) trackerBar.classList.toggle('hidden', normalized !== 'tracker');
    if (contractBar) contractBar.classList.toggle('hidden', normalized !== 'contracts');

    if (updateHash && window.history && typeof window.history.replaceState === 'function') {
        const targetHash = normalized === 'hub'
            ? (window.location.pathname + window.location.search)
            : `#${normalized}`;
        try {
            window.history.replaceState(null, '', targetHash);
        } catch (_) {
            // ignore history restrictions
        }
    }

    if (normalized === 'tracker' || normalized === 'legacy') {
        if (latestData) {
            applyFilters();
            renderSymbolDeepDive();
        }
        _syncKinematicsTableWindowHeight();
        if (typeof requestAnimationFrame === 'function') {
            requestAnimationFrame(_syncKinematicsTableWindowHeight);
        }
        if (normalized === 'legacy' && typeof fetchMinuteSummaries === 'function') {
            fetchMinuteSummaries();
        }
    } else if (normalized === 'contracts') {
        if (typeof renderContractWorkspaceLedger === 'function') {
            renderContractWorkspaceLedger();
        }
        if (typeof fetchAllData === 'function' && !latestOptionHistory) {
            fetchAllData();
        }
    }

    if (typeof window.scrollTo === 'function') {
        try {
            window.scrollTo({ top: 0, behavior: 'smooth' });
        } catch (_) {
            window.scrollTo(0, 0);
        }
    }
}

window.addEventListener('hashchange', () => {
    openWorkspaceView(_resolveInitialWorkspaceView(), false);
});

function syncDisplayTimezoneMeta(tzMeta) {
    if (!tzMeta || typeof tzMeta !== 'object') return;
    if (tzMeta.iana) displayTzIana = String(tzMeta.iana);
    if (tzMeta.abbr || tzMeta.setting) {
        displayTzAbbr = String(tzMeta.abbr || tzMeta.setting);
    }
    const tzBadge = document.getElementById('displayTzBadge');
    if (tzBadge) tzBadge.textContent = displayTzAbbr;
}

function fmtTzClock(raw, opts = {}) {
    if (!raw) return '--';
    const d = raw instanceof Date ? raw : new Date(raw);
    if (Number.isNaN(d.getTime())) return String(raw);
    const fmtOpts = { hour: '2-digit', minute: '2-digit', hour12: false, ...opts };
    try {
        if (displayTzIana) {
            return new Intl.DateTimeFormat('en-GB', { ...fmtOpts, timeZone: displayTzIana }).format(d);
        }
    } catch (_) {
        // fallback to browser local time if timezone string unsupported
    }
    return d.toLocaleTimeString([], fmtOpts);
}

function fmtTzDateShort(raw) {
    if (!raw) return '';
    const d = raw instanceof Date ? raw : new Date(raw);
    if (Number.isNaN(d.getTime())) return '';
    const fmtOpts = { month: 'short', day: '2-digit' };
    try {
        if (displayTzIana) {
            return new Intl.DateTimeFormat('en-US', { ...fmtOpts, timeZone: displayTzIana }).format(d);
        }
    } catch (_) {
        // fallback
    }
    return d.toLocaleDateString('en-US', fmtOpts);
}

function fmtShortLocal(raw) {
    if (!raw) return '--';
    const dStr = fmtTzDateShort(raw);
    const tStr = fmtTzClock(raw, { second: '2-digit' });
    const tz = displayTzAbbr ? ` ${displayTzAbbr}` : '';
    return dStr ? `${dStr} ${tStr}${tz}` : `${tStr}${tz}`;
}

let _sharedBrowserLocalTzInfo = null;
function _getBrowserLocalTzInfo() {
    if (_sharedBrowserLocalTzInfo) return _sharedBrowserLocalTzInfo;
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
    _sharedBrowserLocalTzInfo = { tzName, tzAbbr };
    return _sharedBrowserLocalTzInfo;
}

function _etClockToBrowserClock(etHhmm, refDateOrMs = null) {
    const m = String(etHhmm || '').trim().match(/^(\d{1,2}):(\d{2})$/);
    if (!m) return null;
    const hh = Number(m[1]);
    const mm = Number(m[2]);
    if (!Number.isFinite(hh) || !Number.isFinite(mm) || hh < 0 || hh > 23 || mm < 0 || mm > 59) return null;

    let refY = 0;
    let refM = 0;
    let refD = 0;
    const isoDateMatch = typeof refDateOrMs === 'string' && refDateOrMs.trim().match(/^(\d{4})-(\d{2})-(\d{2})$/);
    if (isoDateMatch) {
        refY = Number(isoDateMatch[1]);
        refM = Number(isoDateMatch[2]);
        refD = Number(isoDateMatch[3]);
    } else {
        const refDate = (typeof refDateOrMs === 'number' && Number.isFinite(refDateOrMs) && refDateOrMs > 0)
            ? new Date(refDateOrMs)
            : new Date();
        try {
            const nyParts = new Intl.DateTimeFormat('en-US', {
                timeZone: 'America/New_York',
                year: 'numeric',
                month: '2-digit',
                day: '2-digit',
            }).formatToParts(refDate);
            const map = {};
            for (const p of nyParts) map[p.type] = p.value;
            refY = Number(map.year);
            refM = Number(map.month);
            refD = Number(map.day);
        } catch (_) {
            refY = refDate.getUTCFullYear();
            refM = refDate.getUTCMonth() + 1;
            refD = refDate.getUTCDate();
        }
    }

    let utcMs = Date.UTC(refY, refM - 1, refD, hh, mm, 0, 0);
    try {
        const nyFmt = new Intl.DateTimeFormat('en-US', {
            timeZone: 'America/New_York',
            year: 'numeric',
            month: '2-digit',
            day: '2-digit',
            hour: '2-digit',
            minute: '2-digit',
            hourCycle: 'h23',
        });
        for (let iter = 0; iter < 2; iter++) {
            const parts = nyFmt.formatToParts(new Date(utcMs));
            const mp = {};
            for (const p of parts) mp[p.type] = p.value;
            const nyAsUtc = Date.UTC(Number(mp.year), Number(mp.month) - 1, Number(mp.day), Number(mp.hour) % 24, Number(mp.minute), 0, 0);
            const targetAsUtc = Date.UTC(refY, refM - 1, refD, hh, mm, 0, 0);
            const delta = targetAsUtc - nyAsUtc;
            if (delta === 0) break;
            utcMs += delta;
        }
    } catch (_) {
        utcMs += 5 * 3600 * 1000;
    }

    const localD = new Date(utcMs);
    if (!Number.isFinite(localD.getTime())) return null;
    const pad2 = (n) => String(n).padStart(2, '0');
    const localHhmm = `${pad2(localD.getHours())}:${pad2(localD.getMinutes())}`;
    const localDate = `${localD.getFullYear()}-${pad2(localD.getMonth() + 1)}-${pad2(localD.getDate())}`;
    const { tzAbbr } = _getBrowserLocalTzInfo();
    return { hhmm: localHhmm, dateIso: localDate, tzAbbr, epochMs: utcMs };
}

function _formatReasonInBrowserTz(reasonText, refDateOrMs = null, tzAbbrOverride = null) {
    const raw = String(reasonText || '');
    if (!raw) return '';
    const { tzAbbr } = _getBrowserLocalTzInfo();
    const useAbbr = tzAbbrOverride || tzAbbr || 'LOCAL';
    const tzSlug = String(useAbbr).toLowerCase().replace(/[^a-z0-9]/g, '') || 'local';
    const cvt = (hm) => {
        if (!hm || hm === '*') return hm;
        const res = _etClockToBrowserClock(hm, refDateOrMs);
        return res ? res.hhmm : hm;
    };

    let out = raw.replace(
        /outside_entry_window_et\(\s*et\s*=\s*(\d{1,2}:\d{2})\s*,\s*window\s*=\s*([0-9:*]+)\s*-\s*([0-9:*]+)\s*\)/gi,
        (_, etClock, wStart, wEnd) => `outside_entry_window_${tzSlug}(${tzSlug}=${cvt(etClock)},window=${cvt(wStart)}-${cvt(wEnd)})`,
    );
    out = out.replace(
        /(before_window|after_window)\(\s*(\d{1,2}:\d{2})\s*\)/gi,
        (_, fnName, etClock) => `${fnName}(${cvt(etClock)} ${useAbbr})`,
    );
    return out;
}

function fmtCurrency(v) {
    const n = safeNum(v);
    if (n === null) return '--';
    const sign = n < 0 ? '-' : '';
    return sign + '$' + Math.abs(n).toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
}

function fmtSignedPl(dollars, pct) {
    const d = safeNum(dollars);
    if (d === null) return { text: '--', cls: 'font-semibold text-slate-400' };
    const sign = d >= 0 ? '+' : '-';
    const absStr = Math.abs(d).toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
    const p = safeNum(pct);
    const pctStr = p !== null ? ` (${p >= 0 ? '+' : ''}${p.toFixed(2)}%)` : '';
    const cls = d > 0 ? 'font-semibold text-emerald-400' : (d < 0 ? 'font-semibold text-rose-400' : 'font-semibold text-slate-300');
    return { text: `${sign}$${absStr}${pctStr}`, cls };
}

const REGIME_CONFIG = {
    accelerating_bullish: {
        label: 'Accelerating Bullish',
        badgeClass: 'bg-emerald-500/10 text-emerald-400 border-emerald-500/30',
        icon: '↑',
        pillColor: 'text-emerald-400',
        desc: 'Strong buyer thrust & momentum expansion'
    },
    decelerating_bullish: {
        label: 'Decelerating Bullish',
        badgeClass: 'bg-blue-500/10 text-blue-300 border-blue-500/30',
        icon: '↗',
        pillColor: 'text-blue-300',
        desc: 'Upward momentum waning / consolidation'
    },
    accelerating_bearish: {
        label: 'Accelerating Bearish',
        badgeClass: 'bg-rose-500/10 text-rose-400 border-rose-500/30',
        icon: '↓',
        pillColor: 'text-rose-400',
        desc: 'Aggressive selling impulse accelerating'
    },
    decelerating_bearish: {
        label: 'Decelerating Bearish',
        badgeClass: 'bg-amber-500/10 text-amber-400 border-amber-500/30',
        icon: '↘',
        pillColor: 'text-amber-400',
        desc: 'Downside absorption / selling deceleration'
    },
    neutral: {
        label: 'Neutral',
        badgeClass: 'bg-slate-700/30 text-slate-300 border-slate-700',
        icon: '•',
        pillColor: 'text-slate-400',
        desc: 'Equilibrium / no directional acceleration'
    }
};

const FORECAST_CONFIG = {
    bearish_reversal: { label: 'Bearish Reversal', cls: 'bg-rose-500/15 text-rose-300 border-rose-500/40' },
    bullish_reversal: { label: 'Bullish Reversal', cls: 'bg-emerald-500/15 text-emerald-300 border-emerald-500/40' },
    bullish_continuation: { label: 'Bullish Continuation', cls: 'bg-teal-500/15 text-teal-300 border-teal-500/40' },
    bearish_continuation: { label: 'Bearish Continuation', cls: 'bg-orange-500/15 text-orange-300 border-orange-500/40' },
    bullish_momentum: { label: 'Bullish Momentum', cls: 'bg-emerald-500/10 text-emerald-300 border-emerald-500/20' },
    bearish_momentum: { label: 'Bearish Momentum', cls: 'bg-rose-500/10 text-rose-300 border-rose-500/20' },
    bullish_decelerating: { label: 'Bullish Decel', cls: 'bg-blue-500/10 text-blue-300 border-blue-500/20' },
    bearish_decelerating: { label: 'Bearish Decel', cls: 'bg-amber-500/10 text-amber-300 border-amber-500/20' },
    neutral: { label: 'Neutral / Hold', cls: 'bg-slate-800 text-slate-400 border-slate-700' }
};

// Safe format helpers that NEVER throw on null/undefined
function safeNum(v) {
    if (v === null || v === undefined) return null;
    const n = Number(v);
    return isFinite(n) ? n : null;
}

function fmtPrice(v) {
    const n = safeNum(v);
    return n !== null ? '$' + n.toFixed(2) : '--';
}

function fmtNum(v, dec = 2, prefix = '') {
    const n = safeNum(v);
    if (n === null) return '--';
    const s = n >= 0 && prefix === '+' ? '+' : '';
    return s + n.toFixed(dec);
}

function fmtPct(v, dec = 2, prefix = '') {
    const n = safeNum(v);
    if (n === null) return '--';
    const s = n >= 0 && prefix === '+' ? '+' : '';
    return s + n.toFixed(dec) + '%';
}

function getRegime(inst) {
    if (inst.regime && inst.regime !== 'neutral') return inst.regime;
    const rv = safeNum(inst.rsi_velocity);
    const ra = safeNum(inst.rsi_acceleration);
    if (rv !== null) {
        if (rv > 0) return (ra !== null && ra > 0) ? 'accelerating_bullish' : 'decelerating_bullish';
        if (rv < 0) return (ra !== null && ra < 0) ? 'accelerating_bearish' : 'decelerating_bearish';
    }
    const pv = safeNum(inst.price_velocity);
    const pa = safeNum(inst.price_acceleration);
    if (pv !== null) {
        if (pv > 0) return (pa !== null && pa > 0) ? 'accelerating_bullish' : 'decelerating_bullish';
        if (pv < 0) return (pa !== null && pa < 0) ? 'accelerating_bearish' : 'decelerating_bearish';
    }
    return 'neutral';
}

function showToast(message, type = 'success') {
    const toast = document.getElementById('statusToast');
    toast.textContent = message;
    toast.className = `p-2.5 rounded-xl text-xs font-medium border block ${
        type === 'success' 
            ? 'bg-emerald-950/40 text-emerald-300 border-emerald-800' 
            : 'bg-rose-950/40 text-rose-300 border-rose-800'
    }`;
    setTimeout(() => { toast.classList.add('hidden'); }, 4000);
}

function setViewMode(mode) {
    currentViewMode = mode;
    const btnConsolidated = document.getElementById('btnViewConsolidated');
    const btnStreams = document.getElementById('btnViewStreams');
    const activeViewCls = 'h-full px-2.5 py-0 rounded-md leading-none text-white bg-indigo-600 transition shadow-sm font-semibold whitespace-nowrap inline-flex items-center';
    const inactiveViewCls = 'h-full px-2.5 py-0 rounded-md leading-none text-slate-400 hover:text-slate-200 transition whitespace-nowrap inline-flex items-center';
    if (mode === 'consolidated') {
        btnConsolidated.className = activeViewCls;
        btnStreams.className = inactiveViewCls;
        document.getElementById('thSymbolCol').textContent = 'Symbol / Providers';
    } else {
        btnStreams.className = activeViewCls;
        btnConsolidated.className = inactiveViewCls;
        document.getElementById('thSymbolCol').textContent = 'Symbol / Feed';
    }
    applyFilters();
}

function setFilter(regime) {
    currentFilter = regime;
    document.querySelectorAll('.filter-btn').forEach(btn => {
        const pxCls = btn.dataset.regime === 'all' ? 'px-2.5' : 'px-2';
        if (btn.dataset.regime === regime) {
            btn.className = `filter-btn h-[30px] inline-flex items-center ${pxCls} py-0 rounded-lg border font-medium transition bg-indigo-600 text-white border-indigo-500`;
        } else {
            btn.className = `filter-btn h-[30px] inline-flex items-center ${pxCls} py-0 rounded-lg border font-medium transition bg-slate-800 text-slate-300 border-slate-700 hover:text-white`;
        }
    });
    applyFilters();
}

function _getBuyRsiThreshold() {
    const rawCfg = (latestData && latestData.buy_threshold_config && typeof latestData.buy_threshold_config === 'object')
        ? latestData.buy_threshold_config.rsi_low
        : null;
    const cfgVal = safeNum(rawCfg);
    return cfgVal !== null ? cfgVal : OPTION_BUY_RSI_LOW;
}

function _isMarketOpenForCandidates(explicitData = null) {
    const data = explicitData || latestData;
    const mkt = (data && data.market_status) || window._latestMarketStatus || null;
    if (mkt && typeof mkt.is_regular_open === 'boolean') {
        return Boolean(mkt.is_regular_open);
    }
    if (nextBarCloseUtc instanceof Date && !isNaN(nextBarCloseUtc.getTime())) {
        const srvNowMs = Date.now() - (serverClockOffsetMs || 0);
        if (nextBarCloseUtc.getTime() - srvNowMs > 5 * 60 * 1000) {
            return false;
        }
    }
    try {
        const etWeekday = new Intl.DateTimeFormat('en-US', { weekday: 'short', timeZone: 'America/New_York' }).format(new Date());
        if (etWeekday === 'Sat' || etWeekday === 'Sun') return false;
    } catch (_e) {}
    return true;
}

function _isRsiBuyCandidate(item, explicitData = null) {
    if (!item) return false;
    if (!_isMarketOpenForCandidates(explicitData)) return false;
    const sym = String(item.symbol || '').trim().toUpperCase();
    if (_isSqqqBuyerSymbol(sym, explicitData) && !_isSqqqCandidateAllowed(explicitData)) {
        return false;
    }
    const barTs = item.latest_tick_time_utc || item.latest_bar_timestamp || item.timestamp;
    if (barTs) {
        const barMs = Date.parse(barTs);
        if (Number.isFinite(barMs) && !_isEpochFromToday(barMs)) return false;
    }
    const rsi = safeNum(item.rsi);
    return rsi !== null && rsi <= _getBuyRsiThreshold();
}

function _extractCandidateSymbolsFromData(dataObj = null) {
    const src = dataObj || latestData;
    if (!src || !_isMarketOpenForCandidates(src)) return [];
    const seen = new Set();
    const out = [];
    const pools = [
        ...(src.consolidated_symbols || []),
        ...(src.instruments || []),
    ];
    for (const row of pools) {
        if (!_isRsiBuyCandidate(row, src)) continue;
        const sym = String(row.symbol || '').trim().toUpperCase();
        if (!sym || seen.has(sym)) continue;
        seen.add(sym);
        out.push(sym);
    }
    return out;
}

function _collectCurrentCandidateSymbols() {
    return _extractCandidateSymbolsFromData(latestData);
}

function _syncTrackerCandidatesIndicators(explicitData = null) {
    const data = explicitData || latestData;
    if (!data) return;
    const consolidated = data.consolidated_symbols || [];
    const rsiLow = _getBuyRsiThreshold();
    const mktOpen = _isMarketOpenForCandidates(data);
    const candSymbols = mktOpen ? consolidated.filter(item => _isRsiBuyCandidate(item, data)) : [];
    const candCount = candSymbols.length;
    const is5sCadence = window._trackerUpdateCadence === '5s';
    const cadDesc = is5sCadence ? '5s live tick' : '1m finalized';
    const latestEvalIso = consolidated
        .map(c => c.latest_tick_time_utc || c.latest_bar_timestamp || '')
        .filter(Boolean)
        .sort()
        .pop() || '';
    const evalTimeStr = latestEvalIso ? ` · eval ${fmtTzClock(latestEvalIso, { second: '2-digit' })} ${displayTzAbbr}` : '';
    const nqGate = _latestNasdaqGateState || {};
    const posBlocked = Boolean(mktOpen && nqGate.isBlocked);
    const openBlocked = Boolean(mktOpen && nqGate.openIsBlocked);
    const nqBlocked = posBlocked || openBlocked;
    const nqSym = nqGate.sym || NASDAQ_SYMBOL || 'QQQ';
    const nqDiffLabel = (nqGate.diff !== null && nqGate.diff !== undefined)
        ? `${nqGate.diff >= 0 ? '+' : ''}${nqGate.diff.toFixed(2)}`
        : '<= 0';
    const nqOpenDiffLabel = (nqGate.openDiff !== null && nqGate.openDiff !== undefined)
        ? `${nqGate.openDiff >= 0 ? '+' : ''}${nqGate.openDiff.toFixed(2)}`
        : '<= 0';
    const blockReasons = [];
    if (posBlocked) blockReasons.push(`nasdaq_must_be_positive=true (${nqSym} ${nqDiffLabel} vs prev close)`);
    if (openBlocked) blockReasons.push(`nasdaq_must_be_above_open=true (${nqSym} ${nqOpenDiffLabel} vs 09:30 open)`);
    const sqCfg = (data && (data.sqqq_buyer_config || data.sqqq_buyer)) || null;
    const sqEnabled = Boolean((sqCfg && sqCfg.enabled !== undefined) ? sqCfg.enabled : (_latestSqqqTrackingState ? _latestSqqqTrackingState.gateOn : SQQQ_BUYER_ENABLED));
    const sqPurSym = String((sqCfg && sqCfg.purchase_symbol) || (_latestSqqqTrackingState && _latestSqqqTrackingState.purchaseSym) || SQQQ_BUYER_PURCHASE_SYMBOL).toUpperCase();
    const sqTrkSym = String((sqCfg && sqCfg.tracking_symbol) || (_latestSqqqTrackingState && _latestSqqqTrackingState.trackingSym) || SQQQ_BUYER_TRACKING_SYMBOL).toUpperCase();
    const sqqqActive = Boolean(mktOpen && sqEnabled && _isSqqqCandidateAllowed(data));
    const sqqqNote = (mktOpen && sqEnabled)
        ? (sqqqActive ? ` · ${sqPurSym} Active (${sqTrkSym} < 0)` : ` · ${sqPurSym} excluded unless ${sqTrkSym} < 0`)
        : '';
    const blockNotice = nqBlocked
        ? ` · BLOCKED by ${blockReasons.join(' & ')} — auto-buys disabled`
        : '';
    const blockPillText = (posBlocked && openBlocked)
        ? `${nqSym} < Close & Open`
        : (openBlocked ? `${nqSym} < Open` : `${nqSym} Blocked`);
    const candTip = !mktOpen
        ? `0 active buy candidates — US regular market is closed (prior session RSI <= ${rsiLow.toFixed(1)} rows shown for reference only)`
        : (candCount > 0
            ? `${candCount} active candidate${candCount === 1 ? '' : 's'} (RSI <= ${rsiLow.toFixed(1)} · ${cadDesc} cadence${evalTimeStr}${blockNotice}${sqqqNote}): ${candSymbols.map(c => `${c.symbol} (${(safeNum(c.rsi) ?? 0).toFixed(1)})`).join(', ')}`
            : `0 active candidates meeting RSI <= ${rsiLow.toFixed(1)} (${cadDesc} cadence${evalTimeStr}${blockNotice}${sqqqNote})`);

    ['hubTrackerCandidatesCount', 'wsTrackerCandidatesCount'].forEach(id => {
        const el = document.getElementById(id);
        if (!el) return;
        const isHub = id === 'hubTrackerCandidatesCount';
        const szCls = isHub ? 'text-sm mt-0.5 ' : '';
        if (!mktOpen) {
            const pillCls = isHub
                ? 'px-1 py-0.5 rounded bg-slate-800/90 text-slate-400 border border-slate-700 text-[8.5px] leading-none font-semibold uppercase tracking-wide whitespace-nowrap'
                : 'px-1.5 py-0.5 rounded bg-slate-800/90 text-slate-400 border border-slate-700 text-[9.5px] leading-none font-semibold uppercase tracking-wide whitespace-nowrap';
            const nextHtml = `<span class="text-slate-400">0</span><span class="${pillCls}">Mkt Closed</span>`;
            if (el.innerHTML !== nextHtml) el.innerHTML = nextHtml;
            el.className = `mono font-bold tabular-nums inline-flex flex-wrap items-center gap-1 ${szCls}`;
        } else if (nqBlocked) {
            const numCls = candCount > 0 ? 'text-amber-300' : 'text-slate-400';
            const pillCls = isHub
                ? 'px-1 py-0.5 rounded bg-rose-500/15 text-rose-300 border border-rose-500/45 text-[8.5px] leading-none font-semibold uppercase tracking-wide whitespace-nowrap'
                : 'px-1.5 py-0.5 rounded bg-rose-500/15 text-rose-300 border border-rose-500/45 text-[9.5px] leading-none font-semibold uppercase tracking-wide whitespace-nowrap';
            const nextHtml = `<span class="${numCls}">${candCount}</span><span class="${pillCls}">${escSvg(blockPillText)}</span>`;
            if (el.innerHTML !== nextHtml) el.innerHTML = nextHtml;
            el.className = `mono font-bold tabular-nums inline-flex flex-wrap items-center gap-1 ${szCls}`;
        } else {
            const countTxt = String(candCount);
            if (el.textContent !== countTxt) el.textContent = countTxt;
            el.className = `mono font-bold tabular-nums ${szCls}${candCount > 0 ? 'text-emerald-400' : 'text-slate-300'}`;
        }
        if (el.title !== candTip) el.title = candTip;
        if (id === 'hubTrackerCandidatesCount' && el.parentElement && el.parentElement.title !== candTip) {
            el.parentElement.title = candTip;
        }
    });
}

function syncCandidateToggleButton(explicitCount = null) {
    const btn = document.getElementById('btnCandidateToggle');
    const dot = document.getElementById('candidateToggleDot');
    const cntEl = document.getElementById('candidateToggleCount');
    const blockedTag = document.getElementById('candidateToggleBlockedTag');
    const rsiLow = _getBuyRsiThreshold();
    const mktOpen = _isMarketOpenForCandidates(latestData);
    let candCount = mktOpen ? explicitCount : 0;
    if (candCount === null && latestData) {
        const list = currentViewMode === 'consolidated'
            ? (latestData.consolidated_symbols || [])
            : (latestData.instruments || []);
        candCount = mktOpen ? list.filter(item => _isRsiBuyCandidate(item, latestData)).length : 0;
    }
    if (cntEl && candCount !== null && candCount !== undefined) {
        cntEl.textContent = String(candCount);
    }
    const nqGate = _latestNasdaqGateState || {};
    const posBlocked = Boolean(mktOpen && nqGate.isBlocked);
    const openBlocked = Boolean(mktOpen && nqGate.openIsBlocked);
    const nqBlocked = posBlocked || openBlocked;
    const nqSym = nqGate.sym || NASDAQ_SYMBOL || 'QQQ';
    const blockPillText = (posBlocked && openBlocked)
        ? `${nqSym} < Close & Open`
        : (openBlocked ? `${nqSym} < Open` : `${nqSym} Blocked`);
    if (blockedTag) {
        blockedTag.textContent = blockPillText;
        blockedTag.classList.toggle('hidden', !nqBlocked);
    }
    if (!btn) return;
    btn.setAttribute('aria-pressed', candidateBuyRowsEnabled ? 'true' : 'false');
    const cadLabel = (latestOptionBuyerStatus && latestOptionBuyerStatus.buy_eval_cadence)
        ? ` · eval cadence: ${latestOptionBuyerStatus.buy_eval_cadence}`
        : '';
    const nqDiffLabel = (nqGate.diff !== null && nqGate.diff !== undefined)
        ? `${nqGate.diff >= 0 ? '+' : ''}${nqGate.diff.toFixed(2)}`
        : '<= 0';
    const nqOpenDiffLabel = (nqGate.openDiff !== null && nqGate.openDiff !== undefined)
        ? `${nqGate.openDiff >= 0 ? '+' : ''}${nqGate.openDiff.toFixed(2)}`
        : '<= 0';
    const sqEnabled = Boolean(_latestSqqqTrackingState && _latestSqqqTrackingState.gateOn !== undefined ? _latestSqqqTrackingState.gateOn : SQQQ_BUYER_ENABLED);
    const sqPurSym = (_latestSqqqTrackingState && _latestSqqqTrackingState.purchaseSym) || SQQQ_BUYER_PURCHASE_SYMBOL;
    const sqTrkSym = (_latestSqqqTrackingState && _latestSqqqTrackingState.trackingSym) || SQQQ_BUYER_TRACKING_SYMBOL;
    const sqqqActive = Boolean(
        mktOpen
        && sqEnabled
        && _isSqqqCandidateAllowed(latestData)
    );
    const sqqqNote = sqEnabled
        ? (sqqqActive ? ` | ${sqPurSym} Active (${sqTrkSym} < 0)` : ` | ${sqPurSym} excluded unless ${sqTrkSym} < 0`)
        : '';
    const blockReasons = [];
    if (posBlocked) blockReasons.push(`nasdaq_must_be_positive=true (${nqSym} ${nqDiffLabel} vs prev close)`);
    if (openBlocked) blockReasons.push(`nasdaq_must_be_above_open=true (${nqSym} ${nqOpenDiffLabel} vs 09:30 open)`);
    const blockNote = nqBlocked
        ? ` | BLOCKED by ${blockReasons.join(' & ')}: auto-buys disabled${sqqqNote}`
        : sqqqNote;
    if (!mktOpen) {
        btn.title = `US regular market is closed — 0 active buy candidates (prior session bars shown for reference)`;
        btn.className = 'h-[30px] px-2.5 py-0 rounded-lg border font-semibold transition bg-slate-800/80 text-slate-400 border-slate-700 hover:text-slate-200 inline-flex items-center gap-1.5 whitespace-nowrap cursor-pointer mr-1';
        if (dot) dot.className = 'w-1.5 h-1.5 rounded-full bg-slate-500 shrink-0';
        if (cntEl) cntEl.className = 'mono text-[10px] leading-none px-1 py-0.5 rounded bg-slate-900/90 text-slate-400 tabular-nums';
        return;
    }
    btn.title = candidateBuyRowsEnabled
        ? `Showing live latest BUY decision log row beneath each symbol with RSI <= ${rsiLow.toFixed(1)}${cadLabel}${blockNote} (click to hide)`
        : `Show live latest BUY decision log row beneath each symbol with RSI <= ${rsiLow.toFixed(1)}${cadLabel}${blockNote}`;
    if (nqBlocked) {
        if (candidateBuyRowsEnabled) {
            btn.className = 'h-[30px] px-2.5 py-0 rounded-lg border font-semibold transition bg-rose-950/60 text-rose-100 border-rose-500/60 hover:bg-rose-950/80 inline-flex items-center gap-1.5 whitespace-nowrap cursor-pointer shadow-sm mr-1';
            if (dot) dot.className = 'w-1.5 h-1.5 rounded-full bg-rose-400 animate-pulse shrink-0';
            if (cntEl) cntEl.className = `mono text-[10px] leading-none px-1 py-0.5 rounded bg-rose-950/90 ${(candCount ?? 0) > 0 ? 'text-amber-300' : 'text-rose-200'} tabular-nums`;
        } else {
            btn.className = 'h-[30px] px-2.5 py-0 rounded-lg border font-semibold transition bg-slate-800 text-slate-300 border-rose-500/45 hover:text-white inline-flex items-center gap-1.5 whitespace-nowrap cursor-pointer mr-1';
            if (dot) dot.className = 'w-1.5 h-1.5 rounded-full bg-rose-400 shrink-0';
            if (cntEl) cntEl.className = `mono text-[10px] leading-none px-1 py-0.5 rounded bg-slate-900/90 ${(candCount ?? 0) > 0 ? 'text-amber-300' : 'text-slate-400'} tabular-nums`;
        }
    } else if (candidateBuyRowsEnabled) {
        btn.className = 'h-[30px] px-2.5 py-0 rounded-lg border font-semibold transition bg-emerald-600/25 text-emerald-200 border-emerald-500/60 hover:bg-emerald-600/35 inline-flex items-center gap-1.5 whitespace-nowrap cursor-pointer shadow-sm mr-1';
        if (dot) dot.className = 'w-1.5 h-1.5 rounded-full bg-emerald-400 animate-pulse shrink-0';
        if (cntEl) cntEl.className = 'mono text-[10px] leading-none px-1 py-0.5 rounded bg-emerald-950/80 text-emerald-200 tabular-nums';
    } else {
        btn.className = 'h-[30px] px-2.5 py-0 rounded-lg border font-semibold transition bg-slate-800 text-slate-300 border-slate-700 hover:text-white inline-flex items-center gap-1.5 whitespace-nowrap cursor-pointer mr-1';
        if (dot) dot.className = 'w-1.5 h-1.5 rounded-full bg-slate-500 shrink-0';
        if (cntEl) cntEl.className = 'mono text-[10px] leading-none px-1 py-0.5 rounded bg-slate-900/90 text-slate-400 tabular-nums';
    }
}

function _candidateBuyDecisionSignature(rec) {
    if (!rec || typeof rec !== 'object') return '';
    return [
        rec.timestamp_epoch_ms ?? rec.timestamp ?? '',
        rec.decision ?? rec.event ?? '',
        rec.cadence ?? '',
        rec.contract ?? '',
        rec.rsi ?? '',
        rec.v ?? '',
        rec.a ?? '',
        rec.projected_delta ?? '',
        rec.reason ?? rec.raw_message ?? '',
    ].join('|');
}

function _scheduleCandidateBuyFlashCleanup() {
    if (_candidateBuyFlashCleanupTimer) {
        clearTimeout(_candidateBuyFlashCleanupTimer);
        _candidateBuyFlashCleanupTimer = null;
    }
    const nowMs = Date.now();
    let maxRemainingMs = 0;
    for (const [sym, info] of Object.entries(_candidateBuyFlashStateBySymbol)) {
        if (!info || nowMs >= info.untilMs) {
            delete _candidateBuyFlashStateBySymbol[sym];
        } else {
            maxRemainingMs = Math.max(maxRemainingMs, info.untilMs - nowMs);
        }
    }
    if (maxRemainingMs <= 0) return;
    _candidateBuyFlashCleanupTimer = setTimeout(() => {
        _candidateBuyFlashCleanupTimer = null;
        const tNow = Date.now();
        let nextDelay = 0;
        const expiredSyms = new Set();
        for (const [sym, info] of Object.entries(_candidateBuyFlashStateBySymbol)) {
            if (!info || tNow >= info.untilMs) {
                delete _candidateBuyFlashStateBySymbol[sym];
                expiredSyms.add(sym);
            } else {
                nextDelay = Math.max(nextDelay, info.untilMs - tNow);
            }
        }
        if (expiredSyms.size > 0 && typeof document !== 'undefined') {
            document.querySelectorAll('[data-cand-flash-sym]').forEach(el => {
                const symAttr = String(el.getAttribute('data-cand-flash-sym') || '').toUpperCase();
                if (!expiredSyms.has(symAttr)) return;
                el.classList.remove('cand-buy-flash-rose', 'cand-buy-flash-emerald', 'cand-buy-flash-amber', 'cand-buy-flash-cyan');
                el.removeAttribute('data-cand-flash-sym');
            });
            const tbody = document.getElementById('kinematicsTableBody');
            if (tbody && tbody.dataset) tbody.dataset.lastHtml = '';
        }
        if (nextDelay > 0) {
            _scheduleCandidateBuyFlashCleanup();
        }
    }, maxRemainingMs + 25);
}

function _syncCandidateBuyFlashAnimations(rootEl) {
    if (!rootEl || typeof rootEl.querySelectorAll !== 'function') return;
    const nowMs = Date.now();
    rootEl.querySelectorAll('[data-cand-flash-sym]').forEach(el => {
        const sym = String(el.getAttribute('data-cand-flash-sym') || '').toUpperCase();
        const info = _candidateBuyFlashStateBySymbol[sym];
        if (!info || nowMs >= info.untilMs) {
            el.classList.remove('cand-buy-flash-rose', 'cand-buy-flash-emerald', 'cand-buy-flash-amber', 'cand-buy-flash-cyan');
            el.removeAttribute('data-cand-flash-sym');
            return;
        }
        const elapsed = Math.max(0, nowMs - info.startMs);
        if (elapsed > 16 && typeof el.getAnimations === 'function') {
            try {
                el.getAnimations().forEach(anim => {
                    if (typeof anim.currentTime === 'number' || anim.currentTime === null) {
                        anim.currentTime = elapsed;
                    }
                });
            } catch (_) {}
        }
    });
}

function _syncServerTodayStartMs(rawMs) {
    if (typeof rawMs === 'number' && Number.isFinite(rawMs) && rawMs > 0) {
        _serverTodayStartMs = rawMs;
    }
}

function _getTodayStartMs() {
    const srvNowMs = Date.now() - (serverClockOffsetMs || 0);
    if (
        typeof _serverTodayStartMs === 'number'
        && Number.isFinite(_serverTodayStartMs)
        && _serverTodayStartMs > 0
        && srvNowMs >= (_serverTodayStartMs - 3600000)
        && srvNowMs < (_serverTodayStartMs + 90000000)
    ) {
        return _serverTodayStartMs;
    }
    try {
        if (displayTzIana && typeof Intl !== 'undefined' && typeof Intl.DateTimeFormat === 'function') {
            const parts = new Intl.DateTimeFormat('en-US', {
                timeZone: displayTzIana,
                hourCycle: 'h23',
                hour: '2-digit',
                minute: '2-digit',
                second: '2-digit',
            }).formatToParts(new Date(srvNowMs));
            const partMap = {};
            parts.forEach(p => { partMap[p.type] = Number(p.value); });
            if (Number.isFinite(partMap.hour) && Number.isFinite(partMap.minute) && Number.isFinite(partMap.second)) {
                const elapsedMs = (((partMap.hour % 24) * 3600) + (partMap.minute * 60) + partMap.second) * 1000;
                return srvNowMs - elapsedMs;
            }
        }
    } catch (_) {}
    const d = new Date(srvNowMs);
    d.setHours(0, 0, 0, 0);
    return d.getTime();
}

function _isEpochFromToday(epochMs) {
    if (typeof epochMs !== 'number' || !Number.isFinite(epochMs) || epochMs <= 0) return false;
    return epochMs >= _getTodayStartMs();
}

function _applyCandidateBuyDecisionsPayload(entriesMap, opts = {}) {
    const incoming = (entriesMap && typeof entriesMap === 'object') ? entriesMap : {};
    const replaceMode = Boolean(opts && opts.replace);
    const marketClosed = Boolean(opts && opts.marketClosed);
    const activeSet = (opts && Array.isArray(opts.activeSymbols))
        ? new Set(opts.activeSymbols.map(s => String(s || '').trim().toUpperCase()).filter(Boolean))
        : null;
    const todayStartMs = _getTodayStartMs();
    const nowMs = Date.now();
    const nextMap = {};

    if (!marketClosed) {
        if (!replaceMode && latestBuyDecisionsBySymbol && typeof latestBuyDecisionsBySymbol === 'object') {
            for (const [rawSym, prevRec] of Object.entries(latestBuyDecisionsBySymbol)) {
                const sym = String(rawSym || '').trim().toUpperCase();
                if (!sym || !prevRec || typeof prevRec !== 'object') continue;
                if (activeSet && !activeSet.has(sym)) continue;
                const prevEp = Number(prevRec.timestamp_epoch_ms);
                if (Number.isFinite(prevEp) && prevEp > 0 && prevEp < todayStartMs) continue;
                nextMap[sym] = prevRec;
            }
        }
        for (const [rawSym, rawRec] of Object.entries(incoming)) {
            const sym = String(rawSym || '').trim().toUpperCase();
            if (!sym || !rawRec || typeof rawRec !== 'object') continue;
            const prevRec = nextMap[sym];
            const nextEp = Number(rawRec.timestamp_epoch_ms);
            const prevEp = prevRec ? Number(prevRec.timestamp_epoch_ms) : NaN;
            if (
                prevRec
                && Number.isFinite(prevEp)
                && Number.isFinite(nextEp)
                && nextEp < prevEp
            ) {
                continue;
            }
            nextMap[sym] = rawRec;
        }
    }

    let anyFlashed = false;
    const nextSigs = {};
    for (const [sym, rec] of Object.entries(nextMap)) {
        const prevSig = _candidateBuyDecisionSigBySymbol[sym] || '';
        const nextSig = _candidateBuyDecisionSignature(rec);
        if (nextSig && prevSig !== nextSig) {
            _candidateBuyFlashStateBySymbol[sym] = {
                startMs: nowMs,
                untilMs: nowMs + _CANDIDATE_BUY_FLASH_MS,
            };
            anyFlashed = true;
        }
        nextSigs[sym] = nextSig;
    }
    _candidateBuyDecisionSigBySymbol = nextSigs;
    latestBuyDecisionsBySymbol = nextMap;
    _candidateBuyLogsLoaded = true;
    if (anyFlashed) {
        _scheduleCandidateBuyFlashCleanup();
    }
}

function _maybeFetchMissingCandidateLogs() {
    if (_idleRedirecting || !candidateBuyRowsEnabled || _candidateBuyLogsInFlight) return;
    if (!latestData || !_isMarketOpenForCandidates(latestData)) return;
    const candSyms = _collectCurrentCandidateSymbols();
    if (candSyms.length === 0) return;
    const hasMissing = candSyms.some(sym => {
        const rec = latestBuyDecisionsBySymbol ? latestBuyDecisionsBySymbol[sym] : null;
        if (!rec) return true;
        if (typeof rec.timestamp_epoch_ms === 'number' && !_isEpochFromToday(rec.timestamp_epoch_ms)) {
            return true;
        }
        return false;
    });
    if (!hasMissing) return;
    const nowMs = Date.now();
    if (nowMs - _lastMissingCandLogFetchMs < 3000) return;
    _lastMissingCandLogFetchMs = nowMs;
    refreshCandidateBuyLogs(false);
}

async function refreshCandidateBuyLogs(force = false) {
    if (_idleRedirecting || !candidateBuyRowsEnabled) return;
    if (_candidateBuyLogsInFlight && !force) return;
    const candSyms = _collectCurrentCandidateSymbols();
    if (candSyms.length === 0) {
        _candidateBuyLogsLoaded = true;
        return;
    }
    const seq = ++_candidateBuyLogsReqSeq;
    _candidateBuyLogsInFlight = true;
    try {
        const params = new URLSearchParams();
        params.set('symbols', candSyms.join(','));
        params.set('start_ms', String(_getTodayStartMs()));
        params.set('_ts', String(Date.now()));
        const res = await _fetchWithTimeout(`/api/option-logs/latest-buy?${params.toString()}`, { cache: 'no-store' }, 8000);
        if (_idleRedirecting || seq !== _candidateBuyLogsReqSeq || !candidateBuyRowsEnabled) return;
        if (!res || !res.ok) return;
        const data = await res.json().catch(() => null);
        if (!data || data.status !== 'ok' || seq !== _candidateBuyLogsReqSeq) return;
        _syncServerTodayStartMs(data.today_start_ms);
        _applyCandidateBuyDecisionsPayload(data.entries || {}, {
            activeSymbols: _collectCurrentCandidateSymbols(),
        });
        applyFilters();
    } catch (_) {
        // Ignore transient poll error; next poll tick will retry
    } finally {
        if (seq === _candidateBuyLogsReqSeq) {
            _candidateBuyLogsInFlight = false;
        }
    }
}

function toggleCandidateBuyRows() {
    candidateBuyRowsEnabled = !candidateBuyRowsEnabled;
    if (!candidateBuyRowsEnabled) {
        _candidateBuyDecisionSigBySymbol = {};
        _candidateBuyFlashStateBySymbol = {};
        _candidateBuyLogsLoaded = false;
        if (_candidateBuyFlashCleanupTimer) {
            clearTimeout(_candidateBuyFlashCleanupTimer);
            _candidateBuyFlashCleanupTimer = null;
        }
    }
    try {
        if (window.localStorage) {
            window.localStorage.setItem('jboa_tracker_candidate_rows', candidateBuyRowsEnabled ? '1' : '0');
        }
    } catch (_) {}
    syncCandidateToggleButton();
    applyFilters();
    if (candidateBuyRowsEnabled) {
        refreshCandidateBuyLogs(true);
    }
}

function onSearchInput() {
    const val = (document.getElementById('symbolSearch').value || '').trim().toUpperCase();
    document.getElementById('btnClearSearch').classList.toggle('hidden', !val);
    if (val) {
        if (selectedSymbol !== val) {
            window._cxPanOffset = 0;
            window._cxAnchorTs = null;
            window._cxHoverIdx = null;
        }
        selectedSymbol = val;
        userSelectedSymbol = true;
    }
    applyFilters();
    renderSymbolDeepDive();
}

function clearSearch() {
    document.getElementById('symbolSearch').value = '';
    document.getElementById('btnClearSearch').classList.add('hidden');
    applyFilters();
}

function toggleInjectModal(prefillSymbol = '') {
    const modal = document.getElementById('injectModal');
    modal.classList.toggle('hidden');
    if (prefillSymbol) {
        document.getElementById('injectSymbol').value = prefillSymbol;
        document.getElementById('injectPrice').focus();
    }
}

function injectForSelectedSymbol() {
    if (selectedSymbol) {
        toggleInjectModal(selectedSymbol);
    } else {
        toggleInjectModal();
    }
}

function syncTrackerCadenceButtons() {
    const is5s = window._trackerUpdateCadence === '5s';
    const b5 = document.getElementById('btnTrackerCadence5s');
    const b1m = document.getElementById('btnTrackerCadence1m');
    const act5sCls = 'px-2 py-0.5 rounded bg-cyan-500/20 text-cyan-200 font-semibold transition cursor-pointer';
    const act1mCls = 'px-2 py-0.5 rounded bg-indigo-600 text-white font-semibold transition cursor-pointer';
    const idleCls = 'px-2 py-0.5 rounded text-slate-400 hover:text-white transition cursor-pointer';
    if (b5) b5.className = is5s ? act5sCls : idleCls;
    if (b1m) b1m.className = !is5s ? act1mCls : idleCls;
}

async function _fetchJsonResponse(url, opts = {}, timeoutMs = 12000) {
    try {
        const res = await _fetchWithTimeout(url, opts, timeoutMs);
        if (!res) {
            return { ok: false, status: 0, data: null, error: 'No response from server' };
        }
        const rawText = await res.text();
        let parsed = null;
        if (rawText) {
            try {
                parsed = JSON.parse(rawText);
            } catch (parseErr) {
                const errMsg = res.ok
                    ? `Invalid JSON payload (${parseErr && parseErr.message ? parseErr.message : 'parse error'})`
                    : `HTTP ${res.status} (non-JSON response)`;
                return { ok: false, status: res.status, data: null, error: errMsg };
            }
        }
        if (!res.ok) {
            const srvMsg = parsed && parsed.message ? String(parsed.message) : `HTTP ${res.status}`;
            return { ok: false, status: res.status, data: parsed, error: srvMsg };
        }
        if (parsed && parsed.status === 'error') {
            return {
                ok: false,
                status: res.status,
                data: parsed,
                error: String(parsed.message || 'Telemetry error'),
            };
        }
        return { ok: true, status: res.status, data: parsed, error: '' };
    } catch (err) {
        const isTimeout = err && err.name === 'AbortError';
        return {
            ok: false,
            status: 0,
            data: null,
            error: isTimeout
                ? `Request timed out (${Math.round(timeoutMs / 1000)}s)`
                : ((err && err.message) ? String(err.message) : 'Network error'),
        };
    }
}

function _renderKinematicsConnectionState(errorText, failureCount) {
    if (latestData) return;
    const tbody = document.getElementById('kinematicsTableBody');
    const safeErr = escSvg(errorText || 'Telemetry unavailable');
    if (tbody) {
        _setTbodyHtmlPreservingScroll(tbody, `
            <tr>
                <td colspan="10" class="px-4 py-8 text-center">
                    <div class="flex flex-col items-center justify-center gap-2.5 text-amber-300">
                        <div class="text-xs font-semibold">Telemetry snapshot unavailable (${safeErr}) &mdash; retrying automatically${failureCount > 1 ? ` (attempt #${failureCount})` : ''}...</div>
                        <button type="button" onclick="fetchAllData(true)" class="px-3 py-1 rounded-lg bg-indigo-600/80 hover:bg-indigo-500 text-white text-xs font-semibold border border-indigo-400/50 transition cursor-pointer">
                            Retry Now
                        </button>
                    </div>
                </td>
            </tr>
        `);
    }
    const sel = document.getElementById('bottomSymbolSelect');
    if (sel && sel.options && sel.options.length <= 1 && (!sel.value || sel.value === '')) {
        sel.innerHTML = '<option value="">No telemetry yet &mdash; retrying...</option>';
    }
}

function _applyKinematicsResponse(kinOutcome, kinReqSeq, is5sCadence, manual) {
    if (_idleRedirecting) return false;
    const kinRes = kinOutcome && kinOutcome.ok ? kinOutcome.data : null;
    if (!kinRes || kinRes.status !== 'ok') {
        _kinematicsConsecutiveFailures += 1;
        _kinematicsLastError = (kinOutcome && kinOutcome.error)
            || (kinRes && kinRes.message)
            || 'Invalid telemetry snapshot';
        _renderKinematicsConnectionState(_kinematicsLastError, _kinematicsConsecutiveFailures);
        if (!latestData && !is5sCadence && !_kinematicsRetryTimer) {
            _kinematicsRetryTimer = setTimeout(() => {
                _kinematicsRetryTimer = null;
                if (!_idleRedirecting && !latestData) {
                    fetchAllData(false);
                }
            }, 1200);
        }
        return false;
    }

    if (kinReqSeq < _lastAppliedKinReqSeq) {
        return false;
    }

    _kinematicsConsecutiveFailures = 0;
    _kinematicsLastError = '';
    if (_kinematicsRetryTimer) {
        clearTimeout(_kinematicsRetryTimer);
        _kinematicsRetryTimer = null;
    }
    _lastAppliedKinReqSeq = kinReqSeq;
    if (is5sCadence) _lastTracker5sKinFetchMs = Date.now();
    _syncServerTodayStartMs(kinRes.today_start_ms);
    _syncSqqqTrackingState(kinRes);
    if (candidateBuyRowsEnabled && kinRes.latest_buy_decisions !== undefined) {
        try {
            _applyCandidateBuyDecisionsPayload(kinRes.latest_buy_decisions, {
                activeSymbols: _extractCandidateSymbolsFromData(kinRes),
                marketClosed: !_isMarketOpenForCandidates(kinRes),
            });
        } catch (candErr) {
            console.error('Candidate buy decisions sync error:', candErr);
        }
    }
    latestData = kinRes;
    try {
        renderKinematics(kinRes);
    } catch (kinErr) {
        console.error('Kinematics render error:', kinErr);
    }
    try {
        renderSymbolDeepDive();
    } catch (deepErr) {
        console.error('Deep dive render error:', deepErr);
    }
    if (typeof refreshDetailBuySellMiniLog === 'function') {
        try {
            refreshDetailBuySellMiniLog(Boolean(manual));
        } catch (miniErr) {
            console.error('Detail mini-log refresh error:', miniErr);
        }
    }
    return true;
}

async function _fetchTracker5sSnapshot(force = false) {
    if (_idleRedirecting) return;
    if (_kinematicsInFlight) {
        if (force) _queuedKinematicsRefresh = true;
        return;
    }
    _kinematicsInFlight = true;
    _lastTracker5sKinFetchMs = Date.now();
    const kinReqSeq = ++_nextKinReqSeq;
    try {
        const is5sCadence = window._trackerUpdateCadence === '5s';
        const kinParams = [];
        if (is5sCadence) kinParams.push('include_live_ticks=1');
        if (candidateBuyRowsEnabled) {
            kinParams.push('include_candidate_logs=1');
            kinParams.push(`cand_start_ms=${_getTodayStartMs()}`);
        }
        kinParams.push(`_ts=${Date.now()}`);
        const kinUrl = `/api/kinematics?${kinParams.join('&')}`;
        const kinOutcome = await _fetchJsonResponse(kinUrl, { cache: 'no-store' }, 10000);
        if (_idleRedirecting) return;
        _applyKinematicsResponse(kinOutcome, kinReqSeq, true, force);
    } catch (err) {
        _kinematicsConsecutiveFailures += 1;
        _kinematicsLastError = (err && err.message) ? String(err.message) : 'Telemetry fetch error';
        _renderKinematicsConnectionState(_kinematicsLastError, _kinematicsConsecutiveFailures);
    } finally {
        _kinematicsInFlight = false;
        if (_queuedKinematicsRefresh) {
            _queuedKinematicsRefresh = false;
            _fetchTracker5sSnapshot(false);
        }
    }
}

function syncTracker5sTimer() {
    if (_tracker5sTimer) {
        clearInterval(_tracker5sTimer);
        _tracker5sTimer = null;
    }
    if (window._trackerUpdateCadence === '5s' && !_idleRedirecting) {
        _tracker5sTimer = setInterval(() => {
            _fetchTracker5sSnapshot(false);
        }, 5000);
    }
}

function setTrackerUpdateCadence(mode) {
    const next = mode === '5s' ? '5s' : '1m';
    window._trackerUpdateCadence = next;
    try {
        if (window.localStorage) {
            window.localStorage.setItem('jboa_tracker_cadence', next);
        }
    } catch (_) {}
    window._cxHistoryCache = {};
    _lastTracker5sKinFetchMs = 0;
    syncTrackerCadenceButtons();
    syncTracker5sTimer();
    if (typeof refreshDetailBuySellMiniLog === 'function' && selectedSymbol) {
        refreshDetailBuySellMiniLog(true);
    }
    _fetchTracker5sSnapshot(true);
}

function selectSymbolFromDropdown(sym) {
    if (!sym) return;
    const changed = selectedSymbol !== sym;
    selectedSymbol = sym;
    userSelectedSymbol = true;
    if (changed) {
        window._cxPanOffset = 0;
        window._cxAnchorTs = null;
        window._cxHoverIdx = null;
    }
    renderSymbolDeepDive();
}

function selectAndInspectSymbol(sym) {
    const changed = selectedSymbol !== sym;
    selectedSymbol = sym;
    userSelectedSymbol = true;
    if (changed) {
        window._cxPanOffset = 0;
        window._cxAnchorTs = null;
        window._cxHoverIdx = null;
    }
    if (currentWorkspaceView !== 'legacy' && currentWorkspaceView !== 'tracker') {
        openWorkspaceView('tracker');
    }
    renderSymbolDeepDive();
    const el = document.getElementById('bottomInspectorSection');
    if (el && typeof el.scrollIntoView === 'function') {
        el.scrollIntoView({ behavior: 'smooth', block: 'start' });
    }
}

function toggleExpandSymbol(sym) {
    if (expandedSymbols.has(sym)) {
        expandedSymbols.delete(sym);
    } else {
        expandedSymbols.add(sym);
    }
    applyFilters();
}

async function handleInjectSubmit(e) {
    e.preventDefault();
    const provider = document.getElementById('injectProvider').value;
    const symbol = document.getElementById('injectSymbol').value.trim().toUpperCase();
    const price = parseFloat(document.getElementById('injectPrice').value);
    const btn = document.getElementById('btnSubmitInject');

    btn.disabled = true;
    btn.textContent = 'Injecting...';

    try {
        const res = await fetch('/cli/inject', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ provider, symbol, price })
        });
        const data = await res.json();
        if (res.ok) {
            showToast(`Successfully injected bar for ${symbol} @ $${price.toFixed(2)}`);
            toggleInjectModal();
            selectedSymbol = symbol;
            await fetchAllData();
        } else {
            showToast(`Injection failed: ${data.message || 'Error'}`, 'error');
        }
    } catch (err) {
        showToast(`Network error: ${err.message}`, 'error');
    } finally {
        btn.disabled = false;
        btn.innerHTML = 'Inject Bar &rarr;';
    }
}

async function forceFinalize() {
    const btn = document.getElementById('btnFlush');
    const lbl = document.getElementById('btnFlushLabel');
    if (btn) btn.disabled = true;
    if (lbl) lbl.textContent = 'Flushing...';

    try {
        const res = await fetch('/cli/finalize', { method: 'POST' });
        const data = await res.json();
        if (res.ok) {
            showToast(data.message || 'Flushed due minute summaries successfully.');
            await fetchAllData(true);
            await fetchMinuteSummaries();
            refreshDetailBuySellMiniLog(true);
        } else {
            showToast('Failed to flush summaries', 'error');
        }
    } catch (err) {
        showToast(`Error: ${err.message}`, 'error');
    } finally {
        if (btn) btn.disabled = false;
        if (lbl) lbl.textContent = 'Flush Minute';
    }
}

function formatCountdownSeconds(sec) {
    if (sec >= 3600) {
        const h = Math.floor(sec / 3600);
        const m = Math.floor((sec % 3600) / 60);
        return `${h}h ${m}m`;
    }
    if (sec >= 120) {
        const m = Math.floor(sec / 60);
        const s = sec % 60;
        return `${m}m ${s}s`;
    }
    return `${sec}s`;
}

function updateCountdown() {
    const serverNowMs = Date.now() - serverClockOffsetMs;
    const barTargetMs = nextBarCloseUtc && !isNaN(nextBarCloseUtc.getTime())
        ? nextBarCloseUtc.getTime()
        : null;
    const finTargetMs = nextMinuteUtc && !isNaN(nextMinuteUtc.getTime())
        ? nextMinuteUtc.getTime()
        : null;

    let diffSec = null;
    if (barTargetMs !== null && (barTargetMs - serverNowMs) > 90000) {
        diffSec = Math.max(0, Math.ceil((barTargetMs - serverNowMs) / 1000));
    } else if (barTargetMs !== null || finTargetMs !== null) {
        const nextWallMinMs = (Math.floor(serverNowMs / 60000) + 1) * 60000;
        diffSec = Math.max(1, Math.min(60, Math.ceil((nextWallMinMs - serverNowMs) / 1000)));
    }

    if (diffSec !== null) {
        const label = formatCountdownSeconds(diffSec);
        const cls = diffSec <= 5 ? 'mono font-semibold text-rose-400 animate-pulse' : 'mono font-semibold text-amber-300';
        const finRemain = finTargetMs !== null ? Math.max(0, Math.ceil((finTargetMs - serverNowMs) / 1000)) : null;
        const minTip = (finRemain !== null && finRemain > 60)
            ? `Next 1-minute bar close in ${label} · Summary finalization (with delay) in ${formatCountdownSeconds(finRemain)}`
            : `Next 1-minute bar close in ${label}`;
        ['minuteCountdown', 'optLogsMinuteCountdown', 'optDrilldownMinuteCountdown', 'dynExitMapMinuteCountdown'].forEach((id) => {
            const el = document.getElementById(id);
            if (el) {
                el.textContent = label;
                el.className = cls;
                if (el.parentElement) el.parentElement.title = minTip;
            }
        });
    }

    // Live 5s / 15s PositionMonitor poll countdown
    const effIntervalSec = Math.max(2, Number(activePollIntervalSec) || 15);
    const intervalMs = effIntervalSec * 1000;
    const pmDisabled = !positionMonitorEnabled || positionMonitorStatus === 'disabled' || positionMonitorStatus === 'not_loaded';
    let pollRemainSec = null;
    if (!pmDisabled) {
        if (nextPollUtc && !isNaN(nextPollUtc.getTime())) {
            const rawDiffMs = nextPollUtc.getTime() - serverNowMs;
            if (rawDiffMs > 0) {
                pollRemainSec = Math.max(1, Math.min(effIntervalSec, Math.ceil(rawDiffMs / 1000)));
            } else {
                const wrappedMs = ((rawDiffMs % intervalMs) + intervalMs) % intervalMs;
                pollRemainSec = Math.max(1, Math.min(effIntervalSec, Math.ceil((wrappedMs === 0 ? intervalMs : wrappedMs) / 1000)));
                const contractsModal = document.getElementById('optionDrilldownModal');
                const dynExitModal = document.getElementById('dynamicExitRulesModal');
                const modalVisible = (contractsModal && !contractsModal.classList.contains('hidden'))
                    || (dynExitModal && !dynExitModal.classList.contains('hidden'));
                if (fastPollActiveState && modalVisible && !_fetchAllInFlight && (Date.now() - _lastAutoFastFetchMs) >= 1800) {
                    _lastAutoFastFetchMs = Date.now();
                    fetchAllData();
                }
            }
        } else {
            // Compute aligned fallback schedule (:02, :17, :32, :47 for 15s cadence) while PositionMonitor initializes or runs first poll
            const baseMinMs = Math.floor(serverNowMs / 60000) * 60000;
            let candMs = baseMinMs + 2000;
            if (!fastPollActiveState && effIntervalSec >= 5) {
                let found = false;
                for (let off = 2; off < 60; off += effIntervalSec) {
                    const c = baseMinMs + off * 1000;
                    if (c > serverNowMs + 250) {
                        candMs = c;
                        found = true;
                        break;
                    }
                }
                if (!found) candMs = baseMinMs + 62000;
            } else {
                const remMs = ((serverNowMs % intervalMs) === 0) ? intervalMs : (intervalMs - (serverNowMs % intervalMs));
                candMs = serverNowMs + remMs;
            }
            pollRemainSec = Math.max(1, Math.min(effIntervalSec, Math.ceil((candMs - serverNowMs) / 1000)));
        }
    }
    const fastChip = document.getElementById('fastPollCountdownChip');
    if (fastChip) {
        fastChip.className = pmDisabled
            ? 'flex items-center gap-1.5 px-2.5 py-1 bg-slate-800/60 border border-slate-700/50 rounded-lg text-xs whitespace-nowrap'
            : (fastPollActiveState
                ? 'flex items-center gap-1.5 px-2.5 py-1 bg-indigo-950/35 border border-indigo-500/40 rounded-lg text-xs whitespace-nowrap'
                : 'flex items-center gap-1.5 px-2.5 py-1 bg-slate-800/70 border border-slate-700/60 rounded-lg text-xs whitespace-nowrap');
        fastChip.title = pmDisabled
            ? `Broker Position Monitor ${positionMonitorStatus}${positionMonitorError ? ': ' + positionMonitorError : ''}`
            : `Broker account & position poll (${positionMonitorStatus || 'active'}) · Next ${effIntervalSec}s broker check (15s idle, switches to 5s Live during RTH with open option contracts; independent from Tracker 5s/1m stream)`;
    }
    const pollLblPrefix = pmDisabled
        ? 'Pos Poll:'
        : (fastPollActiveState ? `Pos ${effIntervalSec}s Live:` : `Pos ${effIntervalSec}s Poll:`);
    ['fastPollCountdownLabel', 'optDrilldownPollLabel', 'dynExitMapPollLabel'].forEach((id) => {
        const el = document.getElementById(id);
        if (el) {
            el.textContent = pollLblPrefix;
            el.className = (!pmDisabled && fastPollActiveState) ? 'text-indigo-300 font-medium' : 'text-slate-400';
        }
    });
    if (pmDisabled) {
        ['fastPollCountdown', 'optDrilldownPollCountdown', 'dynExitMapPollCountdown'].forEach((id) => {
            const el = document.getElementById(id);
            if (el) {
                el.textContent = 'off';
                el.className = 'mono font-semibold text-slate-500';
            }
        });
    } else if (pollRemainSec !== null) {
        const pollTxt = `${pollRemainSec}s`;
        const pollCls = fastPollActiveState
            ? (pollRemainSec <= 1 ? 'mono font-bold text-emerald-300' : 'mono font-semibold text-slate-200')
            : 'mono font-semibold text-slate-300';
        ['fastPollCountdown', 'optDrilldownPollCountdown', 'dynExitMapPollCountdown'].forEach((id) => {
            const el = document.getElementById(id);
            if (el) {
                el.textContent = pollTxt;
                el.className = pollCls;
            }
        });
    }
}

function _renderEngineActiveBadge(isOnline) {
    const badge = document.getElementById('engineActiveBadge');
    const dot = document.getElementById('engineActiveDot');
    const txt = document.getElementById('engineActiveText');
    if (!badge) return;
    if (isOnline) {
        badge.className = 'inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full text-[10px] mono font-semibold bg-emerald-500/15 text-emerald-300 border border-emerald-500/40 whitespace-nowrap shrink-0';
        badge.title = 'Live engine heartbeat (updated dynamically every 2.5s poll)';
        if (dot) dot.className = 'w-1.5 h-1.5 rounded-full bg-emerald-400 animate-ping';
        if (txt) txt.textContent = 'ACTIVE';
    } else {
        badge.className = 'inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full text-[10px] mono font-semibold bg-rose-500/15 text-rose-300 border border-rose-500/45 whitespace-nowrap shrink-0';
        badge.title = 'Engine status poll unreachable — retrying automatically';
        if (dot) dot.className = 'w-1.5 h-1.5 rounded-full bg-rose-400';
        if (txt) txt.textContent = 'OFFLINE';
    }
}

function _fetchWithTimeout(url, opts = {}, timeoutMs = 12000) {
    if (typeof AbortController === 'undefined') {
        return fetch(url, opts);
    }
    const ctrl = new AbortController();
    const timer = setTimeout(() => ctrl.abort(), timeoutMs);
    return fetch(url, { ...opts, signal: ctrl.signal }).finally(() => clearTimeout(timer));
}

let _bgOptHistoryInFlight = false;
let _bgOptLogsInFlight = false;

async function fetchAllData(manual = false) {
    if (_idleRedirecting || _fetchAllInFlight || _gracefulRestartInFlight) return;
    _fetchAllInFlight = true;
    const refreshIcon = document.getElementById('refreshIcon');
    if (manual && refreshIcon) refreshIcon.classList.add('animate-spin');

    try {
        const _jsonIfOk = (r) => (r && r.ok ? r.json() : null);
        const is5sCadence = window._trackerUpdateCadence === '5s';
        // In 5s mode, the dedicated _tracker5sTimer drives /api/kinematics?include_live_ticks=1
        // independently so slow option-history/log polls cannot stall live ticks.
        const shouldFetchKin = !is5sCadence || manual || !latestData;
        const kinReqSeq = shouldFetchKin ? ++_nextKinReqSeq : 0;
        const kinParams = [];
        if (is5sCadence) kinParams.push('include_live_ticks=1');
        if (candidateBuyRowsEnabled) {
            kinParams.push('include_candidate_logs=1');
            kinParams.push(`cand_start_ms=${_getTodayStartMs()}`);
        }
        kinParams.push(`_ts=${Date.now()}`);
        const kinUrl = `/api/kinematics?${kinParams.join('&')}`;
        const candLogRefreshNeeded = candidateBuyRowsEnabled && !shouldFetchKin;

        const contractsModal = document.getElementById('optionDrilldownModal');
        const contractsOpen = contractsModal && !contractsModal.classList.contains('hidden');
        const dynExitModal = document.getElementById('dynamicExitRulesModal');
        const dynExitOpen = dynExitModal && !dynExitModal.classList.contains('hidden');
        const contractWorkspaceOpen = currentWorkspaceView === 'contracts';
        const logsModal = document.getElementById('optionLogsModal');
        const logsOpen = logsModal && !logsModal.classList.contains('hidden');
        const shouldPollLogs = logsOpen
            && !(typeof _optionLogsInFlight !== 'undefined' && _optionLogsInFlight)
            && !_bgOptLogsInFlight;
        const logsFetchSeq = shouldPollLogs ? ++_optionLogsReqSeq : 0;
        const needOptionHistorySync = (
            contractsOpen
            || dynExitOpen
            || contractWorkspaceOpen
            || (typeof latestOptionHistory !== 'object' || !latestOptionHistory)
        ) && !(typeof _optHistoryInFlight !== 'undefined' && _optHistoryInFlight) && !_bgOptHistoryInFlight;

        // Dispatch slow secondary polls independently so option-history/log latency cannot block /api/kinematics rendering.
        if (needOptionHistorySync) {
            _bgOptHistoryInFlight = true;
            _fetchWithTimeout(`/api/option-history?_ts=${Date.now()}`, { cache: 'no-store' }, 15000)
                .then(_jsonIfOk)
                .catch(() => null)
                .then((optRes) => {
                    if (_idleRedirecting) return;
                    const nowContractsOpen = Boolean(contractsModal && !contractsModal.classList.contains('hidden'));
                    const nowDynExitOpen = Boolean(dynExitModal && !dynExitModal.classList.contains('hidden'));
                    const nowContractWorkspaceOpen = currentWorkspaceView === 'contracts';
                    if (optRes && optRes.status === 'ok') {
                        latestOptionHistory = optRes;
                        if (nowContractsOpen) renderOptionDrilldown();
                        if (nowDynExitOpen && typeof renderDynamicExitRulesModal === 'function') {
                            renderDynamicExitRulesModal();
                        }
                        if (nowContractWorkspaceOpen && typeof renderContractWorkspaceLedger === 'function') {
                            renderContractWorkspaceLedger();
                        }
                    } else if (nowDynExitOpen && typeof renderDynamicExitRulesModal === 'function') {
                        renderDynamicExitRulesModal();
                    }
                })
                .finally(() => {
                    _bgOptHistoryInFlight = false;
                });
        } else if (dynExitOpen && typeof renderDynamicExitRulesModal === 'function') {
            renderDynamicExitRulesModal();
        }

        if (shouldPollLogs) {
            _bgOptLogsInFlight = true;
            _fetchWithTimeout(buildOptionLogsQueryUrl(optionLogDisplayLimit), { cache: 'no-store' }, 20000)
                .then(_jsonIfOk)
                .catch(() => null)
                .then((optLogsRes) => {
                    if (_idleRedirecting) return;
                    if (optLogsRes && optLogsRes.status === 'ok' && logsFetchSeq === _optionLogsReqSeq) {
                        latestOptionLogs = optLogsRes;
                        renderOptionLogsPanel();
                    }
                })
                .finally(() => {
                    _bgOptLogsInFlight = false;
                });
        }

        // Core telemetry fetches render immediately as each finishes (neither waits on the other).
        const statusPromise = _fetchWithTimeout('/cli/status', { cache: 'no-store' }, 12000)
            .then(_jsonIfOk)
            .catch(() => null)
            .then((statusRes) => {
                if (_idleRedirecting) return;
                if (statusRes && statusRes.metrics) {
                    _engineStatusPollFailures = 0;
                    _renderEngineActiveBadge(true);
                    try {
                        renderStatusMetrics(statusRes.metrics);
                    } catch (statusErr) {
                        console.error('Status render error:', statusErr);
                    }
                } else {
                    _engineStatusPollFailures += 1;
                    if (_engineStatusPollFailures >= 2 && !_gracefulRestartInFlight) {
                        _renderEngineActiveBadge(false);
                    }
                }
            });

        let kinApplied = false;
        const kinPromise = shouldFetchKin
            ? _fetchJsonResponse(kinUrl, { cache: 'no-store' }, 12000)
                .then((kinOutcome) => {
                    if (_idleRedirecting) return;
                    kinApplied = _applyKinematicsResponse(kinOutcome, kinReqSeq, is5sCadence, manual);
                })
            : Promise.resolve();

        let candLogSeq = 0;
        const candLogsPromise = candLogRefreshNeeded
            ? (() => {
                const cSyms = _collectCurrentCandidateSymbols();
                if (cSyms.length === 0) return Promise.resolve();
                candLogSeq = ++_candidateBuyLogsReqSeq;
                return _fetchWithTimeout(`/api/option-logs/latest-buy?symbols=${encodeURIComponent(cSyms.join(','))}&start_ms=${_getTodayStartMs()}&_ts=${Date.now()}`, { cache: 'no-store' }, 8000)
                    .then(_jsonIfOk)
                    .catch(() => null)
                    .then((candLogsRes) => {
                        if (_idleRedirecting) return;
                        if (candLogsRes && candLogsRes.status === 'ok' && candLogSeq === _candidateBuyLogsReqSeq) {
                            _syncServerTodayStartMs(candLogsRes.today_start_ms);
                            _applyCandidateBuyDecisionsPayload(candLogsRes.entries || {}, {
                                activeSymbols: _collectCurrentCandidateSymbols(),
                            });
                            if (!kinApplied && latestData) {
                                applyFilters();
                            }
                        }
                    });
            })()
            : Promise.resolve();

        await Promise.allSettled([statusPromise, kinPromise, candLogsPromise]);
    } catch (err) {
        console.error('Telemetry fetch error:', err);
    } finally {
        _fetchAllInFlight = false;
        if (refreshIcon) refreshIcon.classList.remove('animate-spin');
    }
}

function renderStatusMetrics(m) {
    document.getElementById('runIdBadge').textContent = m.run_id || _DASH_CFG.runId || '';
    const verEl = document.getElementById('appVersionBadge');
    if (verEl && m.app_version) verEl.textContent = `v${m.app_version}`;
    if (m.display_timezone) syncDisplayTimezoneMeta(m.display_timezone);
    if (typeof renderParmsWatcherHeader === 'function') {
        renderParmsWatcherHeader(m.parms_watcher || null);
    }
    const pendingSize = m.pending_queue_size ?? 0;
    window._latestPendingQueueSize = pendingSize;
    document.getElementById('pendingQueueSize').textContent = pendingSize;
    _syncLegacyQueueSummary();

    if (m.server_time_utc) {
        const srvMs = new Date(m.server_time_utc).getTime();
        if (!isNaN(srvMs)) {
            serverClockOffsetMs = Date.now() - srvMs;
        }
    }
    const nextTargetIso = m.next_finalize_utc || m.next_due_minute_utc;
    const nextBarIso = m.next_bar_close_utc || m.next_due_minute_utc || nextTargetIso;
    if (nextTargetIso) {
        nextMinuteUtc = new Date(nextTargetIso);
    }
    if (nextBarIso) {
        nextBarCloseUtc = new Date(nextBarIso);
    }
    if (m.market_status !== undefined) {
        window._latestMarketStatus = m.market_status || null;
        if (latestData) _syncTrackerCandidatesIndicators(latestData);
        syncCandidateToggleButton();
    }

    if (m.position_monitor) {
        const pm = m.position_monitor;
        const pmSt = pm.status || 'not_loaded';
        positionMonitorStatus = pmSt;
        positionMonitorEnabled = (pm.enabled !== undefined)
            ? Boolean(pm.enabled)
            : !['disabled', 'not_loaded'].includes(String(pmSt).toLowerCase());
        positionMonitorError = pm.last_error_detail || '';
        activePollIntervalSec = safeNum(pm.active_poll_interval_seconds) ?? safeNum(pm.poll_interval_seconds) ?? 15;
        fastPollActiveState = Boolean(pm.fast_poll_active);
        const parsedNextPoll = pm.next_poll_utc ? new Date(pm.next_poll_utc) : null;
        nextPollUtc = (parsedNextPoll && !isNaN(parsedNextPoll.getTime())) ? parsedNextPoll : null;

        const syncTagText = fastPollActiveState ? `${activePollIntervalSec}s Live` : '1m Sync';
        const syncTagCls = fastPollActiveState ? 'text-emerald-400 font-semibold' : '';
        _getPairedEls('optionBuyerSyncTag').forEach(el => {
            el.textContent = syncTagText;
            el.className = syncTagCls;
        });
        _getPairedEls('sqqqBuyerSyncTag').forEach(el => {
            el.textContent = syncTagText;
            el.className = syncTagCls;
        });

        const pmStatusCls = `mono font-semibold ${
            (String(pmSt).includes('error') || pmSt === 'disabled')
                ? 'text-rose-400'
                : (pmSt === 'healthy' ? 'text-emerald-300' : 'text-slate-200')
        }`;
        _getPairedEls('posMonitorStatus').forEach(el => {
            el.textContent = pmSt;
            el.className = pmStatusCls;
        });
        _getPairedEls('posMonitorEquity').forEach(el => { el.textContent = pm.active_equity_positions ?? 0; });
        _getPairedEls('posMonitorOption').forEach(el => { el.textContent = pm.active_option_positions ?? 0; });

        const effInterval = safeNum(pm.active_poll_interval_seconds) ?? safeNum(pm.poll_interval_seconds);
        const pollEls = _getPairedEls('posMonitorLastPoll');
        if (pm.last_poll_utc) {
            const dStr = fmtTzDateShort(pm.last_poll_utc);
            const tStr = fmtTzClock(pm.last_poll_utc, { second: '2-digit' });
            const metaParts = [];
            if (safeNum(pm.poll_count) !== null && pm.poll_count > 0) metaParts.push(`#${pm.poll_count}`);
            if (effInterval !== null) metaParts.push(`${effInterval}s`);
            if (safeNum(pm.last_poll_duration_ms) !== null) metaParts.push(`${pm.last_poll_duration_ms}ms`);
            const suffix = metaParts.length ? ` · ${metaParts.join(' · ')}` : '';
            const pollTxt = `${dStr ? dStr + ' ' : ''}${tStr} ${displayTzAbbr}${suffix}`;
            const pollTip = `Provider: ${String(pm.provider || '--').toUpperCase()} | Poll #${pm.poll_count ?? 0} | Active Cadence: ${effInterval ?? '--'}s (Base: ${pm.poll_interval_seconds ?? '--'}s) | Latency: ${pm.last_poll_duration_ms ?? '--'}ms | UTC: ${pm.last_poll_utc}`;
            pollEls.forEach(pollEl => {
                pollEl.textContent = pollTxt;
                pollEl.title = pollTip;
            });
        } else {
            pollEls.forEach(pollEl => {
                pollEl.textContent = '--';
                pollEl.title = '';
            });
        }

        const errTxt = pm.last_error_detail || (pm.provider && (pmSt === 'disabled' || String(pmSt).includes('error')) ? `${pm.provider}: ${pmSt}` : '');
        _getPairedEls('posMonitorErrorRow').forEach(pmErrEl => {
            if (errTxt) {
                pmErrEl.textContent = `[${String(pm.provider || 'broker').toUpperCase()}] ${errTxt}`;
                pmErrEl.classList.remove('hidden');
            } else {
                pmErrEl.textContent = '';
                pmErrEl.classList.add('hidden');
            }
        });

        const acct = pm.account || null;
        const badgeEls = _getPairedEls('acctProviderBadge');
        const numEls = _getPairedEls('acctNumberVal');
        const availEls = _getPairedEls('acctAvailableVal');
        const invEls = _getPairedEls('acctInvestedVal');
        const todayPlEls = _getPairedEls('acctTodayPlVal');
        const overallPlEls = _getPairedEls('acctOverallPlVal');
        const capFootEls = _getPairedEls('acctTradeCapFoot');
        const bufFootEls = _getPairedEls('acctBufferFoot');

        const provLbl = String((acct && acct.provider) || pm.provider || '--').toUpperCase();
        const envLbl = acct && acct.env ? ` · ${String(acct.env).toUpperCase()}` : '';
        badgeEls.forEach(el => { el.textContent = `${provLbl}${envLbl}`; });

        const _applyTip = (el, tip) => {
            if (!el) return;
            if (el.title !== tip) el.title = tip;
            if (el.parentElement && el.parentElement.title !== tip) {
                el.parentElement.title = tip;
            }
        };

        if (acct) {
            const numTip = `Account: ${acct.account_number || '--'} | Equity: ${fmtCurrency(acct.equity)} | Cash: ${fmtCurrency(acct.cash)} | Buying Power: ${fmtCurrency(acct.buying_power)}`;
            numEls.forEach(el => {
                el.textContent = acct.account_number || '--';
                if (el.title !== numTip) el.title = numTip;
            });

            const remAvail = safeNum(acct.remaining_investable_budget);
            const netAvail = remAvail !== null ? remAvail : acct.available_to_invest;
            const wpLbl = safeNum(acct.invest_buffer_withhold_pct);
            const availStr = fmtCurrency(netAvail);
            const availSrc = acct.available_to_invest_source ? ` | Source: ${acct.available_to_invest_source}` : '';
            const availTip = `Available to invest (${wpLbl !== null ? wpLbl.toFixed(0) : 0}% buffer applied): ${availStr} | Raw Available: ${fmtCurrency(acct.available_to_invest)} | Cash: ${fmtCurrency(acct.cash)} | Buying Power: ${fmtCurrency(acct.buying_power)}${availSrc}`;
            availEls.forEach(el => {
                el.textContent = availStr;
                _applyTip(el, availTip);
            });

            const invStr = fmtCurrency(acct.balance_invested);
            const invTip = `Balance invested: ${invStr} | Max allowed (${Number(acct.invest_buffer_withhold_pct ?? 0).toFixed(1)}% buffer): ${fmtCurrency(acct.max_investable_balance)}`;
            invEls.forEach(el => {
                el.textContent = invStr;
                _applyTip(el, invTip);
            });

            const tFmt = fmtSignedPl(acct.today_pl, acct.today_pl_pct);
            const closedSources = new Set(['weekend', 'market_holiday', 'pre_session_reset', 'pre_market_options']);
            const tSrc = String(acct.today_pl_source || '');
            const isClosedSrc = closedSources.has(tSrc);
            let tTip = `Today's P/L source: ${tSrc || 'broker'}`;
            if (tSrc === 'pre_market_options') {
                tTip = `Options market opens 09:30 ET (no option trades today) | Open Unrealized: ${fmtCurrency(acct.open_unrealized_pl)}`;
            } else if (isClosedSrc && safeNum(acct.last_session_pl) !== null) {
                const lsFmt = fmtSignedPl(acct.last_session_pl, acct.last_session_pl_pct);
                tTip = `Market closed (${tSrc}) | Last trading session: ${lsFmt.text}`;
            } else if (tSrc === 'open_baseline') {
                tTip = `Today's P/L (open_baseline): Delta vs persisted pre-market/prior-day closing equity | Open Unrealized: ${fmtCurrency(acct.open_unrealized_pl)}`;
            } else if (tSrc === 'positions_intraday' || tSrc === 'session_baseline') {
                tTip = `Today's P/L (${tSrc}): Open Unrealized ${fmtCurrency(acct.open_unrealized_pl)} | Closed Today tracked live`;
            }
            todayPlEls.forEach(el => {
                el.textContent = tFmt.text;
                el.className = (isClosedSrc ? 'font-semibold text-slate-300' : tFmt.cls) + ' mono cursor-help';
                _applyTip(el, tTip);
            });

            const oFmt = fmtSignedPl(acct.overall_pl, acct.overall_pl_pct);
            const oTip = acct.overall_pl_source === 'alpaca_portfolio_history'
                ? `Alpaca Portfolio History | Base: ${fmtCurrency(acct.overall_base_value)} | Equity: ${fmtCurrency(acct.equity)} | Open Unrealized: ${fmtCurrency(acct.open_unrealized_pl)}`
                : `Open Unrealized: ${fmtCurrency(acct.open_unrealized_pl)} | Closed Realized: ${fmtCurrency(acct.closed_realized_pl)}`;
            overallPlEls.forEach(el => {
                el.textContent = oFmt.text;
                el.className = oFmt.cls + ' mono cursor-help';
                _applyTip(el, oTip);
            });

            const cap = safeNum(acct.max_single_trade_dollars);
            const capTxt = cap !== null && cap > 0 ? `Trade Cap ${fmtCurrency(cap)}` : 'Trade Cap Off';
            capFootEls.forEach(el => { el.textContent = capTxt; });

            const wp = safeNum(acct.invest_buffer_withhold_pct);
            const rem = safeNum(acct.remaining_investable_budget);
            const bufTxt = `Buf ${wp !== null ? wp.toFixed(0) : 0}%`;
            const bufTip = `Buffer withhold: ${wp !== null ? wp.toFixed(1) : '0.0'}% | Max Investable: ${fmtCurrency(acct.max_investable_balance)} | Available to Invest: ${fmtCurrency(rem)}`;
            bufFootEls.forEach(el => {
                el.textContent = bufTxt;
                el.title = bufTip;
            });
        } else {
            numEls.forEach(el => { el.textContent = '--'; });
            availEls.forEach(el => { el.textContent = '--'; });
            invEls.forEach(el => { el.textContent = '--'; });
            todayPlEls.forEach(el => {
                el.textContent = '--';
                el.className = 'mono font-semibold text-slate-100';
            });
            overallPlEls.forEach(el => {
                el.textContent = '--';
                el.className = 'mono font-semibold text-slate-100';
            });
        }
    }

    if (m.option_buyer) {
        const ob = m.option_buyer;
        latestOptionBuyerStatus = ob;
        const obStatusLabel = ob.status || 'not_loaded';
        const obRunBuys = ob.orders_submitted ?? 0;
        const obRunDry = ob.dry_run_orders ?? 0;
        const obSum = ob.history_summary || {};
        const cnt = obSum.open_count ?? 0;
        const overallBuys = obSum.overall_buy_orders ?? cnt;
        const todayOpen = obSum.today_open_count ?? 0;
        const todayBuys = obSum.today_buy_orders ?? todayOpen;
        const runOpen = obSum.run_open_count ?? 0;
        const obCadenceInfo = ob.buy_eval_cadence
            ? ` · Cadence: ${ob.buy_eval_cadence}${ob.buy_eval_cadence === '15s' && ob.buy_eval_15s_confirm_ticks ? ` (${ob.buy_eval_15s_confirm_ticks} ticks)` : ''}`
            : '';
        const obTitle = ob.last_error_detail
            ? `${obStatusLabel} — ${ob.last_error_detail}${obCadenceInfo}`
            : `${obStatusLabel}${obCadenceInfo} · Overall: ${cnt} open, ${overallBuys} buys · Today: ${todayOpen} open, ${todayBuys} buys · This Run: ${runOpen} open, ${obRunBuys} buys (${obRunDry} dry)`;
        const obCls = `mono font-semibold truncate text-right min-w-0 ${
            String(ob.status || '').includes('error')
                ? 'text-rose-400'
                : (ob.status === 'watching_live' ? 'text-emerald-300' : 'text-slate-200')
        }`;

        _getPairedEls('optionBuyerStatus').forEach(el => {
            el.textContent = obStatusLabel;
            el.className = obCls;
            el.title = obTitle;
        });
        _getPairedEls('optionBuyerErrorRow').forEach(obErrEl => {
            if (ob.last_error_detail && String(ob.status || '').includes('error')) {
                obErrEl.textContent = ob.last_error_detail;
                obErrEl.classList.remove('hidden');
            } else {
                obErrEl.textContent = '';
                obErrEl.classList.add('hidden');
            }
        });
        const lastBuyContract = ob.last_order_contract || obSum.last_buy_contract || '--';
        const lastBuyReason = ob.last_order_reason || obSum.last_buy_reason || '';
        const lastBuyUtc = ob.last_order_utc || obSum.last_buy_utc || '';
        const lastBuyTitle = lastBuyContract !== '--'
            ? [
                lastBuyContract,
                lastBuyUtc ? fmtShortLocal(lastBuyUtc) : '',
                lastBuyReason ? `Reason: ${lastBuyReason}` : '',
            ].filter(Boolean).join(' · ')
            : 'No buy orders recorded yet';
        _getPairedEls('optionBuyerLast').forEach(el => {
            el.textContent = lastBuyContract;
            el.title = lastBuyTitle;
        });
        _getPairedEls('optionBuyerContractsCount').forEach(el => {
            el.textContent = `${cnt} open contract${cnt === 1 ? '' : 's'}`;
        });
        _getPairedEls('optionBuyerOverallCounts').forEach(el => {
            el.textContent = `${cnt} open · ${overallBuys} ${overallBuys === 1 ? 'buy' : 'buys'}`;
            el.title = 'Total currently open contracts and total filled buy orders across broker history + this run';
        });
        const todayOpenPnl = safeNum(obSum.today_open_pnl_dollars);
        const todayOpenPct = safeNum(obSum.today_open_pnl_pct);
        const todayOpenCost = safeNum(obSum.today_open_cost_basis);
        const todayBuyLabel = `${todayOpen} open · ${todayBuys} ${todayBuys === 1 ? 'buy' : 'buys'}`;
        const todayBuyTitle = `Today (${obSum.today_market_date || 'ET'}): ${todayOpen} open purchased today, ${todayBuys} live ${todayBuys === 1 ? 'buy' : 'buys'}`
            + (todayOpenCost ? ` · Open cost: $${todayOpenCost.toFixed(2)}` : '')
            + (todayOpen > 0 && todayOpenPnl !== null ? ` · Open P/L: ${todayOpenPnl >= 0 ? '+' : '-'}$${Math.abs(todayOpenPnl).toFixed(2)} (${(todayOpenPct ?? 0) >= 0 ? '+' : ''}${(todayOpenPct ?? 0).toFixed(2)}%)` : '');
        _getPairedEls('optionBuyerTodayCounts').forEach(el => {
            if (todayOpen > 0 && todayOpenPnl !== null) {
                const plCls = todayOpenPnl >= 0 ? 'text-emerald-400 font-semibold' : 'text-rose-400 font-semibold';
                const plStr = `${todayOpenPnl >= 0 ? '+' : '-'}$${Math.abs(todayOpenPnl).toFixed(2)}`;
                el.innerHTML = `${todayBuyLabel} · <span class="${plCls}">${plStr}</span>`;
            } else {
                el.textContent = todayBuyLabel;
            }
            el.title = todayBuyTitle;
        });
        _getPairedEls('optionBuyerRunCounts').forEach(el => {
            el.textContent = `${runOpen} open · ${obRunBuys} ${obRunBuys === 1 ? 'buy' : 'buys'} · ${obRunDry} dry`;
            el.title = 'Open contracts purchased and buy orders (live / dry-run) executed since this server run started';
        });

        const pnlD = safeNum(obSum.total_pnl_dollars);
        const pnlP = safeNum(obSum.total_pnl_pct);
        const hasOpenPnl = cnt > 0 && pnlD !== null;
        const openDeltaText = hasOpenPnl
            ? `${pnlD >= 0 ? '+' : '-'}$${Math.abs(pnlD).toFixed(2)} (${(pnlP ?? 0) >= 0 ? '+' : ''}${(pnlP ?? 0).toFixed(2)}%)`
            : 'Click to inspect';
        const openDeltaCls = hasOpenPnl
            ? (pnlD >= 0 ? 'text-emerald-400 font-semibold' : 'text-rose-400 font-semibold')
            : 'text-slate-500';
        _getPairedEls('optionBuyerValueDelta').forEach(el => {
            el.textContent = openDeltaText;
            el.className = openDeltaCls;
        });

        const sqOpenCnt = (m.sqqq_buyer && m.sqqq_buyer.history_summary && m.sqqq_buyer.history_summary.open_count != null)
            ? Number(m.sqqq_buyer.history_summary.open_count)
            : 0;
        const sqPnlD = (m.sqqq_buyer && m.sqqq_buyer.history_summary) ? safeNum(m.sqqq_buyer.history_summary.total_pnl_dollars) : null;
        const sqCostB = (m.sqqq_buyer && m.sqqq_buyer.history_summary) ? safeNum(m.sqqq_buyer.history_summary.total_cost_basis) : null;
        const obCostB = safeNum(obSum.total_cost_basis);
        const totalOpenAll = cnt + sqOpenCnt;
        const totalPnlAll = (hasOpenPnl || (sqOpenCnt > 0 && sqPnlD !== null))
            ? ((pnlD || 0) + (sqPnlD || 0))
            : null;
        const totalCostAll = (obCostB || 0) + (sqCostB || 0);
        const totalPctAll = (totalPnlAll !== null && totalCostAll > 0)
            ? (totalPnlAll / totalCostAll) * 100.0
            : (hasOpenPnl ? pnlP : null);
        const totalOpenDeltaText = (totalOpenAll > 0 && totalPnlAll !== null)
            ? `${totalPnlAll >= 0 ? '+' : '-'}$${Math.abs(totalPnlAll).toFixed(2)} (${(totalPctAll ?? 0) >= 0 ? '+' : ''}${(totalPctAll ?? 0).toFixed(2)}%)`
            : 'Click to inspect';

        ['hubCardOpenCount', 'wsContractOpenCount'].forEach(id => {
            const el = document.getElementById(id);
            if (el) el.textContent = String(totalOpenAll);
        });
        ['hubCardOpenDelta', 'wsContractOpenDelta'].forEach(id => {
            const el = document.getElementById(id);
            if (!el) return;
            const clsSize = id === 'wsContractOpenDelta' ? 'text-xs' : 'text-sm mt-0.5';
            if (totalOpenAll > 0 && totalPnlAll !== null) {
                el.textContent = totalOpenDeltaText;
                el.className = `mono font-semibold truncate tabular-nums ${clsSize} ${totalPnlAll >= 0 ? 'text-emerald-400' : 'text-rose-400'}`;
            } else {
                el.textContent = '--';
                el.className = `mono font-semibold truncate tabular-nums text-slate-400 ${clsSize}`;
            }
        });
        _syncInspectorBuyNowButton();
    }

    const sqqqTrackingChanged = _syncSqqqTrackingState(m);

    if (m.sqqq_buyer) {
        const sb = m.sqqq_buyer;
        latestSqqqBuyerStatus = sb;
        const sbEnabled = sb.enabled !== false;
        const sbTrackSym = String(sb.tracking_symbol || SQQQ_BUYER_TRACKING_SYMBOL).toUpperCase();
        const sbStatusLabel = sb.status || (sbEnabled ? 'not_loaded' : 'disabled');
        const sbRunBuys = sb.orders_submitted ?? 0;
        const sbRunDry = sb.dry_run_orders ?? 0;
        const sbSum = sb.history_summary || {};
        const cnt = sbSum.open_count ?? 0;
        const overallBuys = sbSum.overall_buy_orders ?? cnt;
        const todayOpen = sbSum.today_open_count ?? 0;
        const todayBuys = sbSum.today_buy_orders ?? todayOpen;
        const runOpen = sbSum.run_open_count ?? 0;
        const sbCadenceInfo = sb.buy_eval_cadence
            ? ` · Cadence: ${sb.buy_eval_cadence}${sb.buy_eval_cadence === '15s' && sb.buy_eval_15s_confirm_ticks ? ` (${sb.buy_eval_15s_confirm_ticks} ticks)` : ''}`
            : '';
        const sbTitle = sb.last_error_detail
            ? `${sbStatusLabel} — ${sb.last_error_detail}${sbCadenceInfo}`
            : `${sbStatusLabel}${sbCadenceInfo} · Tracking ${sbTrackSym} < 0 -> Buying ${sb.purchase_symbol || SQQQ_BUYER_PURCHASE_SYMBOL} (ignores nasdaq_must_be_positive & nasdaq_must_be_above_open) · Overall: ${cnt} open, ${overallBuys} buys · Today: ${todayOpen} open, ${todayBuys} buys · This Run: ${runOpen} open, ${sbRunBuys} buys (${sbRunDry} dry)`;
        const sbCls = `mono font-semibold truncate text-right min-w-0 ${
            String(sb.status || '').includes('error')
                ? 'text-rose-400'
                : (sb.status === 'watching_live' ? 'text-emerald-300' : (sbEnabled ? 'text-slate-200' : 'text-slate-400'))
        }`;

        _getPairedEls('sqqqBuyerStatus').forEach(el => {
            el.textContent = sbStatusLabel;
            el.className = sbCls;
            el.title = sbTitle;
        });
        _getPairedEls('sqqqBuyerTrackingBadge').forEach(badgeEl => {
            const trkDiff = _latestSqqqTrackingState.diff;
            const trkNeg = _latestSqqqTrackingState.isNegative;
            const diffStr = trkDiff !== null ? ` (${trkDiff >= 0 ? '+' : ''}${trkDiff.toFixed(2)})` : '';
            if (!sbEnabled) {
                badgeEl.textContent = `${sbTrackSym} OFF`;
                badgeEl.className = 'inline-flex items-center px-1.5 py-0.5 rounded bg-slate-900/90 text-slate-400 border border-dashed border-slate-600/75 text-[9px] mono font-semibold uppercase tracking-wide shrink-0';
            } else if (trkNeg === true) {
                badgeEl.textContent = `${sbTrackSym} < 0 PASS`;
                badgeEl.className = 'inline-flex items-center px-1.5 py-0.5 rounded bg-emerald-500/15 text-emerald-300 border border-emerald-500/40 text-[9px] mono font-semibold uppercase tracking-wide shrink-0';
            } else if (trkNeg === false) {
                badgeEl.textContent = `${sbTrackSym} >= 0 WAIT`;
                badgeEl.className = 'inline-flex items-center px-1.5 py-0.5 rounded bg-rose-500/15 text-rose-300 border border-rose-500/40 text-[9px] mono font-semibold uppercase tracking-wide shrink-0';
            } else {
                badgeEl.textContent = `${sbTrackSym} < 0`;
                badgeEl.className = 'inline-flex items-center px-1.5 py-0.5 rounded bg-violet-500/15 text-violet-300 border border-violet-500/35 text-[9px] mono font-semibold uppercase tracking-wide shrink-0';
            }
            badgeEl.title = `SQQQ Buyer inverse rule: requires ${sbTrackSym} < 0 vs previous close${diffStr}; ignores nasdaq_must_be_positive and nasdaq_must_be_above_open`;
        });
        _getPairedEls('sqqqBuyerErrorRow').forEach(sbErrEl => {
            if (sb.last_error_detail && String(sb.status || '').includes('error')) {
                sbErrEl.textContent = sb.last_error_detail;
                sbErrEl.classList.remove('hidden');
            } else {
                sbErrEl.textContent = '';
                sbErrEl.classList.add('hidden');
            }
        });
        const lastSbContract = sb.last_order_contract || sbSum.last_buy_contract || '--';
        const lastSbReason = sb.last_order_reason || sbSum.last_buy_reason || '';
        const lastSbUtc = sb.last_order_utc || sbSum.last_buy_utc || '';
        const lastSbTitle = lastSbContract !== '--'
            ? [
                lastSbContract,
                lastSbUtc ? fmtShortLocal(lastSbUtc) : '',
                lastSbReason ? `Reason: ${lastSbReason}` : '',
            ].filter(Boolean).join(' · ')
            : 'No SQQQ buy orders recorded yet';
        _getPairedEls('sqqqBuyerLast').forEach(el => {
            el.textContent = lastSbContract;
            el.title = lastSbTitle;
        });
        _getPairedEls('sqqqBuyerContractsCount').forEach(el => {
            el.textContent = `${cnt} open contract${cnt === 1 ? '' : 's'}`;
        });
        _getPairedEls('sqqqBuyerOverallCounts').forEach(el => {
            el.textContent = `${cnt} open · ${overallBuys} ${overallBuys === 1 ? 'buy' : 'buys'}`;
            el.title = `Total open ${sb.purchase_symbol || SQQQ_BUYER_PURCHASE_SYMBOL} contracts and total filled buy orders across broker history + this run`;
        });
        const todayOpenPnl = safeNum(sbSum.today_open_pnl_dollars);
        const todayOpenPct = safeNum(sbSum.today_open_pnl_pct);
        const todayOpenCost = safeNum(sbSum.today_open_cost_basis);
        const todayBuyLabel = `${todayOpen} open · ${todayBuys} ${todayBuys === 1 ? 'buy' : 'buys'}`;
        const todayBuyTitle = `Today (${sbSum.today_market_date || 'ET'}): ${todayOpen} open ${sb.purchase_symbol || SQQQ_BUYER_PURCHASE_SYMBOL} purchased today, ${todayBuys} live ${todayBuys === 1 ? 'buy' : 'buys'}`
            + (todayOpenCost ? ` · Open cost: $${todayOpenCost.toFixed(2)}` : '')
            + (todayOpen > 0 && todayOpenPnl !== null ? ` · Open P/L: ${todayOpenPnl >= 0 ? '+' : '-'}$${Math.abs(todayOpenPnl).toFixed(2)} (${(todayOpenPct ?? 0) >= 0 ? '+' : ''}${(todayOpenPct ?? 0).toFixed(2)}%)` : '');
        _getPairedEls('sqqqBuyerTodayCounts').forEach(el => {
            if (todayOpen > 0 && todayOpenPnl !== null) {
                const plCls = todayOpenPnl >= 0 ? 'text-emerald-400 font-semibold' : 'text-rose-400 font-semibold';
                const plStr = `${todayOpenPnl >= 0 ? '+' : '-'}$${Math.abs(todayOpenPnl).toFixed(2)}`;
                el.innerHTML = `${todayBuyLabel} · <span class="${plCls}">${plStr}</span>`;
            } else {
                el.textContent = todayBuyLabel;
            }
            el.title = todayBuyTitle;
        });
        _getPairedEls('sqqqBuyerRunCounts').forEach(el => {
            el.textContent = `${runOpen} open · ${sbRunBuys} ${sbRunBuys === 1 ? 'buy' : 'buys'} · ${sbRunDry} dry`;
            el.title = 'SQQQ open contracts purchased and buy orders (live / dry-run) executed since this server run started';
        });

        const pnlD = safeNum(sbSum.total_pnl_dollars);
        const pnlP = safeNum(sbSum.total_pnl_pct);
        const hasOpenPnl = cnt > 0 && pnlD !== null;
        const openDeltaText = hasOpenPnl
            ? `${pnlD >= 0 ? '+' : '-'}$${Math.abs(pnlD).toFixed(2)} (${(pnlP ?? 0) >= 0 ? '+' : ''}${(pnlP ?? 0).toFixed(2)}%)`
            : 'Click to inspect';
        const openDeltaCls = hasOpenPnl
            ? (pnlD >= 0 ? 'text-emerald-400 font-semibold' : 'text-rose-400 font-semibold')
            : 'text-slate-500';
        _getPairedEls('sqqqBuyerValueDelta').forEach(el => {
            el.textContent = openDeltaText;
            el.className = openDeltaCls;
        });
    }

    if (m.option_seller) {
        const os = m.option_seller;
        const osStatusLabel = os.status || 'not_loaded';
        const osRunSells = os.orders_submitted ?? 0;
        const osRunDry = os.dry_run_orders ?? 0;
        const osSum = os.history_summary || {};
        const cnt = osSum.closed_count ?? 0;
        const overallSells = osSum.overall_sell_orders ?? cnt;
        const todayClosed = osSum.today_closed_count ?? 0;
        const todaySells = osSum.today_sell_orders ?? todayClosed;
        const runClosed = osSum.run_closed_count ?? 0;
        const osTitle = os.last_error_detail
            ? `${osStatusLabel} — ${os.last_error_detail}`
            : `${osStatusLabel} · Overall: ${cnt} closed, ${overallSells} sells · Today: ${todayClosed} closed, ${todaySells} sells · This Run: ${runClosed} closed, ${osRunSells} sells (${osRunDry} dry)`;
        const osCls = `mono font-semibold truncate text-right min-w-0 ${
            String(os.status || '').includes('error')
                ? 'text-rose-400'
                : (os.status === 'watching_live' ? 'text-emerald-300' : 'text-slate-200')
        }`;

        _getPairedEls('optionSellerStatus').forEach(el => {
            el.textContent = osStatusLabel;
            el.className = osCls;
            el.title = osTitle;
        });
        _getPairedEls('optionSellerErrorRow').forEach(osErrEl => {
            if (os.last_error_detail && String(os.status || '').includes('error')) {
                osErrEl.textContent = os.last_error_detail;
                osErrEl.classList.remove('hidden');
            } else {
                osErrEl.textContent = '';
                osErrEl.classList.add('hidden');
            }
        });
        const lastSellContract = os.last_order_contract || osSum.last_sell_contract || '--';
        const lastSellReason = os.last_order_reason || osSum.last_sell_reason || '';
        const lastSellUtc = os.last_order_utc || osSum.last_sell_utc || '';
        const lastSellTitle = lastSellContract !== '--'
            ? [
                lastSellContract,
                lastSellUtc ? fmtShortLocal(lastSellUtc) : '',
                lastSellReason ? `Rule: ${lastSellReason}` : '',
            ].filter(Boolean).join(' · ')
            : 'No closed sell orders recorded yet';
        _getPairedEls('optionSellerLast').forEach(el => {
            el.textContent = lastSellContract;
            el.title = lastSellTitle;
        });
        _getPairedEls('optionSellerContractsCount').forEach(el => {
            el.textContent = `${cnt} closed contract${cnt === 1 ? '' : 's'}`;
        });
        _getPairedEls('optionSellerOverallCounts').forEach(el => {
            el.textContent = `${cnt} closed · ${overallSells} ${overallSells === 1 ? 'sell' : 'sells'}`;
            el.title = 'Total closed contracts and total filled sell orders across broker history + this run';
        });
        const todayPnlD = safeNum(osSum.today_pnl_dollars);
        const todayPnlP = safeNum(osSum.today_pnl_pct);
        const todayWins = osSum.today_win_count ?? 0;
        const todayLosses = osSum.today_loss_count ?? 0;
        const todaySellBase = `${todayClosed} closed · ${todaySells} ${todaySells === 1 ? 'sell' : 'sells'}`;
        const todayPnlVal = todayPnlD ?? 0;
        const todayPlSigned = todayClosed > 0
            ? `${todayPnlVal >= 0 ? '+' : '-'}$${Math.abs(todayPnlVal).toFixed(2)}`
            : '$0.00';
        const todayPctSigned = `${(todayPnlP ?? 0) >= 0 ? '+' : ''}${(todayPnlP ?? 0).toFixed(2)}%`;
        const todaySellTitle = `Today (${osSum.today_market_date || 'ET'}): ${todayClosed} closed, ${todaySells} ${todaySells === 1 ? 'sell' : 'sells'} · Realized P/L: ${todayPlSigned} (${todayPctSigned}) · W/L: ${todayWins}W/${todayLosses}L`;
        _getPairedEls('optionSellerTodayCounts').forEach(el => {
            if (todayClosed > 0 && todayPnlD !== null) {
                const plCls = todayPnlVal >= 0 ? 'text-emerald-400 font-semibold' : 'text-rose-400 font-semibold';
                el.innerHTML = `${todaySellBase} · <span class="${plCls}">${todayPlSigned}</span>`;
            } else {
                el.textContent = `${todaySellBase} · $0.00`;
            }
            el.title = todaySellTitle;
        });
        _getPairedEls('optionSellerRunCounts').forEach(el => {
            el.textContent = `${runClosed} closed · ${osRunSells} ${osRunSells === 1 ? 'sell' : 'sells'} · ${osRunDry} dry`;
            el.title = 'Closed contracts and sell orders (live / dry-run) executed since this server run started';
        });

        const pnlD = safeNum(osSum.total_pnl_dollars);
        const pnlP = safeNum(osSum.total_pnl_pct);
        const hasClosedPnl = cnt > 0 && pnlD !== null;
        const closedDeltaText = hasClosedPnl
            ? `${pnlD >= 0 ? '+' : '-'}$${Math.abs(pnlD).toFixed(2)} (${(pnlP ?? 0) >= 0 ? '+' : ''}${(pnlP ?? 0).toFixed(2)}%)`
            : 'Click to inspect';
        const closedDeltaCls = hasClosedPnl
            ? (pnlD >= 0 ? 'text-emerald-400 font-semibold' : 'text-rose-400 font-semibold')
            : 'text-slate-500';
        _getPairedEls('optionSellerValueDelta').forEach(el => {
            el.textContent = closedDeltaText;
            el.className = closedDeltaCls;
        });

        ['hubCardClosedCount', 'wsContractClosedCount', 'hubAnalyzerClosedCount'].forEach(id => {
            const el = document.getElementById(id);
            if (el) el.textContent = String(cnt);
        });
        ['hubCardClosedDelta', 'wsContractClosedDelta', 'hubAnalyzerClosedDelta'].forEach(id => {
            const el = document.getElementById(id);
            if (!el) return;
            const clsSize = id === 'wsContractClosedDelta' ? 'text-xs' : 'text-sm mt-0.5';
            if (hasClosedPnl) {
                el.textContent = closedDeltaText;
                el.className = `mono font-semibold truncate tabular-nums ${clsSize} ${pnlD >= 0 ? 'text-emerald-400' : 'text-rose-400'}`;
            } else {
                el.textContent = '--';
                el.className = `mono font-semibold truncate tabular-nums text-slate-400 ${clsSize}`;
            }
        });
        const watches = Object.entries(os.stop_loss_watches || {});
        const slOrders = os.stop_loss_orders ?? 0;
        const slTxt = watches.length > 0
            ? watches.map(([sym, w]) => `${sym} ${w.streak ?? 0}m (${safeNum(w.pnl_pct) !== null ? safeNum(w.pnl_pct).toFixed(1) : '--'}%)`).join(', ')
            : (slOrders > 0 ? `0 active (${slOrders} triggered)` : '0 active');
        _getPairedEls('optionSellerStopLoss').forEach(el => { el.textContent = slTxt; });

        latestOptionSellerStatus = os;
        const peaks = Object.entries(os.peak_profit_watches || {});
        const ptOrders = (os.profit_target_orders ?? 0) + (os.trailing_stop_orders ?? 0);
        const ppTxt = peaks.length > 0
            ? peaks.map(([sym, w]) => `${sym} pk ${safeNum(w.peak_pnl_pct) !== null ? safeNum(w.peak_pnl_pct).toFixed(1) : '--'}% (dd ${safeNum(w.drawdown_pct) !== null ? safeNum(w.drawdown_pct).toFixed(1) : '0.0'}%)`).join(', ')
            : (ptOrders > 0 ? `0 tracked (${ptOrders} exited)` : '0 tracked');
        _getPairedEls('optionSellerPeakProfit').forEach(el => { el.textContent = ppTxt; });

        renderOptionSellerDynamicRulesCard(os, m.position_monitor || null);
    }

    if (typeof fetchOptionHistory === 'function' && !(typeof _optHistoryInFlight !== 'undefined' && _optHistoryInFlight)) {
        const expectedObOpen = (m.option_buyer && m.option_buyer.history_summary && m.option_buyer.history_summary.open_count != null)
            ? Number(m.option_buyer.history_summary.open_count)
            : null;
        const expectedSqOpen = (m.sqqq_buyer && m.sqqq_buyer.history_summary && m.sqqq_buyer.history_summary.open_count != null)
            ? Number(m.sqqq_buyer.history_summary.open_count)
            : 0;
        const expectedOpen = expectedObOpen !== null ? (expectedObOpen + expectedSqOpen) : null;
        const expectedClosed = (m.option_seller && m.option_seller.history_summary && m.option_seller.history_summary.closed_count != null)
            ? Number(m.option_seller.history_summary.closed_count)
            : null;
        const haveHist = (typeof latestOptionHistory === 'object' && latestOptionHistory !== null);
        const histOpenLen = haveHist ? ((latestOptionHistory.open_contracts || []).length) : -1;
        const histClosedLen = haveHist ? ((latestOptionHistory.closed_contracts || []).length) : -1;
        const countsChanged = (expectedOpen !== null && histOpenLen !== expectedOpen)
            || (expectedClosed !== null && histClosedLen !== expectedClosed);
        if (!haveHist || countsChanged) {
            fetchOptionHistory({ retry: false });
        }
    }

    renderNasdaqAndRsi30Telemetry(m.nasdaq_market || null, m.rsi_30d || null);
    if (sqqqTrackingChanged && latestData) {
        applyFilters();
    }

    if (m.chart_capture) {
        const cc = m.chart_capture;
        chartCaptureEnabledState = Boolean(cc.enabled);
        const ccTxt = `${cc.status || 'not_loaded'} (${cc.captures_total ?? 0} PNGs)`;
        _getPairedEls('chartCaptureStatus').forEach(el => { el.textContent = ccTxt; });
        _getPairedEls('btnChartCaptureToggle').forEach(btnCc => {
            btnCc.textContent = chartCaptureEnabledState ? 'Stop' : 'Start';
            btnCc.className = 'px-2 py-0.5 rounded bg-cyan-500/15 hover:bg-cyan-500/30 text-cyan-300 border border-cyan-500/35 text-[10px] font-semibold mono transition whitespace-nowrap cursor-pointer';
        });
    }

    // Connected Feeds & Coverage
    const feedsContainers = _getPairedEls('connectedFeedsList');
    if (feedsContainers.length > 0 && m.connected_providers) {
        const providers = Object.entries(m.connected_providers);
        const covMap = (latestData && latestData.provider_coverage) ? latestData.provider_coverage : {};
        const onlineCount = providers.filter(([_, c]) => c).length;
        const apcEl = document.getElementById('activeProvidersCount');
        if (apcEl) {
            const dotCls = onlineCount > 0 ? 'bg-emerald-400' : 'bg-rose-400';
            const pillColor = onlineCount > 0
                ? 'bg-emerald-500/15 text-emerald-300 border-emerald-500/40'
                : 'bg-rose-500/15 text-rose-300 border-rose-500/45';
            const nextCls = `inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full text-[10px] mono font-semibold border whitespace-nowrap ${pillColor}`;
            const nextHtml = `<span class="w-1.5 h-1.5 rounded-full shrink-0 ${dotCls}"></span><span>${onlineCount} Providers Online</span>`;
            if (apcEl.className !== nextCls) apcEl.className = nextCls;
            if (apcEl.innerHTML !== nextHtml) apcEl.innerHTML = nextHtml;
        }
        const legacyProvEl = document.getElementById('hubLegacyProvidersSummary');
        if (legacyProvEl) {
            legacyProvEl.classList.remove('temp-info-blink');
            legacyProvEl.textContent = `Providers: ${onlineCount}/${providers.length} Online`;
        }

        feedsContainers.forEach(feedsContainer => {
            feedsContainer.innerHTML = '';
            providers.forEach(([prov, connected]) => {
                const cov = covMap[prov];
                const covLabel = cov ? ` (${cov.reporting_count}/${cov.configured_count})` : '';
                const covSyms = cov && cov.reporting_symbols && cov.reporting_symbols.length > 0
                    ? `Reporting: ${cov.reporting_symbols.join(', ')}`
                    : (prov === 'TRADINGVIEW' ? 'No TradingView webhooks received yet' : 'No symbols reporting yet');
                const badge = document.createElement('span');
                badge.className = `inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full text-[10px] mono font-semibold border whitespace-nowrap ${
                    connected
                        ? 'bg-emerald-500/15 text-emerald-300 border-emerald-500/40'
                        : 'bg-rose-500/15 text-rose-300 border-rose-500/45'
                }`;
                badge.title = covSyms;
                const dot = document.createElement('span');
                dot.className = `w-1.5 h-1.5 rounded-full shrink-0 ${connected ? 'bg-emerald-400' : 'bg-rose-400'}`;
                const lbl = document.createElement('span');
                lbl.textContent = `${prov}: ${connected ? 'ONLINE' : 'OFFLINE'}${covLabel}`;
                badge.appendChild(dot);
                badge.appendChild(lbl);
                feedsContainer.appendChild(badge);
            });
        });
    }
    updateCountdown();
}

function formatFeedStatusBadge(status, compact = false) {
    const st = String(status || 'LIVE').toUpperCase();
    if (st === 'LIVE') {
        return `<span class="text-emerald-400 font-semibold">LIVE</span>`;
    }
    if (st === 'PENDING') {
        return `<span class="text-indigo-300 font-semibold" title="Received in current minute; awaiting minute-close finalization">PENDING</span>`;
    }
    if (st === 'LATE') {
        return `<span class="text-amber-300 font-semibold" title="Webhook arrived past the minute finalization deadline">LATE</span>`;
    }
    if (st === 'AWAITING_WEBHOOK') {
        return `<span class="text-amber-400 font-semibold" title="TradingView webhook listener is online; no webhook received for this symbol yet">${compact ? 'AWAIT TV' : 'AWAITING WEBHOOK'}</span>`;
    }
    if (st === 'OFFLINE') {
        return `<span class="text-rose-400 font-semibold">OFFLINE</span>`;
    }
    return `<span class="text-slate-500 font-semibold">NO DATA</span>`;
}

function renderKinematics(data) {
    if (!data || typeof data !== 'object') return;
    if (data.display_timezone) syncDisplayTimezoneMeta(data.display_timezone);
    _syncSqqqTrackingState(data);
    if (data.nasdaq_market || data.rsi_30d_config) {
        renderNasdaqAndRsi30Telemetry(data.nasdaq_market || null, data.rsi_30d_config || null);
    }
    const consolidated = Array.isArray(data.consolidated_symbols) ? data.consolidated_symbols : [];
    const streams = Array.isArray(data.instruments) ? data.instruments : [];

    // 1. Correct deduplicated symbol counts
    const uniqueCount = data.total_unique_symbols ?? consolidated.length;
    const streamsCount = data.total_provider_streams ?? streams.length;
    ['uniqueSymbolsCount', 'hubTrackerUniqueCount', 'wsTrackerUniqueCount'].forEach(id => {
        const el = document.getElementById(id);
        if (el) el.textContent = String(uniqueCount);
    });
    ['streamFeedsCount', 'hubTrackerStreamsCount', 'wsTrackerStreamsCount'].forEach(id => {
        const el = document.getElementById(id);
        if (el) el.textContent = String(streamsCount);
    });
    const tabConsEl = document.getElementById('tabConsolidatedCount');
    if (tabConsEl) tabConsEl.textContent = String(uniqueCount);
    const tabStrmEl = document.getElementById('tabStreamsCount');
    if (tabStrmEl) tabStrmEl.textContent = String(streamsCount);

    // 1b. Active RSI buy candidates across consolidated symbols (updated per active 5s/1m refresh cadence)
    try {
        _syncTrackerCandidatesIndicators(data);
    } catch (indErr) {
        console.error('Candidate indicator sync error:', indErr);
    }

    const lateEl = document.getElementById('lateRecordsCount');
    if (data.total_late_records !== undefined) {
        window._latestLateRecordsCount = data.total_late_records;
        if (lateEl) lateEl.textContent = data.total_late_records;
        _syncLegacyQueueSummary();
    }

    // Update Connected Feeds coverage counts immediately when kinematics updates
    const feedsContainers = _getPairedEls('connectedFeedsList');
    if (feedsContainers.length > 0 && data.provider_coverage) {
        const covEntries = Object.entries(data.provider_coverage);
        if (covEntries.length > 0) {
            const onlineCov = covEntries.filter(([, cov]) => Boolean(cov && cov.connected)).length;
            const legacyProvEl = document.getElementById('hubLegacyProvidersSummary');
            if (legacyProvEl) {
                legacyProvEl.classList.remove('temp-info-blink');
                legacyProvEl.textContent = `Providers: ${onlineCov}/${covEntries.length} Online`;
            }

            feedsContainers.forEach(feedsContainer => {
                feedsContainer.innerHTML = '';
                covEntries.forEach(([prov, cov]) => {
                    const connected = Boolean(cov && cov.connected);
                    const covSyms = cov && cov.reporting_symbols && cov.reporting_symbols.length > 0
                        ? `Reporting (${cov.reporting_count}/${cov.configured_count}): ${cov.reporting_symbols.join(', ')}`
                        : (prov === 'TRADINGVIEW' ? 'Listener online — no matching TradingView webhooks received yet' : 'No symbols reporting yet');
                    const badge = document.createElement('span');
                    badge.className = `inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full text-[10px] mono font-semibold border whitespace-nowrap ${
                        connected
                            ? 'bg-emerald-500/15 text-emerald-300 border-emerald-500/40'
                            : 'bg-rose-500/15 text-rose-300 border-rose-500/45'
                    }`;
                    badge.title = covSyms;
                    const dot = document.createElement('span');
                    dot.className = `w-1.5 h-1.5 rounded-full shrink-0 ${connected ? 'bg-emerald-400' : 'bg-rose-400'}`;
                    const lbl = document.createElement('span');
                    lbl.textContent = `${prov}: ${connected ? 'ONLINE' : 'OFFLINE'} (${cov ? cov.reporting_count : 0}/${cov ? cov.configured_count : 0})`;
                    badge.appendChild(dot);
                    badge.appendChild(lbl);
                    feedsContainer.appendChild(badge);
                });
            });
        }
    }

    // 2. Regime counts based on unique symbols
    let bull = 0, bear = 0, neutral = 0;
    consolidated.forEach(item => {
        const r = getRegime(item);
        item.regime = r; // ensure normalized
        if (r === 'accelerating_bullish' || r === 'decelerating_bullish') bull++;
        else if (r === 'accelerating_bearish' || r === 'decelerating_bearish') bear++;
        else neutral++;
    });

    const bullEl = document.getElementById('bullCount');
    if (bullEl) bullEl.textContent = `${bull} Bull`;
    const bearEl = document.getElementById('bearCount');
    if (bearEl) bearEl.textContent = `${bear} Bear`;
    const neutEl = document.getElementById('neutralCount');
    if (neutEl) neutEl.textContent = `${neutral} Neutral`;
    ['hubTrackerRegimeSplit', 'wsTrackerRegimeSplit'].forEach(id => {
        const splitEl = document.getElementById(id);
        if (splitEl) {
            splitEl.textContent = `${bull}B / ${bear}S / ${neutral}N`;
            splitEl.title = `${bull} Bull · ${bear} Bear · ${neutral} Neutral`;
        }
    });

    // 3. Peak values across instruments
    let maxRsiVel = null, maxRsiVelSym = null, maxRsiRegime = 'Bull';
    let maxPriceVel = null, maxPriceVelSym = null;
    let maxRsiAccel = null;

    consolidated.forEach(inst => {
        const rv = safeNum(inst.rsi_velocity);
        if (rv !== null && (maxRsiVel === null || Math.abs(rv) > Math.abs(maxRsiVel))) {
            maxRsiVel = rv;
            maxRsiVelSym = inst.symbol;
            maxRsiRegime = rv >= 0 ? 'Bull' : 'Bear';
        }
        const pv = safeNum(inst.price_velocity_pct);
        if (pv !== null && (maxPriceVel === null || Math.abs(pv) > Math.abs(maxPriceVel))) {
            maxPriceVel = pv;
            maxPriceVelSym = inst.symbol;
        }
        const ra = safeNum(inst.rsi_acceleration);
        if (ra !== null && (maxRsiAccel === null || Math.abs(ra) > Math.abs(maxRsiAccel))) {
            maxRsiAccel = ra;
        }
    });

    const peakRsiEl = document.getElementById('peakRsiVel');
    const peakRsiSymEl = document.getElementById('peakRsiVelSymbol');
    const peakRsiRegEl = document.getElementById('peakRsiVelRegime');
    if (maxRsiVel !== null) {
        if (peakRsiEl) peakRsiEl.textContent = fmtNum(maxRsiVel, 2, '+');
        if (peakRsiSymEl) peakRsiSymEl.textContent = maxRsiVelSym || 'None';
        if (peakRsiRegEl) peakRsiRegEl.textContent = maxRsiRegime;
        const peakTxt = `${fmtNum(maxRsiVel, 2, '+')} (${maxRsiVelSym || '--'})`;
        ['hubTrackerPeakRsi', 'wsTrackerPeakRsi'].forEach(id => {
            const el = document.getElementById(id);
            if (el) {
                el.textContent = peakTxt;
                const szCls = id === 'wsTrackerPeakRsi' ? 'text-xs' : 'text-sm mt-0.5';
                el.className = `mono font-bold tabular-nums ${szCls} ${maxRsiVel >= 0 ? 'text-emerald-400' : 'text-rose-400'}`;
            }
        });
    } else {
        if (peakRsiEl) peakRsiEl.textContent = '--';
        if (peakRsiSymEl) peakRsiSymEl.textContent = 'None';
        if (peakRsiRegEl) peakRsiRegEl.textContent = '--';
        ['hubTrackerPeakRsi', 'wsTrackerPeakRsi'].forEach(id => {
            const el = document.getElementById(id);
            if (el) {
                el.textContent = '--';
                const szCls = id === 'wsTrackerPeakRsi' ? 'text-xs' : 'text-sm mt-0.5';
                el.className = `mono font-bold tabular-nums ${szCls} text-slate-300`;
            }
        });
    }

    const peakPriceEl = document.getElementById('peakPriceVel');
    const peakPriceSymEl = document.getElementById('peakPriceVelSymbol');
    const wsPriceEl = document.getElementById('wsTrackerPeakPrice');
    if (maxPriceVel !== null) {
        if (peakPriceEl) peakPriceEl.textContent = fmtNum(maxPriceVel, 2, '+');
        if (peakPriceSymEl) peakPriceSymEl.textContent = maxPriceVelSym || 'None';
        if (wsPriceEl) {
            wsPriceEl.textContent = `${fmtNum(maxPriceVel, 2, '+')}% (${maxPriceVelSym || '--'})`;
            wsPriceEl.className = `mono font-bold tabular-nums text-xs ${maxPriceVel >= 0 ? 'text-emerald-400' : 'text-rose-400'}`;
        }
    } else {
        if (peakPriceEl) peakPriceEl.textContent = '--';
        if (peakPriceSymEl) peakPriceSymEl.textContent = 'None';
        if (wsPriceEl) {
            wsPriceEl.textContent = '--';
            wsPriceEl.className = 'mono font-bold tabular-nums text-xs text-slate-300';
        }
    }

    const peakAccelEl = document.getElementById('peakRsiAccel');
    const wsAccelEl = document.getElementById('wsTrackerMaxAccel');
    if (maxRsiAccel !== null) {
        const accelTxt = fmtNum(maxRsiAccel, 2, '+');
        if (peakAccelEl) peakAccelEl.textContent = accelTxt;
        if (wsAccelEl) wsAccelEl.textContent = accelTxt;
    } else {
        if (peakAccelEl) peakAccelEl.textContent = '--';
        if (wsAccelEl) wsAccelEl.textContent = '--';
    }

    // 4. Update Dropdown Options in bottom panel
    updateBottomSymbolDropdown(consolidated);

    // 5. Render Quadrant Matrix
    renderQuadrantMatrix(consolidated);

    // 6. Sync Candidate count & render Table
    syncCandidateToggleButton();
    applyFilters();
    _maybeFetchMissingCandidateLogs();
}

async function toggleChartCapture() {
    const btns = _getPairedEls('btnChartCaptureToggle');
    const action = chartCaptureEnabledState ? 'stop' : 'start';
    btns.forEach(btn => { btn.disabled = true; });
    try {
        const res = await fetch('/cli/chart-capture', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ action })
        });
        const data = await res.json();
        if (res.ok) {
            const cc = data.chart_capture || {};
            chartCaptureEnabledState = Boolean(cc.enabled);
            showToast(`Chart capture thread ${cc.enabled ? 'started' : 'stopped'} & updated lib/parms.ini`);
            await fetchAllData();
        } else {
            showToast(`Chart capture toggle failed: ${data.message || 'error'}`, 'error');
        }
    } catch (err) {
        showToast(`Network error: ${err.message}`, 'error');
    } finally {
        btns.forEach(btn => { btn.disabled = false; });
    }
}

function updateBottomSymbolDropdown(symbolsList) {
    const sel = document.getElementById('bottomSymbolSelect');
    if (!sel) return;
    if (!Array.isArray(symbolsList) || symbolsList.length === 0) {
        sel.innerHTML = '<option value="">No symbols reporting yet</option>';
        return;
    }

    const withTv = symbolsList.find(s => Array.isArray(s.providers) && s.providers.includes('TRADINGVIEW'));
    const currentObj = symbolsList.find(s => s.symbol === selectedSymbol);
    const currentHasTv = Boolean(currentObj && Array.isArray(currentObj.providers) && currentObj.providers.includes('TRADINGVIEW'));
    if (!selectedSymbol || (!userSelectedSymbol && withTv && !currentHasTv)) {
        const bestFeeds = symbolsList.reduce((best, s) => (!best || s.providers_count > best.providers_count) ? s : best, null);
        selectedSymbol = (withTv || bestFeeds || symbolsList[0]).symbol;
    }

    const current = sel.value;
    sel.innerHTML = symbolsList.map(s => {
        const symSafe = escSvg(s.symbol || '');
        const totalProvs = s.configured_providers_count || s.providers_count;
        const hasTv = Array.isArray(s.providers) && s.providers.includes('TRADINGVIEW');
        const tvTag = hasTv ? ' • TV ✓' : '';
        const regLabel = getRegime(s).replace(/_/g, ' ');
        return `
            <option value="${symSafe}" ${s.symbol === (selectedSymbol || current) ? 'selected' : ''}>
                ${symSafe} (${s.providers_count}/${totalProvs} feeds${tvTag} &bull; ${escSvg(regLabel)})
            </option>
        `;
    }).join('');
}

function renderQuadrantMatrix(instruments) {
    const quads = {
        accelerating_bullish: document.getElementById('quadAccBullish'),
        decelerating_bullish: document.getElementById('quadDecBullish'),
        accelerating_bearish: document.getElementById('quadAccBearish'),
        decelerating_bearish: document.getElementById('quadDecBearish')
    };

    Object.values(quads).forEach(el => { if (el) el.innerHTML = ''; });

    const grouped = {
        accelerating_bullish: [],
        decelerating_bullish: [],
        accelerating_bearish: [],
        decelerating_bearish: []
    };

    instruments.forEach(inst => {
        const r = getRegime(inst);
        if (grouped[r]) {
            grouped[r].push(inst);
        }
    });

    Object.entries(grouped).forEach(([regime, items]) => {
        const container = quads[regime];
        if (!container) return;
        if (items.length === 0) {
            container.innerHTML = `<span class="text-xs text-slate-500 italic">No instruments in this phase</span>`;
            return;
        }
        items.forEach(item => {
            const pill = document.createElement('span');
            const rv = safeNum(item.rsi_velocity);
            const vText = rv !== null ? ` ${fmtNum(rv, 1, '+')}/m` : '';
            const r30 = safeNum(item.rsi_30d);
            const r30Pill = (r30 !== null) ? ` ·30D:${r30.toFixed(0)}` : '';
            const r30Tip = `\n30D RSI: ${r30 !== null ? r30.toFixed(1) : '--'} (${RSI_30D_ENABLED ? `gate > ${RSI_30D_MIN.toFixed(1)}` : 'monitor only'})`;
            pill.className = `cursor-pointer px-2 py-0.5 rounded text-[11px] font-mono font-medium border transition hover:scale-105 ${REGIME_CONFIG[regime].badgeClass}`;
            pill.textContent = `${item.symbol}${vText}${r30Pill}`;
            pill.title = `${item.symbol}\nPrice: ${fmtPrice(item.close)}\nRSI: ${fmtNum(item.rsi, 1)}${r30Tip}\nv_rsi: ${fmtNum(item.rsi_velocity, 2, '+')}\na_rsi: ${fmtNum(item.rsi_acceleration, 2, '+')}\nClick to inspect in detail panel`;
            pill.onclick = () => selectAndInspectSymbol(item.symbol);
            container.appendChild(pill);
        });
    });
}

function updateSortHeaderIndicators() {
    document.querySelectorAll('.sort-header-btn').forEach(btn => {
        const isActive = btn.dataset.sortKey === tableSortKey && tableSortDir !== null;
        btn.classList.toggle('text-indigo-300', isActive);
        btn.classList.toggle('font-bold', isActive);
    });
    document.querySelectorAll('.sort-arrow-btn').forEach(btn => {
        const target = `${tableSortKey || ''}:${tableSortDir || ''}`;
        const isActive = tableSortKey !== null && tableSortDir !== null && btn.dataset.sortArrow === target;
        btn.classList.toggle('text-cyan-300', isActive);
        btn.classList.toggle('text-slate-600', !isActive);
    });
}

function setTableSort(key, dir) {
    if (tableSortKey === key && tableSortDir === dir) {
        tableSortKey = null;
        tableSortDir = null;
    } else {
        tableSortKey = key;
        tableSortDir = dir;
    }
    updateSortHeaderIndicators();
    applyFilters();
}

function toggleTableSort(key) {
    if (tableSortKey !== key) {
        tableSortKey = key;
        tableSortDir = 'asc';
    } else if (tableSortDir === 'asc') {
        tableSortDir = 'desc';
    } else {
        tableSortKey = null;
        tableSortDir = null;
    }
    updateSortHeaderIndicators();
    applyFilters();
}

function getSortValue(item, key) {
    if (!item) return null;
    if (key === 'close') return safeNum(item.close);
    if (key === 'projected') return safeNum(item.projected_price_next);
    if (key === 'price_vel') {
        if (currentViewMode === 'consolidated') {
            return safeNum(item.smoothed_velocity !== null && item.smoothed_velocity !== undefined ? item.smoothed_velocity : item.price_velocity);
        }
        return safeNum(item.price_velocity);
    }
    if (key === 'price_accel') {
        if (currentViewMode === 'consolidated') {
            return safeNum(item.smoothed_acceleration !== null && item.smoothed_acceleration !== undefined ? item.smoothed_acceleration : item.price_acceleration);
        }
        return safeNum(item.price_acceleration);
    }
    if (key === 'rsi') return safeNum(item.rsi);
    if (key === 'rsi_30d') return safeNum(item.rsi_30d);
    if (key === 'rsi_vel') return safeNum(item.rsi_velocity);
    return null;
}

function sortTableDataset(list) {
    if (!tableSortKey || !tableSortDir) return list;
    const mult = tableSortDir === 'asc' ? 1 : -1;
    return [...list].sort((a, b) => {
        const va = getSortValue(a, tableSortKey);
        const vb = getSortValue(b, tableSortKey);
        if (va === null && vb === null) {
            const sa = String(a.symbol || '');
            const sb = String(b.symbol || '');
            return sa !== sb ? sa.localeCompare(sb) : String(a.provider || '').localeCompare(String(b.provider || ''));
        }
        if (va === null) return 1;
        if (vb === null) return -1;
        if (va !== vb) return (va - vb) * mult;
        if (tableSortKey === 'rsi_vel') {
            const aa = safeNum(a.rsi_acceleration);
            const ab = safeNum(b.rsi_acceleration);
            if (aa !== null && ab !== null && aa !== ab) return (aa - ab) * mult;
            if (aa === null && ab !== null) return 1;
            if (aa !== null && ab === null) return -1;
        }
        const sa = String(a.symbol || '');
        const sb = String(b.symbol || '');
        return sa !== sb ? sa.localeCompare(sb) : String(a.provider || '').localeCompare(String(b.provider || ''));
    });
}

function applyFilters() {
    if (!latestData) return;
    const searchEl = document.getElementById('symbolSearch');
    const search = ((searchEl && searchEl.value) || '').trim().toUpperCase();
    const tbody = document.getElementById('kinematicsTableBody');
    if (!tbody) return;

    let dataset = currentViewMode === 'consolidated' 
        ? [...(latestData.consolidated_symbols || [])] 
        : [...(latestData.instruments || [])];

    // Normalize regimes
    dataset.forEach(item => { item.regime = getRegime(item); });

    // Apply regime filter
    if (currentFilter !== 'all') {
        dataset = dataset.filter(i => i.regime === currentFilter);
    }

    // Apply symbol search
    if (search) {
        if (search.length === 1 && /^[A-Z]$/.test(search)) {
            const exactMatches = dataset.filter(i => String(i.symbol || '').toUpperCase() === search);
            if (exactMatches.length > 0) {
                dataset = exactMatches;
            } else {
                const prefixMatches = dataset.filter(i => String(i.symbol || '').toUpperCase().startsWith(search));
                dataset = prefixMatches.length > 0
                    ? prefixMatches
                    : dataset.filter(i => String(i.symbol || '').toUpperCase().includes(search));
            }
        } else {
            dataset = dataset.filter(i => String(i.symbol || '').toUpperCase().includes(search));
        }
    }

    // Apply column sorting
    dataset = sortTableDataset(dataset);

    if (dataset.length === 0) {
        _setTbodyHtmlPreservingScroll(tbody, `<tr><td colspan="10" class="px-4 py-8 text-center text-slate-500">No instruments match current filter criteria.</td></tr>`);
        return;
    }

    if (currentViewMode === 'consolidated') {
        renderConsolidatedTableRows(tbody, dataset);
    } else {
        renderStreamTableRows(tbody, dataset);
    }
}

function _syncKinematicsTableWindowHeight() {
    if (typeof document === 'undefined') return;
    const scrollWrap = document.getElementById('kinematicsTableScrollWrap');
    const tbody = document.getElementById('kinematicsTableBody');
    if (!scrollWrap || !tbody) return;
    const candRows = tbody.querySelectorAll('tr[data-cand-row="1"]');
    if (!candidateBuyRowsEnabled || !candRows || candRows.length === 0) {
        scrollWrap.style.maxHeight = '';
        return;
    }
    const tableEl = typeof tbody.closest === 'function' ? tbody.closest('table') : null;
    const lastCandRow = candRows[candRows.length - 1];
    let targetPx = 0;
    if (tableEl && typeof tableEl.getBoundingClientRect === 'function' && lastCandRow && typeof lastCandRow.getBoundingClientRect === 'function') {
        const tableRect = tableEl.getBoundingClientRect();
        const lastRect = lastCandRow.getBoundingClientRect();
        if (tableRect && lastRect && tableRect.height > 0 && lastRect.height > 0) {
            targetPx = Math.ceil(lastRect.bottom - tableRect.top) + 14;
        }
    }
    if (targetPx <= 0) {
        const theadEl = tableEl && typeof tableEl.querySelector === 'function' ? tableEl.querySelector('thead') : null;
        let candHeightSum = (theadEl && theadEl.offsetHeight > 0) ? theadEl.offsetHeight : 0;
        let measuredCount = 0;
        candRows.forEach(row => {
            if (row && row.offsetHeight > 0) {
                candHeightSum += row.offsetHeight;
                measuredCount++;
            }
        });
        if (measuredCount === candRows.length && candHeightSum > 0) {
            targetPx = Math.ceil(candHeightSum) + 14;
        } else {
            const logRowCount = tbody.querySelectorAll('tr[data-cand-log="1"]').length;
            const symRowCount = Math.max(0, candRows.length - logRowCount);
            targetPx = 56 + symRowCount * 56 + logRowCount * 76 + 14;
        }
    }
    scrollWrap.style.maxHeight = `${Math.max(380, targetPx)}px`;
}

function _setTbodyHtmlPreservingScroll(tbody, html) {
    if (!tbody) return;
    if (tbody.dataset.lastHtml === html) {
        _syncKinematicsTableWindowHeight();
        if (typeof syncOpenFloatingActionMenuAfterRender === 'function') {
            syncOpenFloatingActionMenuAfterRender(tbody);
        }
        return;
    }
    const scroller = tbody.closest('.overflow-y-auto, .overflow-x-auto, .overflow-auto');
    const prevLeft = scroller ? scroller.scrollLeft : 0;
    const prevTop = scroller ? scroller.scrollTop : 0;
    if (typeof suppressActionMenuScrollClose === 'function') {
        suppressActionMenuScrollClose(120);
    }
    tbody.innerHTML = html;
    tbody.dataset.lastHtml = html;
    _syncCandidateBuyFlashAnimations(tbody);
    _syncKinematicsTableWindowHeight();
    if (typeof requestAnimationFrame === 'function') {
        requestAnimationFrame(() => {
            _syncKinematicsTableWindowHeight();
            if (typeof _openActionMenuId === 'string' && _openActionMenuId && typeof syncOpenFloatingActionMenuAfterRender === 'function') {
                syncOpenFloatingActionMenuAfterRender(tbody);
            }
        });
    }
    if (scroller && (scroller.scrollLeft !== prevLeft || scroller.scrollTop !== prevTop)) {
        if (scroller.scrollLeft !== prevLeft) scroller.scrollLeft = prevLeft;
        if (scroller.scrollTop !== prevTop) scroller.scrollTop = prevTop;
    }
    if (typeof syncOpenFloatingActionMenuAfterRender === 'function') {
        syncOpenFloatingActionMenuAfterRender(tbody);
    } else if (typeof _openActionMenuId === 'string' && _openActionMenuId && typeof _positionFloatingActionMenu === 'function') {
        const openMenu = document.getElementById(_openActionMenuId);
        if (openMenu && tbody.contains(openMenu)) {
            _positionFloatingActionMenu(openMenu);
        }
    }
}

function _buildKinematicsRowActionDropdown(symbol, menuId) {
    const safeSym = escSvg(symbol || '').replace(/'/g, '&#39;');
    const safeId = escSvg(menuId || '').replace(/'/g, '&#39;');
    const isOpen = (typeof _openActionMenuId === 'string' && _openActionMenuId === menuId);
    const isSqqqRow = typeof _isSqqqBuyerSymbol === 'function' && _isSqqqBuyerSymbol(symbol);
    const vizActionHtml = isSqqqRow
        ? `<button type="button" role="menuitem" onclick="event.stopPropagation(); closeAllActionMenus(); if (typeof openVisualizeSqqqModal === 'function') openVisualizeSqqqModal('${safeSym}')" class="w-full text-left px-3.5 py-2 text-violet-300 hover:bg-violet-600/20 hover:text-white flex items-center justify-between gap-2 transition cursor-pointer" title="Open Realtime Visualize SQQQ Panel for ${safeSym}">
                    <span class="flex items-center gap-2">
                        <svg class="w-3.5 h-3.5 shrink-0" fill="none" viewBox="0 0 24 24" stroke="currentColor"><path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M3 12h3l3-7 4 14 3-7h5" /></svg>
                        <span>Visualize SQQQ</span>
                    </span>
                    <span class="text-[10px] mono text-violet-400 shrink-0">live</span>
                </button>`
        : `<button type="button" role="menuitem" onclick="event.stopPropagation(); closeAllActionMenus(); if (typeof openVisualizeBuyModal === 'function') openVisualizeBuyModal('${safeSym}')" class="w-full text-left px-3.5 py-2 text-amber-300 hover:bg-amber-600/20 hover:text-white flex items-center justify-between gap-2 transition cursor-pointer" title="Visualize Buy Rules &amp; Proximity for ${safeSym}">
                    <span class="flex items-center gap-2">
                        <svg class="w-3.5 h-3.5 shrink-0" fill="none" viewBox="0 0 24 24" stroke="currentColor"><path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M3 12h3l3-7 4 14 3-7h5" /></svg>
                        <span>Visualize Buy</span>
                    </span>
                    <span class="text-[10px] mono text-slate-500 shrink-0">rules</span>
                </button>`;
    return `
        <div class="relative inline-block text-left shrink-0" data-action-menu-wrap="${safeId}" onclick="event.stopPropagation()">
            <button type="button" onclick="toggleActionMenu('${safeId}', event)" aria-haspopup="menu" aria-expanded="${isOpen ? 'true' : 'false'}" class="px-3.5 py-1.5 rounded-lg bg-slate-800 hover:bg-slate-700 text-slate-100 border border-slate-700 hover:border-cyan-500/50 text-xs font-semibold transition inline-flex items-center gap-2 whitespace-nowrap shadow-sm cursor-pointer">
                <svg class="w-3.5 h-3.5 text-cyan-400 shrink-0" fill="none" viewBox="0 0 24 24" stroke="currentColor"><path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M4 6h16M4 12h16M4 18h7" /></svg>
                <span>Actions</span>
                <span class="text-[10px] text-cyan-300">&#9662;</span>
            </button>
            <div id="${safeId}" data-action-menu data-action-menu-float="true" role="menu" class="${isOpen ? '' : 'hidden '}w-52 rounded-xl bg-slate-950 border border-slate-700/90 shadow-2xl shadow-black/80 py-1.5 z-[120] text-xs text-left">
                <button type="button" role="menuitem" onclick="event.stopPropagation(); closeAllActionMenus(); selectAndInspectSymbol('${safeSym}')" class="w-full text-left px-3.5 py-2 text-cyan-300 hover:bg-cyan-600/20 hover:text-white flex items-center justify-between gap-2 transition cursor-pointer">
                    <span class="flex items-center gap-2">
                        <svg class="w-3.5 h-3.5 shrink-0" fill="none" viewBox="0 0 24 24" stroke="currentColor"><path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M9 19v-6a2 2 0 00-2-2H5a2 2 0 00-2 2v6a2 2 0 002 2h2a2 2 0 002-2zm0 0V9a2 2 0 012-2h2a2 2 0 012 2v10m-6 0a2 2 0 002 2h2a2 2 0 002-2m0 0V5a2 2 0 012-2h2a2 2 0 012 2v14a2 2 0 01-2 2h-2a2 2 0 01-2-2z" /></svg>
                        <span>Inspect</span>
                    </span>
                    <span class="text-[10px] mono text-slate-500 shrink-0">chart</span>
                </button>
                ${vizActionHtml}
                <button type="button" role="menuitem" onclick="event.stopPropagation(); closeAllActionMenus(); toggleInjectModal('${safeSym}')" class="w-full text-left px-3.5 py-2 text-indigo-300 hover:bg-indigo-600/20 hover:text-white flex items-center justify-between gap-2 transition cursor-pointer" title="Inject Test Bar for ${safeSym}">
                    <span class="flex items-center gap-2">
                        <svg class="w-3.5 h-3.5 shrink-0" fill="none" viewBox="0 0 24 24" stroke="currentColor"><path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M12 4v16m8-8H4" /></svg>
                        <span>Inject Bar</span>
                    </span>
                    <span class="text-[10px] mono text-slate-500 shrink-0">manual</span>
                </button>
                <button type="button" role="menuitem" onclick="event.stopPropagation(); closeAllActionMenus(); openOptionLogsPanel('${safeSym}')" class="w-full text-left px-3.5 py-2 text-emerald-300 hover:bg-emerald-600/20 hover:text-white flex items-center justify-between gap-2 transition cursor-pointer" title="View Buy/Sell Decision Log for ${safeSym}">
                    <span class="flex items-center gap-2">
                        <svg class="w-3.5 h-3.5 shrink-0" fill="none" viewBox="0 0 24 24" stroke="currentColor"><path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M9 12h6m-6 4h6m2 5H7a2 2 0 01-2-2V5a2 2 0 012-2h5.586a1 1 0 01.707.293l5.414 5.414a1 1 0 01.293.707V19a2 2 0 01-2 2z" /></svg>
                        <span>Buy/Sell Log</span>
                    </span>
                    <span class="text-[10px] mono text-slate-500 shrink-0">audit</span>
                </button>
            </div>
        </div>
    `;
}

function _buildCandidateBuyDecisionRow(item) {
    if (!candidateBuyRowsEnabled || !_isRsiBuyCandidate(item)) return '';
    const sym = String(item.symbol || '').trim().toUpperCase();
    const safeSymAttr = escSvg(sym);
    const rsi = safeNum(item.rsi);
    const rsiLow = _getBuyRsiThreshold();
    const rawLogRec = latestBuyDecisionsBySymbol ? latestBuyDecisionsBySymbol[sym] : null;
    const logRec = (rawLogRec && (typeof rawLogRec.timestamp_epoch_ms !== 'number' || _isEpochFromToday(rawLogRec.timestamp_epoch_ms)))
        ? rawLogRec
        : null;
    const { tzAbbr: browserTzAbbr } = _getBrowserLocalTzInfo();

    const isSqqqCand = _isSqqqBuyerSymbol(sym) || (logRec && String(logRec.buyer_source || '').toUpperCase() === 'SQQQ_BUYER');
    const sourceLabel = isSqqqCand ? 'sqqq_buyer' : 'option_buyer';
    if (!logRec) {
        const msg = _candidateBuyLogsLoaded
            ? `No realtime ${sourceLabel} decision log recorded today for ${sym} (RSI ${rsi !== null ? rsi.toFixed(1) : '--'} <= ${rsiLow.toFixed(1)} — awaiting live evaluation)`
            : `Loading today's BUY decision log for ${sym} (RSI ${rsi !== null ? rsi.toFixed(1) : '--'} <= ${rsiLow.toFixed(1)})...`;
        return `
            <tr data-cand-row="1" data-cand-log="1" onclick="event.stopPropagation(); openOptionLogsPanel('${safeSymAttr}')" class="bg-slate-950/95 hover:bg-slate-900/95 border-l-2 border-l-cyan-400/75 border-b-2 border-b-slate-700/80 text-[11px] cursor-pointer transition" title="Click to open full Buy/Sell Decision Log for ${safeSymAttr}">
                <td colspan="10" class="px-4 py-2 pl-7">
                    <div class="flex flex-wrap items-center gap-2 mono rounded-lg px-3 py-1.5 bg-slate-900/85 border border-cyan-500/25 shadow-inner">
                        <span class="text-cyan-400 font-bold">&crarr;</span>
                        <span class="px-1.5 py-0.5 rounded border text-[9.5px] font-bold bg-cyan-500/15 text-cyan-300 border-cyan-500/35">CANDIDATE</span>
                        ${isSqqqCand ? `<span class="px-1.5 py-0.5 rounded border text-[9.5px] font-bold bg-violet-500/20 text-violet-300 border-violet-500/40">SQQQ BUYER</span>` : ''}
                        <span class="${_candidateBuyLogsLoaded ? 'text-slate-300' : 'temp-info-blink'}">${escSvg(msg)}</span>
                    </div>
                </td>
            </tr>
        `;
    }

    const dec = String(logRec.decision || logRec.event || 'INFO');
    const decUpper = dec.toUpperCase();
    let decCls = 'bg-slate-800 text-slate-300 border-slate-700';
    let rowBorderCls = 'border-l-cyan-400/75';
    let innerBoxCls = 'bg-slate-900/85 border-cyan-500/25';
    let flashCls = 'cand-buy-flash-cyan';
    if (decUpper.startsWith('PREVIEW_')) {
        decCls = 'bg-cyan-500/20 text-cyan-200 border-cyan-400/50';
        rowBorderCls = 'border-l-cyan-400/85';
        innerBoxCls = 'bg-cyan-950/35 border-cyan-500/35';
        flashCls = 'cand-buy-flash-cyan';
    } else if (decUpper.includes('QUALIFIED_SUBMITTED') || decUpper.includes('QUALIFIED_DRY_RUN') || decUpper.includes('ORDER_SUBMITTED') || decUpper.includes('DRY_RUN_ORDER') || decUpper.includes('SUBMITTED') || decUpper.includes('DRY_RUN')) {
        decCls = 'bg-emerald-500/20 text-emerald-300 border-emerald-500/45';
        rowBorderCls = 'border-l-emerald-400/85';
        innerBoxCls = 'bg-emerald-950/45 border-emerald-500/30';
        flashCls = 'cand-buy-flash-emerald';
    } else if (decUpper.includes('REJECTED') || decUpper.includes('FAILED')) {
        decCls = 'bg-rose-500/15 text-rose-300 border-rose-500/40';
        rowBorderCls = 'border-l-rose-400/80';
        innerBoxCls = 'bg-rose-950/35 border-rose-500/25';
        flashCls = 'cand-buy-flash-rose';
    } else if (decUpper.includes('HOLD') || decUpper.includes('WATCH') || decUpper.includes('SKIPPED') || decUpper.includes('CANCELED')) {
        decCls = 'bg-amber-500/15 text-amber-300 border-amber-500/40';
        rowBorderCls = 'border-l-amber-400/80';
        innerBoxCls = 'bg-amber-950/35 border-amber-500/25';
        flashCls = 'cand-buy-flash-amber';
    }
    const flashInfo = _candidateBuyFlashStateBySymbol[sym];
    const isFlashing = Boolean(flashInfo && Date.now() < flashInfo.untilMs);
    const activeFlashAttr = isFlashing ? ` data-cand-flash-sym="${safeSymAttr}"` : '';
    const activeFlashCls = isFlashing ? ` ${flashCls}` : '';
    const cadenceTag = String(logRec.cadence || '').trim().toLowerCase() === '15s'
        ? `<span class="px-1 py-0.5 rounded border text-[9px] font-bold bg-cyan-500/15 text-cyan-300 border-cyan-500/35 shrink-0" title="Intra-minute 15s candidate evaluation">15s</span>`
        : '';
    const sqqqSourceBadge = isSqqqCand
        ? `<span class="px-1.5 py-0.5 rounded border text-[9px] font-bold bg-violet-500/20 text-violet-300 border-violet-500/40 shrink-0" title="Evaluated by SQQQ Buyer (${escSvg(SQQQ_BUYER_TRACKING_SYMBOL)} &lt; 0)">SQQQ</span>`
        : '';

    const timeFmt = (typeof _formatDetailMiniLogTime === 'function')
        ? _formatDetailMiniLogTime(logRec)
        : { shortLabel: String(logRec.timestamp_short || '--'), title: String(logRec.timestamp || '') };
    const logRsi = logRec.rsi && logRec.rsi !== 'n/a' ? String(logRec.rsi) : '';
    const logV = logRec.v && logRec.v !== 'n/a' ? String(logRec.v) : '';
    const logA = logRec.a && logRec.a !== 'n/a' ? String(logRec.a) : '';
    const logPd = logRec.projected_delta && logRec.projected_delta !== 'n/a' ? String(logRec.projected_delta) : '';
    const contractTag = logRec.contract && logRec.contract !== 'n/a' && logRec.contract !== 'none' && logRec.contract !== sym
        ? `<span class="text-indigo-300 font-semibold">[${escSvg(logRec.contract)}]</span>`
        : '';
    const rawReasonText = String(logRec.reason || logRec.raw_message || logRec.event || '').trim();
    const reasonText = (typeof _formatReasonInBrowserTz === 'function')
        ? _formatReasonInBrowserTz(rawReasonText, logRec.timestamp_epoch_ms, browserTzAbbr)
        : rawReasonText;
    const metricBits = [
        logRsi ? `RSI ${logRsi}` : '',
        logV ? `v=${logV}` : '',
        logA ? `a=${logA}` : '',
        logPd ? `Proj &Delta;=${escSvg(logPd)}` : '',
    ].filter(Boolean);
    const metricsHtml = metricBits.length > 0
        ? `<span class="text-slate-300 shrink-0">(${metricBits.join(' &middot; ')})</span>`
        : '';

    return `
        <tr data-cand-row="1" data-cand-log="1" onclick="event.stopPropagation(); openOptionLogsPanel('${safeSymAttr}')" class="bg-slate-950/95 hover:bg-slate-900/95 border-l-2 ${rowBorderCls} border-b-2 border-b-slate-700/80 text-[11px] cursor-pointer transition" title="${escSvg(`${timeFmt.title} · BUY · ${dec}\n${reasonText || ''}`)}">
            <td colspan="10" class="px-4 py-2 pl-7">
                <div${activeFlashAttr} class="flex flex-wrap items-center gap-x-2 gap-y-1 mono leading-snug rounded-lg px-3 py-1.5 border ${innerBoxCls}${activeFlashCls} shadow-inner">
                    <span class="text-cyan-400 font-bold shrink-0">&crarr;</span>
                    <span class="px-1.5 py-0.5 rounded border text-[9.5px] font-bold bg-blue-500/15 text-blue-300 border-blue-500/30 shrink-0">BUY LOG</span>
                    ${sqqqSourceBadge}
                    <span class="text-slate-200 shrink-0 tabular-nums">${escSvg(timeFmt.shortLabel)}</span>
                    ${cadenceTag}
                    <span class="px-1.5 py-0.5 rounded border text-[9.5px] font-semibold shrink-0 ${decCls}">${escSvg(dec)}</span>
                    ${contractTag}
                    ${metricsHtml}
                    <span class="text-slate-100 break-words min-w-0">${escSvg(reasonText || '--')}</span>
                </div>
            </td>
        </tr>
    `;
}

function renderConsolidatedTableRows(tbody, symbolsList) {
    const html = symbolsList.map((item, idx) => {
        const rConf = REGIME_CONFIG[item.regime] || REGIME_CONFIG.neutral;
        const fConf = FORECAST_CONFIG[item.forecast_direction] || FORECAST_CONFIG.neutral;
        const priceFormatted = fmtPrice(item.close);
        const projPrice = safeNum(item.projected_price_next);
        const projPct = safeNum(item.projected_delta_pct);
        const projColor = projPct !== null ? (projPct > 0 ? 'text-emerald-300' : (projPct < 0 ? 'text-rose-300' : 'text-slate-300')) : 'text-slate-400';

        // Price velocity (prefer smoothed if present, else raw)
        const pv = safeNum(item.smoothed_velocity !== null && item.smoothed_velocity !== undefined ? item.smoothed_velocity : item.price_velocity);
        const pvPct = safeNum(item.price_velocity_pct);
        let pVelText = '--';
        let pVelColor = 'text-slate-400';
        if (pv !== null) {
            pVelText = `${fmtNum(pv, 2, '+')}${pvPct !== null ? ` (${fmtPct(pvPct, 2, '+')})` : ''}`;
            pVelColor = pv > 0 ? 'text-emerald-400' : (pv < 0 ? 'text-rose-400' : 'text-slate-400');
        }

        // Price Accel
        const pa = safeNum(item.smoothed_acceleration !== null && item.smoothed_acceleration !== undefined ? item.smoothed_acceleration : item.price_acceleration);
        const pAccelText = pa !== null ? fmtNum(pa, 2, '+') : '--';

        // RSI
        const rsi = safeNum(item.rsi);
        const rsiVal = rsi !== null ? rsi.toFixed(1) : '--';
        const rsiBarWidth = rsi !== null ? Math.min(100, Math.max(0, rsi)) : 50;
        let rsiBarColor = 'bg-indigo-500';
        if (rsi !== null) {
            if (rsi >= 70) rsiBarColor = 'bg-rose-500';
            else if (rsi <= 30) rsiBarColor = 'bg-emerald-500';
        }

        // RSI velocity & accel
        const rv = safeNum(item.rsi_velocity);
        const ra = safeNum(item.rsi_acceleration);
        const rvColor = rv !== null ? (rv > 0 ? 'text-emerald-400' : (rv < 0 ? 'text-rose-400' : 'text-slate-400')) : 'text-slate-400';

        const isExpanded = expandedSymbols.has(item.symbol);
        const isSelected = selectedSymbol === item.symbol;
        const hasCandRow = candidateBuyRowsEnabled && _isRsiBuyCandidate(item);
        const rowToneCls = isSelected
            ? 'bg-indigo-950/40'
            : (hasCandRow
                ? `${idx % 2 === 0 ? 'bg-slate-800/55' : 'bg-slate-800/35'} border-l-2 border-l-cyan-400/65`
                : (idx % 2 === 0 ? 'bg-slate-900/15' : 'bg-slate-800/30'));

        const totalProvs = item.configured_providers_count || item.providers_count;
        const hasTv = Array.isArray(item.providers) && item.providers.includes('TRADINGVIEW');
        const tvPill = hasTv
            ? `<span class="px-1 py-0.5 rounded text-[9px] mono font-bold bg-indigo-500/20 text-indigo-300 border border-indigo-500/30" title="TradingView feed active">TV</span>`
            : '';

        const candRowAttr = hasCandRow ? ' data-cand-row="1"' : '';
        let rowHtml = `
            <tr${candRowAttr} class="hover:bg-slate-800/60 transition cursor-pointer ${rowToneCls}" onclick="selectAndInspectSymbol('${item.symbol}')">
                <td class="px-4 py-2.5">
                    <div class="flex items-center gap-2">
                        <span class="font-bold text-white mono text-xs">${item.symbol}</span>
                        <button onclick="event.stopPropagation(); toggleExpandSymbol('${item.symbol}')" class="px-2 py-0.5 rounded bg-cyan-500/15 hover:bg-cyan-500/30 text-cyan-300 border border-cyan-500/35 text-[10px] font-semibold mono transition whitespace-nowrap cursor-pointer" title="Toggle provider feed breakdown">
                            ${item.providers_count}/${totalProvs} feeds ${isExpanded ? '▲' : '▼'}
                        </button>
                        ${tvPill}
                    </div>
                </td>
                <td class="px-4 py-2.5 text-right mono font-semibold text-slate-200">${priceFormatted}</td>
                <td class="px-4 py-2.5 text-right mono font-semibold ${projColor}">
                    ${projPrice !== null ? fmtPrice(projPrice) : '--'}
                    ${projPct !== null ? `<div class="text-[10px] opacity-80">${fmtPct(projPct, 2, '+')}</div>` : ''}
                </td>
                <td class="px-4 py-2.5 text-right mono font-semibold ${pVelColor}">${pVelText}</td>
                <td class="px-4 py-2.5 text-right mono text-slate-300">${pAccelText}</td>
                <td class="px-4 py-2.5">
                    <div class="flex items-center gap-2">
                        <span class="mono font-bold text-slate-200 w-9 text-right">${rsiVal}</span>
                        <div class="flex-1 h-1.5 bg-slate-800 rounded-full overflow-hidden min-w-[50px]">
                            <div class="h-full ${rsiBarColor} transition-all duration-300" style="width: ${rsiBarWidth}%"></div>
                        </div>
                    </div>
                </td>
                <td class="px-3 py-2.5 text-right mono font-semibold ${_rsi30ColorClass(item.rsi_30d)} rsi30-col" title="30-Day Daily RSI (${RSI_30D_ENABLED ? `buy gate requires &gt; ${RSI_30D_MIN.toFixed(1)}` : `monitor only; threshold when enabled &gt; ${RSI_30D_MIN.toFixed(1)}`})">${fmtNum(item.rsi_30d, 1)}</td>
                <td class="px-4 py-2.5 text-right mono">
                    <div class="font-semibold ${rvColor}">${rv !== null ? fmtNum(rv, 2, '+') + '/m' : '--'}</div>
                    <div class="text-[10px] text-slate-400">${ra !== null ? fmtNum(ra, 2, '+') + '/m²' : '--'}</div>
                </td>
                <td class="px-4 py-2.5">
                    <div class="space-y-0.5">
                        <span class="inline-flex items-center gap-1 px-2 py-0.5 rounded text-[10px] font-semibold border ${fConf.cls}">
                            ${fConf.label}
                        </span>
                        <div class="text-[10px] text-slate-400">${rConf.icon} ${rConf.label}</div>
                    </div>
                </td>
                <td class="px-4 py-2.5 text-center" onclick="event.stopPropagation()">
                    ${_buildKinematicsRowActionDropdown(item.symbol, `rowActionsMenu_cons_${String(item.symbol || '').replace(/[^A-Za-z0-9_-]/g, '_')}`)}
                </td>
            </tr>
        `;

        rowHtml += _buildCandidateBuyDecisionRow(item);

        // If expanded, show nested rows for each provider
        if (isExpanded && item.provider_entries) {
            item.provider_entries.forEach(sub => {
                const sFConf = FORECAST_CONFIG[sub.forecast_direction] || FORECAST_CONFIG.neutral;
                const sPv = safeNum(sub.price_velocity);
                const sRv = safeNum(sub.rsi_velocity);
                const sRa = safeNum(sub.rsi_acceleration);
                const isPlaceholder = sub.close === null && sub.rsi === null;
                rowHtml += `
                    <tr class="bg-slate-950/60 text-slate-400 text-[11px] ${isPlaceholder ? 'opacity-65' : ''}">
                        <td class="px-4 py-1.5 pl-8 mono text-slate-300">&bull; ${sub.provider}</td>
                        <td class="px-4 py-1.5 text-right mono">${fmtPrice(sub.close)}</td>
                        <td class="px-4 py-1.5 text-right mono">${fmtPrice(sub.projected_price_next)}</td>
                        <td class="px-4 py-1.5 text-right mono ${sPv > 0 ? 'text-emerald-400' : (sPv < 0 ? 'text-rose-400' : '')}">${fmtNum(sPv, 2, '+')}</td>
                        <td class="px-4 py-1.5 text-right mono">${fmtNum(sub.price_acceleration, 2, '+')}</td>
                        <td class="px-4 py-1.5 mono">${fmtNum(sub.rsi, 1)}</td>
                        <td class="px-3 py-1.5 text-right mono ${_rsi30ColorClass(sub.rsi_30d)} rsi30-col">${fmtNum(sub.rsi_30d, 1)}</td>
                        <td class="px-4 py-1.5 text-right mono">${fmtNum(sRv, 2, '+')} / ${fmtNum(sRa, 2, '+')}</td>
                        <td class="px-4 py-1.5"><span class="text-[10px] px-1.5 py-0.5 rounded border ${sFConf.cls}">${isPlaceholder ? (sub.trading_action || sFConf.label) : sFConf.label}</span></td>
                        <td class="px-4 py-1.5 text-center mono text-[10px]">${formatFeedStatusBadge(sub.feed_status, true)}</td>
                    </tr>
                `;
            });
        }

        return rowHtml;
    }).join('');
    _setTbodyHtmlPreservingScroll(tbody, html);
}

function renderStreamTableRows(tbody, streamList) {
    const seenMenuIds = Object.create(null);
    const html = streamList.map((inst, idx) => {
        const fConf = FORECAST_CONFIG[inst.forecast_direction] || FORECAST_CONFIG.neutral;
        const pv = safeNum(inst.price_velocity);
        const rv = safeNum(inst.rsi_velocity);
        const ra = safeNum(inst.rsi_acceleration);
        const rsi = safeNum(inst.rsi);
        const isSelected = selectedSymbol === inst.symbol;
        const hasCandRow = candidateBuyRowsEnabled && _isRsiBuyCandidate(inst);
        const rowToneCls = isSelected
            ? 'bg-indigo-950/40'
            : (hasCandRow
                ? `${idx % 2 === 0 ? 'bg-slate-800/55' : 'bg-slate-800/35'} border-l-2 border-l-cyan-400/65`
                : (idx % 2 === 0 ? 'bg-slate-900/15' : 'bg-slate-800/30'));
        const baseMenuId = `rowActionsMenu_stream_${String(inst.provider || '').replace(/[^A-Za-z0-9_-]/g, '_')}_${String(inst.symbol || '').replace(/[^A-Za-z0-9_-]/g, '_')}`;
        const dupCount = (seenMenuIds[baseMenuId] || 0) + 1;
        seenMenuIds[baseMenuId] = dupCount;
        const streamMenuId = dupCount > 1 ? `${baseMenuId}_${dupCount}` : baseMenuId;

        const candRowAttr = hasCandRow ? ' data-cand-row="1"' : '';
        return `
            <tr${candRowAttr} class="hover:bg-slate-800/60 transition cursor-pointer ${rowToneCls}" onclick="selectAndInspectSymbol('${inst.symbol}')">
                <td class="px-4 py-2.5">
                    <div class="font-bold text-white mono">${inst.symbol}</div>
                    <div class="text-[10px] text-slate-500 uppercase">${inst.provider}</div>
                </td>
                <td class="px-4 py-2.5 text-right mono font-semibold text-slate-200">${fmtPrice(inst.close)}</td>
                <td class="px-4 py-2.5 text-right mono text-slate-200">${fmtPrice(inst.projected_price_next)}</td>
                <td class="px-4 py-2.5 text-right mono font-semibold ${pv > 0 ? 'text-emerald-400' : (pv < 0 ? 'text-rose-400' : 'text-slate-400')}">${fmtNum(pv, 2, '+')}</td>
                <td class="px-4 py-2.5 text-right mono text-slate-300">${fmtNum(inst.price_acceleration, 2, '+')}</td>
                <td class="px-4 py-2.5 mono font-semibold text-slate-200">${fmtNum(rsi, 1)}</td>
                <td class="px-3 py-2.5 text-right mono font-semibold ${_rsi30ColorClass(inst.rsi_30d)} rsi30-col">${fmtNum(inst.rsi_30d, 1)}</td>
                <td class="px-4 py-2.5 text-right mono">${fmtNum(rv, 2, '+')} / ${fmtNum(ra, 2, '+')}</td>
                <td class="px-4 py-2.5">
                    <span class="inline-flex items-center px-2 py-0.5 rounded text-[10px] font-semibold border ${fConf.cls}">${fConf.label}</span>
                </td>
                <td class="px-4 py-2.5 text-center" onclick="event.stopPropagation()">
                    ${_buildKinematicsRowActionDropdown(inst.symbol, streamMenuId)}
                </td>
            </tr>
            ${_buildCandidateBuyDecisionRow(inst)}
        `;
    }).join('');
    _setTbodyHtmlPreservingScroll(tbody, html);
}


// =========================================================================================
// BOTTOM PORTION: ALWAYS RENDERS WITH OR WITHOUT A SYMBOL
// =========================================================================================
function renderSymbolDeepDive() {
    if (!latestData) return;
    const consolidated = latestData.consolidated_symbols || [];
    if (consolidated.length === 0) return;

    // If no symbol selected, prefer first symbol reporting TradingView (or highest feed count)
    if (!selectedSymbol) {
        const withTv = consolidated.find(s => Array.isArray(s.providers) && s.providers.includes('TRADINGVIEW'));
        selectedSymbol = (withTv || consolidated[0]).symbol;
    }

    // Find data for selected symbol
    let symbolData = consolidated.find(s => s.symbol === selectedSymbol);
    if (!symbolData && consolidated.length > 0) {
        // If typed search doesn't match exact symbol, find first partial match
        symbolData = consolidated.find(s => s.symbol.startsWith(selectedSymbol)) || consolidated[0];
    }

    const sym = symbolData.symbol;
    const regime = getRegime(symbolData);
    const rConf = REGIME_CONFIG[regime] || REGIME_CONFIG.neutral;
    const fConf = FORECAST_CONFIG[symbolData.forecast_direction] || FORECAST_CONFIG.neutral;

    // Update Header Elements in Deep-Dive Panel
    document.getElementById('detailSymbolBadge').textContent = sym;
    document.getElementById('detailSymbolTitle').textContent = `${sym} Multi-Stream Kinematics Analysis`;
    const totalProvs = symbolData.configured_providers_count || symbolData.providers_count;
    const subRsi30Part = ` • 30D RSI ${fmtNum(symbolData.rsi_30d, 1)}`;
    const subTickPart = (window._trackerUpdateCadence === '5s' && symbolData.has_live_tick && symbolData.latest_tick_time_utc)
        ? ` • Tick ${fmtTzClock(symbolData.latest_tick_time_utc, { second: '2-digit' })} ${displayTzAbbr}`
        : '';
    document.getElementById('detailSymbolSubtitle').textContent = `Synthesized consensus across ${symbolData.providers_count}/${totalProvs} reporting feeds (${(symbolData.providers || []).join(', ') || 'none'}) • Close ${fmtPrice(symbolData.close)} • RSI ${fmtNum(symbolData.rsi, 1)}${subRsi30Part}${subTickPart}`;
    
    const badgeEl = document.getElementById('detailRegimeBadge');
    badgeEl.className = `text-[10px] px-2 py-0.5 rounded-full font-semibold border ${rConf.badgeClass}`;
    badgeEl.innerHTML = `${rConf.icon} ${rConf.label}`;

    // Next-step projection & forecast cards
    const scfg = latestData.smooth_config || {};
    const is5sMode = window._trackerUpdateCadence === '5s';
    const smoothLabel = (scfg.method || 'hma').toUpperCase() + `(${scfg.period || 14}) ` + (is5sMode ? '· 5s Live' : 'Synced');
    const smoothTagEl = document.getElementById('detailSmoothTag');
    smoothTagEl.textContent = smoothLabel;
    smoothTagEl.className = is5sMode ? 'text-[10px] mono text-cyan-300 font-semibold' : 'text-[10px] mono text-indigo-300';
    document.getElementById('detailProjectedPrice').textContent = fmtPrice(symbolData.projected_price_next);
    const pDeltaPct = safeNum(symbolData.projected_delta_pct);
    const deltaEl = document.getElementById('detailProjectedDelta');
    deltaEl.textContent = pDeltaPct !== null ? `${fmtNum(symbolData.projected_delta, 2, '+')} (${fmtPct(pDeltaPct, 2, '+')})` : '--';
    deltaEl.className = `text-sm font-bold mono mt-0.5 ${pDeltaPct > 0 ? 'text-emerald-400' : (pDeltaPct < 0 ? 'text-rose-400' : 'text-slate-300')}`;
    document.getElementById('detailRsiZone').textContent = (symbolData.rsi_zone || 'unknown').replace('_', ' ');
    const detRsi30El = document.getElementById('detailRsi30Val');
    if (detRsi30El) {
        const dR30 = safeNum(symbolData.rsi_30d);
        detRsi30El.textContent = dR30 !== null
            ? (RSI_30D_ENABLED ? `${dR30.toFixed(2)} ${dR30 > RSI_30D_MIN ? '✓' : '✕'}` : dR30.toFixed(2))
            : '--';
        detRsi30El.className = `mono font-semibold ${_rsi30ColorClass(dR30)}`;
    }
    document.getElementById('detailCrossoverSignal').textContent = (symbolData.crossover_signal || 'none').replace('_', ' ');
    document.getElementById('detailTradingAction').textContent = symbolData.trading_action || fConf.label;
    const detailLogBtn = document.getElementById('btnDetailBuySellLog');
    if (detailLogBtn) {
        detailLogBtn.textContent = `Buy/Sell Log · ${sym}`;
        detailLogBtn.setAttribute('onclick', `openOptionLogsPanel('${escSvg(sym)}')`);
    }
    _syncInspectorBuyNowButton(sym, symbolData);
    _renderInspectorBuyNowBanner();

    ensureDeepHistoryForSymbol(sym, Number(symbolData.history_total_bars || 0));
    const deepCached = window._cxHistoryCache[sym];
    const mergedHistory = _mergeCxHistorySeries(
        deepCached ? deepCached.points : [],
        symbolData.history_window || []
    );
    const mergedCancelEvents = _mergeCxTradeEvents(
        deepCached ? deepCached.cancelEvents : [],
        symbolData.cancel_events || []
    );
    const unfilledCanceledOids = new Set();
    mergedCancelEvents.forEach(ev => {
        if (!ev || !ev.order_id) return;
        const fq = Number(ev.filled_qty || 0);
        if (!ev.partial_fill && !(fq > 0)) {
            unfilledCanceledOids.add(String(ev.order_id).trim());
        }
    });
    const mergedBuyEvents = _mergeCxTradeEvents(
        deepCached ? deepCached.buyEvents : [],
        symbolData.buy_events || []
    );
    const mergedSellEvents = _mergeCxTradeEvents(
        deepCached ? deepCached.sellEvents : [],
        symbolData.sell_events || []
    ).filter(ev => !(ev && ev.order_id && unfilledCanceledOids.has(String(ev.order_id).trim())));

    renderCrossoverChart(
        document.getElementById('detailCrossoverChart'),
        mergedHistory,
        safeNum(symbolData.projected_price_next),
        mergedBuyEvents,
        mergedSellEvents,
        false,
        mergedCancelEvents
    );

    syncDetailBuySellMiniLogWithChart(sym, mergedHistory);

    // Diagnosis sentence
    const rv = safeNum(symbolData.rsi_velocity);
    const ra = safeNum(symbolData.rsi_acceleration);
    let diag = `${rConf.desc}. `;
    if (symbolData.projected_price_next !== null && symbolData.projected_price_next !== undefined) {
        diag += `Projected next close P̂ = ${fmtPrice(symbolData.projected_price_next)}. `;
    }
    if (rv !== null) {
        diag += `RSI velocity is ${fmtNum(rv, 2, '+')}/m. `;
    }
    if (ra !== null) {
        diag += `Acceleration is ${fmtNum(ra, 2, '+')}/m² (${ra > 0 ? 'accelerating upward' : 'decelerating / slowing'}).`;
    }
    const diagEl = document.getElementById('detailDiagnosisText');
    if (diagEl) {
        diagEl.classList.remove('temp-info-blink');
        diagEl.textContent = diag;
    }

    // Render Providers Comparison Table
    const tbody = document.getElementById('detailProvidersTableBody');
    const entries = symbolData.provider_entries || [];

    if (entries.length === 0) {
        _setTbodyHtmlPreservingScroll(tbody, `<tr><td colspan="10" class="px-3.5 py-4 text-center text-slate-500">No active streams for ${sym}</td></tr>`);
        return;
    }

    const detailRowsHtml = entries.map(e => {
        const pFConf = FORECAST_CONFIG[e.forecast_direction] || FORECAST_CONFIG.neutral;
        const pRsi = safeNum(e.rsi);
        const pRsi30 = safeNum(e.rsi_30d);
        const pRv = safeNum(e.rsi_velocity);
        const pRa = safeNum(e.rsi_acceleration);
        const isPlaceholder = e.close === null && e.rsi === null;
        const actionLabel = isPlaceholder ? (e.trading_action || pFConf.label) : pFConf.label;

        return `
            <tr class="hover:bg-slate-900/60 transition ${isPlaceholder ? 'opacity-65' : ''}">
                <td class="px-3.5 py-2 font-bold text-white">${e.provider}</td>
                <td class="px-3.5 py-2 text-right text-slate-200">${fmtPrice(e.close)}</td>
                <td class="px-3.5 py-2 text-right text-slate-200">${fmtPrice(e.projected_price_next)}</td>
                <td class="px-3.5 py-2 text-right ${safeNum(e.price_velocity) > 0 ? 'text-emerald-400' : (safeNum(e.price_velocity) < 0 ? 'text-rose-400' : 'text-slate-400')}">${fmtNum(e.price_velocity, 2, '+')}</td>
                <td class="px-3.5 py-2 text-right text-slate-300">${fmtNum(e.price_acceleration, 2, '+')}</td>
                <td class="px-3.5 py-2 text-right text-slate-200">${fmtNum(pRsi, 1)}</td>
                <td class="px-3.5 py-2 text-right font-semibold ${_rsi30ColorClass(pRsi30)} rsi30-col">${fmtNum(pRsi30, 1)}</td>
                <td class="px-3.5 py-2 text-right">${fmtNum(pRv, 2, '+')} / ${fmtNum(pRa, 2, '+')}</td>
                <td class="px-3.5 py-2">
                    <span class="text-[10px] px-2 py-0.5 rounded border ${pFConf.cls}">
                        ${actionLabel}
                    </span>
                </td>
                <td class="px-3.5 py-2 text-center">${formatFeedStatusBadge(e.feed_status)}</td>
            </tr>
        `;
    }).join('');
    _setTbodyHtmlPreservingScroll(tbody, detailRowsHtml);

    const tvBanner = document.getElementById('detailTvDiagnosticBanner');
    if (tvBanner) {
        const tvEntry = entries.find(e => e.provider === 'TRADINGVIEW');
        const tvCov = (latestData.provider_coverage || {}).TRADINGVIEW;
        if (tvEntry && tvEntry.feed_status === 'AWAITING_WEBHOOK' && tvCov) {
            const repSyms = tvCov.reporting_symbols || [];
            const reqTotal = tvCov.requests_total ?? 0;
            const evQueued = tvCov.events_queued ?? 0;
            const skipped = tvCov.last_skipped_symbols || [];
            const lastErr = tvCov.last_error;

            document.getElementById('detailTvDiagTitle').textContent =
                repSyms.length > 0
                    ? `TradingView Active for ${repSyms.length}/${tvCov.configured_count} Symbols — ${sym} Not Included in Webhooks`
                    : `TradingView Webhook Listener Waiting (${reqTotal} POSTs / ${evQueued} events)`;

            let msg = '';
            if (repSyms.length > 0) {
                msg = `TradingView has delivered webhooks for ${repSyms.join(', ')} (${evQueued} events queued), but 0 webhooks for ${sym}. Verify ${sym} is enabled in your Pine Script slots, your Watchlist, and that RSI filter mode isn't skipping neutral bars.`;
            } else if (skipped.length > 0) {
                msg = `Incoming webhooks were skipped because tickers [${skipped.join(', ')}] do not match [symbols] target_symbols in parms.ini.`;
            } else if (lastErr) {
                msg = `Last webhook validation error: ${lastErr}`;
            } else {
                msg = `Webhook endpoint /webhook is listening, and no webhook has arrived for ${sym} yet.`;
            }
            document.getElementById('detailTvDiagBody').textContent = msg;

            const quickBox = document.getElementById('detailTvQuickSwitch');
            if (quickBox) {
                quickBox.innerHTML = repSyms.slice(0, 6).map(rs =>
                    `<button onclick="selectAndInspectSymbol('${rs}')" class="px-2 py-0.5 rounded bg-cyan-500/15 hover:bg-cyan-500/30 text-cyan-300 border border-cyan-500/35 text-[10px] font-semibold mono transition whitespace-nowrap cursor-pointer">Inspect ${rs}</button>`
                ).join('');
            }
            tvBanner.classList.remove('hidden');
        } else {
            tvBanner.classList.add('hidden');
        }
    }
}

const DETAIL_MINI_LOG_LIMIT = 5;
const DETAIL_MINI_LOG_POLL_MS = 5000;
let _detailMiniLogSymbol = '';
let _detailMiniLogTodayOnly = true;
let _detailMiniLogReqSeq = 0;
let _detailMiniLogInFlight = false;
let _detailMiniLogLastFetchMs = 0;
let _detailMiniLogLastBarKey = '';
let _detailMiniLogFollowupTimer = null;

function setDetailMiniLogScope(todayOnly) {
    _detailMiniLogTodayOnly = !!todayOnly;
    const btnToday = document.getElementById('btnDetailMiniLogToday');
    const btnAll = document.getElementById('btnDetailMiniLogAll');
    const actCls = 'px-1.5 py-0.5 rounded bg-cyan-500/20 text-cyan-200 font-semibold transition cursor-pointer';
    const idleCls = 'px-1.5 py-0.5 rounded text-slate-400 hover:text-white transition cursor-pointer';
    if (btnToday) btnToday.className = _detailMiniLogTodayOnly ? actCls : idleCls;
    if (btnAll) btnAll.className = !_detailMiniLogTodayOnly ? actCls : idleCls;
    refreshDetailBuySellMiniLog(true);
}

function _formatDetailMiniLogTime(entry) {
    const epMs = entry && typeof entry.timestamp_epoch_ms === 'number' && Number.isFinite(entry.timestamp_epoch_ms) && entry.timestamp_epoch_ms > 0
        ? entry.timestamp_epoch_ms
        : null;
    if (epMs === null) {
        const fb = (entry && (entry.timestamp_short || entry.timestamp)) || '--';
        return { shortLabel: fb, title: (entry && entry.timestamp) || fb };
    }
    const d = new Date(epMs);
    const now = new Date();
    const pad2 = (n) => String(n).padStart(2, '0');
    const clock = `${pad2(d.getHours())}:${pad2(d.getMinutes())}:${pad2(d.getSeconds())}`;
    const sameDay = d.getFullYear() === now.getFullYear() && d.getMonth() === now.getMonth() && d.getDate() === now.getDate();
    const datePrefix = `${pad2(d.getMonth() + 1)}-${pad2(d.getDate())}`;
    const { tzName, tzAbbr } = _getBrowserLocalTzInfo();
    return {
        shortLabel: sameDay ? clock : `${datePrefix} ${pad2(d.getHours())}:${pad2(d.getMinutes())}`,
        title: `${d.getFullYear()}-${datePrefix} ${clock} ${tzAbbr} (${tzName})`,
    };
}

function renderDetailBuySellMiniLog(sym, entries, counts = null, statusMessage = null) {
    const titleEl = document.getElementById('detailBuySellMiniTitle');
    const metaEl = document.getElementById('detailBuySellMiniMeta');
    const listEl = document.getElementById('detailBuySellMiniList');
    const timeTh = document.getElementById('detailBuySellMiniTimeTh');
    if (!listEl) return;

    const { tzName: browserTzName, tzAbbr: browserTzAbbr } = _getBrowserLocalTzInfo();
    if (timeTh) {
        timeTh.textContent = `Time (${browserTzAbbr})`;
        timeTh.title = `Timestamps displayed in browser timezone: ${browserTzName}`;
    }

    const cleanSym = String(sym || '').trim().toUpperCase();
    if (titleEl) {
        titleEl.textContent = cleanSym ? `Recent Buy/Sell Log · ${cleanSym}` : 'Recent Buy/Sell Log';
    }

    if (statusMessage) {
        if (metaEl) metaEl.textContent = '...';
        const isTempLoading = /^(loading|fetching|scanning|checking|retrieving)/i.test(String(statusMessage).trim());
        const msgHtml = `<tr><td colspan="8" class="px-3 py-3 text-center ${isTempLoading ? 'temp-info-blink' : 'text-slate-500'}">${escSvg(statusMessage)}</td></tr>`;
        if (listEl.dataset.lastHtml !== msgHtml) {
            listEl.innerHTML = msgHtml;
            listEl.dataset.lastHtml = msgHtml;
        }
        return;
    }

    const rawRows = Array.isArray(entries) ? entries : [];
    const scopedRows = _detailMiniLogTodayOnly
        ? rawRows.filter((e) => typeof e.timestamp_epoch_ms !== 'number' || _isEpochFromToday(e.timestamp_epoch_ms))
        : rawRows;
    const rows = scopedRows.slice(0, DETAIL_MINI_LOG_LIMIT);
    const totalMatched = (_detailMiniLogTodayOnly && scopedRows.length !== rawRows.length)
        ? scopedRows.length
        : (counts && typeof counts.matched === 'number' ? counts.matched : rows.length);
    if (metaEl) {
        const scopeSuffix = _detailMiniLogTodayOnly ? 'Today' : 'All';
        if (rows.length === 0) {
            metaEl.textContent = `0 entries (${scopeSuffix})`;
            metaEl.title = `No buy/sell analysis entries recorded in ${scopeSuffix.toLowerCase()} scope for ${cleanSym || 'selected symbol'}`;
        } else {
            metaEl.textContent = totalMatched > rows.length ? `Latest ${rows.length} of ${totalMatched} (${scopeSuffix})` : `Latest ${rows.length} (${scopeSuffix})`;
            metaEl.title = `Showing newest ${rows.length} of ${totalMatched} buy/sell log entries for ${cleanSym} (${browserTzAbbr})`;
        }
    }

    if (rows.length === 0) {
        const emptyHint = _detailMiniLogTodayOnly
            ? `No buy/sell log entries today for <span class="text-slate-300 font-semibold">${escSvg(cleanSym || '--')}</span> — click <button type="button" onclick="setDetailMiniLogScope(false)" class="text-cyan-300 underline hover:text-cyan-200 cursor-pointer">All</button> to scan older log files.`
            : `No buy/sell log entries for <span class="text-slate-300 font-semibold">${escSvg(cleanSym || '--')}</span> yet.`;
        const emptyHtml = `<tr><td colspan="8" class="px-3 py-3 text-center text-slate-500">${emptyHint}</td></tr>`;
        if (listEl.dataset.lastHtml !== emptyHtml) {
            listEl.innerHTML = emptyHtml;
            listEl.dataset.lastHtml = emptyHtml;
        }
        return;
    }

    const safeSymAttr = escSvg(cleanSym);
    const nextHtml = rows.map((e) => {
        const isBuy = e.stream === 'BUY';
        const streamCls = isBuy
            ? 'bg-blue-500/15 text-blue-300 border-blue-500/30'
            : 'bg-amber-500/15 text-amber-300 border-amber-500/30';
        const dec = String(e.decision || e.event || 'INFO');
        const decUpper = dec.toUpperCase();
        let decCls = 'bg-slate-800 text-slate-300 border-slate-700';
        if (decUpper.includes('QUALIFIED_SUBMITTED') || decUpper.includes('QUALIFIED_DRY_RUN') || decUpper.includes('SUBMITTED') || decUpper.includes('DRY_RUN')) {
            decCls = 'bg-emerald-500/15 text-emerald-300 border-emerald-500/40';
        } else if (decUpper.includes('REJECTED') || decUpper.includes('FAILED')) {
            decCls = 'bg-rose-500/15 text-rose-300 border-rose-500/40';
        } else if (decUpper.includes('HOLD') || decUpper.includes('WATCH') || decUpper.includes('SKIPPED') || decUpper.includes('CANCELED')) {
            decCls = 'bg-amber-500/15 text-amber-300 border-amber-500/40';
        }

        const timeFmt = _formatDetailMiniLogTime(e);
        const rsiVal = e.rsi && e.rsi !== 'n/a' ? String(e.rsi) : '--';
        const rsi30Val = e.rsi_30d && e.rsi_30d !== 'n/a' ? String(e.rsi_30d) : '--';
        const vVal = e.v && e.v !== 'n/a' ? String(e.v) : '--';
        const aVal = e.a && e.a !== 'n/a' ? String(e.a) : '--';
        const vCls = vVal.startsWith('+') ? 'text-emerald-300' : (vVal.startsWith('-') ? 'text-rose-300' : 'text-slate-400');
        const pdVal = e.projected_delta && e.projected_delta !== 'n/a' ? String(e.projected_delta) : '--';
        const pdCls = pdVal.startsWith('+') ? 'text-emerald-300' : (pdVal.startsWith('-') ? 'text-rose-300' : 'text-slate-400');
        const pnlVal = e.pnl_pct && e.pnl_pct !== 'n/a' ? String(e.pnl_pct) : '--';
        const pnlCls = pnlVal.startsWith('+') ? 'text-emerald-400' : (pnlVal.startsWith('-') ? 'text-rose-400' : 'text-slate-400');
        const contractTag = e.contract && e.contract !== 'n/a' && e.contract !== 'none' && e.contract !== cleanSym
            ? `<span class="text-indigo-300 mr-1.5">[${escSvg(e.contract)}]</span>`
            : '';
        const sellPnlTag = (!isBuy && pnlVal !== '--')
            ? `<span class="font-semibold ${pnlCls} mr-1.5">(${escSvg(pnlVal)})</span>`
            : '';

        const rawReasonText = String(e.reason || e.raw_message || e.event || '').trim();
        const reasonText = _formatReasonInBrowserTz(rawReasonText, e.timestamp_epoch_ms, browserTzAbbr);
        const tooltipParts = [
            `${timeFmt.title} · ${isBuy ? 'BUY' : 'SELL'} · ${dec}`,
            e.contract && e.contract !== 'n/a' && e.contract !== 'none' ? `Contract: ${e.contract}` : '',
            e.provider && e.provider !== 'none' ? `Provider: ${e.provider}` : '',
            rsiVal !== '--' ? `RSI: ${rsiVal}${rsi30Val !== '--' ? ` | 30D: ${rsi30Val}` : ''}` : '',
            vVal !== '--' ? `v=${vVal} a=${aVal}` : '',
            pdVal !== '--' ? `Proj Δ: ${pdVal}` : '',
            pnlVal !== '--' ? `P/L: ${pnlVal}` : '',
            reasonText ? `Reason: ${reasonText}` : '',
        ].filter(Boolean);
        const openCall = _detailMiniLogTodayOnly
            ? `openOptionLogsPanel('${safeSymAttr}')`
            : `openOptionLogsPanel('${safeSymAttr}', { startFilter: '', stopFilter: '', resetFilters: false })`;

        return `
            <tr onclick="${openCall}" title="${escSvg(tooltipParts.join('\n'))}" class="hover:bg-slate-900/70 cursor-pointer transition align-top">
                <td class="px-3 py-1.5 text-slate-300 whitespace-nowrap">${escSvg(timeFmt.shortLabel)}</td>
                <td class="px-2 py-1.5 whitespace-nowrap"><span class="px-1.5 py-0.5 rounded border text-[9.5px] font-bold ${streamCls}">${isBuy ? 'BUY' : 'SELL'}</span></td>
                <td class="px-2 py-1.5 whitespace-nowrap"><span class="inline-block px-1.5 py-0.5 rounded border text-[9.5px] font-semibold ${decCls}">${escSvg(dec)}</span></td>
                <td class="px-2 py-1.5 text-right text-slate-200 whitespace-nowrap">${escSvg(rsiVal)}</td>
                <td class="px-2 py-1.5 text-right font-semibold ${_rsi30ColorClass(e.rsi_30d)} whitespace-nowrap rsi30-col">${escSvg(rsi30Val)}</td>
                <td class="px-2 py-1.5 text-right whitespace-nowrap"><span class="${vCls}">${escSvg(vVal)}</span> <span class="text-slate-500">/</span> <span class="text-slate-300">${escSvg(aVal)}</span></td>
                <td class="px-2 py-1.5 text-right font-semibold ${pdCls} whitespace-nowrap">${escSvg(pdVal)}</td>
                <td class="px-3 py-1.5 text-slate-300 break-words">${contractTag}${sellPnlTag}${escSvg(reasonText || '--')}</td>
            </tr>
        `;
    }).join('');

    if (listEl.dataset.lastHtml !== nextHtml) {
        listEl.innerHTML = nextHtml;
        listEl.dataset.lastHtml = nextHtml;
    }
}

function syncDetailBuySellMiniLogWithChart(sym, mergedHistory) {
    const cleanSym = String(sym || '').trim().toUpperCase();
    if (!cleanSym) return;
    const lastPt = Array.isArray(mergedHistory) && mergedHistory.length > 0
        ? mergedHistory[mergedHistory.length - 1]
        : null;
    const barKey = lastPt ? `${mergedHistory.length}|${lastPt.ts || lastPt.minute || ''}` : '';

    if (cleanSym !== _detailMiniLogSymbol) {
        _detailMiniLogLastBarKey = barKey;
        if (_detailMiniLogFollowupTimer) {
            clearTimeout(_detailMiniLogFollowupTimer);
            _detailMiniLogFollowupTimer = null;
        }
        refreshDetailBuySellMiniLog(true, cleanSym);
        return;
    }

    if (barKey && barKey !== _detailMiniLogLastBarKey) {
        _detailMiniLogLastBarKey = barKey;
        refreshDetailBuySellMiniLog(true, cleanSym);
        // Follow up briefly after minute finalization so buy/sell log writes that complete
        // right after the bar summary appear immediately alongside the updated chart.
        if (_detailMiniLogFollowupTimer) clearTimeout(_detailMiniLogFollowupTimer);
        _detailMiniLogFollowupTimer = setTimeout(() => {
            _detailMiniLogFollowupTimer = null;
            if (String(selectedSymbol || '').trim().toUpperCase() === cleanSym) {
                refreshDetailBuySellMiniLog(true, cleanSym);
            }
        }, 2500);
    }
}

async function refreshDetailBuySellMiniLog(force = false, symOverride = null) {
    if (_idleRedirecting) return;
    const sym = String(symOverride || selectedSymbol || '').trim().toUpperCase();
    if (!sym) {
        renderDetailBuySellMiniLog('', [], null, 'Select a symbol to inspect logs.');
        return;
    }

    const symChanged = sym !== _detailMiniLogSymbol;
    if (symChanged) {
        _detailMiniLogSymbol = sym;
        _detailMiniLogInFlight = false;
        _detailMiniLogLastFetchMs = 0;
        renderDetailBuySellMiniLog(sym, [], null, `Loading ${sym} buy/sell logs...`);
    }

    const now = Date.now();
    if (!force && !symChanged) {
        if (_detailMiniLogInFlight || (now - _detailMiniLogLastFetchMs) < DETAIL_MINI_LOG_POLL_MS) {
            return;
        }
    }

    const seq = ++_detailMiniLogReqSeq;
    _detailMiniLogInFlight = true;
    try {
        const params = new URLSearchParams();
        params.set('exact_symbol', sym);
        params.set('limit', String(DETAIL_MINI_LOG_LIMIT));
        params.set('limit_per_file', '50000');
        if (_detailMiniLogTodayOnly) {
            const todayMidnight = new Date();
            todayMidnight.setHours(0, 0, 0, 0);
            params.set('start_ms', String(todayMidnight.getTime()));
        }
        params.set('_ts', String(Date.now()));
        const res = await _fetchWithTimeout(`/api/option-logs?${params.toString()}`, { cache: 'no-store' }, 10000);
        if (_idleRedirecting || seq !== _detailMiniLogReqSeq) return;
        if (String(selectedSymbol || '').trim().toUpperCase() !== sym) return;
        if (!res || !res.ok) return;
        const data = await res.json();
        if (_idleRedirecting || seq !== _detailMiniLogReqSeq) return;
        if (String(selectedSymbol || '').trim().toUpperCase() !== sym) return;
        if (data && data.status === 'ok') {
            _detailMiniLogLastFetchMs = Date.now();
            renderDetailBuySellMiniLog(sym, data.entries || [], data.counts || null);
        }
    } catch (_) {
        // Keep last rendered entries visible on transient poll errors
    } finally {
        if (seq === _detailMiniLogReqSeq) {
            _detailMiniLogInFlight = false;
        }
    }
}

async function fetchMinuteSummaries() {
    if (_idleRedirecting || _fetchSummariesInFlight) return;
    _fetchSummariesInFlight = true;
    const container = document.getElementById('summariesContainer');
    try {
        const res = await _fetchWithTimeout('/api/minute-summaries', { cache: 'no-store' }, 12000);
        if (_idleRedirecting || !res || !res.ok) return;
        const data = await res.json();
        if (!data || !data.summaries || data.summaries.length === 0) {
            const emptyHtml = `
                <div class="p-4 rounded-xl bg-slate-950/50 border border-slate-800/80 text-center text-slate-400 text-xs space-y-1.5">
                    <div class="font-semibold temp-info-blink">Awaiting Minute Finalization</div>
                    <p class="text-[11px] text-slate-500">
                        Summaries emit to <code class="mono text-indigo-300">minute-summary-${document.getElementById('runIdBadge').textContent}.jsonl</code> upon each NYSE minute boundary + 45s delay.<br>
                        Click <strong>"Flush Minute"</strong> above to force an immediate summary emission.
                    </p>
                </div>
            `;
            if (container.dataset.lastHtml !== emptyHtml) {
                container.innerHTML = emptyHtml;
                container.dataset.lastHtml = emptyHtml;
            }
            return;
        }

        const reversed = [...data.summaries].reverse();
        const nextHtml = reversed.map((rec, idx) => {
            const minUtc = rec.minute_start_utc ? `${fmtTzClock(rec.minute_start_utc, { hour: '2-digit', minute: '2-digit' })} ${displayTzAbbr}` : '--';
            const kin = rec.kinematics_summary || {};
            const regimes = kin.regimes || {};
            const forecasts = kin.forecasts || {};
            const symbolsCount = rec.symbols ? Object.keys(rec.symbols).length : 0;
            const maxRsi = kin.max_rsi_velocity;
            const maxPrice = kin.max_price_velocity_pct;
            const nqRec = rec.nasdaq_market || null;
            const nqDiff = nqRec ? safeNum(nqRec.diff) : null;
            const nqBadgeHtml = (nqRec && nqDiff !== null)
                ? `<span class="px-1.5 py-0.5 rounded mono border ${nqDiff > 0 ? 'bg-emerald-950/40 text-emerald-300 border-emerald-900/50' : 'bg-rose-950/40 text-rose-300 border-rose-900/50'}">${escSvg(nqRec.symbol || NASDAQ_SYMBOL)} ${nqDiff >= 0 ? '+' : ''}${nqDiff.toFixed(2)}</span>`
                : '';
            const r30Pairs = Object.entries(rec.symbols || {})
                .map(([s, v]) => [s, v && safeNum(v.rsi_30d)])
                .filter(([, val]) => val !== null);
            const r30SummaryHtml = r30Pairs.length > 0
                ? `<div class="text-[10px] mono text-purple-300/90 flex flex-wrap gap-x-2.5 gap-y-0.5 pt-1 border-t border-slate-900"><span>30D RSI:</span>${r30Pairs.slice(0, 8).map(([s, val]) => `<span class="${_rsi30ColorClass(val)}">${escSvg(s)}=${val.toFixed(1)}</span>`).join('')}${r30Pairs.length > 8 ? `<span class="text-slate-500">+${r30Pairs.length - 8}</span>` : ''}</div>`
                : '';

            return `
                <div class="p-2.5 bg-slate-950/60 border border-slate-800/80 rounded-xl space-y-1.5">
                    <div class="flex flex-wrap items-center justify-between gap-2 text-xs">
                        <div class="flex items-center gap-2">
                            <span class="px-2 py-0.5 rounded bg-indigo-500/20 text-indigo-300 border border-indigo-500/30 mono font-bold text-[11px]">${minUtc}</span>
                            <span class="text-slate-300 font-semibold uppercase text-[11px]">${rec.provider || 'ALL'}</span>
                            <span class="text-slate-500">&bull;</span>
                            <span class="text-slate-400 text-[11px]">${symbolsCount} symbols</span>
                        </div>
                        <div class="flex items-center gap-2 text-[11px] mono">
                            <span class="text-slate-400">Late: <span class="font-bold text-slate-200">${rec.late_records_since_previous_summary ?? 0}</span></span>
                            <button onclick="copySummaryJson(${idx})" id="copyBtn_${idx}" class="px-2 py-0.5 rounded bg-cyan-500/15 hover:bg-cyan-500/30 text-cyan-300 border border-cyan-500/35 text-[10px] font-semibold mono transition whitespace-nowrap cursor-pointer ml-2">Copy JSON</button>
                        </div>
                    </div>

                    <div class="flex flex-wrap items-center gap-1.5 text-[10px]">
                        <span class="px-1.5 py-0.5 rounded bg-emerald-950/40 text-emerald-300 border border-emerald-900/40">&uarr; Acc Bull: ${regimes.accelerating_bullish || 0}</span>
                        <span class="px-1.5 py-0.5 rounded bg-blue-950/40 text-blue-300 border border-blue-900/40">&nearr; Dec Bull: ${regimes.decelerating_bullish || 0}</span>
                        <span class="px-1.5 py-0.5 rounded bg-rose-950/40 text-rose-300 border border-rose-900/40">&darr; Acc Bear: ${regimes.accelerating_bearish || 0}</span>
                        <span class="px-1.5 py-0.5 rounded bg-amber-950/40 text-amber-300 border border-amber-900/40">&searr; Dec Bear: ${regimes.decelerating_bearish || 0}</span>
                        ${(forecasts.bearish_reversal || forecasts.bullish_reversal) ? `<span class="px-1.5 py-0.5 rounded bg-purple-950/40 text-purple-300 border border-purple-900/40">Reversals: &darr;${forecasts.bearish_reversal || 0} / &uarr;${forecasts.bullish_reversal || 0}</span>` : ''}
                        ${nqBadgeHtml}
                    </div>

                    ${maxRsi || maxPrice ? `
                        <div class="text-[10px] mono text-slate-400 flex flex-wrap gap-2.5 pt-1 border-t border-slate-900">
                            ${maxRsi ? `<span>Max &Delta;RSI: <strong class="text-emerald-400">${maxRsi.symbol} (+${fmtNum(maxRsi.value, 2)})</strong></span>` : ''}
                            ${maxPrice ? `<span>Max &Delta;P%: <strong class="text-indigo-400">${maxPrice.symbol} (+${fmtNum(maxPrice.value, 2)}%)</strong></span>` : ''}
                        </div>
                    ` : ''}
                    ${r30SummaryHtml}
                    <input type="hidden" id="rawSummary_${idx}" value='${JSON.stringify(rec).replace(/'/g, "&apos;")}'>
                </div>
            `;
        }).join('');
        if (container.dataset.lastHtml !== nextHtml) {
            const prevTop = container.scrollTop;
            const prevLeft = container.scrollLeft;
            container.innerHTML = nextHtml;
            container.dataset.lastHtml = nextHtml;
            container.scrollTop = prevTop;
            container.scrollLeft = prevLeft;
        }
    } catch (err) {
        if (!_idleRedirecting) {
            container.innerHTML = `<div class="text-rose-400 text-xs py-4">Error loading minute summaries: ${err.message}</div>`;
            delete container.dataset.lastHtml;
        }
    } finally {
        _fetchSummariesInFlight = false;
    }
}

function copySummaryJson(idx) {
    const raw = document.getElementById(`rawSummary_${idx}`).value;
    navigator.clipboard.writeText(raw).then(() => {
        const btn = document.getElementById(`copyBtn_${idx}`);
        btn.textContent = 'Copied!';
        setTimeout(() => { btn.textContent = 'Copy JSON'; }, 2000);
    });
}


function _isOptionBuyerDryRun(explicitSym = null) {
    const sym = explicitSym !== null && explicitSym !== undefined ? explicitSym : _buyNowTargetSymbol;
    const ob = _getBuyerStatusForSymbol(sym);
    const mode = String(ob.mode || '').trim().toLowerCase();
    return Boolean(ob.dry_run || mode === 'dry_run');
}

function _getInspectedSymbolRecord(explicitSym = null) {
    const sym = String(explicitSym || selectedSymbol || '').trim().toUpperCase();
    if (!sym) return null;
    const consolidated = (latestData && Array.isArray(latestData.consolidated_symbols))
        ? latestData.consolidated_symbols
        : [];
    return consolidated.find(s => String(s.symbol || '').trim().toUpperCase() === sym) || { symbol: sym };
}

function _defaultBuyNowOrderTypeFromParms(explicitSym = null) {
    const sym = explicitSym !== null && explicitSym !== undefined ? explicitSym : _buyNowTargetSymbol;
    const ob = _getBuyerStatusForSymbol(sym);
    const raw = String(ob.order_type || 'limit').trim().toLowerCase();
    return raw === 'market' ? 'market' : 'limit';
}

function _validBuyNowSelectionModes() {
    const pv = _buyNowPreviewData;
    const ob = _getBuyerStatusForSymbol(_buyNowTargetSymbol);
    const raw = (pv && Array.isArray(pv.valid_contract_selection_modes) && pv.valid_contract_selection_modes.length > 0)
        ? pv.valid_contract_selection_modes
        : (Array.isArray(ob.valid_contract_selection_modes) && ob.valid_contract_selection_modes.length > 0
            ? ob.valid_contract_selection_modes
            : _DEFAULT_VALID_CONTRACT_SELECTION_MODES);
    const seen = new Set();
    const out = [];
    for (const item of raw) {
        const key = String(item || '').trim().toLowerCase();
        if (key && !seen.has(key)) {
            seen.add(key);
            out.push(key);
        }
    }
    return out.length > 0 ? out : [..._DEFAULT_VALID_CONTRACT_SELECTION_MODES];
}

function _defaultBuyNowSelectionModeFromParms(explicitSym = null) {
    const sym = explicitSym !== null && explicitSym !== undefined ? explicitSym : _buyNowTargetSymbol;
    const ob = _getBuyerStatusForSymbol(sym);
    const pv = _buyNowPreviewData;
    const valid = _validBuyNowSelectionModes();
    const raw = String(
        (ob.contract_selection_mode || (pv && pv.default_contract_selection_mode) || 'plus2_otm')
    ).trim().toLowerCase();
    return valid.includes(raw) ? raw : valid[0];
}

function _populateBuyNowSelectionModesSelect(selectedMode = null) {
    const selEl = document.getElementById('buyNowSelectionModeSelect');
    const defTag = document.getElementById('buyNowSelectionDefaultTag');
    const summaryEl = document.getElementById('buyNowConfirmSelection');
    const valid = _validBuyNowSelectionModes();
    const parmsMode = _defaultBuyNowSelectionModeFromParms();
    const active = (selectedMode && valid.includes(selectedMode))
        ? selectedMode
        : (valid.includes(_buyNowSelectedContractMode) ? _buyNowSelectedContractMode : parmsMode);
    _buyNowSelectedContractMode = active;

    if (selEl) {
        const html = valid.map((modeKey) => {
            const baseLabel = _CONTRACT_SELECTION_MODE_LABELS[modeKey] || modeKey;
            const suffix = modeKey === parmsMode ? ' (parms.ini default)' : '';
            const selAttr = modeKey === active ? ' selected' : '';
            return `<option value="${escSvg(modeKey)}"${selAttr}>${escSvg(baseLabel + suffix)}</option>`;
        }).join('');
        if (selEl.dataset.renderedSig !== `${valid.join(',')}|${parmsMode}`) {
            selEl.innerHTML = html;
            selEl.dataset.renderedSig = `${valid.join(',')}|${parmsMode}`;
        }
        selEl.value = active;
    }
    if (defTag) {
        defTag.textContent = `(parms: ${parmsMode})`;
    }
    if (summaryEl) {
        summaryEl.textContent = active === parmsMode
            ? `${active} (parms.ini)`
            : `${active} (override · parms: ${parmsMode})`;
    }
}

function _syncInspectorBuyNowButton(explicitSym = null, symbolData = null) {
    const btn = document.getElementById('btnInspectorBuyNow');
    const lbl = document.getElementById('btnInspectorBuyNowLabel');
    const dryTag = document.getElementById('btnInspectorBuyNowDryTag');
    if (!btn) return;
    const rec = symbolData || _getInspectedSymbolRecord(explicitSym);
    const sym = rec && rec.symbol ? String(rec.symbol).trim().toUpperCase() : '';
    const isDry = _isOptionBuyerDryRun(sym);
    const isSqqq = _isSqqqBuyerSymbol(sym);
    const secName = isSqqq ? '[sqqq_buyer]' : '[option_buyer]';
    const ot = _defaultBuyNowOrderTypeFromParms(sym).toUpperCase();
    if (lbl) lbl.textContent = sym ? `Buy Now! · ${sym}` : 'Buy Now!';
    if (dryTag) dryTag.classList.toggle('hidden', !isDry);
    btn.disabled = !sym;
    btn.title = sym
        ? (isDry
            ? `Simulate ${ot}/MARKET option buy for ${sym} (${secName} dry_run = true)`
            : `Instant ${ot}/MARKET option buy for ${sym} via ${secName} chain rules`)
        : 'Select a symbol to place an instant option buy';
}

function _renderInspectorBuyNowBanner() {
    const box = document.getElementById('inspectorBuyNowBanner');
    const txt = document.getElementById('inspectorBuyNowBannerText');
    if (!box || !txt) return;
    if (!_inspectorBuyNowBanner || (Date.now() - _inspectorBuyNowBanner.ts) > 30000) {
        box.classList.add('hidden');
        return;
    }
    const isDry = Boolean(_inspectorBuyNowBanner.isDryRun);
    box.className = isDry
        ? 'rounded-xl border border-amber-500/60 bg-amber-950/45 text-amber-200 px-3.5 py-2.5 text-xs mono flex items-center justify-between gap-3'
        : 'rounded-xl border border-emerald-500/60 bg-emerald-950/45 text-emerald-200 px-3.5 py-2.5 text-xs mono flex items-center justify-between gap-3';
    txt.textContent = _inspectorBuyNowBanner.message || '';
    box.classList.remove('hidden');
}

function dismissInspectorBuyNowBanner() {
    _inspectorBuyNowBanner = null;
    const box = document.getElementById('inspectorBuyNowBanner');
    if (box) box.classList.add('hidden');
}

function _parsedBuyNowQty() {
    const inp = document.getElementById('buyNowQtyInput');
    if (!inp) return null;
    const raw = String(inp.value || '').trim();
    if (!/^\d+$/.test(raw)) return null;
    const n = Number(raw);
    if (!Number.isSafeInteger(n) || n < 1 || n > 10000) return null;
    return n;
}

function _parsedBuyNowLimitPrice() {
    const inp = document.getElementById('buyNowLimitPriceInput');
    if (!inp) return null;
    const raw = String(inp.value || '').trim();
    if (!raw) return null;
    const n = Number(raw);
    if (!Number.isFinite(n) || n <= 0 || n > 100000) return null;
    return Math.round(n * 100) / 100;
}

function _fmtQuoteDollars(val) {
    const n = safeNum(val);
    return (n !== null && n > 0) ? `$${n.toFixed(2)}` : '--';
}

function _renderBuyNowModeAndCopy() {
    const sym = _buyNowTargetSymbol || '--';
    const isSqqq = _isSqqqBuyerSymbol(sym);
    const secName = isSqqq ? '[sqqq_buyer]' : '[option_buyer]';
    const ob = _getBuyerStatusForSymbol(sym);
    const obMode = String(ob.mode || '').trim().toLowerCase();
    const isDry = _isOptionBuyerDryRun(sym);
    const isLimit = _buyNowSelectedOrderType === 'limit';
    const otUpper = isLimit ? 'LIMIT' : 'MARKET';
    const cancelSec = Number(
        (_buyNowPreviewData && _buyNowPreviewData.limit_order_cancel_seconds != null)
            ? _buyNowPreviewData.limit_order_cancel_seconds
            : (ob.limit_order_cancel_seconds || 0)
    );
    const aggr = Number(
        (_buyNowPreviewData && _buyNowPreviewData.limit_aggression != null)
            ? _buyNowPreviewData.limit_aggression
            : (ob.limit_aggression != null ? ob.limit_aggression : 0.25)
    );

    const titleEl = document.getElementById('buyNowModalTitle');
    const subtitleEl = document.getElementById('buyNowModalSubtitle');
    const modeBadge = document.getElementById('buyNowModeBadge');
    const qtyLabel = document.getElementById('buyNowQtyLabel');
    const limitSection = document.getElementById('buyNowLimitSection');
    const parmsHintEl = document.getElementById('buyNowLimitParmsHint');
    const warnEl = document.getElementById('buyNowConfirmWarning');

    if (titleEl) {
        titleEl.textContent = isLimit ? 'Buy Now! — Limit Buy' : 'Buy Now! — Market Buy';
    }
    if (subtitleEl) {
        subtitleEl.textContent = isLimit
            ? `Places Day LIMIT buy (parms aggression ${aggr.toFixed(2)}${cancelSec > 0 ? `, auto-cancel ${cancelSec}s` : ''}) via ${secName} rules`
            : `Instant option contract purchase @ MARKET via ${secName} chain rules`;
    }
    if (modeBadge) {
        if (isDry) {
            modeBadge.textContent = `DRY RUN (${otUpper})`;
            modeBadge.className = 'text-[9.5px] px-2 py-0.5 rounded border font-bold uppercase mono bg-amber-500/20 text-amber-200 border-amber-400/60';
        } else if (obMode === 'paper' || obMode === 'sandbox') {
            modeBadge.textContent = `${obMode.toUpperCase()} ${otUpper}`;
            modeBadge.className = isLimit
                ? 'text-[9.5px] px-2 py-0.5 rounded border font-bold uppercase mono bg-indigo-500/20 text-indigo-200 border-indigo-400/60'
                : 'text-[9.5px] px-2 py-0.5 rounded border font-bold uppercase mono bg-emerald-500/20 text-emerald-200 border-emerald-400/60';
        } else {
            modeBadge.textContent = `LIVE ${otUpper}`;
            modeBadge.className = isLimit
                ? 'text-[9.5px] px-2 py-0.5 rounded border font-bold uppercase mono bg-indigo-600/35 text-white border-indigo-400'
                : 'text-[9.5px] px-2 py-0.5 rounded border font-bold uppercase mono bg-emerald-600/35 text-white border-emerald-400';
        }
    }
    if (qtyLabel) {
        qtyLabel.textContent = `Contract Qty (@ ${otUpper})`;
    }
    if (limitSection) {
        limitSection.classList.toggle('hidden', !isLimit);
    }
    if (parmsHintEl) {
        const ttlStr = cancelSec > 0 ? `cancel ${cancelSec}s` : 'no auto-cancel';
        parmsHintEl.textContent = `parms aggr ${aggr.toFixed(2)} · ${ttlStr}`;
    }
    if (warnEl) {
        if (isDry) {
            warnEl.innerHTML = isLimit
                ? `<code>${secName} dry_run = true</code> is active. Confirming will run chain selection for <strong class="text-white">${escSvg(sym)}</strong> and log a simulated <strong class="text-amber-200">DRY-RUN LIMIT</strong> buy at your limit price while enforcing trade limits.`
                : `<code>${secName} dry_run = true</code> is active. Confirming will run chain selection for <strong class="text-white">${escSvg(sym)}</strong> and log a simulated <strong class="text-amber-200">DRY-RUN MARKET</strong> buy while enforcing trade limits.`;
        } else {
            warnEl.innerHTML = isLimit
                ? `Submits a Day <strong class="text-white">LIMIT</strong> buy order for <strong class="text-white">${escSvg(sym)}</strong> using the selected quote${cancelSec > 0 ? ` (arms <code>limit_order_cancel_seconds=${cancelSec}s</code>)` : ''}, while enforcing <code>max_open_contracts</code> &amp; <code>max_single_trade_dollars</code>.`
                : `Selects an option contract for <strong class="text-white">${escSvg(sym)}</strong> via <code>${secName}</code> chain rules and immediately submits a <strong class="text-white">MARKET</strong> buy order while enforcing <code>max_open_contracts</code> &amp; <code>max_single_trade_dollars</code>.`;
        }
    }
}

function _renderBuyNowQuotePreview() {
    const pv = _buyNowPreviewData;
    const contractEl = document.getElementById('buyNowPreviewContract');
    const bidEl = document.getElementById('buyNowQuoteBid');
    const askEl = document.getElementById('buyNowQuoteAsk');
    const midEl = document.getElementById('buyNowQuoteMid');
    const spreadEl = document.getElementById('buyNowQuoteSpread');
    const statusEl = document.getElementById('buyNowQuoteStatus');
    const refreshBtn = document.getElementById('btnBuyNowRefreshQuote');

    const btnBid = document.getElementById('btnBuyNowFillBid');
    const btnParms = document.getElementById('btnBuyNowFillParms');
    const btnMid = document.getElementById('btnBuyNowFillMid');
    const btnAsk = document.getElementById('btnBuyNowFillAsk');

    if (refreshBtn) {
        refreshBtn.disabled = _buyNowPreviewLoading || _buyNowInFlight;
        refreshBtn.textContent = _buyNowPreviewLoading ? 'Fetching...' : '↻ Quote';
    }

    if (!pv) {
        if (contractEl) {
            contractEl.classList.toggle('temp-info-blink', Boolean(_buyNowPreviewLoading));
            contractEl.textContent = _buyNowPreviewLoading
                ? 'Fetching option chain & live Bid/Ask...'
                : 'Quote preview unavailable';
        }
        if (bidEl) bidEl.textContent = '--';
        if (askEl) askEl.textContent = '--';
        if (midEl) midEl.textContent = '--';
        if (spreadEl) {
            spreadEl.textContent = '--';
            spreadEl.className = 'text-xs font-bold text-slate-300 mt-0.5';
        }
        if (btnBid) { btnBid.textContent = 'Bid --'; btnBid.disabled = true; }
        if (btnParms) { btnParms.textContent = 'Parms --'; btnParms.disabled = true; }
        if (btnMid) { btnMid.textContent = 'Mid --'; btnMid.disabled = true; }
        if (btnAsk) { btnAsk.textContent = 'Ask --'; btnAsk.disabled = true; }
        return;
    }

    if (contractEl) contractEl.classList.remove('temp-info-blink');

    if (pv.error) {
        if (contractEl) contractEl.textContent = 'Quote lookup warning';
        if (statusEl) {
            statusEl.textContent = pv.error;
            statusEl.className = 'text-[10.5px] text-rose-300 leading-snug';
            statusEl.classList.remove('hidden');
        }
        if (btnBid) { btnBid.textContent = 'Bid --'; btnBid.disabled = true; }
        if (btnParms) { btnParms.textContent = 'Parms --'; btnParms.disabled = true; }
        if (btnMid) { btnMid.textContent = 'Mid --'; btnMid.disabled = true; }
        if (btnAsk) { btnAsk.textContent = 'Ask --'; btnAsk.disabled = true; }
        return;
    }

    const parts = [pv.contract || '--'];
    if (pv.otm_rank != null && Number.isFinite(Number(pv.otm_rank))) {
        const r = Number(pv.otm_rank);
        parts.push(r === 0 ? 'ATM' : (r > 0 ? `+${r} OTM` : `${Math.abs(r)} ITM`));
    }
    if (pv.delta != null && Number.isFinite(Number(pv.delta))) {
        parts.push(`Δ ${Math.abs(Number(pv.delta)).toFixed(2)}`);
    }
    if (contractEl) contractEl.textContent = parts.join(' · ');

    const bid = safeNum(pv.bid);
    const ask = safeNum(pv.ask);
    const mid = safeNum(pv.mid);
    const sug = safeNum(pv.suggested_limit_price);
    const spr = safeNum(pv.spread_pct);

    if (bidEl) bidEl.textContent = _fmtQuoteDollars(bid);
    if (askEl) askEl.textContent = _fmtQuoteDollars(ask);
    if (midEl) midEl.textContent = _fmtQuoteDollars(mid);
    if (spreadEl) {
        spreadEl.textContent = spr !== null ? `${spr.toFixed(2)}%` : '--';
        spreadEl.className = pv.wide_spread_warning
            ? 'text-xs font-extrabold text-amber-300 mt-0.5'
            : 'text-xs font-bold text-slate-300 mt-0.5';
    }

    if (btnBid) {
        btnBid.textContent = `Bid ${_fmtQuoteDollars(bid)}`;
        btnBid.disabled = !(bid !== null && bid > 0);
    }
    if (btnParms) {
        btnParms.textContent = `Parms ${_fmtQuoteDollars(sug)}`;
        btnParms.disabled = !(sug !== null && sug > 0);
    }
    if (btnMid) {
        const midRounded = (mid !== null && mid > 0) ? Math.round(mid * 100) / 100 : null;
        btnMid.textContent = `Mid ${_fmtQuoteDollars(midRounded)}`;
        btnMid.disabled = !(midRounded !== null && midRounded > 0);
    }
    if (btnAsk) {
        btnAsk.textContent = `Ask ${_fmtQuoteDollars(ask)}`;
        btnAsk.disabled = !(ask !== null && ask > 0);
    }

    const limitsEl = document.getElementById('buyNowConfirmLimits');
    if (limitsEl) {
        const openCnt = pv.open_option_count != null ? Number(pv.open_option_count) : 0;
        const maxOpen = pv.max_open_contracts != null ? Number(pv.max_open_contracts) : null;
        const maxSingle = safeNum(pv.max_single_trade_dollars);
        const openPart = (maxOpen && maxOpen > 0) ? `Open ${openCnt}/${maxOpen}` : `Open ${openCnt}`;
        const capPart = (maxSingle && maxSingle > 0) ? `Cap $${maxSingle.toLocaleString('en-US', { maximumFractionDigits: 0 })}` : 'No $ Cap';
        limitsEl.textContent = `${openPart} · ${capPart}`;
    }

    const warnings = [];
    if (pv.open_limit_reached) {
        warnings.push(`Open contracts limit reached (${pv.open_option_count}/${pv.max_open_contracts}).`);
    }
    if (pv.wide_spread_warning && spr !== null) {
        warnings.push(`Wide bid/ask spread (${spr.toFixed(2)}% > max ${Number(pv.max_spread_pct || 0).toFixed(1)}%).`);
    }
    if (bid === null && ask === null) {
        warnings.push('Live bid/ask quote unavailable; enter a manual Limit Price or switch to MARKET.');
    }
    if (statusEl) {
        if (warnings.length > 0) {
            statusEl.textContent = warnings.join(' ');
            statusEl.className = 'text-[10.5px] text-amber-300 leading-snug';
            statusEl.classList.remove('hidden');
        } else {
            statusEl.textContent = '';
            statusEl.classList.add('hidden');
        }
    }
}

async function refreshBuyNowQuote(resetLimitPrice = false) {
    if (!_buyNowTargetSymbol) return;
    const modal = document.getElementById('buyNowConfirmModal');
    if (modal && modal.classList.contains('hidden')) return;

    const reqSeq = ++_buyNowPreviewReqSeq;
    _buyNowPreviewLoading = true;
    _renderBuyNowQuotePreview();

    const sym = _buyNowTargetSymbol;
    const side = _buyNowSelectedSide === 'PUT' ? 'PUT' : 'CALL';
    const qtyVal = _parsedBuyNowQty() || 1;
    const orderType = _buyNowSelectedOrderType === 'market' ? 'market' : 'limit';
    const selMode = _buyNowSelectedContractMode || _defaultBuyNowSelectionModeFromParms();

    try {
        const qs = new URLSearchParams({
            symbol: sym,
            right: side,
            qty: String(qtyVal),
            order_type: orderType,
            contract_selection_mode: selMode,
        });
        const res = await fetch(`/api/option-orders/buy-now/preview?${qs.toString()}`, {
            headers: { 'X-Requested-With': 'XMLHttpRequest' },
        });
        const data = await res.json().catch(() => ({}));
        if (
            reqSeq !== _buyNowPreviewReqSeq
            || _buyNowTargetSymbol !== sym
            || _buyNowSelectedSide !== side
            || _buyNowSelectedContractMode !== selMode
        ) {
            return;
        }
        _buyNowPreviewLoading = false;
        if (!res.ok || data.status !== 'ok') {
            _buyNowPreviewData = {
                error: data.message || `Quote preview failed (HTTP ${res.status})`,
            };
        } else {
            _buyNowPreviewData = data;
            _populateBuyNowSelectionModesSelect(_buyNowSelectedContractMode);
            if (resetLimitPrice || !_buyNowLimitPriceDirty) {
                const inp = document.getElementById('buyNowLimitPriceInput');
                const sug = safeNum(data.suggested_limit_price);
                if (inp && sug !== null && sug > 0) {
                    inp.value = sug.toFixed(2);
                    _buyNowLimitPriceDirty = false;
                }
            }
        }
    } catch (err) {
        if (reqSeq !== _buyNowPreviewReqSeq) return;
        _buyNowPreviewLoading = false;
        _buyNowPreviewData = {
            error: err && err.message ? err.message : 'Unable to fetch live option quote.',
        };
    }

    _renderBuyNowModeAndCopy();
    _renderBuyNowQuotePreview();
    updateBuyNowSubmitLabel();
}

function onBuyNowSelectionModeChange(mode) {
    const valid = _validBuyNowSelectionModes();
    const raw = String(mode || '').trim().toLowerCase();
    const norm = valid.includes(raw) ? raw : _defaultBuyNowSelectionModeFromParms();
    const changed = norm !== _buyNowSelectedContractMode;
    _buyNowSelectedContractMode = norm;
    _populateBuyNowSelectionModesSelect(norm);
    if (changed) {
        _buyNowPreviewData = null;
        _buyNowLimitPriceDirty = false;
        const lpInp = document.getElementById('buyNowLimitPriceInput');
        if (lpInp) lpInp.value = '';
    }
    _renderBuyNowModeAndCopy();
    updateBuyNowSubmitLabel();
    if (_buyNowTargetSymbol) {
        refreshBuyNowQuote(true);
    }
}

function setBuyNowSide(side) {
    const norm = String(side || 'CALL').trim().toUpperCase() === 'PUT' ? 'PUT' : 'CALL';
    const changed = norm !== _buyNowSelectedSide;
    _buyNowSelectedSide = norm;
    const btnCall = document.getElementById('btnBuyNowSideCall');
    const btnPut = document.getElementById('btnBuyNowSidePut');
    if (btnCall) {
        btnCall.className = norm === 'CALL'
            ? 'px-2.5 py-1.5 rounded-md text-xs font-extrabold transition cursor-pointer bg-emerald-600/30 text-emerald-200 border border-emerald-400/70'
            : 'px-2.5 py-1.5 rounded-md text-xs font-extrabold transition cursor-pointer text-slate-400 hover:text-white border border-transparent';
    }
    if (btnPut) {
        btnPut.className = norm === 'PUT'
            ? 'px-2.5 py-1.5 rounded-md text-xs font-extrabold transition cursor-pointer bg-rose-600/30 text-rose-200 border border-rose-400/70'
            : 'px-2.5 py-1.5 rounded-md text-xs font-extrabold transition cursor-pointer text-slate-400 hover:text-white border border-transparent';
    }
    if (changed) {
        _buyNowPreviewData = null;
        _buyNowLimitPriceDirty = false;
        const lpInp = document.getElementById('buyNowLimitPriceInput');
        if (lpInp) lpInp.value = '';
    }
    updateBuyNowSubmitLabel();
    if (_buyNowTargetSymbol) {
        refreshBuyNowQuote(true);
    }
}

function setBuyNowOrderType(orderType) {
    const norm = String(orderType || 'limit').trim().toLowerCase() === 'market' ? 'market' : 'limit';
    _buyNowSelectedOrderType = norm;
    const btnLimit = document.getElementById('btnBuyNowTypeLimit');
    const btnMarket = document.getElementById('btnBuyNowTypeMarket');
    if (btnLimit) {
        btnLimit.className = norm === 'limit'
            ? 'px-2.5 py-1.5 rounded-md text-xs font-extrabold transition cursor-pointer bg-cyan-600/30 text-cyan-200 border border-cyan-400/70'
            : 'px-2.5 py-1.5 rounded-md text-xs font-extrabold transition cursor-pointer text-slate-400 hover:text-white border border-transparent';
    }
    if (btnMarket) {
        btnMarket.className = norm === 'market'
            ? 'px-2.5 py-1.5 rounded-md text-xs font-extrabold transition cursor-pointer bg-emerald-600/30 text-emerald-200 border border-emerald-400/70'
            : 'px-2.5 py-1.5 rounded-md text-xs font-extrabold transition cursor-pointer text-slate-400 hover:text-white border border-transparent';
    }
    if (norm === 'limit') {
        const inp = document.getElementById('buyNowLimitPriceInput');
        if (inp && !String(inp.value || '').trim() && _buyNowPreviewData && _buyNowPreviewData.suggested_limit_price) {
            const sug = safeNum(_buyNowPreviewData.suggested_limit_price);
            if (sug !== null && sug > 0) {
                inp.value = sug.toFixed(2);
                _buyNowLimitPriceDirty = false;
            }
        }
    }
    _renderBuyNowModeAndCopy();
    updateBuyNowSubmitLabel();
}

function stepBuyNowQty(delta) {
    const inp = document.getElementById('buyNowQtyInput');
    if (!inp) return;
    const cur = _parsedBuyNowQty() || 1;
    const next = Math.max(1, Math.min(10000, cur + Number(delta || 0)));
    inp.value = String(next);
    updateBuyNowSubmitLabel();
}

function setBuyNowQtyPreset(val) {
    const inp = document.getElementById('buyNowQtyInput');
    if (!inp) return;
    const next = Math.max(1, Math.min(10000, Number(val || 1)));
    inp.value = String(next);
    updateBuyNowSubmitLabel();
}

function onBuyNowLimitPriceInput() {
    _buyNowLimitPriceDirty = true;
    updateBuyNowSubmitLabel();
}

function stepBuyNowLimitPrice(delta) {
    const inp = document.getElementById('buyNowLimitPriceInput');
    if (!inp) return;
    const cur = _parsedBuyNowLimitPrice();
    const pv = _buyNowPreviewData || {};
    const seed = cur !== null ? cur : (safeNum(pv.suggested_limit_price) || safeNum(pv.ask) || safeNum(pv.bid) || 0.05);
    const next = Math.max(0.01, Math.min(100000, Math.round((seed + Number(delta || 0)) * 100) / 100));
    inp.value = next.toFixed(2);
    _buyNowLimitPriceDirty = true;
    updateBuyNowSubmitLabel();
}

function applyBuyNowLimitPreset(kind) {
    const inp = document.getElementById('buyNowLimitPriceInput');
    const pv = _buyNowPreviewData || {};
    if (!inp) return;
    let raw = null;
    if (kind === 'bid') raw = safeNum(pv.bid);
    else if (kind === 'ask') raw = safeNum(pv.ask);
    else if (kind === 'mid') raw = safeNum(pv.mid);
    else raw = safeNum(pv.suggested_limit_price);
    if (raw === null || raw <= 0) return;
    const rounded = Math.max(0.01, Math.round(raw * 100) / 100);
    inp.value = rounded.toFixed(2);
    _buyNowLimitPriceDirty = (kind !== 'suggested');
    updateBuyNowSubmitLabel();
}

function updateBuyNowSubmitLabel() {
    const submitBtn = document.getElementById('btnBuyNowConfirmSubmit');
    const errEl = document.getElementById('buyNowConfirmError');
    const estLabelEl = document.getElementById('buyNowEstTotalLabel');
    const estValEl = document.getElementById('buyNowEstTotalValue');
    if (!submitBtn || _buyNowInFlight) return;
    const isDry = _isOptionBuyerDryRun();
    const isLimit = _buyNowSelectedOrderType === 'limit';
    const qtyVal = _parsedBuyNowQty();
    const limitVal = isLimit ? _parsedBuyNowLimitPrice() : null;
    const side = _buyNowSelectedSide === 'PUT' ? 'PUT' : 'CALL';
    const pv = _buyNowPreviewData || {};

    if (errEl && !errEl.classList.contains('hidden')) {
        errEl.textContent = '';
        errEl.classList.add('hidden');
    }

    const refUnit = isLimit
        ? limitVal
        : (safeNum(pv.ask) || safeNum(pv.bid) || safeNum(pv.suggested_limit_price));
    if (estLabelEl) {
        estLabelEl.textContent = isLimit ? 'Est. Limit Total (100x)' : 'Est. Market Total (@ Ask × 100)';
    }
    if (estValEl) {
        if (qtyVal !== null && refUnit !== null && refUnit > 0) {
            const total = qtyVal * refUnit * 100;
            const maxSingle = safeNum(pv.max_single_trade_dollars ?? (_getBuyerStatusForSymbol(_buyNowTargetSymbol).max_single_trade_dollars));
            const overCap = maxSingle !== null && maxSingle > 0 && total > (maxSingle + 0.01);
            estValEl.textContent = `$${total.toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 })}${overCap ? ' (EXCEEDS CAP)' : ''}`;
            estValEl.className = overCap ? 'font-extrabold text-rose-300' : 'font-extrabold text-white';
        } else {
            estValEl.textContent = '--';
            estValEl.className = 'font-extrabold text-slate-400';
        }
    }

    if (qtyVal === null) {
        submitBtn.disabled = true;
        submitBtn.textContent = isDry ? `SIMULATE ${side} BUY (INVALID QTY)` : 'ENTER VALID QTY (>= 1)';
        return;
    }
    if (isLimit && limitVal === null) {
        submitBtn.disabled = true;
        submitBtn.textContent = _buyNowPreviewLoading
            ? `LOADING ${side} QUOTE...`
            : `ENTER LIMIT PRICE (> $0.00)`;
        return;
    }

    submitBtn.disabled = false;
    if (isLimit) {
        const pxStr = `$${limitVal.toFixed(2)}`;
        submitBtn.textContent = isDry
            ? `SIMULATE ${qtyVal}x ${side} @ ${pxStr} LIMIT (DRY)`
            : `BUY ${qtyVal}x ${side} @ ${pxStr} LIMIT`;
    } else {
        submitBtn.textContent = isDry
            ? `SIMULATE ${qtyVal}x ${side} @ MARKET (DRY)`
            : `BUY ${qtyVal}x ${side} @ MARKET`;
    }
}

function openBuyNowConfirmModal(explicitSym = null, fallbackRec = null) {
    const baseRec = _getInspectedSymbolRecord(explicitSym);
    const rec = (baseRec && baseRec.symbol)
        ? ((fallbackRec && typeof fallbackRec === 'object' && baseRec.close == null) ? { ...fallbackRec, ...baseRec } : baseRec)
        : ((fallbackRec && fallbackRec.symbol) ? fallbackRec : null);
    if (!rec || !rec.symbol) return;
    const modal = document.getElementById('buyNowConfirmModal');
    if (!modal) return;

    const sym = String(rec.symbol).trim().toUpperCase();
    _buyNowTargetSymbol = sym;
    _buyNowPreviewData = null;
    _buyNowPreviewLoading = false;
    _buyNowLimitPriceDirty = false;
    _buyNowSelectedSide = 'CALL';
    _buyNowSelectedOrderType = _defaultBuyNowOrderTypeFromParms(sym);
    _buyNowSelectedContractMode = _defaultBuyNowSelectionModeFromParms(sym);

    const ob = _getBuyerStatusForSymbol(sym);
    const defaultQty = Math.max(1, Number(ob.qty) || 1);
    const openCnt = (ob.history_summary && ob.history_summary.open_count != null) ? ob.history_summary.open_count : 0;
    const maxOpen = ob.max_open_contracts != null ? Number(ob.max_open_contracts) : null;
    const maxSingle = safeNum(ob.max_single_trade_dollars);

    const symEl = document.getElementById('buyNowConfirmSymbol');
    const spotForecastEl = document.getElementById('buyNowConfirmSpotForecast');
    const limitsEl = document.getElementById('buyNowConfirmLimits');
    const qtyInput = document.getElementById('buyNowQtyInput');
    const lpInput = document.getElementById('buyNowLimitPriceInput');
    const defaultTag = document.getElementById('buyNowOrderTypeDefaultTag');
    const errEl = document.getElementById('buyNowConfirmError');
    const cancelBtn = document.getElementById('btnBuyNowCancel');

    if (symEl) symEl.textContent = sym;
    if (spotForecastEl) {
        const pxStr = safeNum(rec.close) !== null ? fmtPrice(rec.close) : '--';
        const fcStr = rec.trading_action || (FORECAST_CONFIG[rec.forecast_direction] && FORECAST_CONFIG[rec.forecast_direction].label) || 'Neutral';
        spotForecastEl.textContent = `${pxStr} · ${fcStr}`;
    }
    _populateBuyNowSelectionModesSelect(_buyNowSelectedContractMode);
    if (limitsEl) {
        const openPart = (maxOpen && maxOpen > 0) ? `Open ${openCnt}/${maxOpen}` : `Open ${openCnt}`;
        const capPart = (maxSingle && maxSingle > 0) ? `Cap $${maxSingle.toLocaleString('en-US', { maximumFractionDigits: 0 })}` : 'No $ Cap';
        limitsEl.textContent = `${openPart} · ${capPart}`;
    }
    if (defaultTag) {
        defaultTag.textContent = `(parms: ${_buyNowSelectedOrderType})`;
    }
    if (qtyInput) qtyInput.value = String(defaultQty);
    if (lpInput) lpInput.value = '';
    if (errEl) {
        errEl.textContent = '';
        errEl.classList.add('hidden');
    }
    if (cancelBtn) cancelBtn.disabled = false;
    _buyNowInFlight = false;

    const btnCall = document.getElementById('btnBuyNowSideCall');
    const btnPut = document.getElementById('btnBuyNowSidePut');
    if (btnCall) {
        btnCall.className = 'px-2.5 py-1.5 rounded-md text-xs font-extrabold transition cursor-pointer bg-emerald-600/30 text-emerald-200 border border-emerald-400/70';
    }
    if (btnPut) {
        btnPut.className = 'px-2.5 py-1.5 rounded-md text-xs font-extrabold transition cursor-pointer text-slate-400 hover:text-white border border-transparent';
    }
    setBuyNowOrderType(_buyNowSelectedOrderType);
    _renderBuyNowModeAndCopy();
    _renderBuyNowQuotePreview();
    modal.classList.remove('hidden');
    updateBuyNowSubmitLabel();
    refreshBuyNowQuote(true);

    if (qtyInput) {
        qtyInput.focus();
        qtyInput.select();
    }
}

function closeBuyNowConfirmModal() {
    if (_buyNowInFlight) return;
    _buyNowPreviewReqSeq += 1;
    _buyNowPreviewLoading = false;
    const modal = document.getElementById('buyNowConfirmModal');
    if (modal) modal.classList.add('hidden');
}

async function executeBuyNowOrder() {
    if (_buyNowInFlight || !_buyNowTargetSymbol) return;
    const qtyVal = _parsedBuyNowQty();
    const orderType = _buyNowSelectedOrderType === 'market' ? 'market' : 'limit';
    const limitVal = orderType === 'limit' ? _parsedBuyNowLimitPrice() : null;
    const errEl = document.getElementById('buyNowConfirmError');

    if (qtyVal === null) {
        if (errEl) {
            errEl.textContent = 'Enter a whole integer quantity >= 1.';
            errEl.classList.remove('hidden');
        }
        return;
    }
    if (orderType === 'limit' && limitVal === null) {
        if (errEl) {
            errEl.textContent = 'Enter a valid Limit Price >= $0.01.';
            errEl.classList.remove('hidden');
        }
        return;
    }

    const symbol = _buyNowTargetSymbol;
    const right = _buyNowSelectedSide === 'PUT' ? 'PUT' : 'CALL';
    const selMode = _buyNowSelectedContractMode || _defaultBuyNowSelectionModeFromParms();
    const pvContract = (
        _buyNowPreviewData
        && typeof _buyNowPreviewData.contract === 'string'
        && _buyNowPreviewData.contract.trim()
        && (!_buyNowPreviewData.contract_selection_mode || _buyNowPreviewData.contract_selection_mode === selMode)
    )
        ? _buyNowPreviewData.contract.trim().toUpperCase()
        : null;
    const submitBtn = document.getElementById('btnBuyNowConfirmSubmit');
    const cancelBtn = document.getElementById('btnBuyNowCancel');
    const refreshBtn = document.getElementById('btnBuyNowRefreshQuote');

    _buyNowInFlight = true;
    if (submitBtn) {
        submitBtn.disabled = true;
        submitBtn.textContent = orderType === 'limit'
            ? `Submitting ${qtyVal}x ${right} @ $${limitVal.toFixed(2)} LIMIT...`
            : `Submitting ${qtyVal}x ${right} @ MARKET...`;
    }
    if (cancelBtn) cancelBtn.disabled = true;
    if (refreshBtn) refreshBtn.disabled = true;
    if (errEl) {
        errEl.textContent = '';
        errEl.classList.add('hidden');
    }

    const reqPayload = {
        symbol,
        qty: qtyVal,
        right,
        order_type: orderType,
        contract_selection_mode: selMode,
    };
    if (orderType === 'limit') {
        reqPayload.limit_price = limitVal;
    }
    if (pvContract) {
        reqPayload.contract = pvContract;
    }

    try {
        const res = await fetch('/api/option-orders/buy-now', {
            method: 'POST',
            headers: {
                'Content-Type': 'application/json',
                'X-Requested-With': 'XMLHttpRequest',
            },
            body: JSON.stringify(reqPayload),
        });
        const data = await res.json().catch(() => ({}));
        if (!res.ok || data.status !== 'ok') {
            throw new Error(data.message || `Request failed (HTTP ${res.status})`);
        }
        _inspectorBuyNowBanner = {
            isDryRun: Boolean(data.dry_run),
            message: data.message || `${orderType.toUpperCase()} buy executed for ${qtyVal}x ${data.contract || symbol}.`,
            ts: Date.now(),
        };
        _buyNowInFlight = false;
        if (cancelBtn) cancelBtn.disabled = false;
        if (refreshBtn) refreshBtn.disabled = false;
        closeBuyNowConfirmModal();
        _renderInspectorBuyNowBanner();
        if (typeof window._vizBuyNotifyBuyNowResult === 'function') {
            window._vizBuyNotifyBuyNowResult(Boolean(data.dry_run), _inspectorBuyNowBanner.message);
        }
        if (typeof fetchAllData === 'function') {
            fetchAllData().catch(() => {});
        }
    } catch (err) {
        _buyNowInFlight = false;
        if (cancelBtn) cancelBtn.disabled = false;
        if (refreshBtn) refreshBtn.disabled = false;
        updateBuyNowSubmitLabel();
        if (errEl) {
            errEl.textContent = err && err.message ? err.message : `Buy Now ${orderType} order failed.`;
            errEl.classList.remove('hidden');
        }
    }
}


// --- ParmsWatcher Header Status, Edit parms.ini Modal & Graceful Restart ---
let _parmsEditorState = {
    loaded: false,
    loading: false,
    saving: false,
    originalText: '',
    path: '',
    filename: 'parms.ini',
    redactedCount: 0,
    sections: [],
    savedSinceOpen: false,
    watcher: null,
    validationErrors: [],
    lastFailedText: null,
    highlightsDirty: false,
    activeErrorIndex: -1,
};

function renderParmsWatcherHeader(pw) {
    window._latestParmsWatcherStatus = (pw && typeof pw === 'object') ? pw : null;
    const btn = document.getElementById('parmsStatusHeaderBtn');
    const dot = document.getElementById('parmsStatusHeaderDot');
    const txt = document.getElementById('parmsStatusHeaderText');
    if (!btn || !dot || !txt) return;

    const status = String((pw && pw.status) || 'initializing').toLowerCase();
    const isRestarting = Boolean(_gracefulRestartInFlight || (pw && pw.restarting));
    const isChanged = Boolean(pw && pw.changed);

    if (isRestarting) {
        btn.disabled = true;
        btn.className = 'flex items-center gap-1.5 px-2.5 py-1 bg-cyan-500/20 border border-cyan-400/70 text-cyan-200 rounded-lg text-xs whitespace-nowrap transition cursor-wait';
        dot.className = 'w-1.5 h-1.5 rounded-full bg-cyan-400 animate-ping shrink-0';
        txt.className = 'mono font-semibold temp-info-blink';
        txt.textContent = 'Restarting...';
        btn.title = 'Graceful restart in progress...';
        return;
    }

    if (isChanged) {
        btn.disabled = false;
        btn.className = 'flex items-center gap-1.5 px-2.5 py-1 bg-amber-500/20 hover:bg-amber-500/35 border border-amber-400/75 text-amber-200 rounded-lg text-xs whitespace-nowrap transition cursor-pointer shadow-sm shadow-amber-500/15';
        dot.className = 'w-1.5 h-1.5 rounded-full bg-amber-400 animate-pulse shrink-0';
        txt.className = 'mono font-bold text-amber-200';
        txt.textContent = status === 'missing_changed' ? 'Missing · Restart' : 'Changed · Restart';
        const src = (pw && pw.change_source) ? ` via ${pw.change_source}` : '';
        const det = (pw && pw.changed_detected_utc) ? ` at ${fmtShortLocal(pw.changed_detected_utc)}` : '';
        const baseSha = (pw && pw.baseline_sha256) ? pw.baseline_sha256.slice(0, 8) : '--';
        const curSha = (pw && pw.current_sha256) ? pw.current_sha256.slice(0, 8) : 'missing';
        btn.title = `${(pw && pw.path) || 'parms.ini'} changed in background${src}${det} (${baseSha} → ${curSha}). Click to gracefully restart.`;
        return;
    }

    btn.disabled = true;
    if (status === 'error' || status === 'missing') {
        btn.className = 'flex items-center gap-1.5 px-2.5 py-1 bg-rose-950/50 border border-rose-500/50 text-rose-200 rounded-lg text-xs whitespace-nowrap transition cursor-default';
        dot.className = 'w-1.5 h-1.5 rounded-full bg-rose-400 shrink-0';
        txt.className = 'mono font-semibold text-rose-200';
        txt.textContent = status === 'missing' ? 'Missing' : 'Error';
        btn.title = (pw && pw.last_error_detail) || (pw && pw.path) || 'Error watching parms.ini';
        return;
    }

    btn.className = 'flex items-center gap-1.5 px-2.5 py-1 bg-slate-800/70 border border-slate-700/60 text-slate-200 rounded-lg text-xs whitespace-nowrap transition cursor-default';
    dot.className = 'w-1.5 h-1.5 rounded-full bg-emerald-400 shrink-0';
    txt.className = 'mono font-semibold text-slate-200';
    txt.textContent = status === 'not_loaded' ? 'Watcher Off' : 'In Sync';
    const baseSha = (pw && pw.baseline_sha256) ? ` · sha ${pw.baseline_sha256.slice(0, 8)}` : '';
    btn.title = `Watching ${(pw && pw.path) || 'parms.ini'} against startup config${baseSha}`;
}

function handleHeaderParmsRestartClick() {
    if (_gracefulRestartInFlight) return;
    const pw = window._latestParmsWatcherStatus;
    if (!pw || !pw.changed) return;
    openGracefulRestartModal({ fromEditor: false, watcher: pw });
}

function _syncParmsEditorSyncBadge(watcher) {
    const syncBadge = document.getElementById('parmsEditorSyncBadge');
    const exitRestartBtn = document.getElementById('btnParmsEditorExitRestart');
    const changed = Boolean((watcher && watcher.changed) || _parmsEditorState.savedSinceOpen);
    if (syncBadge) {
        if (changed) {
            syncBadge.textContent = 'Restart Recommended';
            syncBadge.className = 'text-[10px] mono px-2 py-0.5 rounded-full bg-amber-500/20 text-amber-200 border border-amber-400/60';
        } else {
            syncBadge.textContent = 'In Sync';
            syncBadge.className = 'text-[10px] mono px-2 py-0.5 rounded-full bg-emerald-500/15 text-emerald-300 border border-emerald-500/35';
        }
    }
    if (exitRestartBtn) {
        exitRestartBtn.classList.toggle('hidden', !changed);
    }
}

function _populateParmsEditorSections(sections) {
    const sel = document.getElementById('parmsEditorSectionSelect');
    if (!sel) return;
    const list = Array.isArray(sections) ? sections : [];
    const options = ['<option value="">Jump to [section]...</option>'];
    for (const item of list) {
        if (!item || !item.name) continue;
        const escName = escSvg(String(item.name));
        options.push(`<option value="${escName}">[${escName}] (L${Number(item.line || 1)})</option>`);
    }
    sel.innerHTML = options.join('');
}

function _updateParmsEditorDirtyMeta() {
    const ta = document.getElementById('parmsEditorTextarea');
    const meta = document.getElementById('parmsEditorDirtyMeta');
    const saveBtn = document.getElementById('btnParmsEditorSave');
    if (!ta || !meta) return;

    if (_parmsEditorState.loading) {
        meta.className = 'text-[11px] mono temp-info-blink';
        meta.textContent = 'Loading configured parms.ini...';
        if (saveBtn) saveBtn.disabled = true;
        return;
    }
    if (_parmsEditorState.saving) {
        meta.className = 'text-[11px] mono temp-info-blink';
        meta.textContent = 'Saving parms.ini changes...';
        if (saveBtn) {
            saveBtn.disabled = true;
            saveBtn.textContent = 'Saving...';
        }
        return;
    }
    meta.className = 'text-[11px] mono text-slate-400';
    const cur = ta.value || '';
    const lineCount = cur ? cur.split('\n').length : 0;
    const dirty = _parmsEditorState.loaded && cur !== _parmsEditorState.originalText;
    const savedTag = _parmsEditorState.savedSinceOpen ? ' · Saved to disk' : '';
    if (dirty) {
        meta.innerHTML = `<span class="text-amber-300 font-semibold">Unsaved edits</span> · ${lineCount} lines · Cancel exits without modifying file${savedTag}`;
    } else if (_parmsEditorState.savedSinceOpen) {
        meta.innerHTML = `<span class="text-emerald-300 font-semibold">Saved</span> · ${lineCount} lines · Restart recommended for changes to take effect`;
    } else {
        meta.textContent = `${lineCount} lines · Unmodified (${_parmsEditorState.redactedCount} secret field${_parmsEditorState.redactedCount === 1 ? '' : 's'} masked)`;
    }
    if (saveBtn) {
        saveBtn.disabled = _parmsEditorState.saving || !_parmsEditorState.loaded;
        saveBtn.textContent = _parmsEditorState.saving ? 'Saving...' : 'Save Changes';
    }
}

function syncParmsEditorHighlightScroll() {
    const ta = document.getElementById('parmsEditorTextarea');
    const backdrop = document.getElementById('parmsEditorHighlightBackdrop');
    if (!ta || !backdrop) return;
    const sx = Math.round(ta.scrollLeft || 0);
    const sy = Math.round(ta.scrollTop || 0);
    backdrop.style.transform = `translate3d(${-sx}px, ${-sy}px, 0)`;
}

function _clearParmsEditorErrors(clearBanner = true) {
    const backdrop = document.getElementById('parmsEditorHighlightBackdrop');
    const wrap = document.getElementById('parmsEditorEditorWrap');
    const banner = document.getElementById('parmsEditorErrorBanner');
    const summaryEl = document.getElementById('parmsEditorErrorSummary');
    const listEl = document.getElementById('parmsEditorErrorList');
    const hintEl = document.getElementById('parmsEditorErrorHint');

    if (backdrop) {
        backdrop.innerHTML = '';
    }
    if (wrap) {
        wrap.classList.remove('border-rose-500/75');
        wrap.classList.add('border-slate-800');
    }
    if (clearBanner) {
        _parmsEditorState.validationErrors = [];
        _parmsEditorState.lastFailedText = null;
        _parmsEditorState.highlightsDirty = false;
        _parmsEditorState.activeErrorIndex = -1;
        if (banner) banner.classList.add('hidden');
        if (summaryEl) summaryEl.textContent = '';
        if (listEl) {
            listEl.innerHTML = '';
            listEl.classList.add('hidden');
        }
        if (hintEl) hintEl.textContent = 'Click an item to jump & highlight';
    }
}

function _resolveParmsErrorSpan(err, lineText) {
    const rawLine = String(lineText || '');
    const len = rawLine.length;
    if (len === 0) return [0, 0];
    const sc = (err && err.value_start_col !== undefined && err.value_start_col !== null) ? Number(err.value_start_col) : -1;
    const ec = (err && err.value_end_col !== undefined && err.value_end_col !== null) ? Number(err.value_end_col) : -1;
    if (Number.isFinite(sc) && Number.isFinite(ec) && sc >= 0 && ec > sc && ec <= len) {
        return [sc, ec];
    }
    const eqIdx = rawLine.indexOf('=');
    if (eqIdx >= 0) {
        const rhs = rawLine.slice(eqIdx + 1);
        const leadWs = rhs.length - rhs.trimStart().length;
        const valStart = eqIdx + 1 + leadWs;
        const trimmedEnd = rawLine.trimEnd().length;
        if (trimmedEnd > valStart) {
            return [valStart, trimmedEnd];
        }
    }
    const trimS = rawLine.length - rawLine.trimStart().length;
    const trimE = rawLine.trimEnd().length;
    return trimE > trimS ? [trimS, trimE] : [0, len];
}

function _renderParmsEditorHighlights() {
    const ta = document.getElementById('parmsEditorTextarea');
    const backdrop = document.getElementById('parmsEditorHighlightBackdrop');
    const wrap = document.getElementById('parmsEditorEditorWrap');
    if (!ta || !backdrop) return;

    const errors = Array.isArray(_parmsEditorState.validationErrors) ? _parmsEditorState.validationErrors : [];
    if (errors.length === 0 || _parmsEditorState.highlightsDirty) {
        backdrop.innerHTML = '';
        if (wrap) {
            wrap.classList.remove('border-rose-500/75');
            wrap.classList.add('border-slate-800');
        }
        return;
    }

    const lines = String(ta.value || '').split('\n');
    const byLine = new Map();
    errors.forEach((err, idx) => {
        const ln = Number(err && err.line);
        if (!Number.isFinite(ln) || ln < 1 || ln > lines.length) return;
        if (!byLine.has(ln)) byLine.set(ln, []);
        byLine.get(ln).push({ err, idx });
    });

    if (byLine.size === 0) {
        backdrop.innerHTML = '';
        return;
    }

    if (wrap) {
        wrap.classList.remove('border-slate-800');
        wrap.classList.add('border-rose-500/75');
    }

    const activeIdx = _parmsEditorState.activeErrorIndex;
    const htmlLines = [];
    for (let i = 0; i < lines.length; i += 1) {
        const lineNo = i + 1;
        const lineText = lines[i];
        const entries = byLine.get(lineNo);
        if (!entries) {
            htmlLines.push(`<span class="block min-w-full">${lineText.length ? escSvg(lineText) : '&nbsp;'}</span>`);
            continue;
        }

        const ranges = entries
            .map(({ err, idx }) => {
                const [s, e] = _resolveParmsErrorSpan(err, lineText);
                return { s, e, isActive: idx === activeIdx };
            })
            .filter((r) => r.e > r.s)
            .sort((a, b) => (a.s - b.s) || (b.e - a.e));

        const hasActive = entries.some((item) => item.idx === activeIdx);
        const lineCls = hasActive
            ? 'block min-w-full bg-rose-500/20 shadow-[inset_3px_0_0_0_rgba(251,191,36,0.95)]'
            : 'block min-w-full bg-rose-500/15 shadow-[inset_3px_0_0_0_rgba(244,63,94,0.95)]';

        if (!ranges.length) {
            htmlLines.push(`<span class="${lineCls}">${lineText.length ? escSvg(lineText) : '&nbsp;'}</span>`);
            continue;
        }

        let cursor = 0;
        let buf = '';
        for (const r of ranges) {
            const s = Math.max(cursor, Math.min(r.s, lineText.length));
            const e = Math.max(s, Math.min(r.e, lineText.length));
            if (s > cursor) {
                buf += escSvg(lineText.slice(cursor, s));
            }
            if (e > s) {
                const markCls = r.isActive
                    ? 'bg-rose-500/55 text-transparent ring-1 ring-amber-300 rounded-sm'
                    : 'bg-rose-500/40 text-transparent ring-1 ring-rose-400/90 rounded-sm';
                buf += `<mark class="${markCls}">${escSvg(lineText.slice(s, e))}</mark>`;
                cursor = e;
            }
        }
        if (cursor < lineText.length) {
            buf += escSvg(lineText.slice(cursor));
        }
        htmlLines.push(`<span class="${lineCls}">${buf || '&nbsp;'}</span>`);
    }

    backdrop.innerHTML = htmlLines.join('');
    syncParmsEditorHighlightScroll();
}

function focusParmsEditorError(idx) {
    const errList = Array.isArray(_parmsEditorState.validationErrors) ? _parmsEditorState.validationErrors : [];
    if (idx < 0 || idx >= errList.length) return;
    const err = errList[idx];
    _parmsEditorState.activeErrorIndex = idx;

    const listEl = document.getElementById('parmsEditorErrorList');
    if (listEl) {
        const rows = listEl.querySelectorAll('[data-parms-err-idx]');
        rows.forEach((btn) => {
            const bIdx = Number(btn.getAttribute('data-parms-err-idx'));
            btn.classList.toggle('bg-rose-900/40', bIdx === idx);
            btn.classList.toggle('hover:bg-rose-900/25', bIdx !== idx);
        });
    }
    _renderParmsEditorHighlights();

    const ta = document.getElementById('parmsEditorTextarea');
    if (!ta) return;
    const txt = String(ta.value || '');
    const lines = txt.split('\n');
    let targetIdx = Number(err.line || 1) - 1;
    if (targetIdx < 0 || targetIdx >= lines.length) {
        targetIdx = 0;
    }

    if (_parmsEditorState.highlightsDirty && err.key) {
        const wantSec = String(err.section || '').trim().toLowerCase();
        const wantKey = String(err.key || '').trim().toLowerCase();
        let curSec = '';
        for (let i = 0; i < lines.length; i += 1) {
            const trimmed = lines[i].trim();
            if (!trimmed || trimmed.startsWith(';') || trimmed.startsWith('#')) continue;
            const secM = trimmed.match(/^\[([^\]]+)\]/);
            if (secM) {
                curSec = secM[1].trim().toLowerCase();
                continue;
            }
            const eqPos = lines[i].indexOf('=');
            if (eqPos > 0) {
                const kName = lines[i].slice(0, eqPos).trim().toLowerCase();
                if (kName === wantKey && (!wantSec || wantSec.startsWith('_') || curSec === wantSec)) {
                    targetIdx = i;
                    break;
                }
            }
        }
    }

    let lineOffset = 0;
    for (let i = 0; i < targetIdx; i += 1) {
        lineOffset += lines[i].length + 1;
    }
    const lineText = lines[targetIdx] || '';
    const [colS, colE] = _parmsEditorState.highlightsDirty
        ? _resolveParmsErrorSpan({ key: err.key }, lineText)
        : _resolveParmsErrorSpan(err, lineText);

    const selStart = lineOffset + Math.max(0, Math.min(colS, lineText.length));
    const selEnd = lineOffset + Math.max(colS, Math.min(colE, lineText.length));

    ta.focus();
    if (typeof ta.setSelectionRange === 'function') {
        ta.setSelectionRange(selStart, selEnd);
    }

    let lineHeightPx = 19.5;
    try {
        const cs = window.getComputedStyle(ta);
        const parsedLh = parseFloat(cs && cs.lineHeight ? cs.lineHeight : '');
        if (Number.isFinite(parsedLh) && parsedLh > 8) {
            lineHeightPx = parsedLh;
        }
    } catch (_) {}

    const viewH = ta.clientHeight || 320;
    ta.scrollTop = Math.max(0, Math.round(targetIdx * lineHeightPx - viewH * 0.35));
    if (colS > 40) {
        const approxCharW = 7.2;
        ta.scrollLeft = Math.max(0, Math.round(colS * approxCharW - (ta.clientWidth || 500) * 0.35));
    } else {
        ta.scrollLeft = 0;
    }
    syncParmsEditorHighlightScroll();
}

function _renderParmsEditorErrors(summaryMessage, errors) {
    const banner = document.getElementById('parmsEditorErrorBanner');
    const summaryEl = document.getElementById('parmsEditorErrorSummary');
    const listEl = document.getElementById('parmsEditorErrorList');
    const hintEl = document.getElementById('parmsEditorErrorHint');
    const ta = document.getElementById('parmsEditorTextarea');

    const errList = Array.isArray(errors) ? errors.filter((e) => e && typeof e === 'object') : [];
    _parmsEditorState.validationErrors = errList;
    _parmsEditorState.lastFailedText = ta ? String(ta.value || '') : '';
    _parmsEditorState.highlightsDirty = false;
    _parmsEditorState.activeErrorIndex = errList.length > 0 ? 0 : -1;

    if (summaryEl) {
        summaryEl.textContent = errList.length > 0
            ? `Save blocked — ${errList.length} validation error${errList.length === 1 ? '' : 's'} found (parms.ini was not modified)`
            : (summaryMessage || 'Failed to save parms.ini.');
    }
    if (hintEl) {
        hintEl.textContent = errList.length > 0
            ? 'Click any item below to jump to & highlight its value'
            : '';
    }
    if (listEl) {
        if (errList.length > 0) {
            listEl.innerHTML = errList.map((err, idx) => {
                const lineBadge = err.line
                    ? `<span class="px-1.5 py-0.5 rounded bg-rose-500/25 text-rose-200 border border-rose-400/40 mono text-[10px] font-bold shrink-0">L${Number(err.line)}</span>`
                    : '';
                const secKey = (err.section && err.key)
                    ? `[${escSvg(err.section)}] ${escSvg(err.key)}`
                    : (err.section ? `[${escSvg(err.section)}]` : 'parms.ini');
                const valPill = (err.value !== undefined && err.value !== null && String(err.value).length > 0)
                    ? `<code class="px-1.5 py-0.5 rounded bg-rose-500/30 border border-rose-400/50 text-amber-200 mono text-[10px] break-all">${escSvg(String(err.value))}</code>`
                    : '';
                const reasonText = escSvg(err.reason || summaryMessage || 'Invalid value.');
                const activeCls = idx === 0 ? 'bg-rose-900/40' : 'hover:bg-rose-900/25';
                return `<button type="button" data-parms-err-idx="${idx}" onclick="focusParmsEditorError(${idx})" class="w-full text-left px-3 py-2 flex items-start gap-2 transition cursor-pointer ${activeCls}">`
                    + lineBadge
                    + `<div class="min-w-0 flex-1 space-y-0.5">`
                    + `<div class="flex flex-wrap items-center gap-1.5 text-[11px]"><span class="mono font-bold text-white">${secKey}</span>${valPill}</div>`
                    + `<div class="text-[11px] text-rose-200/95 leading-snug break-words">${reasonText}</div>`
                    + `</div></button>`;
            }).join('');
            listEl.classList.remove('hidden');
        } else {
            listEl.innerHTML = '';
            listEl.classList.add('hidden');
        }
    }
    if (banner) banner.classList.remove('hidden');

    _renderParmsEditorHighlights();
    if (errList.length > 0) {
        focusParmsEditorError(0);
    }
}

function onParmsEditorInput() {
    if (Array.isArray(_parmsEditorState.validationErrors) && _parmsEditorState.validationErrors.length > 0) {
        _parmsEditorState.highlightsDirty = true;
        _clearParmsEditorErrors(false);
        const hintEl = document.getElementById('parmsEditorErrorHint');
        if (hintEl) hintEl.textContent = 'Edited — click Save Changes to re-validate';
    } else {
        const errEl = document.getElementById('parmsEditorErrorBanner');
        if (errEl && !errEl.classList.contains('hidden')) {
            _clearParmsEditorErrors(true);
        }
    }
    syncParmsEditorHighlightScroll();
    _updateParmsEditorDirtyMeta();
}

function jumpToParmsEditorSection(secName) {
    if (!secName) return;
    const ta = document.getElementById('parmsEditorTextarea');
    if (!ta) return;
    const txt = ta.value || '';
    const lines = txt.split('\n');
    const targetPrefix = `[${String(secName).trim().toLowerCase()}]`;
    let offset = 0;
    let foundIdx = -1;
    let foundLine = 0;
    for (let i = 0; i < lines.length; i += 1) {
        const stripped = lines[i].trim().toLowerCase();
        if (stripped === targetPrefix || stripped.startsWith(`${targetPrefix};`) || stripped.startsWith(`${targetPrefix}#`) || stripped.startsWith(`${targetPrefix} `)) {
            foundIdx = offset;
            foundLine = i;
            break;
        }
        offset += lines[i].length + 1;
    }
    if (foundIdx >= 0) {
        ta.focus();
        ta.setSelectionRange(foundIdx, foundIdx + lines[foundLine].length);
        const totalLines = Math.max(1, lines.length);
        const ratio = foundLine / totalLines;
        ta.scrollTop = Math.max(0, Math.floor(ta.scrollHeight * ratio - 36));
        syncParmsEditorHighlightScroll();
    }
}

async function openParmsEditorModal() {
    const modal = document.getElementById('parmsEditorModal');
    if (!modal) return;
    const okEl = document.getElementById('parmsEditorSuccessBanner');
    const ta = document.getElementById('parmsEditorTextarea');
    _clearParmsEditorErrors(true);
    if (okEl) okEl.classList.add('hidden');
    _parmsEditorState.savedSinceOpen = false;
    _parmsEditorState.loaded = false;
    _parmsEditorState.originalText = '';
    if (ta) ta.value = '';
    modal.classList.remove('hidden');
    await loadParmsEditorContent(true);
    if (ta && _parmsEditorState.loaded) {
        ta.focus();
        ta.setSelectionRange(0, 0);
        ta.scrollTop = 0;
        ta.scrollLeft = 0;
        syncParmsEditorHighlightScroll();
    }
}

async function loadParmsEditorContent(_force = false) {
    if (_parmsEditorState.loading || _parmsEditorState.saving) return;
    const ta = document.getElementById('parmsEditorTextarea');
    const sub = document.getElementById('parmsEditorSubtitle');
    const fileBadge = document.getElementById('parmsEditorFileBadge');
    const redBadge = document.getElementById('parmsEditorRedactedBadge');
    const reloadBtn = document.getElementById('btnParmsEditorReload');

    _parmsEditorState.loading = true;
    if (reloadBtn) reloadBtn.disabled = true;
    if (sub) {
        sub.textContent = 'Loading configured parms.ini...';
        sub.classList.add('temp-info-blink');
    }
    _clearParmsEditorErrors(true);
    _updateParmsEditorDirtyMeta();

    try {
        const res = await fetch(`/api/parms/ini?_ts=${Date.now()}`, { cache: 'no-store' });
        const data = await res.json().catch(() => ({}));
        if (!res.ok || data.status !== 'ok') {
            throw new Error(data.message || `Failed to load parms.ini (HTTP ${res.status})`);
        }
        const content = String(data.content || '');
        _parmsEditorState.loaded = true;
        _parmsEditorState.originalText = content;
        _parmsEditorState.path = String(data.path || 'lib/parms.ini');
        _parmsEditorState.filename = String(data.filename || 'parms.ini');
        _parmsEditorState.redactedCount = Number(data.redacted_key_count || 0);
        _parmsEditorState.sections = Array.isArray(data.sections) ? data.sections : [];
        _parmsEditorState.watcher = data.watcher || null;

        if (ta) {
            ta.value = content;
            syncParmsEditorHighlightScroll();
        }
        if (fileBadge) fileBadge.textContent = _parmsEditorState.filename;
        if (redBadge) {
            const rc = _parmsEditorState.redactedCount;
            redBadge.textContent = `${rc} Secret${rc === 1 ? '' : 's'} Redacted`;
        }
        if (sub) {
            const kb = (Number(data.size_bytes || 0) / 1024).toFixed(1);
            const shaShort = data.sha256 ? String(data.sha256).slice(0, 8) : '--';
            const modStr = data.mtime_utc ? fmtShortLocal(data.mtime_utc) : '--';
            sub.classList.remove('temp-info-blink');
            sub.textContent = `${_parmsEditorState.path} · ${kb} KB · sha ${shaShort} · modified ${modStr}`;
        }
        _populateParmsEditorSections(_parmsEditorState.sections);
        if (data.watcher) {
            renderParmsWatcherHeader(data.watcher);
        }
        _syncParmsEditorSyncBadge(data.watcher || window._latestParmsWatcherStatus);
    } catch (err) {
        if (sub) sub.classList.remove('temp-info-blink');
        _renderParmsEditorErrors((err && err.message) ? err.message : 'Unable to load parms.ini.', []);
    } finally {
        _parmsEditorState.loading = false;
        if (reloadBtn) reloadBtn.disabled = false;
        _updateParmsEditorDirtyMeta();
    }
}

async function saveParmsEditorChanges() {
    if (_parmsEditorState.loading || _parmsEditorState.saving || !_parmsEditorState.loaded) return;
    const ta = document.getElementById('parmsEditorTextarea');
    const okEl = document.getElementById('parmsEditorSuccessBanner');
    const okTextEl = document.getElementById('parmsEditorSuccessText');
    const reloadBtn = document.getElementById('btnParmsEditorReload');
    const content = ta ? String(ta.value || '') : '';

    _parmsEditorState.saving = true;
    if (reloadBtn) reloadBtn.disabled = true;
    _clearParmsEditorErrors(true);
    if (okEl) okEl.classList.add('hidden');
    _updateParmsEditorDirtyMeta();

    try {
        const res = await fetch('/api/parms/ini', {
            method: 'POST',
            headers: {
                'Content-Type': 'application/json',
                'X-Requested-With': 'XMLHttpRequest',
            },
            body: JSON.stringify({ content }),
        });
        const data = await res.json().catch(() => ({}));
        if (!res.ok || data.status !== 'ok') {
            const saveErr = new Error(data.message || `Save failed (HTTP ${res.status})`);
            saveErr.validationErrors = Array.isArray(data.errors) ? data.errors : [];
            throw saveErr;
        }

        _clearParmsEditorErrors(true);
        const nextContent = String(data.content !== undefined ? data.content : content);
        _parmsEditorState.originalText = nextContent;
        _parmsEditorState.redactedCount = Number(data.redacted_key_count ?? _parmsEditorState.redactedCount);
        _parmsEditorState.sections = Array.isArray(data.sections) ? data.sections : _parmsEditorState.sections;
        _parmsEditorState.watcher = data.watcher || _parmsEditorState.watcher;

        if (ta) {
            const scrollTop = ta.scrollTop;
            const scrollLeft = ta.scrollLeft;
            ta.value = nextContent;
            ta.scrollTop = scrollTop;
            ta.scrollLeft = scrollLeft;
            syncParmsEditorHighlightScroll();
        }
        const sub = document.getElementById('parmsEditorSubtitle');
        if (sub) {
            const kb = (Number(data.size_bytes || 0) / 1024).toFixed(1);
            const shaShort = data.sha256 ? String(data.sha256).slice(0, 8) : '--';
            const modStr = data.mtime_utc ? fmtShortLocal(data.mtime_utc) : '--';
            sub.textContent = `${data.path || _parmsEditorState.path} · ${kb} KB · sha ${shaShort} · modified ${modStr}`;
        }
        const redBadge = document.getElementById('parmsEditorRedactedBadge');
        if (redBadge) {
            const rc = _parmsEditorState.redactedCount;
            redBadge.textContent = `${rc} Secret${rc === 1 ? '' : 's'} Redacted`;
        }
        _populateParmsEditorSections(_parmsEditorState.sections);

        if (data.watcher) {
            renderParmsWatcherHeader(data.watcher);
        }
        if (data.wrote_file || (data.watcher && data.watcher.changed)) {
            _parmsEditorState.savedSinceOpen = true;
            if (okTextEl) {
                okTextEl.textContent = data.message || 'Saved parms.ini. Graceful restart is available when ready.';
            }
            if (okEl) okEl.classList.remove('hidden');
        } else {
            if (okEl) okEl.classList.add('hidden');
        }
        _syncParmsEditorSyncBadge(data.watcher || window._latestParmsWatcherStatus);
        showToast(data.message || 'parms.ini updated.', 'success');
        if (typeof fetchAllData === 'function') {
            fetchAllData(true).catch(() => {});
        }
    } catch (err) {
        const structuredErrors = (err && Array.isArray(err.validationErrors)) ? err.validationErrors : [];
        _renderParmsEditorErrors(
            (err && err.message) ? err.message : 'Failed to save parms.ini.',
            structuredErrors
        );
    } finally {
        _parmsEditorState.saving = false;
        if (reloadBtn) reloadBtn.disabled = false;
        _updateParmsEditorDirtyMeta();
    }
}

function cancelParmsEditorModal() {
    if (_parmsEditorState.saving) return;
    const modal = document.getElementById('parmsEditorModal');
    if (modal) modal.classList.add('hidden');
    if (_parmsEditorState.savedSinceOpen) {
        openGracefulRestartModal({
            fromEditor: true,
            watcher: _parmsEditorState.watcher || window._latestParmsWatcherStatus,
        });
    }
}

function exitParmsEditorWithoutRestart() {
    if (_parmsEditorState.saving) return;
    const modal = document.getElementById('parmsEditorModal');
    if (modal) modal.classList.add('hidden');
}

function requestCloseParmsEditorModal() {
    if (_parmsEditorState.saving) return;
    const modal = document.getElementById('parmsEditorModal');
    if (modal) modal.classList.add('hidden');
    const pw = _parmsEditorState.watcher || window._latestParmsWatcherStatus;
    if (_parmsEditorState.savedSinceOpen && pw && pw.changed) {
        openGracefulRestartModal({ fromEditor: true, watcher: pw });
    }
}

function promptGracefulRestartFromEditor() {
    const pw = _parmsEditorState.watcher || window._latestParmsWatcherStatus;
    const modal = document.getElementById('parmsEditorModal');
    if (modal) modal.classList.add('hidden');
    openGracefulRestartModal({ fromEditor: true, watcher: pw });
}

function openGracefulRestartModal(opts = {}) {
    const modal = document.getElementById('gracefulRestartModal');
    if (!modal) return;
    const pw = opts.watcher || window._latestParmsWatcherStatus || {};
    const fromEditor = Boolean(opts.fromEditor);

    const subtitleEl = document.getElementById('gracefulRestartSubtitle');
    const descEl = document.getElementById('gracefulRestartDesc');
    const fileEl = document.getElementById('gracefulRestartFileVal');
    const srcEl = document.getElementById('gracefulRestartSourceVal');
    const timeEl = document.getElementById('gracefulRestartTimeVal');
    const shaEl = document.getElementById('gracefulRestartShaVal');
    const errBox = document.getElementById('gracefulRestartErrorBox');
    const progBox = document.getElementById('gracefulRestartProgressBox');
    const cancelBtn = document.getElementById('btnGracefulRestartCancel');
    const confirmBtn = document.getElementById('btnGracefulRestartConfirm');
    const closeX = document.getElementById('btnGracefulRestartCloseX');

    if (subtitleEl) {
        subtitleEl.textContent = fromEditor
            ? 'Your parms.ini edits are saved — restart engine to apply them'
            : 'Apply updated parms.ini configuration cleanly';
    }
    if (descEl) {
        descEl.innerHTML = fromEditor
            ? 'Your changes to <code class="mono text-amber-300">parms.ini</code> have been saved. Would you like to perform a graceful restart now so all running services reload the updated configuration?'
            : 'The configured <code class="mono text-amber-300">parms.ini</code> file has changed since startup. Gracefully restarting cleanly shuts down active tasks, flushes option history caches, and re-launches the engine.';
    }
    if (fileEl) fileEl.textContent = pw.filename || pw.path || 'parms.ini';
    if (srcEl) srcEl.textContent = pw.change_source || (fromEditor ? 'dashboard_editor' : 'background');
    if (timeEl) timeEl.textContent = pw.changed_detected_utc ? fmtShortLocal(pw.changed_detected_utc) : 'Just now';
    if (shaEl) {
        const b = pw.baseline_sha256 ? String(pw.baseline_sha256).slice(0, 8) : '--';
        const c = pw.current_sha256 ? String(pw.current_sha256).slice(0, 8) : '--';
        shaEl.textContent = `${b} → ${c}`;
    }
    if (errBox) { errBox.classList.add('hidden'); errBox.textContent = ''; }
    if (progBox) progBox.classList.add('hidden');
    if (cancelBtn) {
        cancelBtn.disabled = false;
        cancelBtn.textContent = fromEditor ? 'Exit Without Restarting' : 'Not Now';
    }
    if (confirmBtn) {
        confirmBtn.disabled = false;
        confirmBtn.textContent = 'Restart Engine Now';
    }
    if (closeX) closeX.disabled = false;
    modal.classList.remove('hidden');
}

function closeGracefulRestartModal() {
    if (_gracefulRestartInFlight) return;
    const modal = document.getElementById('gracefulRestartModal');
    if (modal) modal.classList.add('hidden');
}

async function confirmGracefulRestart() {
    if (_gracefulRestartInFlight) return;
    _gracefulRestartInFlight = true;

    const errBox = document.getElementById('gracefulRestartErrorBox');
    const progBox = document.getElementById('gracefulRestartProgressBox');
    const progText = document.getElementById('gracefulRestartProgressText');
    const cancelBtn = document.getElementById('btnGracefulRestartCancel');
    const confirmBtn = document.getElementById('btnGracefulRestartConfirm');
    const closeX = document.getElementById('btnGracefulRestartCloseX');

    if (errBox) { errBox.classList.add('hidden'); errBox.textContent = ''; }
    if (progBox) progBox.classList.remove('hidden');
    if (progText) progText.textContent = 'Sending graceful restart signal...';
    if (cancelBtn) cancelBtn.disabled = true;
    if (confirmBtn) { confirmBtn.disabled = true; confirmBtn.textContent = 'Restarting...'; }
    if (closeX) closeX.disabled = true;
    renderParmsWatcherHeader({ ...(window._latestParmsWatcherStatus || {}), restarting: true });

    const prevRunId = String(
        (document.getElementById('runIdBadge') && document.getElementById('runIdBadge').textContent)
        || (_DASH_CFG && _DASH_CFG.runId)
        || ''
    ).trim();

    try {
        const res = await _nativeFetch('/cli/restart', {
            method: 'POST',
            credentials: 'same-origin',
            headers: {
                'Content-Type': 'application/json',
                'X-Requested-With': 'XMLHttpRequest',
            },
            body: JSON.stringify({ reason: 'dashboard_parms_restart' }),
        });
        if (res && res.status === 401 && DASHBOARD_AUTH_ENABLED) {
            window.location.replace(_buildLoginRedirectUrl());
            return;
        }
        const data = await res.json().catch(() => ({}));
        if (!res.ok || data.status !== 'ok') {
            throw new Error(data.message || `Restart request failed (HTTP ${res.status})`);
        }
        const targetPrevRun = String(data.previous_run_id || prevRunId).trim();
        _stopPollingTimers();
        if (progText) progText.textContent = 'Stopping tasks and re-launching engine...';

        const startedMs = Date.now();
        const pollReconnect = async () => {
            const elapsedSec = Math.max(1, Math.round((Date.now() - startedMs) / 1000));
            if (elapsedSec > 60) {
                _gracefulRestartInFlight = false;
                if (progBox) progBox.classList.add('hidden');
                if (errBox) {
                    errBox.textContent = 'Timed out waiting for restarted engine after 60s. Click Refresh or reload the page once the service is up.';
                    errBox.classList.remove('hidden');
                }
                if (cancelBtn) cancelBtn.disabled = false;
                if (confirmBtn) { confirmBtn.disabled = false; confirmBtn.textContent = 'Retry Restart'; }
                if (closeX) closeX.disabled = false;
                return;
            }
            try {
                const probe = await _nativeFetch(`/cli/status?_ts=${Date.now()}`, {
                    cache: 'no-store',
                    credentials: 'same-origin',
                });
                if (probe && probe.status === 401) {
                    if (progText) progText.textContent = 'Engine restarted. Redirecting to login...';
                    setTimeout(() => window.location.replace(_buildLoginRedirectUrl()), 300);
                    return;
                }
                if (probe && probe.ok) {
                    const body = await probe.json().catch(() => null);
                    const nextRun = body && body.metrics && body.metrics.run_id ? String(body.metrics.run_id).trim() : '';
                    if (nextRun && (!targetPrevRun || nextRun !== targetPrevRun || elapsedSec >= 4)) {
                        if (progText) progText.textContent = `Engine online (Run ${nextRun}). Reloading dashboard...`;
                        setTimeout(() => window.location.reload(), 350);
                        return;
                    }
                }
            } catch (_) {
                if (progText) progText.textContent = `Waiting for restarted engine to bind (${elapsedSec}s)...`;
            }
            setTimeout(pollReconnect, 1000);
        };
        setTimeout(pollReconnect, 900);
    } catch (err) {
        _gracefulRestartInFlight = false;
        renderParmsWatcherHeader(window._latestParmsWatcherStatus);
        if (progBox) progBox.classList.add('hidden');
        if (errBox) {
            errBox.textContent = (err && err.message) ? err.message : 'Graceful restart failed.';
            errBox.classList.remove('hidden');
        }
        if (cancelBtn) cancelBtn.disabled = false;
        if (confirmBtn) { confirmBtn.disabled = false; confirmBtn.textContent = 'Restart Engine Now'; }
        if (closeX) closeX.disabled = false;
    }
}

document.addEventListener('keydown', (e) => {
    const restartModal = document.getElementById('gracefulRestartModal');
    if (restartModal && !restartModal.classList.contains('hidden')) {
        if (e.key === 'Escape') {
            e.preventDefault();
            e.stopImmediatePropagation();
            closeGracefulRestartModal();
        }
        return;
    }
    const parmsModal = document.getElementById('parmsEditorModal');
    if (parmsModal && !parmsModal.classList.contains('hidden')) {
        if ((e.ctrlKey || e.metaKey) && String(e.key || '').toLowerCase() === 's') {
            e.preventDefault();
            e.stopImmediatePropagation();
            saveParmsEditorChanges();
            return;
        }
        if (e.key === 'Escape') {
            e.preventDefault();
            e.stopImmediatePropagation();
            requestCloseParmsEditorModal();
        }
    }
}, true);


let _candResizeTimer = null;
function _bindKinematicsTableResizeSync() {
    if (typeof window === 'undefined' || typeof window.addEventListener !== 'function') return;
    if (window._kinematicsTableResizeBound) return;
    window._kinematicsTableResizeBound = true;
    window.addEventListener('resize', () => {
        if (!candidateBuyRowsEnabled) return;
        if (_candResizeTimer) clearTimeout(_candResizeTimer);
        _candResizeTimer = setTimeout(() => {
            _candResizeTimer = null;
            _syncKinematicsTableWindowHeight();
        }, 120);
    });
}

// Initialize engine telemetry loop once all dashboard script modules are loaded
function initDashboardApp() {
    syncTrackerCadenceButtons();
    syncTracker5sTimer();
    updateSortHeaderIndicators();
    syncCandidateToggleButton();
    _bindKinematicsTableResizeSync();
    openWorkspaceView(_resolveInitialWorkspaceView(), false);
    fetchAllData();
    fetchMinuteSummaries();
    _fetchDataTimer = setInterval(fetchAllData, 2500);
    _fetchSummariesTimer = setInterval(fetchMinuteSummaries, 6000);
    countdownTimer = setInterval(updateCountdown, 1000);
}
