// Modular Feature: Visualize Buy (patterned off Visualize Trades + Inspect panel)
// Self-contained modal, SVG 4-band inspect/gate chart, parms.ini gate cards, and minute-by-minute proximity table.
// To remove this feature: remove this file, its <script> include in dashboard.html, the Actions menu entry in app.js,
// its entry in lib/multistream/templates/__init__.py, and the /api/visualize-buy route + analytics/visualize_buy.py.

(function () {
    'use strict';

    const state = {
        isOpen: false,
        viewMode: 'buy', // 'buy' | 'sqqq'
        stage: 'date_prompt', // 'date_prompt' | 'view'
        symbol: '',
        selectedDate: '',
        todayDate: '',
        defaultDate: '',
        availableDates: [],
        datesLoading: false,
        cadence: (typeof window !== 'undefined' && window._trackerUpdateCadence === '5s') ? '5s' : '1m',
        windowBars: 60, // 20 | 60 | 120 | 240 | 390
        tableFilter: 'all', // 'all' | 'close_or_pass' | 'logged'
        hoverBarIdx: null,
        pinnedBarIdx: null,
        highlightGate: null,
        loading: false,
        error: null,
        payload: null,
        pollTimer: null,
        tickTimer: null,
        chartCols: [],
        chartSvgW: 840,
        buyNowBanner: null,
        viewInFlight: false,
        datesReqSeq: 0,
        viewReqSeq: 0,
        datesAbortCtrl: null,
        viewAbortCtrl: null,
        viewCache: {},
    };

    function _localTodayIso() {
        const d = new Date();
        const pad2 = (n) => String(n).padStart(2, '0');
        return `${d.getFullYear()}-${pad2(d.getMonth() + 1)}-${pad2(d.getDate())}`;
    }

    function _esc(v) {
        if (typeof escSvg === 'function') return escSvg(v);
        return String(v ?? '')
            .replace(/&/g, '&amp;')
            .replace(/</g, '&lt;')
            .replace(/>/g, '&gt;')
            .replace(/"/g, '&quot;');
    }

    function _num(v) {
        if (typeof safeNum === 'function') return safeNum(v);
        if (v === null || v === undefined || typeof v === 'boolean' || v === '') return null;
        const n = Number(v);
        return Number.isFinite(n) ? n : null;
    }

    function _px(v) {
        if (typeof fmtPrice === 'function') return fmtPrice(v);
        const n = _num(v);
        return n === null ? '--' : `$${n.toFixed(2)}`;
    }

    function _fmtSigned(v, dec = 3) {
        const n = _num(v);
        if (n === null) return '--';
        return `${n >= 0 ? '+' : ''}${n.toFixed(dec)}`;
    }

    function _fmtBarClock(bar, withSec = false) {
        if (!bar) return '--';
        const raw = bar.is_live_tick ? (bar.tick_time_utc || bar.timestamp) : (bar.timestamp || bar.tick_time_utc);
        if (!raw) return '--';
        if (typeof fmtTzClock === 'function') {
            return fmtTzClock(raw, withSec ? { hour: '2-digit', minute: '2-digit', second: '2-digit' } : { hour: '2-digit', minute: '2-digit' });
        }
        const m = String(raw).match(/(\d{2}:\d{2}(?::\d{2})?)/);
        return m ? m[1] : String(raw);
    }

    function _displayTzAbbr(cfg) {
        const dc = (typeof window !== 'undefined' && window.__DASHBOARD_CONFIG__) ? window.__DASHBOARD_CONFIG__ : {};
        return String((cfg && (cfg.entry_window_display_tz || cfg.display_tz_label)) || dc.displayTzLabel || 'PST').trim() || 'PST';
    }

    function _fmtBarEtClock(bar, withSec = false) {
        if (!bar) return '';
        const raw = bar.is_live_tick ? (bar.tick_time_utc || bar.timestamp) : (bar.timestamp || bar.tick_time_utc);
        if (!raw) return '';
        const d = new Date(raw);
        if (Number.isNaN(d.getTime())) return '';
        try {
            const opts = withSec
                ? { timeZone: 'America/New_York', hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false, hourCycle: 'h23' }
                : { timeZone: 'America/New_York', hour: '2-digit', minute: '2-digit', hour12: false, hourCycle: 'h23' };
            return `${new Intl.DateTimeFormat('en-US', opts).format(d)} ET`;
        } catch (_e) {
            return '';
        }
    }

    function _fmtBarDualClock(bar, cfg, withSec = false) {
        if (!bar) return '--';
        const dispClock = _fmtBarClock(bar, withSec);
        const abbr = _displayTzAbbr(cfg);
        const upperAbbr = abbr.toUpperCase();
        if (upperAbbr === 'ET' || upperAbbr === 'EST' || upperAbbr === 'EDT') {
            return `${dispClock} ${abbr}`;
        }
        const etClock = _fmtBarEtClock(bar, withSec);
        return etClock ? `${dispClock} ${abbr} (${etClock})` : `${dispClock} ${abbr}`;
    }

    function _convertEtHhmmToDisplayTz(etHhmm, refDateStr) {
        const m = String(etHhmm || '').trim().match(/^(\d{1,2}):(\d{2})$/);
        if (!m) return '';
        const hh = Number(m[1]);
        const mm = Number(m[2]);
        if (!Number.isFinite(hh) || !Number.isFinite(mm) || hh < 0 || hh > 23 || mm < 0 || mm > 59) return '';
        const dc = (typeof window !== 'undefined' && window.__DASHBOARD_CONFIG__) ? window.__DASHBOARD_CONFIG__ : {};
        const targetTz = dc.displayTzIana || 'America/Los_Angeles';
        const dateTxt = String(refDateStr || state.selectedDate || state.todayDate || _localTodayIso()).slice(0, 10);
        const dm = dateTxt.match(/^(\d{4})-(\d{2})-(\d{2})$/);
        const refY = dm ? Number(dm[1]) : new Date().getUTCFullYear();
        const refM = dm ? Number(dm[2]) : (new Date().getUTCMonth() + 1);
        const refD = dm ? Number(dm[3]) : new Date().getUTCDate();
        try {
            let utcMs = Date.UTC(refY, refM - 1, refD, hh, mm, 0, 0);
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
                for (const pt of parts) mp[pt.type] = pt.value;
                const nyAsUtc = Date.UTC(Number(mp.year), Number(mp.month) - 1, Number(mp.day), Number(mp.hour) % 24, Number(mp.minute), 0, 0);
                const targetAsUtc = Date.UTC(refY, refM - 1, refD, hh, mm, 0, 0);
                const delta = targetAsUtc - nyAsUtc;
                if (delta === 0) break;
                utcMs += delta;
            }
            return new Intl.DateTimeFormat('en-US', {
                timeZone: targetTz,
                hour: '2-digit',
                minute: '2-digit',
                hour12: false,
                hourCycle: 'h23',
            }).format(new Date(utcMs));
        } catch (_e) {
            return '';
        }
    }

    function _getEntryWindowSummary(cfg) {
        const c = cfg || {};
        const startEt = String(c.entry_window_start_et || '').trim();
        const endEt = String(c.entry_window_end_et || '').trim();
        const abbr = _displayTzAbbr(c);
        if (!startEt && !endEt) {
            return { enabled: false, abbr, displayRange: '', etRange: '', combined: 'Unrestricted' };
        }
        const etRange = String(c.entry_window_et_range || `${startEt || '*'}–${endEt || '*'} ET`).trim();
        let displayRange = String(c.entry_window_display_range || '').trim();
        if (!displayRange) {
            const upperAbbr = abbr.toUpperCase();
            if (upperAbbr !== 'ET' && upperAbbr !== 'EST' && upperAbbr !== 'EDT') {
                const ds = startEt ? _convertEtHhmmToDisplayTz(startEt) : '*';
                const de = endEt ? _convertEtHhmmToDisplayTz(endEt) : '*';
                if ((startEt && ds) || (endEt && de)) {
                    displayRange = `${ds || '*'}–${de || '*'} ${abbr}`;
                }
            }
        }
        const combined = displayRange ? `${displayRange} (${etRange})` : etRange;
        return { enabled: true, abbr, displayRange, etRange, combined };
    }

    function _fmtBarDateShort(bar) {
        if (!bar || !bar.timestamp) return '';
        const d = new Date(bar.timestamp);
        if (Number.isNaN(d.getTime())) return '';
        const tz = (typeof window !== 'undefined' && window.__DASHBOARD_CONFIG__ && window.__DASHBOARD_CONFIG__.displayTzIana) || undefined;
        try {
            return new Intl.DateTimeFormat('en-US', { month: 'short', day: 'numeric', timeZone: tz }).format(d);
        } catch (_e) {
            return `${d.getMonth() + 1}/${d.getDate()}`;
        }
    }

    function _pTag(name, val) {
        return `<span class="text-slate-400 mono">(${_esc(name)}=<span class="text-indigo-300 font-semibold">${_esc(val)}</span>)</span>`;
    }

    function _toMinIdx(raw) {
        if (!raw) return null;
        const ms = Date.parse(raw);
        return Number.isNaN(ms) ? null : Math.floor(ms / 60000);
    }

    function _eventMinIdx(ev, isCancel = false) {
        if (!ev) return null;
        const order = isCancel
            ? [ev.canceled_at_utc, ev.minute_utc, ev.executed_at_utc, ev.trigger_minute_utc, ev.timestamp]
            : [ev.trigger_minute_utc, ev.minute_utc, ev.executed_at_utc, ev.timestamp];
        for (const cand of order) {
            const m = _toMinIdx(cand);
            if (m !== null) return m;
        }
        return null;
    }

    function _starPts(cx, cy, outerR = 6.3, innerR = 2.6) {
        if (typeof svgStarPoints === 'function') return svgStarPoints(cx, cy, outerR, innerR);
        const pts = [];
        for (let i = 0; i < 10; i++) {
            const ang = -Math.PI / 2 + (i * Math.PI) / 5;
            const r = i % 2 === 0 ? outerR : innerR;
            pts.push(`${(cx + Math.cos(ang) * r).toFixed(1)},${(cy + Math.sin(ang) * r).toFixed(1)}`);
        }
        return pts.join(' ');
    }

    function _isBuySubmitDecision(dec) {
        const u = String(dec || '').toUpperCase();
        return u.includes('QUALIFIED_SUBMITTED') || u.includes('QUALIFIED_DRY_RUN') || u.includes('ORDER_SUBMITTED') || u.includes('DRY_RUN_ORDER');
    }

    function _eventDisplayClock(ev) {
        if (!ev) return '--';
        const raw = ev.canceled_at_utc || ev.executed_at_utc || ev.minute_utc || ev.trigger_minute_utc || ev.timestamp;
        return raw ? _fmtBarClock({ timestamp: raw }, false) : '--';
    }

    function _statusBadgeMeta(status, enabled) {
        const st = String(status || '').toUpperCase();
        if (enabled === false || st === 'DISABLED') {
            return { label: 'DISABLED', cls: 'bg-slate-900/90 text-slate-400 border-slate-700', dot: 'bg-slate-500', barCls: 'bg-slate-600' };
        }
        if (st === 'PASS' || st === 'QUALIFIED') {
            return { label: st === 'QUALIFIED' ? 'QUALIFIED' : 'PASS ✓', cls: 'bg-emerald-500/20 text-emerald-300 border-emerald-500/45', dot: 'bg-emerald-400', barCls: 'bg-emerald-400' };
        }
        if (st === 'CLOSE') {
            return { label: 'CLOSE ~', cls: 'bg-amber-500/20 text-amber-200 border-amber-400/55', dot: 'bg-amber-400', barCls: 'bg-amber-400' };
        }
        if (st === 'N/A') {
            return { label: 'N/A', cls: 'bg-slate-800/90 text-slate-300 border-slate-600/80', dot: 'bg-slate-400', barCls: 'bg-slate-500' };
        }
        return { label: st === 'REJECTED' ? 'WAIT / REJECT' : 'FAIL ✕', cls: 'bg-rose-500/15 text-rose-300 border-rose-500/40', dot: 'bg-rose-400', barCls: 'bg-rose-500' };
    }

    function _ensureModalDom() {
        let modal = document.getElementById('visualizeBuyModal');
        if (modal) return modal;

        modal = document.createElement('div');
        modal.id = 'visualizeBuyModal';
        modal.className = 'fixed inset-0 bg-black/80 backdrop-blur-sm z-[66] hidden flex items-center justify-center p-3 sm:p-5';
        modal.onclick = function (ev) {
            if (ev.target === modal) closeVisualizeBuyModal();
        };
        modal.innerHTML = `
            <div class="bg-slate-900 border border-slate-700 rounded-2xl max-w-[96vw] xl:max-w-[1520px] w-full max-h-[94vh] flex flex-col shadow-2xl overflow-hidden">
                <div class="px-4 py-2.5 bg-slate-950/90 border-b border-slate-800 flex items-start justify-between gap-3 shrink-0">
                    <div class="flex-1 min-w-0 flex flex-wrap items-center justify-between gap-x-3 gap-y-2">
                        <div class="flex flex-wrap items-center gap-3 min-w-0">
                            <div>
                                <h3 class="text-sm font-bold text-white flex flex-wrap items-center gap-2">
                                    <span id="vizBuyTitleDot" class="w-2.5 h-2.5 rounded-full bg-emerald-400"></span>
                                    <span id="vizBuyTitleText">Visualize Buy &amp; Active parms.ini Map</span>
                                    <span id="vizBuyModeBadge" class="inline-flex items-center px-2 py-0.5 rounded bg-slate-900/90 text-slate-300 border border-dashed border-slate-500/75 text-[10px] mono font-semibold uppercase tracking-wide whitespace-nowrap">--</span>
                                    <span id="vizBuyNasdaqChip" class="inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full text-[10px] mono font-semibold bg-slate-800/85 text-slate-200 border border-slate-600/75 whitespace-nowrap"><span class="w-1.5 h-1.5 rounded-full bg-slate-400 shrink-0"></span><span>QQQ --</span></span>
                                    <span id="vizBuyNasdaqOpenChip" class="inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full text-[10px] mono font-semibold bg-slate-800/85 text-slate-200 border border-slate-600/75 whitespace-nowrap" title="NASDAQ Intraday Open / Gap-Fade tracker vs today's 09:30 ET open"><span class="w-1.5 h-1.5 rounded-full bg-slate-400 shrink-0"></span><span>vs Open --</span></span>
                                </h3>
                                <p id="vizBuySubtitle" class="text-[11px] text-slate-400">Minute-by-minute [option_buyer] parms.ini map, enabled status, gate proximity &amp; Inspect kinematics</p>
                            </div>
                        </div>
                        <div class="flex flex-wrap items-center gap-2 flex-1 min-w-[280px] justify-end">
                            <div class="flex items-center gap-1.5 bg-slate-900 border border-slate-800 rounded-lg px-2 py-1">
                                <span class="text-[10px] uppercase tracking-wider text-slate-400 font-semibold">Symbol:</span>
                                <select id="vizBuySymbolSelect" onchange="window._vizBuySelectSymbol(this.value)" class="bg-slate-950 text-cyan-200 mono text-[11px] rounded px-2 py-0.5 border border-slate-700 focus:outline-none focus:border-cyan-500">
                                    <option value="">--</option>
                                </select>
                            </div>
                            <button type="button" id="btnVizBuyChangeDate" onclick="window._vizBuyOpenDatePrompt()" class="hidden px-2.5 py-1 rounded-lg bg-slate-900 hover:bg-slate-800 border border-slate-700 text-[10.5px] mono font-semibold text-cyan-200 transition inline-flex items-center gap-1.5 whitespace-nowrap cursor-pointer" title="Choose a different session or lookback date">
                                <span id="vizBuyDateBadge">--</span>
                                <span class="text-slate-400 underline">Change</span>
                            </button>
                            <div id="vizBuyCadenceGroup" class="inline-flex items-center rounded-lg bg-slate-950 border border-slate-800 p-0.5 text-[10px] mono" role="group" aria-label="Visualize Buy Cadence">
                                <button type="button" id="btnVizBuyCad5s" onclick="window._vizBuySetCadence('5s')" class="px-2 py-0.5 rounded text-slate-400 hover:text-white transition cursor-pointer">5s</button>
                                <button type="button" id="btnVizBuyCad1m" onclick="window._vizBuySetCadence('1m')" class="px-2 py-0.5 rounded bg-cyan-500/20 text-cyan-200 font-semibold transition cursor-pointer">1m</button>
                            </div>
                            <div id="vizBuyCountdownWrap" class="px-2.5 py-1 rounded-lg bg-slate-900 border border-slate-800 text-[11px] text-slate-400 inline-flex items-center gap-1.5" title="Time remaining until next 1-minute bar close">
                                <span>Next Minute:</span>
                                <span id="vizBuyMinuteCountdown" class="mono font-semibold text-amber-300">--s</span>
                            </div>
                            <span id="vizBuySyncBadge" class="inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full text-[10px] mono font-semibold border whitespace-nowrap bg-emerald-500/15 text-emerald-300 border-emerald-500/40"><span class="w-1.5 h-1.5 rounded-full bg-emerald-400 shrink-0"></span><span>1m live sync</span></span>
                            <button type="button" id="btnVizBuyLogShortcut" onclick="window._vizBuyOpenLogs()" class="px-2.5 py-1 rounded bg-emerald-500/15 hover:bg-emerald-500/30 text-emerald-300 border border-emerald-500/35 text-[10px] font-semibold mono transition whitespace-nowrap cursor-pointer">Buy/Sell Log</button>
                            <button type="button" id="btnVizBuyRefresh" onclick="window._vizBuyRefresh(true)" class="px-2.5 py-1 rounded bg-cyan-500/15 hover:bg-cyan-500/30 text-cyan-300 border border-cyan-500/35 text-[10px] font-semibold mono transition whitespace-nowrap cursor-pointer">&#8635; Refresh</button>
                        </div>
                    </div>
                    <button type="button" onclick="closeVisualizeBuyModal()" class="ml-auto shrink-0 w-7 h-7 rounded-lg bg-slate-800 hover:bg-slate-700 text-slate-300 hover:text-white flex items-center justify-center text-base transition cursor-pointer" title="Close">&times;</button>
                </div>
                <div id="vizBuyBody" class="flex-1 min-h-0 overflow-y-auto p-3 sm:p-4 space-y-2.5">
                    <div class="text-xs text-center py-12 mono temp-info-blink">Loading [option_buyer] parms.ini map and minute-by-minute telemetry...</div>
                </div>
            </div>
        `;
        document.body.appendChild(modal);

        document.addEventListener('keydown', function (ev) {
            if (ev.key === 'Escape' && state.isOpen) {
                const buyNowModal = document.getElementById('buyNowConfirmModal');
                if (buyNowModal && !buyNowModal.classList.contains('hidden')) return;
                const logsModal = document.getElementById('optionLogsModal');
                if (logsModal && !logsModal.classList.contains('hidden')) return;
                closeVisualizeBuyModal();
            }
        });
        return modal;
    }

    function _syncHeaderChrome() {
        const modal = document.getElementById('visualizeBuyModal');
        if (!modal) return;
        const p = state.payload;
        const cfg = (p && p.buy_config) ? p.buy_config : {};

        const isSqqq = (state.viewMode === 'sqqq') || Boolean(cfg.is_sqqq_buyer);
        const effTodayChrome = state.todayDate || (p && p.today_date) || _localTodayIso();
        const effSelChrome = state.selectedDate || (p && p.selected_date) || effTodayChrome;
        const isLiveSqqqChrome = isSqqq && state.stage === 'view' && (!effSelChrome || effSelChrome === effTodayChrome);
        const titleDot = document.getElementById('vizBuyTitleDot');
        if (titleDot) {
            titleDot.className = isSqqq
                ? (isLiveSqqqChrome ? 'w-2.5 h-2.5 rounded-full bg-violet-400 animate-pulse' : 'w-2.5 h-2.5 rounded-full bg-violet-400')
                : 'w-2.5 h-2.5 rounded-full bg-emerald-400';
        }
        const titleTxt = document.getElementById('vizBuyTitleText');
        if (titleTxt) {
            titleTxt.textContent = isSqqq
                ? 'Visualize SQQQ & Active [sqqq_buyer] Map'
                : 'Visualize Buy & Active parms.ini Map';
        }
        const modeBadge = document.getElementById('vizBuyModeBadge');
        if (modeBadge) {
            if (isSqqq) {
                if (cfg.enabled === false) {
                    modeBadge.textContent = 'SQQQ DISABLED';
                    modeBadge.className = 'inline-flex items-center px-2 py-0.5 rounded border text-[10px] mono font-semibold uppercase tracking-wide whitespace-nowrap bg-rose-500/15 text-rose-300 border-rose-500/40';
                } else if (cfg.dry_run) {
                    modeBadge.textContent = 'SQQQ DRY RUN';
                    modeBadge.className = 'inline-flex items-center px-2 py-0.5 rounded border text-[10px] mono font-semibold uppercase tracking-wide whitespace-nowrap bg-amber-500/15 text-amber-200 border-amber-500/45';
                } else {
                    modeBadge.textContent = 'SQQQ BUYER';
                    modeBadge.className = 'inline-flex items-center px-2 py-0.5 rounded border text-[10px] mono font-semibold uppercase tracking-wide whitespace-nowrap bg-violet-500/20 text-violet-200 border-violet-400/50';
                }
            } else if (cfg.enabled === false) {
                modeBadge.textContent = 'BUYER DISABLED';
                modeBadge.className = 'inline-flex items-center px-2 py-0.5 rounded border text-[10px] mono font-semibold uppercase tracking-wide whitespace-nowrap bg-rose-500/15 text-rose-300 border-rose-500/40';
            } else if (cfg.dry_run) {
                modeBadge.textContent = 'DRY RUN';
                modeBadge.className = 'inline-flex items-center px-2 py-0.5 rounded border text-[10px] mono font-semibold uppercase tracking-wide whitespace-nowrap bg-amber-500/15 text-amber-200 border-amber-500/45';
            } else {
                modeBadge.textContent = 'LIVE BUYER';
                modeBadge.className = 'inline-flex items-center px-2 py-0.5 rounded border text-[10px] mono font-semibold uppercase tracking-wide whitespace-nowrap bg-emerald-500/20 text-emerald-300 border-emerald-500/45';
            }
        }
        const subEl = document.getElementById('vizBuySubtitle');
        if (subEl) {
            const dc = (typeof window !== 'undefined' && window.__DASHBOARD_CONFIG__) ? window.__DASHBOARD_CONFIG__ : {};
            const trkSym = cfg.sqqq_tracking_symbol || dc.sqqqBuyerTrackingSymbol || cfg.nasdaq_symbol || 'QQQ';
            const purSym = cfg.sqqq_purchase_symbol || dc.sqqqBuyerPurchaseSymbol || state.symbol || 'SQQQ';
            subEl.textContent = isSqqq
                ? `Minute-by-minute [sqqq_buyer] (Buy ${purSym} via inverse ${trkSym} < 0 · ignores open gate) + [option_buyer] parms.ini map`
                : 'Minute-by-minute [option_buyer] parms.ini map, enabled status, gate proximity & Inspect kinematics';
        }

        const nqChip = document.getElementById('vizBuyNasdaqChip');
        const nqOpenChip = document.getElementById('vizBuyNasdaqOpenChip');
        const nq = (p && p.nasdaq_market) || (typeof latestStatus !== 'undefined' && latestStatus ? latestStatus.nasdaq_market : null);
        if (nqChip) {
            const sym = (cfg.sqqq_tracking_symbol || cfg.nasdaq_symbol || (nq && nq.symbol) || 'QQQ');
            const cur = nq ? _num(nq.current_price) : null;
            const dp = nq ? _num(nq.diff_pct) : null;
            const isUp = dp !== null ? dp > 0 : null;
            const isNeg = dp !== null ? dp < 0 : null;
            let dotCls = isUp === true ? 'bg-emerald-400' : (isUp === false ? 'bg-rose-400' : 'bg-slate-400');
            let boxCls = cfg.nasdaq_must_be_positive
                ? (isUp === true ? 'bg-emerald-500/15 text-emerald-200 border-emerald-500/40' : 'bg-rose-500/15 text-rose-200 border-rose-500/40')
                : 'bg-slate-800/85 text-slate-300 border-slate-600/75';
            let gateNote = cfg.nasdaq_must_be_positive ? ' · GATE' : '';
            if (isSqqq) {
                dotCls = isNeg === true ? 'bg-emerald-400' : (isNeg === false ? 'bg-rose-400' : 'bg-slate-400');
                boxCls = isNeg === true
                    ? 'bg-emerald-500/15 text-emerald-200 border-emerald-500/40'
                    : (isNeg === false ? 'bg-rose-500/15 text-rose-200 border-rose-500/40' : 'bg-violet-500/15 text-violet-200 border-violet-500/40');
                gateNote = ' · INVERSE (< 0)';
            }
            nqChip.className = `inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full text-[10px] mono font-semibold border whitespace-nowrap ${boxCls}`;
            nqChip.innerHTML = `<span class="w-1.5 h-1.5 rounded-full ${dotCls} shrink-0"></span><span>${_esc(sym)} ${cur !== null ? _px(cur) : '--'}${dp !== null ? ` (${dp >= 0 ? '+' : ''}${dp.toFixed(2)}%)` : ''}${gateNote}</span>`;
        }
        if (nqOpenChip) {
            const sym = (cfg.sqqq_tracking_symbol || cfg.nasdaq_symbol || (nq && nq.symbol) || 'QQQ');
            const openPx = nq ? _num(nq.open_price) : null;
            const cur = nq ? _num(nq.current_price) : null;
            let odp = nq ? _num(nq.open_diff_pct) : null;
            if (odp === null && openPx !== null && openPx > 0 && cur !== null) {
                odp = ((cur - openPx) / openPx) * 100.0;
            }
            const isAboveOpen = odp !== null ? odp > 0 : (nq && typeof nq.is_above_open === 'boolean' ? nq.is_above_open : null);
            const oDotCls = isSqqq
                ? 'bg-slate-400'
                : (isAboveOpen === true ? 'bg-emerald-400' : (isAboveOpen === false ? 'bg-rose-400' : 'bg-slate-400'));
            const oBoxCls = isSqqq
                ? 'bg-slate-800/85 text-slate-400 border-slate-700'
                : (cfg.nasdaq_must_be_above_open
                    ? (isAboveOpen === true ? 'bg-emerald-500/15 text-emerald-200 border-emerald-500/40' : 'bg-rose-500/15 text-rose-200 border-rose-500/40')
                    : 'bg-slate-800/85 text-slate-300 border-slate-600/75');
            const oGateNote = isSqqq ? ' · IGNORED (SQQQ)' : (cfg.nasdaq_must_be_above_open ? ' · OPEN GATE' : '');
            nqOpenChip.className = `inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full text-[10px] mono font-semibold border whitespace-nowrap ${oBoxCls}`;
            nqOpenChip.innerHTML = `<span class="w-1.5 h-1.5 rounded-full ${oDotCls} shrink-0"></span><span>vs Open ${openPx !== null ? _px(openPx) : '--'}${odp !== null ? ` (${odp >= 0 ? '+' : ''}${odp.toFixed(2)}%)` : ''}${oGateNote}</span>`;
            nqOpenChip.title = isSqqq
                ? `Ignored for SQQQ Buyer ([general] nasdaq_must_be_above_open=${Boolean(cfg.general_nasdaq_must_be_above_open)} does not block ${cfg.sqqq_purchase_symbol || 'SQQQ'})`
                : `NASDAQ Intraday Open / Gap-Fade (${sym}) | 09:30 Open: ${openPx !== null ? _px(openPx) : '--'} | Current: ${cur !== null ? _px(cur) : '--'} | nasdaq_must_be_above_open=${Boolean(cfg.nasdaq_must_be_above_open)}`;
        }

        const sel = document.getElementById('vizBuySymbolSelect');
        if (sel) {
            const syms = (p && Array.isArray(p.available_symbols) && p.available_symbols.length)
                ? p.available_symbols
                : ((typeof latestData !== 'undefined' && latestData && Array.isArray(latestData.consolidated_symbols))
                    ? latestData.consolidated_symbols.map((x) => x.symbol).filter(Boolean)
                    : []);
            const uniq = Array.from(new Set([state.symbol, ...syms].filter(Boolean)));
            const optsHtml = uniq.map((s) => `<option value="${_esc(s)}"${s === state.symbol ? ' selected' : ''}>${_esc(s)}</option>`).join('');
            if (sel.dataset.lastHtml !== optsHtml) {
                sel.innerHTML = optsHtml;
                sel.dataset.lastHtml = optsHtml;
            }
            if (state.symbol) sel.value = state.symbol;
        }

        const isPrompt = state.stage === 'date_prompt';
        const effToday = state.todayDate || (p && p.today_date) || _localTodayIso();
        const effSelDate = state.selectedDate || (p && p.selected_date) || effToday;
        const isLookback = !isPrompt && Boolean(effSelDate && effToday && effSelDate !== effToday);

        const dateBtn = document.getElementById('btnVizBuyChangeDate');
        const dateBadge = document.getElementById('vizBuyDateBadge');
        if (dateBtn && dateBadge) {
            if (isPrompt) {
                dateBtn.classList.add('hidden');
            } else {
                dateBtn.classList.remove('hidden');
                dateBadge.textContent = isLookback ? `LOOKBACK · ${effSelDate}` : `REALTIME · ${effSelDate}`;
                dateBadge.className = isLookback ? 'text-amber-300' : 'text-emerald-300';
            }
        }

        const cadGrp = document.getElementById('vizBuyCadenceGroup');
        const cdWrap = document.getElementById('vizBuyCountdownWrap');
        const refBtn = document.getElementById('btnVizBuyRefresh');
        if (cadGrp) cadGrp.classList.toggle('hidden', isPrompt || isLookback);
        if (cdWrap) cdWrap.classList.toggle('hidden', isPrompt || isLookback);
        if (refBtn) refBtn.classList.toggle('hidden', isPrompt);

        const btn5 = document.getElementById('btnVizBuyCad5s');
        const btn1 = document.getElementById('btnVizBuyCad1m');
        if (btn5 && btn1) {
            const onCls = 'px-2 py-0.5 rounded bg-cyan-500/20 text-cyan-200 font-semibold transition cursor-pointer';
            const offCls = 'px-2 py-0.5 rounded text-slate-400 hover:text-white transition cursor-pointer';
            btn5.className = state.cadence === '5s' ? onCls : offCls;
            btn1.className = state.cadence === '5s' ? offCls : onCls;
        }

        const syncBadge = document.getElementById('vizBuySyncBadge');
        if (syncBadge) {
            if (isPrompt) {
                syncBadge.className = 'inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full text-[10px] mono font-semibold border whitespace-nowrap bg-cyan-500/15 text-cyan-200 border-cyan-500/40';
                syncBadge.innerHTML = `<span class="w-1.5 h-1.5 rounded-full bg-cyan-400 shrink-0"></span><span>Select Date</span>`;
            } else if (isLookback) {
                syncBadge.className = 'inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full text-[10px] mono font-semibold border whitespace-nowrap bg-amber-500/15 text-amber-200 border-amber-400/45';
                syncBadge.innerHTML = `<span class="w-1.5 h-1.5 rounded-full bg-amber-400 shrink-0"></span><span>Lookback · ${effSelDate}</span>`;
            } else {
                const label = state.cadence === '5s' ? '5s live ticks' : '1m live sync';
                syncBadge.className = 'inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full text-[10px] mono font-semibold border whitespace-nowrap bg-emerald-500/15 text-emerald-300 border-emerald-500/40';
                syncBadge.innerHTML = `<span class="w-1.5 h-1.5 rounded-full bg-emerald-400 shrink-0"></span><span>${label}</span>`;
            }
        }

        const logBtn = document.getElementById('btnVizBuyLogShortcut');
        if (logBtn) {
            logBtn.textContent = state.symbol ? `Buy/Sell Log · ${state.symbol}` : 'Buy/Sell Log';
        }
    }

    function _updateMinuteCountdown() {
        const el = document.getElementById('vizBuyMinuteCountdown');
        if (!el) return;
        const st = typeof latestStatus !== 'undefined' ? latestStatus : null;
        if (st && st.next_bar_close_utc) {
            const ms = Date.parse(st.next_bar_close_utc);
            if (Number.isFinite(ms)) {
                const rem = Math.max(0, Math.ceil((ms - Date.now()) / 1000));
                el.textContent = `${rem}s`;
                return;
            }
        }
        el.textContent = `${60 - (new Date().getSeconds())}s`;
    }

    function _buildSvgChart(bars, cfg, events, activeIdx) {
        const W = 840;
        const H = 376;
        const PL = 52;
        const PR = 58;
        const PLOT_W = W - PL - PR;

        // 4 Compact Bands inside SVG so both Chart + 3-row Minute Table fit cleanly in modal viewport
        const B1_TOP = 12, B1_BOT = 104;
        const B2_TOP = 116, B2_BOT = 198;
        const B3_TOP = 210, B3_BOT = 310;
        const B4_TOP = 322, B4_BOT = 360;

        state.chartSvgW = W;
        const visibleBars = bars.slice(-Math.max(10, state.windowBars || 60));
        const offsetBase = bars.length - visibleBars.length;
        const n = visibleBars.length;
        if (n === 0) {
            state.chartCols = [];
            const dNote = state.selectedDate ? ` on ${_esc(state.selectedDate)}` : '';
            return `<div class="text-xs text-slate-400 mono text-center py-14 border border-slate-800/80 rounded-xl bg-slate-950/60 space-y-2">
                <div>No bar history or buy-log data recorded for <strong class="text-white">${_esc(state.symbol || '--')}</strong>${dNote}.</div>
                <div><button type="button" onclick="window._vizBuyOpenDatePrompt()" class="px-3 py-1 rounded bg-cyan-500/15 hover:bg-cyan-500/30 text-cyan-200 border border-cyan-500/40 text-[11px] font-semibold cursor-pointer">Choose Another Date</button></div>
            </div>`;
        }

        const lastBar = visibleBars[n - 1];
        const hasProj = _num(lastBar && lastBar.projected_price_next) !== null;
        const totalSlots = hasProj ? (n + 1) : n;
        const xOf = (i) => PL + ((i + 0.5) / Math.max(1, totalSlots)) * PLOT_W;

        // Domain 1: Price & Smooth & Projected
        const pVals = [];
        visibleBars.forEach((b) => {
            const c = _num(b.close), s = _num(b.smoothed_close);
            if (c !== null) pVals.push(c);
            if (s !== null) pVals.push(s);
        });
        if (hasProj) pVals.push(_num(lastBar.projected_price_next));
        let pMin = pVals.length ? Math.min(...pVals) : 0;
        let pMax = pVals.length ? Math.max(...pVals) : 100;
        if (pMax - pMin < 0.05) { pMin -= 0.05; pMax += 0.05; }
        const pPad = (pMax - pMin) * 0.12;
        pMin -= pPad; pMax += pPad;
        const yPrice = (v) => B1_TOP + ((pMax - v) / Math.max(1e-6, pMax - pMin)) * (B1_BOT - B1_TOP);

        // Domain 2: v & a
        const vaVals = [0];
        visibleBars.forEach((b) => {
            const v = _num(b.smoothed_velocity !== null && b.smoothed_velocity !== undefined ? b.smoothed_velocity : b.price_velocity);
            const a = _num(b.smoothed_acceleration !== null && b.smoothed_acceleration !== undefined ? b.smoothed_acceleration : b.price_acceleration);
            if (v !== null) vaVals.push(v);
            if (a !== null) vaVals.push(a);
        });
        const vaAbs = Math.max(0.05, ...vaVals.map((x) => Math.abs(x))) * 1.15;
        const yVa = (v) => B2_TOP + ((vaAbs - v) / (2 * vaAbs)) * (B2_BOT - B2_TOP);

        // Domain 3: RSI + Buy Thresholds
        const rsiLow = _num(cfg.rsi_low) ?? 35;
        const bounceMax = _num(cfg.bounce_rsi_max) ?? rsiLow;
        const rsiHigh = _num(cfg.rsi_high) ?? 65;
        const rsiCloseTop = rsiLow + 5.0;
        const rVals = [rsiLow - 4, rsiLow + 8, 25, rsiHigh];
        if ((cfg.oversold_lookback_minutes || 0) > 0) rVals.push(bounceMax + 2);
        visibleBars.forEach((b) => {
            const r = _num(b.rsi);
            if (r !== null) rVals.push(r);
        });
        const rMin = Math.max(0, Math.min(...rVals) - 2);
        const rMax = Math.min(100, Math.max(...rVals) + 3);
        const yRsi = (v) => B3_TOP + ((rMax - v) / Math.max(5, rMax - rMin)) * (B3_BOT - B3_TOP);

        const els = [];
        // Background bands
        els.push(`<rect x="${PL}" y="${B1_TOP}" width="${PLOT_W}" height="${B1_BOT - B1_TOP}" rx="4" fill="#070d19" stroke="#1e293b"/>`);
        els.push(`<rect x="${PL}" y="${B2_TOP}" width="${PLOT_W}" height="${B2_BOT - B2_TOP}" rx="4" fill="#070d19" stroke="#1e293b"/>`);
        els.push(`<rect x="${PL}" y="${B3_TOP}" width="${PLOT_W}" height="${B3_BOT - B3_TOP}" rx="4" fill="#070d19" stroke="#1e293b"/>`);
        els.push(`<rect x="${PL}" y="${B4_TOP}" width="${PLOT_W}" height="${B4_BOT - B4_TOP}" rx="4" fill="#070d19" stroke="#1e293b"/>`);

        // Band Titles (left) & Axis Labels (right)
        els.push(`<text x="${PL + 6}" y="${B1_TOP + 12}" fill="#cbd5e1" font-size="9.5" font-weight="700" font-family="monospace">1. PRICE · SMOOTH · +1m P̂ PROJECTION</text>`);
        els.push(`<text x="${PL + PLOT_W + 6}" y="${B1_TOP + 10}" fill="#94a3b8" font-size="9" font-family="monospace">${_esc(_px(pMax))}</text>`);
        els.push(`<text x="${PL + PLOT_W + 6}" y="${B1_BOT - 2}" fill="#94a3b8" font-size="9" font-family="monospace">${_esc(_px(pMin))}</text>`);

        els.push(`<text x="${PL + 6}" y="${B2_TOP + 12}" fill="#cbd5e1" font-size="9.5" font-weight="700" font-family="monospace">2. KINEMATICS · <tspan fill="#38bdf8">VELOCITY (v)</tspan> &amp; <tspan fill="#fb923c">ACCEL (a)</tspan></text>`);
        els.push(`<text x="${PL + PLOT_W + 6}" y="${B2_TOP + 10}" fill="#38bdf8" font-size="9" font-family="monospace">+${vaAbs.toFixed(2)}</text>`);
        els.push(`<text x="${PL + PLOT_W + 6}" y="${yVa(0) + 3}" fill="#64748b" font-size="9" font-family="monospace">0.00</text>`);
        els.push(`<text x="${PL + PLOT_W + 6}" y="${B2_BOT - 2}" fill="#fb923c" font-size="9" font-family="monospace">-${vaAbs.toFixed(2)}</text>`);

        els.push(`<text x="${PL + 6}" y="${B3_TOP + 12}" fill="#cbd5e1" font-size="9.5" font-weight="700" font-family="monospace">3. RSI (14) &amp; BUY ZONES</text>`);
        const showSellLine = rsiHigh >= rMin && rsiHigh <= rMax;
        const yHi = showSellLine ? yRsi(rsiHigh) : null;
        const sellLabelY = yHi !== null ? Math.max(B3_TOP + 10, yHi + 3) : null;
        if (!showSellLine || Math.abs(sellLabelY - (B3_TOP + 10)) >= 11) {
            els.push(`<text x="${PL + PLOT_W + 6}" y="${B3_TOP + 10}" fill="#94a3b8" font-size="9" font-family="monospace">${rMax.toFixed(0)}</text>`);
        }
        els.push(`<text x="${PL + PLOT_W + 6}" y="${B3_BOT - 2}" fill="#94a3b8" font-size="9" font-family="monospace">${rMin.toFixed(0)}</text>`);

        els.push(`<text x="${PL + 6}" y="${B4_TOP + 11}" fill="#cbd5e1" font-size="9" font-weight="700" font-family="monospace">4. MINUTE BUY-GATE READINESS (PASS · CLOSE · WAIT)</text>`);

        // Band 2: v>0 green tint & zero-line
        const yZeroVa = yVa(0);
        els.push(`<rect class="vb-chart-gate" data-vb-gate="kinematics" x="${PL + 1}" y="${B2_TOP + 1}" width="${PLOT_W - 2}" height="${Math.max(0, yZeroVa - B2_TOP - 1).toFixed(1)}" fill="#10b981" fill-opacity="0.06"/>`);
        els.push(`<line class="vb-chart-gate" data-vb-gate="kinematics" x1="${PL}" y1="${yZeroVa.toFixed(1)}" x2="${PL + PLOT_W}" y2="${yZeroVa.toFixed(1)}" stroke="#475569" stroke-width="1" stroke-dasharray="4 3"/>`);

        // Band 3: Oversold Buy Zone (< rsi_low), Close Halo (rsi_low .. rsi_low+5), bounce_rsi_max, & Overbought Sell Zone (>= rsi_high)
        const yLow = yRsi(rsiLow);
        const yCloseTop = yRsi(Math.min(rMax, rsiCloseTop));
        if (yLow < B3_BOT) {
            els.push(`<rect class="vb-chart-gate" data-vb-gate="rsi_entry" x="${PL + 1}" y="${Math.max(B3_TOP + 1, yLow).toFixed(1)}" width="${PLOT_W - 2}" height="${Math.max(0, B3_BOT - Math.max(B3_TOP + 1, yLow) - 1).toFixed(1)}" fill="#10b981" fill-opacity="0.14"/>`);
        }
        if (yCloseTop < yLow) {
            els.push(`<rect class="vb-chart-gate" data-vb-gate="rsi_entry" x="${PL + 1}" y="${Math.max(B3_TOP + 1, yCloseTop).toFixed(1)}" width="${PLOT_W - 2}" height="${Math.max(0, Math.min(B3_BOT, yLow) - Math.max(B3_TOP + 1, yCloseTop)).toFixed(1)}" fill="#f59e0b" fill-opacity="0.08"/>`);
        }
        els.push(`<line class="vb-chart-gate" data-vb-gate="rsi_entry" x1="${PL}" y1="${yLow.toFixed(1)}" x2="${PL + PLOT_W}" y2="${yLow.toFixed(1)}" stroke="#10b981" stroke-width="1.3" stroke-dasharray="5 3"/>`);
        els.push(`<text x="${PL + PLOT_W + 4}" y="${(yLow + 3).toFixed(1)}" fill="#34d399" font-size="8.5" font-weight="700" font-family="monospace">BUY ${rsiLow.toFixed(0)}</text>`);
        if ((cfg.oversold_lookback_minutes || 0) > 0 && bounceMax > rsiLow && bounceMax <= rMax) {
            const yBnc = yRsi(bounceMax);
            els.push(`<line class="vb-chart-gate" data-vb-gate="rsi_entry" x1="${PL}" y1="${yBnc.toFixed(1)}" x2="${PL + PLOT_W}" y2="${yBnc.toFixed(1)}" stroke="#22d3ee" stroke-width="1" stroke-dasharray="3 3"/>`);
            els.push(`<text x="${PL + PLOT_W + 4}" y="${(yBnc + 3).toFixed(1)}" fill="#22d3ee" font-size="8" font-family="monospace">BNC ${bounceMax.toFixed(0)}</text>`);
        }
        if (showSellLine) {
            if (yHi > B3_TOP + 1) {
                els.push(`<rect x="${PL + 1}" y="${B3_TOP + 1}" width="${PLOT_W - 2}" height="${Math.max(0, yHi - B3_TOP - 1).toFixed(1)}" fill="#f43f5e" fill-opacity="0.08"/>`);
            }
            els.push(`<line x1="${PL}" y1="${yHi.toFixed(1)}" x2="${PL + PLOT_W}" y2="${yHi.toFixed(1)}" stroke="#fb7185" stroke-width="1.0" stroke-dasharray="3 3"/>`);
            els.push(`<text x="${PL + PLOT_W + 4}" y="${sellLabelY.toFixed(1)}" fill="#fb7185" font-size="8.5" font-weight="700" font-family="monospace">SELL ${rsiHigh.toFixed(0)}</text>`);
        }

        // Shade out-of-entry-window spans (Gate 1: entry_window_start_et..entry_window_end_et)
        const winSummarySvg = _getEntryWindowSummary(cfg);
        if (winSummarySvg.enabled && n > 0) {
            const halfStep = (PLOT_W / Math.max(1, totalSlots)) * 0.5;
            let segStart = null;
            const flushOutSeg = (segEnd) => {
                if (segStart === null) return;
                const x1 = Math.max(PL + 1, xOf(segStart) - halfStep);
                const x2 = Math.min(PL + PLOT_W - 1, xOf(segEnd) + halfStep);
                const w = Math.max(1.5, x2 - x1);
                const tipTxt = `Outside Entry Window · Allowed: ${winSummarySvg.combined}`;
                els.push(`<rect class="vb-chart-gate" data-vb-gate="entry_window" x="${x1.toFixed(1)}" y="${B1_TOP + 1}" width="${w.toFixed(1)}" height="${(B4_BOT - B1_TOP - 2).toFixed(1)}" fill="#f43f5e" fill-opacity="0.055"><title>${_esc(tipTxt)}</title></rect>`);
                if (segStart > 0) {
                    els.push(`<line class="vb-chart-gate" data-vb-gate="entry_window" x1="${x1.toFixed(1)}" y1="${B1_TOP + 1}" x2="${x1.toFixed(1)}" y2="${B4_BOT - 1}" stroke="#fb7185" stroke-opacity="0.45" stroke-width="1" stroke-dasharray="3 3"/>`);
                }
                if (segEnd < n - 1) {
                    els.push(`<line class="vb-chart-gate" data-vb-gate="entry_window" x1="${x2.toFixed(1)}" y1="${B1_TOP + 1}" x2="${x2.toFixed(1)}" y2="${B4_BOT - 1}" stroke="#fb7185" stroke-opacity="0.45" stroke-width="1" stroke-dasharray="3 3"/>`);
                }
                segStart = null;
            };
            visibleBars.forEach((b, i) => {
                const gw = b && b.gates ? b.gates.entry_window : null;
                const isOut = Boolean(gw && gw.enabled && gw.status !== 'PASS');
                if (isOut) {
                    if (segStart === null) segStart = i;
                } else {
                    flushOutSeg(i - 1);
                }
            });
            flushOutSeg(n - 1);
        }

        // Build polylines + columns
        const pricePts = [], smoothPts = [], velPts = [], accPts = [], rsiPts = [];
        const cols = [];
        const slotW = Math.max(2, (PLOT_W / Math.max(1, totalSlots)) * 0.72);
        const evObj = Array.isArray(events)
            ? { buy: events, sell: [], cancel: [] }
            : (events || { buy: [], sell: [], cancel: [] });
        const rawBuys = Array.isArray(evObj.buy) ? evObj.buy : [];
        const rawSells = Array.isArray(evObj.sell) ? evObj.sell : [];
        const rawCancels = Array.isArray(evObj.cancel) ? evObj.cancel : [];

        const barMinIndices = visibleBars.map((b) => _toMinIdx(b && (b.timestamp || b.minute)));
        const firstBarMin = barMinIndices.find((m) => m !== null) ?? null;
        const lastBarMin = barMinIndices.length ? barMinIndices[barMinIndices.length - 1] : null;
        const resolveVisColIdx = (ev, isCancel = false) => {
            const cands = isCancel
                ? [_toMinIdx(ev.canceled_at_utc), _toMinIdx(ev.minute_utc), _toMinIdx(ev.executed_at_utc), _toMinIdx(ev.trigger_minute_utc), _toMinIdx(ev.timestamp)]
                : [_toMinIdx(ev.trigger_minute_utc), _toMinIdx(ev.minute_utc), _toMinIdx(ev.executed_at_utc), _toMinIdx(ev.timestamp)];
            for (const c of cands) {
                if (c === null) continue;
                const exact = barMinIndices.indexOf(c);
                if (exact >= 0) return exact;
            }
            if (firstBarMin !== null && lastBarMin !== null) {
                for (const c of cands) {
                    if (c === null || c < firstBarMin || c > lastBarMin) continue;
                    let bestIdx = null;
                    let bestDist = Infinity;
                    for (let k = 0; k < barMinIndices.length; k++) {
                        const bm = barMinIndices[k];
                        if (bm === null) continue;
                        const dist = Math.abs(bm - c);
                        if (dist <= 2 && dist < bestDist) {
                            bestDist = dist;
                            bestIdx = k;
                        }
                    }
                    if (bestIdx !== null) return bestIdx;
                }
            }
            return null;
        };

        const placedBuys = [];
        const placedSells = [];
        const placedCancels = [];
        const buyColSet = new Set();
        const sellColSet = new Set();
        const cancelColSet = new Set();

        rawBuys.forEach((ev) => {
            if (!ev) return;
            const cIdx = resolveVisColIdx(ev, false);
            if (cIdx !== null) {
                buyColSet.add(cIdx);
                placedBuys.push({ ev, colIdx: cIdx });
            }
        });
        visibleBars.forEach((b, i) => {
            if (b && _isBuySubmitDecision(b.logged_decision) && !buyColSet.has(i)) {
                buyColSet.add(i);
                placedBuys.push({
                    ev: {
                        symbol: state.symbol,
                        timestamp: b.timestamp,
                        minute_utc: b.timestamp,
                        executed_at_utc: b.timestamp,
                        contract: b.logged_contract,
                        qty: cfg.qty || 1,
                        reason: b.logged_reason || b.logged_decision,
                        decision: b.logged_decision,
                        submitted_only: true,
                    },
                    colIdx: i,
                });
            }
        });
        rawSells.forEach((ev) => {
            if (!ev) return;
            const cIdx = resolveVisColIdx(ev, false);
            if (cIdx !== null) {
                sellColSet.add(cIdx);
                placedSells.push({ ev, colIdx: cIdx });
            }
        });
        rawCancels.forEach((ev) => {
            if (!ev) return;
            const cIdx = resolveVisColIdx(ev, true);
            if (cIdx !== null) {
                cancelColSet.add(cIdx);
                placedCancels.push({ ev, colIdx: cIdx });
            }
        });

        visibleBars.forEach((b, i) => {
            const x = xOf(i);
            const cl = _num(b.close);
            const sm = _num(b.smoothed_close);
            const v = _num(b.smoothed_velocity !== null && b.smoothed_velocity !== undefined ? b.smoothed_velocity : b.price_velocity);
            const a = _num(b.smoothed_acceleration !== null && b.smoothed_acceleration !== undefined ? b.smoothed_acceleration : b.price_acceleration);
            const r = _num(b.rsi);
            const yP = cl !== null ? yPrice(cl) : null;
            const yS = sm !== null ? yPrice(sm) : null;
            const yV = v !== null ? yVa(v) : null;
            const yA = a !== null ? yVa(a) : null;
            const yR = r !== null ? yRsi(r) : null;

            if (yP !== null) pricePts.push(`${x.toFixed(1)},${yP.toFixed(1)}`);
            if (yS !== null) smoothPts.push(`${x.toFixed(1)},${yS.toFixed(1)}`);
            if (yV !== null) velPts.push(`${x.toFixed(1)},${yV.toFixed(1)}`);
            if (yA !== null) accPts.push(`${x.toFixed(1)},${yA.toFixed(1)}`);
            if (yR !== null) rsiPts.push(`${x.toFixed(1)},${yR.toFixed(1)}`);

            const globalIdx = offsetBase + i;
            cols.push({
                x,
                globalIdx,
                bar: b,
                yP, yS, yV, yA, yR,
            });

            // Band 4: Readiness stacked bar per minute
            const totalEn = Math.max(1, Number(b.total_enabled || 1));
            const passN = Number(b.passed_count || 0);
            const closeN = Number(b.close_count || 0);
            const ratio = Math.min(1, (passN + closeN * 0.5) / totalEn);
            const maxBarH = B4_BOT - B4_TOP - 17;
            const barH = Math.max(3, ratio * maxBarH);
            const barCol = b.overall_status === 'QUALIFIED'
                ? '#10b981'
                : (b.overall_status === 'CLOSE' ? '#f59e0b' : '#475569');
            const barOp = b.overall_status === 'REJECTED' ? '0.65' : '0.95';
            els.push(`<rect x="${(x - slotW / 2).toFixed(1)}" y="${(B4_BOT - 3 - barH).toFixed(1)}" width="${slotW.toFixed(1)}" height="${barH.toFixed(1)}" rx="1.2" fill="${barCol}" fill-opacity="${barOp}"/>`);
            if (b.logged_decision) {
                const decU = String(b.logged_decision).toUpperCase();
                const pipCol = decU.includes('QUALIFIED') ? '#34d399' : (decU.includes('PREVIEW') ? '#22d3ee' : '#fb7185');
                els.push(`<circle cx="${x.toFixed(1)}" cy="${(B4_TOP + 14).toFixed(1)}" r="2.5" fill="${pipCol}" stroke="#020617" stroke-width="0.7"/>`);
            }
        });

        if (pVals.length === 0) {
            els.push(`<text x="${(PL + PLOT_W / 2).toFixed(1)}" y="${((B1_TOP + B1_BOT) / 2 + 4).toFixed(1)}" text-anchor="middle" fill="#64748b" font-size="10" font-family="monospace">LOG-ONLY LOOKBACK (price series absent — v/a, RSI &amp; gate readiness restored from BUY logs)</text>`);
        }
        if (smoothPts.length >= 2) {
            els.push(`<polyline fill="none" stroke="#818cf8" stroke-width="1.3" stroke-opacity="0.7" points="${smoothPts.join(' ')}"/>`);
        }
        if (pricePts.length >= 2) {
            els.push(`<polyline fill="none" stroke="#e2e8f0" stroke-width="1.9" points="${pricePts.join(' ')}"/>`);
        }
        if (hasProj && pricePts.length >= 1) {
            const xLast = xOf(n - 1);
            const xProj = xOf(n);
            const yLast = yPrice(_num(lastBar.close));
            const yProj = yPrice(_num(lastBar.projected_price_next));
            const pPos = (_num(lastBar.projected_delta) ?? 0) > 0;
            els.push(`<line class="vb-chart-gate" data-vb-gate="projection" x1="${xLast.toFixed(1)}" y1="${yLast.toFixed(1)}" x2="${xProj.toFixed(1)}" y2="${yProj.toFixed(1)}" stroke="${pPos ? '#34d399' : '#fb7185'}" stroke-width="1.8" stroke-dasharray="4 3"/>`);
            els.push(`<circle class="vb-chart-gate" data-vb-gate="projection" cx="${xProj.toFixed(1)}" cy="${yProj.toFixed(1)}" r="4" fill="${pPos ? '#34d399' : '#fb7185'}" stroke="#020617" stroke-width="1.2"/>`);
        }
        if (velPts.length >= 2) {
            els.push(`<polyline class="vb-chart-gate" data-vb-gate="kinematics" fill="none" stroke="#38bdf8" stroke-width="1.6" points="${velPts.join(' ')}"/>`);
        }
        if (accPts.length >= 2) {
            els.push(`<polyline class="vb-chart-gate" data-vb-gate="kinematics" fill="none" stroke="#fb923c" stroke-width="1.3" stroke-dasharray="3 2" points="${accPts.join(' ')}"/>`);
        }
        if (rsiPts.length >= 2) {
            els.push(`<polyline class="vb-chart-gate" data-vb-gate="rsi_entry" fill="none" stroke="#c084fc" stroke-width="1.8" points="${rsiPts.join(' ')}"/>`);
        }

        // Plot per-minute RSI dots (green = direct <= rsi_low, cyan = Bounce lookback pass, amber = CLOSE/Near Buy, purple = above buy zone)
        cols.forEach((col) => {
            const b = col.bar;
            if (col.yR === null) return;
            const rsiGate = b.gates && b.gates.rsi_entry ? b.gates.rsi_entry : null;
            const rsiSt = rsiGate ? rsiGate.status : null;
            const rNum = _num(b.rsi);
            const isBouncePass = rsiSt === 'PASS' && Boolean((rsiGate && rsiGate.via_bounce) || (rNum !== null && rNum > rsiLow));
            const dotTip = `${_fmtBarClock(b, Boolean(b.is_live_tick))} · RSI ${rNum !== null ? rNum.toFixed(2) : '--'}${rsiGate && rsiGate.detail ? ` · ${rsiGate.detail}` : ''}`;
            if (rsiSt === 'PASS' && !isBouncePass) {
                els.push(`<circle cx="${col.x.toFixed(1)}" cy="${col.yR.toFixed(1)}" r="3.2" fill="#10b981" stroke="#020617" stroke-width="0.9"><title>${_esc(dotTip)}</title></circle>`);
            } else if (isBouncePass) {
                els.push(`<circle cx="${col.x.toFixed(1)}" cy="${col.yR.toFixed(1)}" r="3.0" fill="#22d3ee" stroke="#020617" stroke-width="0.9"><title>${_esc(dotTip)}</title></circle>`);
            } else if (rsiSt === 'CLOSE') {
                els.push(`<circle cx="${col.x.toFixed(1)}" cy="${col.yR.toFixed(1)}" r="2.7" fill="#f59e0b" stroke="#020617" stroke-width="0.8"><title>${_esc(dotTip)}</title></circle>`);
            } else {
                els.push(`<circle cx="${col.x.toFixed(1)}" cy="${col.yR.toFixed(1)}" r="2.2" fill="#c084fc" stroke="#020617" stroke-width="0.7"><title>${_esc(dotTip)}</title></circle>`);
            }
        });

        // Draw vertical guides & Band-1 markers for Buy (solid red star), Close/Sell (amber star), and Cancel (hollow bright red ⊘)
        const _colStagger = (colIdx, kind) => {
            const kinds = [];
            if (buyColSet.has(colIdx)) kinds.push('buy');
            if (sellColSet.has(colIdx)) kinds.push('sell');
            if (cancelColSet.has(colIdx)) kinds.push('cancel');
            if (kinds.length <= 1) return { dx: 0, dy: 0 };
            const step = kinds.indexOf(kind) - (kinds.length - 1) / 2;
            return { dx: step * 2.8, dy: step * 5.2 };
        };
        const _drawEventMarkers = (list, colorHex, strokeHex, label, kind) => {
            list.forEach(({ ev, colIdx }) => {
                const col = cols[colIdx];
                if (!col) return;
                const { dx, dy } = _colStagger(colIdx, kind);
                const drawX = col.x + dx;
                const fallbackY = (B1_TOP + B1_BOT) / 2;
                const baseY = col.yP !== null ? col.yP : fallbackY;
                const drawY = Math.max(B1_TOP + 8, Math.min(B1_BOT - 8, baseY + dy));
                const clk = _eventDisplayClock(ev);
                const qtyTxt = ev.qty ? ` x${ev.qty}` : '';
                const conTxt = ev.contract ? `${ev.contract}${qtyTxt}` : (ev.symbol || state.symbol || '');
                const rsnTxt = ev.reason ? ` · ${String(ev.reason).slice(0, 72)}` : '';
                const effLabel = (kind === 'buy' && ev && ev.canceled)
                    ? 'BUY SUBMITTED (CANCELED)'
                    : ((kind === 'buy' && ev && ev.submitted_only && !ev.canceled) ? 'BUY WORKING (OPEN)' : label);
                const tip = `${effLabel}: ${conTxt} @ ${clk}${rsnTxt}`;
                if (kind === 'cancel') {
                    const rC = 3.6;
                    const dOff = 2.45;
                    els.push(`<line x1="${drawX.toFixed(1)}" y1="${B1_TOP}" x2="${drawX.toFixed(1)}" y2="${B4_BOT}" stroke="${colorHex}" stroke-opacity="0.40" stroke-dasharray="2.5 2.5" stroke-width="1.05"/>`);
                    els.push(`<g data-vb-marker="cancel"><circle cx="${drawX.toFixed(1)}" cy="${drawY.toFixed(1)}" r="6.5" fill="transparent"/><circle cx="${drawX.toFixed(1)}" cy="${drawY.toFixed(1)}" r="${rC}" fill="#020617" fill-opacity="0.72" stroke="${colorHex}" stroke-width="1.4"/><line x1="${(drawX - dOff).toFixed(1)}" y1="${(drawY + dOff).toFixed(1)}" x2="${(drawX + dOff).toFixed(1)}" y2="${(drawY - dOff).toFixed(1)}" stroke="${colorHex}" stroke-width="1.4" stroke-linecap="round"/><title>${_esc(tip)}</title></g>`);
                } else {
                    els.push(`<line x1="${drawX.toFixed(1)}" y1="${B1_TOP}" x2="${drawX.toFixed(1)}" y2="${B4_BOT}" stroke="${colorHex}" stroke-opacity="0.45" stroke-dasharray="2.5 2.5" stroke-width="1.2"/>`);
                    els.push(`<polygon points="${_starPts(drawX, drawY, 6.4, 2.7)}" fill="${colorHex}" stroke="${strokeHex}" stroke-width="0.9"><title>${_esc(tip)}</title></polygon>`);
                }
            });
        };
        _drawEventMarkers(placedCancels, '#ff3b30', '#020617', 'CANCELED', 'cancel');
        _drawEventMarkers(placedBuys, '#ef4444', '#ffffff', 'BUY SUBMITTED / EXECUTED', 'buy');
        _drawEventMarkers(placedSells, '#f59e0b', '#020617', 'CLOSE / SELL EXECUTED', 'sell');

        // X-axis tick labels
        const tickCount = Math.min(6, n);
        for (let t = 0; t < tickCount; t++) {
            const idx = Math.min(n - 1, Math.round((t / Math.max(1, tickCount - 1)) * (n - 1)));
            const col = cols[idx];
            if (col) {
                els.push(`<text x="${col.x.toFixed(1)}" y="${H - 4}" text-anchor="middle" fill="#64748b" font-size="9" font-family="monospace">${_esc(_fmtBarClock(col.bar, false))}</text>`);
            }
        }

        // Active hover/pinned crosshair
        const activeCol = cols.find((c) => c.globalIdx === activeIdx) || cols[cols.length - 1];
        const chVis = activeCol ? 'inline' : 'none';
        const chX = activeCol ? activeCol.x.toFixed(1) : '0';
        els.push(`<g id="vizBuyCrosshair" style="display:${chVis};pointer-events:none;">
            <line id="vizBuyCrossLine" x1="${chX}" y1="${B1_TOP}" x2="${chX}" y2="${B4_BOT}" stroke="#22d3ee" stroke-width="1" stroke-dasharray="3 3" stroke-opacity="0.85"/>
        </g>`);

        state.chartCols = cols;
        return `<svg id="vizBuyChartSvg" viewBox="0 0 ${W} ${H}" class="w-full h-auto select-none cursor-crosshair" onmousemove="window._vizBuyOnSvgMove(event)" onmouseleave="window._vizBuyOnSvgLeave()" onclick="window._vizBuyOnSvgClick(event)">${els.join('')}</svg>`;
    }

    function _formatGateTally(bar) {
        if (!bar) return { shortText: '--', fullText: '--', tooltip: '' };
        const passed = Number(bar.passed_count ?? 0);
        const active = Number(bar.total_enabled ?? 0);
        const dis = Number(bar.disabled_count ?? 0);
        const na = Number(bar.na_count ?? 0);
        const tot = Number(bar.total_gates ?? (active + dis + na)) || 9;
        const extras = [];
        if (dis > 0) extras.push(`${dis} off`);
        if (na > 0) extras.push(`${na} N/A`);
        const suffix = extras.length ? ` · ${extras.join(', ')}` : '';
        const tooltip = `${passed} passed of ${active} active gates (${tot} total${dis ? `, ${dis} disabled in parms.ini` : ''}${na ? `, ${na} N/A missing data` : ''})`;
        return {
            shortText: `${passed}/${active}`,
            fullText: `${passed}/${active}${suffix}`,
            tooltip,
            dis,
            na,
        };
    }

    function _buildRightGateCardsData(activeBar, cfg, portfolio, nqMarket) {
        const g = (activeBar && activeBar.gates) ? activeBar.gates : {};
        const cards = [];

        const isSqqq = Boolean(cfg.is_sqqq_buyer);
        // MASTER: Option Buyer / SQQQ Buyer Master Switch & Mode
        cards.push({
            id: 'master',
            code: 'MASTER',
            title: isSqqq ? 'SQQQ Buyer Master Switch & Mode' : 'Option Buyer Master Switch & Mode',
            enabled: cfg.enabled,
            status: cfg.enabled ? 'PASS' : 'FAIL',
            proximity: cfg.enabled ? 100 : 0,
            cadence: cfg.buy_eval_cadence || '1m',
            detail: `${isSqqq ? `${_pTag('sqqq_buyer.enabled', cfg.sqqq_buyer_enabled)} · ${_pTag('tracking_symbol', cfg.sqqq_tracking_symbol || 'QQQ')} &rarr; ${_pTag('purchase_symbol', cfg.sqqq_purchase_symbol || 'SQQQ')} · ` : `${_pTag('enabled', cfg.enabled)} · `}${_pTag('dry_run', cfg.dry_run)} · ${_pTag('entry_mode', cfg.entry_mode)} · ${_pTag('buy_eval_cadence', cfg.buy_eval_cadence)}${cfg.buy_eval_cadence === '15s' ? ` · ${_pTag('buy_eval_15s_confirm_ticks', cfg.buy_eval_15s_confirm_ticks)}` : ''} · ${_pTag('options_only', cfg.options_only)}`,
            actualSummary: cfg.dry_run ? 'DRY RUN (log only)' : 'LIVE ORDERS',
        });

        // GATE 1: Entry Time Window
        const winMeta = _getEntryWindowSummary(cfg);
        const gWin = g.entry_window || { enabled: winMeta.enabled, status: winMeta.enabled ? 'N/A' : 'DISABLED', proximity_pct: 100, detail: '' };
        const winDisplaySub = winMeta.enabled
            ? ` · <span class="text-cyan-300 font-semibold mono">${_esc(winMeta.displayRange || winMeta.etRange)}</span>${winMeta.displayRange ? ` <span class="text-slate-400 mono">(${_esc(winMeta.etRange)})</span>` : ''}`
            : '';
        cards.push({
            id: 'entry_window',
            code: 'GATE 1',
            title: 'US/Eastern Entry Time Window',
            enabled: gWin.enabled,
            status: gWin.status,
            proximity: gWin.proximity_pct,
            cadence: gWin.enabled ? '15s + 1m' : 'OFF',
            detail: `${_pTag('entry_window_start_et', cfg.entry_window_start_et || 'blank')} · ${_pTag('entry_window_end_et', cfg.entry_window_end_et || 'blank')}${winDisplaySub}<div class="text-[10px] text-slate-300 mt-0.5">${_esc(gWin.detail || '')}</div>`,
            actualSummary: gWin.actual || '--',
        });

        // GATE 2: 1m RSI & Oversold Lookback Bounce
        const gRsi = g.rsi_entry || { enabled: true, status: 'N/A', proximity_pct: 0, detail: 'Awaiting bar' };
        cards.push({
            id: 'rsi_entry',
            code: 'GATE 2',
            title: '1m RSI Oversold & Bounce Lookback',
            enabled: true,
            status: gRsi.status,
            proximity: gRsi.proximity_pct,
            cadence: '15s + 1m',
            detail: `${_pTag('rsi_low', `<= ${Number(cfg.rsi_low).toFixed(1)}`)} · ${_pTag('oversold_lookback_minutes', `${cfg.oversold_lookback_minutes}m`)} · ${_pTag('bounce_rsi_max', `<= ${Number(cfg.bounce_rsi_max).toFixed(1)}`)}<div class="text-[10px] text-slate-300 mt-0.5">${_esc(gRsi.detail || '')}</div>`,
            actualSummary: gRsi.actual !== undefined ? `RSI ${gRsi.actual}` : '--',
        });

        // GATE 3: Velocity, Acceleration & Forecast Trigger
        const gKin = g.kinematics || { enabled: true, status: 'N/A', proximity_pct: 0, detail: 'Awaiting bar' };
        const fcList = (cfg.allowed_forecasts || []).join(',') || 'none';
        cards.push({
            id: 'kinematics',
            code: 'GATE 3',
            title: 'Velocity (v), Accel (a) & Forecast Trigger',
            enabled: true,
            status: gKin.status,
            proximity: gKin.proximity_pct,
            cadence: '15s + 1m',
            detail: `${_pTag('entry_mode', cfg.entry_mode)} · ${_pTag('require_positive_velocity', cfg.require_positive_velocity)} · ${_pTag('allowed_forecasts', fcList)}<div class="text-[10px] text-slate-300 mt-0.5">${_esc(gKin.detail || '')}</div>`,
            actualSummary: gKin.actual || '--',
        });

        // GATE 4: 1m Projection Alignment
        const gProj = g.projection || { enabled: cfg.require_projection_alignment, status: cfg.require_projection_alignment ? 'N/A' : 'DISABLED', proximity_pct: 100, detail: '' };
        cards.push({
            id: 'projection',
            code: 'GATE 4',
            title: 'Next-Step Projection Alignment (P̂ > P)',
            enabled: gProj.enabled,
            status: gProj.status,
            proximity: gProj.proximity_pct,
            cadence: gProj.enabled ? '15s + 1m' : 'OFF',
            detail: `${_pTag('require_projection_alignment', cfg.require_projection_alignment)} · ${_pTag('smooth_method', `${cfg.smooth_method}(${cfg.smooth_period})`)}<div class="text-[10px] text-slate-300 mt-0.5">${_esc(gProj.detail || '')}</div>`,
            actualSummary: gProj.actual ? `Δ ${gProj.actual}` : '--',
        });

        // GATE 5: 30-Day Daily RSI Gate
        const g30 = g.rsi_30d || { enabled: cfg.rsi_30d_enabled, status: cfg.rsi_30d_enabled ? 'N/A' : 'DISABLED', proximity_pct: 100, detail: '' };
        cards.push({
            id: 'rsi_30d',
            code: 'GATE 5',
            title: '30-Day Daily Wilder RSI Filter',
            enabled: g30.enabled,
            status: g30.status,
            proximity: g30.proximity_pct,
            cadence: g30.enabled ? '15s + 1m' : 'OFF (collected)',
            detail: `${_pTag('rsi_30d_enabled', cfg.rsi_30d_enabled)} · ${_pTag('rsi_30d_min', `> ${Number(cfg.rsi_30d_min).toFixed(1)}`)}<div class="text-[10px] text-slate-300 mt-0.5">${_esc(g30.detail || '')}</div>`,
            actualSummary: g30.actual ? `30D ${g30.actual}` : '--',
        });

        // GATE 6: NASDAQ Direction Gate (vs Prev Close) — Inverse Negative Check for SQQQ Buyer
        const nqGateSym = cfg.sqqq_tracking_symbol || cfg.nasdaq_symbol || 'QQQ';
        const gNq = g.nasdaq || (isSqqq
            ? { enabled: true, status: 'N/A', proximity_pct: 50, detail: '' }
            : { enabled: cfg.nasdaq_must_be_positive, status: cfg.nasdaq_must_be_positive ? 'N/A' : 'DISABLED', proximity_pct: 100, detail: '' });
        cards.push({
            id: 'nasdaq',
            code: 'GATE 6',
            title: isSqqq
                ? `SQQQ Inverse Direction (${nqGateSym} < Prev Close)`
                : `NASDAQ Direction (${cfg.nasdaq_symbol || 'QQQ'} > Prev Close)`,
            enabled: gNq.enabled,
            status: gNq.status,
            proximity: gNq.proximity_pct,
            cadence: gNq.enabled ? '15s + 1m' : 'OFF (tracked)',
            detail: isSqqq
                ? `${_pTag('tracking_symbol', nqGateSym)} &lt; 0 (strict inverse) · ignores ${_pTag('nasdaq_must_be_positive', cfg.general_nasdaq_must_be_positive)}<div class="text-[10px] text-slate-300 mt-0.5">${_esc(gNq.detail || '')}</div>`
                : `${_pTag('nasdaq_must_be_positive', cfg.nasdaq_must_be_positive)} · ${_pTag('nasdaq_symbol', cfg.nasdaq_symbol)}<div class="text-[10px] text-slate-300 mt-0.5">${_esc(gNq.detail || '')}</div>`,
            actualSummary: gNq.actual || (nqMarket && _num(nqMarket.diff_pct) !== null ? `${_num(nqMarket.diff_pct) >= 0 ? '+' : ''}${_num(nqMarket.diff_pct).toFixed(2)}%` : '--'),
        });

        // GATE 7: NASDAQ Intraday Open / Gap-Fade Gate (Ignored for SQQQ Buyer)
        const gNqOpen = g.nasdaq_open || (isSqqq
            ? { enabled: false, status: 'DISABLED', proximity_pct: 100, detail: 'Ignored for SQQQ Buyer' }
            : { enabled: cfg.nasdaq_must_be_above_open, status: cfg.nasdaq_must_be_above_open ? 'N/A' : 'DISABLED', proximity_pct: 100, detail: '' });
        cards.push({
            id: 'nasdaq_open',
            code: 'GATE 7',
            title: isSqqq
                ? `NASDAQ Intraday Open (Ignored for SQQQ Buyer)`
                : `NASDAQ Intraday Open / Gap-Fade (${cfg.nasdaq_symbol || 'QQQ'} > 09:30 Open)`,
            enabled: isSqqq ? false : gNqOpen.enabled,
            status: isSqqq ? 'DISABLED' : gNqOpen.status,
            proximity: isSqqq ? 100 : gNqOpen.proximity_pct,
            cadence: isSqqq ? 'IGNORED (SQQQ)' : (gNqOpen.enabled ? '15s + 1m' : 'OFF (tracked)'),
            detail: isSqqq
                ? `Ignored for [sqqq_buyer] (global ${_pTag('nasdaq_must_be_above_open', cfg.general_nasdaq_must_be_above_open)} does not block ${cfg.sqqq_purchase_symbol || 'SQQQ'})<div class="text-[10px] text-slate-300 mt-0.5">${_esc(gNqOpen.detail || '')}</div>`
                : `${_pTag('nasdaq_must_be_above_open', cfg.nasdaq_must_be_above_open)} · ${_pTag('nasdaq_symbol', cfg.nasdaq_symbol)}<div class="text-[10px] text-slate-300 mt-0.5">${_esc(gNqOpen.detail || '')}</div>`,
            actualSummary: gNqOpen.actual || (nqMarket && _num(nqMarket.open_diff_pct) !== null ? `${_num(nqMarket.open_diff_pct) >= 0 ? '+' : ''}${_num(nqMarket.open_diff_pct).toFixed(2)}%` : '--'),
        });

        // GATE 8: Portfolio, Exposure & Cooldown
        const gPortRaw = g.portfolio || null;
        const openN = Number((gPortRaw && gPortRaw.open_at_bar !== undefined && gPortRaw.open_at_bar !== null) ? gPortRaw.open_at_bar : (portfolio.open_option_count || 0));
        const maxOpen = Number(cfg.max_open_contracts || 1);
        const cdRem = Number((gPortRaw && gPortRaw.cooldown_at_bar !== undefined && gPortRaw.cooldown_at_bar !== null) ? gPortRaw.cooldown_at_bar : (portfolio.cooldown_remaining_sec || 0));
        const holdingBar = (gPortRaw && gPortRaw.holding_at_bar !== undefined && gPortRaw.holding_at_bar !== null) ? Boolean(gPortRaw.holding_at_bar) : Boolean(portfolio.holding_this_underlying);
        const dupBlocked = Boolean(!cfg.allow_duplicate_underlying && holdingBar);
        const capBlocked = openN >= maxOpen;
        const portFail = dupBlocked || capBlocked || cdRem > 0;
        const portClose = !portFail && (openN === maxOpen - 1);
        const gPort = gPortRaw || {
            enabled: true,
            status: portFail ? 'FAIL' : (portClose ? 'CLOSE' : 'PASS'),
            proximity_pct: portFail ? 20 : (portClose ? 80 : 100),
            actual: dupBlocked ? 'HELD' : (cdRem > 0 ? `${Math.ceil(cdRem / 60)}m ${cdRem % 60}s left` : `${openN}/${maxOpen} open`),
            detail: '',
        };
        const cdText = cdRem > 0 ? `${Math.ceil(cdRem / 60)}m ${cdRem % 60}s left` : 'ready';
        cards.push({
            id: 'portfolio',
            code: 'GATE 8',
            title: 'Portfolio Caps, Cooldown & Order Sizing',
            enabled: gPort.enabled !== false,
            status: gPort.status,
            proximity: gPort.proximity_pct,
            cadence: 'Pre-Order',
            detail: `${_pTag('open/max', `${openN}/${maxOpen}`)} · ${_pTag('allow_duplicate_underlying', cfg.allow_duplicate_underlying)} · ${_pTag('cooldown_minutes', `${cfg.cooldown_minutes}m (${cdText})`)} · ${_pTag('max_buys_per_minute', cfg.max_buys_per_minute)} · ${_pTag('qty', cfg.qty)} · ${_pTag('order_type', `${cfg.order_type}@${cfg.limit_aggression}`)}${gPort.detail ? `<div class="text-[10px] text-slate-300 mt-0.5">${_esc(gPort.detail)}</div>` : ''}`,
            actualSummary: gPort.actual || (dupBlocked ? 'HELD' : `${openN}/${maxOpen} open`),
        });

        // GATE 9: Contract Selection, Spread & Liquidity
        const cc = portfolio.cached_contract;
        const spreadPct = cc ? _num(cc.spread_pct) : null;
        const maxSpr = Number(cfg.max_spread_pct || 0);
        let sprStatus = 'N/A';
        if (spreadPct !== null && maxSpr > 0) {
            sprStatus = spreadPct <= maxSpr ? 'PASS' : (spreadPct <= maxSpr * 1.4 ? 'CLOSE' : 'FAIL');
        }
        const gCont = g.contract_sel || {
            enabled: true,
            status: sprStatus === 'N/A' ? 'PASS' : sprStatus,
            proximity_pct: sprStatus === 'FAIL' ? 35 : (sprStatus === 'CLOSE' ? 75 : 100),
            actual: spreadPct !== null ? `Spr ${spreadPct.toFixed(1)}%` : (cfg.contract_selection_mode || '--'),
            detail: '',
        };
        const oiEn = (cfg.contract_min_open_interest || 0) > 0;
        const volEn = (cfg.contract_min_volume || 0) > 0;
        const chainPickPrefix = (gCont.is_live_edge === false) ? 'Current live chain:' : 'Cached chain pick:';
        cards.push({
            id: 'contract_sel',
            code: 'GATE 9',
            title: 'Option Strike Selection, Spread & Liquidity',
            enabled: gCont.enabled !== false,
            status: gCont.status,
            proximity: gCont.proximity_pct,
            cadence: cfg.contract_selection_mode || 'plus2_otm',
            detail: `${_pTag('contract_selection_mode', cfg.contract_selection_mode)} · ${_pTag('max_spread_pct', `${maxSpr.toFixed(1)}%`)} · ${_pTag('require_right_match', cfg.require_right_match)} · ${_pTag('max_single_trade_dollars', `$${Number(cfg.max_single_trade_dollars).toFixed(0)}`)} · ${_pTag('invest_buffer_withhold_pct', `${cfg.invest_buffer_withhold_pct}%`)} · ${_pTag('contract_min_open_interest', oiEn ? cfg.contract_min_open_interest : '0 (off)')} · ${_pTag('contract_min_volume', volEn ? cfg.contract_min_volume : '0 (off)')}${gCont.detail ? `<div class="text-[10px] text-slate-300 mt-0.5">${_esc(gCont.detail)}</div>` : ''}${cc && cc.contract ? `<div class="text-[10px] text-cyan-300 mt-0.5">${chainPickPrefix} <strong>${_esc(cc.contract)}</strong>${spreadPct !== null ? ` · spread ${spreadPct.toFixed(2)}%` : ''}</div>` : ''}`,
            actualSummary: gCont.actual || (spreadPct !== null ? `Spr ${spreadPct.toFixed(1)}%` : (cfg.contract_selection_mode || '--')),
        });

        return cards;
    }

    function _gateCardClass(c) {
        const pCardCls = 'border-slate-700/75 bg-slate-950/60';
        const dCardCls = 'border-slate-800/70 bg-slate-950/35 opacity-65';
        const hlCls = (state.highlightGate === c.id)
            ? 'ring-1 ring-cyan-400/80 border-cyan-400/75 bg-slate-900/95'
            : (c.enabled ? pCardCls : dCardCls);
        return `px-2.5 py-2 rounded-lg border transition cursor-pointer ${hlCls}`;
    }

    function _renderGateCardInnerHtml(c) {
        const bm = _statusBadgeMeta(c.status, c.enabled);
        const proxW = Math.max(4, Math.min(100, Number(c.proximity ?? 0)));
        return `
            <div class="flex items-center justify-between gap-2">
                <div class="flex items-center gap-2 min-w-0">
                    <span class="text-[9.5px] px-1.5 py-0.5 rounded border font-bold mono shrink-0 text-slate-300 border-slate-600/80 bg-slate-950">${_esc(c.code)}</span>
                    <span class="text-[11.5px] font-bold text-white truncate">${_esc(c.title)}</span>
                </div>
                <div class="flex items-center gap-1.5 shrink-0">
                    <span class="text-[9px] px-1.5 py-0.5 rounded border font-bold mono ${bm.cls}">${_esc(bm.label)}</span>
                    <span class="text-[9.5px] px-1.5 py-0.5 rounded bg-slate-950 border border-slate-700 mono text-slate-300">${_esc(c.actualSummary)}</span>
                </div>
            </div>
            <div class="mt-1.5 h-1 w-full rounded-full bg-slate-800/90 overflow-hidden">
                <div class="h-full rounded-full transition-all ${bm.barCls}" style="width:${proxW}%"></div>
            </div>
            <div class="text-[10.5px] text-slate-200 leading-snug break-words mt-1.5">${c.detail}</div>
        `;
    }

    function _renderRightGateCards(activeBar, cfg, portfolio, nqMarket) {
        const cards = _buildRightGateCardsData(activeBar, cfg, portfolio, nqMarket);
        return cards.map((c) => `
            <div id="vizBuyGateCard_${_esc(c.id)}"
                 data-vb-card="${_esc(c.id)}"
                 class="${_gateCardClass(c)}"
                 onmouseenter="window._vizBuyHighlightGate('${_esc(c.id)}')"
                 onmouseleave="window._vizBuyHighlightGate(null)">
                ${_renderGateCardInnerHtml(c)}
            </div>
        `).join('');
    }

    function _syncRightGateCards(activeBar, cfg, portfolio, nqMarket) {
        const cardsEl = document.getElementById('vizBuyRightCards');
        if (!cardsEl) return;
        const cards = _buildRightGateCardsData(activeBar, cfg, portfolio, nqMarket);
        const allMounted = cards.every((c) => {
            const el = document.getElementById(`vizBuyGateCard_${c.id}`);
            return el && el.parentElement === cardsEl;
        });
        if (!allMounted) {
            cardsEl.innerHTML = _renderRightGateCards(activeBar, cfg, portfolio, nqMarket);
            cards.forEach((c) => {
                const el = document.getElementById(`vizBuyGateCard_${c.id}`);
                if (el) el.dataset.lastInner = _renderGateCardInnerHtml(c);
            });
            return;
        }
        cards.forEach((c) => {
            const el = document.getElementById(`vizBuyGateCard_${c.id}`);
            if (!el) return;
            const cls = _gateCardClass(c);
            if (el.className !== cls) {
                el.className = cls;
            }
            const inner = _renderGateCardInnerHtml(c);
            if (el.dataset.lastInner !== inner) {
                el.innerHTML = inner;
                el.dataset.lastInner = inner;
            }
        });
    }

    function _renderMinuteTableRows(bars, cfg, p) {
        const buyMinSet = new Set();
        const sellMinSet = new Set();
        const cancelMinSet = new Set();
        ((p && p.buy_events) || []).forEach((ev) => { const m = _eventMinIdx(ev, false); if (m !== null) buyMinSet.add(m); });
        ((p && p.sell_events) || []).forEach((ev) => { const m = _eventMinIdx(ev, false); if (m !== null) sellMinSet.add(m); });
        ((p && p.cancel_events) || []).forEach((ev) => { const m = _eventMinIdx(ev, true); if (m !== null) cancelMinSet.add(m); });

        let filtered = bars.map((b, i) => ({ b, idx: i })).reverse();
        if (state.tableFilter === 'close_or_pass') {
            filtered = filtered.filter((x) => x.b.overall_status === 'CLOSE' || x.b.overall_status === 'QUALIFIED');
        } else if (state.tableFilter === 'logged') {
            filtered = filtered.filter((x) => Boolean(x.b.logged_decision));
        }
        const rows = filtered.slice(0, 450);
        if (!rows.length) {
            return `<tr><td colspan="8" class="px-3 py-6 text-center text-slate-500 mono">No minute bars match the current filter.</td></tr>`;
        }
        const gateMeta = [
            ['entry_window', 'G1 Window'],
            ['rsi_entry', 'G2 1m RSI'],
            ['kinematics', 'G3 Kinematics'],
            ['projection', 'G4 Projection'],
            ['rsi_30d', 'G5 30D RSI'],
            ['nasdaq', 'G6 NASDAQ'],
            ['nasdaq_open', 'G7 NQ Open'],
            ['portfolio', 'G8 Portfolio'],
            ['contract_sel', 'G9 Contract'],
        ];
        return rows.map(({ b, idx }) => {
            const isSel = state.pinnedBarIdx === idx || (state.pinnedBarIdx === null && state.hoverBarIdx === idx);
            const g = b.gates || {};
            const pipsHtml = gateMeta.map(([k, lbl]) => {
                const gk = g[k];
                if (!gk || !gk.enabled || gk.status === 'DISABLED') {
                    return `<span class="w-1.5 h-3 rounded-sm bg-slate-800 border border-slate-700/60 inline-block" title="${_esc(lbl)}: disabled in parms.ini"></span>`;
                }
                const col = gk.status === 'PASS' ? 'bg-emerald-400' : (gk.status === 'CLOSE' ? 'bg-amber-400' : (gk.status === 'N/A' ? 'bg-slate-500' : 'bg-rose-500/85'));
                return `<span class="w-1.5 h-3 rounded-sm ${col} inline-block" title="${_esc(lbl)}: ${_esc(gk.status)}${gk.detail ? ` (${_esc(gk.detail)})` : ''}"></span>`;
            }).join('');

            const chips = [];
            if (g.rsi_entry) {
                const st = g.rsi_entry.status;
                const rVal = _num(b.rsi);
                const gap = rVal !== null ? (rVal - Number(cfg.rsi_low || 35)) : null;
                const isBnc = st === 'PASS' && Boolean(g.rsi_entry.via_bounce || (rVal !== null && rVal > Number(cfg.rsi_low || 35)));
                const cCls = st === 'PASS'
                    ? (isBnc ? 'text-cyan-300 border-cyan-500/40 bg-cyan-500/10' : 'text-emerald-300 border-emerald-500/40 bg-emerald-500/10')
                    : (st === 'CLOSE' ? 'text-amber-200 border-amber-400/50 bg-amber-500/15' : 'text-slate-400 border-slate-700 bg-slate-900');
                chips.push(`<span class="px-1 py-0.2 rounded border text-[9px] ${cCls}" title="${_esc(g.rsi_entry.detail || '')}">RSI ${rVal !== null ? rVal.toFixed(1) : '--'}${gap !== null ? ` (${gap >= 0 ? '+' : ''}${gap.toFixed(1)})` : ''}${isBnc ? ' BNC' : ''}</span>`);
            }
            if (g.kinematics) {
                const st = g.kinematics.status;
                const cCls = st === 'PASS' ? 'text-emerald-300 border-emerald-500/40 bg-emerald-500/10' : (st === 'CLOSE' ? 'text-amber-200 border-amber-400/50 bg-amber-500/15' : 'text-slate-400 border-slate-700 bg-slate-900');
                chips.push(`<span class="px-1 py-0.2 rounded border text-[9px] ${cCls}">KIN ${st === 'PASS' ? '✓' : (st === 'CLOSE' ? '~' : '✕')}</span>`);
            }
            if (g.projection && g.projection.enabled) {
                const st = g.projection.status;
                const cCls = st === 'PASS' ? 'text-emerald-300 border-emerald-500/40 bg-emerald-500/10' : (st === 'CLOSE' ? 'text-amber-200 border-amber-400/50 bg-amber-500/15' : 'text-slate-400 border-slate-700 bg-slate-900');
                chips.push(`<span class="px-1 py-0.2 rounded border text-[9px] ${cCls}">P̂ ${st === 'PASS' ? '✓' : (st === 'CLOSE' ? '~' : '✕')}</span>`);
            }
            if (g.rsi_30d && g.rsi_30d.enabled) {
                const st = g.rsi_30d.status;
                const cCls = st === 'PASS' ? 'text-emerald-300 border-emerald-500/40 bg-emerald-500/10' : (st === 'CLOSE' ? 'text-amber-200 border-amber-400/50 bg-amber-500/15' : 'text-rose-300 border-rose-500/40 bg-rose-500/10');
                chips.push(`<span class="px-1 py-0.2 rounded border text-[9px] ${cCls}">30D ${st}</span>`);
            }
            if (g.nasdaq && g.nasdaq.enabled) {
                const st = g.nasdaq.status;
                const cCls = st === 'PASS' ? 'text-emerald-300 border-emerald-500/40 bg-emerald-500/10' : (st === 'CLOSE' ? 'text-amber-200 border-amber-400/50 bg-amber-500/15' : 'text-rose-300 border-rose-500/40 bg-rose-500/10');
                chips.push(`<span class="px-1 py-0.2 rounded border text-[9px] ${cCls}">${_esc(cfg.nasdaq_symbol || 'QQQ')} ${st}</span>`);
            }
            if (g.nasdaq_open && g.nasdaq_open.enabled) {
                const st = g.nasdaq_open.status;
                const cCls = st === 'PASS' ? 'text-emerald-300 border-emerald-500/40 bg-emerald-500/10' : (st === 'CLOSE' ? 'text-amber-200 border-amber-400/50 bg-amber-500/15' : 'text-rose-300 border-rose-500/40 bg-rose-500/10');
                chips.push(`<span class="px-1 py-0.2 rounded border text-[9px] ${cCls}">vsOpen ${st}</span>`);
            }

            const vVal = _num(b.smoothed_velocity !== null && b.smoothed_velocity !== undefined ? b.smoothed_velocity : b.price_velocity);
            const aVal = _num(b.smoothed_acceleration !== null && b.smoothed_acceleration !== undefined ? b.smoothed_acceleration : b.price_acceleration);
            const pdVal = _num(b.projected_delta);
            const r30 = _num(b.rsi_30d);
            const bm = _statusBadgeMeta(b.overall_status, true);
            const tally = _formatGateTally(b);
            const barMin = _toMinIdx(b && (b.timestamp || b.minute));
            const hasCancelMark = barMin !== null && cancelMinSet.has(barMin);
            const hasBuyStar = (barMin !== null && buyMinSet.has(barMin)) || _isBuySubmitDecision(b.logged_decision);
            const hasSellStar = barMin !== null && sellMinSet.has(barMin);
            const starBadges = [
                hasBuyStar ? `<span class="px-1 py-0.2 rounded border text-[9px] font-bold bg-red-500/20 text-red-300 border-red-400/50 mr-1" title="BUY submitted / executed">&#9733; BUY</span>` : '',
                hasSellStar ? `<span class="px-1 py-0.2 rounded border text-[9px] font-bold bg-amber-500/20 text-amber-300 border-amber-400/50 mr-1" title="Option CLOSE / SELL executed">&#9733; CLOSE</span>` : '',
                hasCancelMark ? `<span class="px-1 py-0.2 rounded border text-[9px] font-bold bg-red-500/15 text-red-400 border-red-500/55 mr-1" title="Order canceled / unfilled">&#8856; CANCELED</span>` : '',
            ].join('');
            const logBadge = b.logged_decision
                ? `<span class="px-1 py-0.2 rounded border text-[9px] font-bold bg-indigo-500/20 text-indigo-200 border-indigo-400/45 mr-1">LOG: ${_esc(b.logged_decision)}</span>`
                : '';
            const reasonTxt = b.logged_reason || b.composite_reason || '--';

            const isPinnedRow = state.pinnedBarIdx === idx;
            return `
                <tr data-vb-idx="${idx}" data-vb-selected="${isSel ? '1' : '0'}" onclick="window._vizBuyPinBar(${idx})" onmouseenter="window._vizBuyHoverFromRow(${idx})" class="cursor-pointer transition ${isSel ? 'bg-cyan-950/60 ring-1 ring-inset ring-cyan-400/75' : 'hover:bg-slate-900/75'}">
                    <td class="px-2.5 py-1.5 whitespace-nowrap ${isPinnedRow ? 'text-cyan-300' : 'text-slate-200'} font-semibold">${_esc(_fmtBarClock(b, Boolean(b.is_live_tick)))}${isPinnedRow ? ' <span class="ml-1 px-1 py-0.2 rounded bg-cyan-500/20 border border-cyan-400/50 text-[8.5px] text-cyan-200">PIN</span>' : ''}</td>
                    <td class="px-2 py-1.5 text-right text-slate-200 whitespace-nowrap">${_esc(_px(b.close))}</td>
                    <td class="px-2 py-1.5 text-right whitespace-nowrap font-semibold ${(_num(b.rsi) ?? 99) <= (cfg.rsi_low ?? 35) ? 'text-emerald-300' : ((_num(b.rsi) ?? 99) <= (cfg.rsi_low ?? 35) + 5 ? 'text-amber-300' : 'text-slate-300')}">${_num(b.rsi) !== null ? _num(b.rsi).toFixed(1) : '--'}</td>
                    <td class="px-2 py-1.5 text-right whitespace-nowrap"><span class="${(vVal ?? 0) > 0 ? 'text-emerald-300' : 'text-rose-300'}">${_fmtSigned(vVal, 2)}</span> / <span class="${(aVal ?? 0) > 0 ? 'text-emerald-300' : 'text-amber-300'}">${_fmtSigned(aVal, 2)}</span></td>
                    <td class="px-2 py-1.5 text-right whitespace-nowrap ${(pdVal ?? 0) > 0 ? 'text-emerald-300' : 'text-rose-300'}">${_fmtSigned(pdVal, 3)}</td>
                    <td class="px-2 py-1.5 text-right whitespace-nowrap text-slate-300">${r30 !== null ? r30.toFixed(1) : '--'}</td>
                    <td class="px-2 py-1.5 whitespace-nowrap" title="${_esc(tally.tooltip)}">
                        <div class="inline-flex items-center gap-1">
                            <span class="inline-flex items-center gap-0.5">${pipsHtml}</span>
                            <span class="text-[9.5px] px-1 rounded border ${bm.cls}">${_esc(tally.shortText)}</span>
                        </div>
                    </td>
                    <td class="px-2.5 py-1.5 text-[10px]">
                        <div class="flex flex-wrap items-center gap-1 mb-0.5">${starBadges}${logBadge}${chips.join('')}</div>
                        <div class="text-slate-300 break-words leading-tight">${_esc(reasonTxt)}</div>
                    </td>
                </tr>
            `;
        }).join('');
    }

    function _getActiveBarContext(bars) {
        const activeIdx = state.pinnedBarIdx !== null
            ? Math.max(0, Math.min(bars.length - 1, state.pinnedBarIdx))
            : (state.hoverBarIdx !== null ? Math.max(0, Math.min(bars.length - 1, state.hoverBarIdx)) : Math.max(0, bars.length - 1));
        const activeBar = bars.length ? bars[activeIdx] : null;
        return { activeIdx, activeBar };
    }

    function _renderSummaryBannerHtml(p, cfg, bars, activeBar) {
        const regKey = (activeBar && activeBar.regime) || 'neutral';
        const rConf = (typeof REGIME_CONFIG !== 'undefined' && REGIME_CONFIG[regKey]) ? REGIME_CONFIG[regKey] : { label: regKey, icon: '•', badgeClass: 'bg-slate-800 text-slate-300 border-slate-700' };
        const bmTop = _statusBadgeMeta(activeBar ? activeBar.overall_status : 'REJECTED', cfg.enabled);
        const topTally = _formatGateTally(activeBar);
        const pDelta = _num(activeBar && activeBar.projected_delta);
        const viewClock = activeBar ? `${_fmtBarDateShort(activeBar)} ${_fmtBarDualClock(activeBar, cfg, Boolean(activeBar.is_live_tick))}` : '--';
        const isPinned = state.pinnedBarIdx !== null && activeBar;
        const isHover = !isPinned && state.hoverBarIdx !== null && activeBar;
        const crossTxt = String((activeBar && activeBar.crossover_signal) || 'none').replace(/_/g, ' ');
        const fDir = String((activeBar && activeBar.forecast_direction) || 'neutral');
        const fLabel = (typeof FORECAST_CONFIG !== 'undefined' && FORECAST_CONFIG[fDir]) ? FORECAST_CONFIG[fDir].label : ((activeBar && activeBar.trading_action) || fDir);

        return `
            <div class="flex flex-wrap items-center gap-2">
                <span class="font-extrabold text-white text-xs">${_esc(p.symbol || state.symbol || '--')}</span>
                <span class="text-[10px] px-2 py-0.5 rounded-full font-semibold border ${rConf.badgeClass}">${rConf.icon || ''} ${_esc(rConf.label)}</span>
                <span class="text-[9.5px] px-1.5 py-0.5 rounded border font-bold ${bmTop.cls}" title="${_esc(topTally.tooltip)}">${_esc(bmTop.label)} (${_esc(topTally.fullText)})</span>
                <span class="text-[10px] text-slate-400">Cross: <strong class="text-slate-200">${_esc(crossTxt)}</strong> · Forecast: <strong class="text-amber-300">${_esc(fLabel)}</strong></span>
                ${isPinned
                    ? `<span class="text-[9.5px] px-1.5 py-0.5 rounded bg-cyan-500/20 text-cyan-200 border border-cyan-400/50 font-bold">PINNED ${_esc(viewClock)}</span><button type="button" onclick="window._vizBuyPinBar(null)" class="px-2 py-0.5 rounded bg-slate-800 hover:bg-slate-700 text-cyan-300 border border-slate-700 text-[9.5px] cursor-pointer">Back to Live</button>`
                    : `<span class="text-slate-400">${isHover ? 'Inspecting' : 'Latest'} <strong class="text-slate-200">${_esc(viewClock)}</strong> (${bars.length} bars)</span>`
                }
            </div>
            <div class="flex flex-wrap items-center gap-3">
                <span>Close: <strong class="text-white">${_esc(_px(activeBar && activeBar.close))}</strong></span>
                <span>P̂<sub>t+1</sub>: <strong class="${(pDelta ?? 0) > 0 ? 'text-emerald-300' : 'text-rose-300'}">${_esc(_px(activeBar && activeBar.projected_price_next))} (${_fmtSigned(pDelta, 2)})</strong></span>
                <span>RSI: <strong class="${(_num(activeBar && activeBar.rsi) ?? 99) <= (cfg.rsi_low ?? 35) ? 'text-emerald-300' : 'text-purple-300'}">${_num(activeBar && activeBar.rsi) !== null ? _num(activeBar.rsi).toFixed(1) : '--'}</strong><span class="text-slate-500">/&le;${Number(cfg.rsi_low || 35).toFixed(0)}</span></span>
                <span>30D: <strong class="text-slate-200">${_num(activeBar && activeBar.rsi_30d) !== null ? _num(activeBar.rsi_30d).toFixed(1) : '--'}</strong></span>
            </div>
        `;
    }

    function _renderChartWindowBadgeHtml(cfg) {
        const winMeta = _getEntryWindowSummary(cfg);
        if (!winMeta.enabled) {
            return `Window: <span class="text-slate-400">Unrestricted</span>`;
        }
        if (winMeta.displayRange) {
            return `Window: <strong class="text-cyan-300">${_esc(winMeta.displayRange)}</strong> <span class="text-slate-400">(${_esc(winMeta.etRange)})</span>`;
        }
        return `Window: <strong class="text-cyan-300">${_esc(winMeta.etRange)}</strong>`;
    }

    function _renderReadoutHtml(activeBar, p) {
        const cfg = (p && p.buy_config) || {};
        const viewClock = activeBar ? `${_fmtBarDateShort(activeBar)} ${_fmtBarDualClock(activeBar, cfg, Boolean(activeBar.is_live_tick))}` : '--';
        const activeReason = (activeBar && (activeBar.logged_reason || activeBar.composite_reason)) || 'Awaiting bar telemetry...';
        const activeLogDec = activeBar && activeBar.logged_decision ? `[${activeBar.logged_decision}] ` : '';
        const barMin = _toMinIdx(activeBar && (activeBar.timestamp || activeBar.minute));
        const hasCancel = barMin !== null && ((p && p.cancel_events) || []).some((ev) => _eventMinIdx(ev, true) === barMin);
        const hasBuy = (barMin !== null && ((p && p.buy_events) || []).some((ev) => _eventMinIdx(ev, false) === barMin))
            || _isBuySubmitDecision(activeBar && activeBar.logged_decision);
        const hasSell = barMin !== null && ((p && p.sell_events) || []).some((ev) => _eventMinIdx(ev, false) === barMin);
        const evTag = [
            hasBuy ? `<span class="px-1 py-0.2 rounded bg-red-500/20 text-red-300 border border-red-400/45 text-[9.5px] font-bold">&#9733; BUY</span>` : '',
            hasSell ? `<span class="px-1 py-0.2 rounded bg-amber-500/20 text-amber-300 border border-amber-400/45 text-[9.5px] font-bold">&#9733; CLOSE/SELL</span>` : '',
            hasCancel ? `<span class="px-1 py-0.2 rounded bg-red-500/15 text-red-400 border border-red-500/55 text-[9.5px] font-bold">&#8856; CANCELED</span>` : '',
        ].filter(Boolean).join(' ');
        const reasonCls = activeReason === 'Awaiting bar telemetry...' && !activeBar ? 'temp-info-blink' : 'text-slate-300';
        return `<span class="inline-flex flex-wrap items-center gap-1.5"><strong class="text-cyan-300">${_esc(viewClock)}</strong>${evTag ? ` ${evTag}` : ''} · Close ${_esc(_px(activeBar && activeBar.close))} · v ${_fmtSigned(activeBar && (activeBar.smoothed_velocity ?? activeBar.price_velocity), 3)} · a ${_fmtSigned(activeBar && (activeBar.smoothed_acceleration ?? activeBar.price_acceleration), 3)}</span><span class="${reasonCls} truncate max-w-[430px]">${_esc(activeLogDec + activeReason)}</span>`;
    }

    function _syncDynamicInspectSlices() {
        const p = state.payload;
        if (!p) return;
        const cfg = p.buy_config || {};
        const bars = Array.isArray(p.history) ? p.history : [];
        const { activeIdx, activeBar } = _getActiveBarContext(bars);

        const bannerEl = document.getElementById('vizBuySummaryBanner');
        if (bannerEl) bannerEl.innerHTML = _renderSummaryBannerHtml(p, cfg, bars, activeBar);

        const readoutEl = document.getElementById('vizBuyHoverReadout');
        if (readoutEl) readoutEl.innerHTML = _renderReadoutHtml(activeBar, p);

        _syncRightGateCards(activeBar, cfg, p.portfolio_state || {}, p.nasdaq_market);

        const viewClock = activeBar ? `${_fmtBarDateShort(activeBar)} ${_fmtBarDualClock(activeBar, cfg, Boolean(activeBar.is_live_tick))}` : '--';
        const rightHintEl = document.getElementById('vizBuyRightHint');
        if (rightHintEl) {
            rightHintEl.innerHTML = `Shows enabled/disabled status and proximity at <strong class="text-cyan-300">${_esc(viewClock)}</strong> (hover chart or click row to inspect)`;
        }

        const reasonEl = document.getElementById('vizBuyReasonBox');
        if (reasonEl) {
            const activeReason = (activeBar && (activeBar.logged_reason || activeBar.composite_reason)) || 'Awaiting bar telemetry...';
            const activeLogDec = activeBar && activeBar.logged_decision ? `[${activeBar.logged_decision}] ` : '';
            reasonEl.textContent = activeLogDec + activeReason;
        }

        const chGrp = document.getElementById('vizBuyCrosshair');
        const chLine = document.getElementById('vizBuyCrossLine');
        const col = state.chartCols.find((c) => c.globalIdx === activeIdx);
        if (chGrp && chLine) {
            if (col) {
                chGrp.style.display = 'inline';
                chLine.setAttribute('x1', col.x.toFixed(1));
                chLine.setAttribute('x2', col.x.toFixed(1));
            } else {
                chGrp.style.display = 'none';
            }
        }

        const tbody = document.getElementById('vizBuyTableBody');
        if (tbody) {
            const prevSel = tbody.querySelector('tr[data-vb-selected="1"]');
            if (prevSel) {
                prevSel.setAttribute('data-vb-selected', '0');
                prevSel.className = 'cursor-pointer transition hover:bg-slate-900/75';
            }
            const nextSel = tbody.querySelector(`tr[data-vb-idx="${activeIdx}"]`);
            if (nextSel) {
                nextSel.setAttribute('data-vb-selected', '1');
                nextSel.className = 'cursor-pointer transition bg-cyan-950/60 ring-1 ring-inset ring-cyan-400/75';
            }
        }
    }

    function _fitThreeRowTableHeight(targetIdx, opts = {}) {
        const scrollToRow = Boolean(opts && opts.scrollToRow);
        const smooth = Boolean(opts && opts.smooth);
        const container = document.getElementById('vizBuyTableScroll');
        if (!container) return;
        const thead = container.querySelector('thead');
        const headH = thead ? Math.ceil(thead.getBoundingClientRect().height) : 26;
        const tbody = document.getElementById('vizBuyTableBody');
        if (!tbody) return;
        const allRows = Array.from(tbody.querySelectorAll('tr[data-vb-idx]'));
        if (!allRows.length) {
            const emptyH = `${headH + 64}px`;
            if (container.style.height !== emptyH) container.style.height = emptyH;
            return;
        }

        let focusPos = 0;
        if (targetIdx !== null && targetIdx !== undefined) {
            const found = allRows.findIndex((r) => Number(r.getAttribute('data-vb-idx')) === Number(targetIdx));
            if (found >= 0) focusPos = found;
        }

        let startPos = 0;
        if (allRows.length > 3) {
            if (focusPos <= 0) startPos = 0;
            else if (focusPos >= allRows.length - 1) startPos = allRows.length - 3;
            else startPos = focusPos - 1;
        }
        const winRows = allRows.slice(startPos, startPos + 3);
        const rowsHeight = winRows.reduce((acc, r) => acc + Math.ceil(r.getBoundingClientRect().height || 44), 0);
        const exactContainerH = Math.max(120, headH + rowsHeight + 2);
        const nextH = `${exactContainerH}px`;
        if (container.style.height !== nextH) {
            container.style.height = nextH;
        }

        if (scrollToRow) {
            const topRow = winRows[0];
            if (topRow) {
                const targetTop = Math.max(
                    0,
                    topRow.getBoundingClientRect().top - container.getBoundingClientRect().top + container.scrollTop - headH
                );
                if (typeof container.scrollTo === 'function') {
                    container.scrollTo({ top: targetTop, behavior: smooth ? 'smooth' : 'auto' });
                } else {
                    container.scrollTop = targetTop;
                }
            }
            const body = document.getElementById('vizBuyBody');
            if (body) {
                const bRect = body.getBoundingClientRect();
                const cRect = container.getBoundingClientRect();
                if (cRect.bottom > bRect.bottom - 6) {
                    const delta = cRect.bottom - (bRect.bottom - 6);
                    if (typeof body.scrollBy === 'function') {
                        body.scrollBy({ top: delta, behavior: smooth ? 'smooth' : 'auto' });
                    } else {
                        body.scrollTop += delta;
                    }
                }
            }
        }
    }

    function _renderDatePromptHtml() {
        const today = state.todayDate || _localTodayIso();
        const defDate = state.selectedDate || state.defaultDate || today;
        const dates = Array.isArray(state.availableDates) ? state.availableDates : [];

        const isSqqqPrompt = (state.viewMode === 'sqqq');
        const promptTitle = isSqqqPrompt ? 'Visualize SQQQ · Lookback Date Prompt' : 'Visualize Buy · Lookback Date Prompt';
        const promptBtnTxt = isSqqqPrompt ? 'Open Visualize SQQQ &rarr;' : 'Open Visualize Buy &rarr;';
        const promptAccent = isSqqqPrompt ? 'text-violet-300' : 'text-cyan-300';
        const promptDot = isSqqqPrompt ? 'bg-violet-400' : 'bg-cyan-400';

        const chipsHtml = state.datesLoading && dates.length === 0
            ? `<div class="text-xs mono py-6 text-center temp-info-blink">Scanning available trading sessions &amp; ${isSqqqPrompt ? 'sqqq_buyer' : 'option_buyer'} logs for ${_esc(state.symbol)}...</div>`
            : (dates.length
                ? dates.map((d) => {
                    const isSel = d.date === defDate;
                    const hasData = (d.bars_count || 0) > 0 || (d.logs_count || 0) > 0 || (d.buy_events_count || 0) > 0 || (d.cancel_events_count || 0) > 0;
                    const badgeCls = d.is_today
                        ? 'bg-emerald-500/20 text-emerald-300 border-emerald-500/45'
                        : 'bg-amber-500/15 text-amber-200 border-amber-400/45';
                    const cardCls = isSel
                        ? 'border-cyan-400/80 bg-cyan-950/35 ring-1 ring-cyan-400/40'
                        : (hasData ? 'border-slate-700/80 bg-slate-900/75 hover:border-cyan-500/50 hover:bg-slate-900' : 'border-slate-800/80 bg-slate-950/60 opacity-75 hover:opacity-100');
                    return `
                        <button type="button" onclick="window._vizBuyConfirmDate('${_esc(d.date)}')" class="w-full text-left px-3.5 py-2.5 rounded-xl border transition cursor-pointer flex items-center justify-between gap-3 ${cardCls}">
                            <div class="min-w-0">
                                <div class="flex items-center gap-2">
                                    <span class="text-xs font-bold text-white mono">${_esc(d.label || d.date)}</span>
                                    <span class="text-[9.5px] px-1.5 py-0.5 rounded border font-semibold mono ${badgeCls}">${d.is_today ? 'REALTIME' : 'LOOKBACK'}</span>
                                </div>
                                <div class="text-[10.5px] text-slate-400 mono mt-0.5">
                                    ${Number(d.bars_count || 0)} bars · ${Number(d.logs_count || 0)} ${isSqqqPrompt ? 'SQQQ ' : ''}BUY logs${d.buy_events_count ? ` · ${Number(d.buy_events_count)} buys` : ''}${d.cancel_events_count ? ` · ${Number(d.cancel_events_count)} canceled` : ''}
                                </div>
                            </div>
                            <span class="text-[11px] font-semibold ${promptAccent} mono shrink-0">Open &rarr;</span>
                        </button>
                    `;
                }).join('')
                : `<div class="text-xs text-slate-400 mono py-4 text-center">No prior dates detected yet — enter a date above or open Today (${_esc(today)}).</div>`);

        return `
            <div class="max-w-2xl mx-auto my-4 bg-slate-950/85 border border-slate-700/90 rounded-2xl p-5 sm:p-6 shadow-2xl space-y-5">
                <div class="flex items-start justify-between gap-3">
                    <div>
                        <div class="inline-flex items-center gap-2 text-[10.5px] uppercase tracking-wider font-bold ${promptAccent} mono mb-1">
                            <span class="w-2 h-2 rounded-full ${promptDot}"></span>
                            <span>${promptTitle}</span>
                        </div>
                        <h4 class="text-base font-extrabold text-white">Select Trading Date for <span class="${promptAccent}">${_esc(state.symbol || '--')}</span></h4>
                        <p class="text-xs text-slate-400 mt-1 leading-relaxed">
                            Inspect &amp; symbol tracker log rows stay strictly realtime (today only). Pick <strong class="text-slate-200">Today</strong> for live monitoring or choose a prior session below to look back at historical gates, RSI proximity, and ${isSqqqPrompt ? 'SQQQ Buyer ' : ''}BUY logs.
                        </p>
                    </div>
                </div>

                <form onsubmit="event.preventDefault(); window._vizBuyConfirmDateFromInput();" class="bg-slate-900/90 border border-slate-800 rounded-xl p-3.5 flex flex-wrap items-end gap-3">
                    <div class="flex-1 min-w-[190px]">
                        <label for="vizBuyPromptDateInput" class="block text-[10.5px] uppercase tracking-wider text-slate-400 font-semibold mono mb-1">Session / Lookback Date</label>
                        <input id="vizBuyPromptDateInput" type="date" value="${_esc(defDate)}" max="${_esc(today)}" class="w-full bg-slate-950 border border-slate-700 focus:border-cyan-400 rounded-lg px-3 py-2 text-xs text-white mono focus:outline-none" />
                    </div>
                    <button type="submit" class="px-4 py-2 rounded-lg bg-gradient-to-r ${isSqqqPrompt ? 'from-violet-600 to-indigo-600 hover:from-violet-500 hover:to-indigo-500' : 'from-cyan-600 to-indigo-600 hover:from-cyan-500 hover:to-indigo-500'} text-white text-xs font-bold mono shadow-md transition cursor-pointer">
                        ${promptBtnTxt}
                    </button>
                </form>

                <div class="space-y-2">
                    <div class="flex items-center justify-between text-[10.5px] uppercase tracking-wider text-slate-400 font-bold mono">
                        <span>Quick Pick Available Sessions</span>
                        <span>Today: ${_esc(today)}</span>
                    </div>
                    <div class="space-y-2 max-h-[280px] overflow-y-auto pr-0.5">${chipsHtml}</div>
                </div>
            </div>
        `;
    }

    function _setHtmlIfChanged(el, html) {
        if (!el) return false;
        if (el.dataset.lastHtml === html) return false;
        el.innerHTML = html;
        el.dataset.lastHtml = html;
        return true;
    }

    function _renderWindowGroupHtml() {
        return [20, 60, 120, 240, 390]
            .map((w) => `<button type="button" onclick="window._vizBuySetWindow(${w})" class="px-1.5 py-0.5 rounded font-semibold transition cursor-pointer ${state.windowBars === w ? 'bg-indigo-600 text-white' : 'text-slate-400 hover:text-white'}">${w >= 60 ? (w === 390 ? '6.5h' : `${w / 60}h`) : `${w}m`}</button>`)
            .join('');
    }

    function _renderChartLegendHtml(cfg, sellLegendExtra) {
        return `
            <span class="inline-flex items-center gap-1 text-emerald-300"><span class="w-2.5 h-0.5 bg-emerald-400 inline-block"></span>BUY &le;${Number(cfg.rsi_low || 35).toFixed(0)}</span>
            ${(cfg.oversold_lookback_minutes || 0) > 0 ? `<span class="inline-flex items-center gap-1 text-cyan-300"><span class="w-2.5 h-0.5 bg-cyan-400 inline-block"></span>Bounce &le;${Number(cfg.bounce_rsi_max).toFixed(0)}</span>` : ''}
            <span class="inline-flex items-center gap-1 text-rose-300"><span class="w-2.5 h-0.5 bg-rose-400 inline-block"></span>SELL &ge;${Number(cfg.rsi_high || 65).toFixed(0)}</span>
            <span class="inline-flex items-center gap-1 text-amber-300" title="RSI within +5 of BUY threshold (CLOSE ~ gate) on Band 3"><span class="w-2 h-2 rounded-full bg-amber-400 inline-block"></span>Near Buy</span>
            <span class="inline-flex items-center gap-1 text-red-400" title="Submitted or filled option BUY on Band 1 Price">&#9733; Buy</span>
            <span class="inline-flex items-center gap-1 text-amber-300" title="Executed or submitted option CLOSE / SELL on Band 1 Price">&#9733; Close/Sell</span>
            <span class="inline-flex items-center gap-1 text-red-400" title="Canceled, expired, or rejected option order on Band 1 Price (unfilled)"><svg viewBox="0 0 14 14" class="w-2.5 h-2.5 inline-block shrink-0" aria-hidden="true"><circle cx="7" cy="7" r="4.2" fill="none" stroke="#ff3b30" stroke-width="1.45"/><line x1="4.1" y1="9.9" x2="9.9" y2="4.1" stroke="#ff3b30" stroke-width="1.45" stroke-linecap="round"/></svg><span>Canceled</span></span>
            ${sellLegendExtra}
        `;
    }

    function _renderTableFilterGroupHtml(barsLen, closeCnt, qualCnt, logCnt) {
        return `
            <button type="button" onclick="window._vizBuySetFilter('all')" class="px-2 py-0.5 rounded font-semibold cursor-pointer ${state.tableFilter === 'all' ? 'bg-cyan-500/20 text-cyan-200' : 'text-slate-400 hover:text-white'}">All (${barsLen})</button>
            <button type="button" onclick="window._vizBuySetFilter('close_or_pass')" class="px-2 py-0.5 rounded font-semibold cursor-pointer ${state.tableFilter === 'close_or_pass' ? 'bg-amber-500/20 text-amber-200' : 'text-slate-400 hover:text-white'}">Close &amp; Qual (${closeCnt + qualCnt})</button>
            <button type="button" onclick="window._vizBuySetFilter('logged')" class="px-2 py-0.5 rounded font-semibold cursor-pointer ${state.tableFilter === 'logged' ? 'bg-indigo-500/20 text-indigo-200' : 'text-slate-400 hover:text-white'}">Buy Logs (${logCnt})</button>
        `;
    }

    function _renderNotesWrapHtml(cfg) {
        const notes = [];
        const isSqqq = Boolean(cfg.is_sqqq_buyer);
        if (isSqqq) {
            const trkSym = cfg.sqqq_tracking_symbol || cfg.nasdaq_symbol || 'QQQ';
            const purSym = cfg.sqqq_purchase_symbol || state.symbol || 'SQQQ';
            notes.push({
                cls: 'border-violet-500/45 bg-violet-950/30 text-violet-100',
                html: `<strong>SQQQ Buyer Inverse Mode (<code>[sqqq_buyer]</code>):</strong> Buys <code>${_esc(purSym)}</code> only when <code>${_esc(trkSym)} &lt; 0</code> vs previous close (inverse of <code>nasdaq_must_be_positive</code>) and ignores <code>nasdaq_must_be_above_open</code>. All other entry, sizing, and contract selection rules inherit from <code>[option_buyer]</code>.`,
            });
        }
        if (cfg.dry_run) {
            notes.push({ cls: 'border-amber-500/45 bg-amber-950/25 text-amber-200', html: `<strong>Dry-Run Active (<code>dry_run=true</code>):</strong> Qualifying setups log <code>QUALIFIED_DRY_RUN</code> in Buy/Sell Log without placing broker orders.` });
        }
        if ((cfg.oversold_lookback_minutes || 0) > 0) {
            notes.push({ cls: 'border-cyan-500/35 bg-cyan-950/20 text-cyan-100', html: `<strong>Bounce Lookback Active (<code>oversold_lookback_minutes=${cfg.oversold_lookback_minutes}</code>):</strong> Allows entry up to <code>bounce_rsi_max=${Number(cfg.bounce_rsi_max).toFixed(1)}</code> if a prior bar dipped &le; <code>rsi_low=${Number(cfg.rsi_low).toFixed(1)}</code> and velocity <code>v &gt; 0</code>.` });
        }
        const offList = [
            !cfg.rsi_30d_enabled ? 'rsi_30d_enabled=false' : null,
            (!isSqqq && !cfg.nasdaq_must_be_positive) ? 'nasdaq_must_be_positive=false' : null,
            (!isSqqq && !cfg.nasdaq_must_be_above_open) ? 'nasdaq_must_be_above_open=false' : null,
        ].filter(Boolean).join(', ');
        if (offList) {
            notes.push({ cls: 'border-slate-700 bg-slate-900/60 text-slate-300', html: `<strong>Informational Filters OFF (<code>${_esc(offList)}</code>):</strong> Values are still tracked and displayed live above, but do not block buys.` });
        }
        if (!notes.length) return '';
        return `
            <div class="bg-slate-950/70 border border-slate-800 rounded-xl p-3 space-y-1.5">
                <div class="text-[10.5px] font-bold uppercase tracking-wider text-amber-300">Active parms.ini Interactions</div>
                ${notes.map((n) => `<div class="px-2.5 py-1.5 rounded-lg border text-[10.5px] leading-snug ${n.cls}">${n.html}</div>`).join('')}
            </div>
        `;
    }

    function _renderBuyNowBannerHtml() {
        const b = state.buyNowBanner;
        if (!b || (Date.now() - b.ts) > 30000) return '';
        const boxCls = b.isDryRun
            ? 'border-amber-500/60 bg-amber-950/45 text-amber-200'
            : 'border-emerald-500/60 bg-emerald-950/45 text-emerald-200';
        return `
            <div class="rounded-xl border ${boxCls} px-3.5 py-2 text-xs mono flex items-center justify-between gap-3">
                <span class="break-words">${_esc(b.message || '')}</span>
                <button type="button" onclick="window._vizBuyDismissBuyNowBanner()" class="shrink-0 px-1.5 py-0.5 rounded bg-slate-900/70 hover:bg-slate-800 text-slate-300 hover:text-white text-[10px] cursor-pointer" title="Dismiss">&times;</button>
            </div>
        `;
    }

    function _syncVizBuyNowButton(cfg) {
        const btn = document.getElementById('btnVizBuyNow');
        const lbl = document.getElementById('btnVizBuyNowLabel');
        const dryTag = document.getElementById('btnVizBuyNowDryTag');
        if (!btn) return;
        const sym = String(state.symbol || '').trim().toUpperCase();
        const isSqqq = Boolean(cfg && cfg.is_sqqq_buyer);
        const secName = isSqqq ? '[sqqq_buyer]' : '[option_buyer]';
        const ob = isSqqq
            ? ((typeof latestSqqqBuyerStatus !== 'undefined' && latestSqqqBuyerStatus) ? latestSqqqBuyerStatus : {})
            : ((typeof latestOptionBuyerStatus !== 'undefined' && latestOptionBuyerStatus) ? latestOptionBuyerStatus : {});
        const obMode = String((cfg && cfg.mode) || ob.mode || '').trim().toLowerCase();
        const isDry = Boolean((cfg && cfg.dry_run) || ob.dry_run || obMode === 'dry_run');
        const ot = String((cfg && cfg.order_type) || ob.order_type || 'limit').trim().toLowerCase() === 'market' ? 'MARKET' : 'LIMIT';
        if (lbl) lbl.textContent = sym ? `Buy Now! · ${sym}` : 'Buy Now!';
        if (dryTag) dryTag.classList.toggle('hidden', !isDry);
        btn.disabled = !sym || (typeof openBuyNowConfirmModal !== 'function');
        btn.title = sym
            ? (isDry
                ? `Simulate ${ot}/MARKET option buy for ${sym} (${secName} dry_run = true)`
                : `Instant ${ot}/MARKET option buy for ${sym} via ${secName} chain rules`)
            : 'Select a symbol to place an instant option buy';
    }

    function _mountViewSkeleton(body) {
        body.innerHTML = `
            <div id="vizBuyViewRoot" class="space-y-2.5">
                <div id="vizBuyBuyNowBanner"></div>
                <div id="vizBuySummaryBanner" class="px-3 py-2 rounded-xl bg-slate-950/80 border border-slate-800 flex flex-wrap items-center justify-between gap-2 text-[11px] mono"></div>
                <div class="grid grid-cols-1 xl:grid-cols-12 gap-3 items-start">
                    <!-- Left: Inspect Basis Extended with Buy Thresholds & 3-Row Minute-by-Minute Breakdown -->
                    <div class="xl:col-span-7 space-y-2.5">
                        <div class="bg-slate-950/70 border border-slate-800 rounded-xl p-2.5 space-y-1.5">
                            <div class="flex flex-wrap items-center justify-between gap-2">
                                <div class="flex flex-wrap items-center gap-2">
                                    <span class="text-[11px] font-bold uppercase tracking-wider text-slate-200">Inspect Kinematics &amp; Minute Buy-Threshold Overlay</span>
                                    <div id="vizBuyWindowGroup" class="inline-flex items-center rounded-lg border border-slate-700/80 bg-slate-900/90 p-0.5 text-[10px] mono"></div>
                                    <span id="vizBuyChartWindowBadge" class="inline-flex items-center gap-1 px-2 py-0.5 rounded-md bg-slate-900/90 border border-slate-700/80 text-[10px] mono text-slate-300" title="Gate 1 trading window in active display timezone and US/Eastern"></span>
                                </div>
                                <button id="btnVizBuyNow" type="button" onclick="window._vizBuyOpenBuyNow()" class="buy-now-urgent-btn inline-flex items-center gap-1.5 px-3 py-1 rounded-lg bg-gradient-to-r from-emerald-600 via-green-500 to-emerald-600 hover:from-emerald-500 hover:via-green-400 hover:to-emerald-500 text-white border border-emerald-300/90 text-[11px] font-extrabold tracking-wide shadow-md transition disabled:opacity-35 disabled:cursor-not-allowed disabled:shadow-none cursor-pointer shrink-0" title="Instant LIMIT or MARKET Option Buy for symbol">
                                    <svg class="buy-now-bolt-icon w-3.5 h-3.5 shrink-0" viewBox="0 0 24 24" fill="none" aria-hidden="true">
                                        <path d="M13.2 2L4.5 13.5H11.5L10.3 22L19.5 10.2H12.5L13.2 2Z" fill="#ecfdf5" stroke="#ffffff" stroke-width="1.3" stroke-linejoin="round"/>
                                    </svg>
                                    <span id="btnVizBuyNowLabel">Buy Now!</span>
                                    <span id="btnVizBuyNowDryTag" class="hidden text-[9px] px-1 py-0.2 rounded bg-amber-950/75 text-amber-200 border border-amber-300/70 font-bold mono uppercase">DRY</span>
                                </button>
                            </div>
                            <div id="vizBuyChartLegend" class="flex flex-wrap items-center gap-2 text-[10px] mono text-slate-400"></div>
                            <div id="vizBuyHoverReadout" class="text-[10.5px] mono bg-slate-900/90 border border-slate-800 rounded-lg px-2.5 py-1 flex flex-wrap items-center justify-between gap-2"></div>
                            <div id="vizBuyChartWrap" class="w-full overflow-x-auto"></div>
                        </div>

                        <!-- Minute-by-Minute Visual Gate & Reason/Details Table (sized for 3 whole rows) -->
                        <div class="bg-slate-950/70 border border-slate-800 rounded-xl overflow-hidden">
                            <div class="px-3 py-1.5 border-b border-slate-800 bg-slate-950/90 flex flex-wrap items-center justify-between gap-2">
                                <div class="flex items-center gap-2">
                                    <span class="w-1.5 h-1.5 rounded-full bg-cyan-400"></span>
                                    <span class="text-[11px] font-bold uppercase tracking-wider text-slate-200">Minute-by-Minute Gate Proximity &amp; Reason / Details</span>
                                    <span class="text-[10px] mono text-slate-400">3-row view · click row or chart</span>
                                </div>
                                <div id="vizBuyTableFilterGroup" class="inline-flex items-center rounded-lg bg-slate-900 border border-slate-800 p-0.5 text-[10px] mono"></div>
                            </div>
                            <div id="vizBuyTableScroll" class="relative h-[182px] overflow-auto">
                                <table class="w-full text-left text-[11px] mono">
                                    <thead class="sticky top-0 bg-slate-950 text-[10px] text-slate-400 border-b border-slate-800 z-10">
                                        <tr>
                                            <th class="px-2.5 py-1.5">Time</th>
                                            <th class="px-2 py-1.5 text-right">Close</th>
                                            <th class="px-2 py-1.5 text-right">RSI</th>
                                            <th class="px-2 py-1.5 text-right">v / a</th>
                                            <th class="px-2 py-1.5 text-right">Proj &Delta;</th>
                                            <th class="px-2 py-1.5 text-right">30D</th>
                                            <th class="px-2 py-1.5">Gates</th>
                                            <th class="px-2.5 py-1.5 w-full">Enabled Status &amp; Reason / Details</th>
                                        </tr>
                                    </thead>
                                    <tbody id="vizBuyTableBody" class="divide-y divide-slate-800/60"></tbody>
                                </table>
                            </div>
                        </div>
                    </div>

                    <!-- Right: parms.ini Evaluation Order, Enabled Status & Live Proximity Map -->
                    <div id="vizBuyRightCol" class="xl:col-span-5 space-y-2.5 xl:max-h-[calc(94vh-136px)] xl:overflow-y-auto xl:pr-1">
                        <div class="bg-slate-950/70 border border-slate-800 rounded-xl p-3 space-y-2">
                            <div class="flex items-center justify-between gap-2">
                                <div class="min-w-0">
                                    <div class="text-[11px] font-bold uppercase tracking-wider text-white">Buy Gate Evaluation Order &amp; parms.ini Map</div>
                                    <div id="vizBuyRightHint" class="text-[10px] text-slate-400"></div>
                                </div>
                                <div id="vizBuyLiveEdgeWrap" class="shrink-0"></div>
                            </div>
                            <div id="vizBuyRightCards" class="space-y-1.5"></div>
                        </div>

                        <div class="bg-slate-950/70 border border-slate-800 rounded-xl p-3 space-y-1.5">
                            <div class="text-[10.5px] font-bold uppercase tracking-wider text-cyan-300">Synthesized / Logged Reason (Buy/Sell Log Format)</div>
                            <div id="vizBuyReasonBox" class="px-2.5 py-2 rounded-lg bg-slate-900/85 border border-slate-800 text-[10.5px] mono text-slate-200 break-words"></div>
                        </div>

                        <div id="vizBuyNotesWrap"></div>
                    </div>
                </div>
            </div>
        `;
    }

    function _updateViewInPlace(p) {
        const cfg = p.buy_config || {};
        const bars = Array.isArray(p.history) ? p.history : [];
        const { activeIdx, activeBar } = _getActiveBarContext(bars);
        const latestBar = bars.length ? bars[bars.length - 1] : null;
        const closeCnt = bars.filter((b) => b.overall_status === 'CLOSE').length;
        const qualCnt = bars.filter((b) => b.overall_status === 'QUALIFIED').length;
        const logCnt = bars.filter((b) => Boolean(b.logged_decision)).length;
        const viewClock = activeBar ? `${_fmtBarDateShort(activeBar)} ${_fmtBarDualClock(activeBar, cfg, Boolean(activeBar.is_live_tick))}` : '--';

        const buyEvents = Array.isArray(p.buy_events) ? p.buy_events : [];
        const sellEvents = Array.isArray(p.sell_events) ? p.sell_events : [];
        const cancelEvents = Array.isArray(p.cancel_events) ? p.cancel_events : [];
        const svgHtml = _buildSvgChart(bars, cfg, { buy: buyEvents, sell: sellEvents, cancel: cancelEvents }, activeIdx);
        const visibleSlice = bars.slice(-Math.max(10, state.windowBars || 60));
        const visMinSet = new Set(visibleSlice.map((b) => _toMinIdx(b && (b.timestamp || b.minute))).filter((m) => m !== null));
        const offWinSells = sellEvents.filter((ev) => {
            const m = _eventMinIdx(ev, false);
            return m !== null && !visMinSet.has(m);
        });
        const sellLegendExtra = offWinSells.length > 0 && state.windowBars < 390
            ? `<button type="button" onclick="window._vizBuySetWindow(390)" class="px-1.5 py-0.2 rounded bg-amber-500/15 hover:bg-amber-500/30 border border-amber-400/45 text-amber-200 text-[9.5px] cursor-pointer" title="Switch to 6.5h full day view to show all Close/Sell stars">${offWinSells.length} @ ${_esc(_eventDisplayClock(offWinSells[0]))} &rarr; 6.5h</button>`
            : '';
        const activeReason = (activeBar && (activeBar.logged_reason || activeBar.composite_reason)) || 'Awaiting bar telemetry...';
        const activeLogDec = activeBar && activeBar.logged_decision ? `[${activeBar.logged_decision}] ` : '';

        _setHtmlIfChanged(document.getElementById('vizBuyBuyNowBanner'), _renderBuyNowBannerHtml());
        _setHtmlIfChanged(document.getElementById('vizBuySummaryBanner'), _renderSummaryBannerHtml(p, cfg, bars, activeBar));
        _setHtmlIfChanged(document.getElementById('vizBuyWindowGroup'), _renderWindowGroupHtml());
        _setHtmlIfChanged(document.getElementById('vizBuyChartWindowBadge'), _renderChartWindowBadgeHtml(cfg));
        _syncVizBuyNowButton(cfg);
        _setHtmlIfChanged(document.getElementById('vizBuyChartLegend'), _renderChartLegendHtml(cfg, sellLegendExtra));
        _setHtmlIfChanged(document.getElementById('vizBuyHoverReadout'), _renderReadoutHtml(activeBar, p));

        const chartWrap = document.getElementById('vizBuyChartWrap');
        if (chartWrap) {
            const prevChartX = chartWrap.scrollLeft;
            if (_setHtmlIfChanged(chartWrap, svgHtml) && prevChartX > 0) {
                chartWrap.scrollLeft = prevChartX;
            }
        }

        _setHtmlIfChanged(document.getElementById('vizBuyTableFilterGroup'), _renderTableFilterGroupHtml(bars.length, closeCnt, qualCnt, logCnt));

        const tableScrollEl = document.getElementById('vizBuyTableScroll');
        const tbodyEl = document.getElementById('vizBuyTableBody');
        if (tbodyEl) {
            const prevTableScroll = tableScrollEl ? tableScrollEl.scrollTop : 0;
            const tableChanged = _setHtmlIfChanged(tbodyEl, _renderMinuteTableRows(bars, cfg, p));
            if (tableChanged && tableScrollEl && prevTableScroll > 0 && tableScrollEl.scrollTop !== prevTableScroll) {
                tableScrollEl.scrollTop = prevTableScroll;
            }
        }

        const rightHintHtml = `Shows enabled/disabled status and proximity at <strong class="text-cyan-300">${_esc(viewClock)}</strong> (hover chart or click row to inspect)`;
        _setHtmlIfChanged(document.getElementById('vizBuyRightHint'), rightHintHtml);

        const liveEdgeHtml = (latestBar && activeBar && activeBar !== latestBar)
            ? `<button type="button" onclick="window._vizBuyPinBar(null)" class="px-2 py-0.5 rounded bg-indigo-500/20 hover:bg-indigo-500/35 text-indigo-200 border border-indigo-400/50 text-[10px] font-semibold mono cursor-pointer shrink-0">Live Edge</button>`
            : '';
        _setHtmlIfChanged(document.getElementById('vizBuyLiveEdgeWrap'), liveEdgeHtml);

        _syncRightGateCards(activeBar, cfg, p.portfolio_state || {}, p.nasdaq_market);

        const reasonEl = document.getElementById('vizBuyReasonBox');
        const nextReasonText = activeLogDec + activeReason;
        if (reasonEl && reasonEl.textContent !== nextReasonText) {
            reasonEl.textContent = nextReasonText;
        }

        _setHtmlIfChanged(document.getElementById('vizBuyNotesWrap'), _renderNotesWrapHtml(cfg));

        _fitThreeRowTableHeight(state.pinnedBarIdx, { scrollToRow: false });
        _applyGateHighlightOnChart();
    }

    function _renderBody() {
        const body = document.getElementById('vizBuyBody');
        if (!body) return;
        if (state.stage === 'date_prompt') {
            body.innerHTML = _renderDatePromptHtml();
            return;
        }
        if (state.loading && !state.payload) {
            const secLbl = state.viewMode === 'sqqq' ? '[sqqq_buyer]' : '[option_buyer]';
            body.innerHTML = `<div class="text-xs text-center py-12 mono temp-info-blink">Loading ${secLbl} parms.ini map and telemetry for ${_esc(state.symbol)} (${_esc(state.selectedDate || 'today')})...</div>`;
            return;
        }
        if (state.error && !state.payload) {
            const viewLbl = state.viewMode === 'sqqq' ? 'Visualize SQQQ' : 'Visualize Buy';
            body.innerHTML = `<div class="p-4 rounded-xl bg-rose-950/40 border border-rose-500/50 text-xs mono text-rose-200">Failed to load ${viewLbl} telemetry: ${_esc(state.error)}</div>`;
            return;
        }
        const p = state.payload;
        if (!p) return;

        if (!document.getElementById('vizBuyViewRoot')) {
            _mountViewSkeleton(body);
        }
        _updateViewInPlace(p);
    }

    function _applyGateHighlightOnChart() {
        const svg = document.getElementById('vizBuyChartSvg');
        if (!svg) return;
        const els = svg.querySelectorAll('.vb-chart-gate');
        els.forEach((el) => {
            if (!state.highlightGate) {
                el.style.opacity = '';
                el.style.filter = '';
                return;
            }
            const match = el.getAttribute('data-vb-gate') === state.highlightGate;
            el.style.opacity = match ? '1' : '0.28';
            el.style.filter = match ? 'drop-shadow(0 0 4px rgba(34,211,238,0.8))' : '';
        });
    }

    function _vizCacheKey(sym, dateStr, cad) {
        const modeTag = state.viewMode === 'sqqq' ? 'sqqq' : 'buy';
        return `${modeTag}|${String(sym || '').trim().toUpperCase()}|${String(dateStr || '').trim()}|${cad === '5s' ? '5s' : '1m'}`;
    }

    function _getCachedVizPayload(sym, dateStr, cad, maxAgeMs = 20000) {
        const key = _vizCacheKey(sym, dateStr, cad);
        const entry = state.viewCache && state.viewCache[key];
        if (!entry || !entry.payload) return null;
        if ((Date.now() - entry.ts) > maxAgeMs) return null;
        return entry.payload;
    }

    function _storeCachedVizPayload(sym, dateStr, cad, payload) {
        if (!payload || !state.viewCache) return;
        const key = _vizCacheKey(sym, dateStr, cad);
        state.viewCache[key] = { ts: Date.now(), payload };
        const keys = Object.keys(state.viewCache);
        if (keys.length > 24) {
            delete state.viewCache[keys[0]];
        }
    }

    async function _fetchAvailableDates() {
        if (!state.isOpen || !state.symbol) return;
        if (state.datesAbortCtrl) {
            try { state.datesAbortCtrl.abort(); } catch (_) {}
            state.datesAbortCtrl = null;
        }
        const ctrl = typeof AbortController !== 'undefined' ? new AbortController() : null;
        state.datesAbortCtrl = ctrl;
        const reqSeq = ++state.datesReqSeq;
        state.datesLoading = true;
        _renderBody();
        try {
            const ep = state.viewMode === 'sqqq' ? '/api/visualize-sqqq' : '/api/visualize-buy';
            const url = `${ep}?symbol=${encodeURIComponent(state.symbol)}&dates_only=1&_ts=${Date.now()}`;
            const fetchOpts = { cache: 'no-store' };
            if (ctrl) fetchOpts.signal = ctrl.signal;
            const resp = await fetch(url, fetchOpts);
            const data = await resp.json();
            if (reqSeq !== state.datesReqSeq || !state.isOpen) return;
            if (!resp.ok || !data || data.status !== 'ok') {
                throw new Error((data && data.message) || `HTTP ${resp.status}`);
            }
            state.todayDate = data.today_date || _localTodayIso();
            state.defaultDate = data.default_date || state.todayDate;
            state.availableDates = Array.isArray(data.available_dates) ? data.available_dates : [];
            if (!state.selectedDate) {
                state.selectedDate = state.defaultDate;
            }
            if (data.nasdaq_market && !state.payload) {
                state.payload = { nasdaq_market: data.nasdaq_market, buy_config: data.buy_config, available_symbols: data.available_symbols };
            }
        } catch (err) {
            if (err && err.name === 'AbortError') return;
            if (reqSeq !== state.datesReqSeq) return;
            state.error = String(err && err.message ? err.message : err);
        } finally {
            if (reqSeq === state.datesReqSeq) {
                state.datesAbortCtrl = null;
                state.datesLoading = false;
                _syncHeaderChrome();
                if (state.stage === 'date_prompt') {
                    _renderBody();
                }
            }
        }
    }

    async function _fetchVisualizeBuy(showLoader = false) {
        if (!state.isOpen || !state.symbol || state.stage !== 'view') return;
        if (state.viewAbortCtrl) {
            try { state.viewAbortCtrl.abort(); } catch (_) {}
            state.viewAbortCtrl = null;
        }
        const ctrl = typeof AbortController !== 'undefined' ? new AbortController() : null;
        state.viewAbortCtrl = ctrl;
        const reqSeq = ++state.viewReqSeq;
        const reqSym = state.symbol;
        const reqDate = state.selectedDate || '';
        const reqCad = state.cadence;
        const reqMode = state.viewMode;
        state.viewInFlight = true;
        if (showLoader && (!state.payload || !Array.isArray(state.payload.history))) {
            state.loading = true;
            _renderBody();
        }
        try {
            const limit = Math.max(390, state.windowBars || 60);
            const isToday = !reqDate || !state.todayDate || reqDate === state.todayDate;
            const dateQ = reqDate ? `&date=${encodeURIComponent(reqDate)}` : '';
            const ep = reqMode === 'sqqq' ? '/api/visualize-sqqq' : '/api/visualize-buy';
            const url = `${ep}?symbol=${encodeURIComponent(reqSym)}&limit=${limit}&include_live_ticks=${(isToday && reqCad === '5s') ? '1' : '0'}${dateQ}&_ts=${Date.now()}`;
            const fetchOpts = { cache: 'no-store' };
            if (ctrl) fetchOpts.signal = ctrl.signal;
            const resp = await fetch(url, fetchOpts);
            const data = await resp.json();
            if (reqSeq !== state.viewReqSeq || !state.isOpen || state.stage !== 'view') return;
            if (!resp.ok || !data || data.status !== 'ok') {
                throw new Error((data && data.message) || `HTTP ${resp.status}`);
            }
            state.payload = data;
            state.todayDate = data.today_date || state.todayDate || _localTodayIso();
            state.selectedDate = data.selected_date || state.selectedDate || state.todayDate;
            if (Array.isArray(data.available_dates)) state.availableDates = data.available_dates;
            _storeCachedVizPayload(reqSym, state.selectedDate || reqDate, reqCad, data);
            state.error = null;
        } catch (err) {
            if (err && err.name === 'AbortError') return;
            if (reqSeq !== state.viewReqSeq) return;
            state.error = String(err && err.message ? err.message : err);
        } finally {
            if (reqSeq === state.viewReqSeq) {
                state.viewAbortCtrl = null;
                state.viewInFlight = false;
                state.loading = false;
                _syncHeaderChrome();
                _renderBody();
            }
        }
    }

    function _stopTimers() {
        if (state.pollTimer) { clearInterval(state.pollTimer); state.pollTimer = null; }
        if (state.tickTimer) { clearInterval(state.tickTimer); state.tickTimer = null; }
    }

    function _startTimers() {
        _stopTimers();
        const isToday = state.stage === 'view' && (!state.selectedDate || !state.todayDate || state.selectedDate === state.todayDate);
        if (!isToday) return;
        _updateMinuteCountdown();
        state.tickTimer = setInterval(_updateMinuteCountdown, 1000);
        state.pollTimer = setInterval(() => {
            if (state.isOpen && state.stage === 'view' && !state.viewInFlight && state.hoverBarIdx === null && state.pinnedBarIdx === null) {
                _fetchVisualizeBuy(false);
            }
        }, 5000);
    }

    window.openVisualizeBuyModal = function (symbol) {
        const cleanSym = String(symbol || (typeof selectedSymbol !== 'undefined' ? selectedSymbol : '') || '').trim().toUpperCase();
        const modal = _ensureModalDom();
        if (state.datesAbortCtrl) { try { state.datesAbortCtrl.abort(); } catch (_) {} state.datesAbortCtrl = null; }
        if (state.viewAbortCtrl) { try { state.viewAbortCtrl.abort(); } catch (_) {} state.viewAbortCtrl = null; }
        state.viewInFlight = false;
        state.viewMode = (typeof _isSqqqBuyerSymbol === 'function' && _isSqqqBuyerSymbol(cleanSym)) ? 'sqqq' : 'buy';
        state.symbol = cleanSym;
        state.stage = 'date_prompt';
        state.selectedDate = '';
        state.todayDate = _localTodayIso();
        state.defaultDate = state.todayDate;
        state.availableDates = [];
        state.hoverBarIdx = null;
        state.pinnedBarIdx = null;
        state.error = null;
        state.payload = null;
        state.isOpen = true;
        if (typeof window !== 'undefined' && (window._trackerUpdateCadence === '5s' || window._trackerUpdateCadence === '1m')) {
            state.cadence = window._trackerUpdateCadence;
        }
        _stopTimers();
        modal.classList.remove('hidden');
        _syncHeaderChrome();
        _fetchAvailableDates();
    };

    window.openVisualizeSqqqModal = function (optsOrSym) {
        const dc = (typeof window !== 'undefined' && window.__DASHBOARD_CONFIG__) ? window.__DASHBOARD_CONFIG__ : {};
        const defaultSqqqSym = String(dc.sqqqBuyerPurchaseSymbol || 'SQQQ').trim().toUpperCase() || 'SQQQ';
        let reqSym = defaultSqqqSym;
        let reqDate = '';
        if (typeof optsOrSym === 'string' && optsOrSym.trim()) {
            reqSym = optsOrSym.trim().toUpperCase();
        } else if (optsOrSym && typeof optsOrSym === 'object') {
            if (optsOrSym.symbol && String(optsOrSym.symbol).trim()) {
                reqSym = String(optsOrSym.symbol).trim().toUpperCase();
            }
            if (optsOrSym.date && String(optsOrSym.date).trim()) {
                reqDate = String(optsOrSym.date).trim().slice(0, 10);
            }
        }
        const modal = _ensureModalDom();
        if (state.datesAbortCtrl) { try { state.datesAbortCtrl.abort(); } catch (_) {} state.datesAbortCtrl = null; }
        if (state.viewAbortCtrl) { try { state.viewAbortCtrl.abort(); } catch (_) {} state.viewAbortCtrl = null; }
        state.viewInFlight = false;
        state.viewMode = 'sqqq';
        state.symbol = reqSym;
        state.stage = 'view';
        state.todayDate = _localTodayIso();
        state.defaultDate = state.todayDate;
        state.selectedDate = reqDate || state.todayDate;
        state.availableDates = [];
        state.hoverBarIdx = null;
        state.pinnedBarIdx = null;
        state.error = null;
        if (typeof window !== 'undefined' && (window._trackerUpdateCadence === '5s' || window._trackerUpdateCadence === '1m')) {
            state.cadence = window._trackerUpdateCadence;
        }
        const cached = _getCachedVizPayload(reqSym, state.selectedDate, state.cadence);
        state.payload = cached || null;
        state.isOpen = true;
        modal.classList.remove('hidden');
        _syncHeaderChrome();
        if (cached) _renderBody();
        _startTimers();
        _fetchVisualizeBuy(!cached);
    };

    window.closeVisualizeBuyModal = function () {
        const modal = document.getElementById('visualizeBuyModal');
        if (modal) modal.classList.add('hidden');
        state.isOpen = false;
        state.viewInFlight = false;
        if (state.datesAbortCtrl) { try { state.datesAbortCtrl.abort(); } catch (_) {} state.datesAbortCtrl = null; }
        if (state.viewAbortCtrl) { try { state.viewAbortCtrl.abort(); } catch (_) {} state.viewAbortCtrl = null; }
        _stopTimers();
    };
    window.closeVisualizeSqqqModal = window.closeVisualizeBuyModal;

    window._vizBuyOpenDatePrompt = function () {
        if (state.viewAbortCtrl) { try { state.viewAbortCtrl.abort(); } catch (_) {} state.viewAbortCtrl = null; }
        state.viewInFlight = false;
        state.stage = 'date_prompt';
        state.hoverBarIdx = null;
        state.pinnedBarIdx = null;
        _stopTimers();
        _syncHeaderChrome();
        _fetchAvailableDates();
    };

    window._vizBuyConfirmDate = function (dateStr) {
        const cleanDate = String(dateStr || '').trim().slice(0, 10) || state.todayDate || _localTodayIso();
        state.selectedDate = cleanDate;
        state.stage = 'view';
        state.hoverBarIdx = null;
        state.pinnedBarIdx = null;
        const cached = _getCachedVizPayload(state.symbol, cleanDate, state.cadence);
        state.payload = cached || null;
        state.error = null;
        _syncHeaderChrome();
        if (cached) _renderBody();
        _startTimers();
        _fetchVisualizeBuy(!cached);
    };

    window._vizBuyConfirmDateFromInput = function () {
        const inp = document.getElementById('vizBuyPromptDateInput');
        const val = inp ? inp.value : '';
        window._vizBuyConfirmDate(val || state.defaultDate || state.todayDate || _localTodayIso());
    };

    window._vizBuySelectSymbol = function (sym) {
        const s = String(sym || '').trim().toUpperCase();
        if (!s || s === state.symbol) return;
        state.symbol = s;
        state.viewMode = (typeof _isSqqqBuyerSymbol === 'function' && _isSqqqBuyerSymbol(s)) ? 'sqqq' : 'buy';
        state.hoverBarIdx = null;
        state.pinnedBarIdx = null;
        state.error = null;
        if (state.stage === 'date_prompt') {
            state.payload = null;
            _syncHeaderChrome();
            _fetchAvailableDates();
        } else {
            const cached = _getCachedVizPayload(s, state.selectedDate || state.todayDate, state.cadence);
            state.payload = cached || null;
            _syncHeaderChrome();
            if (cached) _renderBody();
            _fetchVisualizeBuy(!cached);
        }
    };

    window._vizBuySetCadence = function (cad) {
        const nextCad = cad === '5s' ? '5s' : '1m';
        if (nextCad === state.cadence) return;
        state.cadence = nextCad;
        state.error = null;
        const cached = _getCachedVizPayload(state.symbol, state.selectedDate || state.todayDate, nextCad);
        if (cached) {
            state.payload = cached;
            _syncHeaderChrome();
            _renderBody();
        } else {
            _syncHeaderChrome();
        }
        _fetchVisualizeBuy(false);
    };

    window._vizBuySetWindow = function (barsCount) {
        state.windowBars = Number(barsCount) || 60;
        state.hoverBarIdx = null;
        state.pinnedBarIdx = null;
        _renderBody();
    };

    window._vizBuySetFilter = function (filterName) {
        state.tableFilter = filterName || 'all';
        _renderBody();
    };

    window._vizBuyRefresh = function (force) {
        _fetchVisualizeBuy(Boolean(force && !state.payload));
    };

    window._vizBuyOpenLogs = function () {
        if (typeof openOptionLogsPanel === 'function') {
            const isSqqq = (state.viewMode === 'sqqq') || Boolean(state.payload && state.payload.buy_config && state.payload.buy_config.is_sqqq_buyer);
            if (isSqqq) {
                openOptionLogsPanel(state.symbol || '', { streamFilter: 'SQQQ', resetFilters: true });
            } else {
                openOptionLogsPanel(state.symbol || '');
            }
        }
    };

    window._vizBuyOpenBuyNow = function () {
        if (!state.symbol || typeof openBuyNowConfirmModal !== 'function') return;
        const p = state.payload || {};
        const bars = Array.isArray(p.history) ? p.history : [];
        const lastBar = bars.length ? bars[bars.length - 1] : null;
        const fallback = {
            symbol: state.symbol,
            close: (p.summary && p.summary.close != null) ? p.summary.close : (lastBar ? lastBar.close : null),
            trading_action: (p.summary && p.summary.trading_action) || (lastBar ? lastBar.trading_action : null),
            forecast_direction: (p.summary && p.summary.forecast_direction) || (lastBar ? lastBar.forecast_direction : null),
        };
        openBuyNowConfirmModal(state.symbol, fallback);
    };

    window._vizBuyDismissBuyNowBanner = function () {
        state.buyNowBanner = null;
        const el = document.getElementById('vizBuyBuyNowBanner');
        if (el) {
            el.innerHTML = '';
            el.dataset.lastHtml = '';
        }
    };

    window._vizBuyNotifyBuyNowResult = function (isDryRun, message) {
        if (!state.isOpen) return;
        state.buyNowBanner = {
            isDryRun: Boolean(isDryRun),
            message: String(message || 'Buy Now order submitted.'),
            ts: Date.now(),
        };
        if (state.stage === 'view') {
            _setHtmlIfChanged(document.getElementById('vizBuyBuyNowBanner'), _renderBuyNowBannerHtml());
            _fetchVisualizeBuy(false);
        }
    };

    window._vizBuyPinBar = function (idx) {
        const nextPin = (idx === null || idx === undefined) ? null : Number(idx);
        state.pinnedBarIdx = nextPin;
        state.hoverBarIdx = null;
        _renderBody();
        if (typeof requestAnimationFrame === 'function') {
            requestAnimationFrame(() => _fitThreeRowTableHeight(nextPin, { scrollToRow: true, smooth: true }));
        } else {
            _fitThreeRowTableHeight(nextPin, { scrollToRow: true, smooth: true });
        }
    };

    window._vizBuyHoverFromRow = function (idx) {
        if (state.pinnedBarIdx !== null) return;
        if (state.hoverBarIdx === idx) return;
        state.hoverBarIdx = idx;
        _syncDynamicInspectSlices();
    };

    window._vizBuyHighlightGate = function (gateId) {
        state.highlightGate = gateId || null;
        _applyGateHighlightOnChart();
    };

    window._vizBuyOnSvgMove = function (ev) {
        if (state.pinnedBarIdx !== null) return;
        const svg = document.getElementById('vizBuyChartSvg');
        if (!svg || !state.chartCols.length) return;
        const rect = svg.getBoundingClientRect();
        if (!rect || rect.width <= 0) return;
        const svgX = ((ev.clientX - rect.left) / rect.width) * (state.chartSvgW || 840);
        let best = state.chartCols[0];
        let bestDist = Infinity;
        for (let i = 0; i < state.chartCols.length; i++) {
            const d = Math.abs(state.chartCols[i].x - svgX);
            if (d < bestDist) { bestDist = d; best = state.chartCols[i]; }
        }
        if (best && state.hoverBarIdx !== best.globalIdx) {
            state.hoverBarIdx = best.globalIdx;
            _syncDynamicInspectSlices();
        }
    };

    window._vizBuyOnSvgLeave = function () {
        if (state.pinnedBarIdx !== null) return;
        if (state.hoverBarIdx !== null) {
            state.hoverBarIdx = null;
            _syncDynamicInspectSlices();
        }
    };

    window._vizBuyOnSvgClick = function (ev) {
        const svg = document.getElementById('vizBuyChartSvg');
        if (!svg || !state.chartCols.length) return;
        const rect = svg.getBoundingClientRect();
        if (!rect || rect.width <= 0) return;
        const svgX = ((ev.clientX - rect.left) / rect.width) * (state.chartSvgW || 840);
        let best = state.chartCols[0];
        let bestDist = Infinity;
        for (let i = 0; i < state.chartCols.length; i++) {
            const d = Math.abs(state.chartCols[i].x - svgX);
            if (d < bestDist) { bestDist = d; best = state.chartCols[i]; }
        }
        if (best) {
            const nextPin = (state.pinnedBarIdx === best.globalIdx) ? null : best.globalIdx;
            state.pinnedBarIdx = nextPin;
            state.hoverBarIdx = null;
            if (nextPin !== null && best.bar) {
                const st = best.bar.overall_status;
                const hiddenByFilter = (
                    (state.tableFilter === 'close_or_pass' && st !== 'CLOSE' && st !== 'QUALIFIED')
                    || (state.tableFilter === 'logged' && !best.bar.logged_decision)
                );
                if (hiddenByFilter) {
                    state.tableFilter = 'all';
                }
            }
            _renderBody();
            if (typeof requestAnimationFrame === 'function') {
                requestAnimationFrame(() => _fitThreeRowTableHeight(nextPin, { scrollToRow: true, smooth: true }));
            } else {
                _fitThreeRowTableHeight(nextPin, { scrollToRow: true, smooth: true });
            }
        }
    };
})();
