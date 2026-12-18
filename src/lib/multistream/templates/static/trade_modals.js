// JBOA-RSI Operational Dashboard — Option Contract Drill-Down, Decision Audit & Trade Logs Modals
// Loaded 3rd after charts.js.

// =========================================================================================
// OPTION BUYER / SELLER CONTRACT DRILL-DOWN & MINUTE-BY-MINUTE P/L CHART
// =========================================================================================
let optionDrilldownMode = 'buyer'; // 'buyer' | 'seller'
let optionDrilldownScope = 'all'; // 'all' | 'sqqq'
let selectedBuyerContract = null;
let selectedSellerTradeId = null;
let latestOptionHistory = null;
let latestOptionSellerStatus = null;
let latestOptionLogs = null;

function _getSqqqPurchaseSymbol() {
    const cfgSym = (typeof window !== 'undefined' && window.__DASHBOARD_CONFIG__ && window.__DASHBOARD_CONFIG__.sqqqBuyerPurchaseSymbol)
        ? String(window.__DASHBOARD_CONFIG__.sqqqBuyerPurchaseSymbol).trim().toUpperCase()
        : '';
    if (cfgSym) return cfgSym;
    if (typeof SQQQ_BUYER_PURCHASE_SYMBOL !== 'undefined' && SQQQ_BUYER_PURCHASE_SYMBOL) {
        return String(SQQQ_BUYER_PURCHASE_SYMBOL).trim().toUpperCase() || 'SQQQ';
    }
    return 'SQQQ';
}

function _isSqqqContract(item) {
    if (!item || typeof item !== 'object') return false;
    const sqqqSym = _getSqqqPurchaseSymbol();
    const und = String(item.underlying || '').trim().toUpperCase();
    if (und) return und === sqqqSym;
    const con = String(item.contract || '').trim().toUpperCase();
    return con === sqqqSym || con.startsWith(sqqqSym);
}

function _getFilteredDrilldownLists(data) {
    const rawOpen = (data && Array.isArray(data.open_contracts)) ? data.open_contracts : [];
    const rawClosed = (data && Array.isArray(data.closed_contracts)) ? data.closed_contracts : [];
    if (optionDrilldownScope === 'sqqq') {
        return {
            openList: rawOpen.filter(_isSqqqContract),
            closedList: rawClosed.filter(_isSqqqContract),
            isSqqqScope: true,
        };
    }
    return { openList: rawOpen, closedList: rawClosed, isSqqqScope: false };
}

function _normalizeDynMode(mode) {
    const m = String(mode || 'off').trim().toLowerCase();
    if (m === 'view_and_act') return 'view_and_act';
    if (m === 'view_only') return 'view_only';
    return 'off';
}

function _fmtDynamicModeBadge(mode) {
    const m = _normalizeDynMode(mode);
    const staticCfgCls = 'bg-slate-900/90 text-slate-300 border-dashed border-slate-500/75';
    if (m === 'view_and_act') {
        return {
            label: 'VIEW & ACT',
            cls: staticCfgCls,
            desc: 'Startup config: Live dynamic overrides active on Trailing Stop, Breakeven, and Soft Stop-Loss',
        };
    }
    if (m === 'view_only') {
        return {
            label: 'VIEW-ONLY (SHADOW)',
            shortLabel: 'VIEW-ONLY',
            cls: staticCfgCls,
            desc: 'Startup config: Shadow telemetry only — live sell execution uses static parms.ini rules',
        };
    }
    return {
        label: 'OFF',
        shortLabel: 'OFF',
        cls: staticCfgCls,
        desc: 'Startup config: Disabled — set [option_seller] dynamic_rules_mode = view_only or view_and_act',
    };
}

function _fmtDynamicStatusBadge(status, mode) {
    const st = String(status || 'UNARMED').toUpperCase();
    const isShadow = _normalizeDynMode(mode) !== 'view_and_act';
    if (st === 'TRIGGERED') {
        return { label: 'TRIGGERED', cls: 'bg-emerald-500/15 text-emerald-300 border-emerald-500/40', dotCls: 'bg-emerald-400' };
    }
    if (st === 'WOULD_EXIT') {
        return { label: isShadow ? 'WOULD EXIT [SHADOW]' : 'WOULD EXIT', cls: 'bg-amber-500/15 text-amber-300 border-amber-500/40', dotCls: 'bg-amber-400' };
    }
    if (st === 'RATCHET_ARMED') {
        return { label: 'RATCHET ARMED', cls: 'bg-blue-500/15 text-blue-300 border-blue-500/40', dotCls: 'bg-blue-400' };
    }
    if (st === 'RATCHET_HOLD_VEL') {
        return { label: 'RATCHET · WAIT v<0', cls: 'bg-indigo-500/15 text-indigo-300 border-indigo-500/40', dotCls: 'bg-indigo-400' };
    }
    if (st === 'BE_ARMED') {
        return { label: 'BE FLOOR ARMED', cls: 'bg-emerald-500/15 text-emerald-300 border-emerald-500/40', dotCls: 'bg-emerald-400' };
    }
    if (st === 'BE_HOLD_VEL') {
        return { label: 'BE · WAIT v<0', cls: 'bg-indigo-500/15 text-indigo-300 border-indigo-500/40', dotCls: 'bg-indigo-400' };
    }
    if (st === 'SL_READY') {
        return { label: 'Dynamic SL READY', cls: 'bg-rose-500/15 text-rose-300 border-rose-500/45', dotCls: 'bg-rose-400' };
    }
    if (st === 'SL_WATCH') {
        return { label: 'Dynamic SL WATCH', cls: 'bg-rose-500/15 text-rose-300 border-rose-500/45', dotCls: 'bg-rose-400' };
    }
    if (st === 'SL_GRACE') {
        return { label: 'Dynamic SL GRACE', cls: 'bg-amber-500/15 text-amber-300 border-amber-500/40', dotCls: 'bg-amber-400' };
    }
    return { label: 'UNARMED', cls: 'bg-slate-800/85 text-slate-300 border-slate-600/75', dotCls: 'bg-slate-400' };
}

function renderOptionSellerDynamicRulesCard(os, pmOverride) {
    const mode = _normalizeDynMode(os && os.dynamic_rules_mode);
    const mb = _fmtDynamicModeBadge(mode);
    const pm = pmOverride || ((typeof latestData === 'object' && latestData && latestData.telemetry && latestData.telemetry.position_monitor) ? latestData.telemetry.position_monitor : null);
    const brokerZeroPositions = Boolean(pm && Number(pm.poll_count || 0) > 0 && Number(pm.active_total_positions ?? 0) === 0);
    const dynMap = brokerZeroPositions ? {} : ((os && os.dynamic_rules_by_symbol) || {});
    const entries = Object.entries(dynMap);
    const shadowAlerts = Number((os && os.dynamic_shadow_alerts) || 0);
    const actionOrders = Number((os && os.dynamic_action_orders) || 0);

    let bodyHtml = '';
    if (mode !== 'off') {
        if (entries.length === 0) {
            const tiersStr = (os && os.dynamic_ratchet_tiers) ? String(os.dynamic_ratchet_tiers) : '--';
            bodyHtml = `<div class="text-[9.5px] text-slate-500 truncate" title="Tiers: ${escSvg(tiersStr)}">No open contracts · tiers ${escSvg(tiersStr)}</div>`;
        } else {
            bodyHtml = entries.map(([sym, st]) => {
                const sb = _fmtDynamicStatusBadge(st.status, mode);
                const effDd = safeNum(st.eff_ts_drawdown_pct);
                const effSl = safeNum(st.eff_sl_pct);
                const mult = safeNum(st.adapt_mult);
                const pk = safeNum(st.peak_pnl_pct);
                const dd = safeNum(st.drawdown_pct);
                const pnl = safeNum(st.pnl_pct);
                const tierTxt = st.active_ratchet_tier ? `T≥${Number(st.active_ratchet_tier.peak_pct).toFixed(0)}%` : 'Base';
                const tooltip = `${sym} | ${sb.label} | P/L ${pnl !== null ? (pnl >= 0 ? '+' : '') + pnl.toFixed(2) + '%' : '--'} | Peak ${pk !== null ? (pk >= 0 ? '+' : '') + pk.toFixed(2) + '%' : '--'} (dd ${dd !== null ? dd.toFixed(2) : '0.00'}%) | Dynamic Trailing Stop DD -${effDd !== null ? effDd.toFixed(2) : '--'}% (static -${safeNum(st.static_ts_drawdown_pct) !== null ? safeNum(st.static_ts_drawdown_pct).toFixed(1) : '--'}%) | Dynamic SL -${effSl !== null ? effSl.toFixed(2) : '--'}% | Adapt x${mult !== null ? mult.toFixed(2) : '1.00'}${st.trigger_reason ? ' | ' + st.trigger_reason : ''}`;
                return `
                    <div role="button" tabindex="0" onclick="openOptionDrilldown('buyer','${escSvg(sym)}')" onkeydown="if(event.key==='Enter'||event.key===' '){event.preventDefault();openOptionDrilldown('buyer','${escSvg(sym)}');}" title="${escSvg(tooltip)}" class="cursor-pointer px-2 py-1 rounded-lg bg-slate-950/75 hover:bg-slate-900 border border-slate-800/80 hover:border-cyan-500/40 transition space-y-0.5">
                        <div class="flex items-center justify-between gap-1.5">
                            <span class="text-slate-200 font-semibold truncate">${escSvg(sym)}</span>
                            <span class="inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full text-[10px] mono font-semibold border whitespace-nowrap shrink-0 ${sb.cls}"><span class="w-1.5 h-1.5 rounded-full shrink-0 ${sb.dotCls}"></span><span>${escSvg(sb.label)}</span></span>
                        </div>
                        <div class="flex items-center justify-between gap-1 text-[9.5px] text-slate-400">
                            <span>${escSvg(tierTxt)} · Trailing Stop -${effDd !== null ? effDd.toFixed(1) : '--'}% · SL -${effSl !== null ? effSl.toFixed(1) : '--'}%</span>
                            <span class="text-slate-200 shrink-0">x${mult !== null ? mult.toFixed(2) : '1.00'}</span>
                        </div>
                    </div>
                `;
            }).join('');
        }
    }

    ['optionSellerDynamicRules', 'hubOptionSellerDynamicRules'].forEach(prefix => {
        const rowEl = document.getElementById(`${prefix}Row`);
        const badgeEl = document.getElementById(`${prefix}Badge`);
        const metaEl = document.getElementById(`${prefix}Meta`);
        const bodyEl = document.getElementById(`${prefix}Body`);
        if (!rowEl || !badgeEl || !metaEl || !bodyEl) return;

        badgeEl.textContent = mb.shortLabel || mb.label;
        const hubDisplayCls = prefix === 'hubOptionSellerDynamicRules' ? ' cursor-default select-none' : '';
        badgeEl.className = `inline-flex items-center px-2 py-0.5 rounded border text-[10px] mono font-semibold uppercase tracking-wide shrink-0${hubDisplayCls} ${mb.cls}`;
        badgeEl.title = mb.desc;

        if (mode === 'off') {
            rowEl.className = prefix === 'hubOptionSellerDynamicRules'
                ? 'p-2.5 rounded-xl bg-slate-950/60 border border-slate-800/80 space-y-1.5'
                : 'p-2 rounded-xl bg-slate-950/50 border border-slate-800/80 space-y-1';
            metaEl.textContent = 'static rules';
            metaEl.className = 'mono text-[10px] text-slate-500 truncate text-right';
            bodyEl.innerHTML = '';
            bodyEl.classList.add('hidden');
            return;
        }

        rowEl.className = prefix === 'hubOptionSellerDynamicRules'
            ? 'p-2.5 rounded-xl bg-slate-950/60 border border-slate-800/80 space-y-1.5'
            : 'p-2 rounded-xl bg-slate-950/50 border border-slate-800/80 space-y-1.5';
        bodyEl.classList.remove('hidden');

        if (mode === 'view_and_act') {
            metaEl.textContent = `${entries.length} live · ${actionOrders} act`;
            metaEl.className = 'mono text-[10px] text-emerald-300 truncate text-right';
        } else {
            metaEl.textContent = `${entries.length} live · ${shadowAlerts} shadow`;
            metaEl.className = 'mono text-[10px] text-amber-300 truncate text-right';
        }

        if (bodyEl.innerHTML !== bodyHtml) {
            bodyEl.innerHTML = bodyHtml;
        }
    });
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

function fmtShortLocalTsWithSec(iso) {
    if (!iso) return '--';
    const d = new Date(iso);
    if (Number.isNaN(d.getTime())) return String(iso);
    const opts = { month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false };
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

function _applyOptionDrilldownHeaderShell(isBuyer) {
    const tabBuyer = document.getElementById('tabOptBuyer');
    const tabSeller = document.getElementById('tabOptSeller');
    const modalDot = document.getElementById('optModalDot');
    const modalTitle = document.getElementById('optModalTitle');
    const modalSub = document.getElementById('optModalSubtitle');
    const listHeaderLabel = document.getElementById('optListHeaderLabel');
    const scopeToggleBtn = document.getElementById('btnOptSqqqScopeToggle');
    const headerVizSqqqBtn = document.getElementById('btnOptHeaderVisualizeSqqq');
    const sqqqMenuBtn = document.getElementById('btnOptDrilldownVisualizeSqqq');
    const exitMapMenuBtn = document.getElementById('btnOptDrilldownExitMap');
    const menuEl = document.getElementById('optHeaderActionsMenu');
    const isSqqqScope = optionDrilldownScope === 'sqqq';
    const sqqqSym = _getSqqqPurchaseSymbol();
    const sqqqTrackSym = (typeof window !== 'undefined' && window.__DASHBOARD_CONFIG__ && window.__DASHBOARD_CONFIG__.sqqqBuyerTrackingSymbol)
        ? String(window.__DASHBOARD_CONFIG__.sqqqBuyerTrackingSymbol).trim().toUpperCase()
        : (typeof SQQQ_BUYER_TRACKING_SYMBOL !== 'undefined' ? String(SQQQ_BUYER_TRACKING_SYMBOL || 'QQQ').trim().toUpperCase() : 'QQQ');

    if (scopeToggleBtn) {
        if (isSqqqScope) {
            scopeToggleBtn.classList.remove('hidden');
            scopeToggleBtn.textContent = `${sqqqSym} Only · Show All`;
            scopeToggleBtn.title = `Currently showing ${sqqqSym} Buyer contracts only. Click to show all symbols.`;
        } else {
            scopeToggleBtn.classList.add('hidden');
        }
    }
    if (headerVizSqqqBtn) {
        if (isSqqqScope) {
            headerVizSqqqBtn.classList.remove('hidden');
            headerVizSqqqBtn.classList.add('inline-flex');
        } else {
            headerVizSqqqBtn.classList.add('hidden');
            headerVizSqqqBtn.classList.remove('inline-flex');
        }
    }
    if (exitMapMenuBtn) {
        if (isSqqqScope) {
            exitMapMenuBtn.classList.add('hidden');
        } else {
            exitMapMenuBtn.classList.remove('hidden');
        }
    }
    if (sqqqMenuBtn) {
        if (isSqqqScope) {
            sqqqMenuBtn.classList.remove('hidden');
            if (menuEl && menuEl.firstElementChild !== sqqqMenuBtn) {
                menuEl.insertBefore(sqqqMenuBtn, menuEl.firstElementChild);
            }
        } else {
            sqqqMenuBtn.classList.add('hidden');
        }
    }

    if (isSqqqScope) {
        if (isBuyer) {
            if (tabBuyer) tabBuyer.className = 'px-2.5 py-1 rounded-md transition bg-violet-600 text-white';
            if (tabSeller) tabSeller.className = 'px-2.5 py-1 rounded-md transition text-slate-400 hover:text-white';
            if (modalTitle) modalTitle.textContent = `${sqqqSym} Buyer (1m Sync) — Open Contracts`;
            if (listHeaderLabel) listHeaderLabel.textContent = `Select Open ${sqqqSym} Contract`;
        } else {
            if (tabSeller) tabSeller.className = 'px-2.5 py-1 rounded-md transition bg-violet-600 text-white';
            if (tabBuyer) tabBuyer.className = 'px-2.5 py-1 rounded-md transition text-slate-400 hover:text-white';
            if (modalTitle) modalTitle.textContent = `${sqqqSym} Buyer (1m Sync) — Closed Contracts`;
            if (listHeaderLabel) listHeaderLabel.textContent = `Select Closed ${sqqqSym} Contract`;
        }
        if (modalDot) modalDot.className = 'w-2.5 h-2.5 rounded-full bg-violet-400';
        if (modalSub) modalSub.textContent = `${sqqqSym} contract valuation (inverse ${sqqqTrackSym} < 0 · ignores open gate), price history, and P/L ($ & %)`;
        return;
    }

    if (modalSub) modalSub.textContent = 'Minute-by-minute contract valuation, price history, and P/L ($ & %)';
    if (isBuyer) {
        if (tabBuyer) tabBuyer.className = 'px-2.5 py-1 rounded-md transition bg-cyan-600 text-white';
        if (tabSeller) tabSeller.className = 'px-2.5 py-1 rounded-md transition text-slate-400 hover:text-white';
        if (modalDot) modalDot.className = 'w-2.5 h-2.5 rounded-full bg-indigo-400';
        if (modalTitle) modalTitle.textContent = 'Option Buyer (1m Sync) — Open Contracts';
        if (listHeaderLabel) listHeaderLabel.textContent = 'Select Open Contract';
    } else {
        if (tabSeller) tabSeller.className = 'px-2.5 py-1 rounded-md transition bg-amber-600 text-white';
        if (tabBuyer) tabBuyer.className = 'px-2.5 py-1 rounded-md transition text-slate-400 hover:text-white';
        if (modalDot) modalDot.className = 'w-2.5 h-2.5 rounded-full bg-amber-400';
        if (modalTitle) modalTitle.textContent = 'Option Seller (1m Sync) — Closed Contracts';
        if (listHeaderLabel) listHeaderLabel.textContent = 'Select Closed Contract';
    }
}

function toggleOptionDrilldownScope(nextScope = null) {
    const resolved = nextScope === 'sqqq' || nextScope === 'all'
        ? nextScope
        : (optionDrilldownScope === 'sqqq' ? 'all' : 'sqqq');
    if (resolved !== optionDrilldownScope) {
        optionDrilldownScope = resolved;
        resetOptPanView();
        if (latestOptionHistory) {
            renderOptionDrilldown();
        } else {
            _applyOptionDrilldownHeaderShell(optionDrilldownMode === 'buyer');
        }
    }
}

async function openOptionDrilldown(mode = 'buyer', focusContract = null, opts = null) {
    const modeStr = String(mode || 'buyer').trim().toLowerCase();
    const isSqqqMode = modeStr === 'sqqq_buyer' || modeStr === 'sqqq'
        || Boolean(opts && (opts.sqqqOnly || opts.scope === 'sqqq'));
    const nextMode = (modeStr === 'seller' || (opts && opts.subMode === 'seller')) ? 'seller' : 'buyer';
    const nextScope = isSqqqMode ? 'sqqq' : 'all';
    const resolvedFocus = focusContract || (isSqqqMode ? _getSqqqPurchaseSymbol() : null);

    if (window._optPanState) {
        if (window._optPanState.dragState) window._optPanState.dragState.active = false;
        window._optPanState.rangeDragging = false;
    }
    const modeChanged = optionDrilldownMode !== nextMode || optionDrilldownScope !== nextScope;
    const focusChanged = Boolean(resolvedFocus) && (
        (nextMode === 'buyer' && selectedBuyerContract !== String(resolvedFocus))
        || (nextMode === 'seller' && selectedSellerTradeId !== String(resolvedFocus))
    );
    if (modeChanged || focusChanged) {
        resetOptPanView(resolvedFocus ? `${nextScope}:${nextMode}:${resolvedFocus}` : null);
    }
    optionDrilldownMode = nextMode;
    optionDrilldownScope = nextScope;
    if (resolvedFocus && nextMode === 'buyer') {
        selectedBuyerContract = String(resolvedFocus);
    } else if (resolvedFocus && nextMode === 'seller') {
        selectedSellerTradeId = String(resolvedFocus);
    }
    const modal = document.getElementById('optionDrilldownModal');
    if (modal) modal.classList.remove('hidden');

    if (latestOptionHistory) {
        renderOptionDrilldown();
    } else {
        const isBuyer = nextMode === 'buyer';
        _applyOptionDrilldownHeaderShell(isBuyer);
        const listEl = document.getElementById('optContractList');
        const detailEl = document.getElementById('optContractDetailPane');
        const sqqqLabel = isSqqqMode ? `${_getSqqqPurchaseSymbol()} ` : '';
        if (listEl) {
            listEl.innerHTML = `<div class="text-xs text-center py-8 temp-info-blink">Loading ${isBuyer ? 'open' : 'closed'} ${escSvg(sqqqLabel)}contracts...</div>`;
            delete listEl.dataset.lastHtml;
        }
        if (detailEl) {
            detailEl.innerHTML = `<div class="text-xs text-center py-12 temp-info-blink">Fetching ${isBuyer ? 'open' : 'closed'} ${escSvg(sqqqLabel)}trade history from broker tracker...</div>`;
            delete detailEl.dataset.lastHtml;
        }
    }
    await fetchOptionHistory({ retry: true });
}

let _openActionMenuId = null;
let _actionMenuScrollSuppressUntil = 0;

function suppressActionMenuScrollClose(durationMs = 100) {
    const until = Date.now() + Math.max(0, Number(durationMs) || 0);
    if (until > _actionMenuScrollSuppressUntil) {
        _actionMenuScrollSuppressUntil = until;
    }
}

function _findActionMenuWrapById(menuId) {
    if (!menuId || typeof document === 'undefined' || !document.querySelectorAll) return null;
    const wraps = document.querySelectorAll('[data-action-menu-wrap]');
    for (let i = 0; i < wraps.length; i++) {
        if (wraps[i].getAttribute('data-action-menu-wrap') === menuId) {
            return wraps[i];
        }
    }
    return null;
}

function _findActionMenuById(menuId) {
    if (!menuId || typeof document === 'undefined') return null;
    if (document.querySelectorAll) {
        const menus = document.querySelectorAll('[data-action-menu]');
        for (let i = 0; i < menus.length; i++) {
            const el = menus[i];
            if (el.id === menuId && el.parentElement === document.body) {
                return el;
            }
        }
        const wrap = _findActionMenuWrapById(menuId);
        if (wrap) {
            const wrappedMenu = wrap.querySelector('[data-action-menu]');
            if (wrappedMenu) return wrappedMenu;
        }
        for (let i = 0; i < menus.length; i++) {
            if (menus[i].id === menuId) return menus[i];
        }
    }
    return typeof document.getElementById === 'function' ? document.getElementById(menuId) : null;
}

function _findActionMenuTrigger(menuId, menu) {
    const wrap = _findActionMenuWrapById(menuId)
        || (menu && menu.parentElement && menu.parentElement.hasAttribute && menu.parentElement.hasAttribute('data-action-menu-wrap')
            ? menu.parentElement
            : null);
    return wrap && typeof wrap.querySelector === 'function' ? wrap.querySelector('[aria-haspopup="menu"]') : null;
}

function _portalFloatingActionMenuToBody(menu) {
    if (!menu || menu.getAttribute('data-action-menu-float') !== 'true') return;
    if (typeof document === 'undefined' || !document.body) return;
    if (menu.parentElement !== document.body && typeof document.body.appendChild === 'function') {
        document.body.appendChild(menu);
    }
    menu.setAttribute('data-action-menu-portaled', 'true');
}

function _clearFloatingActionMenuStyles(el) {
    if (!el || !el.style) return;
    el.style.position = '';
    el.style.display = '';
    el.style.zIndex = '';
    el.style.top = '';
    el.style.bottom = '';
    el.style.left = '';
    el.style.right = '';
    el.style.marginTop = '';
    el.style.width = '';
    el.style.minWidth = '';
    el.style.visibility = '';
    el.style.opacity = '';
    el.style.pointerEvents = '';
}

function _restoreFloatingActionMenuFromBody(el) {
    if (!el) return;
    _clearFloatingActionMenuStyles(el);
    const wasPortaled = (typeof document !== 'undefined' && el.parentElement === document.body)
        || el.getAttribute('data-action-menu-portaled') === 'true';
    el.removeAttribute('data-action-menu-portaled');
    if (!wasPortaled || typeof document === 'undefined' || el.parentElement !== document.body) return;
    const wrap = el.id ? _findActionMenuWrapById(el.id) : null;
    if (wrap && typeof wrap.appendChild === 'function') {
        const existing = wrap.querySelector('[data-action-menu]');
        if (!existing) {
            wrap.appendChild(el);
            return;
        }
    }
    if (typeof el.remove === 'function') el.remove();
}

function _positionFloatingActionMenu(menu) {
    if (!menu || menu.classList.contains('hidden')) return;
    if (menu.getAttribute('data-action-menu-float') !== 'true') return;
    const trigger = _findActionMenuTrigger(menu.id, menu);
    if (!trigger || trigger.isConnected === false || typeof trigger.getBoundingClientRect !== 'function') {
        closeAllActionMenus();
        return;
    }
    const rect = trigger.getBoundingClientRect();
    if (typeof trigger.getClientRects === 'function' && trigger.getClientRects().length === 0 && rect.width === 0 && rect.height === 0) {
        closeAllActionMenus();
        return;
    }
    _portalFloatingActionMenuToBody(menu);
    menu.style.position = 'fixed';
    menu.style.display = 'block';
    menu.style.zIndex = '120';
    menu.style.marginTop = '0px';
    menu.style.width = '13rem';
    menu.style.minWidth = '13rem';
    menu.style.visibility = 'visible';
    menu.style.opacity = '1';
    menu.style.pointerEvents = 'auto';
    const vw = window.innerWidth || (document.documentElement && document.documentElement.clientWidth) || 1280;
    const vh = window.innerHeight || (document.documentElement && document.documentElement.clientHeight) || 800;
    const menuH = menu.offsetHeight || 168;
    const menuW = menu.offsetWidth || 208;
    const spaceBelow = vh - rect.bottom;
    const openUp = spaceBelow < (menuH + 12) && rect.top > (menuH + 12);
    const rightPx = Math.max(8, Math.min(vw - menuW - 8, vw - rect.right));
    menu.style.right = rightPx + 'px';
    menu.style.left = 'auto';
    if (openUp) {
        menu.style.top = 'auto';
        menu.style.bottom = Math.max(8, vh - rect.top + 6) + 'px';
    } else {
        menu.style.top = Math.max(8, Math.min(vh - menuH - 8, rect.bottom + 6)) + 'px';
        menu.style.bottom = 'auto';
    }
}

function syncOpenFloatingActionMenuAfterRender(containerEl) {
    if (!_openActionMenuId || typeof document === 'undefined') return;
    const menuId = _openActionMenuId;
    const activeBodyMenu = (document.querySelectorAll && Array.from(document.querySelectorAll('[data-action-menu]')).find(
        (el) => el.id === menuId && el.parentElement === document.body
    )) || null;
    if (containerEl && typeof containerEl.querySelectorAll === 'function') {
        containerEl.querySelectorAll('[data-action-menu]').forEach((inlineEl) => {
            if (inlineEl.id !== menuId) return;
            if (activeBodyMenu && inlineEl !== activeBodyMenu) {
                if (typeof inlineEl.remove === 'function') inlineEl.remove();
            }
        });
    }
    const trigger = _findActionMenuTrigger(menuId, activeBodyMenu);
    if (!trigger || trigger.isConnected === false) {
        closeAllActionMenus();
        return;
    }
    const menu = activeBodyMenu || _findActionMenuById(menuId);
    if (!menu) {
        closeAllActionMenus();
        return;
    }
    menu.classList.remove('hidden');
    trigger.setAttribute('aria-expanded', 'true');
    if (menu.getAttribute('data-action-menu-float') === 'true') {
        _positionFloatingActionMenu(menu);
    }
}

function closeAllActionMenus() {
    _openActionMenuId = null;
    if (typeof document === 'undefined' || !document.querySelectorAll) return;
    document.querySelectorAll('[data-action-menu]').forEach((el) => {
        el.classList.add('hidden');
        if (el.getAttribute('data-action-menu-float') === 'true' || el.getAttribute('data-action-menu-portaled') === 'true') {
            _restoreFloatingActionMenuFromBody(el);
        }
    });
    document.querySelectorAll('[aria-haspopup="menu"]').forEach((btn) => {
        btn.setAttribute('aria-expanded', 'false');
    });
}

function toggleActionMenu(menuId, evt) {
    if (evt && typeof evt.preventDefault === 'function') evt.preventDefault();
    if (evt && typeof evt.stopPropagation === 'function') evt.stopPropagation();
    let menu = null;
    const evtBtn = evt && evt.currentTarget;
    if (evtBtn && typeof evtBtn.closest === 'function') {
        const localWrap = evtBtn.closest('[data-action-menu-wrap]');
        if (localWrap) {
            menu = localWrap.querySelector('[data-action-menu]');
        }
    }
    if (!menu) menu = _findActionMenuById(menuId);
    if (!menu) return;
    const willOpen = (_openActionMenuId !== menuId) || menu.classList.contains('hidden');
    closeAllActionMenus();
    if (willOpen) {
        if (menu.isConnected === false) {
            menu = _findActionMenuById(menuId);
            if (!menu) return;
        }
        menu.classList.remove('hidden');
        _openActionMenuId = menuId;
        const trigger = _findActionMenuTrigger(menuId, menu);
        if (trigger) trigger.setAttribute('aria-expanded', 'true');
        _positionFloatingActionMenu(menu);
    }
}

if (typeof document !== 'undefined' && typeof document.addEventListener === 'function' && !window._jboaActionMenuListenersBound) {
    window._jboaActionMenuListenersBound = true;
    document.addEventListener('click', (evt) => {
        if (!_openActionMenuId) return;
        const target = evt && evt.target;
        if (target && typeof target.closest === 'function' && (target.closest('[data-action-menu-wrap]') || target.closest('[data-action-menu]'))) {
            return;
        }
        closeAllActionMenus();
    });
    document.addEventListener('keydown', (evt) => {
        if (evt && evt.key === 'Escape' && _openActionMenuId) {
            closeAllActionMenus();
        }
    });
    window.addEventListener('resize', () => {
        if (!_openActionMenuId) return;
        const openEl = _findActionMenuById(_openActionMenuId);
        if (openEl && openEl.getAttribute('data-action-menu-float') === 'true') {
            _positionFloatingActionMenu(openEl);
        }
    });
    window.addEventListener('scroll', (evt) => {
        if (!_openActionMenuId) return;
        if (Date.now() < _actionMenuScrollSuppressUntil) return;
        const openEl = _findActionMenuById(_openActionMenuId);
        if (!openEl || openEl.getAttribute('data-action-menu-float') !== 'true') return;
        const scroller = evt && evt.target;
        const anchor = _findActionMenuWrapById(_openActionMenuId) || openEl;
        if (
            scroller === document
            || scroller === window
            || scroller === document.documentElement
            || scroller === document.body
            || (scroller && typeof scroller.contains === 'function' && scroller.contains(anchor))
        ) {
            closeAllActionMenus();
        }
    }, true);
}

function closeOptionDrilldown() {
    closeAllActionMenus();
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
    if (window._optPanState) {
        if (window._optPanState.dragState) window._optPanState.dragState.active = false;
        window._optPanState.rangeDragging = false;
    }
    if (optionDrilldownMode !== nextMode) {
        resetOptPanView();
    }
    optionDrilldownMode = nextMode;
    if (!latestOptionHistory) {
        _applyOptionDrilldownHeaderShell(nextMode === 'buyer');
        fetchOptionHistory({ retry: true });
        return;
    }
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

function _getTodayStartLocalInput() {
    const d0 = new Date();
    d0.setHours(0, 0, 0, 0);
    return _formatEpochMsToLocalDateTimeInput(d0.getTime());
}

function _formatLogReasonInBrowserTz(reasonText, epochMs = null, browserTzAbbr = null) {
    if (typeof _formatReasonInBrowserTz === 'function') {
        return _formatReasonInBrowserTz(reasonText, epochMs, browserTzAbbr || _getBrowserTzInfo().tzAbbr);
    }
    return String(reasonText || '');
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
    const { openList, closedList } = _getFilteredDrilldownLists(data);
    const items = isBuyer ? openList : closedList;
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
    pane.innerHTML = `<div class="text-xs text-center py-12 mono temp-info-blink">Loading triggering BUY &amp; SELL log entries (±3 context rows) for ${escSvg(t.contract || t.symbol)}...</div>`;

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
    const isSqqqBuy = isBuy && String(e.buyer_source || '').toUpperCase() === 'SQQQ_BUYER';
    const isTrigger = !!e.is_trigger;
    const offset = Number(e.offset || 0);
    const streamBadge = (isBuy
        ? `<span class="px-1.5 py-0.5 rounded bg-blue-500/15 text-blue-300 border border-blue-500/30 text-[10px] font-bold">BUY</span>`
        : `<span class="px-1.5 py-0.5 rounded bg-amber-500/15 text-amber-300 border border-amber-500/30 text-[10px] font-bold">SELL</span>`)
        + (isSqqqBuy
            ? `<span class="ml-1 px-1 py-0.5 rounded bg-violet-500/20 text-violet-300 border border-violet-500/40 text-[9px] font-bold" title="Evaluated by SQQQ Buyer">SQQQ</span>`
            : '')
        + (String(e.cadence || '').trim().toLowerCase() === '15s'
            ? `<span class="ml-1 px-1 py-0.5 rounded bg-cyan-500/15 text-cyan-300 border border-cyan-500/35 text-[9px] font-bold" title="Intra-minute 15s evaluation">15s</span>`
            : '');

    const dec = String(e.decision || e.event || 'INFO');
    const decUpper = dec.toUpperCase();
    let decCls = 'bg-slate-800 text-slate-300 border-slate-700';
    if (decUpper.startsWith('PREVIEW_')) {
        decCls = 'bg-cyan-500/15 text-cyan-200 border-cyan-500/40';
    } else if (decUpper.includes('QUALIFIED_SUBMITTED') || decUpper.includes('QUALIFIED_DRY_RUN') || decUpper.includes('SUBMITTED') || decUpper.includes('DRY_RUN')) {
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
    const rawReasonText = e.reason || e.raw_message || e.event || '';
    const reasonText = _formatLogReasonInBrowserTz(rawReasonText, e.timestamp_epoch_ms);
    const reasonTitleAttr = reasonText !== rawReasonText ? ` title="Raw log: ${escSvg(rawReasonText)}"` : '';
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
            <td class="px-2 py-2 w-px max-w-[130px]">
                <span class="inline-block max-w-[122px] whitespace-normal break-words leading-tight px-1.5 py-0.5 rounded border text-[9.5px] font-semibold ${decCls}" title="${escSvg(dec)}">${escSvg(dec).replace(/\(/g, '<wbr>(')}</span>
            </td>
            <td class="px-2.5 py-2 w-full text-slate-300 break-words min-w-[260px]"${reasonTitleAttr}>${escSvg(reasonText)}</td>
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
                ${t.contract ? `<span class="text-slate-200">${escSvg(t.contract)}</span>` : ''}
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
                        <th class="px-2.5 py-2 w-px whitespace-nowrap" title="Timestamps displayed in browser timezone (${escSvg(browserTzName)})">Time (${escSvg(browserTzAbbr)})</th>
                        <th class="px-2 py-2 w-px whitespace-nowrap">Side</th>
                        <th class="px-2.5 py-2 w-px whitespace-nowrap">Symbol / Contract</th>
                        <th class="px-2 py-2 w-px whitespace-nowrap">Provider</th>
                        <th class="px-2 py-2 w-px text-right whitespace-nowrap">RSI</th>
                        <th class="px-2 py-2 w-px text-right whitespace-nowrap">30D RSI</th>
                        <th class="px-2 py-2 w-px text-right whitespace-nowrap">v</th>
                        <th class="px-2 py-2 w-px text-right whitespace-nowrap">a</th>
                        <th class="px-2 py-2 w-px text-right whitespace-nowrap">&Delta;P&#770;</th>
                        <th class="px-2 py-2 w-px text-right whitespace-nowrap">P/L %</th>
                        <th class="px-2 py-2 w-px max-w-[130px] whitespace-nowrap">Decision</th>
                        <th class="px-2.5 py-2 w-full min-w-[260px]">Reason / Details</th>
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
    const isSqqqScope = optionDrilldownScope === 'sqqq';
    const sym = selectedItem
        ? String(selectedItem.underlying || selectedItem.contract || '').trim().toUpperCase()
        : (isSqqqScope ? _getSqqqPurchaseSymbol() : '');
    const buyRaw = selectedItem ? (selectedItem.purchased_at_utc || selectedItem.purchased_minute_utc || '') : '';
    const buyMs = buyRaw ? Date.parse(buyRaw) : NaN;
    const streamFilter = isSqqqScope ? 'SQQQ' : 'all';
    if (Number.isFinite(buyMs) && buyMs > 0) {
        const WINDOW_BEFORE_MS = 5 * 60 * 1000;
        const WINDOW_AFTER_MS = 5 * 60 * 1000;
        openOptionLogsPanel(sym, {
            startFilter: _formatEpochMsToLocalDateTimeInput(buyMs - WINDOW_BEFORE_MS),
            stopFilter: _formatEpochMsToLocalDateTimeInput(buyMs + WINDOW_AFTER_MS),
            focusEpochMs: buyMs,
            streamFilter,
            resetFilters: true,
            fromDrilldown: true,
        });
    } else {
        openOptionLogsPanel(sym, {
            startFilter: '',
            stopFilter: '',
            focusEpochMs: null,
            streamFilter,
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
        if (typeof opts.streamFilter === 'string' && opts.streamFilter.trim()) {
            optionLogStreamFilter = opts.streamFilter.trim().toUpperCase();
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
            optionLogStartFilter = _getTodayStartLocalInput();
            optionLogStopFilter = '';
            _optionLogTimeFromDrilldown = false;
        } else if (!optionLogStartFilter && !optionLogStopFilter) {
            optionLogStartFilter = _getTodayStartLocalInput();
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
        logsEl.innerHTML = `<div class="text-xs text-center py-12 mono temp-info-blink">Retrieving buy &amp; sell analysis logs...</div>`;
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

function setOptionLogTodayFilter() {
    optionLogStartFilter = _getTodayStartLocalInput();
    optionLogStopFilter = '';
    optionLogFocusEpochMs = null;
    _optionLogTimeFromDrilldown = false;
    optionLogDisplayLimit = OPTION_LOGS_PAGE_SIZE;
    const startInp = document.getElementById('optLogStartInput');
    const stopInp = document.getElementById('optLogStopInput');
    if (startInp) startInp.value = optionLogStartFilter;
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

    const _matchesOptionLogExactSymbol = (e, targetSym) => {
        const recSym = String((e && e.symbol) || '').trim().toUpperCase();
        const recSymCompact = recSym.replace(/\s+/g, '');
        if (recSym === targetSym || recSymCompact === targetSym) return true;
        const tlen = targetSym.length;
        if (recSymCompact.startsWith(targetSym) && recSymCompact.length > tlen && /^\d$/.test(recSymCompact[tlen])) {
            return true;
        }
        const recCtCompact = String((e && e.contract) || '').trim().toUpperCase().replace(/\s+/g, '');
        if ((!recSym || recSym === 'NONE' || recSym === 'N/A' || recSym === '--') && recCtCompact) {
            if (recCtCompact === targetSym || (recCtCompact.startsWith(targetSym) && recCtCompact.length > tlen && /^\d$/.test(recCtCompact[tlen]))) {
                return true;
            }
        }
        return false;
    };

    const qIsSingleAlphaSym = q.length === 1 && /^[A-Z]$/.test(q);
    const searchMatched = allEntries.filter(e => {
        if (!matchesTimeFilter(e)) return false;
        if (q) {
            if (qIsSingleAlphaSym) {
                if (!_matchesOptionLogExactSymbol(e, q)) return false;
            } else {
                const hay = `${e.symbol || ''} ${e.contract || ''} ${e.provider || ''} ${e.reason || ''} ${e.event || ''}`.toUpperCase();
                if (!hay.includes(q)) return false;
            }
        }
        return true;
    });

    const isSqqqEntry = (e) => e && e.stream === 'BUY' && String(e.buyer_source || '').toUpperCase() === 'SQQQ_BUYER';
    const matchesStreamFilter = (e, filterVal) => {
        if (!filterVal || filterVal === 'all') return true;
        if (filterVal === 'SQQQ') return isSqqqEntry(e);
        return e.stream === filterVal;
    };

    const sidePool = optionLogDecisionFilter === 'all'
        ? searchMatched
        : searchMatched.filter(e => matchesDecisionFilter(e, optionLogDecisionFilter));
    const decPool = optionLogStreamFilter === 'all'
        ? searchMatched
        : searchMatched.filter(e => matchesStreamFilter(e, optionLogStreamFilter));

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
    const countSqqqSide = hasServerCounts ? Number(srvCounts.sqqq || 0) : sidePool.filter(isSqqqEntry).length;
    const countSellSide = hasServerCounts ? Number(srvCounts.sell || 0) : sidePool.filter(e => e.stream === 'SELL').length;
    const countQualified = hasServerCounts ? Number(srvCounts.qualified || 0) : decPool.filter(isEntryQualified).length;
    const countRejected = hasServerCounts ? Number(srvCounts.rejected || 0) : decPool.filter(isEntryRejected).length;

    const filtered = searchMatched.filter(e => {
        if (!matchesStreamFilter(e, optionLogStreamFilter)) return false;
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
        const isSqqqBuy = isSqqqEntry(e);
        const isFocusRow = rowIdx === focusRowIdx;
        const streamBadge = (isBuy
            ? `<span class="px-1.5 py-0.5 rounded bg-blue-500/15 text-blue-300 border border-blue-500/30 text-[10px] font-bold">BUY</span>`
            : `<span class="px-1.5 py-0.5 rounded bg-amber-500/15 text-amber-300 border border-amber-500/30 text-[10px] font-bold">SELL</span>`)
            + (isSqqqBuy
                ? `<span class="ml-1 px-1 py-0.5 rounded bg-violet-500/20 text-violet-300 border border-violet-500/40 text-[9px] font-bold" title="Evaluated by SQQQ Buyer">SQQQ</span>`
                : '')
            + (String(e.cadence || '').trim().toLowerCase() === '15s'
                ? `<span class="ml-1 px-1 py-0.5 rounded bg-cyan-500/15 text-cyan-300 border border-cyan-500/35 text-[9px] font-bold" title="Intra-minute 15s evaluation">15s</span>`
                : '');

        const dec = String(e.decision || e.event || 'INFO');
        const decUpper = dec.toUpperCase();
        let decCls = 'bg-slate-800 text-slate-300 border-slate-700';
        if (decUpper.startsWith('PREVIEW_')) {
            decCls = 'bg-cyan-500/15 text-cyan-200 border-cyan-500/40';
        } else if (decUpper.includes('QUALIFIED_SUBMITTED') || decUpper.includes('QUALIFIED_DRY_RUN') || decUpper.includes('SUBMITTED') || decUpper.includes('DRY_RUN')) {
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
        const rawReasonText = e.reason || e.raw_message || e.event || '';
        const reasonText = _formatLogReasonInBrowserTz(rawReasonText, e.timestamp_epoch_ms, browserTzAbbr);
        const reasonTitleAttr = reasonText !== rawReasonText ? ` title="Raw log: ${escSvg(rawReasonText)}"` : '';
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
                <td class="px-2 py-2 w-px max-w-[130px]">
                    <span class="inline-block max-w-[122px] whitespace-normal break-words leading-tight px-1.5 py-0.5 rounded border text-[9.5px] font-semibold ${decCls}" title="${escSvg(dec)}">${escSvg(dec).replace(/\(/g, '<wbr>(')}</span>
                </td>
                <td class="px-2.5 py-2 w-full text-slate-300 break-words min-w-[260px]"${reasonTitleAttr}>${escSvg(reasonText)}</td>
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
    const sqqqFiles = Array.isArray(payload.sqqq_buyer_log_files)
        ? payload.sqqq_buyer_log_files
        : (payload.sqqq_buyer_log_file ? [payload.sqqq_buyer_log_file] : []);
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
    if (sqqqFiles.length > 1) {
        fileInfoParts.push(`SQQQ: ${sqqqFiles.length} files (latest: ${sqqqFiles[0]})`);
        titleInfoParts.push(`SQQQ Buyer (${sqqqFiles.length}):\n${sqqqFiles.join('\n')}`);
    } else if (sqqqFiles.length === 1) {
        fileInfoParts.push(`SQQQ: ${sqqqFiles[0]}`);
        titleInfoParts.push(`SQQQ Buyer: ${sqqqFiles[0]}`);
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
            sqqq: countSqqqSide,
            sell: countSellSide,
            qualified: countQualified,
            rejected: countRejected,
            has_more: hasMoreRows,
        },
        source_files: {
            buyer_log_files: buyerFiles,
            sqqq_buyer_log_files: sqqqFiles,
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

    const sqqqStreamBtnCls = optionLogStreamFilter === 'SQQQ'
        ? 'px-2.5 py-1 rounded-md bg-violet-600 text-white font-semibold'
        : 'px-2.5 py-1 rounded-md text-slate-400 hover:text-white';
    const filterPillsHtml = `
        <div class="inline-flex rounded-lg bg-slate-950 p-0.5 border border-slate-800">
            <button type="button" onclick="setOptionLogStreamFilter('all')" class="${streamBtnCls('all')}">All (${countAllSide.toLocaleString()})</button>
            <button type="button" onclick="setOptionLogStreamFilter('BUY')" class="${streamBtnCls('BUY')}">Buy (${countBuySide.toLocaleString()})</button>
            ${(typeof SQQQ_BUYER_ENABLED !== 'undefined' && SQQQ_BUYER_ENABLED) || countSqqqSide > 0
                ? `<button type="button" onclick="setOptionLogStreamFilter('SQQQ')" class="${sqqqStreamBtnCls}" title="Filter evaluations logged by SQQQ Buyer">SQQQ Buyer (${countSqqqSide.toLocaleString()})</button>`
                : ''}
            <button type="button" onclick="setOptionLogStreamFilter('SELL')" class="${streamBtnCls('SELL')}">Sell (${countSellSide.toLocaleString()})</button>
        </div>
        <div class="inline-flex rounded-lg bg-slate-950 p-0.5 border border-slate-800">
            <button type="button" onclick="setOptionLogDecisionFilter('all')" class="${decBtnCls('all')}">All Decisions</button>
            <button type="button" onclick="setOptionLogDecisionFilter('QUALIFIED')" class="${decBtnCls('QUALIFIED')}">Qualified / Orders (${countQualified.toLocaleString()})</button>
            <button type="button" onclick="setOptionLogDecisionFilter('REJECTED')" class="${decBtnCls('REJECTED')}">Rejected / Hold (${countRejected.toLocaleString()})</button>
        </div>
    `;
    const clearBtnHtml = optionLogSearchFilter
        ? `<button type="button" onclick="setOptionLogSearchFilter('')" class="px-2 py-0.5 rounded bg-cyan-500/15 hover:bg-cyan-500/30 text-cyan-300 border border-cyan-500/35 text-[10px] font-semibold mono transition whitespace-nowrap cursor-pointer">Show All</button>`
        : '';
    const todayStartVal = _getTodayStartLocalInput();
    const isTodayActive = optionLogStartFilter === todayStartVal && !optionLogStopFilter;
    const isAllActive = !optionLogStartFilter && !optionLogStopFilter;
    const todayBtnCls = isTodayActive
        ? 'px-2 py-0.5 rounded bg-cyan-500/25 text-cyan-200 border border-cyan-400/60 text-[10px] font-semibold mono transition whitespace-nowrap cursor-pointer'
        : 'px-2 py-0.5 rounded bg-slate-900 hover:bg-slate-800 text-slate-300 border border-slate-700/80 text-[10px] font-semibold mono transition whitespace-nowrap cursor-pointer';
    const allBtnCls = isAllActive
        ? 'px-2 py-0.5 rounded bg-indigo-500/25 text-indigo-200 border border-indigo-400/60 text-[10px] font-semibold mono transition whitespace-nowrap cursor-pointer'
        : 'px-2 py-0.5 rounded bg-slate-900 hover:bg-slate-800 text-slate-300 border border-slate-700/80 text-[10px] font-semibold mono transition whitespace-nowrap cursor-pointer';
    const timeClearBtnHtml = `
        <button type="button" onclick="setOptionLogTodayFilter()" class="${todayBtnCls}" title="Filter rows from today 00:00 (${escSvg(browserTzAbbr)}) — skips older log files">Today</button>
        <button type="button" onclick="clearOptionLogTimeFilters()" class="${allBtnCls}" title="Clear Start &amp; Stop filters to scan all log files">All</button>
    `;
    const emptyMsg = (startMs !== null && stopMs !== null && startMs > stopMs)
        ? 'Start date/time is after Stop date/time — adjust the range to view rows.'
        : 'No log entries match the current filter.';
    const loadMoreRowHtml = hasMoreRows
        ? (canLoadMore
            ? `<tr class="bg-slate-950/80 border-t border-slate-800"><td colspan="12" class="px-4 py-3 text-center"><span class="text-slate-400 mr-3">Showing newest ${filtered.length.toLocaleString()} of ${totalMatched.toLocaleString()} matching rows</span><button type="button" onclick="loadMoreOptionLogs()" class="px-2 py-0.5 rounded bg-cyan-500/15 hover:bg-cyan-500/30 text-cyan-300 border border-cyan-500/35 text-[10px] font-semibold mono transition whitespace-nowrap cursor-pointer">Load +${Math.min(OPTION_LOGS_PAGE_SIZE, OPTION_LOGS_MAX_LIMIT - optionLogDisplayLimit)} Older Rows</button></td></tr>`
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
                    <div class="flex items-center gap-1.5 px-2.5 py-1 bg-slate-800/70 border border-slate-700/60 rounded-lg text-xs">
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
                    <span id="optLogsTzBadge" class="px-1.5 py-1 rounded-lg bg-slate-800/80 border border-slate-700/70 text-[10px] mono text-slate-200 whitespace-nowrap" title="Browser local timezone: ${escSvg(browserTzName)}">${escSvg(browserTzAbbr)}</span>
                    <span id="optLogsTimeClearWrap">${timeClearBtnHtml}</span>
                    <input id="optLogSearchInput" type="text" value="${escSvg(optionLogSearchFilter)}" oninput="setOptionLogSearchFilter(this.value)" placeholder="Filter symbol / contract / reason..." class="bg-slate-950 border border-slate-800 rounded-lg px-2.5 py-1 text-[11px] text-white mono w-44 focus:outline-none focus:border-indigo-500">
                    <span id="optLogsClearBtnWrap">${clearBtnHtml}</span>
                </div>
            </div>

            <div id="optLogsScrollContainer" class="flex-1 min-h-0 overflow-auto rounded-xl border border-slate-800/80 bg-slate-950/60">
                <table class="w-full text-left text-[11px] mono border-collapse">
                    <thead class="sticky top-0 z-10 bg-slate-950 text-slate-400 border-b border-slate-800 text-[10px] uppercase">
                        <tr>
                            <th class="px-2.5 py-2 w-px whitespace-nowrap" title="Timestamps displayed in browser timezone (${escSvg(browserTzName)})">Time (${escSvg(browserTzAbbr)})</th>
                            <th class="px-2 py-2 w-px whitespace-nowrap">Side</th>
                            <th class="px-2.5 py-2 w-px whitespace-nowrap">Symbol / Contract</th>
                            <th class="px-2 py-2 w-px whitespace-nowrap">Provider</th>
                            <th class="px-2 py-2 w-px text-right whitespace-nowrap">RSI</th>
                            <th id="optLogsThRsi30" class="px-2 py-2 w-px text-right whitespace-nowrap">30D RSI</th>
                            <th class="px-2 py-2 w-px text-right whitespace-nowrap">v</th>
                            <th class="px-2 py-2 w-px text-right whitespace-nowrap">a</th>
                            <th class="px-2 py-2 w-px text-right whitespace-nowrap">&Delta;P&#770;</th>
                            <th class="px-2 py-2 w-px text-right whitespace-nowrap">P/L %</th>
                            <th class="px-2 py-2 w-px max-w-[130px] whitespace-nowrap">Decision</th>
                            <th class="px-2.5 py-2 w-full min-w-[260px]">Reason / Details</th>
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

let _optHistoryReqSeq = 0;
let _optHistoryInFlight = false;

function _renderOptionHistoryLoadError(errMsg) {
    const modal = document.getElementById('optionDrilldownModal');
    const isModalVisible = modal && !modal.classList.contains('hidden');
    if (isModalVisible && !latestOptionHistory) {
        const isBuyer = optionDrilldownMode === 'buyer';
        _applyOptionDrilldownHeaderShell(isBuyer);
        const listEl = document.getElementById('optContractList');
        const detailEl = document.getElementById('optContractDetailPane');
        if (listEl) {
            listEl.innerHTML = `
                <div class="p-4 rounded-xl bg-rose-950/30 border border-rose-800/60 text-center space-y-2.5">
                    <div class="text-xs font-semibold text-rose-300">Failed to load contracts</div>
                    <p class="text-[11px] text-slate-400 mono break-words">${escSvg(errMsg || 'Request timed out or server returned an error.')}</p>
                    <button type="button" onclick="fetchOptionHistory({ retry: true, forceUiRetry: true })" class="px-3 py-1 rounded-lg bg-cyan-600/25 hover:bg-cyan-600/40 text-cyan-200 border border-cyan-500/40 text-xs font-semibold transition cursor-pointer">
                        Retry
                    </button>
                </div>`;
            delete listEl.dataset.lastHtml;
        }
        if (detailEl) {
            detailEl.innerHTML = `<div class="text-xs text-rose-300/90 text-center py-12 mono">Unable to load ${isBuyer ? 'open' : 'closed'} contracts (${escSvg(errMsg || 'network error')}). Click Retry on the left to reload.</div>`;
            delete detailEl.dataset.lastHtml;
        }
    }
    const ledgerBody = document.getElementById('wsContractLedgerBody');
    if (ledgerBody && !latestOptionHistory) {
        ledgerBody.innerHTML = `<div class="px-5 py-8 text-center text-xs text-rose-300 mono">Unable to load contracts (${escSvg(errMsg || 'network error')}). <button type="button" onclick="fetchOptionHistory({ retry: true, forceUiRetry: true })" class="ml-2 px-2.5 py-0.5 rounded bg-cyan-600/25 hover:bg-cyan-600/40 text-cyan-200 border border-cyan-500/40 font-semibold cursor-pointer">Retry</button></div>`;
        delete ledgerBody.dataset.lastHtml;
    }
}

async function fetchOptionHistory(opts = {}) {
    const allowRetry = opts.retry !== false;
    if (opts.forceUiRetry && !latestOptionHistory) {
        const isBuyer = optionDrilldownMode === 'buyer';
        const listEl = document.getElementById('optContractList');
        if (listEl) {
            listEl.innerHTML = `<div class="text-xs text-center py-8 temp-info-blink">Loading ${isBuyer ? 'open' : 'closed'} contracts...</div>`;
            delete listEl.dataset.lastHtml;
        }
    }
    const reqSeq = ++_optHistoryReqSeq;
    _optHistoryInFlight = true;
    const doFetchOnce = async () => {
        const url = `/api/option-history?_ts=${Date.now()}`;
        const res = typeof _fetchWithTimeout === 'function'
            ? await _fetchWithTimeout(url, { cache: 'no-store' }, 15000)
            : await fetch(url, { cache: 'no-store' });
        const data = await res.json();
        if (!res.ok || !data || data.status !== 'ok') {
            throw new Error((data && data.message) || `HTTP ${res.status}`);
        }
        return data;
    };
    try {
        let data = null;
        let lastErr = null;
        const maxAttempts = allowRetry ? 2 : 1;
        for (let attempt = 0; attempt < maxAttempts; attempt++) {
            try {
                data = await doFetchOnce();
                lastErr = null;
                break;
            } catch (attemptErr) {
                lastErr = attemptErr;
                if (attempt + 1 < maxAttempts) {
                    await new Promise((r) => setTimeout(r, 350));
                }
            }
        }
        if (lastErr) throw lastErr;
        if (reqSeq < _optHistoryReqSeq && latestOptionHistory) {
            return latestOptionHistory;
        }
        latestOptionHistory = data;
        const modal = document.getElementById('optionDrilldownModal');
        if (modal && !modal.classList.contains('hidden')) {
            renderOptionDrilldown();
        }
        if (typeof renderContractWorkspaceLedger === 'function') renderContractWorkspaceLedger();
        if (typeof renderDynamicExitRulesModal === 'function') {
            const dynExitModal = document.getElementById('dynamicExitRulesModal');
            if (dynExitModal && !dynExitModal.classList.contains('hidden')) {
                renderDynamicExitRulesModal();
            }
        }
        return data;
    } catch (err) {
        console.error('Option history fetch error:', err);
        _renderOptionHistoryLoadError(err && err.message ? err.message : 'Request failed');
        return null;
    } finally {
        if (reqSeq === _optHistoryReqSeq) {
            _optHistoryInFlight = false;
        }
    }
}

let contractWorkspaceLedgerTab = 'open'; // 'open' | 'closed'

function setContractWorkspaceLedgerTab(tab) {
    window._wsContractLedgerTabLocked = true;
    contractWorkspaceLedgerTab = tab === 'closed' ? 'closed' : 'open';
    renderContractWorkspaceLedger();
}

function _buildContractLedgerInspectDropdown(mode, key, vizFocusKey, menuId) {
    const safeMode = escSvg(mode || 'buyer');
    const safeKey = escSvg(key || '');
    const safeVizFocus = escSvg(vizFocusKey || '');
    const safeId = escSvg(menuId || '');
    const sqqqSym = _getSqqqPurchaseSymbol();
    const keyUpper = String(key || '').trim().toUpperCase();
    const isSqqqRow = keyUpper === sqqqSym || keyUpper.startsWith(sqqqSym);
    const drillMode = isSqqqRow ? 'sqqq_buyer' : safeMode;
    const isOpen = (typeof _openActionMenuId === 'string' && _openActionMenuId === menuId);
    return `
        <div class="relative inline-block text-left shrink-0" data-action-menu-wrap="${safeId}" onclick="event.stopPropagation()">
            <button type="button" onclick="toggleActionMenu('${safeId}', event)" aria-haspopup="menu" aria-expanded="${isOpen ? 'true' : 'false'}" class="px-3 py-1 rounded-lg bg-slate-800 hover:bg-slate-700 text-slate-100 border border-slate-700 hover:border-cyan-500/50 text-xs font-semibold transition inline-flex items-center gap-2 whitespace-nowrap shadow-sm cursor-pointer">
                <svg class="w-3.5 h-3.5 text-cyan-400 shrink-0" fill="none" viewBox="0 0 24 24" stroke="currentColor"><path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M4 6h16M4 12h16M4 18h7" /></svg>
                <span>Inspect Actions</span>
                <span class="text-[10px] text-cyan-300">&#9662;</span>
            </button>
            <div id="${safeId}" data-action-menu data-action-menu-float="true" role="menu" class="${isOpen ? '' : 'hidden '}w-52 rounded-xl bg-slate-950 border border-slate-700/90 shadow-2xl shadow-black/80 py-1.5 z-[120] text-xs text-left">
                <button type="button" role="menuitem" onclick="event.stopPropagation(); closeAllActionMenus(); openOptionDrilldown('${escSvg(drillMode)}', '${safeKey}'${isSqqqRow && safeMode === 'seller' ? ", { sqqqOnly: true, subMode: 'seller' }" : ''})" class="w-full text-left px-3.5 py-2 text-cyan-300 hover:bg-cyan-600/20 hover:text-white flex items-center justify-between gap-2 transition cursor-pointer" title="Open Option Chart &amp; minute-by-minute drilldown">
                    <span class="flex items-center gap-2">
                        <svg class="w-3.5 h-3.5 shrink-0" fill="none" viewBox="0 0 24 24" stroke="currentColor"><path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M9 19v-6a2 2 0 00-2-2H5a2 2 0 00-2 2v6a2 2 0 002 2h2a2 2 0 002-2zm0 0V9a2 2 0 012-2h2a2 2 0 012 2v10m-6 0a2 2 0 002 2h2a2 2 0 002-2m0 0V5a2 2 0 012-2h2a2 2 0 012 2v14a2 2 0 01-2 2h-2a2 2 0 01-2-2z" /></svg>
                        <span>Chart</span>
                    </span>
                    <span class="text-[10px] mono text-slate-500 shrink-0">drilldown</span>
                </button>
                <button type="button" role="menuitem" onclick="event.stopPropagation(); closeAllActionMenus(); openContractParmsModal('${safeMode}', '${safeKey}')" class="w-full text-left px-3.5 py-2 text-indigo-300 hover:bg-indigo-600/20 hover:text-white flex items-center justify-between gap-2 transition cursor-pointer" title="Inspect recorded At-Trade vs. Active parms.ini parameters">
                    <span class="flex items-center gap-2">
                        <svg class="w-3.5 h-3.5 shrink-0" fill="none" viewBox="0 0 24 24" stroke="currentColor"><path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M12 6V4m0 2a2 2 0 100 4m0-4a2 2 0 110 4m-6 8a2 2 0 100-4m0 4a2 2 0 110-4m0 4v2m0-6V4m6 6v10m6-2a2 2 0 100-4m0 4a2 2 0 110-4m0 4v2m0-6V4" /></svg>
                        <span>Parms</span>
                    </span>
                    <span class="text-[10px] mono text-slate-500 shrink-0">parms.ini</span>
                </button>
                <button type="button" role="menuitem" onclick="event.stopPropagation(); closeAllActionMenus(); openDynamicExitRulesModal('${safeVizFocus}')" class="w-full text-left px-3.5 py-2 text-emerald-300 hover:bg-emerald-600/20 hover:text-white flex items-center justify-between gap-2 transition cursor-pointer" title="Visualize Trade in Dynamic Exit Rules &amp; Tier 0-5 map">
                    <span class="flex items-center gap-2">
                        <svg class="w-3.5 h-3.5 shrink-0" fill="none" viewBox="0 0 24 24" stroke="currentColor"><path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M7 12l3-3 3 3 4-4M8 21l4-4 4 4M3 4h18M4 4h16v12a1 1 0 01-1 1H5a1 1 0 01-1-1V4z" /></svg>
                        <span>Visualize Trades</span>
                    </span>
                    <span class="text-[10px] mono text-slate-500 shrink-0">Tier 0-5</span>
                </button>
                ${isSqqqRow ? `<button type="button" role="menuitem" onclick="event.stopPropagation(); closeAllActionMenus(); if (typeof openVisualizeSqqqModal === 'function') openVisualizeSqqqModal('${escSvg(sqqqSym)}')" class="w-full text-left px-3.5 py-2 text-violet-300 hover:bg-violet-600/20 hover:text-white flex items-center justify-between gap-2 transition cursor-pointer" title="Open Realtime Visualize SQQQ Panel ([sqqq_buyer])">
                    <span class="flex items-center gap-2">
                        <span class="w-2 h-2 rounded-full bg-violet-400 shrink-0"></span>
                        <span>Visualize ${escSvg(sqqqSym)}</span>
                    </span>
                    <span class="text-[10px] mono text-violet-400 shrink-0">live</span>
                </button>` : ''}
            </div>
        </div>
    `;
}

function renderContractWorkspaceLedger() {
    const body = document.getElementById('wsContractLedgerBody');
    const tabOpen = document.getElementById('wsContractTabOpen');
    const tabClosed = document.getElementById('wsContractTabClosed');
    const openCntEl = document.getElementById('wsContractTabOpenCount');
    const closedCntEl = document.getElementById('wsContractTabClosedCount');
    if (!body) return;

    if (!latestOptionHistory) {
        if (typeof fetchOptionHistory === 'function') fetchOptionHistory();
        return;
    }

    const openList = latestOptionHistory.open_contracts || [];
    const closedList = latestOptionHistory.closed_contracts || [];
    if (openCntEl) openCntEl.textContent = String(openList.length);
    if (closedCntEl) closedCntEl.textContent = String(closedList.length);

    if (contractWorkspaceLedgerTab === 'open' && openList.length === 0 && closedList.length > 0 && !window._wsContractLedgerTabLocked) {
        contractWorkspaceLedgerTab = 'closed';
    }
    const isOpenTab = contractWorkspaceLedgerTab !== 'closed';
    if (tabOpen && tabClosed) {
        tabOpen.className = isOpenTab
            ? 'px-3 py-1 rounded-md bg-cyan-600 text-white transition'
            : 'px-3 py-1 rounded-md text-slate-400 hover:text-white transition';
        tabClosed.className = !isOpenTab
            ? 'px-3 py-1 rounded-md bg-amber-600 text-white transition'
            : 'px-3 py-1 rounded-md text-slate-400 hover:text-white transition';
    }

    const items = isOpenTab ? openList : closedList;
    if (items.length === 0) {
        const nextHtml = `<div class="px-5 py-8 text-center text-xs text-slate-500 mono">No ${isOpenTab ? 'open option contracts' : 'closed round-trip contracts'} recorded yet.</div>`;
        if (body.dataset.lastHtml !== nextHtml) {
            body.innerHTML = nextHtml;
            body.dataset.lastHtml = nextHtml;
        }
        return;
    }

    const seenMenuIds = Object.create(null);
    const rowsHtml = items.map((c, idx) => {
        const key = isOpenTab ? c.contract : c.trade_id;
        const mode = isOpenTab ? 'buyer' : 'seller';
        const vizFocusKey = isOpenTab ? (`open:${c.contract}`) : (`closed:${c.trade_id || c.contract}`);
        const baseId = `wsContractInspectMenu_${mode}_${String(key || idx).replace(/[^A-Za-z0-9_-]/g, '_')}`;
        const dupCount = (seenMenuIds[baseId] || 0) + 1;
        seenMenuIds[baseId] = dupCount;
        const menuId = dupCount > 1 ? `${baseId}_${dupCount}` : baseId;
        const entryP = safeNum(c.entry_price) ?? 0;
        const exitOrCur = safeNum(isOpenTab ? c.current_price : c.exit_price) ?? 0;
        const pnlD = safeNum(isOpenTab ? c.pnl_dollars : c.total_pnl_dollars) ?? 0;
        const pnlP = safeNum(isOpenTab ? c.pnl_pct : c.total_pnl_pct) ?? 0;
        const pos = pnlD >= 0;
        const buyTime = c.purchased_at_utc || c.purchased_minute_utc || '';
        const sellTime = !isOpenTab ? (c.sold_at_utc || c.closed_at_utc || '') : '';
        const reason = isOpenTab ? (c.buy_reason || 'Entry recorded') : (c.sell_reason || c.reason || 'Closed');
        const spec = c.strike ? `${c.underlying || ''} $${Number(c.strike).toFixed(c.strike % 1 === 0 ? 0 : 2)} ${c.right || ''}` : (c.underlying || '--');

        return `
            <tr onclick="openOptionDrilldown('${mode}', '${escSvg(key)}')" class="hover:bg-slate-800/40 border-b border-slate-800/60 cursor-pointer transition">
                <td class="px-4 py-2.5 whitespace-nowrap">
                    <div class="mono font-bold text-white">${escSvg(c.contract)}</div>
                    <div class="text-[10.5px] mono text-slate-400">${escSvg(spec)} &middot; x${c.qty || 1}${c.expiry ? ' &middot; ' + escSvg(c.expiry) : ''}</div>
                </td>
                <td class="px-3 py-2.5 mono text-slate-300 whitespace-nowrap">
                    <div>${buyTime ? escSvg(fmtShortLocalTs(buyTime)) : '--'}</div>
                    ${sellTime ? `<div class="text-[10.5px] text-slate-400">&rarr; ${escSvg(fmtShortLocalTs(sellTime))}</div>` : '<div class="text-[10.5px] text-emerald-300">Open Position</div>'}
                </td>
                <td class="px-3 py-2.5 text-right mono text-slate-200 whitespace-nowrap tabular-nums">
                    $${entryP.toFixed(2)} &rarr; $${exitOrCur.toFixed(2)}
                </td>
                <td class="px-3 py-2.5 text-right mono font-bold whitespace-nowrap tabular-nums ${pos ? 'text-emerald-400' : 'text-rose-400'}">
                    ${fmtSignedDollars(pnlD)} (${pnlP >= 0 ? '+' : ''}${pnlP.toFixed(2)}%)
                </td>
                <td class="px-3 py-2.5 text-[11px] mono text-slate-300 max-w-xs truncate" title="${escSvg(reason)}">${escSvg(reason)}</td>
                <td class="px-4 py-2.5 text-right whitespace-nowrap" onclick="event.stopPropagation()">
                    ${_buildContractLedgerInspectDropdown(mode, key, vizFocusKey, menuId)}
                </td>
            </tr>
        `;
    }).join('');

    const tableHtml = `
        <table class="w-full text-left text-xs">
            <thead class="bg-slate-950/60 border-b border-slate-800 text-[10.5px] uppercase tracking-wider text-slate-400 font-semibold">
                <tr>
                    <th class="px-4 py-2.5">Contract</th>
                    <th class="px-3 py-2.5">Window</th>
                    <th class="px-3 py-2.5 text-right">Entry &rarr; ${isOpenTab ? 'Current' : 'Exit'}</th>
                    <th class="px-3 py-2.5 text-right">${isOpenTab ? 'Unrealized P/L' : 'Realized P/L'}</th>
                    <th class="px-3 py-2.5">${isOpenTab ? 'Buy Reason' : 'Closing Reason'}</th>
                    <th class="px-4 py-2.5 text-right">Inspect Actions</th>
                </tr>
            </thead>
            <tbody class="divide-y divide-slate-800/50">${rowsHtml}</tbody>
        </table>
    `;
    if (body.dataset.lastHtml !== tableHtml) {
        const prevLeft = body.scrollLeft || 0;
        const prevTop = body.scrollTop || 0;
        suppressActionMenuScrollClose(120);
        body.innerHTML = tableHtml;
        body.dataset.lastHtml = tableHtml;
        if (body.scrollLeft !== prevLeft) body.scrollLeft = prevLeft;
        if (body.scrollTop !== prevTop) body.scrollTop = prevTop;
        syncOpenFloatingActionMenuAfterRender(body);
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
    const lbl = document.getElementById('optSyncAlpacaLabel') || btn;
    if (btn) {
        btn.disabled = true;
        if (lbl) lbl.textContent = 'Syncing...';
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
            if (typeof renderContractWorkspaceLedger === 'function') renderContractWorkspaceLedger();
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
            if (lbl) lbl.textContent = _formatBrokerSyncLabel(syncedProv);
        }
    }
}


function renderOptionDrilldown() {
    if (window._optPanState && (window._optPanState.dragState.active || window._optPanState.rangeDragging)) {
        return;
    }
    const data = latestOptionHistory || { open_contracts: [], closed_contracts: [], open_summary: {}, closed_summary: {} };
    const { openList, closedList, isSqqqScope } = _getFilteredDrilldownLists(data);
    const isBuyer = optionDrilldownMode === 'buyer';
    const sqqqSym = _getSqqqPurchaseSymbol();

    // Header tabs & styling
    document.getElementById('optTabOpenCount').textContent = openList.length;
    document.getElementById('optTabClosedCount').textContent = closedList.length;
    _applyOptionDrilldownHeaderShell(isBuyer);

    const provBadge = document.getElementById('optProviderBadge');
    const activeProv = String(data.provider || '').trim().toLowerCase();
    const activeEnv = String(data.env || '').trim().toLowerCase();
    if (provBadge) {
        provBadge.textContent = activeProv ? `${activeProv.toUpperCase()}${activeEnv ? ' · ' + activeEnv.toUpperCase() : ''}` : 'BROKER';
    }
    const syncBtn = document.getElementById('btnOptSyncAlpaca');
    const syncLbl = document.getElementById('optSyncAlpacaLabel') || syncBtn;
    if (syncBtn && !syncBtn.disabled && syncLbl) {
        syncLbl.textContent = _formatBrokerSyncLabel(activeProv);
    }

    const bfBadge = document.getElementById('optBackfillBadge');
    if (bfBadge) {
        const st = data.backfill_status || 'idle';
        bfBadge.title = data.backfill_error || '';
        const pillColor = st === 'completed'
            ? 'bg-emerald-500/15 text-emerald-300 border-emerald-500/40'
            : (st === 'running'
                ? 'bg-indigo-500/15 text-indigo-300 border-indigo-500/40'
                : ((st === 'error' || st === 'disabled')
                    ? 'bg-rose-500/15 text-rose-300 border-rose-500/45'
                    : 'bg-slate-800/85 text-slate-200 border-slate-600/75'));
        const dotCls = st === 'completed'
            ? 'bg-emerald-400'
            : (st === 'running'
                ? 'bg-indigo-400 animate-pulse'
                : ((st === 'error' || st === 'disabled') ? 'bg-rose-400' : 'bg-slate-400'));
        bfBadge.className = `inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full text-[10px] mono font-semibold border whitespace-nowrap ${pillColor}`;
        bfBadge.innerHTML = `<span class="w-1.5 h-1.5 rounded-full shrink-0 ${dotCls}"></span><span>${escSvg(`backfill: ${st}`)}</span>`;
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

    // Aggregate Banner (scoped cleanly to SQQQ when viewing SQQQ Buyer)
    const items = isBuyer ? openList : closedList;
    let sum = isBuyer ? (data.open_summary || {}) : (data.closed_summary || {});
    if (isSqqqScope) {
        let sCost = 0;
        let sVal = 0;
        let sPnlD = 0;
        let sWins = 0;
        let sLosses = 0;
        for (const c of items) {
            const cb = safeNum(c.cost_basis) ?? 0;
            const val = safeNum(isBuyer ? c.market_value : c.proceeds) ?? 0;
            const pd = safeNum(isBuyer ? c.pnl_dollars : c.total_pnl_dollars) ?? (val - cb);
            sCost += cb;
            sVal += val;
            sPnlD += pd;
            if (!isBuyer) {
                if (pd >= 0) sWins += 1;
                else sLosses += 1;
            }
        }
        const sPnlP = sCost > 0 ? (sPnlD / sCost) * 100 : 0;
        sum = isBuyer
            ? { open_count: items.length, total_cost_basis: sCost, total_market_value: sVal, total_pnl_dollars: sPnlD, total_pnl_pct: sPnlP }
            : { closed_count: items.length, total_cost_basis: sCost, total_proceeds: sVal, total_pnl_dollars: sPnlD, total_pnl_pct: sPnlP, win_count: sWins, loss_count: sLosses };
    }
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
            drillLogBtn.title = isSqqqScope
                ? `View ${sqqqSym} Buy/Sell Log Details`
                : 'View Buy/Sell Log Details (±3 entries around triggering buy/sell)';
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
        const scopeTag = isSqqqScope ? `${sqqqSym} ` : '';
        const buyerOwner = isSqqqScope ? `${sqqqSym} Buyer` : 'Option Buyer';
        const emptyHelp = isBuyer
            ? `Open ${escSvg(scopeTag)}option positions or newly placed ${escSvg(buyerOwner)} orders will appear here and track minute by minute.`
            : (isSqqqScope
                ? `Completed ${escSvg(sqqqSym)} exits or historical closed ${escSvg(sqqqSym)} orders will appear here.`
                : 'Completed Option Seller exits or historical closed orders will appear here.');
        listEl.innerHTML = `
            <div class="p-4 rounded-xl bg-slate-950/60 border ${isSqqqScope ? 'border-violet-500/35' : 'border-slate-800/70'} text-center space-y-1.5">
                <div class="text-xs font-semibold ${isSqqqScope ? 'text-violet-200' : 'text-slate-300'}">No ${isBuyer ? 'Open' : 'Closed'} ${escSvg(scopeTag)}Contracts Found</div>
                <p class="text-[11px] text-slate-500">${emptyHelp}</p>
            </div>`;
        delete listEl.dataset.lastHtml;
        detailEl.innerHTML = isSqqqScope
            ? `<div class="text-xs text-slate-400 text-center py-12 space-y-3">
                <div>No ${isBuyer ? 'open' : 'closed'} ${escSvg(sqqqSym)} contracts available to chart. Click "${escSvg(syncLabel)}" if orders were placed outside this session.</div>
                <div>
                    <button type="button" onclick="if (typeof openVisualizeSqqqModal === 'function') openVisualizeSqqqModal('${escSvg(sqqqSym)}')" class="px-3 py-1.5 rounded-lg bg-violet-500/20 hover:bg-violet-500/35 text-violet-200 border border-violet-500/45 text-xs font-semibold mono transition cursor-pointer inline-flex items-center gap-2">
                        <span class="w-2 h-2 rounded-full bg-violet-400 animate-pulse"></span>
                        <span>Open Realtime Visualize ${escSvg(sqqqSym)} &rarr;</span>
                    </button>
                </div>
            </div>`
            : `<div class="text-xs text-slate-500 text-center py-12">No ${isBuyer ? 'open' : 'closed'} contracts available to chart. Click "${escSvg(syncLabel)}" if orders were placed outside this session.</div>`;
        delete detailEl.dataset.lastHtml;
        activeOptionHistoryPoints = [];
        window._optChartState = null;
        window._optActiveRenderParams = null;
        return;
    }

    const getKey = (c) => isBuyer ? c.contract : c.trade_id;
    let activeKey = isBuyer ? selectedBuyerContract : selectedSellerTradeId;
    const activeKeyNorm = String(activeKey || '').trim().toUpperCase();
    let selectedItem = items.find(c => getKey(c) === activeKey)
        || (isBuyer && activeKeyNorm
            ? items.find(c => String(c.underlying || '').trim().toUpperCase() === activeKeyNorm)
            : null)
        || items[0];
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
            ? (isBuyer ? 'border-cyan-300 bg-cyan-950/35 shadow-[0_0_0_1px_rgba(103,232,249,0.7),0_0_18px_rgba(34,211,238,0.28)]' : 'border-amber-300 bg-amber-950/35 shadow-[0_0_0_1px_rgba(252,211,77,0.7),0_0_18px_rgba(245,158,11,0.28)]')
            : 'border-slate-700/80 bg-slate-950/60 hover:border-slate-600';
        const spec = c.strike ? `${c.underlying} $${Number(c.strike).toFixed(c.strike % 1 === 0 ? 0 : 2)} ${c.right}` : (c.underlying || '');
        const isSqqqCt = typeof SQQQ_BUYER_ENABLED !== 'undefined'
            && SQQQ_BUYER_ENABLED
            && String(c.underlying || '').trim().toUpperCase() === (typeof SQQQ_BUYER_PURCHASE_SYMBOL !== 'undefined' ? SQQQ_BUYER_PURCHASE_SYMBOL : 'SQQQ');
        const sqqqBadge = isSqqqCt
            ? `<span class="ml-1.5 px-1 py-0.2 rounded bg-violet-500/20 text-violet-300 border border-violet-500/40 text-[8.5px] font-bold">SQQQ</span>`
            : '';
        const pts = c.history || [];

        return `
            <div role="button" tabindex="0" onclick="selectOptionContractItem('${escSvg(k)}')" onkeydown="if(event.key==='Enter'||event.key===' '){event.preventDefault();selectOptionContractItem('${escSvg(k)}');}" class="w-full text-left p-2.5 rounded-xl border transition cursor-pointer ${borderCls} space-y-1.5">
                <div class="flex items-start justify-between gap-2">
                    <div class="min-w-0">
                        <div class="mono text-[11px] font-bold text-white truncate flex items-center">${escSvg(c.contract)}${sqqqBadge}</div>
                        <div class="text-[10px] text-slate-400 mono truncate">${escSvg(spec)} · x${c.qty} ${c.expiry ? '· ' + escSvg(c.expiry) : ''}</div>
                    </div>
                    ${buildMiniSparklineSvg(pts, pos)}
                </div>
                <div class="flex items-center justify-between text-[11px] mono pt-1 border-t border-slate-800/60">
                    <span class="text-slate-300">$${entryP.toFixed(2)} &rarr; $${endPrice.toFixed(2)}</span>
                    <span class="font-bold ${pos ? 'text-emerald-400' : 'text-rose-400'}">${fmtSignedDollars(pnlD)} (${pnlP >= 0 ? '+' : ''}${pnlP.toFixed(2)}%)</span>
                </div>
                <div class="flex items-center justify-between text-[9.5px] text-slate-500 mono pt-0.5">
                    <span>${isBuyer ? 'Bought' : ((c.is_expired || c.reason === 'option_expired_worthless') ? 'Expired' : 'Sold')}: ${escSvg(fmtShortLocalTs(isBuyer ? c.purchased_at_utc : c.sold_at_utc))}</span>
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

    const isExpiredTrade = !isBuyer && Boolean(selectedItem.is_expired || selectedItem.reason === 'option_expired_worthless');

    detailEl.innerHTML = `
        <div class="flex flex-wrap items-center justify-between gap-2 pb-3 border-b border-slate-800/80">
            <div>
                <div class="flex items-center gap-2">
                    <span class="mono text-base font-extrabold text-white">${escSvg(selectedItem.contract)}</span>
                    <span class="text-[10px] px-2 py-0.5 rounded-full font-semibold border ${isBuyer ? 'bg-indigo-500/10 text-indigo-300 border-indigo-500/30' : (isExpiredTrade ? 'bg-rose-500/10 text-rose-300 border-rose-500/30' : 'bg-amber-500/10 text-amber-300 border-amber-500/30')}">${isBuyer ? 'OPEN POSITION' : (isExpiredTrade ? 'EXPIRED WORTHLESS' : 'CLOSED TRADE')}</span>
                </div>
                <div class="text-[11px] text-slate-400 mono mt-0.5">
                    ${escSvg(detailHeaderMeta)} · Bought ${escSvg(fmtShortLocalTs(selectedItem.purchased_at_utc))}
                    ${isBuyer ? `· Holding ${fmtDurationMin(holdMins)}` : ` &rarr; ${isExpiredTrade ? 'Expired' : 'Sold'} ${escSvg(fmtShortLocalTs(selectedItem.sold_at_utc))} (${fmtDurationMin(holdMins)})`}
                </div>
            </div>
            <div class="text-right mono text-[10px] text-slate-400">
                <div>Source: <span class="text-slate-200">${escSvg(selectedItem.history_source || 'live')}</span> · <span class="text-slate-200">${escSvg(timelineHint)}</span></div>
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
                <div class="mono text-sm font-bold text-slate-100 mt-1">$${endP.toFixed(2)} <span class="text-[11px] font-normal text-slate-400">/ct</span></div>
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
                            <span class="inline-flex items-center px-2 py-0.5 rounded border text-[10px] mono font-semibold uppercase tracking-wide cursor-default select-none whitespace-nowrap ${mb.cls}" title="${escSvg(mb.desc)}">${escSvg(mb.label)}</span>
                            <span class="inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full text-[10px] mono font-semibold border whitespace-nowrap ${sb.cls}"><span class="w-1.5 h-1.5 rounded-full shrink-0 ${sb.dotCls}"></span><span>${escSvg(sb.label)}</span></span>
                        </div>
                        <div class="relative shrink-0" data-action-menu-wrap="optDynCardActionsMenu">
                            <button id="btnOptDynCardActions" type="button" onclick="toggleActionMenu('optDynCardActionsMenu', event)" aria-haspopup="menu" aria-expanded="${_openActionMenuId === 'optDynCardActionsMenu' ? 'true' : 'false'}" class="px-3.5 py-1.5 rounded-lg bg-slate-800 hover:bg-slate-700 text-slate-100 border border-slate-700 hover:border-cyan-500/50 text-xs font-semibold transition inline-flex items-center gap-2 whitespace-nowrap shadow-sm">
                                <svg class="w-3.5 h-3.5 text-cyan-400" fill="none" viewBox="0 0 24 24" stroke="currentColor"><path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M4 6h16M4 12h16M4 18h7" /></svg>
                                <span>Actions</span>
                                <span class="text-[10px] text-cyan-300">&#9662;</span>
                            </button>
                            <div id="optDynCardActionsMenu" data-action-menu role="menu" class="${_openActionMenuId === 'optDynCardActionsMenu' ? '' : 'hidden '}absolute right-0 mt-1.5 w-60 rounded-xl bg-slate-950 border border-slate-700/90 shadow-2xl shadow-black/80 py-1.5 z-[90] text-xs">
                                ${isSqqqScope
                                    ? `<button type="button" role="menuitem" onclick="closeAllActionMenus(); if (typeof openVisualizeSqqqModal === 'function') openVisualizeSqqqModal('${escSvg(sqqqSym)}')" class="w-full text-left px-3.5 py-2 text-violet-300 hover:bg-violet-600/20 hover:text-white flex items-center justify-between gap-2 transition">
                                        <span>Visualize ${escSvg(sqqqSym)}</span>
                                        <span class="text-[10px] mono text-violet-400 shrink-0">&rarr;</span>
                                    </button>`
                                    : `<button type="button" role="menuitem" onclick="closeAllActionMenus(); openDynamicExitRulesFromDrilldown()" class="w-full text-left px-3.5 py-2 text-cyan-300 hover:bg-cyan-600/20 hover:text-white flex items-center justify-between gap-2 transition">
                                        <span>Visualize Trades</span>
                                        <span class="text-[10px] mono text-slate-500 shrink-0">&rarr;</span>
                                    </button>`}
                                ${FINDBEST_ENABLED ? `<button type="button" role="menuitem" onclick="closeAllActionMenus(); openFindBestFromDrilldown()" class="w-full text-left px-3.5 py-2 text-amber-300 hover:bg-amber-600/20 hover:text-white flex items-center justify-between gap-2 transition">
                                    <span>Inspect in Find Best</span>
                                    <span class="text-[10px] mono text-slate-500 shrink-0">&rarr;</span>
                                </button>` : ''}
                            </div>
                        </div>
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
                            <div class="font-bold text-slate-100">x${mult !== null ? mult.toFixed(2) : '1.00'} <span class="text-[9.5px] font-normal text-slate-400">(${Number(dyn.samples || 0)}m)</span></div>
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
                    <span id="optModeBadge" class="inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full text-[10px] mono font-semibold border whitespace-nowrap bg-emerald-500/15 text-emerald-300 border-emerald-500/40"><span class="w-1.5 h-1.5 rounded-full bg-emerald-400 shrink-0"></span><span>LIVE</span></span>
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
                    <span class="inline-flex items-center gap-1 text-slate-200"><span class="w-2.5 h-0.5 bg-cyan-400 inline-block"></span>Option ($)</span>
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
                    <button type="button" id="btnOptOldest" onclick="stepOptPan('oldest')" class="px-2 py-0.5 rounded bg-cyan-500/15 hover:bg-cyan-500/30 text-cyan-300 border border-cyan-500/35 text-[10px] font-semibold mono transition whitespace-nowrap cursor-pointer disabled:opacity-35 disabled:cursor-not-allowed" title="Jump to earliest bar">|&lt;</button>
                    <button type="button" id="btnOptBack" onclick="stepOptPan('back')" class="px-2 py-0.5 rounded bg-cyan-500/15 hover:bg-cyan-500/30 text-cyan-300 border border-cyan-500/35 text-[10px] font-semibold mono transition whitespace-nowrap cursor-pointer disabled:opacity-35 disabled:cursor-not-allowed" title="Slide older">&lt;</button>
                </div>
                <span id="optActiveDateBadge" class="px-2 py-0.5 rounded bg-slate-900 border border-slate-700/80 text-slate-200 font-bold whitespace-nowrap shrink-0" title="Visible chart date range">--</span>
                <input id="optPanRange" type="range" min="0" max="0" value="0" step="1" onpointerdown="window._optPanState.rangeDragging=true" oninput="onOptRangeInput(this)" onpointerup="window._optPanState.rangeDragging=false" onchange="window._optPanState.rangeDragging=false" class="flex-1 min-w-[120px] h-1.5 bg-slate-800 rounded-lg appearance-none cursor-pointer accent-cyan-400" title="Slide through pre-entry and contract history" />
                <div class="flex items-center gap-1 shrink-0">
                    <button type="button" id="btnOptForward" onclick="stepOptPan('forward')" class="px-2 py-0.5 rounded bg-cyan-500/15 hover:bg-cyan-500/30 text-cyan-300 border border-cyan-500/35 text-[10px] font-semibold mono transition whitespace-nowrap cursor-pointer disabled:opacity-35 disabled:cursor-not-allowed" title="Slide newer">&gt;</button>
                    <button type="button" id="btnOptLive" onclick="snapOptToLive()" class="px-2 py-0.5 rounded bg-cyan-500/15 hover:bg-cyan-500/30 text-cyan-300 border border-cyan-500/35 text-[10px] font-semibold mono transition whitespace-nowrap cursor-pointer" title="Snap back to live edge">Live</button>
                </div>
                <span id="optRangeSummary" class="text-[10px] text-slate-400 ml-auto truncate max-w-full"></span>
            </div>
        </div>

        <!-- Minute-by-Minute History + Merged Buy/Sell Log Table -->
        <div class="rounded-xl border border-slate-800/80 bg-slate-950/50 overflow-hidden">
            <div class="px-3.5 py-2 bg-slate-950/80 border-b border-slate-800 flex flex-wrap items-center justify-between gap-2 text-[10px] font-bold uppercase tracking-wider text-slate-400">
                <span>Minute-by-Minute History (${allChartPts.length} bars · ${pts.length}m hold${prePts.length ? ` · ${prePts.length}m pre-entry` : ''})</span>
                <span id="optLedgerLogStatus" class="font-normal normal-case mono text-[10px] ${cachedLedgerLogs ? 'text-slate-400' : 'temp-info-blink'}">${escSvg(ledgerLogStatusText)}</span>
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

function _ledgerEventPriority(entry) {
    if (!entry) return 99;
    const dec = String(entry.decision || '').toUpperCase();
    const ev = String(entry.event || '').toUpperCase();
    if (dec.startsWith('ORDER_SUBMITTED') || dec.startsWith('DRY_RUN_ORDER') || ev.endsWith('_SUBMITTED') || ev.endsWith('_DRY_RUN')) return 0;
    if (dec.startsWith('QUALIFIED_SUBMITTED') || dec.startsWith('QUALIFIED_DRY_RUN')) return 1;
    if (dec.includes('CANCEL') || dec.includes('FAILED') || dec.includes('FILLED_BEFORE_CANCEL')) return 2;
    if (ev === 'OPTION_SELL_ANALYSIS' || ev === 'OPTION_BUY_ANALYSIS') return 3;
    return 4;
}

function _groupLedgerLogsByMinute(entries, selectedItem, allChartPts) {
    const byBarMin = new Map();
    if (!Array.isArray(entries) || !entries.length || !selectedItem) return byBarMin;

    const targetSym = String(selectedItem.underlying || '').trim().toUpperCase();
    const targetCon = String(selectedItem.contract || '').trim().toUpperCase();
    const buyMs = selectedItem.purchased_at_utc ? Date.parse(selectedItem.purchased_at_utc) : NaN;
    const buyMinKey = Number.isFinite(buyMs) ? Math.floor(buyMs / 60000) : null;

    // Pass 1: filter relevant entries and index analysis bar minutes so companion lines
    // emitted during the same 1m evaluation (e.g. STOP_LOSS_WATCH / HOLD_GRACE logged at
    // HH:MM:04 right next to OPTION_SELL_ANALYSIS minute=HH:(MM-1)) align to the exact bar.
    const relevant = [];
    const analysisBarMinByStreamSec = [];

    for (const e of entries) {
        if (!e || typeof e !== 'object') continue;
        const evUpper = String(e.event || '').trim().toUpperCase();
        const decUpper = String(e.decision || '').trim().toUpperCase();
        // Skip internal chain-snapshot capture telemetry lines (not trade decisions)
        if (evUpper.includes('CHAIN_CAPTURED') || decUpper.includes('CHAIN_CAPTURED')) continue;

        const epMs = (typeof e.timestamp_epoch_ms === 'number' && Number.isFinite(e.timestamp_epoch_ms) && e.timestamp_epoch_ms > 0)
            ? e.timestamp_epoch_ms
            : Date.parse(e.minute || e.timestamp || '');
        if (!Number.isFinite(epMs) || epMs <= 0) continue;

        const stream = String(e.stream || '').trim().toUpperCase();
        const eSym = String(e.symbol || '').trim().toUpperCase();
        const eCon = String(e.contract || '').trim().toUpperCase();
        const hasRealCon = Boolean(eCon && eCon !== 'N/A' && eCon !== 'NONE');

        if (stream === 'SELL') {
            if (hasRealCon && targetCon && eCon !== targetCon) continue;
            if (!hasRealCon && targetSym && eSym !== targetSym) continue;
        } else if (stream === 'BUY') {
            const symMatch = Boolean(targetSym && eSym === targetSym);
            const conMatch = Boolean(targetCon && hasRealCon && eCon === targetCon);
            if (!symMatch && !conMatch) continue;
        } else {
            continue;
        }

        const rawMinute = e.minute && !['n/a', 'none', 'None'].includes(String(e.minute).trim())
            ? Date.parse(String(e.minute).trim())
            : NaN;
        const explicitBarMin = Number.isFinite(rawMinute) && rawMinute > 0
            ? Math.floor(rawMinute / 60000)
            : null;

        if (explicitBarMin !== null && (evUpper === 'OPTION_SELL_ANALYSIS' || evUpper === 'OPTION_BUY_ANALYSIS')) {
            analysisBarMinByStreamSec.push({ stream, epMs, barMin: explicitBarMin });
        }
        relevant.push({ entry: e, stream, epMs, explicitBarMin, evUpper, decUpper });
    }

    const sellMap = new Map();
    const buyMap = new Map();

    for (const item of relevant) {
        let minKey = item.explicitBarMin;
        if (minKey === null) {
            const isCompanion = (
                item.evUpper.includes('WATCH') ||
                item.evUpper.includes('HOLD') ||
                item.evUpper.includes('SKIPPED') ||
                item.decUpper.includes('WATCH') ||
                item.decUpper.includes('HOLD')
            );
            if (isCompanion && analysisBarMinByStreamSec.length > 0) {
                let bestDiff = 3000; // within 3s of companion analysis log
                for (const ref of analysisBarMinByStreamSec) {
                    if (ref.stream !== item.stream) continue;
                    const diff = Math.abs(ref.epMs - item.epMs);
                    if (diff <= bestDiff) {
                        bestDiff = diff;
                        minKey = ref.barMin;
                    }
                }
            }
            if (minKey === null) {
                minKey = Math.floor(item.epMs / 60000);
            }
        }

        const targetMap = item.stream === 'SELL' ? sellMap : buyMap;
        if (!targetMap.has(minKey)) targetMap.set(minKey, []);
        targetMap.get(minKey).push(item.entry);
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

    const sortSameMinute = (a, b) => {
        const pa = _ledgerEventPriority(a);
        const pb = _ledgerEventPriority(b);
        if (pa !== pb) return pa - pb;
        return (Number(b.timestamp_epoch_ms) || 0) - (Number(a.timestamp_epoch_ms) || 0);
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

        const merged = dedupe(chosen).sort(sortSameMinute);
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
                const merged = dedupe([...existing, ...edgeBuys]).sort(sortSameMinute);
                byBarMin.set(firstBarKey, merged);
            }
        }

        const nextSellKey = lastBarKey + 1;
        if (!barKeySet.has(nextSellKey) && sellMap.has(nextSellKey)) {
            const edgeSells = sellMap.get(nextSellKey);
            if (edgeSells.length > 0) {
                const existing = byBarMin.get(lastBarKey) || [];
                const merged = dedupe([...existing, ...edgeSells]).sort(sortSameMinute);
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
        ? `<span class="inline-block px-1 py-0.5 rounded bg-blue-500/15 text-blue-300 border border-blue-500/30 text-[9px] font-bold leading-none">BUY</span>`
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

    const rawReasonText = String(entry.reason || entry.raw_message || entry.event || '--');
    const reasonText = _formatLogReasonInBrowserTz(rawReasonText, entry.timestamp_epoch_ms);
    const reasonTitleAttr = reasonText !== rawReasonText ? `Raw log: ${rawReasonText}` : rawReasonText;
    return `
        <td class="px-1.5 py-1.5 border-l border-slate-800/80 whitespace-nowrap align-top">${sideBadge}</td>
        <td class="px-1.5 py-1.5 text-indigo-300 text-[10px] whitespace-nowrap align-top">${escSvg(provText)}</td>
        <td class="px-1.5 py-1.5 whitespace-nowrap align-top">
            <span class="inline-block px-1 py-0.5 rounded border text-[9px] font-semibold leading-none ${decCls}">${escSvg(dec)}</span>
        </td>
        <td class="px-2 py-1.5 text-slate-300 text-[10px] break-words min-w-[240px] max-w-[460px] align-top" title="${escSvg(reasonTitleAttr)}">${escSvg(reasonText)}</td>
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
                <td class="px-1.5 py-1.5 text-right text-slate-200 font-semibold whitespace-nowrap align-top">${optP !== null ? `$${optP.toFixed(2)}` : '--'}</td>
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
                    <td colspan="8" class="px-1.5 py-1 text-right text-[9.5px] text-slate-500/80 whitespace-nowrap align-top" title="Logged at ${escSvg(subClock || compactTs)}">
                        ${escSvg(subClock || compactTs)}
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
                stEl.classList.remove('temp-info-blink');
                stEl.classList.add('text-slate-400');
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
            stEl.classList.remove('temp-info-blink');
            stEl.classList.add('text-slate-400');
            stEl.textContent = _fmtLedgerLogStatusLabel(entries, allChartPts, selectedItem);
        }
    } catch (err) {
        if (err && err.name === 'AbortError') return;
        const stEl = document.getElementById('optLedgerLogStatus');
        if (stEl && window._optLedgerActiveRenderKey === renderKey) {
            stEl.classList.remove('temp-info-blink');
            stEl.classList.add('text-slate-400');
            stEl.textContent = 'Newest First';
        }
    }
}

// =========================================================================================
// LIVE DYNAMIC EXIT RULES & ACTIVE parms.ini POSITIONING MAP MODAL
// =========================================================================================
let _dynExitMapSelectedTarget = null; // 'open:<contract>' | 'closed:<trade_id>' | 'ratchet:<id>' | '__rules_only__'
let _dynExitMapLastContractTarget = null; // remembers last real contract when user switches to/from thresholds-only
let _dynExitMapParmsSource = 'auto';  // 'auto' | 'trade' | 'live'
let _dynExitMapResolution = '1m';     // '1m' | '5s'
let _dynExitMapWindowMin = 0;         // 0 = Full hold | 15 = Last 15m | 5 = Last 5m (in 5s mode)
let _dynExitMapHoverState = null;
let _dynExitMapActiveHoverIdx = null;
let _dynExitMapLinkHover = null;
let _dynExitMapLinkPinned = null;
let _dynExitMapAutoArmed = null;
let _dynExitMapReturnState = null;    // { modalId: string, label: string } | null
let _dynExitRatchetPreviewTarget = null; // synthetic preview trajectory from Analyze - Ratchet
const _dynExitParmsSnapshotCache = {}; // snapId -> { status: 'loading'|'loaded'|'missing', snapshot: obj|null }
const _dynExitReplay = {
    active: false,
    playing: false,
    idx: null,
    speed: 2, // 1 | 2 | 5 | 10
    timer: null,
    targetVal: null,
    lastTsMs: null,
    finalBanner: null,
};

function _parseIniBool(val, fallback) {
    if (typeof val === 'boolean') return val;
    if (typeof val === 'number') return val !== 0;
    if (typeof val === 'string') {
        const s = val.trim().toLowerCase();
        if (['true', '1', 'yes', 'on'].includes(s)) return true;
        if (['false', '0', 'no', 'off'].includes(s)) return false;
    }
    return fallback;
}

function _parseIniFloat(val, fallback) {
    const n = safeNum(val);
    return n !== null ? n : fallback;
}

function _parseIniInt(val, fallback) {
    const n = safeNum(val);
    return n !== null ? Math.round(n) : fallback;
}

function _parseRatchetTiersLocal(rawStr) {
    const out = [];
    String(rawStr || '').split(',').forEach((part) => {
        const s = part.trim();
        if (!s || !s.includes(':')) return;
        const [a, b] = s.split(':');
        const pk = parseFloat(a);
        const dd = parseFloat(b);
        if (Number.isFinite(pk) && Number.isFinite(dd) && pk > 0 && dd > 0) {
            out.push([pk, dd]);
        }
    });
    out.sort((x, y) => x[0] - y[0]);
    return out;
}

function _resolveActiveExitRulesConfig() {
    const os = latestOptionSellerStatus || {};
    const c = (os && typeof os.exit_rules_config === 'object' && os.exit_rules_config) ? os.exit_rules_config : {};
    const tiersRaw = String(c.dynamic_ratchet_tiers ?? os.dynamic_ratchet_tiers ?? '5:2.0,8:1.5,12:1.2,20:1.0');
    const tiersParsed = (Array.isArray(c.dynamic_ratchet_tiers_parsed) && c.dynamic_ratchet_tiers_parsed.length)
        ? c.dynamic_ratchet_tiers_parsed.map((t) => [Number(t[0]), Number(t[1])]).filter((t) => Number.isFinite(t[0]) && Number.isFinite(t[1])).sort((a, b) => a[0] - b[0])
        : _parseRatchetTiersLocal(tiersRaw);

    return {
        parms_snapshot_id: c.parms_snapshot_id || null,
        profit_target_enabled: c.profit_target_enabled !== undefined ? Boolean(c.profit_target_enabled) : true,
        profit_target_pct: safeNum(c.profit_target_pct) ?? 4.0,
        rsi_high: safeNum(c.rsi_high) ?? 65.0,
        allowed_forecasts: Array.isArray(c.allowed_forecasts) ? c.allowed_forecasts : ['bearish_reversal', 'bearish_continuation', 'bearish_momentum'],
        require_projection_alignment: c.require_projection_alignment !== undefined ? Boolean(c.require_projection_alignment) : true,
        take_profit_require_profit: c.take_profit_require_profit !== undefined ? Boolean(c.take_profit_require_profit) : Boolean(os.take_profit_require_profit ?? true),
        take_profit_min_pnl_pct: safeNum(c.take_profit_min_pnl_pct ?? os.take_profit_min_pnl_pct) ?? 5.0,
        trailing_stop_enabled: c.trailing_stop_enabled !== undefined ? Boolean(c.trailing_stop_enabled) : true,
        trailing_activation_pct: safeNum(c.trailing_activation_pct) ?? 9.0,
        trailing_drawdown_pct: safeNum(c.trailing_drawdown_pct) ?? 3.5,
        trailing_require_negative_velocity: c.trailing_require_negative_velocity !== undefined ? Boolean(c.trailing_require_negative_velocity) : true,
        dynamic_rules_mode: _normalizeDynMode(c.dynamic_rules_mode ?? os.dynamic_rules_mode),
        dynamic_ratchet_tiers: tiersRaw,
        dynamic_ratchet_tiers_parsed: tiersParsed,
        dynamic_breakeven_activation_pct: safeNum(c.dynamic_breakeven_activation_pct ?? os.dynamic_breakeven_activation_pct) ?? 6.0,
        dynamic_breakeven_floor_pct: safeNum(c.dynamic_breakeven_floor_pct) ?? 0.5,
        dynamic_min_drawdown_floor_pct: safeNum(c.dynamic_min_drawdown_floor_pct) ?? 1.5,
        dynamic_vol_adapt_enabled: c.dynamic_vol_adapt_enabled !== undefined ? Boolean(c.dynamic_vol_adapt_enabled) : Boolean(os.dynamic_vol_adapt_enabled ?? false),
        dynamic_min_samples: Number(c.dynamic_min_samples ?? os.dynamic_min_samples ?? 3),
        stop_loss_enabled: c.stop_loss_enabled !== undefined ? Boolean(c.stop_loss_enabled) : true,
        stop_loss_pct: safeNum(c.stop_loss_pct) ?? 5.0,
        stop_loss_consecutive_minutes: Number(c.stop_loss_consecutive_minutes ?? 2),
        stop_loss_require_kinematics: c.stop_loss_require_kinematics !== undefined ? Boolean(c.stop_loss_require_kinematics) : true,
        stop_loss_hard_pct: safeNum(c.stop_loss_hard_pct) ?? 8.0,
        stop_loss_force_market: c.stop_loss_force_market !== undefined ? Boolean(c.stop_loss_force_market) : true,
        min_hold_minutes: Number(c.min_hold_minutes ?? 5),
        stagnant_exit_enabled: c.stagnant_exit_enabled !== undefined ? Boolean(c.stagnant_exit_enabled) : false,
        stagnant_exit_minutes: Number(c.stagnant_exit_minutes ?? 60),
        stagnant_exit_min_pnl_pct: safeNum(c.stagnant_exit_min_pnl_pct) ?? -3.0,
        stagnant_exit_max_pnl_pct: safeNum(c.stagnant_exit_max_pnl_pct) ?? 3.0,
        stagnant_exit_require_nonpositive_velocity: c.stagnant_exit_require_nonpositive_velocity !== undefined ? Boolean(c.stagnant_exit_require_nonpositive_velocity) : true,
        eod_flatten_enabled: c.eod_flatten_enabled !== undefined ? Boolean(c.eod_flatten_enabled) : true,
        eod_flatten_time_et: String(c.eod_flatten_time_et || '15:45'),
        eod_flatten_force_market: c.eod_flatten_force_market !== undefined ? Boolean(c.eod_flatten_force_market) : true,
        eod_flatten_min_profit_hold_pct: safeNum(c.eod_flatten_min_profit_hold_pct) ?? 0.0,
        fast_pnl_exit_enabled: c.fast_pnl_exit_enabled !== undefined ? Boolean(c.fast_pnl_exit_enabled) : true,
    };
}

function _extractContractParmsSnapshotMeta(selectedContract, isClosed) {
    if (!selectedContract || typeof selectedContract !== 'object') {
        return { hasSnapshot: false, snapId: null, inlineSnap: null, timingLabel: null };
    }
    const sellInline = (selectedContract.parms_snapshot && typeof selectedContract.parms_snapshot === 'object')
        ? selectedContract.parms_snapshot
        : null;
    const buyInline = (selectedContract.parms_snapshot_buy && typeof selectedContract.parms_snapshot_buy === 'object')
        ? selectedContract.parms_snapshot_buy
        : null;
    const sellId = selectedContract.parms_snapshot_id || (sellInline && sellInline.parms_snapshot_id) || null;
    const buyId = selectedContract.parms_snapshot_buy_id || (buyInline && buyInline.parms_snapshot_id) || null;

    if (isClosed) {
        if (sellInline || sellId) {
            return { hasSnapshot: true, snapId: sellId ? String(sellId).trim().toLowerCase() : null, inlineSnap: sellInline, timingLabel: 'At Exit' };
        }
        if (buyInline || buyId) {
            return { hasSnapshot: true, snapId: buyId ? String(buyId).trim().toLowerCase() : null, inlineSnap: buyInline, timingLabel: 'At Buy' };
        }
        return { hasSnapshot: false, snapId: null, inlineSnap: null, timingLabel: null };
    }
    if (sellInline || sellId) {
        return { hasSnapshot: true, snapId: sellId ? String(sellId).trim().toLowerCase() : null, inlineSnap: sellInline, timingLabel: 'At Buy' };
    }
    return { hasSnapshot: false, snapId: null, inlineSnap: null, timingLabel: null };
}

function _ensureFullParmsSnapshotLoaded(snapId) {
    if (!snapId || typeof fetch !== 'function') return;
    const key = String(snapId).trim().toLowerCase();
    if (!key || _dynExitParmsSnapshotCache[key]) return;
    _dynExitParmsSnapshotCache[key] = { status: 'loading', snapshot: null };
    fetch(`/api/parms-snapshot?id=${encodeURIComponent(key)}`, { cache: 'no-store' })
        .then((r) => (r.ok ? r.json() : null))
        .then((data) => {
            if (data && data.status === 'ok' && data.snapshot && typeof data.snapshot === 'object') {
                _dynExitParmsSnapshotCache[key] = { status: 'loaded', snapshot: data.snapshot };
            } else {
                _dynExitParmsSnapshotCache[key] = { status: 'missing', snapshot: null };
            }
            renderDynamicExitRulesModal();
            if (typeof renderContractParmsModal === 'function') renderContractParmsModal();
        })
        .catch(() => {
            _dynExitParmsSnapshotCache[key] = { status: 'missing', snapshot: null };
            if (typeof renderContractParmsModal === 'function') renderContractParmsModal();
        });
}

function _buildExitRulesConfigFromSnapshot(inlineSnap, fullSnap, liveCfg) {
    const iniSec = (fullSnap && fullSnap.sections && typeof fullSnap.sections.option_seller === 'object')
        ? fullSnap.sections.option_seller
        : {};
    const atp = (fullSnap && typeof fullSnap.active_trading_parms === 'object' && fullSnap.active_trading_parms)
        ? fullSnap.active_trading_parms
        : {};
    const inl = (inlineSnap && typeof inlineSnap === 'object') ? inlineSnap : {};

    const pick = (key, fallback) => {
        if (iniSec[key] !== undefined && iniSec[key] !== '') return iniSec[key];
        if (atp[key] !== undefined && atp[key] !== null) return atp[key];
        if (inl[key] !== undefined && inl[key] !== null) return inl[key];
        return fallback;
    };

    const rawForecasts = pick('allowed_forecasts', null);
    let allowedForecasts = liveCfg.allowed_forecasts;
    if (Array.isArray(rawForecasts)) {
        allowedForecasts = rawForecasts.map((s) => String(s).trim()).filter(Boolean);
    } else if (typeof rawForecasts === 'string' && rawForecasts.trim()) {
        allowedForecasts = rawForecasts.split(',').map((s) => s.trim()).filter(Boolean);
    }

    const tiersRaw = String(pick('dynamic_ratchet_tiers', liveCfg.dynamic_ratchet_tiers) ?? '');
    const tiersParsed = _parseRatchetTiersLocal(tiersRaw);

    return {
        parms_snapshot_id: (fullSnap && fullSnap.snapshot_id) || inl.parms_snapshot_id || null,
        profit_target_enabled: _parseIniBool(pick('profit_target_enabled', liveCfg.profit_target_enabled), liveCfg.profit_target_enabled),
        profit_target_pct: _parseIniFloat(pick('profit_target_pct', liveCfg.profit_target_pct), liveCfg.profit_target_pct),
        rsi_high: _parseIniFloat(pick('rsi_high', liveCfg.rsi_high), liveCfg.rsi_high),
        allowed_forecasts: allowedForecasts,
        require_projection_alignment: _parseIniBool(pick('require_projection_alignment', liveCfg.require_projection_alignment), liveCfg.require_projection_alignment),
        take_profit_require_profit: _parseIniBool(pick('take_profit_require_profit', liveCfg.take_profit_require_profit), liveCfg.take_profit_require_profit),
        take_profit_min_pnl_pct: _parseIniFloat(pick('take_profit_min_pnl_pct', liveCfg.take_profit_min_pnl_pct), liveCfg.take_profit_min_pnl_pct),
        trailing_stop_enabled: _parseIniBool(pick('trailing_stop_enabled', liveCfg.trailing_stop_enabled), liveCfg.trailing_stop_enabled),
        trailing_activation_pct: _parseIniFloat(pick('trailing_activation_pct', liveCfg.trailing_activation_pct), liveCfg.trailing_activation_pct),
        trailing_drawdown_pct: _parseIniFloat(pick('trailing_drawdown_pct', liveCfg.trailing_drawdown_pct), liveCfg.trailing_drawdown_pct),
        trailing_require_negative_velocity: _parseIniBool(pick('trailing_require_negative_velocity', liveCfg.trailing_require_negative_velocity), liveCfg.trailing_require_negative_velocity),
        dynamic_rules_mode: _normalizeDynMode(pick('dynamic_rules_mode', liveCfg.dynamic_rules_mode)),
        dynamic_ratchet_tiers: tiersRaw,
        dynamic_ratchet_tiers_parsed: tiersParsed,
        dynamic_breakeven_activation_pct: _parseIniFloat(pick('dynamic_breakeven_activation_pct', liveCfg.dynamic_breakeven_activation_pct), liveCfg.dynamic_breakeven_activation_pct),
        dynamic_breakeven_floor_pct: _parseIniFloat(pick('dynamic_breakeven_floor_pct', liveCfg.dynamic_breakeven_floor_pct), liveCfg.dynamic_breakeven_floor_pct),
        dynamic_min_drawdown_floor_pct: _parseIniFloat(pick('dynamic_min_drawdown_floor_pct', liveCfg.dynamic_min_drawdown_floor_pct), liveCfg.dynamic_min_drawdown_floor_pct),
        dynamic_vol_adapt_enabled: _parseIniBool(pick('dynamic_vol_adapt_enabled', liveCfg.dynamic_vol_adapt_enabled), liveCfg.dynamic_vol_adapt_enabled),
        dynamic_min_samples: _parseIniInt(pick('dynamic_min_samples', liveCfg.dynamic_min_samples), liveCfg.dynamic_min_samples),
        stop_loss_enabled: _parseIniBool(pick('stop_loss_enabled', liveCfg.stop_loss_enabled), liveCfg.stop_loss_enabled),
        stop_loss_pct: _parseIniFloat(pick('stop_loss_pct', liveCfg.stop_loss_pct), liveCfg.stop_loss_pct),
        stop_loss_consecutive_minutes: _parseIniInt(pick('stop_loss_consecutive_minutes', liveCfg.stop_loss_consecutive_minutes), liveCfg.stop_loss_consecutive_minutes),
        stop_loss_require_kinematics: _parseIniBool(pick('stop_loss_require_kinematics', liveCfg.stop_loss_require_kinematics), liveCfg.stop_loss_require_kinematics),
        stop_loss_hard_pct: _parseIniFloat(pick('stop_loss_hard_pct', liveCfg.stop_loss_hard_pct), liveCfg.stop_loss_hard_pct),
        stop_loss_force_market: _parseIniBool(pick('stop_loss_force_market', liveCfg.stop_loss_force_market), liveCfg.stop_loss_force_market),
        min_hold_minutes: _parseIniInt(pick('min_hold_minutes', liveCfg.min_hold_minutes), liveCfg.min_hold_minutes),
        stagnant_exit_enabled: _parseIniBool(pick('stagnant_exit_enabled', liveCfg.stagnant_exit_enabled), liveCfg.stagnant_exit_enabled),
        stagnant_exit_minutes: _parseIniInt(pick('stagnant_exit_minutes', liveCfg.stagnant_exit_minutes), liveCfg.stagnant_exit_minutes),
        stagnant_exit_min_pnl_pct: _parseIniFloat(pick('stagnant_exit_min_pnl_pct', liveCfg.stagnant_exit_min_pnl_pct), liveCfg.stagnant_exit_min_pnl_pct),
        stagnant_exit_max_pnl_pct: _parseIniFloat(pick('stagnant_exit_max_pnl_pct', liveCfg.stagnant_exit_max_pnl_pct), liveCfg.stagnant_exit_max_pnl_pct),
        stagnant_exit_require_nonpositive_velocity: _parseIniBool(pick('stagnant_exit_require_nonpositive_velocity', liveCfg.stagnant_exit_require_nonpositive_velocity), liveCfg.stagnant_exit_require_nonpositive_velocity),
        eod_flatten_enabled: _parseIniBool(pick('eod_flatten_enabled', liveCfg.eod_flatten_enabled), liveCfg.eod_flatten_enabled),
        eod_flatten_time_et: String(pick('eod_flatten_time_et', liveCfg.eod_flatten_time_et) || '15:45'),
        eod_flatten_force_market: _parseIniBool(pick('eod_flatten_force_market', liveCfg.eod_flatten_force_market), liveCfg.eod_flatten_force_market),
        eod_flatten_min_profit_hold_pct: _parseIniFloat(pick('eod_flatten_min_profit_hold_pct', liveCfg.eod_flatten_min_profit_hold_pct), liveCfg.eod_flatten_min_profit_hold_pct),
        fast_pnl_exit_enabled: _parseIniBool(pick('fast_pnl_exit_enabled', liveCfg.fast_pnl_exit_enabled), liveCfg.fast_pnl_exit_enabled),
    };
}

function _diffExitRulesConfigs(tradeCfg, liveCfg) {
    if (!tradeCfg || !liveCfg) return [];
    const keys = [
        'profit_target_enabled', 'profit_target_pct', 'rsi_high',
        'take_profit_require_profit', 'take_profit_min_pnl_pct',
        'trailing_stop_enabled', 'trailing_activation_pct', 'trailing_drawdown_pct',
        'trailing_require_negative_velocity', 'dynamic_rules_mode', 'dynamic_ratchet_tiers',
        'dynamic_breakeven_activation_pct', 'dynamic_vol_adapt_enabled',
        'stop_loss_enabled', 'stop_loss_pct', 'stop_loss_consecutive_minutes',
        'stop_loss_require_kinematics', 'stop_loss_hard_pct', 'stop_loss_force_market',
        'min_hold_minutes', 'stagnant_exit_enabled', 'stagnant_exit_minutes',
        'stagnant_exit_min_pnl_pct', 'stagnant_exit_max_pnl_pct',
        'eod_flatten_enabled', 'eod_flatten_time_et', 'eod_flatten_force_market',
        'eod_flatten_min_profit_hold_pct', 'fast_pnl_exit_enabled',
    ];
    const diffs = [];
    for (const k of keys) {
        const a = tradeCfg[k];
        const b = liveCfg[k];
        const eq = (typeof a === 'number' && typeof b === 'number')
            ? Math.abs(a - b) < 1e-6
            : String(a ?? '') === String(b ?? '');
        if (!eq) {
            diffs.push({ key: k, tradeVal: a, liveVal: b });
        }
    }
    return diffs;
}

function setDynamicExitMapParmsSource(mode) {
    _dynExitMapParmsSource = (mode === 'trade' || mode === 'live') ? mode : 'auto';
    // Switching Parms source should always overlay thresholds on a contract when one is available
    if (_dynExitMapSelectedTarget === '__rules_only__') {
        _dynExitMapSelectedTarget = _dynExitMapLastContractTarget || null;
    }
    _dynExitMapLinkHover = null;
    const body = document.getElementById('dynExitMapBody');
    if (body) delete body.dataset.lastHtml;
    renderDynamicExitRulesModal();
}

function setDynamicExitRatchetPreviewTarget(previewObj) {
    _dynExitRatchetPreviewTarget = (previewObj && typeof previewObj === 'object' && previewObj.val)
        ? previewObj
        : null;
}

function _dynExitSyncBackButton() {
    const btn = document.getElementById('btnDynExitBackToOrigin');
    const lbl = document.getElementById('btnDynExitBackToOriginLabel');
    if (!btn) return;
    if (_dynExitMapReturnState && _dynExitMapReturnState.modalId) {
        if (lbl) lbl.textContent = _dynExitMapReturnState.label || 'Back to Ratchet Chart';
        btn.classList.remove('hidden');
    } else {
        btn.classList.add('hidden');
    }
}

function returnFromDynamicExitRulesModal() {
    const ret = _dynExitMapReturnState ? { ..._dynExitMapReturnState } : null;
    closeDynamicExitRulesModal();
    if (ret && ret.modalId) {
        const originModal = document.getElementById(ret.modalId);
        if (originModal) originModal.classList.remove('hidden');
    }
}

async function openDynamicExitRulesModal(targetKey = null, opts = null) {
    const optObj = (opts && typeof opts === 'object') ? opts : {};
    if (optObj.returnToModalId) {
        _dynExitMapReturnState = {
            modalId: String(optObj.returnToModalId),
            label: String(optObj.returnLabel || 'Back to Ratchet Chart'),
        };
    } else if (!optObj.preserveReturn) {
        _dynExitMapReturnState = null;
    }
    if (!optObj.preservePreview) {
        _dynExitRatchetPreviewTarget = null;
    }
    if (targetKey) {
        _dynExitMapSelectedTarget = targetKey;
        if (targetKey !== '__rules_only__') _dynExitMapLastContractTarget = targetKey;
        _dynExitMapParmsSource = 'auto';
    } else if (_dynExitMapSelectedTarget === '__rules_only__') {
        _dynExitMapSelectedTarget = _dynExitMapLastContractTarget || null;
    }
    _dynExitSyncBackButton();
    const modal = document.getElementById('dynamicExitRulesModal');
    if (!modal) return;
    modal.classList.remove('hidden');
    renderDynamicExitRulesModal();
    await refreshDynamicExitRulesModal();
}

function openDynamicExitRulesFromDrilldown() {
    const data = latestOptionHistory || { open_contracts: [], closed_contracts: [] };
    const { openList, closedList } = _getFilteredDrilldownLists(data);
    if (optionDrilldownMode === 'buyer') {
        const sel = openList.find((c) => c.contract === selectedBuyerContract) || openList[0];
        if (sel && sel.contract) {
            openDynamicExitRulesModal(`open:${sel.contract}`);
            return;
        }
    } else {
        const sel = closedList.find((c) => c.trade_id === selectedSellerTradeId) || closedList[0];
        if (sel && sel.trade_id) {
            openDynamicExitRulesModal(`closed:${sel.trade_id}`);
            return;
        }
    }
    openDynamicExitRulesModal(null);
}

function closeDynamicExitRulesModal() {
    _stopDynExitReplayTimer();
    _resetDynExitReplayState();
    if (typeof closeOhShitConfirmModal === 'function') closeOhShitConfirmModal();
    if (typeof closeClosingRulePopup === 'function') closeClosingRulePopup();
    const modal = document.getElementById('dynamicExitRulesModal');
    if (modal) modal.classList.add('hidden');
    const body = document.getElementById('dynExitMapBody');
    if (body) {
        delete body.dataset.lastHtml;
        delete body.dataset.lastClosedRenderKey;
    }
    _dynExitMapHoverState = null;
    _dynExitMapActiveHoverIdx = null;
    _dynExitMapLinkHover = null;
    _dynExitMapLinkPinned = null;
    _dynExitMapAutoArmed = null;
    _dynExitMapReturnState = null;
    _dynExitRatchetPreviewTarget = null;
    _dynExitSyncBackButton();
    _ohShitTargetContract = null;
}

let _contractParmsTarget = null; // { mode: 'buyer'|'seller', key: string }
let _contractParmsActiveTab = 'rules'; // 'rules' | 'ini'
let _contractParmsLiveSnapId = null;
let _contractParmsLastIniText = '';

function _ensureLiveActiveParmsSnapshotId() {
    if (_contractParmsLiveSnapId) {
        _ensureFullParmsSnapshotLoaded(_contractParmsLiveSnapId);
        return;
    }
    const cfg = _resolveActiveExitRulesConfig();
    if (cfg && cfg.parms_snapshot_id) {
        _contractParmsLiveSnapId = String(cfg.parms_snapshot_id).trim().toLowerCase();
        _ensureFullParmsSnapshotLoaded(_contractParmsLiveSnapId);
        return;
    }
    if (typeof fetch !== 'function' || window._fetchingActiveParmsSnapId) return;
    window._fetchingActiveParmsSnapId = true;
    fetch('/api/parms-snapshot', { cache: 'no-store' })
        .then((r) => (r.ok ? r.json() : null))
        .then((data) => {
            window._fetchingActiveParmsSnapId = false;
            if (data && data.active_snapshot_id) {
                _contractParmsLiveSnapId = String(data.active_snapshot_id).trim().toLowerCase();
                _ensureFullParmsSnapshotLoaded(_contractParmsLiveSnapId);
                renderContractParmsModal();
            }
        })
        .catch(() => {
            window._fetchingActiveParmsSnapId = false;
        });
}

function openContractParmsModal(mode, key) {
    _contractParmsTarget = {
        mode: mode === 'buyer' ? 'buyer' : 'seller',
        key: String(key || ''),
    };
    _contractParmsActiveTab = 'rules';
    const modal = document.getElementById('contractParmsModal');
    if (!modal) return;
    modal.classList.remove('hidden');
    _ensureLiveActiveParmsSnapshotId();
    renderContractParmsModal();
}

function closeContractParmsModal() {
    const modal = document.getElementById('contractParmsModal');
    if (modal) modal.classList.add('hidden');
    _contractParmsTarget = null;
}

function setContractParmsModalTab(tab) {
    _contractParmsActiveTab = tab === 'ini' ? 'ini' : 'rules';
    renderContractParmsModal();
}

function openVisualizeTradesFromParmsModal() {
    if (!_contractParmsTarget) return;
    const isBuyer = _contractParmsTarget.mode === 'buyer';
    const targetVal = `${isBuyer ? 'open' : 'closed'}:${_contractParmsTarget.key}`;
    openDynamicExitRulesModal(targetVal, {
        returnToModalId: 'contractParmsModal',
        returnLabel: 'Back to Parms',
    });
}

function copyContractParmsIni() {
    if (!_contractParmsLastIniText) return;
    const btn = document.getElementById('btnCopyContractParmsIni');
    const markCopied = () => {
        if (!btn) return;
        const orig = btn.textContent;
        btn.textContent = 'Copied!';
        setTimeout(() => { if (btn) btn.textContent = orig; }, 1600);
    };
    if (navigator.clipboard && navigator.clipboard.writeText) {
        navigator.clipboard.writeText(_contractParmsLastIniText).then(markCopied).catch(() => {});
    }
}

function renderContractParmsModal() {
    const modal = document.getElementById('contractParmsModal');
    const body = document.getElementById('contractParmsBody');
    const titleEl = document.getElementById('contractParmsTitle');
    const subEl = document.getElementById('contractParmsSubtitle');
    if (!modal || !body || modal.classList.contains('hidden') || !_contractParmsTarget) return;

    const data = latestOptionHistory || { open_contracts: [], closed_contracts: [] };
    const isClosed = _contractParmsTarget.mode === 'seller';
    const pool = isClosed ? (data.closed_contracts || []) : (data.open_contracts || []);
    const contract = pool.find((c) => {
        if (!c) return false;
        return isClosed
            ? (String(c.trade_id || '') === _contractParmsTarget.key || String(c.contract || '') === _contractParmsTarget.key)
            : (String(c.contract || '') === _contractParmsTarget.key);
    }) || null;

    if (!contract) {
        body.innerHTML = `<div class="text-slate-400 text-center py-8 mono">Contract record not found in current history.</div>`;
        return;
    }

    const liveCfg = _resolveActiveExitRulesConfig();
    const snapMeta = _extractContractParmsSnapshotMeta(contract, isClosed);
    if (snapMeta.hasSnapshot && snapMeta.snapId) {
        _ensureFullParmsSnapshotLoaded(snapMeta.snapId);
    }
    _ensureLiveActiveParmsSnapshotId();

    const tradeSnapEntry = snapMeta.snapId ? _dynExitParmsSnapshotCache[snapMeta.snapId] : null;
    const tradeFullSnap = (tradeSnapEntry && tradeSnapEntry.status === 'loaded') ? tradeSnapEntry.snapshot : null;
    const liveSnapEntry = _contractParmsLiveSnapId ? _dynExitParmsSnapshotCache[_contractParmsLiveSnapId] : null;
    const liveFullSnap = (liveSnapEntry && liveSnapEntry.status === 'loaded') ? liveSnapEntry.snapshot : null;

    const tradeCfg = snapMeta.hasSnapshot
        ? _buildExitRulesConfigFromSnapshot(snapMeta.inlineSnap, tradeFullSnap, liveCfg)
        : liveCfg;

    if (titleEl) {
        titleEl.textContent = `${contract.contract || 'Contract'} — parms.ini Snapshot`;
    }
    if (subEl) {
        subEl.textContent = snapMeta.hasSnapshot
            ? `Recorded ${snapMeta.timingLabel || 'at trade time'}${snapMeta.snapId ? ` (#${snapMeta.snapId})` : ''} · Compared against active live lib/parms.ini`
            : 'Legacy trade without trade-time parms snapshot · Showing active live lib/parms.ini configuration';
    }

    // Build cross-section diffs when both full snapshots are loaded, else fallback to seller exit-rules diff
    const allDiffs = [];
    if (tradeFullSnap && tradeFullSnap.sections && liveFullSnap && liveFullSnap.sections) {
        const secs = Array.from(new Set([...Object.keys(tradeFullSnap.sections), ...Object.keys(liveFullSnap.sections)])).sort();
        for (const sec of secs) {
            const tSec = tradeFullSnap.sections[sec] || {};
            const lSec = liveFullSnap.sections[sec] || {};
            const keys = Array.from(new Set([...Object.keys(tSec), ...Object.keys(lSec)])).sort();
            for (const k of keys) {
                const tv = tSec[k] !== undefined ? String(tSec[k]) : '--';
                const lv = lSec[k] !== undefined ? String(lSec[k]) : '--';
                if (tv !== lv) {
                    allDiffs.push({ section: sec, key: k, tradeVal: tv, liveVal: lv });
                }
            }
        }
    } else if (snapMeta.hasSnapshot) {
        for (const d of _diffExitRulesConfigs(tradeCfg, liveCfg)) {
            allDiffs.push({
                section: 'option_seller',
                key: d.key,
                tradeVal: String(d.tradeVal ?? '--'),
                liveVal: String(d.liveVal ?? '--'),
            });
        }
    }

    const effFullSnap = tradeFullSnap || liveFullSnap;
    const iniText = (effFullSnap && effFullSnap.redacted_ini_text) ? String(effFullSnap.redacted_ini_text) : '';
    _contractParmsLastIniText = iniText;

    const statusBadge = snapMeta.hasSnapshot
        ? `<span class="px-2 py-0.5 rounded bg-amber-500/15 text-amber-200 border border-amber-500/40 font-semibold">${escSvg((snapMeta.timingLabel || 'At-Trade').toUpperCase())}${snapMeta.snapId ? ` #${escSvg(snapMeta.snapId)}` : ''}</span>`
        : `<span class="px-2 py-0.5 rounded bg-slate-800 text-slate-300 border border-slate-700 font-semibold">LIVE FALLBACK (NO SNAPSHOT)</span>`;

    const diffBannerHtml = snapMeta.hasSnapshot
        ? (allDiffs.length > 0
            ? `
                <div class="rounded-xl border border-indigo-500/40 bg-indigo-950/20 overflow-hidden">
                    <div class="px-3.5 py-2 bg-indigo-950/40 border-b border-indigo-500/30 flex items-center justify-between gap-2 mono">
                        <span class="font-bold text-indigo-200">${allDiffs.length} Parameter${allDiffs.length === 1 ? '' : 's'} Changed Since Trade (At-Trade &rarr; Active Live)</span>
                        ${tradeSnapEntry && tradeSnapEntry.status === 'loading' ? '<span class="text-[10px] temp-info-blink">Loading full snapshot...</span>' : ''}
                    </div>
                    <div class="max-h-48 overflow-y-auto">
                        <table class="w-full text-left text-[11px] mono">
                            <thead class="bg-slate-950/60 text-slate-400 border-b border-slate-800/80">
                                <tr>
                                    <th class="px-3 py-1.5">Section &middot; Key</th>
                                    <th class="px-3 py-1.5">At-Trade</th>
                                    <th class="px-3 py-1.5">Active Live</th>
                                </tr>
                            </thead>
                            <tbody class="divide-y divide-slate-800/50">
                                ${allDiffs.map((d) => `
                                    <tr>
                                        <td class="px-3 py-1.5 text-slate-200">[${escSvg(d.section)}] ${escSvg(d.key)}</td>
                                        <td class="px-3 py-1.5 text-amber-300">${escSvg(d.tradeVal)}</td>
                                        <td class="px-3 py-1.5 text-cyan-300">${escSvg(d.liveVal)}</td>
                                    </tr>
                                `).join('')}
                            </tbody>
                        </table>
                    </div>
                </div>
            `
            : `<div class="px-3.5 py-2 rounded-xl border border-emerald-500/35 bg-emerald-950/20 text-emerald-200 mono font-semibold">Matches active live lib/parms.ini cleanly (0 changes).</div>`)
        : '';

    const sellerSection = (effFullSnap && effFullSnap.sections && effFullSnap.sections.option_seller) || null;
    const buyerSection = (effFullSnap && effFullSnap.sections && effFullSnap.sections.option_buyer) || null;
    const renderKeyTable = (title, obj) => {
        const entries = Object.entries(obj || {}).sort((a, b) => String(a[0]).localeCompare(String(b[0])));
        if (!entries.length) return '';
        return `
            <div class="rounded-xl border border-slate-800 bg-slate-950/60 overflow-hidden">
                <div class="px-3.5 py-2 bg-slate-950/90 border-b border-slate-800 text-[11px] font-bold text-slate-200 mono">${escSvg(title)}</div>
                <div class="divide-y divide-slate-800/50 max-h-64 overflow-y-auto mono text-[11px]">
                    ${entries.map(([k, v]) => `
                        <div class="px-3.5 py-1.5 flex items-center justify-between gap-4">
                            <span class="text-slate-400 truncate">${escSvg(k)}</span>
                            <span class="text-slate-100 font-semibold text-right break-all">${escSvg(String(v ?? ''))}</span>
                        </div>
                    `).join('')}
                </div>
            </div>
        `;
    };

    const rulesTabHtml = (sellerSection || buyerSection)
        ? `<div class="grid grid-cols-1 md:grid-cols-2 gap-3">${renderKeyTable('[option_seller]', sellerSection)}${renderKeyTable('[option_buyer]', buyerSection)}</div>`
        : renderKeyTable('[option_seller] (Active Rules)', tradeCfg);

    const iniTabHtml = iniText
        ? `
            <div class="rounded-xl border border-slate-800 bg-slate-950/80 overflow-hidden">
                <div class="px-3.5 py-2 bg-slate-950 border-b border-slate-800 flex items-center justify-between gap-2 mono text-[11px]">
                    <span class="text-slate-300">Redacted Snapshot ${effFullSnap && effFullSnap.snapshot_id ? `(#${escSvg(effFullSnap.snapshot_id)})` : ''}</span>
                    <button id="btnCopyContractParmsIni" type="button" onclick="copyContractParmsIni()" class="px-2 py-0.5 rounded bg-cyan-500/15 hover:bg-cyan-500/30 text-cyan-300 border border-cyan-500/35 text-[10px] font-semibold mono transition whitespace-nowrap cursor-pointer">Copy .ini</button>
                </div>
                <pre class="p-3.5 text-[11px] mono text-slate-200 overflow-x-auto max-h-[45vh] leading-relaxed">${escSvg(iniText)}</pre>
            </div>
        `
        : `<div class="text-center py-8 mono ${tradeSnapEntry && tradeSnapEntry.status === 'loading' ? 'temp-info-blink' : 'text-slate-400'}">${tradeSnapEntry && tradeSnapEntry.status === 'loading' ? 'Loading full redacted parms.ini...' : 'Full redacted parms.ini file is unavailable for this contract.'}</div>`;

    body.innerHTML = `
        <div class="flex flex-wrap items-center justify-between gap-2 px-3.5 py-2.5 rounded-xl bg-slate-950/75 border border-slate-800 mono text-[11px]">
            <div class="flex flex-wrap items-center gap-2">
                <span class="font-bold text-white">${escSvg(contract.contract || '--')}</span>
                <span class="px-1.5 py-0.5 rounded ${isClosed ? 'bg-amber-500/15 text-amber-300 border border-amber-500/35' : 'bg-emerald-500/15 text-emerald-300 border border-emerald-500/35'} font-semibold">${isClosed ? 'CLOSED' : 'OPEN'}</span>
                ${statusBadge}
            </div>
            <div class="inline-flex rounded-lg bg-slate-900 p-0.5 border border-slate-800 text-[10.5px] font-semibold">
                <button type="button" onclick="setContractParmsModalTab('rules')" class="px-2.5 py-1 rounded-md transition cursor-pointer ${_contractParmsActiveTab !== 'ini' ? 'bg-cyan-600 text-white' : 'text-slate-400 hover:text-white'}">Key Trading Rules</button>
                <button type="button" onclick="setContractParmsModalTab('ini')" class="px-2.5 py-1 rounded-md transition cursor-pointer ${_contractParmsActiveTab === 'ini' ? 'bg-cyan-600 text-white' : 'text-slate-400 hover:text-white'}">Full Redacted parms.ini</button>
            </div>
        </div>
        ${diffBannerHtml}
        ${_contractParmsActiveTab === 'ini' ? iniTabHtml : rulesTabHtml}
    `;
}

function _stopDynExitReplayTimer() {
    if (_dynExitReplay.timer) {
        clearInterval(_dynExitReplay.timer);
        _dynExitReplay.timer = null;
    }
    _dynExitReplay.playing = false;
}

function _resetDynExitReplayState() {
    _stopDynExitReplayTimer();
    _dynExitReplay.active = false;
    _dynExitReplay.idx = null;
    _dynExitReplay.lastTsMs = null;
}

function selectDynamicExitMapTarget(val) {
    _dynExitMapSelectedTarget = val || '__rules_only__';
    if (_dynExitMapSelectedTarget !== '__rules_only__') {
        _dynExitMapLastContractTarget = _dynExitMapSelectedTarget;
    }
    _resetDynExitReplayState();
    _dynExitReplay.targetVal = _dynExitMapSelectedTarget;
    _dynExitMapParmsSource = 'auto';
    _dynExitMapWindowMin = 0;
    _dynExitMapActiveHoverIdx = null;
    _dynExitMapLinkHover = null;
    _dynExitMapLinkPinned = null;
    _dynExitMapAutoArmed = null;
    const body = document.getElementById('dynExitMapBody');
    if (body) {
        delete body.dataset.lastHtml;
        delete body.dataset.lastClosedRenderKey;
    }
    renderDynamicExitRulesModal();
}

function setDynamicExitMapResolution(mode) {
    const req = mode === '5s' ? '5s' : '1m';
    const opts = _buildDynExitTargetOptions();
    const activeOpt = _resolveDynExitOption(opts, _dynExitMapSelectedTarget);
    const selObj = activeOpt ? activeOpt.item : null;
    const fastLen = (selObj && Array.isArray(selObj.fast_history)) ? selObj.fast_history.length : 0;
    const next = (req === '5s' && selObj && fastLen < 2) ? '1m' : req;
    if (_dynExitMapResolution === next) return;
    if (_dynExitReplay.active && _dynExitMapHoverState && _dynExitMapHoverState.points.length) {
        const curPt = _dynExitMapHoverState.points[Math.max(0, Math.min(_dynExitMapHoverState.points.length - 1, Number(_dynExitReplay.idx ?? 0)))];
        const parsedMs = curPt && curPt.tsIso ? Date.parse(curPt.tsIso) : NaN;
        if (Number.isFinite(parsedMs)) _dynExitReplay.lastTsMs = parsedMs;
    }
    _dynExitMapResolution = next;
    if (next === '1m') _dynExitMapWindowMin = 0;
    _dynExitMapActiveHoverIdx = null;
    const body = document.getElementById('dynExitMapBody');
    if (body) {
        delete body.dataset.lastHtml;
        delete body.dataset.lastClosedRenderKey;
    }
    renderDynamicExitRulesModal();
}

function setDynamicExitMapWindow(mins) {
    const next = [0, 5, 15].includes(Number(mins)) ? Number(mins) : 0;
    if (_dynExitMapWindowMin === next) return;
    _dynExitMapWindowMin = next;
    if (_dynExitReplay.active && next > 0) {
        _resetDynExitReplayState();
    }
    _dynExitMapActiveHoverIdx = null;
    const body = document.getElementById('dynExitMapBody');
    if (body) {
        delete body.dataset.lastHtml;
        delete body.dataset.lastClosedRenderKey;
    }
    renderDynamicExitRulesModal();
}

async function refreshDynamicExitRulesModal() {
    try {
        const [stRes, histRes] = await Promise.all([
            fetch('/cli/status', { cache: 'no-store' }).then((r) => (r.ok ? r.json() : null)).catch(() => null),
            fetch('/api/option-history', { cache: 'no-store' }).then((r) => (r.ok ? r.json() : null)).catch(() => null),
        ]);
        if (stRes && stRes.metrics && stRes.metrics.option_seller) {
            latestOptionSellerStatus = stRes.metrics.option_seller;
        }
        if (histRes && histRes.status === 'ok') {
            latestOptionHistory = histRes;
        }
    } catch (e) {
        console.warn('refreshDynamicExitRulesModal error:', e);
    }
    renderDynamicExitRulesModal();
}

function _spreadDynBadgeYs(items, minY, maxY, minGap) {
    if (!items.length) return [];
    const sorted = items.map((it, idx) => ({ ...it, _origIdx: idx, boxY: it.lineY }))
        .sort((a, b) => a.lineY - b.lineY);
    for (let i = 1; i < sorted.length; i++) {
        if (sorted[i].boxY - sorted[i - 1].boxY < minGap) {
            sorted[i].boxY = sorted[i - 1].boxY + minGap;
        }
    }
    const overflow = sorted[sorted.length - 1].boxY - maxY;
    if (overflow > 0) {
        sorted[sorted.length - 1].boxY = maxY;
        for (let i = sorted.length - 2; i >= 0; i--) {
            if (sorted[i + 1].boxY - sorted[i].boxY < minGap) {
                sorted[i].boxY = sorted[i + 1].boxY - minGap;
            }
        }
    }
    if (sorted[0].boxY < minY) {
        const shift = minY - sorted[0].boxY;
        sorted[0].boxY = minY;
        for (let i = 1; i < sorted.length; i++) {
            if (sorted[i].boxY < sorted[i - 1].boxY + minGap) {
                sorted[i].boxY = Math.min(maxY, sorted[i - 1].boxY + minGap);
            } else if (shift > 0 && sorted[i].boxY - sorted[i - 1].boxY < minGap) {
                sorted[i].boxY = sorted[i - 1].boxY + minGap;
            }
        }
    }
    return sorted;
}

function _dynExitStarPoints(cx, cy, outerR = 6.8, innerR = 2.9) {
    if (typeof svgStarPoints === 'function') {
        return svgStarPoints(cx, cy, outerR, innerR);
    }
    const pts = [];
    for (let i = 0; i < 10; i++) {
        const r = i % 2 === 0 ? outerR : innerR;
        const angle = (-Math.PI / 2) + (i * Math.PI / 5);
        pts.push(`${(cx + r * Math.cos(angle)).toFixed(1)},${(cy + r * Math.sin(angle)).toFixed(1)}`);
    }
    return pts.join(' ');
}

function _etClockFromIso(isoStr) {
    if (!isoStr) return { weekday: '', hhmm: '' };
    const ms = Date.parse(isoStr);
    if (!Number.isFinite(ms)) return { weekday: '', hhmm: '' };
    try {
        const parts = new Intl.DateTimeFormat('en-US', {
            timeZone: 'America/New_York',
            weekday: 'short',
            hour: '2-digit',
            minute: '2-digit',
            hour12: false,
        }).formatToParts(new Date(ms));
        let wd = '';
        let hh = '00';
        let mm = '00';
        for (const p of parts) {
            if (p.type === 'weekday') wd = p.value;
            else if (p.type === 'hour') hh = (p.value === '24') ? '00' : p.value;
            else if (p.type === 'minute') mm = p.value;
        }
        return { weekday: wd, hhmm: `${hh}:${mm}` };
    } catch (_) {
        return { weekday: '', hhmm: '' };
    }
}

function _computeDynExitReplayStates(holdPts, cfg, isClosed, selectedContract) {
    if (!Array.isArray(holdPts) || !holdPts.length || !cfg) return [];
    const dynActive = cfg.dynamic_rules_mode === 'view_and_act' || cfg.dynamic_rules_mode === 'view_only';
    const tiers = cfg.dynamic_ratchet_tiers_parsed || [];
    const lowestTierPk = tiers.length ? tiers[0][0] : cfg.trailing_activation_pct;
    const effTsAct = (dynActive && tiers.length)
        ? (cfg.trailing_activation_pct > 0 ? Math.min(cfg.trailing_activation_pct, lowestTierPk) : lowestTierPk)
        : cfg.trailing_activation_pct;
    const floorMinDd = cfg.dynamic_min_drawdown_floor_pct || 1.5;

    let committedSlStreak = 0;
    let prevMinKey = null;
    let prevMinInGrace = true;
    let prevMinPnl = 0;
    const exitReasonLower = String((selectedContract && selectedContract.reason) || '').toLowerCase();

    return holdPts.map((pt, idx) => {
        const curPnl = pt.pnlPct;
        const peakPnl = pt.peakPct;
        const ddPct = pt.ddPct;
        const holdMin = pt.holdMin;
        const inGrace = Boolean(cfg.stop_loss_enabled && cfg.min_hold_minutes > 0 && holdMin < cfg.min_hold_minutes);

        const minKey = pt.tsIso ? String(pt.tsIso).slice(0, 16) : String(Math.floor(holdMin));
        if (prevMinKey !== null && minKey !== prevMinKey) {
            if (!prevMinInGrace && cfg.stop_loss_enabled && cfg.stop_loss_pct > 0 && prevMinPnl < -cfg.stop_loss_pct) {
                committedSlStreak += 1;
            } else {
                committedSlStreak = 0;
            }
        }
        prevMinKey = minKey;
        prevMinInGrace = inGrace;
        prevMinPnl = curPnl;

        // Tier 0: EOD Flatten (Fridays only ET)
        let t0Trig = false;
        let t0Badge = cfg.eod_flatten_enabled ? 'WATCH' : 'OFF';
        let t0Note = '';
        if (cfg.eod_flatten_enabled) {
            const et = _etClockFromIso(pt.tsIso);
            const pastTime = Boolean(et.weekday === 'Fri' && et.hhmm && et.hhmm >= String(cfg.eod_flatten_time_et || '15:45'));
            const profitHoldBlocked = Boolean(cfg.eod_flatten_min_profit_hold_pct > 0 && curPnl >= cfg.eod_flatten_min_profit_hold_pct);
            t0Trig = Boolean(pastTime && !profitHoldBlocked);
            if (t0Trig) {
                t0Badge = 'TRIGGERED';
                t0Note = `Fri ${et.hhmm} ET >= ${cfg.eod_flatten_time_et}`;
            } else if (pastTime && profitHoldBlocked) {
                t0Badge = 'HELD';
                t0Note = `Profit +${curPnl.toFixed(1)}% >= hold floor`;
            } else if (et.hhmm) {
                t0Note = `${et.weekday || ''} ${et.hhmm} ET (Fri ${cfg.eod_flatten_time_et})`;
            }
        }

        // Tier 1: Fixed Profit Target
        const ptEnabled = Boolean(cfg.profit_target_enabled && cfg.profit_target_pct > 0);
        const t1Trig = Boolean(ptEnabled && curPnl >= cfg.profit_target_pct);
        const t1Badge = !ptEnabled ? 'OFF' : (t1Trig ? 'TRIGGERED' : 'WATCH');
        const t1Note = !ptEnabled
            ? 'Profit Target disabled'
            : (t1Trig
                ? `P/L ${curPnl >= 0 ? '+' : ''}${curPnl.toFixed(2)}% >= +${cfg.profit_target_pct.toFixed(1)}%`
                : `Gap: ${(cfg.profit_target_pct - curPnl).toFixed(2)}% below +${cfg.profit_target_pct.toFixed(1)}%`);

        // Tier 2: RSI Overbought (1m + RSI; reflect final exit if matched)
        const isFinalExit = Boolean(isClosed && idx === holdPts.length - 1);
        const t2ActualHit = Boolean(isFinalExit && (exitReasonLower.includes('rsi') || exitReasonLower.includes('take_profit')));
        const t2Badge = t2ActualHit ? 'EXITED' : '1m+RSI';
        const t2Note = t2ActualHit
            ? `Closed by RSI take-profit (${selectedContract.reason})`
            : `Needs RSI >= ${cfg.rsi_high.toFixed(1)} + bearish 1m forecast`;

        // Tier 3a: Dynamic Ratchet & Static Trailing Stop
        let activeTier = null;
        let baseDd = cfg.trailing_drawdown_pct;
        if (dynActive && tiers.length) {
            for (let t = 0; t < tiers.length; t++) {
                if (peakPnl >= tiers[t][0]) {
                    activeTier = tiers[t];
                    baseDd = Math.max(floorMinDd, tiers[t][1]);
                }
            }
        }
        const ratchetArmed = Boolean(cfg.trailing_stop_enabled && baseDd > 0 && peakPnl >= effTsAct);
        const ratchetStopPct = ratchetArmed ? (((1 + peakPnl / 100) * (1 - baseDd / 100) - 1) * 100) : null;
        const ratchetTrig = Boolean(ratchetArmed && ddPct > baseDd);
        let t3aBadge = 'OFF';
        let t3aNote = '';
        if (cfg.trailing_stop_enabled) {
            if (ratchetTrig) {
                t3aBadge = 'TRIGGERED';
                t3aNote = `${activeTier ? `Ratchet +${activeTier[0]}%` : 'Static TS'} breached: DD ${ddPct.toFixed(2)}% > ${baseDd.toFixed(1)}% (Stop ${ratchetStopPct >= 0 ? '+' : ''}${ratchetStopPct.toFixed(2)}%)`;
            } else if (ratchetArmed) {
                t3aBadge = activeTier ? `RATCHET +${activeTier[0]}%` : 'TS ARMED';
                const floorTxt = ratchetStopPct !== null ? `${ratchetStopPct >= 0 ? '+' : ''}${ratchetStopPct.toFixed(2)}%` : '--';
                t3aNote = `Stop ${floorTxt} · Pk ${peakPnl >= 0 ? '+' : ''}${peakPnl.toFixed(2)}% · DD ${ddPct.toFixed(2)}/${baseDd.toFixed(1)}%`;
            } else {
                t3aBadge = 'UNARMED';
                t3aNote = `Peak ${peakPnl >= 0 ? '+' : ''}${peakPnl.toFixed(2)}% < +${effTsAct.toFixed(1)}% arm`;
            }
        } else {
            t3aNote = 'Trailing Stop disabled';
        }

        // Tier 3b: Dynamic Break-Even Floor
        const beEnabled = Boolean(cfg.trailing_stop_enabled && dynActive && cfg.dynamic_breakeven_activation_pct > 0);
        const beArmed = Boolean(beEnabled && peakPnl >= cfg.dynamic_breakeven_activation_pct);
        const beFloorPct = beArmed ? cfg.dynamic_breakeven_floor_pct : null;
        const beTrig = Boolean(beArmed && curPnl <= cfg.dynamic_breakeven_floor_pct);
        let t3bBadge = 'OFF';
        let t3bNote = '';
        if (beEnabled) {
            if (beTrig) {
                t3bBadge = 'TRIGGERED';
                t3bNote = `Break-Even breached: P/L ${curPnl >= 0 ? '+' : ''}${curPnl.toFixed(2)}% <= +${cfg.dynamic_breakeven_floor_pct.toFixed(1)}%`;
            } else if (beArmed) {
                t3bBadge = 'BE ARMED';
                t3bNote = `Floor +${cfg.dynamic_breakeven_floor_pct.toFixed(1)}% armed (Pk ${peakPnl >= 0 ? '+' : ''}${peakPnl.toFixed(2)}% >= +${cfg.dynamic_breakeven_activation_pct.toFixed(1)}%)`;
            } else {
                t3bBadge = 'UNARMED';
                t3bNote = `Peak ${peakPnl >= 0 ? '+' : ''}${peakPnl.toFixed(2)}% < +${cfg.dynamic_breakeven_activation_pct.toFixed(1)}% BE arm`;
            }
        } else {
            t3bNote = !cfg.trailing_stop_enabled ? 'Trailing Stop disabled' : (!dynActive ? `dynamic_rules_mode=${cfg.dynamic_rules_mode}` : 'Break-Even disabled');
        }

        let activeFloorPct = null;
        if (ratchetStopPct !== null && beFloorPct !== null) {
            activeFloorPct = Math.max(ratchetStopPct, beFloorPct);
        } else if (ratchetStopPct !== null) {
            activeFloorPct = ratchetStopPct;
        } else if (beFloorPct !== null) {
            activeFloorPct = beFloorPct;
        }
        const t3Trig = Boolean(ratchetTrig || beTrig);

        // Tier 4a: Hard Emergency Stop-Loss
        const hardEn = Boolean(cfg.stop_loss_enabled && cfg.stop_loss_hard_pct > 0);
        const t4aTrig = Boolean(hardEn && !inGrace && curPnl < -cfg.stop_loss_hard_pct);
        let t4aBadge = !hardEn ? 'OFF' : (inGrace ? 'GRACE' : (t4aTrig ? 'TRIGGERED' : 'WATCH'));
        const t4aNote = !hardEn
            ? 'Hard Stop-Loss disabled'
            : (inGrace
                ? `Hold ${holdMin.toFixed(1)}m < ${cfg.min_hold_minutes}m grace`
                : (t4aTrig
                    ? `P/L ${curPnl.toFixed(2)}% < -${cfg.stop_loss_hard_pct.toFixed(1)}%`
                    : `Buffer ${(curPnl + cfg.stop_loss_hard_pct).toFixed(2)}% above -${cfg.stop_loss_hard_pct.toFixed(1)}%`));

        // Tier 4b: Soft Stop-Loss
        const softEn = Boolean(cfg.stop_loss_enabled && cfg.stop_loss_pct > 0);
        const curSoftBreach = Boolean(softEn && !inGrace && curPnl < -cfg.stop_loss_pct);
        const effSoftStreak = inGrace ? 0 : (curSoftBreach ? (committedSlStreak + 1) : committedSlStreak);
        const reqMins = Math.max(1, Number(cfg.stop_loss_consecutive_minutes || 1));
        const t4bTrig = Boolean(softEn && !inGrace && effSoftStreak >= reqMins && curSoftBreach);
        let t4bBadge = !softEn ? 'OFF' : (inGrace ? 'GRACE' : (t4bTrig ? 'TRIGGERED' : (curSoftBreach ? `STREAK ${effSoftStreak}/${reqMins}m` : 'WATCH')));
        const t4bNote = !softEn
            ? 'Soft Stop-Loss disabled'
            : (inGrace
                ? `Grace active until ${cfg.min_hold_minutes}m`
                : (curSoftBreach
                    ? `Below -${cfg.stop_loss_pct.toFixed(1)}% (${effSoftStreak}/${reqMins}m streak)`
                    : `Streak ${effSoftStreak}/${reqMins}m above -${cfg.stop_loss_pct.toFixed(1)}%`));

        // Tier 5: Stagnant Time-Stop
        const stagEn = Boolean(cfg.stagnant_exit_enabled);
        const inStagBand = Boolean(curPnl >= cfg.stagnant_exit_min_pnl_pct && curPnl <= cfg.stagnant_exit_max_pnl_pct);
        const t5Trig = Boolean(stagEn && holdMin >= cfg.stagnant_exit_minutes && inStagBand);
        const t5Badge = !stagEn ? 'OFF' : (t5Trig ? 'TRIGGERED' : 'WATCH');
        const t5Note = !stagEn
            ? 'Stagnant exit disabled'
            : `Hold ${Math.floor(holdMin)}/${cfg.stagnant_exit_minutes}m · ${inStagBand ? 'in band' : 'outside band'}`;

        // Evaluation Priority Winner (Top wins first)
        let winnerTier = null;
        let winnerLabel = '';
        if (t0Trig) { winnerTier = 'tier0'; winnerLabel = 'Tier 0 EOD'; }
        else if (t1Trig) { winnerTier = 'tier1'; winnerLabel = 'Tier 1 Profit Target'; }
        else if (t2ActualHit) { winnerTier = 'tier2'; winnerLabel = 'Tier 2 RSI Exit'; }
        else if (ratchetTrig) { winnerTier = 'tier3a'; winnerLabel = 'Tier 3a Ratchet'; }
        else if (beTrig) { winnerTier = 'tier3b'; winnerLabel = 'Tier 3b Break-Even'; }
        else if (t4aTrig) { winnerTier = 'tier4a'; winnerLabel = 'Tier 4a Hard SL'; }
        else if (t4bTrig) { winnerTier = 'tier4b'; winnerLabel = 'Tier 4b Soft SL'; }
        else if (t5Trig) { winnerTier = 'tier5'; winnerLabel = 'Tier 5 Stagnant'; }

        return {
            idx,
            ratchetArmed,
            beArmed,
            activeFloorPct,
            activeFloorLabel: activeFloorPct !== null
                ? `${ratchetStopPct !== null && (beFloorPct === null || ratchetStopPct >= beFloorPct) ? (activeTier ? `RATCHET +${activeTier[0]}%` : 'TS FLOOR') : 'BE FLOOR'} ${activeFloorPct >= 0 ? '+' : ''}${activeFloorPct.toFixed(2)}%`
                : '',
            winnerTier,
            winnerLabel,
            tiers: {
                tier0: { state: t0Trig ? 'trig' : (cfg.eod_flatten_enabled ? 'watch' : 'off'), badge: t0Badge, note: t0Note },
                tier1: { state: t1Trig ? 'trig' : (ptEnabled ? 'watch' : 'off'), badge: t1Badge, note: t1Note },
                tier2: { state: t2ActualHit ? 'trig' : 'watch', badge: t2Badge, note: t2Note },
                tier3a: { state: ratchetTrig ? 'trig' : (ratchetArmed ? 'armed' : (cfg.trailing_stop_enabled ? 'watch' : 'off')), badge: t3aBadge, note: t3aNote },
                tier3b: { state: beTrig ? 'trig' : (beArmed ? 'armed' : (beEnabled ? 'watch' : 'off')), badge: t3bBadge, note: t3bNote },
                tier4a: { state: t4aTrig ? 'trig' : (inGrace ? 'grace' : (hardEn ? 'watch' : 'off')), badge: t4aBadge, note: t4aNote },
                tier4b: { state: t4bTrig ? 'trig' : (inGrace ? 'grace' : (curSoftBreach ? 'armed' : (softEn ? 'watch' : 'off'))), badge: t4bBadge, note: t4bNote },
                tier5: { state: t5Trig ? 'trig' : (stagEn ? 'watch' : 'off'), badge: t5Badge, note: t5Note },
            },
        };
    });
}

function _buildDynamicExitRulesChartSvg(cfg, selectedContract, isClosed, liveDyn, footerSourceLabel) {
    const W = 900;
    const H = 610;
    const PX0 = 58;
    const PX1 = 886;
    const PLOT_X_MAX = 416; // Left half holds live contract minute-by-minute curve
    const BADGE_X = 450;    // Right half holds collision-free threshold parameter tags
    const BADGE_W = PX1 - BADGE_X - 4;
    const PY_TOP = 26;
    const PY_BOT = 562;

    const dynMode = cfg.dynamic_rules_mode;
    const dynActive = dynMode === 'view_and_act' || dynMode === 'view_only';
    const tiers = cfg.dynamic_ratchet_tiers_parsed || [];
    const lowestTierPk = tiers.length ? tiers[0][0] : cfg.trailing_activation_pct;
    const effTsAct = (dynActive && tiers.length)
        ? (cfg.trailing_activation_pct > 0 ? Math.min(cfg.trailing_activation_pct, lowestTierPk) : lowestTierPk)
        : cfg.trailing_activation_pct;
    const ptBlocksDynamic = Boolean(
        cfg.profit_target_enabled && cfg.profit_target_pct > 0 && (
            (dynActive && effTsAct > 0 && cfg.profit_target_pct <= effTsAct)
            || (dynActive && cfg.dynamic_breakeven_activation_pct > 0 && cfg.profit_target_pct <= cfg.dynamic_breakeven_activation_pct)
            || (cfg.trailing_stop_enabled && cfg.trailing_activation_pct > 0 && cfg.profit_target_pct <= cfg.trailing_activation_pct)
        )
    );

    // Extract hold points (1m bars or 5s live ticks) for selected contract
    const barPts = (selectedContract && Array.isArray(selectedContract.history)) ? selectedContract.history : [];
    const fastPts = (selectedContract && Array.isArray(selectedContract.fast_history)) ? selectedContract.fast_history : [];
    const hasReplayable5s = fastPts.length >= 2;
    const want5s = _dynExitMapResolution === '5s';
    let effResolution = '1m';
    let rawPts = barPts.map((p) => ({ ...p, _isFastTick: false }));
    if (want5s) {
        if (hasReplayable5s) {
            effResolution = '5s';
            let firstFastMs = NaN;
            for (let i = 0; i < fastPts.length; i++) {
                const ms = Date.parse(fastPts[i].timestamp || fastPts[i].minute_utc || '');
                if (Number.isFinite(ms) && (!Number.isFinite(firstFastMs) || ms < firstFastMs)) firstFastMs = ms;
            }
            const prefixBars = Number.isFinite(firstFastMs)
                ? barPts.filter((p) => {
                    const ms = Date.parse(p.timestamp || p.minute_utc || '');
                    return Number.isFinite(ms) && ms < firstFastMs - 1500;
                }).map((p) => ({ ...p, _isFastTick: false }))
                : [];
            const taggedFast = fastPts.map((p) => ({ ...p, _isFastTick: true }));
            rawPts = [...prefixBars, ...taggedFast].sort((a, b) => {
                const ta = Date.parse(a.timestamp || a.minute_utc || '') || 0;
                const tb = Date.parse(b.timestamp || b.minute_utc || '') || 0;
                return ta - tb;
            });
        } else {
            effResolution = '1m_fallback';
            rawPts = barPts.map((p) => ({ ...p, _isFastTick: false }));
        }
    }
    const rawBuyMs = selectedContract && selectedContract.purchased_at_utc ? Date.parse(selectedContract.purchased_at_utc) : NaN;
    const sellMs = (isClosed && selectedContract && selectedContract.sold_at_utc) ? Date.parse(selectedContract.sold_at_utc) : NaN;
    let firstPtMs = NaN;
    for (let i = 0; i < rawPts.length; i++) {
        const ms = Date.parse(rawPts[i].timestamp || rawPts[i].minute_utc || '');
        if (Number.isFinite(ms) && (!Number.isFinite(firstPtMs) || ms < firstPtMs)) firstPtMs = ms;
    }
    // Use the earliest known timestamp so pre-restart/reconciled bars never clamp into a 0m vertical stack
    const effBuyMs = (Number.isFinite(rawBuyMs) && Number.isFinite(firstPtMs))
        ? Math.min(rawBuyMs, firstPtMs)
        : (Number.isFinite(rawBuyMs) ? rawBuyMs : firstPtMs);
    const holdPts = [];
    let runningPeak = null;
    for (let i = 0; i < rawPts.length; i++) {
        const p = rawPts[i];
        const pnlP = safeNum(p.pnl_pct);
        if (pnlP === null) continue;
        const tsIso = p.timestamp || p.minute_utc || '';
        const tsMs = Date.parse(tsIso);
        const holdM = Number.isFinite(effBuyMs) && Number.isFinite(tsMs)
            ? Math.max(0, (tsMs - effBuyMs) / 60000)
            : i;
        if (runningPeak === null || pnlP > runningPeak) runningPeak = pnlP;
        const pf = 1 + runningPeak / 100;
        const cf = 1 + pnlP / 100;
        const dd = (pf > 0 && cf < pf) ? ((pf - cf) / pf) * 100 : 0;
        holdPts.push({
            idx: holdPts.length,
            holdMin: holdM,
            pnlPct: pnlP,
            pnlDollars: safeNum(p.pnl_dollars),
            price: safeNum(p.price),
            stockPrice: safeNum(p.stock_price),
            tsIso,
            source: String(p.source || ''),
            isFastTick: Boolean(p._isFastTick),
            peakPct: runningPeak,
            ddPct: dd,
        });
    }
    const tsSpanM = (Number.isFinite(sellMs) && Number.isFinite(effBuyMs) && sellMs > effBuyMs)
        ? (sellMs - effBuyMs) / 60000
        : 0;
    const reportedHoldM = selectedContract ? (safeNum(selectedContract.hold_minutes) ?? 0) : 0;
    const bestKnownHoldM = Math.max(tsSpanM, reportedHoldM);
    if (
        isClosed
        && holdPts.length >= 2
        && (holdPts[holdPts.length - 1].holdMin - holdPts[0].holdMin) <= 0.01
        && bestKnownHoldM > 0.01
    ) {
        const denom = Math.max(1, holdPts.length - 1);
        for (let i = 0; i < holdPts.length; i++) {
            holdPts[i].holdMin = (i / denom) * bestKnownHoldM;
        }
    }

    // Determine Y domain cleanly covering all active thresholds & contract bars
    const yVals = [0, 5, -5];
    if (cfg.profit_target_enabled && cfg.profit_target_pct > 0) yVals.push(cfg.profit_target_pct);
    if (cfg.take_profit_require_profit && cfg.take_profit_min_pnl_pct > 0) yVals.push(cfg.take_profit_min_pnl_pct);
    if (cfg.trailing_stop_enabled && cfg.trailing_activation_pct > 0) yVals.push(cfg.trailing_activation_pct);
    if (dynActive) {
        tiers.forEach((t) => yVals.push(t[0]));
        if (cfg.dynamic_breakeven_activation_pct > 0) {
            yVals.push(cfg.dynamic_breakeven_activation_pct, cfg.dynamic_breakeven_floor_pct);
        }
    }
    if (cfg.stop_loss_enabled) {
        if (cfg.stop_loss_pct > 0) yVals.push(-cfg.stop_loss_pct);
        if (cfg.stop_loss_hard_pct > 0) yVals.push(-cfg.stop_loss_hard_pct);
    }
    if (cfg.stagnant_exit_enabled) {
        yVals.push(cfg.stagnant_exit_min_pnl_pct, cfg.stagnant_exit_max_pnl_pct);
    }
    holdPts.forEach((pt) => yVals.push(pt.pnlPct));
    if (liveDyn && safeNum(liveDyn.pnl_pct) !== null) yVals.push(safeNum(liveDyn.pnl_pct));
    if (liveDyn && safeNum(liveDyn.peak_pnl_pct) !== null) yVals.push(safeNum(liveDyn.peak_pnl_pct));

    const yMax = Math.max(...yVals) + 2.2;
    const yMin = Math.min(...yVals) - 2.0;
    const ySpan = Math.max(10, yMax - yMin);
    const yOf = (pct) => PY_TOP + ((yMax - pct) / ySpan) * (PY_BOT - PY_TOP);

    // Determine X domain for contract trajectory (minHoldX .. maxHoldM)
    const effLastHoldM = holdPts.length ? Math.max(holdPts[holdPts.length - 1].holdMin, bestKnownHoldM) : bestKnownHoldM;
    const maxHoldM = holdPts.length
        ? Math.max(cfg.min_hold_minutes + 5, effLastHoldM, 15)
        : Math.max(cfg.stagnant_exit_enabled ? cfg.stagnant_exit_minutes + 10 : 30, cfg.min_hold_minutes + 10);
    const minHoldX = (
        effResolution === '5s'
        && _dynExitMapWindowMin > 0
        && maxHoldM > (_dynExitMapWindowMin + 1)
    ) ? Math.max(0, maxHoldM - _dynExitMapWindowMin) : 0;
    const xSpanM = Math.max(0.25, maxHoldM - minHoldX);
    const xOfMin = (m) => PX0 + 8 + ((Math.min(maxHoldM, Math.max(minHoldX, m)) - minHoldX) / xSpanM) * (PLOT_X_MAX - PX0 - 18);

    const els = [];
    // Plot frame
    els.push(`<rect x="${PX0}" y="${PY_TOP}" width="${PX1 - PX0}" height="${PY_BOT - PY_TOP}" rx="6" fill="#080d18" stroke="#1e293b" stroke-width="1"/>`);

    // 1) Shaded zones (linked to their corresponding Tier 0-5 priority cards)
    const y0 = yOf(0);
    if (ptBlocksDynamic) {
        const yPt = yOf(cfg.profit_target_pct);
        els.push(`<g class="dyn-svg-item" data-dyn-tiers="tier1" data-dyn-item-id="zone_pt_wall" data-dyn-label="Profit Target Wall Zone" data-dyn-detail="P/L above +${cfg.profit_target_pct}% blocked by Tier 1" data-dyn-color="#f59e0b" style="pointer-events:none;--dyn-glow:rgba(245,158,11,0.65);">
            <rect class="dyn-zone-rect" x="${PX0 + 1}" y="${PY_TOP + 1}" width="${PX1 - PX0 - 2}" height="${Math.max(0, yPt - PY_TOP - 1).toFixed(1)}" fill="#f59e0b" fill-opacity="0.17"/>
        </g>`);
    }
    const graceVisible = cfg.stop_loss_enabled && cfg.min_hold_minutes > minHoldX;
    if (graceVisible) {
        const graceX = Math.min(PLOT_X_MAX - 24, Math.max(PX0 + 48, xOfMin(cfg.min_hold_minutes)));
        const graceLabel = `${minHoldX > 0 ? Math.round(minHoldX) : 0}-${cfg.min_hold_minutes}m GRACE`;
        const graceDetail = `min_hold_minutes=${cfg.min_hold_minutes} (delays Tier 4a Hard & Tier 4b Soft Stop-Loss)`;
        els.push(`<g class="dyn-svg-item" data-dyn-interactive="true" data-dyn-tiers="tier4a,tier4b" data-dyn-sub="grace" data-dyn-item-id="zone_grace" data-dyn-label="${escSvg(graceLabel)}" data-dyn-detail="${escSvg(graceDetail)}" data-dyn-color="#818cf8" style="--dyn-glow:rgba(129,140,248,0.85);" onmouseenter="onDynExitLinkEnter(this,'left')" onmouseleave="onDynExitLinkLeave()" onclick="onDynExitLinkClick(this,'left',event)">
            <rect class="dyn-zone-rect" style="pointer-events:none;" x="${PX0 + 1}" y="${y0.toFixed(1)}" width="${(graceX - PX0 - 1).toFixed(1)}" height="${(PY_BOT - y0 - 1).toFixed(1)}" fill="#6366f1" fill-opacity="0.22"/>
            <line style="pointer-events:stroke;" x1="${graceX.toFixed(1)}" y1="${y0.toFixed(1)}" x2="${graceX.toFixed(1)}" y2="${PY_BOT}" stroke="transparent" stroke-width="9"/>
            <line class="dyn-thresh-line" style="pointer-events:none;" x1="${graceX.toFixed(1)}" y1="${y0.toFixed(1)}" x2="${graceX.toFixed(1)}" y2="${PY_BOT}" stroke="#818cf8" stroke-width="1.3" stroke-dasharray="4,3"/>
            <rect class="dyn-thresh-badge" x="${PX0 + 3}" y="${PY_BOT - 30}" width="114" height="27" rx="4" fill="#1e1b4b" fill-opacity="0.88" stroke="#6366f1" stroke-opacity="0.78" stroke-width="1"/>
            <text x="${PX0 + 8}" y="${PY_BOT - 18}" fill="#a5b4fc" font-size="9.2" font-weight="700" font-family="ui-monospace, monospace">${escSvg(graceLabel)}</text>
            <text x="${PX0 + 8}" y="${PY_BOT - 7}" fill="#818cf8" font-size="8.2" font-family="ui-monospace, monospace">min_hold_minutes=${cfg.min_hold_minutes}</text>
        </g>`);
    }
    if (cfg.stop_loss_enabled && cfg.stop_loss_pct > 0) {
        const ySl = yOf(-cfg.stop_loss_pct);
        const yHard = cfg.stop_loss_hard_pct > 0 ? yOf(-cfg.stop_loss_hard_pct) : PY_BOT;
        const slStartX = graceVisible ? Math.min(PLOT_X_MAX - 24, Math.max(PX0 + 48, xOfMin(cfg.min_hold_minutes))) : PX0 + 1;
        els.push(`<g class="dyn-svg-item" data-dyn-tiers="tier4b" data-dyn-item-id="zone_sl_soft" data-dyn-label="SOFT Stop-Loss Zone" data-dyn-detail="P/L below -${cfg.stop_loss_pct}%" data-dyn-color="#fb7185" style="pointer-events:none;--dyn-glow:rgba(251,113,133,0.65);">
            <rect class="dyn-zone-rect" x="${slStartX.toFixed(1)}" y="${ySl.toFixed(1)}" width="${(PX1 - slStartX - 1).toFixed(1)}" height="${Math.max(0, yHard - ySl).toFixed(1)}" fill="#f43f5e" fill-opacity="0.17"/>
        </g>`);
        if (cfg.stop_loss_hard_pct > 0) {
            els.push(`<g class="dyn-svg-item" data-dyn-tiers="tier4a" data-dyn-item-id="zone_sl_hard" data-dyn-label="HARD Stop-Loss Zone" data-dyn-detail="P/L below -${cfg.stop_loss_hard_pct}%" data-dyn-color="#ef4444" style="pointer-events:none;--dyn-glow:rgba(239,68,68,0.75);">
                <rect class="dyn-zone-rect" x="${slStartX.toFixed(1)}" y="${yHard.toFixed(1)}" width="${(PX1 - slStartX - 1).toFixed(1)}" height="${Math.max(0, PY_BOT - yHard - 1).toFixed(1)}" fill="#dc2626" fill-opacity="0.28"/>
            </g>`);
        }
    }
    if (cfg.stagnant_exit_enabled) {
        const yStHi = yOf(cfg.stagnant_exit_max_pnl_pct);
        const yStLo = yOf(cfg.stagnant_exit_min_pnl_pct);
        const stLabel = `stagnant_exit_minutes=${cfg.stagnant_exit_minutes} (${cfg.stagnant_exit_min_pnl_pct}..+${cfg.stagnant_exit_max_pnl_pct}%)`;
        const stPillW = Math.min(PLOT_X_MAX - PX0 - 12, Math.max(182, stLabel.length * 5.25 + 14));
        const stPillX = PLOT_X_MAX - stPillW - 3;
        const stPillY = yStHi + 2;
        els.push(`<g class="dyn-svg-item" data-dyn-interactive="true" data-dyn-tiers="tier5" data-dyn-item-id="zone_stagnant" data-dyn-label="Stagnant Zone (${cfg.stagnant_exit_min_pnl_pct}%..+${cfg.stagnant_exit_max_pnl_pct}%)" data-dyn-detail="${escSvg(stLabel)}" data-dyn-color="#94a3b8" style="--dyn-glow:rgba(148,163,184,0.8);" onmouseenter="onDynExitLinkEnter(this,'left')" onmouseleave="onDynExitLinkLeave()" onclick="onDynExitLinkClick(this,'left',event)">
            <rect class="dyn-zone-rect" style="pointer-events:none;" x="${PX0 + 1}" y="${yStHi.toFixed(1)}" width="${(PLOT_X_MAX - PX0).toFixed(1)}" height="${Math.max(2, yStLo - yStHi).toFixed(1)}" fill="#64748b" fill-opacity="0.21" stroke="#94a3b8" stroke-opacity="0.65" stroke-width="1.1" stroke-dasharray="3,3"/>
            <line style="pointer-events:stroke;" x1="${PX0 + 1}" y1="${yStHi.toFixed(1)}" x2="${PLOT_X_MAX}" y2="${yStHi.toFixed(1)}" stroke="transparent" stroke-width="7"/>
            <line style="pointer-events:stroke;" x1="${PX0 + 1}" y1="${yStLo.toFixed(1)}" x2="${PLOT_X_MAX}" y2="${yStLo.toFixed(1)}" stroke="transparent" stroke-width="7"/>
            <rect class="dyn-thresh-badge" x="${stPillX.toFixed(1)}" y="${stPillY.toFixed(1)}" width="${stPillW.toFixed(1)}" height="16" rx="3.5" fill="#0f172a" fill-opacity="0.90" stroke="#64748b" stroke-opacity="0.72" stroke-width="0.9"/>
            <text x="${(PLOT_X_MAX - 8).toFixed(1)}" y="${(stPillY + 11.2).toFixed(1)}" text-anchor="end" fill="#cbd5e1" font-size="8.3" font-family="ui-monospace, monospace">${escSvg(stLabel)}</text>
        </g>`);
    }
    if (cfg.eod_flatten_enabled) {
        const eodPillW = 114;
        const eodPillX = PLOT_X_MAX - eodPillW - 2;
        const eodPillY = PY_TOP + 4;
        const eodDetail = `Fridays only (US/Eastern): exit all open contracts at ${cfg.eod_flatten_time_et} ET (force_market=${cfg.eod_flatten_force_market}, min_profit_hold=${cfg.eod_flatten_min_profit_hold_pct.toFixed(1)}%)`;
        els.push(`<g class="dyn-svg-item" data-dyn-interactive="true" data-dyn-tiers="tier0" data-dyn-item-id="eod_flatten" data-dyn-label="EOD Flatten (Fridays Only) @ ${escSvg(cfg.eod_flatten_time_et)} ET" data-dyn-detail="${escSvg(eodDetail)}" data-dyn-color="#a855f7" style="--dyn-glow:rgba(168,85,247,0.88);" onmouseenter="onDynExitLinkEnter(this,'left')" onmouseleave="onDynExitLinkLeave()" onclick="onDynExitLinkClick(this,'left',event)">
            <line style="pointer-events:stroke;" x1="${PLOT_X_MAX}" y1="${(eodPillY + 18).toFixed(1)}" x2="${PLOT_X_MAX}" y2="${PY_BOT}" stroke="transparent" stroke-width="9"/>
            <line class="dyn-thresh-line" style="pointer-events:none;" x1="${PLOT_X_MAX}" y1="${(eodPillY + 18).toFixed(1)}" x2="${PLOT_X_MAX}" y2="${PY_BOT}" stroke="#a855f7" stroke-opacity="0.45" stroke-width="1.2" stroke-dasharray="4,4"/>
            <rect class="dyn-thresh-badge" x="${eodPillX.toFixed(1)}" y="${eodPillY.toFixed(1)}" width="${eodPillW}" height="18" rx="4" fill="#2e1065" fill-opacity="0.92" stroke="#a855f7" stroke-width="1.15"/>
            <text x="${(eodPillX + eodPillW / 2).toFixed(1)}" y="${(eodPillY + 12.2).toFixed(1)}" text-anchor="middle" fill="#e9d5ff" font-size="8.4" font-weight="700" font-family="ui-monospace, monospace">FRI EOD ${escSvg(cfg.eod_flatten_time_et)} ET</text>
        </g>`);
    }

    // 2) Y-axis grid ticks
    const tickStep = ySpan > 34 ? 5 : (ySpan > 18 ? 4 : 2);
    const tickSet = new Set([0]);
    for (let t = Math.ceil(yMin / tickStep) * tickStep; t <= yMax; t += tickStep) {
        tickSet.add(Math.round(t));
    }
    [...tickSet].sort((a, b) => b - a).forEach((t) => {
        const yy = yOf(t);
        if (yy < PY_TOP + 6 || yy > PY_BOT - 6) return;
        const isZero = t === 0;
        els.push(`<line x1="${PX0}" y1="${yy.toFixed(1)}" x2="${PX1}" y2="${yy.toFixed(1)}" stroke="${isZero ? '#475569' : '#1e293b'}" stroke-width="${isZero ? 1.5 : 0.8}"/>`);
        els.push(`<text x="${PX0 - 7}" y="${(yy + 3.5).toFixed(1)}" text-anchor="end" fill="${isZero ? '#f8fafc' : '#94a3b8'}" font-size="10" font-weight="${isZero ? '700' : '400'}" font-family="ui-monospace, monospace">${t > 0 ? '+' : ''}${t}%</text>`);
    });
    els.push(`<text x="${PX0 + 8}" y="${(y0 - 5).toFixed(1)}" fill="#94a3b8" font-size="9" font-weight="700" font-family="ui-monospace, monospace">ENTRY 0.0%</text>`);

    // 3) Build threshold callout list from active parms.ini
    const activeTierPk = (liveDyn && liveDyn.active_ratchet_tier) ? safeNum(liveDyn.active_ratchet_tier.peak_pct) : null;
    const threshItems = [];

    if (dynActive && tiers.length) {
        tiers.forEach((t, idx) => {
            const pk = t[0];
            const dd = t[1];
            const floorClamped = dd < cfg.dynamic_min_drawdown_floor_pct;
            const effDd = Math.max(cfg.dynamic_min_drawdown_floor_pct, dd);
            const isActiveTier = activeTierPk !== null && Math.abs(activeTierPk - pk) < 0.01;
            const sub = floorClamped
                ? `dynamic_ratchet_tiers=${pk}:${dd} (floor ${effDd.toFixed(1)}%)`
                : `dynamic_ratchet_tiers=${pk}:${dd} (-${effDd.toFixed(1)}% dd)`;
            threshItems.push({
                tierId: 'tier3a',
                subKey: 'ratchet',
                itemId: `ratchet_${idx}`,
                glow: 'rgba(16,185,129,0.88)',
                pct: pk,
                lineY: yOf(pk),
                color: isActiveTier ? '#34d399' : '#10b981',
                bg: isActiveTier ? '#065f46' : '#052e22',
                dash: isActiveTier ? '' : '6,4',
                thick: isActiveTier ? 2.4 : 1.5,
                title: `RATCHET Tier${idx + 1} +${pk}%${isActiveTier ? ' [ACTIVE]' : ''}`,
                sub,
            });
        });
    }

    if (cfg.trailing_stop_enabled && cfg.trailing_activation_pct > 0) {
        const preempted = dynActive && tiers.length && lowestTierPk < cfg.trailing_activation_pct;
        threshItems.push({
            tierId: 'tier3a',
            subKey: 'static_ts',
            itemId: 'static_ts',
            glow: preempted ? 'rgba(148,163,184,0.8)' : 'rgba(56,189,248,0.85)',
            pct: cfg.trailing_activation_pct,
            lineY: yOf(cfg.trailing_activation_pct),
            color: preempted ? '#64748b' : '#38bdf8',
            bg: preempted ? '#1e293b' : '#0c4a6e',
            dash: '3,4',
            thick: preempted ? 1.2 : 1.8,
            title: `STATIC TS +${cfg.trailing_activation_pct}%`,
            sub: preempted
                ? `trailing_activation_pct=${cfg.trailing_activation_pct} (preempted)`
                : `trailing_activation_pct=${cfg.trailing_activation_pct}, dd=${cfg.trailing_drawdown_pct}`,
        });
    }

    if (dynActive && cfg.dynamic_breakeven_activation_pct > 0) {
        threshItems.push({
            tierId: 'tier3b',
            subKey: 'breakeven',
            itemId: 'be_arm',
            glow: 'rgba(6,182,212,0.88)',
            pct: cfg.dynamic_breakeven_activation_pct,
            lineY: yOf(cfg.dynamic_breakeven_activation_pct),
            color: '#06b6d4',
            bg: '#082f49',
            dash: '5,3',
            thick: 1.7,
            title: `Break-Even +${cfg.dynamic_breakeven_activation_pct}%`,
            sub: `dynamic_breakeven_activation_pct=${cfg.dynamic_breakeven_activation_pct} -> +${cfg.dynamic_breakeven_floor_pct}%`,
            kind: 'be_arm',
        });
        threshItems.push({
            tierId: 'tier3b',
            subKey: 'breakeven',
            itemId: 'be_floor',
            glow: 'rgba(34,211,238,0.88)',
            pct: cfg.dynamic_breakeven_floor_pct,
            lineY: yOf(cfg.dynamic_breakeven_floor_pct),
            color: '#22d3ee',
            bg: '#083344',
            dash: '3,3',
            thick: 1.4,
            title: `Break-Even Floor +${cfg.dynamic_breakeven_floor_pct}%`,
            sub: `armed if peak >= ${cfg.dynamic_breakeven_activation_pct}%`,
            kind: 'be_floor',
        });
    }

    if (cfg.take_profit_require_profit && cfg.take_profit_min_pnl_pct > 0) {
        threshItems.push({
            tierId: 'tier2',
            subKey: '',
            itemId: 'rsi_tp_min',
            glow: 'rgba(56,189,248,0.88)',
            pct: cfg.take_profit_min_pnl_pct,
            lineY: yOf(cfg.take_profit_min_pnl_pct),
            color: '#38bdf8',
            bg: '#0c4a6e',
            dash: '4,4',
            thick: 1.5,
            title: `RSI Take-Profit MIN +${cfg.take_profit_min_pnl_pct}%`,
            sub: `take_profit_min_pnl_pct=${cfg.take_profit_min_pnl_pct} (rsi_high=${cfg.rsi_high})`,
        });
    }

    if (cfg.profit_target_enabled && cfg.profit_target_pct > 0) {
        threshItems.push({
            tierId: 'tier1',
            subKey: '',
            itemId: 'profit_target',
            glow: 'rgba(245,158,11,0.9)',
            pct: cfg.profit_target_pct,
            lineY: yOf(cfg.profit_target_pct),
            color: '#f59e0b',
            bg: '#451a03',
            dash: '',
            thick: ptBlocksDynamic ? 3.0 : 2.2,
            title: ptBlocksDynamic ? `WALL Profit-Target +${cfg.profit_target_pct}%` : `PROFIT TARGET +${cfg.profit_target_pct}%`,
            sub: ptBlocksDynamic
                ? `profit_target_pct=${cfg.profit_target_pct} (blocks +${effTsAct}% Dynamic!)`
                : `profit_target_pct=${cfg.profit_target_pct} (Tier 1 ceiling)`,
        });
    }

    if (cfg.stop_loss_enabled && cfg.stop_loss_pct > 0) {
        threshItems.push({
            tierId: 'tier4b',
            subKey: '',
            itemId: 'soft_sl',
            glow: 'rgba(251,113,133,0.9)',
            pct: -cfg.stop_loss_pct,
            lineY: yOf(-cfg.stop_loss_pct),
            color: '#fb7185',
            bg: '#4c0519',
            dash: '6,4',
            thick: 1.9,
            title: `SOFT Stop-Loss -${cfg.stop_loss_pct}%`,
            sub: `stop_loss_pct=${cfg.stop_loss_pct} (consec=${cfg.stop_loss_consecutive_minutes}m)`,
        });
    }

    if (cfg.stop_loss_enabled && cfg.stop_loss_hard_pct > 0) {
        threshItems.push({
            tierId: 'tier4a',
            subKey: '',
            itemId: 'hard_sl',
            glow: 'rgba(239,68,68,0.92)',
            pct: -cfg.stop_loss_hard_pct,
            lineY: yOf(-cfg.stop_loss_hard_pct),
            color: '#ef4444',
            bg: '#450a0a',
            dash: '',
            thick: 2.3,
            title: `HARD Stop-Loss -${cfg.stop_loss_hard_pct}%`,
            sub: `stop_loss_hard_pct=${cfg.stop_loss_hard_pct} (5s market)`,
        });
    }

    const placed = _spreadDynBadgeYs(threshItems, PY_TOP + 14, PY_BOT - 14, 24);
    let beArmBoxY = null;
    let beFloorBoxY = null;
    placed.forEach((it) => {
        if (it.kind === 'be_arm') beArmBoxY = it.boxY;
        if (it.kind === 'be_floor') beFloorBoxY = it.boxY;
        const dashAttr = it.dash ? ` stroke-dasharray="${it.dash}"` : '';
        const by = it.boxY - 10.5;
        els.push(`<g class="dyn-svg-item" data-dyn-interactive="true" data-dyn-tiers="${escSvg(it.tierId)}" data-dyn-sub="${escSvg(it.subKey || '')}" data-dyn-item-id="${escSvg(it.itemId)}" data-dyn-label="${escSvg(it.title)}" data-dyn-detail="${escSvg(it.sub)}" data-dyn-color="${escSvg(it.color)}" style="--dyn-glow:${it.glow};" onmouseenter="onDynExitLinkEnter(this,'left')" onmouseleave="onDynExitLinkLeave()" onclick="onDynExitLinkClick(this,'left',event)">
            <line x1="${PX0}" y1="${it.lineY.toFixed(1)}" x2="${(BADGE_X - 24).toFixed(1)}" y2="${it.lineY.toFixed(1)}" stroke="transparent" stroke-width="7"/>
            <line class="dyn-thresh-line" x1="${PX0}" y1="${it.lineY.toFixed(1)}" x2="${(BADGE_X - 24).toFixed(1)}" y2="${it.lineY.toFixed(1)}" stroke="${it.color}" stroke-width="${it.thick}"${dashAttr}/>
            <polyline class="dyn-thresh-connector" points="${(BADGE_X - 24).toFixed(1)},${it.lineY.toFixed(1)} ${(BADGE_X - 10).toFixed(1)},${it.boxY.toFixed(1)} ${BADGE_X},${it.boxY.toFixed(1)}" fill="none" stroke="${it.color}" stroke-opacity="0.75" stroke-width="1.2"/>
            <rect class="dyn-thresh-badge" x="${BADGE_X}" y="${by.toFixed(1)}" width="${BADGE_W}" height="21" rx="4" fill="${it.bg}" stroke="${it.color}" stroke-width="1.15"/>
            <text x="${BADGE_X + 7}" y="${(it.boxY + 3.5).toFixed(1)}" fill="#f8fafc" font-size="9.2" font-weight="700" font-family="ui-monospace, monospace">${escSvg(it.title)}</text>
            <text x="${BADGE_X + BADGE_W - 7}" y="${(it.boxY + 3.5).toFixed(1)}" text-anchor="end" fill="#cbd5e1" font-size="8.6" font-family="ui-monospace, monospace">${escSvg(it.sub)}</text>
        </g>`);
    });

    // Curved dashed cyan arrow connecting Breakeven Arm -> Breakeven Floor
    if (beArmBoxY !== null && beFloorBoxY !== null && beFloorBoxY > beArmBoxY + 12) {
        const cx = BADGE_X - 30;
        const arcPath = `M ${BADGE_X - 24},${(beArmBoxY + 4).toFixed(1)} C ${cx - 18},${(beArmBoxY + 26).toFixed(1)} ${cx - 18},${(beFloorBoxY - 26).toFixed(1)} ${BADGE_X - 24},${(beFloorBoxY - 2).toFixed(1)}`;
        const beArcLabel = `Break-Even +${cfg.dynamic_breakeven_activation_pct}% -> +${cfg.dynamic_breakeven_floor_pct}%`;
        const beArcDetail = `Peak >= +${cfg.dynamic_breakeven_activation_pct}% arms +${cfg.dynamic_breakeven_floor_pct}% floor`;
        els.push(`<g class="dyn-svg-item" data-dyn-interactive="true" data-dyn-tiers="tier3b" data-dyn-sub="breakeven" data-dyn-item-id="be_arc" data-dyn-label="${escSvg(beArcLabel)}" data-dyn-detail="${escSvg(beArcDetail)}" data-dyn-color="#22d3ee" style="--dyn-glow:rgba(34,211,238,0.88);" onmouseenter="onDynExitLinkEnter(this,'left')" onmouseleave="onDynExitLinkLeave()" onclick="onDynExitLinkClick(this,'left',event)">
            <path d="${arcPath}" fill="none" stroke="transparent" stroke-width="9"/>
            <path class="dyn-be-arc" d="${arcPath}" fill="none" stroke="#22d3ee" stroke-width="1.5" stroke-dasharray="3,2"/>
            <polygon class="dyn-be-arrow" points="${BADGE_X - 22},${(beFloorBoxY - 2).toFixed(1)} ${BADGE_X - 30},${(beFloorBoxY - 6).toFixed(1)} ${BADGE_X - 29},${(beFloorBoxY + 2).toFixed(1)}" fill="#22d3ee"/>
        </g>`);
    }

    // 4) Live Armed Dynamic Trailing Stop Trigger Floor (if open contract is armed)
    const livePeak = liveDyn ? safeNum(liveDyn.peak_pnl_pct) : (holdPts.length ? holdPts[holdPts.length - 1].peakPct : null);
    const liveEffDd = liveDyn ? safeNum(liveDyn.eff_ts_drawdown_pct) : null;
    if (!isClosed && liveDyn && liveDyn.ratchet_armed && livePeak !== null && liveEffDd !== null && liveEffDd > 0) {
        const trigPct = ((1 + livePeak / 100) * (1 - liveEffDd / 100) - 1) * 100;
        const yTrig = yOf(trigPct);
        if (yTrig >= PY_TOP + 6 && yTrig <= PY_BOT - 6) {
            const liveStopLabel = `LIVE RATCHET STOP ${trigPct >= 0 ? '+' : ''}${trigPct.toFixed(2)}%`;
            const liveStopDetail = `pk ${livePeak >= 0 ? '+' : ''}${livePeak.toFixed(1)}% - ${liveEffDd.toFixed(1)}% dd`;
            els.push(`<g class="dyn-svg-item" data-dyn-interactive="true" data-dyn-tiers="tier3a" data-dyn-sub="ratchet" data-dyn-item-id="live_ratchet_stop" data-dyn-label="${escSvg(liveStopLabel)}" data-dyn-detail="${escSvg(liveStopDetail)}" data-dyn-color="#34d399" style="--dyn-glow:rgba(52,211,153,0.9);" onmouseenter="onDynExitLinkEnter(this,'left')" onmouseleave="onDynExitLinkLeave()" onclick="onDynExitLinkClick(this,'left',event)">
                <line x1="${PX0}" y1="${yTrig.toFixed(1)}" x2="${PLOT_X_MAX}" y2="${yTrig.toFixed(1)}" stroke="transparent" stroke-width="8"/>
                <line class="dyn-thresh-line" x1="${PX0}" y1="${yTrig.toFixed(1)}" x2="${PLOT_X_MAX}" y2="${yTrig.toFixed(1)}" stroke="#34d399" stroke-width="1.8" stroke-dasharray="3,2"/>
                <text x="${PLOT_X_MAX - 4}" y="${(yTrig - 4).toFixed(1)}" text-anchor="end" fill="#6ee7b7" font-size="9" font-weight="700" font-family="ui-monospace, monospace">${escSvg(liveStopLabel)} (${escSvg(liveStopDetail)})</text>
            </g>`);
        }
    }

    // Dynamic replay armed stop floor (updated smoothly frame-by-frame during closed replay)
    els.push(`<g id="dynExitReplayFloorGroup" style="display:none;pointer-events:none;">
        <line id="dynExitReplayFloorLine" x1="${PX0}" y1="${y0.toFixed(1)}" x2="${PLOT_X_MAX}" y2="${y0.toFixed(1)}" stroke="#22d3ee" stroke-width="1.8" stroke-dasharray="4,2"/>
        <text id="dynExitReplayFloorText" x="${PLOT_X_MAX - 4}" y="${(y0 - 4).toFixed(1)}" text-anchor="end" fill="#67e8f9" font-size="9" font-weight="700" font-family="ui-monospace, monospace"></text>
    </g>`);

    // 5) Minute-by-Minute / 5s Contract P/L% Trajectory
    let visibleHoldPts = holdPts;
    if (minHoldX > 0 && holdPts.length > 0) {
        const firstInWinIdx = holdPts.findIndex((pt) => pt.holdMin >= minHoldX);
        if (firstInWinIdx > 0) {
            const anchor = { ...holdPts[firstInWinIdx - 1], holdMin: minHoldX };
            visibleHoldPts = [anchor, ...holdPts.slice(firstInWinIdx)];
        } else if (firstInWinIdx === -1) {
            visibleHoldPts = [{ ...holdPts[holdPts.length - 1], holdMin: minHoldX }];
        }
    }
    const plottedCoords = [];
    const compactTokens = [];
    const compactEndAtIdx = [];
    if (visibleHoldPts.length > 0) {
        let prevTok = '';
        for (let i = 0; i < visibleHoldPts.length; i++) {
            const pt = visibleHoldPts[i];
            const px = xOfMin(pt.holdMin);
            const py = yOf(pt.pnlPct);
            plottedCoords.push({ ...pt, x: px, y: py });
            const tok = `${px.toFixed(1)},${py.toFixed(1)}`;
            if (tok !== prevTok) {
                compactTokens.push(tok);
                prevTok = tok;
            }
            compactEndAtIdx.push(compactTokens.length);
        }
        const polyPts = compactTokens.join(' ');
        const strokeCol = isClosed
            ? ((plottedCoords[plottedCoords.length - 1].pnlPct >= 0) ? '#38bdf8' : '#fb7185')
            : '#38bdf8';
        els.push(`<polyline id="dynExitReplayGhostLine" points="${polyPts}" fill="none" stroke="#64748b" stroke-opacity="0.28" stroke-width="1.5" stroke-dasharray="3,3" style="display:none;"/>`);
        els.push(`<polyline id="dynExitReplayMainLine" points="${polyPts}" fill="none" stroke="${strokeCol}" stroke-width="2.6" stroke-linejoin="round" stroke-linecap="round"/>`);
        // Entry star (only when entry is inside the visible window)
        if (minHoldX <= 0) {
            const entryStarPts = _dynExitStarPoints(plottedCoords[0].x, plottedCoords[0].y, 7.0, 3.0);
            els.push(`<polygon points="${entryStarPts}" fill="#ef4444" stroke="#020617" stroke-width="1.1"><title>BUY / Entry (${plottedCoords[0].pnlPct >= 0 ? '+' : ''}${plottedCoords[0].pnlPct.toFixed(2)}%)</title></polygon>`);
        }
        // Latest (circle for open contract or active replay tick) / Exit (star for completed closed trade)
        const lastPt = plottedCoords[plottedCoords.length - 1];
        const endFill = isClosed ? '#f59e0b' : (lastPt.pnlPct >= 0 ? '#34d399' : '#fb7185');
        const fmtHoldBadge = (m) => {
            if (!Number.isFinite(m) || m <= 0) return '0m';
            const totalSec = Math.max(1, Math.round(m * 60));
            if (effResolution === '5s' || m < 1) {
                if (totalSec < 60) return `${totalSec}s`;
                const mm = Math.floor(totalSec / 60);
                const ss = totalSec % 60;
                return `${mm}m${String(ss).padStart(2, '0')}s`;
            }
            return `${Math.round(m)}m`;
        };
        const tagTxt = `${isClosed ? 'EXIT' : 'LIVE'} ${lastPt.pnlPct >= 0 ? '+' : ''}${lastPt.pnlPct.toFixed(2)}% (${fmtHoldBadge(lastPt.holdMin)})`;
        const tagW = Math.max(124, Math.min(168, Math.round(tagTxt.length * 6.0 + 18)));
        const tagX = Math.min(PLOT_X_MAX - tagW + 2, Math.max(PX0 + 8, lastPt.x - Math.round(tagW / 2)));
        const tagY = Math.max(PY_TOP + 16, Math.min(PY_BOT - 24, lastPt.y - 22));
        els.push(`<line id="dynExitReplayPlayhead" x1="${lastPt.x.toFixed(1)}" y1="${PY_TOP}" x2="${lastPt.x.toFixed(1)}" y2="${PY_BOT}" stroke="#22d3ee" stroke-opacity="0.55" stroke-width="1.25" stroke-dasharray="3,2" style="display:none;pointer-events:none;"/>`);
        els.push(`<g id="dynExitReplayEndGroup">`);
        if (isClosed) {
            const endStarPts = _dynExitStarPoints(lastPt.x, lastPt.y, 7.8, 3.3);
            els.push(`<polygon id="dynExitReplayEndStar" points="${endStarPts}" fill="${endFill}" stroke="#020617" stroke-width="1.15"><title>SELL / Exit (${lastPt.pnlPct >= 0 ? '+' : ''}${lastPt.pnlPct.toFixed(2)}%)</title></polygon>`);
            els.push(`<circle id="dynExitReplayEndHalo" cx="${lastPt.x.toFixed(1)}" cy="${lastPt.y.toFixed(1)}" r="9.2" fill="none" stroke="#22d3ee" stroke-opacity="0.45" stroke-width="1.4" style="display:none;pointer-events:none;"/>`);
            els.push(`<circle id="dynExitReplayEndDot" cx="${lastPt.x.toFixed(1)}" cy="${lastPt.y.toFixed(1)}" r="5.4" fill="#38bdf8" stroke="#020617" stroke-width="1.35" style="display:none;"/>`);
        } else {
            els.push(`<circle id="dynExitReplayEndDot" cx="${lastPt.x.toFixed(1)}" cy="${lastPt.y.toFixed(1)}" r="5.2" fill="${endFill}" stroke="#020617" stroke-width="1.35"><title>Live (${lastPt.pnlPct >= 0 ? '+' : ''}${lastPt.pnlPct.toFixed(2)}%)</title></circle>`);
        }
        els.push(`<rect id="dynExitReplayEndTagRect" x="${tagX.toFixed(1)}" y="${(tagY - 12).toFixed(1)}" width="${tagW}" height="18" rx="4" fill="#0f172a" stroke="${endFill}" stroke-width="1.2"/>`);
        els.push(`<text id="dynExitReplayEndTagText" x="${(tagX + tagW / 2).toFixed(1)}" y="${(tagY + 0.5).toFixed(1)}" text-anchor="middle" fill="#f8fafc" font-size="9.2" font-weight="700" font-family="ui-monospace, monospace">${escSvg(tagTxt)}</text>`);
        els.push(`</g>`);
    } else if (selectedContract) {
        const curPnl = safeNum(isClosed ? selectedContract.total_pnl_pct : selectedContract.pnl_pct);
        if (curPnl !== null) {
            const yy = yOf(curPnl);
            if (isClosed) {
                const waitStarPts = _dynExitStarPoints(PX0 + 40, yy, 7.2, 3.1);
                els.push(`<polygon points="${waitStarPts}" fill="#38bdf8" stroke="#020617" stroke-width="1.15"/>`);
            } else {
                els.push(`<circle cx="${PX0 + 40}" cy="${yy.toFixed(1)}" r="5.0" fill="#38bdf8" stroke="#020617" stroke-width="1.35"/>`);
            }
            els.push(`<text x="${PX0 + 52}" y="${(yy + 3.5).toFixed(1)}" fill="#e2e8f0" font-size="10" font-weight="700" font-family="ui-monospace, monospace">${curPnl >= 0 ? '+' : ''}${curPnl.toFixed(2)}% (awaiting 1m bars)</text>`);
        }
    } else {
        const cxMid = (PX0 + PLOT_X_MAX) / 2;
        const cyMid = (PY_TOP + PY_BOT) / 2;
        els.push(`<rect x="${(cxMid - 166).toFixed(1)}" y="${(cyMid - 26).toFixed(1)}" width="332" height="50" rx="6" fill="#0f172a" fill-opacity="0.94" stroke="#334155" stroke-width="1"/>`);
        els.push(`<text x="${cxMid.toFixed(1)}" y="${(cyMid - 6).toFixed(1)}" text-anchor="middle" fill="#cbd5e1" font-size="11" font-weight="700" font-family="ui-monospace, monospace">NO CONTRACT SELECTED (THRESHOLDS ONLY)</text>`);
        els.push(`<text x="${cxMid.toFixed(1)}" y="${(cyMid + 11).toFixed(1)}" text-anchor="middle" fill="#94a3b8" font-size="9.2" font-family="ui-monospace, monospace">Pick an open or closed contract above to plot its 1m P/L% line</text>`);
    }

    // X-axis footer markers
    const holdFooterTxt = effResolution === '5s'
        ? `Hold Time (${plottedCoords.length} pts · ${fastPts.length} 5s ticks)`
        : (effResolution === '1m_fallback'
            ? `Hold Time (${holdPts.length} 1m bars · no 5s ticks yet)`
            : `Hold Time (${holdPts.length} 1m bars)`);
    els.push(`<text x="${PX0 + 6}" y="${PY_BOT + 18}" fill="#94a3b8" font-size="9.5" font-family="ui-monospace, monospace">${Math.round(minHoldX)}m</text>`);
    els.push(`<text x="${((PX0 + PLOT_X_MAX) / 2).toFixed(1)}" y="${PY_BOT + 18}" text-anchor="middle" fill="#64748b" font-size="9.5" font-family="ui-monospace, monospace">${escSvg(holdFooterTxt)} &rarr;</text>`);
    els.push(`<text x="${PLOT_X_MAX}" y="${PY_BOT + 18}" text-anchor="end" fill="#94a3b8" font-size="9.5" font-family="ui-monospace, monospace">${Math.round(maxHoldM)}m</text>`);
    els.push(`<text x="${BADGE_X + BADGE_W / 2}" y="${PY_BOT + 18}" text-anchor="middle" fill="#64748b" font-size="9.5" font-family="ui-monospace, monospace">${escSvg(footerSourceLabel || 'Active [option_seller] Thresholds (parms.ini)')}</text>`);

    // Hover crosshair group (circle marker so stars remain strictly for known buy/sell points)
    els.push(`<g id="dynExitMapCrosshair" style="display:none;pointer-events:none;">
        <line id="dynExitMapCrossV" x1="0" y1="${PY_TOP}" x2="0" y2="${PY_BOT}" stroke="#94a3b8" stroke-width="1" stroke-dasharray="3,3"/>
        <line id="dynExitMapCrossH" x1="${PX0}" y1="0" x2="${PLOT_X_MAX}" y2="0" stroke="#94a3b8" stroke-width="1" stroke-dasharray="3,3"/>
        <circle id="dynExitMapCrossDot" cx="0" cy="0" r="4.6" fill="#38bdf8" stroke="#020617" stroke-width="1.35"/>
    </g>`);

    const replayStates = (isClosed && plottedCoords.length)
        ? _computeDynExitReplayStates(plottedCoords, cfg, isClosed, selectedContract)
        : [];
    _dynExitMapHoverState = {
        W,
        H,
        PX0,
        PLOT_X_MAX,
        PY_TOP,
        PY_BOT,
        yMax,
        yMin,
        ySpan,
        points: plottedCoords,
        compactTokens,
        compactEndAtIdx,
        replayStates,
        hasFastTicks: hasReplayable5s,
        fastTicksCount: fastPts.length,
        contract: selectedContract ? selectedContract.contract : null,
        isClosed,
        resolution: effResolution,
        cfg,
    };

    const mouseHandlers = plottedCoords.length
        ? ` onmousemove="onDynExitMapHover(event)" onmouseleave="onDynExitMapLeave()"`
        : '';

    return `<svg id="dynExitMapSvg" viewBox="0 0 ${W} ${H}" class="w-full h-auto block select-none"${mouseHandlers}>${els.join('')}</svg>`;
}

function _computeDynExitReplayPace(speed, totalPts) {
    const sp = Number(speed || 2);
    const n = Math.max(0, Number(totalPts || 0));
    const cfg = sp >= 10
        ? { targetMs: 4000, maxMs: 55, minMs: 35, targetFrames: 110 }
        : (sp >= 5
            ? { targetMs: 7500, maxMs: 120, minMs: 40, targetFrames: 180 }
            : (sp >= 2
                ? { targetMs: 15000, maxMs: 300, minMs: 45, targetFrames: 320 }
                : { targetMs: 28000, maxMs: 600, minMs: 28, targetFrames: 1500 }));
    if (n <= 1) return { intervalMs: cfg.maxMs, stride: 1 };
    const steps = n - 1;
    if (steps <= cfg.targetFrames) {
        const intervalMs = Math.max(
            cfg.minMs,
            Math.min(cfg.maxMs, Math.round(cfg.targetMs / steps))
        );
        return { intervalMs, stride: 1 };
    }
    return {
        intervalMs: cfg.minMs,
        stride: Math.max(1, Math.ceil(steps / cfg.targetFrames)),
    };
}

function _dynExitReplayIntervalMs(totalPts) {
    const n = Number.isFinite(Number(totalPts))
        ? Number(totalPts)
        : ((_dynExitMapHoverState && _dynExitMapHoverState.points) ? _dynExitMapHoverState.points.length : 0);
    return _computeDynExitReplayPace(_dynExitReplay.speed, n).intervalMs;
}

function _nextDynExitReplayIndex(curIdx, pts, replayStates, stride) {
    if (!Array.isArray(pts) || !pts.length) return 0;
    const maxI = pts.length - 1;
    const cur = Math.max(0, Math.min(maxI, Number(curIdx || 0)));
    const step = Math.max(1, Number(stride || 1));
    const target = Math.min(maxI, cur + step);
    if (step <= 1 || target <= cur + 1) return target;
    const rsCur = (replayStates && replayStates[cur]) || null;
    const basePnl = pts[cur] ? pts[cur].pnlPct : 0;
    for (let k = cur + 1; k < target; k++) {
        const ptK = pts[k];
        const rsK = (replayStates && replayStates[k]) || null;
        if (ptK && Math.abs(ptK.pnlPct - basePnl) >= 1.5) return k;
        if (rsCur && rsK) {
            if (rsK.winnerTier !== rsCur.winnerTier) return k;
            if (rsK.ratchetArmed !== rsCur.ratchetArmed) return k;
            if (rsK.beArmed !== rsCur.beArmed) return k;
            if (rsK.activeFloorLabel !== rsCur.activeFloorLabel) return k;
        }
    }
    return target;
}

function _formatDynReplayHold(m, is5s) {
    if (!Number.isFinite(m) || m <= 0) return is5s ? '0s' : '0m';
    const totalSec = Math.max(1, Math.round(m * 60));
    if (is5s || m < 1) {
        if (totalSec < 60) return `${totalSec}s`;
        const mm = Math.floor(totalSec / 60);
        const ss = totalSec % 60;
        return `${mm}m ${String(ss).padStart(2, '0')}s`;
    }
    return `${Math.round(m)}m`;
}

function _syncDynExitReplayControlsUi() {
    const st = _dynExitMapHoverState;
    const bar = document.getElementById('dynExitReplayBar');
    if (!bar || !st || !st.isClosed) return;
    const total = st.points.length;
    const maxIdx = Math.max(0, total - 1);
    const active = Boolean(_dynExitReplay.active && total > 0);
    const idx = active ? Math.max(0, Math.min(maxIdx, Number(_dynExitReplay.idx ?? maxIdx))) : maxIdx;
    const pt = st.points[idx] || null;
    const rState = (st.replayStates && st.replayStates[idx]) || null;
    const is5s = st.resolution === '5s';

    const playBtn = document.getElementById('btnDynReplayToggle');
    if (playBtn) {
        playBtn.disabled = total < 2;
        if (_dynExitReplay.playing) {
            playBtn.innerHTML = '&#10074;&#10074; Pause';
            playBtn.className = 'px-2.5 py-1 rounded-md font-bold transition cursor-pointer bg-amber-500/25 text-amber-200 border border-amber-400/60 hover:bg-amber-500/35';
        } else {
            const label = (active && idx > 0 && idx < maxIdx) ? '&#9654; Resume' : '&#9654; Replay';
            playBtn.innerHTML = label;
            playBtn.className = 'px-2.5 py-1 rounded-md font-bold transition cursor-pointer bg-cyan-500/20 text-cyan-200 border border-cyan-400/55 hover:bg-cyan-500/30 disabled:opacity-40 disabled:cursor-not-allowed';
        }
    }
    const backBtn = document.getElementById('btnDynReplayStepBack');
    const fwdBtn = document.getElementById('btnDynReplayStepFwd');
    const resetBtn = document.getElementById('btnDynReplayReset');
    if (backBtn) backBtn.disabled = total < 2 || (active && idx <= 0);
    if (fwdBtn) fwdBtn.disabled = total < 2 || (active && idx >= maxIdx);
    if (resetBtn) resetBtn.classList.toggle('hidden', !active);

    [1, 2, 5, 10].forEach((spd) => {
        const sb = document.getElementById(`btnDynReplaySpeed_${spd}`);
        if (!sb) return;
        const on = Number(_dynExitReplay.speed) === spd;
        sb.className = on
            ? 'px-1.5 py-0.5 rounded font-bold bg-indigo-500/30 text-indigo-100 border border-indigo-400/60 cursor-pointer'
            : 'px-1.5 py-0.5 rounded font-semibold text-slate-400 hover:text-white border border-transparent cursor-pointer';
    });

    const resTag = document.getElementById('dynExitReplayResTag');
    if (resTag) {
        if (is5s) {
            resTag.textContent = '5s TICKS';
            resTag.className = 'px-1.5 py-0.5 rounded border text-[9px] font-bold bg-cyan-500/15 text-cyan-300 border-cyan-500/40';
            resTag.title = 'Replaying recorded 5-second live ticks';
        } else {
            const fewNote = st.fastTicksCount === 1 ? 'Only 1 tick captured — 5s replay requires >= 2 live 5s ticks; replaying 1m bars' : 'No 5s fast_history ticks were recorded for this contract — replaying 1m bars';
            resTag.textContent = st.hasFastTicks ? '1m VIEW' : '1m FALLBACK';
            resTag.className = st.hasFastTicks
                ? 'px-1.5 py-0.5 rounded border text-[9px] font-bold bg-sky-500/15 text-sky-300 border-sky-500/40'
                : 'px-1.5 py-0.5 rounded border text-[9px] font-bold bg-amber-500/15 text-amber-300 border-amber-500/40';
            resTag.title = st.hasFastTicks
                ? 'Viewing 1-minute bars (switch top toggle to 5s for fast ticks)'
                : fewNote;
        }
    }

    const stepLbl = document.getElementById('dynExitReplayStepLabel');
    if (stepLbl && pt) {
        const ptIsFast = is5s && Boolean(pt.isFastTick);
        const tsStr = ptIsFast ? fmtShortLocalTsWithSec(pt.tsIso) : fmtShortLocalTs(pt.tsIso);
        const holdStr = _formatDynReplayHold(pt.holdMin, ptIsFast);
        stepLbl.textContent = `${ptIsFast ? 'Tick' : 'Bar'} ${idx + 1}/${total} · ${holdStr} · ${tsStr}`;
    }

    const chipEl = document.getElementById('dynExitReplayStateChip');
    if (chipEl) {
        const t3aArmed = Boolean(rState && rState.tiers && rState.tiers.tier3a && rState.tiers.tier3a.state === 'armed');
        const t3bArmed = Boolean(rState && rState.tiers && rState.tiers.tier3b && rState.tiers.tier3b.state === 'armed');
        if (!active) {
            chipEl.textContent = 'READY';
            chipEl.className = 'px-1.5 py-0.5 rounded border text-[9px] font-bold bg-slate-800 text-slate-300 border-slate-700';
        } else if (rState && rState.winnerLabel) {
            chipEl.textContent = `TRIG: ${rState.winnerLabel}`;
            chipEl.className = 'px-1.5 py-0.5 rounded border text-[9px] font-bold bg-amber-500/20 text-amber-200 border-amber-400/60';
        } else if (t3aArmed || t3bArmed) {
            chipEl.textContent = rState.activeFloorLabel || (t3aArmed ? 'RATCHET ARMED' : 'BE ARMED');
            chipEl.className = t3aArmed
                ? 'px-1.5 py-0.5 rounded border text-[9px] font-bold bg-emerald-500/20 text-emerald-200 border-emerald-400/60'
                : 'px-1.5 py-0.5 rounded border text-[9px] font-bold bg-cyan-500/20 text-cyan-200 border-cyan-400/60';
        } else if (rState && rState.tiers && rState.tiers.tier4a && rState.tiers.tier4a.state === 'grace') {
            chipEl.textContent = 'MIN-HOLD GRACE';
            chipEl.className = 'px-1.5 py-0.5 rounded border text-[9px] font-bold bg-indigo-500/20 text-indigo-200 border-indigo-400/50';
        } else {
            chipEl.textContent = _dynExitReplay.playing ? 'PLAYING' : 'PAUSED';
            chipEl.className = 'px-1.5 py-0.5 rounded border text-[9px] font-bold bg-cyan-500/15 text-cyan-200 border-cyan-500/40';
        }
    }

    const scrubEl = document.getElementById('dynExitReplayScrubber');
    if (scrubEl && document.activeElement !== scrubEl) {
        scrubEl.max = String(maxIdx);
        scrubEl.value = String(idx);
    }
}

function _applyDynExitReplayFrame() {
    const st = _dynExitMapHoverState;
    if (!st || !st.isClosed || !st.points.length) return;
    const pts = st.points;
    const maxIdx = pts.length - 1;
    const active = Boolean(_dynExitReplay.active);
    const idx = active ? Math.max(0, Math.min(maxIdx, Number(_dynExitReplay.idx ?? maxIdx))) : maxIdx;
    const pt = pts[idx];
    const rState = (st.replayStates && st.replayStates[idx]) || null;
    const is5s = st.resolution === '5s';

    // 1) Update SVG curves, stop floor line, and live marker
    const mainLine = document.getElementById('dynExitReplayMainLine');
    const ghostLine = document.getElementById('dynExitReplayGhostLine');
    const floorGrp = document.getElementById('dynExitReplayFloorGroup');
    const floorLine = document.getElementById('dynExitReplayFloorLine');
    const floorText = document.getElementById('dynExitReplayFloorText');
    const playhead = document.getElementById('dynExitReplayPlayhead');
    const endHalo = document.getElementById('dynExitReplayEndHalo');
    const endStar = document.getElementById('dynExitReplayEndStar');
    const endDot = document.getElementById('dynExitReplayEndDot');
    const endTagRect = document.getElementById('dynExitReplayEndTagRect');
    const endTagText = document.getElementById('dynExitReplayEndTagText');

    if (ghostLine) ghostLine.style.display = active ? '' : 'none';
    if (mainLine) {
        const endPos = (st.compactEndAtIdx && Number.isFinite(st.compactEndAtIdx[idx]))
            ? st.compactEndAtIdx[idx]
            : -1;
        if (endPos >= 0 && st.compactTokens) {
            const polyKey = `${active ? 'A' : 'F'}:${endPos}`;
            if (mainLine._lastReplayPolyKey !== polyKey) {
                const sliced = active ? st.compactTokens.slice(0, endPos) : st.compactTokens;
                mainLine.setAttribute('points', sliced.join(' '));
                mainLine._lastReplayPolyKey = polyKey;
            }
        } else {
            const fallbackKey = `${active ? 'A' : 'F'}:${idx}:${pts.length}`;
            if (mainLine._lastReplayPolyKey !== fallbackKey) {
                const slicePts = active ? pts.slice(0, idx + 1) : pts;
                mainLine.setAttribute('points', slicePts.map((p) => `${p.x.toFixed(1)},${p.y.toFixed(1)}`).join(' '));
                mainLine._lastReplayPolyKey = fallbackKey;
            }
        }
        mainLine.setAttribute('stroke', pt.pnlPct >= 0 ? '#38bdf8' : '#fb7185');
    }
    if (floorGrp) {
        if (active && rState && rState.activeFloorPct !== null && Number.isFinite(st.ySpan) && st.ySpan > 0) {
            const fy = st.PY_TOP + ((st.yMax - rState.activeFloorPct) / st.ySpan) * (st.PY_BOT - st.PY_TOP);
            const clampedY = Math.max(st.PY_TOP + 6, Math.min(st.PY_BOT - 6, fy));
            const isT3Trig = rState.winnerTier === 'tier3a' || rState.winnerTier === 'tier3b';
            const isBeOnly = !(rState.tiers && rState.tiers.tier3a && rState.tiers.tier3a.state === 'armed');
            floorGrp.style.display = '';
            if (floorLine) {
                floorLine.setAttribute('y1', clampedY.toFixed(1));
                floorLine.setAttribute('y2', clampedY.toFixed(1));
                floorLine.setAttribute('stroke', isT3Trig ? '#f59e0b' : (isBeOnly ? '#22d3ee' : '#34d399'));
            }
            if (floorText) {
                floorText.setAttribute('y', (clampedY - 4).toFixed(1));
                floorText.setAttribute('fill', isT3Trig ? '#fcd34d' : (isBeOnly ? '#67e8f9' : '#6ee7b7'));
                floorText.textContent = rState.activeFloorLabel || '';
            }
        } else {
            floorGrp.style.display = 'none';
        }
    }

    const showFinalStar = !active || idx === maxIdx;
    const endFill = showFinalStar ? '#f59e0b' : (pt.pnlPct >= 0 ? '#34d399' : '#fb7185');
    if (playhead) {
        if (active && !showFinalStar) {
            playhead.style.display = '';
            playhead.setAttribute('x1', pt.x.toFixed(1));
            playhead.setAttribute('x2', pt.x.toFixed(1));
            playhead.setAttribute('stroke', endFill);
        } else {
            playhead.style.display = 'none';
        }
    }
    if (endHalo) {
        if (active && !showFinalStar) {
            endHalo.style.display = '';
            endHalo.setAttribute('cx', pt.x.toFixed(1));
            endHalo.setAttribute('cy', pt.y.toFixed(1));
            endHalo.setAttribute('stroke', endFill);
        } else {
            endHalo.style.display = 'none';
        }
    }
    if (endStar && endDot) {
        if (showFinalStar) {
            endStar.style.display = '';
            endStar.setAttribute('points', _dynExitStarPoints(pt.x, pt.y, 7.8, 3.3));
            endDot.style.display = 'none';
        } else {
            endStar.style.display = 'none';
            endDot.style.display = '';
            endDot.setAttribute('cx', pt.x.toFixed(1));
            endDot.setAttribute('cy', pt.y.toFixed(1));
            endDot.setAttribute('fill', endFill);
        }
    }
    if (endTagRect && endTagText) {
        const prefix = showFinalStar ? 'EXIT' : 'REPLAY';
        const tagTxt = `${prefix} ${pt.pnlPct >= 0 ? '+' : ''}${pt.pnlPct.toFixed(2)}% (${_formatDynReplayHold(pt.holdMin, is5s)})`;
        const tagW = Math.max(124, Math.min(182, Math.round(tagTxt.length * 6.0 + 18)));
        const tagX = Math.min(st.PLOT_X_MAX - tagW + 2, Math.max(st.PX0 + 8, pt.x - Math.round(tagW / 2)));
        const tagY = Math.max(st.PY_TOP + 16, Math.min(st.PY_BOT - 24, pt.y - 22));
        endTagRect.setAttribute('x', tagX.toFixed(1));
        endTagRect.setAttribute('y', (tagY - 12).toFixed(1));
        endTagRect.setAttribute('width', String(tagW));
        endTagRect.setAttribute('stroke', endFill);
        endTagText.setAttribute('x', (tagX + tagW / 2).toFixed(1));
        endTagText.setAttribute('y', (tagY + 0.5).toFixed(1));
        endTagText.textContent = tagTxt;
    }

    // 2) Update Contract Banner live stats during replay (or restore final summary when reset)
    const bannerBadge = document.getElementById('dynBannerStatusBadge');
    const bannerHold = document.getElementById('dynBannerHoldVal');
    const bannerHoldSub = document.getElementById('dynBannerHoldSub');
    const bannerPnl = document.getElementById('dynBannerPnlVal');
    const bannerPeak = document.getElementById('dynBannerPeakVal');
    const bannerDd = document.getElementById('dynBannerDdVal');
    const fb = _dynExitReplay.finalBanner;

    if (active) {
        if (bannerBadge) {
            const t3aOn = Boolean(rState && rState.tiers && rState.tiers.tier3a && rState.tiers.tier3a.state === 'armed');
            const t3bOn = Boolean(rState && rState.tiers && rState.tiers.tier3b && rState.tiers.tier3b.state === 'armed');
            if (rState && rState.winnerLabel) {
                bannerBadge.textContent = `TRIG: ${rState.winnerLabel.toUpperCase()}`;
                bannerBadge.className = 'text-[9.5px] px-1.5 py-0.5 rounded border font-bold bg-amber-500/20 text-amber-200 border-amber-400/60';
            } else if (t3aOn || t3bOn) {
                bannerBadge.textContent = _dynExitReplay.playing
                    ? (t3aOn ? 'REPLAY · RATCHET' : 'REPLAY · BE ARMED')
                    : (t3aOn ? 'PAUSED · RATCHET' : 'PAUSED · BE ARMED');
                bannerBadge.className = t3aOn
                    ? 'text-[9.5px] px-1.5 py-0.5 rounded border font-bold bg-emerald-500/20 text-emerald-200 border-emerald-400/60'
                    : 'text-[9.5px] px-1.5 py-0.5 rounded border font-bold bg-cyan-500/20 text-cyan-200 border-cyan-400/60';
            } else {
                bannerBadge.textContent = _dynExitReplay.playing ? 'REPLAYING' : 'REPLAY PAUSED';
                bannerBadge.className = 'text-[9.5px] px-1.5 py-0.5 rounded border font-bold bg-cyan-500/20 text-cyan-200 border-cyan-400/50';
            }
        }
        if (bannerHold) bannerHold.textContent = _formatDynReplayHold(pt.holdMin, is5s);
        if (bannerHoldSub) {
            const clk = is5s ? fmtShortLocalTsWithSec(pt.tsIso) : fmtShortLocalTs(pt.tsIso);
            bannerHoldSub.textContent = `(${is5s ? 'tick' : 'bar'} ${idx + 1}/${pts.length}${clk ? ` · ${clk}` : ''})`;
        }
        if (bannerPnl) {
            bannerPnl.className = pt.pnlPct >= 0 ? 'text-emerald-400' : 'text-rose-400';
            bannerPnl.textContent = `${pt.pnlPct >= 0 ? '+' : ''}${pt.pnlPct.toFixed(2)}%${pt.pnlDollars !== null ? ' (' + fmtSignedDollars(pt.pnlDollars) + ')' : ''}`;
        }
        if (bannerPeak) bannerPeak.textContent = `${pt.peakPct >= 0 ? '+' : ''}${pt.peakPct.toFixed(2)}%`;
        if (bannerDd) bannerDd.textContent = `-${pt.ddPct.toFixed(2)}%`;
    } else if (fb) {
        if (bannerBadge) {
            bannerBadge.textContent = fb.statusLabel;
            bannerBadge.className = `text-[9.5px] px-1.5 py-0.5 rounded border font-bold ${fb.statusCls}`;
        }
        if (bannerHold) bannerHold.textContent = fb.holdLabel;
        if (bannerHoldSub) bannerHoldSub.textContent = fb.holdSub;
        if (bannerPnl) {
            bannerPnl.className = fb.pnlCls;
            bannerPnl.textContent = fb.pnlText;
        }
        if (bannerPeak) bannerPeak.textContent = fb.peakText;
        if (bannerDd) bannerDd.textContent = fb.ddText;
    }

    // 3) Update readout banner during replay when cursor is not hovering
    const readout = document.getElementById('dynExitMapHoverReadout');
    if (readout && _dynExitMapActiveHoverIdx === null) {
        if (active) {
            const pCls = pt.pnlPct >= 0 ? 'text-emerald-400' : 'text-rose-400';
            const tsFormatted = is5s ? fmtShortLocalTsWithSec(pt.tsIso) : fmtShortLocalTs(pt.tsIso);
            const holdLabel = _formatDynReplayHold(pt.holdMin, is5s);
            const trigPart = (rState && rState.winnerLabel)
                ? `<span class="text-slate-500 mx-1.5">&middot;</span><span class="px-1.5 py-0.5 rounded bg-amber-500/20 text-amber-200 border border-amber-400/50 text-[9.5px] font-bold">${escSvg(rState.winnerLabel)}</span>`
                : (rState && rState.activeFloorLabel
                    ? `<span class="text-slate-500 mx-1.5">&middot;</span><span class="text-emerald-300 font-semibold">${escSvg(rState.activeFloorLabel)}</span>`
                    : '');
            readout.innerHTML = `
                <span class="px-1.5 py-0.5 rounded bg-cyan-500/15 text-cyan-200 border border-cyan-500/35 text-[9px] font-bold mr-2">REPLAY ${idx + 1}/${pts.length}</span>
                <span class="text-slate-300 font-semibold">${escSvg(tsFormatted)}</span>
                <span class="text-slate-500 mx-1.5">&middot;</span>
                <span class="text-slate-200">Hold ${escSvg(holdLabel)}</span>
                <span class="text-slate-500 mx-1.5">&middot;</span>
                <span>Opt <strong class="text-slate-100">${pt.price !== null ? '$' + pt.price.toFixed(2) : '--'}</strong></span>
                <span class="text-slate-500 mx-1.5">&middot;</span>
                <span>Stk <strong class="text-purple-300">${pt.stockPrice !== null ? '$' + pt.stockPrice.toFixed(2) : '--'}</strong></span>
                <span class="text-slate-500 mx-1.5">&middot;</span>
                <span>P/L <strong class="${pCls}">${pt.pnlPct >= 0 ? '+' : ''}${pt.pnlPct.toFixed(2)}%${pt.pnlDollars !== null ? ' (' + fmtSignedDollars(pt.pnlDollars) + ')' : ''}</strong></span>
                <span class="text-slate-500 mx-1.5">&middot;</span>
                <span>Peak <strong class="text-emerald-300">${pt.peakPct >= 0 ? '+' : ''}${pt.peakPct.toFixed(2)}%</strong></span>
                <span class="text-slate-500 mx-1.5">&middot;</span>
                <span>DD <strong class="text-amber-300">-${pt.ddPct.toFixed(2)}%</strong></span>
                ${trigPart}
            `;
        } else {
            readout.innerHTML = `<span class="text-slate-500">Hover the contract curve for ${is5s ? '5s tick' : 'minute'} P/L, use Replay controls below to step through the trade, or hover any Tier card (click to pin).</span>`;
        }
    }

    // 4) Update Right-side Evaluation Priority Tier 0-5 live state badges & notes
    const tierIds = ['tier0', 'tier1', 'tier2', 'tier3a', 'tier3b', 'tier4a', 'tier4b', 'tier5'];
    const badgeClsByState = {
        trig: 'bg-amber-500/25 text-amber-200 border-amber-400/75',
        armed: 'bg-emerald-500/20 text-emerald-200 border-emerald-400/65',
        grace: 'bg-indigo-500/20 text-indigo-200 border-indigo-400/55',
        watch: 'bg-slate-900 text-slate-300 border-slate-700',
        off: 'bg-slate-950 text-slate-500 border-slate-800',
    };
    tierIds.forEach((tid) => {
        const badgeEl = document.getElementById(`dynTierReplayBadge_${tid}`);
        const noteEl = document.getElementById(`dynTierReplayNote_${tid}`);
        const cardEl = document.querySelector(`.dyn-tier-card[data-dyn-tier="${tid}"]`);
        const ts = (active && rState && rState.tiers) ? rState.tiers[tid] : null;
        const isWinner = Boolean(active && rState && rState.winnerTier === tid);
        if (cardEl) {
            cardEl.classList.toggle('ring-2', isWinner);
            cardEl.classList.toggle('ring-amber-400/80', isWinner);
            cardEl.classList.toggle('shadow-lg', isWinner);
            cardEl.classList.toggle('shadow-amber-500/15', isWinner);
        }
        if (badgeEl) {
            if (!ts) {
                badgeEl.classList.add('hidden');
            } else {
                badgeEl.textContent = ts.badge;
                const badgeCls = (tid === 'tier3b' && ts.state === 'armed')
                    ? 'bg-cyan-500/20 text-cyan-200 border-cyan-400/65'
                    : (badgeClsByState[ts.state] || badgeClsByState.watch);
                badgeEl.className = `dyn-tier-replay-pill text-[9px] px-1.5 py-0.5 rounded font-bold mono border shrink-0 ${badgeCls}`;
            }
        }
        if (noteEl) {
            const showNote = Boolean(ts && ts.note && (ts.state === 'trig' || ts.state === 'armed' || ts.state === 'grace' || isWinner || tid === 'tier3a' || tid === 'tier3b'));
            if (showNote) {
                noteEl.textContent = ts.note;
                noteEl.classList.remove('hidden');
            } else {
                noteEl.classList.add('hidden');
            }
        }
    });

    _syncDynExitReplayControlsUi();
    if (st.isClosed) {
        _dynExitMapAutoArmed = active
            ? _resolveAutoArmedDynHighlight(null, true, null, st.cfg)
            : null;
        if (_dynExitMapAutoArmed) _dynExitMapLinkHover = null;
        _applyDynExitMapLinkedHighlight();
    }
}

function _ensureDynExitReplayPreferred5s() {
    const st = _dynExitMapHoverState;
    if (!st || !st.isClosed) return false;
    if (!_dynExitReplay.active && _dynExitMapResolution === '1m' && st.hasFastTicks) {
        _dynExitMapResolution = '5s';
        _dynExitMapWindowMin = 0;
        return true;
    }
    if (_dynExitMapResolution === '5s' && !st.hasFastTicks) {
        _dynExitMapResolution = '1m';
        _dynExitMapWindowMin = 0;
        return true;
    }
    if (_dynExitMapWindowMin !== 0) {
        _dynExitMapWindowMin = 0;
        return true;
    }
    return false;
}

function _startDynExitReplayTimer() {
    if (_dynExitReplay.timer) {
        clearInterval(_dynExitReplay.timer);
        _dynExitReplay.timer = null;
    }
    const st = _dynExitMapHoverState;
    const total = (st && st.points) ? st.points.length : 0;
    const pace = _computeDynExitReplayPace(_dynExitReplay.speed, total);
    _dynExitReplay.playing = true;
    _dynExitReplay.timer = setInterval(() => {
        const modal = document.getElementById('dynamicExitRulesModal');
        const curSt = _dynExitMapHoverState;
        if (!modal || modal.classList.contains('hidden') || !curSt || !curSt.isClosed || !curSt.points.length) {
            _stopDynExitReplayTimer();
            return;
        }
        const maxI = curSt.points.length - 1;
        const curI = Number(_dynExitReplay.idx ?? 0);
        const curPace = _computeDynExitReplayPace(_dynExitReplay.speed, curSt.points.length);
        const nextI = _nextDynExitReplayIndex(curI, curSt.points, curSt.replayStates, curPace.stride);
        _dynExitReplay.idx = nextI;
        if (nextI >= maxI) {
            _stopDynExitReplayTimer();
        }
        _applyDynExitReplayFrame();
    }, pace.intervalMs);
}

function toggleDynExitReplayPlay() {
    let st = _dynExitMapHoverState;
    if (!st || !st.isClosed) return;
    if (_dynExitReplay.playing) {
        _stopDynExitReplayTimer();
        _applyDynExitReplayFrame();
        return;
    }
    const switchedRes = _ensureDynExitReplayPreferred5s();
    _dynExitReplay.active = true;
    if (switchedRes) {
        _dynExitReplay.idx = 0;
        const body = document.getElementById('dynExitMapBody');
        if (body) {
            delete body.dataset.lastHtml;
            delete body.dataset.lastClosedRenderKey;
        }
        renderDynamicExitRulesModal();
        st = _dynExitMapHoverState;
    }
    const total = st && st.points ? st.points.length : 0;
    if (total < 2) {
        _applyDynExitReplayFrame();
        return;
    }
    if (_dynExitReplay.idx === null || _dynExitReplay.idx >= total - 1) {
        _dynExitReplay.idx = 0;
    }
    _startDynExitReplayTimer();
    _applyDynExitReplayFrame();
}

function stepDynExitReplay(delta) {
    let st = _dynExitMapHoverState;
    if (!st || !st.isClosed || !st.points.length) return;
    _stopDynExitReplayTimer();
    const switchedRes = _ensureDynExitReplayPreferred5s();
    if (!_dynExitReplay.active) {
        _dynExitReplay.active = true;
        if (switchedRes) {
            _dynExitReplay.idx = delta < 0 ? 999999 : 0;
            const body = document.getElementById('dynExitMapBody');
            if (body) {
                delete body.dataset.lastHtml;
                delete body.dataset.lastClosedRenderKey;
            }
            renderDynamicExitRulesModal();
            if (delta < 0 && _dynExitMapHoverState && _dynExitMapHoverState.points.length) {
                _dynExitReplay.idx = Math.max(0, _dynExitMapHoverState.points.length - 2);
                _applyDynExitReplayFrame();
            }
            return;
        }
        _dynExitReplay.idx = delta < 0 ? Math.max(0, st.points.length - 2) : 0;
    } else {
        const maxI = st.points.length - 1;
        _dynExitReplay.idx = Math.max(0, Math.min(maxI, Number(_dynExitReplay.idx ?? 0) + Number(delta || 0)));
    }
    _applyDynExitReplayFrame();
}

function scrubDynExitReplay(rawVal) {
    const st = _dynExitMapHoverState;
    if (!st || !st.isClosed || !st.points.length) return;
    _stopDynExitReplayTimer();
    const maxI = st.points.length - 1;
    const nextIdx = Math.max(0, Math.min(maxI, Math.round(Number(rawVal) || 0)));
    _dynExitReplay.active = true;
    _dynExitReplay.idx = nextIdx;
    if (st.points[nextIdx] && st.points[nextIdx].tsIso) {
        const ms = Date.parse(st.points[nextIdx].tsIso);
        if (Number.isFinite(ms)) _dynExitReplay.lastTsMs = ms;
    }
    _applyDynExitReplayFrame();
}

function setDynExitReplaySpeed(speedVal) {
    const nextSpeed = [1, 2, 5, 10].includes(Number(speedVal)) ? Number(speedVal) : 2;
    if (_dynExitReplay.speed === nextSpeed) return;
    _dynExitReplay.speed = nextSpeed;
    if (_dynExitReplay.playing) {
        _startDynExitReplayTimer();
    }
    _syncDynExitReplayControlsUi();
}

function resetDynExitReplay() {
    _resetDynExitReplayState();
    _dynExitMapAutoArmed = null;
    _applyDynExitReplayFrame();
}

function _applyDynExitMapHoverByIndex(idx) {
    const st = _dynExitMapHoverState;
    const readout = document.getElementById('dynExitMapHoverReadout');
    const grp = document.getElementById('dynExitMapCrosshair');
    if (!st || !st.points.length || !grp) return false;
    const clampedIdx = Math.max(0, Math.min(st.points.length - 1, Number(idx)));
    const best = st.points[clampedIdx];
    if (!best) return false;
    grp.style.display = '';
    const vEl = document.getElementById('dynExitMapCrossV');
    const hEl = document.getElementById('dynExitMapCrossH');
    const dEl = document.getElementById('dynExitMapCrossDot');
    if (vEl) { vEl.setAttribute('x1', best.x.toFixed(1)); vEl.setAttribute('x2', best.x.toFixed(1)); }
    if (hEl) { hEl.setAttribute('y1', best.y.toFixed(1)); hEl.setAttribute('y2', best.y.toFixed(1)); }
    if (dEl) {
        dEl.setAttribute('cx', best.x.toFixed(1));
        dEl.setAttribute('cy', best.y.toFixed(1));
        dEl.setAttribute('fill', best.pnlPct >= 0 ? '#34d399' : '#fb7185');
    }
    if (readout) {
        const pCls = best.pnlPct >= 0 ? 'text-emerald-400' : 'text-rose-400';
        const showSec = st.resolution === '5s';
        const tsFormatted = showSec ? fmtShortLocalTsWithSec(best.tsIso) : fmtShortLocalTs(best.tsIso);
        const holdTotalSec = Math.max(0, Math.round(best.holdMin * 60));
        const holdLabel = (showSec || best.holdMin < 1)
            ? (holdTotalSec >= 60 ? `${Math.floor(holdTotalSec / 60)}m ${String(holdTotalSec % 60).padStart(2, '0')}s` : `${holdTotalSec}s`)
            : `${best.holdMin.toFixed(0)}m`;
        readout.innerHTML = `
            <span class="text-slate-300 font-semibold">${escSvg(tsFormatted)}</span>
            <span class="text-slate-500 mx-1.5">&middot;</span>
            <span class="text-slate-200">Hold ${escSvg(holdLabel)}</span>
            <span class="text-slate-500 mx-1.5">&middot;</span>
            <span>Opt <strong class="text-slate-100">${best.price !== null ? '$' + best.price.toFixed(2) : '--'}</strong></span>
            <span class="text-slate-500 mx-1.5">&middot;</span>
            <span>Stk <strong class="text-purple-300">${best.stockPrice !== null ? '$' + best.stockPrice.toFixed(2) : '--'}</strong></span>
            <span class="text-slate-500 mx-1.5">&middot;</span>
            <span>P/L <strong class="${pCls}">${best.pnlPct >= 0 ? '+' : ''}${best.pnlPct.toFixed(2)}%${best.pnlDollars !== null ? ' (' + fmtSignedDollars(best.pnlDollars) + ')' : ''}</strong></span>
            <span class="text-slate-500 mx-1.5">&middot;</span>
            <span>Peak <strong class="text-emerald-300">${best.peakPct >= 0 ? '+' : ''}${best.peakPct.toFixed(2)}%</strong></span>
            <span class="text-slate-500 mx-1.5">&middot;</span>
            <span>DD <strong class="text-amber-300">-${best.ddPct.toFixed(2)}%</strong></span>
        `;
    }
    return true;
}

function onDynExitMapHover(evt) {
    const st = _dynExitMapHoverState;
    const svg = document.getElementById('dynExitMapSvg');
    if (!st || !svg || !st.points.length) return;
    const rect = svg.getBoundingClientRect();
    if (!rect.width) return;
    const svgX = ((evt.clientX - rect.left) / rect.width) * st.W;
    if (svgX < st.PX0 || svgX > st.PLOT_X_MAX + 12) {
        onDynExitMapLeave();
        return;
    }
    let bestIdx = 0;
    let bestDist = Math.abs(svgX - st.points[0].x);
    for (let i = 1; i < st.points.length; i++) {
        const d = Math.abs(svgX - st.points[i].x);
        if (d < bestDist) {
            bestDist = d;
            bestIdx = i;
        }
    }
    _dynExitMapActiveHoverIdx = bestIdx;
    _applyDynExitMapHoverByIndex(bestIdx);
}

function _dynExitEnabledSlTiers(cfg) {
    const out = [];
    if (cfg && cfg.stop_loss_hard_pct > 0) out.push('tier4a');
    if (cfg && cfg.stop_loss_pct > 0) out.push('tier4b');
    return out.length ? out : ['tier4a', 'tier4b'];
}

function _resolveAutoArmedDynHighlight(selectedContract, isClosed, liveDyn, cfg, usingTradeSnapshot = false) {
    const ruleCfg = cfg || {};
    if (isClosed) {
        if (!_dynExitReplay.active || !_dynExitMapHoverState || !_dynExitMapHoverState.replayStates) return null;
        const pts = _dynExitMapHoverState.points || [];
        if (!pts.length) return null;
        const maxIdx = pts.length - 1;
        const idx = Math.max(0, Math.min(maxIdx, Number(_dynExitReplay.idx ?? maxIdx)));
        const pt = pts[idx];
        const rState = _dynExitMapHoverState.replayStates[idx];
        if (!rState) return null;
        const tierColors = {
            tier0: '#a855f7',
            tier1: '#f59e0b',
            tier2: '#38bdf8',
            tier3a: '#10b981',
            tier3b: '#06b6d4',
            tier4a: '#ef4444',
            tier4b: '#fb7185',
            tier5: '#94a3b8',
        };
        if (rState.winnerTier) {
            const wt = rState.winnerTier;
            const subs = wt === 'tier3a' ? ['ratchet'] : (wt === 'tier3b' ? ['breakeven'] : []);
            return {
                isAutoArmed: true,
                source: 'armed',
                badgeText: 'TRIGGERED',
                tiers: [wt],
                subs,
                sub: subs[0] || null,
                label: rState.winnerLabel || wt.toUpperCase(),
                detail: (rState.tiers && rState.tiers[wt] && rState.tiers[wt].note) || '',
                color: tierColors[wt] || '#f59e0b',
                key: `armed|replay_trig|${wt}`,
            };
        }
        if (rState.ratchetArmed || rState.beArmed) {
            const tiers = [];
            const subs = [];
            if (rState.ratchetArmed) { tiers.push('tier3a'); subs.push('ratchet'); }
            if (rState.beArmed) { tiers.push('tier3b'); subs.push('breakeven'); }
            const badgeText = (rState.ratchetArmed && rState.beArmed)
                ? 'RATCHET + BE ARMED'
                : (rState.ratchetArmed ? ((rState.tiers && rState.tiers.tier3a && rState.tiers.tier3a.badge) || 'RATCHET ARMED') : 'BE ARMED');
            return {
                isAutoArmed: true,
                source: 'armed',
                badgeText,
                tiers,
                subs,
                sub: subs[0] || null,
                label: rState.activeFloorLabel || badgeText,
                detail: (rState.ratchetArmed ? (rState.tiers.tier3a && rState.tiers.tier3a.note) : (rState.tiers.tier3b && rState.tiers.tier3b.note)) || '',
                color: rState.ratchetArmed ? '#10b981' : '#06b6d4',
                key: `armed|replay|${tiers.join(',')}`,
            };
        }
        if (rState.tiers && rState.tiers.tier4b && rState.tiers.tier4b.state === 'armed') {
            return {
                isAutoArmed: true,
                source: 'armed',
                badgeText: rState.tiers.tier4b.badge || 'SL WATCH',
                tiers: ['tier4b'],
                subs: [],
                sub: null,
                label: 'Soft Stop-Loss Watch',
                detail: rState.tiers.tier4b.note || '',
                color: '#fb7185',
                key: 'armed|replay_sl_watch',
            };
        }
        if (
            rState.tiers
            && rState.tiers.tier4a
            && rState.tiers.tier4a.state === 'grace'
            && pt
            && ruleCfg.stop_loss_enabled
            && ((ruleCfg.stop_loss_pct > 0 && pt.pnlPct < -ruleCfg.stop_loss_pct) || (ruleCfg.stop_loss_hard_pct > 0 && pt.pnlPct < -ruleCfg.stop_loss_hard_pct))
        ) {
            const slTiers = _dynExitEnabledSlTiers(ruleCfg);
            return {
                isAutoArmed: true,
                source: 'armed',
                badgeText: 'SL GRACE',
                tiers: slTiers,
                subs: ['grace'],
                sub: 'grace',
                label: 'Dynamic SL Grace',
                detail: (rState.tiers.tier4b && rState.tiers.tier4b.note) || (rState.tiers.tier4a && rState.tiers.tier4a.note) || '',
                color: '#818cf8',
                key: 'armed|replay_sl_grace',
            };
        }
        return null;
    }

    if (!selectedContract) return null;

    const dynMode = ruleCfg.dynamic_rules_mode;
    const dynActive = dynMode === 'view_and_act' || dynMode === 'view_only';
    const tiersList = ruleCfg.dynamic_ratchet_tiers_parsed || [];
    const lowestTierPk = tiersList.length ? tiersList[0][0] : ruleCfg.trailing_activation_pct;
    const effTsAct = (dynActive && tiersList.length)
        ? (ruleCfg.trailing_activation_pct > 0 ? Math.min(ruleCfg.trailing_activation_pct, lowestTierPk) : lowestTierPk)
        : ruleCfg.trailing_activation_pct;

    if (liveDyn && !usingTradeSnapshot) {
        const st = String(liveDyn.status || 'UNARMED').toUpperCase();
        const sb = _fmtDynamicStatusBadge(st, dynMode);
        const ratchetOn = Boolean(liveDyn.ratchet_armed || st === 'RATCHET_ARMED' || st === 'RATCHET_HOLD_VEL');
        const beOn = Boolean(liveDyn.breakeven_armed || st === 'BE_ARMED' || st === 'BE_HOLD_VEL');
        const curPnl = safeNum(liveDyn.pnl_pct) ?? safeNum(selectedContract.pnl_pct);
        const trigKind = String(liveDyn.trigger_kind || '').toLowerCase();

        if (st === 'TRIGGERED' || st === 'WOULD_EXIT') {
            const isBe = trigKind.includes('breakeven') || (!ratchetOn && beOn);
            const wt = isBe ? 'tier3b' : 'tier3a';
            const sub = isBe ? 'breakeven' : 'ratchet';
            return {
                isAutoArmed: true,
                source: 'armed',
                badgeText: sb.label,
                tiers: [wt],
                subs: [sub],
                sub,
                label: sb.label,
                detail: liveDyn.trigger_reason || '',
                color: isBe ? '#06b6d4' : '#10b981',
                key: `armed|${st}|${wt}`,
            };
        }
        if (ratchetOn || beOn) {
            const tiers = [];
            const subs = [];
            if (ratchetOn) { tiers.push('tier3a'); subs.push('ratchet'); }
            if (beOn) { tiers.push('tier3b'); subs.push('breakeven'); }
            const tierTag = liveDyn.active_ratchet_tier ? `Ratchet +${liveDyn.active_ratchet_tier.peak_pct}%` : '';
            return {
                isAutoArmed: true,
                source: 'armed',
                badgeText: sb.label,
                tiers,
                subs,
                sub: subs[0] || null,
                label: tierTag || sb.label,
                detail: liveDyn.eff_ts_drawdown_pct ? `DD limit -${Number(liveDyn.eff_ts_drawdown_pct).toFixed(2)}%` : '',
                color: ratchetOn ? '#10b981' : '#06b6d4',
                key: `armed|${st}|${tiers.join(',')}`,
            };
        }
        if (st === 'SL_GRACE') {
            const slTiers = _dynExitEnabledSlTiers(ruleCfg);
            return {
                isAutoArmed: true,
                source: 'armed',
                badgeText: 'SL GRACE',
                tiers: slTiers,
                subs: ['grace'],
                sub: 'grace',
                label: 'Dynamic SL GRACE',
                detail: `${ruleCfg.min_hold_minutes}m min_hold grace active while P/L below stop threshold`,
                color: '#818cf8',
                key: 'armed|SL_GRACE',
            };
        }
        if (st === 'SL_WATCH' || st === 'SL_READY') {
            const slTiers = (curPnl !== null && ruleCfg.stop_loss_hard_pct > 0 && curPnl < -ruleCfg.stop_loss_hard_pct)
                ? ['tier4a', 'tier4b']
                : ['tier4b'];
            return {
                isAutoArmed: true,
                source: 'armed',
                badgeText: st === 'SL_READY' ? 'SL READY' : 'SL WATCH',
                tiers: slTiers,
                subs: [],
                sub: null,
                label: sb.label,
                detail: curPnl !== null ? `P/L ${curPnl.toFixed(2)}% breaching Stop-Loss floor` : '',
                color: '#fb7185',
                key: `armed|${st}`,
            };
        }
        return null;
    }

    // Fallback evaluation when dynamic_rules_by_symbol has not reported yet or At-Trade snapshot is toggled
    const pnlP = safeNum(selectedContract.pnl_pct);
    const pts = Array.isArray(selectedContract.history) ? selectedContract.history : [];
    const peakFromPts = pts.length ? Math.max(...pts.map((p) => safeNum(p.pnl_pct) ?? -999)) : pnlP;
    const peakP = peakFromPts > -900 ? Math.max(peakFromPts, pnlP ?? -999) : pnlP;
    const rawBuyMs = selectedContract.purchased_at_utc ? Date.parse(selectedContract.purchased_at_utc) : NaN;
    const firstHistMs = pts.length ? Date.parse(pts[0].timestamp || pts[0].minute_utc || '') : NaN;
    const effBuyMs = (Number.isFinite(rawBuyMs) && Number.isFinite(firstHistMs))
        ? Math.min(rawBuyMs, firstHistMs)
        : (Number.isFinite(rawBuyMs) ? rawBuyMs : firstHistMs);
    const holdM = Number.isFinite(effBuyMs) ? Math.max(0, (Date.now() - effBuyMs) / 60000) : pts.length;

    if (ruleCfg.profit_target_enabled && ruleCfg.profit_target_pct > 0 && pnlP !== null && pnlP >= ruleCfg.profit_target_pct) {
        return {
            isAutoArmed: true,
            source: 'armed',
            badgeText: 'TARGET HIT',
            tiers: ['tier1'],
            subs: [],
            sub: null,
            label: 'Fixed Profit Target Hit',
            detail: `P/L +${pnlP.toFixed(2)}% >= +${ruleCfg.profit_target_pct.toFixed(1)}%`,
            color: '#f59e0b',
            key: 'armed|fallback|tier1',
        };
    }

    if (ruleCfg.trailing_stop_enabled && peakP !== null) {
        const ratchetOn = Boolean(effTsAct > 0 && peakP >= effTsAct && ((dynActive && tiersList.length) || ruleCfg.trailing_drawdown_pct > 0));
        const beOn = Boolean(dynActive && ruleCfg.dynamic_breakeven_activation_pct > 0 && peakP >= ruleCfg.dynamic_breakeven_activation_pct);
        if (ratchetOn || beOn) {
            const tiers = [];
            const subs = [];
            if (ratchetOn) { tiers.push('tier3a'); subs.push('ratchet'); }
            if (beOn) { tiers.push('tier3b'); subs.push('breakeven'); }
            const badgeText = (ratchetOn && beOn) ? 'RATCHET + BE' : (ratchetOn ? 'RATCHET ARMED' : 'BE ARMED');
            return {
                isAutoArmed: true,
                source: 'armed',
                badgeText,
                tiers,
                subs,
                sub: subs[0] || null,
                label: badgeText,
                detail: `Peak +${peakP.toFixed(2)}%`,
                color: ratchetOn ? '#10b981' : '#06b6d4',
                key: `armed|fallback|${tiers.join(',')}`,
            };
        }
    }

    if (ruleCfg.stop_loss_enabled && pnlP !== null) {
        const inGrace = ruleCfg.min_hold_minutes > 0 && holdM < ruleCfg.min_hold_minutes;
        const softBreach = ruleCfg.stop_loss_pct > 0 && pnlP < -ruleCfg.stop_loss_pct;
        const hardBreach = ruleCfg.stop_loss_hard_pct > 0 && pnlP < -ruleCfg.stop_loss_hard_pct;
        if (inGrace && (softBreach || hardBreach)) {
            return {
                isAutoArmed: true,
                source: 'armed',
                badgeText: 'SL GRACE',
                tiers: _dynExitEnabledSlTiers(ruleCfg),
                subs: ['grace'],
                sub: 'grace',
                label: 'Dynamic SL GRACE',
                detail: `${ruleCfg.min_hold_minutes}m grace window active`,
                color: '#818cf8',
                key: 'armed|fallback|SL_GRACE',
            };
        }
        if (!inGrace && (hardBreach || softBreach)) {
            const slTiers = hardBreach ? ['tier4a', ...(softBreach ? ['tier4b'] : [])] : ['tier4b'];
            return {
                isAutoArmed: true,
                source: 'armed',
                badgeText: hardBreach ? 'HARD SL' : 'SL WATCH',
                tiers: slTiers,
                subs: [],
                sub: null,
                label: hardBreach ? 'Hard Stop-Loss Zone' : 'Soft Stop-Loss Watch',
                detail: `P/L ${pnlP.toFixed(2)}%`,
                color: hardBreach ? '#ef4444' : '#fb7185',
                key: `armed|fallback|${slTiers.join(',')}`,
            };
        }
    }
    return null;
}

function _buildDynExitDefaultReadoutHtml(st, autoArmed, pinned) {
    const hasContract = Boolean(st && st.points && st.points.length);
    const is5s = Boolean(st && st.resolution === '5s');
    if (autoArmed) {
        const col = autoArmed.color || '#38bdf8';
        if (pinned) {
            return `
                <span class="px-1.5 py-0.5 rounded bg-cyan-500/15 text-cyan-200 border border-cyan-500/40 text-[9px] font-bold mr-2 shrink-0">SELECTED</span>
                <span class="text-slate-100 font-semibold truncate">${escSvg(pinned.label || 'Tier')}</span>
                <button type="button" onclick="clearDynExitLinkPin(event)" class="ml-2 px-1.5 py-0.5 rounded bg-indigo-500/20 hover:bg-indigo-500/35 text-indigo-200 border border-indigo-400/45 text-[9px] font-bold mono transition cursor-pointer shrink-0">Restore Armed (${escSvg(autoArmed.badgeText || 'ARMED')})</button>
                <span class="text-slate-500 ml-2">${hasContract ? `Hover curve for ${is5s ? '5s tick' : 'minute'} P/L` : 'Click another tier to switch'}</span>
            `;
        }
        const tierListTxt = (autoArmed.tiers || []).map((t) => t.toUpperCase()).join(' & ');
        return `
            <span class="px-1.5 py-0.5 rounded text-[9px] font-bold border mr-2 shrink-0" style="color:${escSvg(col)};border-color:${escSvg(col)}66;background-color:rgba(15,23,42,0.9);">${escSvg(autoArmed.badgeText || 'ARMED')}</span>
            <span class="text-slate-200 font-semibold">${escSvg(tierListTxt || autoArmed.label || 'Armed Tier')} highlighted</span>
            <span class="text-slate-500 mx-1.5">&middot;</span>
            <span class="text-slate-400">${hasContract ? `Hover curve for ${is5s ? '5s tick' : 'minute'} P/L · Click any Tier card or badge to highlight` : 'Click any Tier card or badge to highlight'}</span>
        `;
    }
    if (hasContract) {
        return `<span class="text-slate-500">Hover the contract curve for ${is5s ? '5s tick' : 'minute'} P/L, or hover any threshold badge / Tier card to cross-highlight (click to pin).</span>`;
    }
    return `<span class="text-slate-500">No contract selected. Hover any threshold badge or Tier card to cross-highlight relationships (click to pin).</span>`;
}

function _syncDynExitDefaultReadout() {
    if (_dynExitMapActiveHoverIdx !== null || _dynExitReplay.active) return;
    const readout = document.getElementById('dynExitMapHoverReadout');
    if (!readout) return;
    readout.innerHTML = _buildDynExitDefaultReadoutHtml(_dynExitMapHoverState, _dynExitMapAutoArmed, _dynExitMapLinkPinned);
}

function onDynExitMapLeave() {
    _dynExitMapActiveHoverIdx = null;
    const grp = document.getElementById('dynExitMapCrosshair');
    if (grp) grp.style.display = 'none';
    if (_dynExitReplay.active) {
        _applyDynExitReplayFrame();
        return;
    }
    _syncDynExitDefaultReadout();
}

function _extractDynLinkPayload(el, source) {
    if (!el || typeof el.getAttribute !== 'function') return null;
    const tiers = (el.getAttribute('data-dyn-tiers') || el.getAttribute('data-dyn-tier') || '')
        .split(',')
        .map((s) => s.trim())
        .filter(Boolean);
    if (!tiers.length) return null;
    const subVal = (el.getAttribute('data-dyn-sub') || '').trim() || null;
    return {
        source: source || 'left',
        tiers,
        subs: subVal ? [subVal] : [],
        sub: subVal,
        itemId: (el.getAttribute('data-dyn-item-id') || '').trim() || null,
        loopId: (el.getAttribute('data-dyn-loop-id') || '').trim() || null,
        label: (el.getAttribute('data-dyn-label') || '').trim(),
        shortLabel: (el.getAttribute('data-dyn-short-label') || '').trim(),
        detail: (el.getAttribute('data-dyn-detail') || '').trim(),
        color: (el.getAttribute('data-dyn-color') || '#38bdf8').trim(),
        key: `${source || 'left'}|${tiers.join(',')}|${el.getAttribute('data-dyn-item-id') || el.getAttribute('data-dyn-loop-id') || el.getAttribute('data-dyn-sub') || ''}`,
    };
}

function onDynExitLinkEnter(el, source) {
    if (_dynExitMapAutoArmed) return;
    const payload = _extractDynLinkPayload(el, source);
    if (!payload) return;
    _dynExitMapLinkHover = payload;
    _applyDynExitMapLinkedHighlight();
}

function onDynExitLinkLeave() {
    if (_dynExitMapAutoArmed) {
        if (_dynExitMapLinkHover) {
            _dynExitMapLinkHover = null;
            _applyDynExitMapLinkedHighlight();
        }
        return;
    }
    _dynExitMapLinkHover = null;
    _applyDynExitMapLinkedHighlight();
}

function onDynExitLinkClick(el, source, evt) {
    if (evt && typeof evt.stopPropagation === 'function') evt.stopPropagation();
    const payload = _extractDynLinkPayload(el, source);
    if (!payload) return;
    if (_dynExitMapLinkPinned && _dynExitMapLinkPinned.key === payload.key) {
        _dynExitMapLinkPinned = null;
    } else {
        _dynExitMapLinkPinned = payload;
    }
    _applyDynExitMapLinkedHighlight();
}

function clearDynExitLinkPin(evt) {
    if (evt && typeof evt.stopPropagation === 'function') evt.stopPropagation();
    _dynExitMapLinkPinned = null;
    _dynExitMapLinkHover = null;
    _applyDynExitMapLinkedHighlight();
}

function _applyDynExitMapLinkedHighlight() {
    const body = document.getElementById('dynExitMapBody');
    if (!body) return;
    const hasArmed = Boolean(_dynExitMapAutoArmed);
    if (hasArmed) _dynExitMapLinkHover = null;
    body.classList.toggle('dyn-armed-mode', hasArmed);

    const active = hasArmed
        ? (_dynExitMapLinkPinned || _dynExitMapAutoArmed)
        : (_dynExitMapLinkHover || _dynExitMapLinkPinned);
    const isAutoArmedActive = Boolean(hasArmed && !_dynExitMapLinkPinned && _dynExitMapAutoArmed);
    const isClickedWhileArmed = Boolean(hasArmed && _dynExitMapLinkPinned);
    const isPinnedOnly = Boolean(!hasArmed && !_dynExitMapLinkHover && _dynExitMapLinkPinned);
    const popup = document.getElementById('dynExitMapLinkPopup');

    const hintEl = document.getElementById('dynExitPriorityHint');
    const restoreBtn = document.getElementById('btnDynExitRestoreArmed');
    if (hintEl) {
        if (isAutoArmedActive) {
            hintEl.textContent = `Auto-highlighting armed tier (${_dynExitMapAutoArmed.badgeText || 'ARMED'}). Rollover disabled — click any tier to highlight.`;
        } else if (isClickedWhileArmed) {
            hintEl.textContent = `Showing clicked tier. Click again or Restore Armed (${_dynExitMapAutoArmed.badgeText || 'ARMED'}).`;
        } else {
            hintEl.textContent = 'First qualifying tier wins. Hover any tier or chart badge to cross-highlight (click to pin).';
        }
    }
    if (restoreBtn) {
        restoreBtn.classList.toggle('hidden', !isClickedWhileArmed);
    }
    _syncDynExitDefaultReadout();

    if (!active) {
        body.classList.remove('dyn-has-highlight');
        body.querySelectorAll('.dyn-svg-item').forEach((el) => {
            el.classList.remove('is-dyn-highlighted', 'is-dyn-primary', 'is-dyn-sibling');
        });
        body.querySelectorAll('.dyn-tier-card').forEach((card) => {
            card.classList.remove('is-dyn-highlighted');
            const pill = card.querySelector('.dyn-tier-match-pill');
            if (pill) pill.classList.add('hidden');
        });
        body.querySelectorAll('.dyn-sub-chip').forEach((ch) => ch.classList.remove('is-sub-active'));
        body.querySelectorAll('.dyn-legend-chip').forEach((ch) => ch.classList.remove('is-dyn-highlighted'));
        body.querySelectorAll('.dyn-loop-card').forEach((lc) => lc.classList.remove('is-dyn-highlighted'));
        if (popup) popup.classList.add('hidden');
        return;
    }

    body.classList.add('dyn-has-highlight');
    const tierSet = new Set(active.tiers || []);
    const activeSubs = Array.isArray(active.subs) && active.subs.length
        ? active.subs
        : (active.sub ? [active.sub] : []);
    const matchedSvgLabels = [];
    const seenSvgLabels = new Set();
    let matchedSvgCount = 0;

    // 1) Highlight matching Left SVG ladder items & zones
    body.querySelectorAll('.dyn-svg-item').forEach((el) => {
        const elTiers = (el.getAttribute('data-dyn-tiers') || '').split(',').filter(Boolean);
        const matchesTier = elTiers.some((t) => tierSet.has(t));
        el.classList.remove('is-dyn-highlighted', 'is-dyn-primary', 'is-dyn-sibling');
        if (!matchesTier) return;

        const isInteractive = el.getAttribute('data-dyn-interactive') === 'true';
        const lbl = (el.getAttribute('data-dyn-label') || '').trim();
        if (isInteractive) {
            matchedSvgCount += 1;
            if (lbl && !seenSvgLabels.has(lbl)) {
                seenSvgLabels.add(lbl);
                matchedSvgLabels.push(lbl);
            }
        }

        if (active.source === 'left') {
            const elItemId = (el.getAttribute('data-dyn-item-id') || '').trim();
            const elSub = (el.getAttribute('data-dyn-sub') || '').trim();
            const isExact = Boolean(active.itemId && elItemId === active.itemId)
                || Boolean(active.sub === 'breakeven' && elSub === 'breakeven')
                || Boolean(!active.itemId && active.sub && elSub === active.sub);
            if (isExact) {
                el.classList.add('is-dyn-highlighted', 'is-dyn-primary');
            } else if (active.itemId || active.sub) {
                el.classList.add('is-dyn-sibling');
            } else {
                el.classList.add('is-dyn-highlighted');
            }
        } else if (active.source === 'armed') {
            const elSub = (el.getAttribute('data-dyn-sub') || '').trim();
            if (activeSubs.length && elSub && activeSubs.includes(elSub)) {
                el.classList.add('is-dyn-highlighted', 'is-dyn-primary');
            } else {
                el.classList.add('is-dyn-highlighted');
            }
        } else {
            el.classList.add('is-dyn-highlighted');
        }
    });

    // 2) Highlight matching top mini-legend chips
    body.querySelectorAll('.dyn-legend-chip').forEach((ch) => {
        const chTiers = (ch.getAttribute('data-dyn-tiers') || '').split(',').filter(Boolean);
        ch.classList.toggle('is-dyn-highlighted', chTiers.some((t) => tierSet.has(t)));
    });

    // 3) Highlight matching Right Evaluation Priority Tier cards & sub-parameter chips
    const matchedTierCodes = [];
    body.querySelectorAll('.dyn-tier-card').forEach((card) => {
        const tId = (card.getAttribute('data-dyn-tier') || '').trim();
        const isMatch = tierSet.has(tId);
        card.classList.toggle('is-dyn-highlighted', isMatch);
        if (isMatch) {
            const code = (card.getAttribute('data-dyn-code') || tId.toUpperCase()).trim();
            matchedTierCodes.push(code);
        }
        const pill = card.querySelector('.dyn-tier-match-pill');
        if (pill) {
            if (isMatch) {
                if (isAutoArmedActive) {
                    pill.textContent = `ARMED · ${active.badgeText || 'ACTIVE'}`;
                } else if (isClickedWhileArmed) {
                    if (active.source === 'left') {
                        pill.textContent = `← ${active.label || 'On Chart'}`;
                    } else if (active.source === 'loop') {
                        pill.textContent = `← ${active.shortLabel || 'Loop'}`;
                    } else {
                        pill.textContent = matchedSvgCount > 0 ? `SELECTED · ${matchedSvgCount} ON CHART` : 'SELECTED';
                    }
                } else if (active.source === 'left') {
                    pill.textContent = `← ${active.label || 'On Chart'}`;
                } else if (active.source === 'loop') {
                    pill.textContent = `← ${active.shortLabel || 'Loop'}`;
                } else if (isPinnedOnly) {
                    pill.textContent = matchedSvgCount > 0 ? `PINNED · ${matchedSvgCount} ON CHART` : 'PINNED';
                } else {
                    pill.textContent = matchedSvgCount > 0 ? `← ${matchedSvgCount} ON CHART` : 'NO LINE ON CHART';
                }
                pill.classList.remove('hidden');
            } else {
                pill.classList.add('hidden');
            }
        }
        card.querySelectorAll('.dyn-sub-chip').forEach((chip) => {
            const chipSub = (chip.getAttribute('data-dyn-sub-chip') || '').trim();
            chip.classList.toggle('is-sub-active', Boolean(isMatch && activeSubs.length && activeSubs.includes(chipSub)));
        });
    });

    // 4) Highlight active Execution Loop card (if loop hover/pin)
    body.querySelectorAll('.dyn-loop-card').forEach((lc) => {
        const lId = (lc.getAttribute('data-dyn-loop-id') || '').trim();
        lc.classList.toggle('is-dyn-highlighted', Boolean(active.source === 'loop' && active.loopId === lId));
    });

    // 5) Render contextual relationship popup over the top-left of the SVG plot area ONLY when no tier is armed
    if (popup) {
        if (hasArmed) {
            popup.classList.add('hidden');
            return;
        }
        const col = active.color || '#38bdf8';
        const dirBadge = isPinnedOnly
            ? 'PINNED'
            : (active.source === 'right' ? 'PRIORITY → CHART' : (active.source === 'loop' ? 'LOOP → TIERS & CHART' : 'CHART → PRIORITY'));
        let detailLine = '';
        if (active.source === 'right') {
            if (matchedSvgLabels.length > 0) {
                const shown = matchedSvgLabels.slice(0, 4).join(' · ');
                const extra = matchedSvgLabels.length > 4 ? ` (+${matchedSvgLabels.length - 4} more)` : '';
                detailLine = `<span class="text-slate-400">On ladder:</span> <span class="text-slate-100">${escSvg(shown + extra)}</span>`;
            } else {
                detailLine = `<span class="text-amber-300">Not plotted on ladder:</span> <span class="text-slate-300">${escSvg(active.detail || 'Rule currently disabled or time-only')}</span>`;
            }
        } else if (active.source === 'loop') {
            detailLine = `<span class="text-slate-300">${escSvg(active.detail)}</span> <span class="text-slate-400">(${matchedSvgCount} chart item${matchedSvgCount === 1 ? '' : 's'})</span>`;
        } else {
            const tiersText = matchedTierCodes.length ? matchedTierCodes.join(' & ') : 'Priority Rule';
            detailLine = `<span class="text-slate-400">Matched:</span> <strong class="text-white">${escSvg(tiersText)}</strong>${active.detail ? ` <span class="text-slate-500">&middot;</span> <span class="text-slate-300">${escSvg(active.detail)}</span>` : ''}`;
        }

        popup.style.borderColor = col;
        popup.style.boxShadow = `0 10px 28px -6px rgba(2,6,23,0.9), 0 0 0 1px ${col}66`;
        popup.innerHTML = `
            <div class="flex items-center justify-between gap-2">
                <div class="flex items-center gap-1.5 min-w-0">
                    <span class="text-[8.5px] font-bold uppercase tracking-wider mono px-1.5 py-0.5 rounded bg-slate-900 border border-slate-700 shrink-0" style="color:${escSvg(col)};border-color:${escSvg(col)}66;">${escSvg(dirBadge)}</span>
                    <span class="text-[10.5px] font-bold text-white mono truncate">${escSvg(active.label || 'Linked Rule')}</span>
                </div>
                ${_dynExitMapLinkPinned ? `<button type="button" onclick="clearDynExitLinkPin(event)" class="pointer-events-auto px-2 py-0.5 rounded bg-cyan-500/15 hover:bg-cyan-500/30 text-cyan-300 border border-cyan-500/35 text-[10px] font-semibold mono transition whitespace-nowrap cursor-pointer shrink-0" title="Clear pinned highlight">Unpin &times;</button>` : ''}
            </div>
            <div class="text-[9.5px] mono leading-snug mt-1 text-slate-300 break-words">${detailLine}</div>
        `;
        popup.classList.remove('hidden');
    }
}

function _buildDynExitTargetOptions() {
    const hist = latestOptionHistory || { open_contracts: [], closed_contracts: [] };
    const openList = hist.open_contracts || [];
    const closedList = hist.closed_contracts || [];
    const opts = [];
    openList.forEach((c) => {
        const pnl = safeNum(c.pnl_pct);
        opts.push({
            val: `open:${c.contract}`,
            label: `[OPEN] ${c.contract} (${pnl !== null ? (pnl >= 0 ? '+' : '') + pnl.toFixed(2) + '%' : '--'})`,
            item: c,
            isClosed: false,
        });
    });
    closedList.forEach((c) => {
        const pnl = safeNum(c.total_pnl_pct);
        opts.push({
            val: `closed:${c.trade_id}`,
            label: `[CLOSED] ${c.contract} (${pnl !== null ? (pnl >= 0 ? '+' : '') + pnl.toFixed(2) + '%' : '--'})`,
            item: c,
            isClosed: true,
        });
    });
    if (_dynExitRatchetPreviewTarget && _dynExitRatchetPreviewTarget.val) {
        const pv = _dynExitRatchetPreviewTarget;
        if (!opts.some((o) => o.val === pv.val)) {
            opts.unshift(pv);
        }
    }
    return opts;
}

function _resolveDynExitOption(opts, targetKey) {
    if (!opts || !opts.length || targetKey === '__rules_only__') return null;
    if (!targetKey) return opts[0] || null;
    let match = opts.find((o) => o.val === targetKey) || null;
    if (!match) {
        match = opts.find((o) => o.val === `open:${targetKey}` || o.val === `closed:${targetKey}`) || null;
    }
    if (!match) {
        match = opts.find((o) => o.item && (String(o.item.trade_id || '') === String(targetKey) || String(o.item.contract || '') === String(targetKey))) || null;
    }
    return match || opts[0] || null;
}

function renderDynamicExitRulesModal() {
    const modal = document.getElementById('dynamicExitRulesModal');
    const body = document.getElementById('dynExitMapBody');
    const selEl = document.getElementById('dynExitMapContractSelect');
    const modeBadge = document.getElementById('dynExitMapModeBadge');
    const syncBadge = document.getElementById('dynExitMapSyncBadge');
    const subtitleEl = document.getElementById('dynExitMapSubtitle');
    const btnTrade = document.getElementById('btnDynExitParmsTrade');
    const btnLive = document.getElementById('btnDynExitParmsLive');
    if (!modal || !body || modal.classList.contains('hidden')) return;
    _dynExitSyncBackButton();

    const liveCfg = _resolveActiveExitRulesConfig();
    const os = latestOptionSellerStatus || {};
    const opts = _buildDynExitTargetOptions();

    // Resolve active selection cleanly without locking into rules-only before /api/option-history arrives
    const activeOpt = _resolveDynExitOption(opts, _dynExitMapSelectedTarget);
    if (activeOpt) {
        _dynExitMapSelectedTarget = activeOpt.val;
        _dynExitMapLastContractTarget = activeOpt.val;
    }
    const effectiveSelectVal = activeOpt ? activeOpt.val : '__rules_only__';
    if (selEl) {
        const nextOptsHtml = [
            ...opts.map((o) => `<option value="${escSvg(o.val)}"${o.val === effectiveSelectVal ? ' selected' : ''}>${escSvg(o.label)}</option>`),
            `<option value="__rules_only__"${effectiveSelectVal === '__rules_only__' ? ' selected' : ''}>No Contract (Thresholds Only)</option>`,
        ].join('');
        if (selEl.dataset.lastOpts !== nextOptsHtml) {
            selEl.innerHTML = nextOptsHtml;
            selEl.dataset.lastOpts = nextOptsHtml;
        }
        selEl.value = effectiveSelectVal;
    }

    const selectedContract = activeOpt ? activeOpt.item : null;
    const isClosed = activeOpt ? activeOpt.isClosed : false;
    const snapMeta = _extractContractParmsSnapshotMeta(selectedContract, isClosed);
    if (snapMeta.hasSnapshot && snapMeta.snapId) {
        _ensureFullParmsSnapshotLoaded(snapMeta.snapId);
    }
    const fullSnapEntry = snapMeta.snapId ? _dynExitParmsSnapshotCache[snapMeta.snapId] : null;
    const fullSnap = (fullSnapEntry && fullSnapEntry.status === 'loaded') ? fullSnapEntry.snapshot : null;
    const tradeCfg = snapMeta.hasSnapshot
        ? _buildExitRulesConfigFromSnapshot(snapMeta.inlineSnap, fullSnap, liveCfg)
        : null;

    // Resolve effective source: closed contracts default to At-Trade snapshot (when available);
    // open contracts & Rules Only default to Current Live (while still allowing manual toggle).
    const wantTrade = (_dynExitMapParmsSource === 'trade')
        || (_dynExitMapParmsSource === 'auto' && isClosed && snapMeta.hasSnapshot);
    const usingTradeSnapshot = Boolean(wantTrade && tradeCfg);
    const cfg = usingTradeSnapshot ? tradeCfg : liveCfg;
    const parmDiffs = tradeCfg ? _diffExitRulesConfigs(tradeCfg, liveCfg) : [];

    // Avoid rebuilding 2400-7200 point SVG & replay tables on background telemetry polls during active closed replay
    const selHistLen = (selectedContract && Array.isArray(selectedContract.history)) ? selectedContract.history.length : 0;
    const selFastLen = (selectedContract && Array.isArray(selectedContract.fast_history)) ? selectedContract.fast_history.length : 0;
    const closedRenderKey = (isClosed && selectedContract)
        ? [
            effectiveSelectVal,
            selHistLen,
            selFastLen,
            usingTradeSnapshot ? 'trade' : 'live',
            snapMeta.snapId || '',
            fullSnapEntry ? fullSnapEntry.status : '',
            _dynExitMapResolution,
            _dynExitMapWindowMin,
            _dynExitPanicBanner ? String(_dynExitPanicBanner.message || '') : '',
            JSON.stringify(cfg),
        ].join('|')
        : '';
    if (
        isClosed
        && _dynExitReplay.playing
        && closedRenderKey
        && body.dataset.lastClosedRenderKey === closedRenderKey
        && _dynExitMapHoverState
        && _dynExitMapHoverState.isClosed
    ) {
        _applyDynExitReplayFrame();
        if (_dynExitMapActiveHoverIdx !== null) {
            _applyDynExitMapHoverByIndex(_dynExitMapActiveHoverIdx);
        }
        _applyDynExitMapLinkedHighlight();
        return;
    }

    // Sync At-Trade / Current Live toggle buttons
    if (btnTrade && btnLive) {
        const tradeDisabled = !selectedContract || !snapMeta.hasSnapshot;
        btnTrade.disabled = tradeDisabled;
        if (tradeDisabled) {
            btnTrade.className = 'px-2 py-0.5 rounded-md font-semibold transition text-slate-600 cursor-not-allowed';
            btnTrade.title = selectedContract
                ? 'No parms.ini snapshot was recorded on this legacy contract'
                : 'Select a contract to inspect its at-trade parms.ini snapshot';
        } else if (usingTradeSnapshot) {
            btnTrade.className = 'px-2 py-0.5 rounded-md font-semibold transition bg-amber-500/25 text-amber-200 border border-amber-500/50';
            btnTrade.title = `Showing parms.ini snapshot recorded ${snapMeta.timingLabel || 'at trade time'}${snapMeta.snapId ? ` (#${snapMeta.snapId})` : ''}`;
        } else {
            btnTrade.className = 'px-2 py-0.5 rounded-md font-semibold transition text-slate-400 hover:text-amber-200';
            btnTrade.title = `Switch to parms.ini recorded ${snapMeta.timingLabel || 'at trade time'}${snapMeta.snapId ? ` (#${snapMeta.snapId})` : ''}`;
        }
        if (!usingTradeSnapshot) {
            btnLive.className = 'px-2 py-0.5 rounded-md font-semibold transition bg-cyan-600/25 text-cyan-200 border border-cyan-500/40';
        } else {
            btnLive.className = 'px-2 py-0.5 rounded-md font-semibold transition text-slate-400 hover:text-cyan-200';
        }
    }

    const btnOhShit = document.getElementById('btnDynExitOhShit');
    const btnOhShitDryTag = document.getElementById('btnDynExitOhShitDryTag');
    const osSellerMode = String(os.mode || '').trim().toLowerCase();
    const isSellerDryRun = Boolean(os.dry_run || osSellerMode === 'dry_run');
    if (selectedContract && !isClosed && selectedContract.contract) {
        _ohShitTargetContract = {
            contract: String(selectedContract.contract),
            underlying: String(selectedContract.underlying || ''),
            qty: selectedContract.qty ?? 1,
            current_price: safeNum(selectedContract.current_price),
            pnl_pct: safeNum(selectedContract.pnl_pct),
            pnl_dollars: safeNum(selectedContract.pnl_dollars),
        };
        if (btnOhShit) {
            btnOhShit.classList.remove('hidden');
            btnOhShit.disabled = false;
            btnOhShit.title = isSellerDryRun
                ? `Simulate MARKET sell for ${selectedContract.contract} ([option_seller] dry_run = true)`
                : `PANIC SELL: Immediately sell ${selectedContract.contract} at MARKET`;
        }
        if (btnOhShitDryTag) {
            btnOhShitDryTag.classList.toggle('hidden', !isSellerDryRun);
        }
    } else {
        _ohShitTargetContract = null;
        if (btnOhShit) {
            btnOhShit.classList.add('hidden');
            btnOhShit.disabled = true;
            btnOhShit.title = selectedContract && isClosed
                ? 'Contract is already closed'
                : 'Select an open contract to panic-sell at market';
        }
        if (btnOhShitDryTag) {
            btnOhShitDryTag.classList.add('hidden');
        }
    }

    const mb = _fmtDynamicModeBadge(cfg.dynamic_rules_mode);
    if (modeBadge) {
        modeBadge.textContent = mb.label;
        modeBadge.className = `inline-flex items-center px-2 py-0.5 rounded border text-[10px] mono font-semibold uppercase tracking-wide cursor-default select-none whitespace-nowrap ${mb.cls}`;
        modeBadge.title = mb.desc;
    }

    if (subtitleEl) {
        if (usingTradeSnapshot) {
            subtitleEl.textContent = `Showing [option_seller] parms.ini snapshot recorded ${snapMeta.timingLabel || 'at trade time'}${snapMeta.snapId ? ` (#${snapMeta.snapId})` : ''} · toggle Active parms.ini to compare against today's settings`;
        } else if (selectedContract && isClosed && snapMeta.hasSnapshot) {
            subtitleEl.textContent = `Overlaying ACTIVE parms.ini on closed contract 1m P/L% history (what-if comparison vs. At-Trade snapshot)`;
        } else {
            subtitleEl.textContent = `Live [option_seller] threshold ladder, parameter relationships, Tier 0–5 evaluation order, and minute-by-minute contract P/L tracking`;
        }
    }

    const dynMap = os.dynamic_rules_by_symbol || {};
    const liveDyn = (selectedContract && !isClosed && !usingTradeSnapshot)
        ? (dynMap[selectedContract.contract] || dynMap[String(selectedContract.contract || '').toUpperCase()] || null)
        : null;

    const selFastTicks = (selectedContract && Array.isArray(selectedContract.fast_history))
        ? selectedContract.fast_history.length
        : 0;
    if (syncBadge) {
        const dynPillBase = 'inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full text-[10px] mono font-semibold border whitespace-nowrap';
        const staticTagCls = 'inline-flex items-center px-2 py-0.5 rounded bg-slate-900/90 text-slate-300 border border-dashed border-slate-500/75 text-[10px] mono font-semibold tracking-wide cursor-default select-none whitespace-nowrap';
        if (usingTradeSnapshot) {
            syncBadge.textContent = `at-trade parms${snapMeta.snapId ? ` #${snapMeta.snapId.slice(0, 8)}` : ''}`;
            syncBadge.className = staticTagCls;
        } else if (selectedContract && !isClosed && _dynExitMapResolution === '5s') {
            const label = selFastTicks > 0
                ? `5s live (${selFastTicks} tick${selFastTicks === 1 ? '' : 's'})`
                : '5s live (awaiting tick)';
            syncBadge.innerHTML = `<span class="w-1.5 h-1.5 rounded-full bg-emerald-400 shrink-0"></span><span>${escSvg(label)}</span>`;
            syncBadge.className = `${dynPillBase} bg-emerald-500/15 text-emerald-300 border-emerald-500/40`;
        } else if (selectedContract && !isClosed) {
            const label = `1m + ${cfg.fast_pnl_exit_enabled ? '5s fast P/L' : '1m'} live`;
            syncBadge.innerHTML = `<span class="w-1.5 h-1.5 rounded-full bg-emerald-400 shrink-0"></span><span>${escSvg(label)}</span>`;
            syncBadge.className = `${dynPillBase} bg-emerald-500/15 text-emerald-300 border-emerald-500/40`;
        } else if (selectedContract && isClosed) {
            const label = snapMeta.hasSnapshot ? 'live overlay' : 'closed replay';
            syncBadge.innerHTML = `<span class="w-1.5 h-1.5 rounded-full bg-indigo-400 shrink-0"></span><span>${escSvg(label)}</span>`;
            syncBadge.className = `${dynPillBase} bg-indigo-500/15 text-indigo-300 border-indigo-500/40`;
        } else {
            syncBadge.textContent = 'live parms.ini';
            syncBadge.className = staticTagCls;
        }
    }

    const dynActive = cfg.dynamic_rules_mode === 'view_and_act' || cfg.dynamic_rules_mode === 'view_only';
    const tiers = cfg.dynamic_ratchet_tiers_parsed || [];
    const lowestTierPk = tiers.length ? tiers[0][0] : cfg.trailing_activation_pct;
    const effTsAct = (dynActive && tiers.length)
        ? (cfg.trailing_activation_pct > 0 ? Math.min(cfg.trailing_activation_pct, lowestTierPk) : lowestTierPk)
        : cfg.trailing_activation_pct;
    const ptBlocksDynamic = Boolean(
        cfg.profit_target_enabled && cfg.profit_target_pct > 0 && (
            (dynActive && effTsAct > 0 && cfg.profit_target_pct <= effTsAct)
            || (dynActive && cfg.dynamic_breakeven_activation_pct > 0 && cfg.profit_target_pct <= cfg.dynamic_breakeven_activation_pct)
            || (cfg.trailing_stop_enabled && cfg.trailing_activation_pct > 0 && cfg.profit_target_pct <= cfg.trailing_activation_pct)
        )
    );
    const clampedTiers = tiers.filter((t) => t[1] < cfg.dynamic_min_drawdown_floor_pct);

    // Live Contract Status Banner (when a contract is selected)
    let contractBannerHtml = '';
    let bannerMetrics = { pnlP: null, peakP: null, ddP: 0, holdM: null };
    if (selectedContract) {
        const pnlP = safeNum(isClosed ? selectedContract.total_pnl_pct : selectedContract.pnl_pct);
        const pnlD = safeNum(isClosed ? selectedContract.total_pnl_dollars : selectedContract.pnl_dollars);
        const pts = selectedContract.history || [];
        const peakFromPts = pts.length ? Math.max(...pts.map((p) => safeNum(p.pnl_pct) ?? -999)) : pnlP;
        const peakP = liveDyn && safeNum(liveDyn.peak_pnl_pct) !== null ? safeNum(liveDyn.peak_pnl_pct) : (peakFromPts > -900 ? peakFromPts : pnlP);
        const ddP = liveDyn && safeNum(liveDyn.drawdown_pct) !== null
            ? safeNum(liveDyn.drawdown_pct)
            : ((peakP !== null && pnlP !== null && peakP > pnlP) ? (((1 + peakP / 100) - (1 + pnlP / 100)) / (1 + peakP / 100)) * 100 : 0);
        const rawBuyMsB = selectedContract.purchased_at_utc ? Date.parse(selectedContract.purchased_at_utc) : NaN;
        const sellMsB = isClosed && selectedContract.sold_at_utc ? Date.parse(selectedContract.sold_at_utc) : NaN;
        const firstHistMsB = pts.length ? Date.parse(pts[0].timestamp || pts[0].minute_utc || '') : NaN;
        const lastHistMsB = pts.length ? Date.parse(pts[pts.length - 1].timestamp || pts[pts.length - 1].minute_utc || '') : NaN;
        const effBuyMsB = (Number.isFinite(rawBuyMsB) && Number.isFinite(firstHistMsB))
            ? Math.min(rawBuyMsB, firstHistMsB)
            : (Number.isFinite(rawBuyMsB) ? rawBuyMsB : firstHistMsB);
        const holdM = isClosed
            ? Math.max(
                safeNum(selectedContract.hold_minutes) ?? 0,
                (Number.isFinite(sellMsB) && Number.isFinite(effBuyMsB) && sellMsB > effBuyMsB) ? (sellMsB - effBuyMsB) / 60000 : 0,
                (Number.isFinite(lastHistMsB) && Number.isFinite(firstHistMsB) && lastHistMsB > firstHistMsB) ? (lastHistMsB - firstHistMsB) / 60000 : 0
            )
            : (Number.isFinite(effBuyMsB) ? Math.max(0, (Date.now() - effBuyMsB) / 60000) : pts.length);
        bannerMetrics = { pnlP, peakP, ddP, holdM };
        const sb = liveDyn ? _fmtDynamicStatusBadge(liveDyn.status, cfg.dynamic_rules_mode) : (isClosed ? { label: 'CLOSED TRADE', cls: 'bg-amber-500/20 text-amber-300 border-amber-500/40' } : { label: 'AWAITING 1M BAR', cls: 'bg-slate-800 text-slate-400 border-slate-700' });
        const mult = liveDyn && safeNum(liveDyn.adapt_mult) !== null ? safeNum(liveDyn.adapt_mult) : 1.0;
        const pnlCls = (pnlP ?? 0) >= 0 ? 'text-emerald-400' : 'text-rose-400';

        let parmsSourceBadgeHtml = '';
        if (usingTradeSnapshot) {
            const diffTooltip = parmDiffs.length
                ? parmDiffs.map((d) => `${d.key}: ${d.tradeVal} -> ${d.liveVal}`).join('\n')
                : 'Matches current live parms.ini';
            parmsSourceBadgeHtml = `
                <span class="text-[9.5px] px-1.5 py-0.5 rounded border font-bold bg-amber-500/15 text-amber-200 border-amber-500/40" title="${escSvg(diffTooltip)}">
                    PARMS: ${escSvg((snapMeta.timingLabel || 'AT-TRADE').toUpperCase())}${snapMeta.snapId ? ` #${escSvg(snapMeta.snapId.slice(0, 8))}` : ''}
                </span>
                ${parmDiffs.length ? `<button type="button" onclick="setDynamicExitMapParmsSource('live')" class="px-2 py-0.5 rounded bg-cyan-500/15 hover:bg-cyan-500/30 text-cyan-300 border border-cyan-500/35 text-[10px] font-semibold mono transition whitespace-nowrap cursor-pointer" title="${escSvg(diffTooltip)}">${parmDiffs.length} changed vs Live &rarr;</button>` : ''}
            `;
        } else if (snapMeta.hasSnapshot) {
            parmsSourceBadgeHtml = `
                <span class="text-[9.5px] px-1.5 py-0.5 rounded border font-bold bg-indigo-500/15 text-indigo-200 border-indigo-500/40">
                    PARMS: ACTIVE parms.ini${isClosed ? ' (WHAT-IF)' : ''}
                </span>
                ${parmDiffs.length ? `<button type="button" onclick="setDynamicExitMapParmsSource('trade')" class="px-2 py-0.5 rounded bg-cyan-500/15 hover:bg-cyan-500/30 text-cyan-300 border border-cyan-500/35 text-[10px] font-semibold mono transition whitespace-nowrap cursor-pointer">&larr; View At-Trade (${parmDiffs.length} diff)</button>` : ''}
            `;
        } else {
            parmsSourceBadgeHtml = `
                <span class="text-[9.5px] px-1.5 py-0.5 rounded border font-semibold bg-slate-800/80 text-slate-300 border-slate-700" title="Older trade predating parms.ini snapshot recording — showing active live parms.ini">
                    PARMS: ACTIVE parms.ini (NO TRADE SNAPSHOT)
                </span>
            `;
        }

        const fastPtsB = Array.isArray(selectedContract.fast_history) ? selectedContract.fast_history : [];
        const fastModeOn = _dynExitMapResolution === '5s' && fastPtsB.length >= 2;
        const holdTotalSecB = Math.max(0, Math.round(holdM * 60));
        const holdLabelB = fastModeOn
            ? (holdTotalSecB >= 60 ? `${Math.floor(holdTotalSecB / 60)}m ${String(holdTotalSecB % 60).padStart(2, '0')}s` : `${holdTotalSecB}s`)
            : fmtDurationMin(holdM);
        const lastFastIsoB = fastModeOn ? (fastPtsB[fastPtsB.length - 1].timestamp || '') : '';
        const lastFastClockB = lastFastIsoB ? fmtShortLocalTsWithSec(lastFastIsoB) : '';
        const holdCountSuffix = fastModeOn
            ? `(${fastPtsB.length} 5s ticks${lastFastClockB ? ` · last ${lastFastClockB}` : ''})`
            : `(${pts.length}m bars)`;

        const bannerPnlText = `${pnlP !== null ? (pnlP >= 0 ? '+' : '') + pnlP.toFixed(2) + '%' : '--'}${pnlD !== null ? ' (' + fmtSignedDollars(pnlD) + ')' : ''}`;
        const bannerPeakText = `${peakP !== null ? (peakP >= 0 ? '+' : '') + peakP.toFixed(2) + '%' : '--'}`;
        const bannerDdText = `-${ddP !== null ? ddP.toFixed(2) : '0.00'}%`;
        _dynExitReplay.finalBanner = isClosed ? {
            statusLabel: sb.label,
            statusCls: sb.cls,
            holdLabel: holdLabelB,
            holdSub: holdCountSuffix,
            pnlCls,
            pnlText: bannerPnlText,
            peakText: bannerPeakText,
            ddText: bannerDdText,
        } : null;

        contractBannerHtml = `
            <div class="px-3.5 py-2.5 rounded-xl bg-slate-950/75 border border-slate-800 flex flex-wrap items-center justify-between gap-2 text-[11px] mono">
                <div class="flex flex-wrap items-center gap-2">
                    <span class="font-extrabold text-white text-xs">${escSvg(selectedContract.contract)}</span>
                    <span id="dynBannerStatusBadge" class="text-[9.5px] px-1.5 py-0.5 rounded border font-bold ${sb.cls}">${escSvg(sb.label)}</span>
                    ${parmsSourceBadgeHtml}
                    <span class="text-slate-400">Hold: <strong id="dynBannerHoldVal" class="text-slate-200">${escSvg(holdLabelB)}</strong> <span id="dynBannerHoldSub">${escSvg(holdCountSuffix)}</span></span>
                </div>
                <div class="flex flex-wrap items-center gap-3">
                    <span>P/L: <strong id="dynBannerPnlVal" class="${pnlCls}">${escSvg(bannerPnlText)}</strong></span>
                    <span>Peak: <strong id="dynBannerPeakVal" class="text-emerald-300">${escSvg(bannerPeakText)}</strong></span>
                    <span>DD: <strong id="dynBannerDdVal" class="text-amber-300">${escSvg(bannerDdText)}</strong></span>
                    <span>Adapt: <strong class="text-slate-100">x${mult.toFixed(2)}</strong></span>
                </div>
            </div>
        `;
    } else {
        _dynExitReplay.finalBanner = null;
    }
    if (!isClosed && _dynExitReplay.active) {
        _resetDynExitReplayState();
    }

    const svgFooterSource = usingTradeSnapshot
        ? `At-Trade [option_seller] Thresholds (${snapMeta.timingLabel || 'Snapshot'}${snapMeta.snapId ? ` #${snapMeta.snapId.slice(0, 8)}` : ''})`
        : 'Current Live [option_seller] Thresholds (parms.ini)';
    const svgHtml = _buildDynamicExitRulesChartSvg(cfg, selectedContract, isClosed, liveDyn, svgFooterSource);
    _dynExitMapAutoArmed = _resolveAutoArmedDynHighlight(selectedContract, isClosed, liveDyn, cfg, usingTradeSnapshot);
    if (_dynExitMapAutoArmed) _dynExitMapLinkHover = null;

    // Helper for crisp parameter tags showing exact parms.ini key=<current value>
    const pTag = (name, val) => `<span class="text-slate-400 mono">(${escSvg(name)}=<span class="text-indigo-300 font-semibold">${escSvg(val)}</span>)</span>`;
    const forecastsVal = (Array.isArray(cfg.allowed_forecasts) && cfg.allowed_forecasts.length)
        ? cfg.allowed_forecasts.join(',')
        : 'none';

    // Tier 0-5 Evaluation Priority Cards with exact parms.ini key=<current value> on EVERY item
    // At rest (when nothing is armed, hovered, or clicked), all cards use calm neutral slate borders/badges;
    // vivid category colors & tints appear exclusively when highlighted (.is-dyn-highlighted).
    const neutralEnabledBorder = 'border-slate-700/75 bg-slate-950/55';
    const neutralDisabledBorder = 'border-slate-800/75 bg-slate-950/35 opacity-55';
    const neutralPill = 'dyn-tier-code-pill text-slate-300 border-slate-600/80 bg-slate-950';
    const tierCards = [
        {
            id: 'tier0',
            code: 'TIER 0',
            title: 'EOD Flatten [Fridays Only · Exit Open Contracts]',
            cadence: cfg.fast_pnl_exit_enabled ? '5s + 1m' : '1m only',
            enabled: cfg.eod_flatten_enabled,
            color: '#a855f7',
            bg: 'rgba(59,7,100,0.28)',
            ring: 'rgba(192,132,252,0.9)',
            glow: 'rgba(168,85,247,0.45)',
            summary: cfg.eod_flatten_enabled
                ? `Fridays-only time exit at ${cfg.eod_flatten_time_et} ET (force_market=${cfg.eod_flatten_force_market})`
                : 'Disabled (eod_flatten_enabled=false; Fridays only when enabled)',
            border: cfg.eod_flatten_enabled ? neutralEnabledBorder : neutralDisabledBorder,
            pill: neutralPill,
            detail: cfg.eod_flatten_enabled
                ? `<strong>Fridays only (US/Eastern)</strong> &middot; Exit at <strong>${escSvg(cfg.eod_flatten_time_et)} ET</strong> ${pTag('eod_flatten_time_et', cfg.eod_flatten_time_et)} · ${pTag('eod_flatten_enabled', 'true')} · ${pTag('eod_flatten_force_market', cfg.eod_flatten_force_market)} · ${pTag('eod_flatten_min_profit_hold_pct', cfg.eod_flatten_min_profit_hold_pct.toFixed(1))}`
                : `Disabled ${pTag('eod_flatten_enabled', 'false')} (hard-coded Fridays only when enabled)`,
        },
        {
            id: 'tier1',
            code: 'TIER 1',
            title: ptBlocksDynamic ? 'Fixed Profit Target [BLOCKING WALL]' : 'Fixed Profit Target',
            cadence: cfg.fast_pnl_exit_enabled ? '5s + 1m' : '1m only',
            enabled: cfg.profit_target_enabled && cfg.profit_target_pct > 0,
            color: '#f59e0b',
            bg: ptBlocksDynamic ? 'rgba(69,26,3,0.38)' : 'rgba(69,26,3,0.28)',
            ring: 'rgba(251,191,36,0.92)',
            glow: 'rgba(245,158,11,0.45)',
            summary: (cfg.profit_target_enabled && cfg.profit_target_pct > 0)
                ? `P/L >= +${cfg.profit_target_pct.toFixed(1)}% (profit_target_pct=${cfg.profit_target_pct.toFixed(1)})`
                : 'Disabled (profit_target_enabled=false) — winners run freely into Tiers 2 & 3',
            border: (cfg.profit_target_enabled && cfg.profit_target_pct > 0) ? neutralEnabledBorder : neutralDisabledBorder,
            pill: neutralPill,
            detail: (cfg.profit_target_enabled && cfg.profit_target_pct > 0)
                ? `P/L &ge; <strong>+${cfg.profit_target_pct.toFixed(1)}%</strong> ${pTag('profit_target_pct', cfg.profit_target_pct.toFixed(1))} · ${pTag('profit_target_enabled', 'true')}${ptBlocksDynamic ? ' · <span class="text-amber-300 font-semibold">Fires BEFORE Tiers 2 &amp; 3 can arm!</span>' : ''}`
                : `Disabled ${pTag('profit_target_enabled', 'false')} · ${pTag('profit_target_pct', cfg.profit_target_pct.toFixed(1))} — winners run freely into Tiers 2 &amp; 3`,
        },
        {
            id: 'tier2',
            code: 'TIER 2',
            title: 'RSI Overbought Take-Profit',
            cadence: '1m only',
            enabled: true,
            color: '#38bdf8',
            bg: 'rgba(8,47,73,0.28)',
            ring: 'rgba(56,189,248,0.92)',
            glow: 'rgba(56,189,248,0.42)',
            summary: cfg.take_profit_require_profit
                ? `RSI >= ${cfg.rsi_high.toFixed(1)} + bearish forecast + P/L >= +${cfg.take_profit_min_pnl_pct.toFixed(1)}%`
                : `RSI >= ${cfg.rsi_high.toFixed(1)} + bearish forecast (no P/L% floor required)`,
            border: neutralEnabledBorder,
            pill: neutralPill,
            detail: `RSI &ge; <strong>${cfg.rsi_high.toFixed(1)}</strong> ${pTag('rsi_high', cfg.rsi_high.toFixed(1))} + bearish forecast ${pTag('allowed_forecasts', forecastsVal)}${cfg.take_profit_require_profit ? ` + P/L &ge; <strong>+${cfg.take_profit_min_pnl_pct.toFixed(1)}%</strong> ${pTag('take_profit_min_pnl_pct', cfg.take_profit_min_pnl_pct.toFixed(1))} · ${pTag('take_profit_require_profit', 'true')}` : ` · ${pTag('take_profit_require_profit', 'false')}`}`,
        },
        {
            id: 'tier3a',
            code: 'TIER 3a',
            title: 'Dynamic Ratchet Trailing Stop',
            cadence: cfg.fast_pnl_exit_enabled ? '5s + 1m' : '1m only',
            enabled: cfg.trailing_stop_enabled,
            color: '#10b981',
            bg: 'rgba(2,44,34,0.28)',
            ring: 'rgba(52,211,153,0.92)',
            glow: 'rgba(16,185,129,0.45)',
            summary: cfg.trailing_stop_enabled
                ? `Ratchet (${cfg.dynamic_ratchet_tiers || 'none'}) · Static +${cfg.trailing_activation_pct.toFixed(1)}% / -${cfg.trailing_drawdown_pct.toFixed(1)}%`
                : 'Disabled (trailing_stop_enabled=false)',
            border: cfg.trailing_stop_enabled ? neutralEnabledBorder : neutralDisabledBorder,
            pill: neutralPill,
            detail: cfg.trailing_stop_enabled
                ? `${pTag('dynamic_rules_mode', cfg.dynamic_rules_mode)} · <span class="dyn-sub-chip" data-dyn-sub-chip="ratchet">${pTag('dynamic_ratchet_tiers', cfg.dynamic_ratchet_tiers || 'none')}</span> · <span class="dyn-sub-chip" data-dyn-sub-chip="static_ts">Static ${pTag('trailing_activation_pct', cfg.trailing_activation_pct.toFixed(1))} ${pTag('trailing_drawdown_pct', cfg.trailing_drawdown_pct.toFixed(1))}</span> · ${pTag('trailing_require_negative_velocity', cfg.trailing_require_negative_velocity)} · ${pTag('dynamic_vol_adapt_enabled', cfg.dynamic_vol_adapt_enabled)}`
                : `Disabled ${pTag('trailing_stop_enabled', 'false')}`,
        },
        {
            id: 'tier3b',
            code: 'TIER 3b',
            title: 'Break-Even',
            cadence: cfg.fast_pnl_exit_enabled ? '5s + 1m' : '1m only',
            enabled: Boolean(cfg.trailing_stop_enabled && dynActive && cfg.dynamic_breakeven_activation_pct > 0),
            color: '#06b6d4',
            bg: 'rgba(8,51,68,0.28)',
            ring: 'rgba(34,211,238,0.92)',
            glow: 'rgba(6,182,212,0.45)',
            summary: (cfg.trailing_stop_enabled && dynActive && cfg.dynamic_breakeven_activation_pct > 0)
                ? `Break-Even +${cfg.dynamic_breakeven_activation_pct.toFixed(1)}% -> +${cfg.dynamic_breakeven_floor_pct.toFixed(1)}% floor`
                : `Disabled (${!cfg.trailing_stop_enabled ? 'trailing_stop_enabled=false' : (!dynActive ? `dynamic_rules_mode=${cfg.dynamic_rules_mode}` : 'dynamic_breakeven_activation_pct=0')})`,
            border: (cfg.trailing_stop_enabled && dynActive && cfg.dynamic_breakeven_activation_pct > 0) ? neutralEnabledBorder : neutralDisabledBorder,
            pill: neutralPill,
            detail: (cfg.trailing_stop_enabled && dynActive && cfg.dynamic_breakeven_activation_pct > 0)
                ? `<span class="dyn-sub-chip" data-dyn-sub-chip="breakeven">Peak &ge; <strong>+${cfg.dynamic_breakeven_activation_pct.toFixed(1)}%</strong> ${pTag('dynamic_breakeven_activation_pct', cfg.dynamic_breakeven_activation_pct.toFixed(1))} arms <strong>+${cfg.dynamic_breakeven_floor_pct.toFixed(1)}%</strong> floor ${pTag('dynamic_breakeven_floor_pct', cfg.dynamic_breakeven_floor_pct.toFixed(1))}</span> · ${pTag('trailing_require_negative_velocity', cfg.trailing_require_negative_velocity)} · ${pTag('dynamic_rules_mode', cfg.dynamic_rules_mode)}`
                : `Disabled (${!cfg.trailing_stop_enabled ? pTag('trailing_stop_enabled', 'false') : (!dynActive ? pTag('dynamic_rules_mode', cfg.dynamic_rules_mode) : pTag('dynamic_breakeven_activation_pct', cfg.dynamic_breakeven_activation_pct.toFixed(1)))})`,
        },
        {
            id: 'tier4a',
            code: 'TIER 4a',
            title: 'Hard Emergency Stop-Loss',
            cadence: cfg.fast_pnl_exit_enabled ? '5s + 1m' : '1m only',
            enabled: cfg.stop_loss_enabled && cfg.stop_loss_hard_pct > 0,
            color: '#ef4444',
            bg: 'rgba(69,10,10,0.32)',
            ring: 'rgba(248,113,113,0.92)',
            glow: 'rgba(239,68,68,0.48)',
            summary: (cfg.stop_loss_enabled && cfg.stop_loss_hard_pct > 0)
                ? `P/L < -${cfg.stop_loss_hard_pct.toFixed(1)}% after ${cfg.min_hold_minutes}m grace (5s market)`
                : 'Disabled (stop_loss_enabled=false)',
            border: (cfg.stop_loss_enabled && cfg.stop_loss_hard_pct > 0) ? neutralEnabledBorder : neutralDisabledBorder,
            pill: neutralPill,
            detail: (cfg.stop_loss_enabled && cfg.stop_loss_hard_pct > 0)
                ? `P/L &lt; <strong>-${cfg.stop_loss_hard_pct.toFixed(1)}%</strong> ${pTag('stop_loss_hard_pct', cfg.stop_loss_hard_pct.toFixed(1))} <span class="dyn-sub-chip" data-dyn-sub-chip="grace">after <strong>${cfg.min_hold_minutes}m</strong> grace ${pTag('min_hold_minutes', cfg.min_hold_minutes)}</span> · ${pTag('stop_loss_force_market', cfg.stop_loss_force_market)} · ${pTag('stop_loss_enabled', 'true')}`
                : `Disabled ${pTag('stop_loss_enabled', cfg.stop_loss_enabled)} · ${pTag('stop_loss_hard_pct', cfg.stop_loss_hard_pct.toFixed(1))}`,
        },
        {
            id: 'tier4b',
            code: 'TIER 4b',
            title: 'Soft Stop-Loss',
            cadence: '1m only',
            enabled: cfg.stop_loss_enabled && cfg.stop_loss_pct > 0,
            color: '#fb7185',
            bg: 'rgba(76,5,25,0.28)',
            ring: 'rgba(251,113,133,0.92)',
            glow: 'rgba(244,63,94,0.45)',
            summary: (cfg.stop_loss_enabled && cfg.stop_loss_pct > 0)
                ? `P/L < -${cfg.stop_loss_pct.toFixed(1)}% for ${cfg.stop_loss_consecutive_minutes}m after ${cfg.min_hold_minutes}m grace`
                : 'Disabled (stop_loss_enabled=false)',
            border: (cfg.stop_loss_enabled && cfg.stop_loss_pct > 0) ? neutralEnabledBorder : neutralDisabledBorder,
            pill: neutralPill,
            detail: (cfg.stop_loss_enabled && cfg.stop_loss_pct > 0)
                ? `P/L &lt; <strong>-${cfg.stop_loss_pct.toFixed(1)}%</strong> ${pTag('stop_loss_pct', cfg.stop_loss_pct.toFixed(1))} <span class="dyn-sub-chip" data-dyn-sub-chip="grace">after <strong>${cfg.min_hold_minutes}m</strong> grace ${pTag('min_hold_minutes', cfg.min_hold_minutes)}</span> · ${pTag('stop_loss_consecutive_minutes', cfg.stop_loss_consecutive_minutes)} · ${pTag('stop_loss_require_kinematics', cfg.stop_loss_require_kinematics)}`
                : `Disabled ${pTag('stop_loss_enabled', cfg.stop_loss_enabled)} · ${pTag('stop_loss_pct', cfg.stop_loss_pct.toFixed(1))}`,
        },
        {
            id: 'tier5',
            code: 'TIER 5',
            title: 'Stagnant / Dead-Money Time-Stop',
            cadence: '1m only',
            enabled: cfg.stagnant_exit_enabled,
            color: '#94a3b8',
            bg: 'rgba(30,41,59,0.44)',
            ring: 'rgba(203,213,225,0.88)',
            glow: 'rgba(148,163,184,0.42)',
            summary: (() => {
                if (!cfg.stagnant_exit_enabled) return 'Disabled (stagnant_exit_enabled=false)';
                const loTxt = `${cfg.stagnant_exit_min_pnl_pct >= 0 ? '+' : ''}${cfg.stagnant_exit_min_pnl_pct.toFixed(1)}%`;
                const hiTxt = `${cfg.stagnant_exit_max_pnl_pct >= 0 ? '+' : ''}${cfg.stagnant_exit_max_pnl_pct.toFixed(1)}%`;
                return `Hold >= ${cfg.stagnant_exit_minutes}m with P/L flat between ${loTxt} and ${hiTxt}`;
            })(),
            border: cfg.stagnant_exit_enabled ? neutralEnabledBorder : neutralDisabledBorder,
            pill: neutralPill,
            detail: (() => {
                if (!cfg.stagnant_exit_enabled) return `Disabled ${pTag('stagnant_exit_enabled', 'false')}`;
                const loTxt = `${cfg.stagnant_exit_min_pnl_pct >= 0 ? '+' : ''}${cfg.stagnant_exit_min_pnl_pct.toFixed(1)}%`;
                const hiTxt = `${cfg.stagnant_exit_max_pnl_pct >= 0 ? '+' : ''}${cfg.stagnant_exit_max_pnl_pct.toFixed(1)}%`;
                return `Hold &ge; <strong>${cfg.stagnant_exit_minutes}m</strong> ${pTag('stagnant_exit_minutes', cfg.stagnant_exit_minutes)} AND P/L stayed flat between <strong>${loTxt}</strong> and <strong>${hiTxt}</strong> ${pTag('stagnant_exit_min_pnl_pct', cfg.stagnant_exit_min_pnl_pct.toFixed(1))} ${pTag('stagnant_exit_max_pnl_pct', cfg.stagnant_exit_max_pnl_pct.toFixed(1))} · ${pTag('stagnant_exit_require_nonpositive_velocity', cfg.stagnant_exit_require_nonpositive_velocity)} · ${pTag('stagnant_exit_enabled', 'true')}`;
            })(),
        },
    ];

    // Auto-detected parms.ini diagnostics
    const diagNotes = [];
    if (parmDiffs.length && selectedContract) {
        const diffChips = parmDiffs.map((d) => `<code>${escSvg(d.key)}: <span class="text-amber-300">${escSvg(d.tradeVal)}</span> &rarr; <span class="text-indigo-300">${escSvg(d.liveVal)}</span></code>`).join(' · ');
        diagNotes.push({
            cls: 'border-indigo-500/45 bg-indigo-950/25 text-indigo-100',
            html: `<strong>Parms changed since trade (${parmDiffs.length} diff${parmDiffs.length === 1 ? '' : 's'}, At-Trade &rarr; Current Live):</strong> ${diffChips}`,
        });
    }
    if (ptBlocksDynamic) {
        diagNotes.push({
            cls: 'border-amber-500/50 bg-amber-950/25 text-amber-200',
            html: `<strong>Profit Target wall (+${cfg.profit_target_pct.toFixed(1)}%) blocks Dynamic Rules:</strong> Because <code class="text-amber-300">profit_target_pct=${cfg.profit_target_pct.toFixed(1)}</code> sits at or below dynamic arming (+${effTsAct.toFixed(1)}%), Tier 1 sells winners before Ratchet or Break-Even can ever arm. Set <code class="text-emerald-300">profit_target_enabled=false</code> or raise <code class="text-emerald-300">profit_target_pct</code> above your tiers.`,
        });
    } else if (!cfg.profit_target_enabled) {
        diagNotes.push({
            cls: 'border-emerald-500/40 bg-emerald-950/20 text-emerald-200',
            html: `<strong>Fixed Profit Target is OFF (profit_target_enabled=false):</strong> Winners can run freely into Tier 2 (rsi_high=${cfg.rsi_high.toFixed(1)}), Tier 3a (Dynamic Ratchet arming at +${effTsAct.toFixed(1)}%), and Tier 3b (Break-Even at +${cfg.dynamic_breakeven_activation_pct.toFixed(1)}%).`,
        });
    }
    if (dynActive && clampedTiers.length) {
        const listStr = clampedTiers.map((t) => `${t[0]}:${t[1]}`).join(', ');
        diagNotes.push({
            cls: 'border-indigo-500/35 bg-indigo-950/20 text-indigo-100',
            html: `<strong>Minimum 1.5% drawdown floor active:</strong> Ratchet tier(s) <code>${escSvg(listStr)}</code> in <code>dynamic_ratchet_tiers=${escSvg(cfg.dynamic_ratchet_tiers)}</code> clamp to the <code>1.5%</code> noise floor in <code>dynamic_rules.py</code>.`,
        });
    }
    if (dynActive && !cfg.dynamic_vol_adapt_enabled) {
        diagNotes.push({
            cls: 'border-slate-700 bg-slate-900/60 text-slate-300',
            html: `<strong>Volatility/spread scaling OFF:</strong> <code>dynamic_vol_adapt_enabled=false</code> keeps <code>adapt_mult</code> locked at <code>x1.00</code>.`,
        });
    }

    const fastTicksCount = (selectedContract && Array.isArray(selectedContract.fast_history))
        ? selectedContract.fast_history.length
        : 0;
    const hasReplayable5s = fastTicksCount >= 2;
    if (_dynExitMapResolution === '5s' && selectedContract && !hasReplayable5s) {
        _dynExitMapResolution = '1m';
        _dynExitMapWindowMin = 0;
    }
    const is5sActive = _dynExitMapResolution === '5s' && hasReplayable5s;
    const replayPtsCount = (_dynExitMapHoverState && _dynExitMapHoverState.points) ? _dynExitMapHoverState.points.length : 0;
    if (_dynExitReplay.active && replayPtsCount > 0) {
        if (_dynExitReplay.lastTsMs !== null) {
            let bestI = 0;
            let bestDiff = Infinity;
            for (let i = 0; i < replayPtsCount; i++) {
                const ms = Date.parse(_dynExitMapHoverState.points[i].tsIso || '');
                if (Number.isFinite(ms)) {
                    const diff = Math.abs(ms - _dynExitReplay.lastTsMs);
                    if (diff < bestDiff) { bestDiff = diff; bestI = i; }
                }
            }
            _dynExitReplay.idx = bestI;
            _dynExitReplay.lastTsMs = null;
        }
        _dynExitReplay.idx = Math.max(0, Math.min(replayPtsCount - 1, Number(_dynExitReplay.idx ?? replayPtsCount - 1)));
    }
    const replayStartClock = (isClosed && replayPtsCount > 0)
        ? (is5sActive && _dynExitMapHoverState.points[0].isFastTick ? fmtShortLocalTsWithSec(_dynExitMapHoverState.points[0].tsIso) : fmtShortLocalTs(_dynExitMapHoverState.points[0].tsIso))
        : '';
    const replayEndClock = (isClosed && replayPtsCount > 0)
        ? (is5sActive && _dynExitMapHoverState.points[replayPtsCount - 1].isFastTick ? fmtShortLocalTsWithSec(_dynExitMapHoverState.points[replayPtsCount - 1].tsIso) : fmtShortLocalTs(_dynExitMapHoverState.points[replayPtsCount - 1].tsIso))
        : '';
    const replayResTitle = is5sActive
        ? 'Replaying recorded 5-second live ticks'
        : (hasReplayable5s
            ? 'Viewing 1-minute bars (switch top toggle to 5s for fast ticks)'
            : (fastTicksCount === 1
                ? 'Only 1 5s tick recorded — 5s replay needs >= 2 live 5s ticks recorded during hold; replaying 1m bars'
                : 'No 5s fast_history ticks were recorded for this contract — replaying 1m bars'));
    const replayBarHtml = (isClosed && selectedContract && replayPtsCount > 0) ? `
        <div id="dynExitReplayBar" class="rounded-lg border border-indigo-500/35 bg-slate-900/90 px-2.5 py-2 space-y-1.5 text-[10.5px] mono">
            <div class="flex flex-wrap items-center justify-between gap-2">
                <div class="flex flex-wrap items-center gap-1.5">
                    <button id="btnDynReplayToggle" type="button" onclick="toggleDynExitReplayPlay()" class="px-2.5 py-1 rounded-md font-bold transition cursor-pointer bg-cyan-500/20 text-cyan-200 border border-cyan-400/55 hover:bg-cyan-500/30">&#9654; Replay</button>
                    <button id="btnDynReplayStepBack" type="button" onclick="stepDynExitReplay(-1)" class="px-2 py-1 rounded-md font-bold bg-slate-800 hover:bg-slate-700 text-slate-200 border border-slate-700 transition cursor-pointer disabled:opacity-35 disabled:cursor-not-allowed" title="Step back 1 point">&#9664;</button>
                    <button id="btnDynReplayStepFwd" type="button" onclick="stepDynExitReplay(1)" class="px-2 py-1 rounded-md font-bold bg-slate-800 hover:bg-slate-700 text-slate-200 border border-slate-700 transition cursor-pointer disabled:opacity-35 disabled:cursor-not-allowed" title="Step forward 1 point">&#9654;</button>
                    <button id="btnDynReplayReset" type="button" onclick="resetDynExitReplay()" class="hidden px-2 py-1 rounded-md font-semibold bg-slate-800 hover:bg-slate-700 text-slate-300 border border-slate-700 transition cursor-pointer" title="Exit replay and show full completed trade">Full</button>
                    <div class="inline-flex items-center rounded border border-slate-700/80 bg-slate-950/90 p-0.5 text-[9.5px]" role="group" aria-label="Replay Speed">
                        ${[1, 2, 5, 10].map((spd) => `<button id="btnDynReplaySpeed_${spd}" type="button" onclick="setDynExitReplaySpeed(${spd})" class="px-1.5 py-0.5 rounded font-semibold text-slate-400 hover:text-white border border-transparent cursor-pointer">${spd}x</button>`).join('')}
                    </div>
                    <span id="dynExitReplayResTag" class="px-1.5 py-0.5 rounded border text-[9px] font-bold ${is5sActive ? 'bg-cyan-500/15 text-cyan-300 border-cyan-500/40' : (hasReplayable5s ? 'bg-sky-500/15 text-sky-300 border-sky-500/40' : 'bg-amber-500/15 text-amber-300 border-amber-500/40')}" title="${escSvg(replayResTitle)}">${is5sActive ? '5s TICKS' : (hasReplayable5s ? '1m VIEW' : '1m FALLBACK')}</span>
                </div>
                <div class="flex items-center gap-2 min-w-0">
                    <span id="dynExitReplayStepLabel" class="text-slate-300 tabular-nums">${is5sActive ? 'Tick' : 'Bar'} ${replayPtsCount}/${replayPtsCount}</span>
                    <span id="dynExitReplayStateChip" class="px-1.5 py-0.5 rounded border text-[9px] font-bold bg-slate-800 text-slate-300 border-slate-700">READY</span>
                </div>
            </div>
            <div class="flex items-center gap-2.5">
                <span class="text-[9.5px] text-slate-400 tabular-nums shrink-0">${escSvg(replayStartClock)}</span>
                <input id="dynExitReplayScrubber" type="range" min="0" max="${Math.max(0, replayPtsCount - 1)}" value="${Math.max(0, replayPtsCount - 1)}" oninput="scrubDynExitReplay(this.value)" onchange="scrubDynExitReplay(this.value)" class="flex-1 h-1.5 accent-cyan-400 cursor-pointer bg-slate-800 rounded-lg" aria-label="Closed Contract Replay Timeline">
                <span class="text-[9.5px] text-slate-400 tabular-nums shrink-0">${escSvg(replayEndClock)}</span>
            </div>
        </div>
    ` : '';

    const panicBannerHtml = _dynExitPanicBanner ? `
        <div class="px-3.5 py-2.5 rounded-xl border flex items-center justify-between gap-3 text-xs mono ${_dynExitPanicBanner.isDryRun ? 'bg-amber-950/55 border-amber-500/60 text-amber-100' : 'bg-rose-950/60 border-rose-500/70 text-rose-100'}">
            <div class="flex items-center gap-2 min-w-0">
                <span class="px-1.5 py-0.5 rounded text-[9.5px] font-extrabold uppercase shrink-0 ${_dynExitPanicBanner.isDryRun ? 'bg-amber-500/25 text-amber-200 border border-amber-400/50' : 'bg-red-600 text-white'}">${_dynExitPanicBanner.isDryRun ? 'DRY RUN' : 'MARKET SELL'}</span>
                <span class="break-words">${escSvg(_dynExitPanicBanner.message || '')}</span>
            </div>
            <button type="button" onclick="dismissDynExitPanicBanner()" class="shrink-0 w-6 h-6 rounded bg-slate-900/70 hover:bg-slate-800 text-slate-300 hover:text-white flex items-center justify-center text-sm transition" title="Dismiss">&times;</button>
        </div>
    ` : '';
    const quickCacheKey = (isClosed && selectedContract)
        ? [effectiveSelectVal, selectedContract.sold_at_utc || '', String(selectedContract.reason || '')].join('|')
        : '';
    const cachedQuickLogEntry = (quickCacheKey && _dynExitQuickSellLogCache[quickCacheKey])
        ? _dynExitQuickSellLogCache[quickCacheKey]
        : null;
    const quickExitBadgeHtml = (isClosed && selectedContract)
        ? _buildDynExitQuickBadgeHtml({
            selectedContract,
            isClosed,
            cfg,
            metrics: bannerMetrics,
            sellLogEntry: cachedQuickLogEntry,
            cacheKey: quickCacheKey,
        })
        : '';

    const btn5sTitle = hasReplayable5s
        ? `Plot recorded 5-second live ticks (${fastTicksCount} ticks)`
        : (fastTicksCount === 1
            ? 'Only 1 tick captured (5s replay requires >= 2 live 5s ticks recorded during hold)'
            : 'No 5s live ticks recorded for this contract (live 5s polling captures them while open)');
    const nextBodyHtml = `
        ${panicBannerHtml}
        ${contractBannerHtml}
        <div class="grid grid-cols-1 xl:grid-cols-12 gap-4 items-start">
            <!-- Left: Live Interactive P/L Ladder & 1m / 5s Contract Chart -->
            <div class="xl:col-span-7 bg-slate-950/70 border border-slate-800 rounded-xl p-3.5 space-y-2">
                <div class="flex flex-wrap items-center justify-between gap-2">
                    <div class="flex flex-wrap items-center gap-2">
                        <div class="text-[11px] font-bold uppercase tracking-wider text-slate-200">
                            Live P/L % Threshold Ladder &amp; ${is5sActive ? '5-Second Tick' : 'Minute-by-Minute'} Progress
                        </div>
                        <div class="inline-flex items-center rounded-lg border border-slate-700/80 bg-slate-900/90 p-0.5 text-[10px] mono shrink-0" role="group" aria-label="Contract Curve Resolution">
                            <button type="button" onclick="setDynamicExitMapResolution('1m')" class="px-2 py-0.5 rounded-md font-semibold transition cursor-pointer ${!is5sActive ? 'bg-sky-500/25 text-sky-200 border border-sky-400/50' : 'text-slate-400 hover:text-slate-200 border border-transparent'}" title="Plot 1-minute bars (1 point per minute)">1m</button>
                            <button type="button" ${selectedContract && !hasReplayable5s ? 'disabled' : ''} onclick="setDynamicExitMapResolution('5s')" class="px-2 py-0.5 rounded-md font-semibold transition ${selectedContract && !hasReplayable5s ? 'opacity-45 cursor-not-allowed text-slate-500 border border-transparent' : (is5sActive ? 'cursor-pointer bg-cyan-500/25 text-cyan-200 border border-cyan-400/50' : 'cursor-pointer text-slate-400 hover:text-slate-200 border border-transparent')}" title="${escSvg(btn5sTitle)}">5s${fastTicksCount > 0 ? ` (${fastTicksCount})` : ''}</button>
                        </div>
                        ${is5sActive ? `
                            <div class="inline-flex items-center rounded-lg border border-slate-700/80 bg-slate-900/90 p-0.5 text-[10px] mono shrink-0" role="group" aria-label="5s Window Zoom">
                                <button type="button" onclick="setDynamicExitMapWindow(0)" class="px-1.5 py-0.5 rounded-md font-semibold transition cursor-pointer ${_dynExitMapWindowMin === 0 ? 'bg-indigo-500/25 text-indigo-200 border border-indigo-400/50' : 'text-slate-400 hover:text-slate-200 border border-transparent'}" title="Show full hold duration">Full</button>
                                <button type="button" onclick="setDynamicExitMapWindow(15)" class="px-1.5 py-0.5 rounded-md font-semibold transition cursor-pointer ${_dynExitMapWindowMin === 15 ? 'bg-indigo-500/25 text-indigo-200 border border-indigo-400/50' : 'text-slate-400 hover:text-slate-200 border border-transparent'}" title="Zoom into the last 15 minutes of 5s ticks">15m</button>
                                <button type="button" onclick="setDynamicExitMapWindow(5)" class="px-1.5 py-0.5 rounded-md font-semibold transition cursor-pointer ${_dynExitMapWindowMin === 5 ? 'bg-indigo-500/25 text-indigo-200 border border-indigo-400/50' : 'text-slate-400 hover:text-slate-200 border border-transparent'}" title="Zoom into the last 5 minutes of 5s ticks">5m</button>
                            </div>
                        ` : ''}
                        <button id="btnDynExitClosingRule" type="button" onclick="openClosingRulePopup()" class="px-2 py-0.5 rounded bg-cyan-500/15 hover:bg-cyan-500/30 text-cyan-300 border border-cyan-500/35 text-[10px] font-semibold mono transition whitespace-nowrap cursor-pointer" title="Show detailed exit rule breakdown and trade audit for this contract">Exit Details</button>
                        ${quickExitBadgeHtml}
                    </div>
                    <div class="flex flex-wrap items-center gap-2.5 text-[10px] mono text-slate-400">
                        ${selectedContract ? `
                            <span class="inline-flex items-center gap-1 text-sky-300"><span class="w-2.5 h-0.5 bg-sky-400 inline-block"></span>Contract ${is5sActive ? '5s' : '1m'} P/L%</span>
                            <span class="inline-flex items-center gap-1 text-red-400"><span>&#9733;</span>Buy</span>
                            ${isClosed
                                ? `<span class="inline-flex items-center gap-1 text-amber-400"><span>&#9733;</span>Exit</span>`
                                : `<span class="inline-flex items-center gap-1 text-emerald-400"><span class="w-2 h-2 rounded-full bg-emerald-400 inline-block"></span>Live</span>`
                            }
                        ` : ''}
                        <span class="dyn-legend-chip inline-flex items-center gap-1 text-emerald-300" data-dyn-tiers="tier3a" data-dyn-sub="ratchet" data-dyn-label="Ratchet Tiers" data-dyn-detail="dynamic_ratchet_tiers=${escSvg(cfg.dynamic_ratchet_tiers || 'none')}" data-dyn-color="#10b981" onmouseenter="onDynExitLinkEnter(this,'left')" onmouseleave="onDynExitLinkLeave()" onclick="onDynExitLinkClick(this,'left',event)" title="${_dynExitMapAutoArmed ? 'Click to highlight Tier 3a Ratchet Tiers' : 'Hover to highlight Tier 3a Ratchet Tiers (click to pin)'}"><span class="w-2.5 h-0.5 bg-emerald-400 inline-block"></span>Ratchet Tiers</span>
                        <span class="dyn-legend-chip inline-flex items-center gap-1 text-cyan-300" data-dyn-tiers="tier3b" data-dyn-sub="breakeven" data-dyn-label="Break-Even Floor" data-dyn-detail="dynamic_breakeven_activation_pct=${cfg.dynamic_breakeven_activation_pct.toFixed(1)}% -> +${cfg.dynamic_breakeven_floor_pct.toFixed(1)}%" data-dyn-color="#06b6d4" onmouseenter="onDynExitLinkEnter(this,'left')" onmouseleave="onDynExitLinkLeave()" onclick="onDynExitLinkClick(this,'left',event)" title="${_dynExitMapAutoArmed ? 'Click to highlight Tier 3b Break-Even' : 'Hover to highlight Tier 3b Break-Even (click to pin)'}"><span class="w-2.5 h-0.5 bg-cyan-400 inline-block"></span>Break-Even</span>
                        <span class="dyn-legend-chip inline-flex items-center gap-1 text-amber-300" data-dyn-tiers="tier1" data-dyn-label="Profit Target" data-dyn-detail="profit_target_pct=${cfg.profit_target_pct.toFixed(1)}%" data-dyn-color="#f59e0b" onmouseenter="onDynExitLinkEnter(this,'left')" onmouseleave="onDynExitLinkLeave()" onclick="onDynExitLinkClick(this,'left',event)" title="${_dynExitMapAutoArmed ? 'Click to highlight Fixed Profit Target' : 'Hover to highlight Fixed Profit Target (click to pin)'}"><span class="w-2.5 h-0.5 bg-amber-400 inline-block"></span>Profit Target</span>
                        <span class="dyn-legend-chip inline-flex items-center gap-1 text-rose-300" data-dyn-tiers="tier4a,tier4b" data-dyn-label="Stop-Loss Rules" data-dyn-detail="Hard -${cfg.stop_loss_hard_pct.toFixed(1)}% / Soft -${cfg.stop_loss_pct.toFixed(1)}%" data-dyn-color="#fb7185" onmouseenter="onDynExitLinkEnter(this,'left')" onmouseleave="onDynExitLinkLeave()" onclick="onDynExitLinkClick(this,'left',event)" title="${_dynExitMapAutoArmed ? 'Click to highlight Stop-Loss Tiers 4a &amp; 4b' : 'Hover to highlight Stop-Loss Tiers 4a &amp; 4b (click to pin)'}"><span class="w-2.5 h-0.5 bg-rose-400 inline-block"></span>Stop-Loss</span>
                    </div>
                </div>
                <div id="dynExitMapHoverReadout" class="text-[10.5px] mono bg-slate-900/90 border border-slate-800 rounded-lg px-3 py-1.5 min-h-[26px] flex flex-wrap items-center">
                    ${_buildDynExitDefaultReadoutHtml(_dynExitMapHoverState, _dynExitMapAutoArmed, _dynExitMapLinkPinned)}
                </div>
                ${replayBarHtml}
                <div class="relative w-full overflow-x-auto">
                    <div id="dynExitMapLinkPopup" class="hidden pointer-events-none absolute top-2 left-2 sm:left-[7%] max-w-[92%] sm:max-w-[40%] z-20 rounded-xl border bg-slate-950/95 backdrop-blur-md px-3 py-2 shadow-2xl"></div>
                    ${svgHtml}
                </div>
            </div>

            <!-- Right: Tier 0-5 Evaluation Priority Order + Loop Cadence + Live Diagnostics -->
            <div class="xl:col-span-5 space-y-3">
                <div class="bg-slate-950/70 border border-slate-800 rounded-xl p-3.5 space-y-2">
                    <div class="flex items-center justify-between gap-2">
                        <div class="min-w-0">
                            <div class="text-[11px] font-bold uppercase tracking-wider text-white">Evaluation Priority Order (Top Wins First)</div>
                            <div id="dynExitPriorityHint" class="text-[10px] text-slate-400">${_dynExitMapAutoArmed ? `Auto-highlighting armed tier (${escSvg(_dynExitMapAutoArmed.badgeText || 'ARMED')}). Rollover disabled — click any tier to highlight.` : 'First qualifying tier wins. Hover any tier or chart badge to cross-highlight (click to pin).'}</div>
                        </div>
                        <button id="btnDynExitRestoreArmed" type="button" onclick="clearDynExitLinkPin(event)" class="${(_dynExitMapAutoArmed && _dynExitMapLinkPinned) ? '' : 'hidden '}px-2 py-0.5 rounded bg-indigo-500/20 hover:bg-indigo-500/35 text-indigo-200 border border-indigo-400/50 text-[10px] font-semibold mono transition whitespace-nowrap cursor-pointer shrink-0" title="Return to auto-highlighted armed tier">Restore Armed</button>
                    </div>
                    <div class="space-y-1.5">
                        ${tierCards.map((tc) => `
                            <div class="dyn-tier-card px-2.5 py-2 rounded-lg border ${tc.border} space-y-1" data-dyn-tier="${escSvg(tc.id)}" data-dyn-tiers="${escSvg(tc.id)}" data-dyn-code="${escSvg(tc.code)}" data-dyn-label="${escSvg(tc.code + ' · ' + tc.title.replace(/&amp;/g, '&'))}" data-dyn-detail="${escSvg(tc.summary)}" data-dyn-color="${escSvg(tc.color)}" data-dyn-enabled="${tc.enabled ? 'true' : 'false'}" style="--dyn-color:${tc.color};--dyn-bg:${tc.bg};--dyn-ring:${tc.ring};--dyn-glow:${tc.glow};" onmouseenter="onDynExitLinkEnter(this,'right')" onmouseleave="onDynExitLinkLeave()" onclick="onDynExitLinkClick(this,'right',event)">
                                <div class="flex items-center justify-between gap-2">
                                    <div class="flex items-center gap-2 min-w-0">
                                        <span class="text-[9.5px] px-1.5 py-0.5 rounded border font-bold mono shrink-0 ${tc.pill}">${escSvg(tc.code)}</span>
                                        <span class="text-[11.5px] font-bold text-white truncate">${tc.title}</span>
                                    </div>
                                    <div class="flex items-center gap-1.5 shrink-0">
                                        <span id="dynTierReplayBadge_${escSvg(tc.id)}" class="dyn-tier-replay-pill hidden text-[9px] px-1.5 py-0.5 rounded font-bold mono border shrink-0"></span>
                                        <span class="dyn-tier-match-pill hidden text-[9px] px-1.5 py-0.5 rounded-full font-bold mono border bg-slate-950/95 text-white shadow-md max-w-[155px] truncate" style="border-color:${escSvg(tc.color)};color:${escSvg(tc.color)};"></span>
                                        <span class="text-[9.5px] px-1.5 py-0.5 rounded bg-slate-950 border border-slate-700 mono font-semibold shrink-0 ${tc.cadence.includes('5s') ? 'text-slate-300' : 'text-slate-400'}">${escSvg(tc.cadence)}</span>
                                    </div>
                                </div>
                                <div class="text-[10.5px] text-slate-200 leading-snug break-words">${tc.detail}</div>
                                <div id="dynTierReplayNote_${escSvg(tc.id)}" class="hidden text-[9.5px] mono px-2 py-1 rounded bg-slate-900/85 border border-slate-800 text-slate-200 leading-tight"></div>
                            </div>
                        `).join('')}
                    </div>
                </div>

                <!-- Execution Loops -->
                <div class="bg-slate-950/70 border border-slate-800 rounded-xl p-3 space-y-2">
                    <div class="text-[10.5px] font-bold uppercase tracking-wider text-slate-200">
                        Execution Loops ${pTag('fast_pnl_exit_enabled', cfg.fast_pnl_exit_enabled)}
                    </div>
                    <div class="grid grid-cols-1 sm:grid-cols-2 gap-2 text-[10px]">
                        <div class="dyn-loop-card p-2 rounded-lg bg-slate-900/80 border ${cfg.fast_pnl_exit_enabled ? 'border-slate-700/75' : 'border-slate-800/75 opacity-60'}" data-dyn-loop-id="loop_5s" data-dyn-tiers="tier0,tier1,tier3a,tier3b,tier4a" data-dyn-label="5-SECOND [fast P/L] LOOP" data-dyn-short-label="5s LOOP" data-dyn-detail="${cfg.fast_pnl_exit_enabled ? 'Evaluates Tiers 0, 1, 3a, 3b, 4a every 5 seconds' : 'Disabled — all checks run on 1m bars'}" data-dyn-color="#f59e0b" style="--dyn-color:#fcd34d;--dyn-ring:rgba(251,191,36,0.85);--dyn-glow:rgba(245,158,11,0.4);" onmouseenter="onDynExitLinkEnter(this,'loop')" onmouseleave="onDynExitLinkLeave()" onclick="onDynExitLinkClick(this,'loop',event)">
                            <div class="dyn-loop-title mono font-bold ${cfg.fast_pnl_exit_enabled ? 'text-slate-200' : 'text-slate-400'}">5-SECOND [fast P/L] LOOP</div>
                            <div class="text-slate-300 mt-0.5">${cfg.fast_pnl_exit_enabled ? 'Evaluates Tiers <strong>0, 1, 3a, 3b, 4a</strong> every 5s' : 'Disabled — all checks run on 1m bars'}</div>
                        </div>
                        <div class="dyn-loop-card p-2 rounded-lg bg-slate-900/80 border border-slate-700/75" data-dyn-loop-id="loop_1m" data-dyn-tiers="tier0,tier1,tier2,tier3a,tier3b,tier4a,tier4b,tier5" data-dyn-label="1-MINUTE BAR LOOP" data-dyn-short-label="1m LOOP" data-dyn-detail="Evaluates all Tiers 0-5 (1m-exclusive: Tier 2 RSI, Tier 4b Soft SL, Tier 5 Stagnant)" data-dyn-color="#38bdf8" style="--dyn-color:#7dd3fc;--dyn-ring:rgba(56,189,248,0.85);--dyn-glow:rgba(56,189,248,0.4);" onmouseenter="onDynExitLinkEnter(this,'loop')" onmouseleave="onDynExitLinkLeave()" onclick="onDynExitLinkClick(this,'loop',event)">
                            <div class="dyn-loop-title mono font-bold text-slate-200">1-MINUTE BAR LOOP</div>
                            <div class="text-slate-300 mt-0.5">Evaluates All Tiers <strong>0 – 5</strong> (RSI, Soft SL streak &amp; Stagnant)</div>
                        </div>
                    </div>
                </div>

                <!-- Live Config Diagnostics -->
                ${diagNotes.length ? `
                    <div class="bg-slate-950/70 border border-slate-800 rounded-xl p-3 space-y-1.5">
                        <div class="text-[10.5px] font-bold uppercase tracking-wider text-amber-300">Active parms.ini Interactions</div>
                        ${diagNotes.map((n) => `<div class="px-2.5 py-1.5 rounded-lg border text-[10.5px] leading-snug ${n.cls}">${n.html}</div>`).join('')}
                    </div>
                ` : ''}
            </div>
        </div>
    `;

    // Skip DOM replacement when nothing changed so hover readout & crosshair never flicker or vanish on live polls
    if (body.dataset.lastHtml !== nextBodyHtml) {
        const prevScrollTop = body.scrollTop;
        const prevScrollLeft = body.scrollLeft;
        body.innerHTML = nextBodyHtml;
        body.dataset.lastHtml = nextBodyHtml;
        body.scrollTop = prevScrollTop;
        body.scrollLeft = prevScrollLeft;
    }
    if (closedRenderKey) {
        body.dataset.lastClosedRenderKey = closedRenderKey;
    } else {
        delete body.dataset.lastClosedRenderKey;
    }
    if (isClosed) {
        _applyDynExitReplayFrame();
        if (
            selectedContract
            && quickCacheKey
            && selectedContract.sold_at_utc
            && _isGenericReconciledReason(selectedContract.reason)
            && !selectedContract.is_expired
            && !_dynExitQuickSellLogCache[quickCacheKey]
        ) {
            _ensureDynExitQuickSellLogLoaded(selectedContract, quickCacheKey, cfg, bannerMetrics);
        }
    }
    if (_dynExitMapActiveHoverIdx !== null) {
        _applyDynExitMapHoverByIndex(_dynExitMapActiveHoverIdx);
    }
    _applyDynExitMapLinkedHighlight();
}

let _closingRulePopupSeq = 0;
let _ohShitTargetContract = null;
let _ohShitInFlight = false;
let _dynExitPanicBanner = null;

function dismissDynExitPanicBanner() {
    _dynExitPanicBanner = null;
    const body = document.getElementById('dynExitMapBody');
    if (body) {
        delete body.dataset.lastHtml;
        delete body.dataset.lastClosedRenderKey;
    }
    renderDynamicExitRulesModal();
}

function openOhShitConfirmModal() {
    if (!_ohShitTargetContract || !_ohShitTargetContract.contract) return;
    const modal = document.getElementById('ohShitConfirmModal');
    if (!modal) return;

    const os = latestOptionSellerStatus || {};
    const osMode = String(os.mode || '').trim().toLowerCase();
    const isDryRun = Boolean(os.dry_run || osMode === 'dry_run');
    const c = _ohShitTargetContract;

    const modeBadge = document.getElementById('ohShitModeBadge');
    const contractEl = document.getElementById('ohShitConfirmContract');
    const orderDescEl = document.getElementById('ohShitConfirmOrderDesc');
    const pnlEl = document.getElementById('ohShitConfirmPnl');
    const warnEl = document.getElementById('ohShitConfirmWarning');
    const errEl = document.getElementById('ohShitConfirmError');
    const submitBtn = document.getElementById('btnOhShitConfirmSubmit');
    const cancelBtn = document.getElementById('btnOhShitCancel');

    if (modeBadge) {
        if (isDryRun) {
            modeBadge.textContent = 'DRY RUN (parms.ini)';
            modeBadge.className = 'text-[9.5px] px-2 py-0.5 rounded border font-bold uppercase mono bg-amber-500/20 text-amber-200 border-amber-400/60';
        } else if (osMode === 'paper' || osMode === 'sandbox') {
            modeBadge.textContent = `${osMode.toUpperCase()} MARKET`;
            modeBadge.className = 'text-[9.5px] px-2 py-0.5 rounded border font-bold uppercase mono bg-rose-500/20 text-rose-200 border-rose-400/60';
        } else {
            modeBadge.textContent = 'LIVE MARKET';
            modeBadge.className = 'text-[9.5px] px-2 py-0.5 rounded border font-bold uppercase mono bg-red-600/35 text-white border-rose-400';
        }
    }
    if (contractEl) contractEl.textContent = c.contract;
    if (orderDescEl) {
        const qTxt = (safeNum(c.qty) !== null) ? `${c.qty}x ` : '';
        orderDescEl.textContent = isDryRun
            ? `DRY-RUN SELL ${qTxt}@ MARKET`
            : `SELL ${qTxt}ALL @ MARKET`;
        orderDescEl.className = isDryRun ? 'font-bold text-amber-300' : 'font-bold text-rose-300';
    }
    if (pnlEl) {
        const pxStr = c.current_price !== null ? `$${c.current_price.toFixed(2)}` : '--';
        const pctStr = c.pnl_pct !== null ? `${c.pnl_pct >= 0 ? '+' : ''}${c.pnl_pct.toFixed(2)}%` : '--';
        const dlStr = c.pnl_dollars !== null ? ` (${fmtSignedDollars(c.pnl_dollars)})` : '';
        pnlEl.textContent = `${pxStr} · ${pctStr}${dlStr}`;
        pnlEl.className = (c.pnl_pct ?? 0) >= 0 ? 'font-semibold text-emerald-300' : 'font-semibold text-rose-300';
    }
    if (warnEl) {
        warnEl.innerHTML = isDryRun
            ? `<code>[option_seller] dry_run = true</code> is active. Confirming will log a simulated <strong class="text-amber-200">DRY-RUN MARKET</strong> sell without submitting a live broker order.`
            : `This will cancel any resting open sell orders for <strong class="text-white">${escSvg(c.contract)}</strong> and immediately place a <strong class="text-white">MARKET</strong> sell order for the entire open position.`;
    }
    if (errEl) {
        errEl.textContent = '';
        errEl.classList.add('hidden');
    }
    if (submitBtn) {
        submitBtn.disabled = false;
        submitBtn.textContent = isDryRun ? 'SIMULATE MARKET SELL (DRY)' : 'SELL AT MARKET NOW';
    }
    if (cancelBtn) cancelBtn.disabled = false;
    _ohShitInFlight = false;
    modal.classList.remove('hidden');
    if (cancelBtn) cancelBtn.focus();
}

function closeOhShitConfirmModal() {
    if (_ohShitInFlight) return;
    const modal = document.getElementById('ohShitConfirmModal');
    if (modal) modal.classList.add('hidden');
}

async function executeOhShitPanicSell() {
    if (_ohShitInFlight || !_ohShitTargetContract || !_ohShitTargetContract.contract) return;
    const contract = _ohShitTargetContract.contract;
    const submitBtn = document.getElementById('btnOhShitConfirmSubmit');
    const cancelBtn = document.getElementById('btnOhShitCancel');
    const errEl = document.getElementById('ohShitConfirmError');

    _ohShitInFlight = true;
    if (submitBtn) {
        submitBtn.disabled = true;
        submitBtn.textContent = 'Submitting MARKET Sell...';
    }
    if (cancelBtn) cancelBtn.disabled = true;
    if (errEl) {
        errEl.textContent = '';
        errEl.classList.add('hidden');
    }

    try {
        const res = await fetch('/api/option-orders/panic-sell', {
            method: 'POST',
            headers: {
                'Content-Type': 'application/json',
                'X-Requested-With': 'XMLHttpRequest',
            },
            body: JSON.stringify({ contract }),
        });
        const data = await res.json().catch(() => ({}));
        if (!res.ok || data.status !== 'ok') {
            throw new Error(data.message || `Request failed (HTTP ${res.status})`);
        }
        _dynExitPanicBanner = {
            isDryRun: Boolean(data.dry_run),
            message: data.message || `MARKET sell executed for ${contract}.`,
            ts: Date.now(),
        };
        _ohShitInFlight = false;
        if (cancelBtn) cancelBtn.disabled = false;
        closeOhShitConfirmModal();
        if (typeof fetchAllData === 'function') {
            fetchAllData().catch(() => {});
        }
        if (typeof refreshDynamicExitRulesModal === 'function') {
            refreshDynamicExitRulesModal();
        } else {
            renderDynamicExitRulesModal();
        }
    } catch (err) {
        _ohShitInFlight = false;
        if (cancelBtn) cancelBtn.disabled = false;
        if (submitBtn) {
            const os = latestOptionSellerStatus || {};
            const isDryRun = Boolean(os.dry_run || String(os.mode || '').trim().toLowerCase() === 'dry_run');
            submitBtn.disabled = false;
            submitBtn.textContent = isDryRun ? 'SIMULATE MARKET SELL (DRY)' : 'SELL AT MARKET NOW';
        }
        if (errEl) {
            errEl.textContent = err && err.message ? err.message : 'Panic sell failed.';
            errEl.classList.remove('hidden');
        }
    }
}

function closeClosingRulePopup() {
    const modal = document.getElementById('closingRulePopupModal');
    if (modal) modal.classList.add('hidden');
}

function _resolveClosingRuleSelectionContext() {
    const liveCfg = _resolveActiveExitRulesConfig();
    const os = latestOptionSellerStatus || {};
    const opts = _buildDynExitTargetOptions();
    const activeOpt = _resolveDynExitOption(opts, _dynExitMapSelectedTarget);
    const selectedContract = activeOpt ? activeOpt.item : null;
    const isClosed = activeOpt ? activeOpt.isClosed : false;
    const snapMeta = _extractContractParmsSnapshotMeta(selectedContract, isClosed);
    const fullSnapEntry = snapMeta.snapId ? _dynExitParmsSnapshotCache[snapMeta.snapId] : null;
    const fullSnap = (fullSnapEntry && fullSnapEntry.status === 'loaded') ? fullSnapEntry.snapshot : null;
    const tradeCfg = snapMeta.hasSnapshot
        ? _buildExitRulesConfigFromSnapshot(snapMeta.inlineSnap, fullSnap, liveCfg)
        : null;
    const wantTrade = (_dynExitMapParmsSource === 'trade')
        || (_dynExitMapParmsSource === 'auto' && isClosed && snapMeta.hasSnapshot);
    const usingTradeSnapshot = Boolean(wantTrade && tradeCfg);
    const cfg = usingTradeSnapshot ? tradeCfg : liveCfg;
    const dynMap = os.dynamic_rules_by_symbol || {};
    const liveDyn = (selectedContract && !isClosed)
        ? (dynMap[selectedContract.contract] || dynMap[String(selectedContract.contract || '').toUpperCase()] || null)
        : null;
    return {
        selectedContract,
        isClosed,
        cfg,
        liveCfg,
        usingTradeSnapshot,
        snapMeta,
        liveDyn,
    };
}

function _isGenericReconciledReason(reasonStr) {
    const s = String(reasonStr || '').trim().toLowerCase();
    if (!s) return true;
    return (
        s === 'alpaca_order_reconciled'
        || s === 'tastytrade_order_reconciled'
        || s.startsWith('broker_')
        || s.startsWith('limit_')
        || s.startsWith('order_')
        || s === 'reconciled'
    );
}

function _fmtEtTimestamp(iso) {
    if (!iso) return '--';
    try {
        const d = new Date(iso);
        if (Number.isNaN(d.getTime())) return String(iso);
        const p = new Intl.DateTimeFormat('en-US', {
            timeZone: 'America/New_York',
            month: '2-digit',
            day: '2-digit',
            hour: '2-digit',
            minute: '2-digit',
            second: '2-digit',
            hour12: false,
        }).formatToParts(d);
        const get = (t) => (p.find((x) => x.type === t) || {}).value || '';
        return `${get('month')}/${get('day')} ${get('hour')}:${get('minute')}:${get('second')} ET`;
    } catch (_) {
        return String(iso);
    }
}

function _parseClosingRuleAnalysis({ rawReason, matchedSellLog, selectedContract, isClosed, cfg, peakP, ddP, pnlP, holdM }) {
    const contractReason = String(rawReason || '').trim();
    const logReason = matchedSellLog ? String(matchedSellLog.reason || '').trim() : '';
    const effectiveReason = (!_isGenericReconciledReason(contractReason) ? contractReason : '')
        || (!_isGenericReconciledReason(logReason) ? logReason : '')
        || contractReason
        || logReason;
    const reasonLower = effectiveReason.toLowerCase();
    const isFastPnl = reasonLower.includes('[fast_pnl]');
    const cleanReason = effectiveReason.replace(/\[fast_pnl\]/gi, '').trim();
    const loopLabel = isFastPnl
        ? '5-Second [fast P/L] Loop (Tiers 0, 1, 3, 4a)'
        : '1-Minute Bar Loop (All Tiers 0–5)';

    const tiers = cfg.dynamic_ratchet_tiers_parsed || [];
    const dynMode = cfg.dynamic_rules_mode || 'off';
    const dynActive = dynMode === 'view_and_act' || dynMode === 'view_only';
    const lowestTierPk = tiers.length ? tiers[0][0] : cfg.trailing_activation_pct;
    const effBaseTsAct = (dynActive && tiers.length)
        ? (cfg.trailing_activation_pct > 0 ? Math.min(cfg.trailing_activation_pct, lowestTierPk) : lowestTierPk)
        : cfg.trailing_activation_pct;
    const activeRatchet = (dynActive && peakP !== null)
        ? [...tiers].reverse().find((t) => peakP >= t[0]) || null
        : null;

    const higherTiersSkipped = [];
    if (cfg.eod_flatten_enabled) {
        higherTiersSkipped.push(`Tier 0 (EOD Flatten): Fridays only at >= ${cfg.eod_flatten_time_et} ET`);
    } else {
        higherTiersSkipped.push('Tier 0 (EOD Flatten): Disabled (eod_flatten_enabled=false)');
    }
    if (cfg.profit_target_enabled && cfg.profit_target_pct > 0) {
        higherTiersSkipped.push(`Tier 1 (Fixed Profit Target +${cfg.profit_target_pct.toFixed(1)}%): Peak P/L reached ${peakP !== null ? (peakP >= 0 ? '+' : '') + peakP.toFixed(2) + '%' : '--'}`);
    } else {
        higherTiersSkipped.push('Tier 1 (Fixed Profit Target): Disabled (profit_target_enabled=false)');
    }

    const fmtPct = (v) => (v !== null && Number.isFinite(v)) ? `${v >= 0 ? '+' : ''}${v.toFixed(2)}%` : '--';

    // 0) Special closes: Expired Worthless or Manual Panic Sell
    if ((selectedContract && selectedContract.is_expired) || reasonLower === 'option_expired_worthless') {
        return {
            tierCode: 'EXPIRED',
            title: 'Option Expired Worthless',
            quickLabel: 'Expired Worthless ($0.00)',
            loopLabel: 'Expiration Settlement / Broker Reconciliation',
            badgeCls: 'bg-rose-500/20 text-rose-200 border-rose-400/60',
            borderCls: 'border-rose-500/50 bg-rose-950/20',
            isInferred: false,
            effectiveReason: effectiveReason || 'option_expired_worthless',
            headline: `Contract expired worthless at $0.00 settlement (Exit P/L ${fmtPct(pnlP)}).`,
            explanation: `No intraday exit rule triggered before option expiration; broker settlement closed the contract at $0.00.`,
            checks: [
                { label: 'Expiration Settlement', threshold: 'Expired at $0.00', actual: fmtPct(pnlP), met: true },
            ],
            higherTiersSkipped,
        };
    }

    if (reasonLower.includes('panic') || reasonLower.includes('oh_shit') || reasonLower.includes('manual')) {
        return {
            tierCode: 'MANUAL',
            title: 'Manual / Panic Market Sell',
            quickLabel: `Manual Panic Sell (${fmtPct(pnlP)})`,
            loopLabel: 'Manual Operator Trigger (MARKET)',
            badgeCls: 'bg-rose-500/20 text-rose-200 border-rose-400/60',
            borderCls: 'border-rose-500/50 bg-rose-950/20',
            isInferred: false,
            effectiveReason,
            headline: `Closed manually via operator MARKET sell order (Exit P/L ${fmtPct(pnlP)}).`,
            explanation: `The operator submitted a manual / panic sell order, canceling resting exit orders and liquidating at market.`,
            checks: [
                { label: 'Manual Operator Trigger', threshold: 'Direct MARKET sell', actual: fmtPct(pnlP), met: true },
            ],
            higherTiersSkipped: [],
        };
    }

    // 1) Tier 0: EOD Flatten
    if (reasonLower.includes('eod_flatten') || reasonLower.includes('eod_friday')) {
        const etMatch = cleanReason.match(/et=([0-9:]+)/i);
        const cutMatch = cleanReason.match(/cutoff=([0-9:]+)/i);
        const etDisp = etMatch ? etMatch[1] : (cfg.eod_flatten_time_et || '15:45');
        return {
            tierCode: 'TIER 0',
            title: 'EOD Flatten [Fridays Only Exit]',
            quickLabel: `Friday EOD Flatten (${etDisp} ET)`,
            loopLabel,
            badgeCls: 'bg-purple-500/20 text-purple-200 border-purple-400/60',
            borderCls: 'border-purple-500/50 bg-purple-950/20',
            isInferred: false,
            effectiveReason,
            headline: `Exited automatically under Friday End-of-Day flatten rule at ${etDisp} ET to eliminate weekend option exposure.`,
            explanation: `Tier 0 checks first on every 5-second and 1-minute cycle. It applies strictly on Fridays (US/Eastern) during regular trading hours once the session clock reaches eod_flatten_time_et=${cfg.eod_flatten_time_et} ET (adjusted proportionally on early-close Fridays).`,
            checks: [
                { label: 'Session Day', threshold: 'Friday (US/Eastern)', actual: _fmtEtTimestamp(selectedContract && selectedContract.sold_at_utc), met: true },
                { label: 'Cutoff Clock', threshold: `>= ${cutMatch ? cutMatch[1] : cfg.eod_flatten_time_et} ET`, actual: etMatch ? `${etMatch[1]} ET` : _fmtEtTimestamp(selectedContract && selectedContract.sold_at_utc), met: true },
                { label: 'Min Profit Hold Filter', threshold: cfg.eod_flatten_min_profit_hold_pct > 0 ? `< +${cfg.eod_flatten_min_profit_hold_pct.toFixed(1)}%` : 'Disabled (0.0%)', actual: `P/L ${fmtPct(pnlP)}`, met: true },
                { label: 'Execution Order Type', threshold: `eod_flatten_force_market=${cfg.eod_flatten_force_market}`, actual: cfg.eod_flatten_force_market ? 'Market Order' : 'Discounted Limit Order', met: true },
            ],
            higherTiersSkipped: [],
        };
    }

    // 2) Tier 1: Fixed Profit Target
    if (reasonLower.includes('profit_target(')) {
        const thMatch = cleanReason.match(/>=\s*([0-9.]+)%/);
        const targetPct = thMatch ? Number(thMatch[1]) : cfg.profit_target_pct;
        return {
            tierCode: 'TIER 1',
            title: 'Fixed Profit Target',
            quickLabel: `Profit Target (>= +${targetPct.toFixed(1)}%)`,
            loopLabel,
            badgeCls: 'bg-amber-500/20 text-amber-200 border-amber-400/60',
            borderCls: 'border-amber-500/50 bg-amber-950/20',
            isInferred: false,
            effectiveReason,
            headline: `Sold immediately when unrealized option P/L reached or exceeded the fixed +${targetPct.toFixed(2)}% ceiling (profit_target_pct).`,
            explanation: `Tier 1 has priority immediately after Friday EOD Flatten and evaluates on both the ${isFastPnl ? '5-second fast P/L loop' : '1-minute bar loop'}. As soon as position P/L hits +${targetPct.toFixed(2)}%, the engine locks in gains without waiting for RSI overbought signals or trailing stop drawdowns.`,
            checks: [
                { label: 'Profit Target Enabled', threshold: 'profit_target_enabled = true', actual: String(cfg.profit_target_enabled), met: true },
                { label: 'Target P/L% Threshold', threshold: `>= +${targetPct.toFixed(2)}%`, actual: fmtPct(pnlP), met: true },
            ],
            higherTiersSkipped: higherTiersSkipped.slice(0, 1),
        };
    }

    // 3) Tier 2: RSI Overbought Take-Profit
    if (reasonLower.includes('rsi=') && (reasonLower.includes('>=high') || reasonLower.includes('bearish') || reasonLower.includes('forecast=') || reasonLower.includes('crossover='))) {
        const rsiMatch = cleanReason.match(/rsi=([0-9.]+)/i);
        const velMatch = cleanReason.match(/v=([+-]?[0-9.]+)/i);
        const accMatch = cleanReason.match(/a=([+-]?[0-9.]+)/i);
        const fcMatch = cleanReason.match(/forecast=([^&\s]+)/i) || cleanReason.match(/crossover=([^&\s]+)/i);
        const actualRsi = rsiMatch ? Number(rsiMatch[1]).toFixed(2) : (matchedSellLog && matchedSellLog.rsi != null ? Number(matchedSellLog.rsi).toFixed(2) : '--');
        return {
            tierCode: 'TIER 2',
            title: 'RSI Overbought Take-Profit',
            quickLabel: actualRsi !== '--' ? `RSI Overbought (${actualRsi} >= ${cfg.rsi_high.toFixed(1)})` : `RSI Overbought (>= ${cfg.rsi_high.toFixed(1)})`,
            loopLabel: '1-Minute Bar Loop (Tier 2 is 1m-only)',
            badgeCls: 'bg-sky-500/20 text-sky-200 border-sky-400/60',
            borderCls: 'border-sky-500/50 bg-sky-950/20',
            isInferred: false,
            effectiveReason,
            headline: `Sold on an overbought underlying 1m RSI signal (${actualRsi} >= ${cfg.rsi_high.toFixed(1)}) paired with bearish kinematic confirmation while P/L satisfied minimum profit gating.`,
            explanation: `Tier 2 only fires on finalized 1-minute underlying kinematics bars. Once underlying RSI rises to or above rsi_high (${cfg.rsi_high.toFixed(1)}), momentum turns bearish (${fcMatch ? fcMatch[1] : 'bearish kinematics'}), and P/L meets take_profit_min_pnl_pct, OptionSeller exits to capture the overbought reversal.`,
            checks: [
                { label: 'Underlying 1m RSI', threshold: `>= ${cfg.rsi_high.toFixed(1)} (rsi_high)`, actual: actualRsi, met: true },
                { label: 'Bearish Kinematics / Forecast', threshold: (cfg.allowed_forecasts || []).join(', ') || 'bearish thrust', actual: fcMatch ? fcMatch[1] : (velMatch ? `v=${velMatch[1]}${accMatch ? `, a=${accMatch[1]}` : ''}` : 'Confirmed'), met: true },
                { label: 'Minimum Profit Gate', threshold: cfg.take_profit_require_profit ? `>= +${cfg.take_profit_min_pnl_pct.toFixed(1)}% (take_profit_min_pnl_pct)` : 'Not required (false)', actual: fmtPct(pnlP), met: true },
            ],
            higherTiersSkipped,
        };
    }

    // 4) Tier 3a: Dynamic Ratchet or Static Trailing Stop
    if (reasonLower.includes('trailing_stop')) {
        const pkMatch = cleanReason.match(/peak=([+-]?[0-9.]+)%/i);
        const ddMatch = cleanReason.match(/dd=([0-9.]+)%>([0-9.]+)%/i);
        const adaptMatch = cleanReason.match(/\[dynamic:x([0-9.]+)\]/i);
        const effPeak = pkMatch ? Number(pkMatch[1]) : peakP;
        const actualDd = ddMatch ? Number(ddMatch[1]) : ddP;
        const limitDd = ddMatch ? Number(ddMatch[2]) : cfg.trailing_drawdown_pct;
        const isDyn = Boolean(adaptMatch) || dynMode === 'view_and_act';
        const velNote = cleanReason.includes('velocity_bypassed')
            ? 'Velocity gate bypassed (trailing_require_negative_velocity=false)'
            : (cleanReason.includes('&') ? cleanReason.split('&').slice(1).join('&') : 'Bearish underlying price velocity (v < 0) confirmed');
        const armSource = (isDyn && activeRatchet)
            ? `Dynamic Ratchet Tier (+${activeRatchet[0]}% peak -> -${Math.max(cfg.dynamic_min_drawdown_floor_pct, activeRatchet[1]).toFixed(1)}% base drawdown${adaptMatch ? `, x${adaptMatch[1]} vol/spread` : ''})`
            : `Static Trailing Stop (+${cfg.trailing_activation_pct.toFixed(1)}% activation, -${cfg.trailing_drawdown_pct.toFixed(1)}% max drawdown)`;
        return {
            tierCode: 'TIER 3a',
            title: isDyn ? 'Dynamic Ratchet Trailing Stop' : 'Static Trailing Stop',
            quickLabel: `${isDyn ? 'Ratchet' : 'Trailing'} Stop (pk ${fmtPct(effPeak)}, -${limitDd.toFixed(1)}% dd)`,
            loopLabel,
            badgeCls: 'bg-emerald-500/20 text-emerald-200 border-emerald-400/60',
            borderCls: 'border-emerald-500/50 bg-emerald-950/20',
            isInferred: false,
            effectiveReason,
            headline: `Contract peaked at ${fmtPct(effPeak)}, then pulled back -${actualDd !== null ? actualDd.toFixed(2) : '--'}% from its high-water mark — exceeding the allowed -${limitDd.toFixed(2)}% drawdown limit.`,
            explanation: `Once unrealized P/L climbs past the arming threshold (${effBaseTsAct.toFixed(1)}%), Tier 3a tracks Peak P/L and exits if drawdown exceeds the active trailing stop allowance${cfg.trailing_require_negative_velocity ? ' and underlying velocity turns negative (v < 0) so minor upward momentum shakes are ignored' : ''}. Active stop rule: ${armSource}.`,
            checks: [
                { label: 'High-Water Peak Armed', threshold: `>= +${effBaseTsAct.toFixed(1)}%`, actual: fmtPct(effPeak), met: true },
                { label: 'Drawdown From Peak', threshold: `> -${limitDd.toFixed(2)}% (${isDyn ? 'Dynamic Ratchet' : 'Static'})`, actual: `-${actualDd !== null ? actualDd.toFixed(2) : '--'}% (Exit ${fmtPct(pnlP)})`, met: true },
                { label: 'Trailing Velocity Gate', threshold: cfg.trailing_require_negative_velocity ? 'v < 0 (require negative velocity)' : 'Bypassed (false)', actual: velNote, met: true },
            ],
            higherTiersSkipped: [
                ...higherTiersSkipped,
                `Tier 2 (RSI Overbought Take-Profit): Requires RSI >= ${cfg.rsi_high.toFixed(1)} + bearish forecast${cfg.take_profit_require_profit ? ` + P/L >= +${cfg.take_profit_min_pnl_pct.toFixed(1)}%` : ''}`,
            ],
        };
    }

    // 5) Tier 3b: Dynamic Break-Even Floor
    if (reasonLower.includes('dynamic_breakeven')) {
        const pkMatch = cleanReason.match(/peak=([+-]?[0-9.]+)%>=\s*([0-9.]+)%/i);
        const floorMatch = cleanReason.match(/pnl=([+-]?[0-9.]+)%<=\+?([0-9.]+)%/i);
        const effPeak = pkMatch ? Number(pkMatch[1]) : peakP;
        const armPct = pkMatch ? Number(pkMatch[2]) : cfg.dynamic_breakeven_activation_pct;
        const floorPct = floorMatch ? Number(floorMatch[2]) : cfg.dynamic_breakeven_floor_pct;
        const velNote = cleanReason.includes('velocity_bypassed')
            ? 'Velocity gate bypassed (trailing_require_negative_velocity=false)'
            : (cleanReason.includes('&') ? cleanReason.split('&').slice(1).join('&') : 'Negative velocity (v < 0) confirmed');
        return {
            tierCode: 'TIER 3b',
            title: 'Break-Even Floor',
            quickLabel: `Break-Even Floor (+${floorPct.toFixed(1)}% from pk ${fmtPct(effPeak)})`,
            loopLabel,
            badgeCls: 'bg-cyan-500/20 text-cyan-200 border-cyan-400/60',
            borderCls: 'border-cyan-500/50 bg-cyan-950/20',
            isInferred: false,
            effectiveReason,
            headline: `After peaking at ${fmtPct(effPeak)} (which armed the +${floorPct.toFixed(1)}% Break-Even Floor above +${armPct.toFixed(1)}%), gains pulled back to ${fmtPct(pnlP)} <= +${floorPct.toFixed(1)}% and closed the trade at breakeven+.`,
            explanation: `Tier 3b Break-Even protection ensures that once an option reaches at least +${armPct.toFixed(1)}% profit (dynamic_breakeven_activation_pct), the position cannot turn into a full loser: if price reverses back to or below +${floorPct.toFixed(1)}%${cfg.trailing_require_negative_velocity ? ' with negative underlying velocity (v < 0)' : ''}, OptionSeller exits before a Soft or Hard Stop-Loss occurs.`,
            checks: [
                { label: 'Break-Even Armed Peak', threshold: `>= +${armPct.toFixed(1)}% (dynamic_breakeven_activation_pct)`, actual: fmtPct(effPeak), met: true },
                { label: 'Break-Even Floor Breached', threshold: `P/L <= +${floorPct.toFixed(1)}%`, actual: fmtPct(pnlP), met: true },
                { label: 'Trailing Velocity Gate', threshold: cfg.trailing_require_negative_velocity ? 'v < 0' : 'Bypassed', actual: velNote, met: true },
            ],
            higherTiersSkipped: [
                ...higherTiersSkipped,
                `Tier 2 (RSI Take-Profit): Requires RSI >= ${cfg.rsi_high.toFixed(1)} + bearish forecast`,
                `Tier 3a (Dynamic Ratchet Trailing Stop): Highest tier reached ${activeRatchet ? `Tier (+${activeRatchet[0]}% peak, -${Math.max(cfg.dynamic_min_drawdown_floor_pct, activeRatchet[1]).toFixed(1)}% dd)` : 'none'}`,
            ],
        };
    }

    // 6) Tier 4a: Hard Emergency Stop-Loss
    if (reasonLower.includes('hard_stop_loss')) {
        const slMatch = cleanReason.match(/<-([0-9.]+)%/);
        const hardPct = slMatch ? Number(slMatch[1]) : cfg.stop_loss_hard_pct;
        return {
            tierCode: 'TIER 4a',
            title: 'Hard Emergency Stop-Loss',
            quickLabel: `Hard Stop-Loss (> ${hardPct.toFixed(1)}% loss)`,
            loopLabel,
            badgeCls: 'bg-red-500/20 text-red-200 border-red-400/60',
            borderCls: 'border-red-500/50 bg-red-950/20',
            isInferred: false,
            effectiveReason,
            headline: `Emergency hard stop triggered after the ${cfg.min_hold_minutes}m grace period once unrealized loss breached -${hardPct.toFixed(2)}% (Exit P/L ${fmtPct(pnlP)}).`,
            explanation: `Tier 4a enforces an immediate catastrophic-loss ceiling (stop_loss_hard_pct=${hardPct.toFixed(1)}%) on every 5-second and 1-minute cycle once the initial min_hold_minutes (${cfg.min_hold_minutes}m) grace period expires, bypassing multi-minute streaks to cap downside risk.`,
            checks: [
                { label: 'Initial Hold Grace Cleared', threshold: `>= ${cfg.min_hold_minutes}m (min_hold_minutes)`, actual: holdM !== null ? fmtDurationMin(holdM) : '--', met: true },
                { label: 'Hard Stop-Loss Breach', threshold: `P/L < -${hardPct.toFixed(2)}% (stop_loss_hard_pct)`, actual: fmtPct(pnlP), met: true },
                { label: 'Order Urgency', threshold: `stop_loss_force_market=${cfg.stop_loss_force_market}`, actual: cfg.stop_loss_force_market ? 'Market Order' : 'Discounted Limit Order', met: true },
            ],
            higherTiersSkipped,
        };
    }

    // 7) Tier 4b: Soft Stop-Loss
    if (reasonLower.includes('stop_loss(') || reasonLower.startsWith('stop_loss')) {
        const slMatch = cleanReason.match(/<-([0-9.]+)%/);
        const streakMatch = cleanReason.match(/streak=([0-9]+)\/([0-9]+)/i);
        const adaptMatch = cleanReason.match(/\[dynamic:x([0-9.]+)\]/i);
        const effSl = slMatch ? Number(slMatch[1]) : cfg.stop_loss_pct;
        const streakCount = streakMatch ? Number(streakMatch[1]) : cfg.stop_loss_consecutive_minutes;
        const streakReq = streakMatch ? Number(streakMatch[2]) : cfg.stop_loss_consecutive_minutes;
        const graceVal = Number(cfg.min_hold_minutes || 0);
        const graceNote = graceVal > 0
            ? (streakCount > streakReq
                ? ` (counted through the ${graceVal}m hold grace / kinematic checks)`
                : ` with the ${graceVal}m hold grace satisfied`)
            : '';
        return {
            tierCode: 'TIER 4b',
            title: adaptMatch ? 'Dynamic Adaptive Soft Stop-Loss' : 'Soft Stop-Loss',
            quickLabel: `Soft Stop-Loss (> ${effSl.toFixed(1)}% loss, ${streakCount}/${streakReq}m)`,
            loopLabel: '1-Minute Bar Loop (Tier 4b streak is 1m-only)',
            badgeCls: 'bg-rose-500/20 text-rose-200 border-rose-400/60',
            borderCls: 'border-rose-500/50 bg-rose-950/20',
            isInferred: false,
            effectiveReason,
            headline: `Closed after P/L stayed below -${effSl.toFixed(2)}% for ${streakCount} consecutive 1m bar${streakCount === 1 ? '' : 's'} (min required: ${streakReq})${graceNote}.`,
            explanation: `Tier 4b counts consecutive finalized post-entry 1m bars below -${effSl.toFixed(2)}%${graceVal > 0 ? ` (including bars during the ${graceVal}m hold grace so soft stop-loss can exit as soon as min_hold_minutes=${graceVal}m clears)` : ''} and triggers once at least ${streakReq} bar${streakReq === 1 ? '' : 's'} (stop_loss_consecutive_minutes) are reached${cfg.stop_loss_require_kinematics ? ' alongside negative velocity/kinematic pressure' : ''}.`,
            checks: [
                { label: 'Initial Hold Grace Cleared', threshold: `>= ${graceVal}m`, actual: holdM !== null ? fmtDurationMin(holdM) : '--', met: true },
                { label: 'Soft Stop-Loss Threshold', threshold: `< -${effSl.toFixed(2)}%${adaptMatch ? ` (Dynamic x${adaptMatch[1]})` : ''}`, actual: fmtPct(pnlP), met: true },
                { label: 'Consecutive 1m Streak', threshold: `>= ${streakReq} bar${streakReq === 1 ? '' : 's'}`, actual: `${streakCount} consecutive bar${streakCount === 1 ? '' : 's'}`, met: true },
                { label: 'Downward Kinematics', threshold: cfg.stop_loss_require_kinematics ? 'v < 0 / bearish required' : 'Bypassed', actual: cleanReason.includes('&') ? cleanReason.split('&').slice(1).join('&') : 'Confirmed', met: true },
            ],
            higherTiersSkipped,
        };
    }

    // 8) Tier 5: Stagnant / Dead-Money Time-Stop
    if (reasonLower.includes('stagnant_exit')) {
        const loTxt = `${cfg.stagnant_exit_min_pnl_pct >= 0 ? '+' : ''}${cfg.stagnant_exit_min_pnl_pct.toFixed(1)}%`;
        const hiTxt = `${cfg.stagnant_exit_max_pnl_pct >= 0 ? '+' : ''}${cfg.stagnant_exit_max_pnl_pct.toFixed(1)}%`;
        return {
            tierCode: 'TIER 5',
            title: 'Stagnant / Dead-Money Time-Stop',
            quickLabel: `Stagnant Time-Stop (${holdM !== null ? fmtDurationMin(holdM) : '>=' + cfg.stagnant_exit_minutes + 'm'})`,
            loopLabel: '1-Minute Bar Loop (Tier 5 is 1m-only)',
            badgeCls: 'bg-slate-700/60 text-slate-200 border-slate-500/60',
            borderCls: 'border-slate-600/60 bg-slate-900/60',
            isInferred: false,
            effectiveReason,
            headline: `Exited flat position after ${holdM !== null ? fmtDurationMin(holdM) : '>=' + cfg.stagnant_exit_minutes + 'm'} with P/L staying flat between ${loTxt} and ${hiTxt}.`,
            explanation: `Tier 5 frees capital when theta decay erodes sideways positions whose P/L stays flat between ${loTxt} and ${hiTxt} without hitting profit targets or stop-losses for stagnant_exit_minutes=${cfg.stagnant_exit_minutes}m.`,
            checks: [
                { label: 'Minimum Stagnant Hold', threshold: `>= ${cfg.stagnant_exit_minutes}m`, actual: holdM !== null ? fmtDurationMin(holdM) : '--', met: true },
                { label: 'Stagnant P/L Band', threshold: `Between ${loTxt} and ${hiTxt}`, actual: fmtPct(pnlP), met: true },
                { label: 'Non-Positive Velocity', threshold: cfg.stagnant_exit_require_nonpositive_velocity ? 'v <= 0 required' : 'Bypassed', actual: 'Confirmed', met: true },
            ],
            higherTiersSkipped,
        };
    }

    // 8b) Simulated Ratchet Trajectory End (no exit rule fired within sample window)
    if (reasonLower === 'ratchet_window_close' || reasonLower.startsWith('window_close')) {
        return {
            tierCode: 'WINDOW END',
            title: 'Held to Window End (No Exit Rule Triggered)',
            quickLabel: 'Held to Window End',
            loopLabel: 'Ratchet Causal Trajectory Replay',
            badgeCls: 'bg-indigo-500/20 text-indigo-200 border-indigo-400/60',
            borderCls: 'border-indigo-500/45 bg-indigo-950/15',
            isInferred: false,
            effectiveReason,
            headline: `Price stayed within safe-hold / stop limits across all sampled bars; ended window at ${fmtPct(pnlP)} (Peak ${fmtPct(peakP)}, DD -${ddP !== null ? ddP.toFixed(2) : '0.00'}%).`,
            explanation: `No Profit Target, Dynamic Ratchet Tier, Dynamic Break-Even Floor, or Stop-Loss rule fired before this sampled price window ended under the active Ratchet schedule.`,
            checks: [
                { label: 'Tier 1 Fixed Profit Target', threshold: (cfg.profit_target_enabled && cfg.profit_target_pct > 0) ? `>= +${cfg.profit_target_pct.toFixed(1)}%` : 'Disabled', actual: `Peak ${fmtPct(peakP)}`, met: false },
                { label: 'Tier 3a Dynamic Ratchet', threshold: `Peak >= +${effBaseTsAct.toFixed(1)}% & DD > tier limit`, actual: `Peak ${fmtPct(peakP)}, DD -${ddP !== null ? ddP.toFixed(2) : '0.00'}%`, met: false },
                { label: 'Tier 3b Break-Even Floor', threshold: (dynActive && cfg.dynamic_breakeven_activation_pct > 0) ? `Peak >= +${cfg.dynamic_breakeven_activation_pct.toFixed(1)}% & P/L <= +${cfg.dynamic_breakeven_floor_pct.toFixed(1)}%` : 'Disabled', actual: `Exit ${fmtPct(pnlP)}`, met: false },
                { label: 'Tier 4 Stop-Loss Protection', threshold: cfg.stop_loss_enabled ? `Hard -${cfg.stop_loss_hard_pct.toFixed(1)}% / Soft -${cfg.stop_loss_pct.toFixed(1)}%` : 'Disabled', actual: `End ${fmtPct(pnlP)}`, met: false },
            ],
            higherTiersSkipped,
        };
    }

    // 9) Fallback: Broker reconciled / historical close without literal engine trigger reason — reconstruct from contract metrics & parms
    const inferredMatches = [];
    const inferredQuick = [];
    if (cfg.profit_target_enabled && cfg.profit_target_pct > 0 && pnlP !== null && pnlP >= cfg.profit_target_pct - 0.15) {
        inferredMatches.push(`Tier 1 · Fixed Profit Target (+${cfg.profit_target_pct.toFixed(1)}%): Exit P/L ${fmtPct(pnlP)} reached target.`);
        inferredQuick.push({ tag: '~TIER 1', label: `Likely Profit Target (+${cfg.profit_target_pct.toFixed(1)}%)` });
    }
    if (dynActive && cfg.dynamic_breakeven_activation_pct > 0 && peakP !== null && peakP >= cfg.dynamic_breakeven_activation_pct && pnlP !== null && pnlP <= cfg.dynamic_breakeven_floor_pct + 0.35) {
        inferredMatches.push(`Tier 3b · Break-Even Floor: Peak reached ${fmtPct(peakP)} (>= +${cfg.dynamic_breakeven_activation_pct.toFixed(1)}% arm), then closed at ${fmtPct(pnlP)} near the +${cfg.dynamic_breakeven_floor_pct.toFixed(1)}% floor.`);
        inferredQuick.push({ tag: '~TIER 3b', label: `Likely Break-Even Floor (+${cfg.dynamic_breakeven_floor_pct.toFixed(1)}%)` });
    }
    if (cfg.trailing_stop_enabled && peakP !== null && peakP >= effBaseTsAct && ddP !== null) {
        const refDd = activeRatchet ? Math.max(cfg.dynamic_min_drawdown_floor_pct, activeRatchet[1]) : cfg.trailing_drawdown_pct;
        if (ddP >= refDd * 0.8) {
            inferredMatches.push(`Tier 3a · ${activeRatchet ? 'Dynamic Ratchet' : 'Static'} Trailing Stop: Peak ${fmtPct(peakP)} drew down -${ddP.toFixed(2)}% (limit -${refDd.toFixed(2)}%).`);
            inferredQuick.push({ tag: '~TIER 3a', label: `Likely ${activeRatchet ? 'Ratchet' : 'Trailing'} Stop (pk ${fmtPct(peakP)}, -${ddP.toFixed(1)}% dd)` });
        }
    }
    if (cfg.stop_loss_enabled && cfg.stop_loss_hard_pct > 0 && pnlP !== null && pnlP <= -cfg.stop_loss_hard_pct + 0.35 && (holdM === null || holdM >= cfg.min_hold_minutes)) {
        inferredMatches.push(`Tier 4a · Hard Emergency Stop-Loss: Exit P/L ${fmtPct(pnlP)} crossed -${cfg.stop_loss_hard_pct.toFixed(1)}% after ${cfg.min_hold_minutes}m grace.`);
        inferredQuick.push({ tag: '~TIER 4a', label: `Likely Hard Stop-Loss (> ${cfg.stop_loss_hard_pct.toFixed(1)}% loss)` });
    } else if (cfg.stop_loss_enabled && cfg.stop_loss_pct > 0 && pnlP !== null && pnlP <= -cfg.stop_loss_pct + 0.35 && (holdM === null || holdM >= cfg.min_hold_minutes)) {
        inferredMatches.push(`Tier 4b · Soft Stop-Loss: Exit P/L ${fmtPct(pnlP)} breached -${cfg.stop_loss_pct.toFixed(1)}% after ${cfg.min_hold_minutes}m grace.`);
        inferredQuick.push({ tag: '~TIER 4b', label: `Likely Soft Stop-Loss (> ${cfg.stop_loss_pct.toFixed(1)}% loss)` });
    }
    if (cfg.stagnant_exit_enabled && holdM !== null && holdM >= cfg.stagnant_exit_minutes && pnlP !== null && pnlP >= cfg.stagnant_exit_min_pnl_pct && pnlP <= cfg.stagnant_exit_max_pnl_pct) {
        const loTxt = `${cfg.stagnant_exit_min_pnl_pct >= 0 ? '+' : ''}${cfg.stagnant_exit_min_pnl_pct.toFixed(1)}%`;
        const hiTxt = `${cfg.stagnant_exit_max_pnl_pct >= 0 ? '+' : ''}${cfg.stagnant_exit_max_pnl_pct.toFixed(1)}%`;
        inferredMatches.push(`Tier 5 · Stagnant Exit: Held ${fmtDurationMin(holdM)} with P/L staying flat between ${loTxt} and ${hiTxt}.`);
        inferredQuick.push({ tag: '~TIER 5', label: `Likely Stagnant Exit (${fmtDurationMin(holdM)})` });
    }

    const bestMatchText = inferredMatches.length > 0
        ? inferredMatches[0]
        : 'Close was recorded via broker order reconciliation (or Tier 2 RSI overbought signal / manual broker exit) without an inline OptionSeller trigger string.';

    return {
        tierCode: inferredMatches.length > 0 ? (inferredQuick[0].tag || 'MATCHED RULE') : 'RECONCILED',
        title: inferredMatches.length > 0 ? 'Reconstructed Exit Rule Match (From Broker Fill + Parms)' : 'Broker-Reconciled Close',
        quickLabel: inferredMatches.length > 0
            ? inferredQuick[0].label
            : (pnlP !== null && peakP !== null && peakP > 0 ? `Broker Close (${fmtPct(pnlP)}, pk ${fmtPct(peakP)})` : `Broker-Reconciled Close`),
        loopLabel: 'At-Trade Snapshot Comparison',
        badgeCls: inferredMatches.length > 0 ? 'bg-amber-500/20 text-amber-200 border-amber-400/60' : 'bg-slate-700/60 text-slate-200 border-slate-500/60',
        borderCls: inferredMatches.length > 0 ? 'border-amber-500/45 bg-amber-950/15' : 'border-slate-700 bg-slate-900/60',
        isInferred: true,
        effectiveReason: effectiveReason || 'broker_order_reconciled',
        headline: bestMatchText,
        explanation: inferredMatches.length > 0
            ? `This trade's stored tag is "${effectiveReason || 'reconciled'}" (reconciled from broker fill history), and its price trajectory & configured thresholds align directly with: ${inferredMatches.join(' ')}`
            : `This closed trade was synced from broker order history (${effectiveReason || 'reconciled'}). No separate automated OptionSeller trigger string was attached in the current session cache — it may have been triggered by Tier 2 overbought underlying RSI, a prior-session exit rule, or a manual sell at the broker.`,
        checks: [
            { label: 'Tier 1 Fixed Profit Target', threshold: (cfg.profit_target_enabled && cfg.profit_target_pct > 0) ? `>= +${cfg.profit_target_pct.toFixed(1)}%` : 'Disabled', actual: `Exit ${fmtPct(pnlP)}`, met: Boolean(cfg.profit_target_enabled && pnlP !== null && pnlP >= cfg.profit_target_pct) },
            { label: 'Tier 3a Trailing Stop', threshold: cfg.trailing_stop_enabled ? `Peak >= +${effBaseTsAct.toFixed(1)}%, DD > -${(activeRatchet ? Math.max(cfg.dynamic_min_drawdown_floor_pct, activeRatchet[1]) : cfg.trailing_drawdown_pct).toFixed(1)}%` : 'Disabled', actual: `Peak ${fmtPct(peakP)}, DD -${ddP !== null ? ddP.toFixed(2) : '0.00'}%`, met: Boolean(cfg.trailing_stop_enabled && peakP !== null && peakP >= effBaseTsAct && ddP !== null && ddP >= (activeRatchet ? Math.max(cfg.dynamic_min_drawdown_floor_pct, activeRatchet[1]) : cfg.trailing_drawdown_pct) * 0.8) },
            { label: 'Tier 3b Break-Even Floor', threshold: (dynActive && cfg.dynamic_breakeven_activation_pct > 0) ? `Peak >= +${cfg.dynamic_breakeven_activation_pct.toFixed(1)}% -> Floor +${cfg.dynamic_breakeven_floor_pct.toFixed(1)}%` : 'Disabled', actual: `Peak ${fmtPct(peakP)}, Exit ${fmtPct(pnlP)}`, met: Boolean(dynActive && cfg.dynamic_breakeven_activation_pct > 0 && peakP !== null && peakP >= cfg.dynamic_breakeven_activation_pct && pnlP !== null && pnlP <= cfg.dynamic_breakeven_floor_pct + 0.35) },
            { label: 'Tier 4 Stop-Loss Protection', threshold: cfg.stop_loss_enabled ? `Hard -${cfg.stop_loss_hard_pct.toFixed(1)}% / Soft -${cfg.stop_loss_pct.toFixed(1)}% (after ${cfg.min_hold_minutes}m)` : 'Disabled', actual: `Exit ${fmtPct(pnlP)}, Hold ${holdM !== null ? fmtDurationMin(holdM) : '--'}`, met: Boolean(cfg.stop_loss_enabled && pnlP !== null && pnlP <= -cfg.stop_loss_pct + 0.35) },
        ],
        higherTiersSkipped: inferredMatches.length > 1 ? inferredMatches.slice(1) : [],
    };
}

const _dynExitQuickSellLogCache = {};
const _dynExitQuickSellLogPending = {};

function _buildDynExitQuickBadgeHtml({ selectedContract, isClosed, cfg, metrics, sellLogEntry, cacheKey }) {
    if (!selectedContract || !isClosed) return '';
    const m = metrics || {};
    const analysis = _parseClosingRuleAnalysis({
        rawReason: selectedContract.reason,
        matchedSellLog: sellLogEntry || null,
        selectedContract,
        isClosed,
        cfg,
        peakP: m.peakP ?? null,
        ddP: m.ddP ?? null,
        pnlP: m.pnlP ?? null,
        holdM: m.holdM ?? null,
    });
    const labelText = analysis.quickLabel || analysis.title || 'Closed';
    const fullTip = `${analysis.tierCode} · ${analysis.title}\n${analysis.headline}${analysis.effectiveReason ? `\nTrigger: ${analysis.effectiveReason}` : ''}\n(Click for full Exit Details audit)`;
    return `<button id="dynExitQuickExitBadge" type="button" onclick="openClosingRulePopup()" data-cache-key="${escSvg(cacheKey || '')}" class="inline-flex items-center gap-1.5 px-2 py-0.5 rounded border text-[10px] mono font-semibold transition cursor-pointer hover:brightness-110 max-w-full min-w-0 ${analysis.badgeCls}" title="${escSvg(fullTip)}"><span class="text-[9px] uppercase tracking-wider opacity-80 shrink-0">Exit:</span><span class="font-bold uppercase tracking-wide shrink-0">${escSvg(analysis.tierCode)}</span><span class="opacity-60 shrink-0">&middot;</span><span class="truncate max-w-[260px] sm:max-w-[340px]">${escSvg(labelText)}</span></button>`;
}

async function _ensureDynExitQuickSellLogLoaded(sc, cacheKey, cfg, metrics) {
    if (!sc || !cacheKey || _dynExitQuickSellLogPending[cacheKey] || _dynExitQuickSellLogCache[cacheKey] !== undefined) return;
    const soldMs = Date.parse(sc.sold_at_utc || '');
    const sym = String(sc.underlying || sc.contract || '').trim().toUpperCase();
    if (!Number.isFinite(soldMs) || !sym || typeof fetch !== 'function') return;
    _dynExitQuickSellLogPending[cacheKey] = true;
    try {
        const params = new URLSearchParams({
            exact_symbol: sym,
            stream: 'SELL',
            start_ms: String(soldMs - 120000),
            stop_ms: String(soldMs + 120000),
            limit: '100',
            limit_per_file: '50000',
            _ts: String(Date.now()),
        });
        const res = await fetch(`/api/option-logs?${params.toString()}`, { cache: 'no-store' });
        const data = res && res.ok ? await res.json() : null;
        const entries = (data && data.status === 'ok' && Array.isArray(data.entries)) ? data.entries : [];
        const targetCon = String(sc.contract || '').trim().toUpperCase();
        const sellMatches = entries.filter((e) => {
            const con = String(e.contract || '').trim().toUpperCase();
            if (con && targetCon && con !== targetCon) return false;
            const dec = String(e.decision || e.event || '').toUpperCase();
            return dec.includes('QUALIFIED') || dec.includes('ORDER') || dec.includes('SUBMITTED') || dec.includes('SELL');
        });
        sellMatches.sort((a, b) => {
            const pa = String(a.decision || a.event || '').toUpperCase().includes('QUALIFIED') ? 0 : 1;
            const pb = String(b.decision || b.event || '').toUpperCase().includes('QUALIFIED') ? 0 : 1;
            if (pa !== pb) return pa - pb;
            const da = Math.abs((Number(a.timestamp_epoch_ms) || 0) - soldMs);
            const db = Math.abs((Number(b.timestamp_epoch_ms) || 0) - soldMs);
            return da - db;
        });
        const matched = sellMatches[0] || entries[0] || null;
        _dynExitQuickSellLogCache[cacheKey] = matched;
        const badgeEl = document.getElementById('dynExitQuickExitBadge');
        if (badgeEl && badgeEl.dataset.cacheKey === cacheKey) {
            const tmp = document.createElement('div');
            tmp.innerHTML = _buildDynExitQuickBadgeHtml({
                selectedContract: sc,
                isClosed: true,
                cfg,
                metrics,
                sellLogEntry: matched,
                cacheKey,
            });
            const nextEl = tmp.firstElementChild;
            if (nextEl) {
                badgeEl.replaceWith(nextEl);
            }
        }
    } catch (_) {
        _dynExitQuickSellLogCache[cacheKey] = null;
    } finally {
        delete _dynExitQuickSellLogPending[cacheKey];
    }
}

function _renderClosingRulePopup(ctx, matchedSellLog = null, logLookupStatus = 'idle') {
    const titleEl = document.getElementById('closingRulePopupTitle');
    const subEl = document.getElementById('closingRulePopupSubtitle');
    const bodyEl = document.getElementById('closingRulePopupBody');
    if (!bodyEl) return;

    const { selectedContract, isClosed, cfg, usingTradeSnapshot, snapMeta, liveDyn, subtitleOverride, statusBadgeLabel, ratchetBannerHtml, exitDateLabel, logLookupLabel } = ctx;
    if (!selectedContract) {
        if (titleEl) titleEl.textContent = 'Exit Details';
        if (subEl) subEl.textContent = 'No contract selected — select an open or closed contract to inspect its exit rules';
        bodyEl.innerHTML = `
            <div class="p-4 rounded-xl bg-slate-950/80 border border-slate-800 space-y-2.5 text-slate-300">
                <div class="font-bold text-white text-sm">No Contract Selected</div>
                <p class="leading-relaxed text-slate-300">Choose a <strong class="text-amber-300">[CLOSED]</strong> contract from the <strong>Contract:</strong> dropdown at the top of the Dynamic Exit Rules modal to inspect the exact rules that closed/sold it, or pick an <strong class="text-indigo-300">[OPEN]</strong> position to see its currently armed exit guards.</p>
                <div class="pt-2 border-t border-slate-800/80 text-[11px] text-slate-400">
                    Evaluation priority runs strictly top-down: <strong>Tier 0</strong> Friday EOD Flatten &rarr; <strong>Tier 1</strong> Fixed Profit Target &rarr; <strong>Tier 2</strong> Overbought RSI &rarr; <strong>Tier 3a</strong> Dynamic Ratchet Trailing Stop &rarr; <strong>Tier 3b</strong> Break-Even &rarr; <strong>Tier 4a</strong> Hard Stop-Loss &rarr; <strong>Tier 4b</strong> Soft Stop-Loss &rarr; <strong>Tier 5</strong> Stagnant Exit.
                </div>
            </div>
        `;
        return;
    }

    const pts = selectedContract.history || [];
    const pnlP = safeNum(isClosed ? selectedContract.total_pnl_pct : selectedContract.pnl_pct);
    const pnlD = safeNum(isClosed ? selectedContract.total_pnl_dollars : selectedContract.pnl_dollars);
    const peakFromPts = pts.length ? Math.max(...pts.map((p) => safeNum(p.pnl_pct) ?? -999)) : pnlP;
    const peakP = ctx.explicitPeakPct != null
        ? safeNum(ctx.explicitPeakPct)
        : (liveDyn && safeNum(liveDyn.peak_pnl_pct) !== null ? safeNum(liveDyn.peak_pnl_pct) : (peakFromPts > -900 ? peakFromPts : pnlP));
    const ddP = ctx.explicitDdPct != null
        ? safeNum(ctx.explicitDdPct)
        : (liveDyn && safeNum(liveDyn.drawdown_pct) !== null
            ? safeNum(liveDyn.drawdown_pct)
            : ((peakP !== null && pnlP !== null && peakP > pnlP) ? (((1 + peakP / 100) - (1 + pnlP / 100)) / (1 + peakP / 100)) * 100 : 0));
    const rawBuyMs = selectedContract.purchased_at_utc ? Date.parse(selectedContract.purchased_at_utc) : NaN;
    const sellMs = isClosed && selectedContract.sold_at_utc ? Date.parse(selectedContract.sold_at_utc) : NaN;
    const effBuyMs = rawBuyMs;
    const holdM = isClosed
        ? Math.max(
            safeNum(selectedContract.hold_minutes) ?? 0,
            (Number.isFinite(sellMs) && Number.isFinite(effBuyMs) && sellMs > effBuyMs) ? (sellMs - effBuyMs) / 60000 : 0
        )
        : (Number.isFinite(effBuyMs) ? Math.max(0, (Date.now() - effBuyMs) / 60000) : pts.length);

    if (titleEl) {
        titleEl.textContent = isClosed
            ? `Exit Details — ${selectedContract.contract}`
            : `Live Exit Watch — ${selectedContract.contract} (Open)`;
    }
    if (subEl) {
        if (subtitleOverride) {
            subEl.textContent = subtitleOverride;
        } else {
            const parmsTxt = usingTradeSnapshot
                ? `Evaluated using At-Trade snapshot (${snapMeta.timingLabel || 'At Exit'}${snapMeta.snapId ? ` #${snapMeta.snapId.slice(0, 8)}` : ''})`
                : 'Evaluated using Active parms.ini';
            subEl.textContent = `${isClosed ? 'Closed trade exit audit' : 'Open position — not sold yet'} · ${parmsTxt}`;
        }
    }

    const ep = safeNum(selectedContract.entry_price);
    const xp = safeNum(isClosed ? selectedContract.exit_price : selectedContract.current_price);
    const pnlCls = (pnlP ?? 0) >= 0 ? 'text-emerald-400' : 'text-rose-400';

    const statusText = statusBadgeLabel || (isClosed ? 'CLOSED TRADE' : 'OPEN POSITION');
    const headerGridHtml = `
        <div class="grid grid-cols-2 sm:grid-cols-4 gap-2.5 mono text-[11px]">
            <div class="p-2.5 rounded-xl bg-slate-950/70 border border-slate-800">
                <div class="text-[10px] text-slate-400 uppercase font-sans">Status</div>
                <div class="font-bold mt-0.5 ${isClosed ? 'text-amber-300' : 'text-indigo-300'}">${escSvg(statusText)}</div>
                <div class="text-[10px] text-slate-400 mt-0.5">Hold: ${holdM !== null ? fmtDurationMin(holdM) : '--'}</div>
            </div>
            <div class="p-2.5 rounded-xl bg-slate-950/70 border border-slate-800">
                <div class="text-[10px] text-slate-400 uppercase font-sans">Entry &rarr; ${escSvg(exitDateLabel || (isClosed ? 'Exit' : 'Mark'))}</div>
                <div class="font-bold text-white mt-0.5">${ep !== null ? `$${ep.toFixed(2)}` : '--'} &rarr; ${xp !== null ? `$${xp.toFixed(2)}` : '--'}</div>
                <div class="text-[10px] text-slate-400 mt-0.5">Qty: ${escSvg(selectedContract.qty ?? '--')}</div>
            </div>
            <div class="p-2.5 rounded-xl bg-slate-950/70 border border-slate-800">
                <div class="text-[10px] text-slate-400 uppercase font-sans">${statusBadgeLabel ? 'Replay' : (isClosed ? 'Realized' : 'Current')} P/L</div>
                <div class="font-bold mt-0.5 ${pnlCls}">${pnlP !== null ? (pnlP >= 0 ? '+' : '') + pnlP.toFixed(2) + '%' : '--'}</div>
                <div class="text-[10px] ${pnlCls} mt-0.5">${pnlD !== null ? fmtSignedDollars(pnlD) : '--'}</div>
            </div>
            <div class="p-2.5 rounded-xl bg-slate-950/70 border border-slate-800">
                <div class="text-[10px] text-slate-400 uppercase font-sans">Peak &amp; Drawdown</div>
                <div class="font-bold text-emerald-300 mt-0.5">Peak ${peakP !== null ? (peakP >= 0 ? '+' : '') + peakP.toFixed(2) + '%' : '--'}</div>
                <div class="text-[10px] text-amber-300 mt-0.5">DD -${ddP !== null ? ddP.toFixed(2) : '0.00'}%</div>
            </div>
        </div>
    `;

    if (!isClosed) {
        const sb = liveDyn ? _fmtDynamicStatusBadge(liveDyn.status, cfg.dynamic_rules_mode) : { label: 'WATCHING', cls: 'bg-slate-800 text-slate-300 border-slate-700' };
        const effDd = liveDyn ? safeNum(liveDyn.eff_ts_drawdown_pct) : null;
        const effSl = liveDyn ? safeNum(liveDyn.eff_sl_pct) : cfg.stop_loss_pct;
        bodyEl.innerHTML = `
            ${headerGridHtml}
            <div class="p-4 rounded-xl border border-indigo-500/45 bg-indigo-950/15 space-y-2">
                <div class="flex flex-wrap items-center justify-between gap-2">
                    <div class="flex items-center gap-2">
                        <span class="px-2 py-0.5 rounded border text-[10px] font-bold mono ${sb.cls}">${escSvg(sb.label)}</span>
                        <span class="text-sm font-bold text-white">Position Still Open — No Exit Rule Has Triggered Yet</span>
                    </div>
                </div>
                <p class="text-slate-300 leading-relaxed">
                    ${selectedContract.contract} is actively held and evaluated every ${cfg.fast_pnl_exit_enabled ? '<strong>5 seconds</strong> (Tiers 0, 1, 3a, 3b, 4a) and every <strong>1 minute</strong> (all Tiers 0–5)' : '<strong>1 minute</strong> (Tiers 0–5)'}.
                    ${liveDyn && liveDyn.ratchet_armed && peakP !== null && effDd !== null ? ` Dynamic Trailing Stop is <strong class="text-emerald-300">ARMED</strong> (allowing -${effDd.toFixed(2)}% drawdown from +${peakP.toFixed(2)}% peak).` : ''}
                    ${liveDyn && liveDyn.breakeven_armed ? ` Break-Even Floor is <strong class="text-indigo-300">ARMED at +${cfg.dynamic_breakeven_floor_pct.toFixed(1)}%</strong>.` : ''}
                    ${effSl > 0 ? ` Soft Stop-Loss watches below <strong class="text-rose-300">-${effSl.toFixed(2)}%</strong> after ${cfg.min_hold_minutes}m grace.` : ''}
                </p>
            </div>
        `;
        return;
    }

    const analysis = _parseClosingRuleAnalysis({
        rawReason: selectedContract.reason,
        matchedSellLog,
        selectedContract,
        isClosed,
        cfg,
        peakP,
        ddP,
        pnlP,
        holdM,
    });

    const logStatusHtml = logLookupStatus === 'loading'
        ? `<span class="text-[10px] mono temp-info-blink">Checking option_seller log files...</span>`
        : (matchedSellLog
            ? `<span class="text-[10px] mono text-emerald-300">Matched OptionSeller execution log</span>`
            : `<span class="text-[10px] mono text-slate-500">${escSvg(logLookupLabel || 'From recorded contract history')}</span>`);

    bodyEl.innerHTML = `
        ${headerGridHtml}
        ${ratchetBannerHtml || ''}

        <!-- Primary Triggered Rule Card -->
        <div class="p-4 rounded-xl border ${analysis.borderCls} space-y-2.5">
            <div class="flex flex-wrap items-center justify-between gap-2">
                <div class="flex flex-wrap items-center gap-2">
                    <span class="px-2 py-0.5 rounded border text-[10px] font-bold mono ${analysis.badgeCls}">${escSvg(analysis.tierCode)}</span>
                    <span class="text-sm font-bold text-white">${escSvg(analysis.title)}</span>
                </div>
                <span class="text-[10px] mono px-2 py-0.5 rounded bg-slate-950/90 border border-slate-700 text-slate-300">${escSvg(analysis.loopLabel)}</span>
            </div>
            <p class="text-[12px] font-semibold text-slate-100 leading-snug">${escSvg(analysis.headline)}</p>
            <p class="text-[11px] text-slate-300 leading-relaxed">${escSvg(analysis.explanation)}</p>
        </div>

        <!-- Condition Verification Table -->
        <div class="rounded-xl border border-slate-800 bg-slate-950/70 overflow-hidden">
            <div class="px-3.5 py-2 bg-slate-950 border-b border-slate-800 flex items-center justify-between gap-2">
                <span class="text-[11px] font-bold uppercase tracking-wider text-slate-200">Exit Conditions Checked</span>
                ${logStatusHtml}
            </div>
            <div class="divide-y divide-slate-800/80">
                ${analysis.checks.map((ch) => `
                    <div class="px-3.5 py-2 grid grid-cols-1 sm:grid-cols-12 gap-2 items-center text-[11px]">
                        <div class="sm:col-span-4 font-semibold text-slate-200">${escSvg(ch.label)}</div>
                        <div class="sm:col-span-4 mono text-slate-400 text-[10.5px]">Rule: <span class="text-indigo-300">${escSvg(ch.threshold)}</span></div>
                        <div class="sm:col-span-4 mono flex items-center justify-between gap-2 text-[10.5px]">
                            <span class="text-slate-100">${escSvg(ch.actual)}</span>
                            <span class="px-1.5 py-0.5 rounded border font-bold text-[9px] shrink-0 ${ch.met ? 'bg-emerald-500/15 text-emerald-300 border-emerald-500/40' : 'bg-slate-800 text-slate-400 border-slate-700'}">${ch.met ? 'MET' : 'NO'}</span>
                        </div>
                    </div>
                `).join('')}
            </div>
        </div>

        ${analysis.higherTiersSkipped.length ? `
            <div class="p-3 rounded-xl border border-slate-800 bg-slate-950/60 space-y-1">
                <div class="text-[10.5px] font-bold uppercase tracking-wider text-slate-400">${analysis.isInferred ? 'Other Evaluated Rules' : 'Higher-Priority Tiers Checked Before Exit'}</div>
                <ul class="space-y-0.5 text-[10.5px] mono text-slate-300 list-disc list-inside">
                    ${analysis.higherTiersSkipped.map((line) => `<li>${escSvg(line)}</li>`).join('')}
                </ul>
            </div>
        ` : ''}

        <!-- Audit Footer: Exact Trigger Reason, Timestamps, Order IDs & Matched Log -->
        <div class="p-3 rounded-xl border border-slate-800 bg-slate-950/75 space-y-1.5 text-[10.5px] mono">
            <div class="flex flex-wrap items-center justify-between gap-2 px-2.5 py-1 bg-slate-800/70 border border-slate-700/60 rounded-lg text-xs">
                <span class="text-slate-400">Recorded Trigger String:</span>
                <span class="mono font-semibold text-amber-300 break-all">${escSvg(analysis.effectiveReason || '--')}</span>
            </div>
            <div class="flex flex-wrap items-center justify-between gap-2 px-2.5 py-1 bg-slate-800/70 border border-slate-700/60 rounded-lg text-xs">
                <span class="text-slate-400">Bought / Sold Time:</span>
                <span class="mono font-semibold text-slate-200">${escSvg(fmtShortLocalTsWithSec(selectedContract.purchased_at_utc))} &rarr; ${escSvg(fmtShortLocalTsWithSec(selectedContract.sold_at_utc))} <span class="text-slate-400">(${escSvg(_fmtEtTimestamp(selectedContract.sold_at_utc))})</span></span>
            </div>
            <div class="flex flex-wrap items-center justify-between gap-2 px-2.5 py-1 bg-slate-800/70 border border-slate-700/60 rounded-lg text-xs">
                <span class="text-slate-400">Buy / Sell Order IDs:</span>
                <span class="mono font-semibold text-slate-200 break-all">${escSvg(selectedContract.buy_order_id || '--')} &rarr; ${escSvg(selectedContract.sell_order_id || '--')}</span>
            </div>
            ${matchedSellLog ? `
                <div class="pt-1.5 mt-1 border-t border-slate-800/80 text-slate-300 space-y-0.5">
                    <div class="text-emerald-300 font-semibold">Matched Log (${escSvg(matchedSellLog.decision || matchedSellLog.event || 'SELL')}) · ${escSvg(matchedSellLog.provider || '--')} · RSI ${matchedSellLog.rsi != null ? Number(matchedSellLog.rsi).toFixed(2) : '--'} · v ${matchedSellLog.velocity != null ? Number(matchedSellLog.velocity).toFixed(4) : '--'} · a ${matchedSellLog.acceleration != null ? Number(matchedSellLog.acceleration).toFixed(4) : '--'}</div>
                    ${matchedSellLog.reason ? `<div class="text-slate-400 break-all">${escSvg(matchedSellLog.reason)}</div>` : ''}
                </div>
            ` : ''}
        </div>
    `;
}

async function openClosingRulePopup(overrideCtx = null) {
    const modal = document.getElementById('closingRulePopupModal');
    if (!modal) return;
    const ctx = overrideCtx || _resolveClosingRuleSelectionContext();
    modal.classList.remove('hidden');
    const seq = ++_closingRulePopupSeq;

    const allowLookup = ctx.allowLogLookup !== false;
    const needLogLookup = Boolean(allowLookup && ctx.selectedContract && ctx.isClosed && ctx.selectedContract.sold_at_utc && typeof fetch === 'function');
    _renderClosingRulePopup(ctx, null, needLogLookup ? 'loading' : 'idle');

    if (!needLogLookup) return;
    try {
        const sc = ctx.selectedContract;
        const soldMs = Date.parse(sc.sold_at_utc);
        const sym = String(sc.underlying || sc.contract || '').trim().toUpperCase();
        if (!Number.isFinite(soldMs) || !sym) return;
        const params = new URLSearchParams({
            exact_symbol: sym,
            stream: 'SELL',
            start_ms: String(soldMs - 120000),
            stop_ms: String(soldMs + 120000),
            limit: '100',
            limit_per_file: '50000',
            _ts: String(Date.now()),
        });
        const res = await fetch(`/api/option-logs?${params.toString()}`, { cache: 'no-store' });
        const data = res && res.ok ? await res.json() : null;
        if (seq !== _closingRulePopupSeq || modal.classList.contains('hidden')) return;
        const entries = (data && data.status === 'ok' && Array.isArray(data.entries)) ? data.entries : [];
        const targetCon = String(sc.contract || '').trim().toUpperCase();
        const sellMatches = entries.filter((e) => {
            const con = String(e.contract || '').trim().toUpperCase();
            if (con && targetCon && con !== targetCon) return false;
            const dec = String(e.decision || e.event || '').toUpperCase();
            return dec.includes('QUALIFIED') || dec.includes('ORDER') || dec.includes('SUBMITTED') || dec.includes('SELL');
        });
        sellMatches.sort((a, b) => {
            const pa = String(a.decision || a.event || '').toUpperCase().includes('QUALIFIED') ? 0 : 1;
            const pb = String(b.decision || b.event || '').toUpperCase().includes('QUALIFIED') ? 0 : 1;
            if (pa !== pb) return pa - pb;
            const da = Math.abs((Number(a.timestamp_epoch_ms) || 0) - soldMs);
            const db = Math.abs((Number(b.timestamp_epoch_ms) || 0) - soldMs);
            return da - db;
        });
        const matchedSellLog = sellMatches[0] || entries[0] || null;
        _renderClosingRulePopup(overrideCtx || _resolveClosingRuleSelectionContext(), matchedSellLog, 'done');
    } catch (_) {
        if (seq === _closingRulePopupSeq && !modal.classList.contains('hidden')) {
            _renderClosingRulePopup(overrideCtx || _resolveClosingRuleSelectionContext(), null, 'done');
        }
    }
}




