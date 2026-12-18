// JBOA-RSI Operational Dashboard — FindBest, Analyze Day, Strike Analyzer, Docs Viewer & Shortcuts
// Loaded 4th after trade_modals.js.

// =========================================================================================
// FIND BEST — OPTION SELLER EXIT & PARMS.INI TUNING ANALYZER ([dashboard] findbest=true)
// =========================================================================================
let latestFindBest = null;
let findBestViewMode = 'combined'; // 'combined' | 'optionchains' | 'history'
let findBestRowFilter = 'all'; // 'all' | 'profit' | 'loss' | 'chain'
let findBestRowSort = 'time'; // 'time' | 'best' | 'worst'
let _findBestAbortCtrl = null;
let _findBestReqSeq = 0;
let _findBestLastItem = null;

function _fmtFindBestLocalTs(epochMs, fallbackIso = '') {
    let ms = (typeof epochMs === 'number' && Number.isFinite(epochMs) && epochMs > 0) ? epochMs : NaN;
    if (!Number.isFinite(ms) && fallbackIso) {
        ms = Date.parse(fallbackIso);
    }
    if (!Number.isFinite(ms) || ms <= 0) {
        return { short: '--', full: '--', title: '--' };
    }
    const d = new Date(ms);
    const pad2 = (n) => String(n).padStart(2, '0');
    const { tzAbbr } = _getBrowserTzInfo();
    const md = `${pad2(d.getMonth() + 1)}-${pad2(d.getDate())}`;
    const hms = `${pad2(d.getHours())}:${pad2(d.getMinutes())}:${pad2(d.getSeconds())}`;
    return {
        short: `${md} ${hms}`,
        full: `${d.getFullYear()}-${md} ${hms} ${tzAbbr}`,
        title: `${d.getFullYear()}-${md} ${hms} ${tzAbbr} (UTC: ${d.toISOString()})`,
    };
}

async function openFindBestFromDrilldown() {
    if (!FINDBEST_ENABLED) return;
    const data = latestOptionHistory || { open_contracts: [], closed_contracts: [] };
    const isBuyer = optionDrilldownMode === 'buyer';
    let selectedItem = null;
    if (isBuyer) {
        const openItems = data.open_contracts || [];
        if (openItems.length === 0) return;
        const found = openItems.find(c => c.contract === selectedBuyerContract) || openItems[0];
        if (found) selectedItem = { ...found, _is_open: true };
    } else {
        const closedItems = data.closed_contracts || [];
        if (closedItems.length === 0) return;
        const found = closedItems.find(c => c.trade_id === selectedSellerTradeId) || closedItems[0];
        if (found) selectedItem = { ...found, _is_open: false };
    }
    if (!selectedItem) return;
    _findBestLastItem = selectedItem;
    findBestViewMode = 'combined';
    findBestRowFilter = 'all';
    findBestRowSort = 'time';
    const badge = document.getElementById('findBestContractBadge');
    if (badge) badge.textContent = selectedItem.contract || '--';
    const modal = document.getElementById('findBestModal');
    if (modal) modal.classList.remove('hidden');
    await fetchFindBestAnalysis(selectedItem);
}

function closeFindBestModal() {
    if (_findBestAbortCtrl) {
        try { _findBestAbortCtrl.abort(); } catch (_) {}
        _findBestAbortCtrl = null;
    }
    const modal = document.getElementById('findBestModal');
    if (modal) modal.classList.add('hidden');
}

function refreshFindBestAnalysis() {
    if (_findBestLastItem) {
        fetchFindBestAnalysis(_findBestLastItem);
    }
}

function setFindBestViewMode(mode) {
    findBestViewMode = mode || 'combined';
    renderFindBestModal();
}

function setFindBestRowFilter(f) {
    findBestRowFilter = f || 'all';
    renderFindBestModal();
}

function setFindBestRowSort(s) {
    findBestRowSort = s || 'time';
    renderFindBestModal();
}

async function fetchFindBestAnalysis(selectedItem) {
    if (!FINDBEST_ENABLED || !selectedItem) return;
    const pane = document.getElementById('findBestPane');
    const btn = document.getElementById('btnFindBestRefresh');
    if (btn) {
        btn.disabled = true;
        btn.textContent = 'Analyzing...';
    }
    const isOpenReq = Boolean(selectedItem._is_open);
    if (pane) {
        pane.innerHTML = `<div class="text-xs text-center py-14 mono temp-info-blink">${isOpenReq ? 'Scanning option chain captures, 1-minute history &amp; dynamic rules from buy to now...' : 'Scanning option chain captures &amp; 1-minute contract history between buy and sell...'}</div>`;
    }
    if (_findBestAbortCtrl) {
        try { _findBestAbortCtrl.abort(); } catch (_) {}
    }
    _findBestAbortCtrl = typeof AbortController !== 'undefined' ? new AbortController() : null;
    const reqSeq = ++_findBestReqSeq;

    const params = new URLSearchParams();
    if (isOpenReq) params.set('is_open', '1');
    if (selectedItem.trade_id) params.set('trade_id', String(selectedItem.trade_id));
    if (selectedItem.contract) params.set('contract', String(selectedItem.contract));
    if (selectedItem.underlying) params.set('underlying', String(selectedItem.underlying));
    if (selectedItem.purchased_at_utc) params.set('buy_utc', String(selectedItem.purchased_at_utc));
    if (!isOpenReq && selectedItem.sold_at_utc) params.set('sell_utc', String(selectedItem.sold_at_utc));
    if (selectedItem.entry_price != null) params.set('entry_price', String(selectedItem.entry_price));
    const endPriceParam = isOpenReq ? selectedItem.current_price : selectedItem.exit_price;
    if (endPriceParam != null) params.set('exit_price', String(endPriceParam));
    if (selectedItem.qty != null) params.set('qty', String(selectedItem.qty));
    params.set('_ts', String(Date.now()));

    try {
        const fetchOpts = { cache: 'no-store' };
        if (_findBestAbortCtrl) fetchOpts.signal = _findBestAbortCtrl.signal;
        const res = await fetch(`/api/findbest?${params.toString()}`, fetchOpts);
        const payload = await res.json();
        if (reqSeq !== _findBestReqSeq) return;
        if (res.ok && payload && payload.status === 'ok') {
            latestFindBest = payload;
            const views = payload.views || {};
            const ocCount = (views.optionchains && views.optionchains.total_points) || 0;
            const combCount = (views.combined && views.combined.total_points) || 0;
            if (combCount === 0 && ocCount > 0) {
                findBestViewMode = 'optionchains';
            }
            renderFindBestModal();
        } else if (pane) {
            pane.innerHTML = `<div class="text-xs text-rose-400 text-center py-12 mono">Find Best analysis failed: ${escSvg((payload && payload.message) || 'Unknown error')}</div>`;
        }
    } catch (err) {
        if (err && err.name === 'AbortError') return;
        if (pane) {
            pane.innerHTML = `<div class="text-xs text-rose-400 text-center py-12 mono">Error running Find Best analysis: ${escSvg(err.message)}</div>`;
        }
    } finally {
        if (btn) {
            btn.disabled = false;
            btn.textContent = 'Re-analyze';
        }
    }
}

function renderFindBestModal() {
    const pane = document.getElementById('findBestPane');
    if (!pane || !latestFindBest) return;
    const d = latestFindBest;
    const tr = d.trade || {};
    const views = d.views || {};
    const liveParams = d.current_parms || {};
    const { tzName: browserTzName, tzAbbr: browserTzAbbr } = _getBrowserTzInfo();

    const view = views[findBestViewMode] || views.combined || views.optionchains || views.history || {};
    const totalPts = Number(view.total_points || 0);
    const combPts = Number((views.combined && views.combined.total_points) || 0);
    const ocPts = Number((views.optionchains && views.optionchains.total_points) || 0);
    const histPts = Number((views.history && views.history.total_points) || 0);

    const buyFmt = _fmtFindBestLocalTs(tr.buy_epoch_ms, tr.buy_utc);
    const sellFmt = _fmtFindBestLocalTs(tr.sell_epoch_ms, tr.sell_utc);

    const isOpenTrade = Boolean(tr.is_open);
    const badge = document.getElementById('findBestContractBadge');
    if (badge) badge.textContent = tr.contract || '--';
    const sub = document.getElementById('findBestSubtitle');
    if (sub) {
        const holdStr = tr.hold_minutes != null ? fmtDurationMin(tr.hold_minutes) : '--';
        sub.textContent = isOpenTrade
            ? `${tr.underlying || '--'} · OPEN POSITION · Qty ${tr.qty || 1} · Entry $${Number(tr.entry_price || 0).toFixed(2)} → Mark $${Number(tr.exit_price || 0).toFixed(2)} · Window (${browserTzAbbr}): ${buyFmt.short} → Now ${sellFmt.short} (${holdStr})`
            : `${tr.underlying || '--'} · Qty ${tr.qty || 1} · Entry $${Number(tr.entry_price || 0).toFixed(2)} → Exit $${Number(tr.exit_price || 0).toFixed(2)} · Window (${browserTzAbbr}): ${buyFmt.short} → ${sellFmt.short} (${holdStr})`;
        sub.title = `Browser TZ: ${browserTzName} · Buy: ${buyFmt.title} · ${isOpenTrade ? 'Evaluated' : 'Sell'}: ${sellFmt.title}`;
    }

    const fmtPct = (v) => (v === null || v === undefined || !Number.isFinite(Number(v))) ? '--' : `${Number(v) >= 0 ? '+' : ''}${Number(v).toFixed(2)}%`;
    const fmtDol = (v) => (v === null || v === undefined || !Number.isFinite(Number(v))) ? '--' : fmtSignedDollars(Number(v));
    const fmtNum = (v, dec = 2) => (v === null || v === undefined || !Number.isFinite(Number(v))) ? '--' : Number(v).toFixed(dec);
    const pctCls = (v) => (v === null || v === undefined || !Number.isFinite(Number(v))) ? 'text-slate-300' : (Number(v) > 0 ? 'text-emerald-400' : (Number(v) < 0 ? 'text-rose-400' : 'text-slate-300'));

    const viewBtnCls = (m) => findBestViewMode === m
        ? 'px-2.5 py-1 rounded-md bg-amber-600 text-white font-semibold'
        : 'px-2.5 py-1 rounded-md text-slate-400 hover:text-white';

    const best = view.best_point || null;
    const worst = view.worst_point || null;
    const bestFmt = best ? _fmtFindBestLocalTs(best.timestamp_epoch_ms, best.timestamp_utc) : { short: '--', full: '--', title: '--' };
    const worstFmt = worst ? _fmtFindBestLocalTs(worst.timestamp_epoch_ms, worst.timestamp_utc) : { short: '--', full: '--', title: '--' };

    const actPnlPct = safeNum(tr.actual_pnl_pct);
    const actPnlDol = safeNum(tr.actual_pnl_dollars);
    const tradeStatusPill = isOpenTrade
        ? '<span class="px-2 py-0.5 rounded bg-indigo-500/15 text-indigo-300 border border-indigo-500/40 text-[10px] font-bold uppercase">OPEN POSITION (LIVE)</span>'
        : '<span class="px-2 py-0.5 rounded bg-amber-500/15 text-amber-300 border border-amber-500/40 text-[10px] font-bold uppercase">CLOSED TRADE</span>';

    const parmsSrc = String(d.parms_source || 'current_parms_fallback');
    const snapId = d.parms_snapshot_id ? String(d.parms_snapshot_id) : '';
    const parmsSrcBadge = parmsSrc === 'recorded_at_trade'
        ? `<span class="px-1.5 py-0.5 rounded bg-emerald-500/15 text-emerald-300 border border-emerald-500/35 text-[10px]" title="Comparing against the exact redacted full lib/parms.ini snapshot recorded when this trade executed${snapId ? ' (logs/parms_snapshots/parms_' + escSvg(snapId) + '.ini)' : ''}.">Parms: Recorded @ Trade${snapId ? ' #' + escSvg(snapId.slice(0, 8)) : ''}</span>`
        : '<span class="px-1.5 py-0.5 rounded bg-amber-500/15 text-amber-300 border border-amber-500/35 text-[10px]" title="Historical lib/parms.ini settings were not recorded for this trade (pre-v0.1.33); showing current live lib/parms.ini as reference.">Parms: Current parms.ini (legacy trade)</span>';

    // Top Source Switcher + Trade Context Bar
    const sourceBarHtml = `
        <div class="flex flex-wrap items-center justify-between gap-2 bg-slate-950/70 border border-slate-800 rounded-xl px-3.5 py-2.5 text-[11px] mono">
            <div class="flex flex-wrap items-center gap-2">
                ${tradeStatusPill}
                ${parmsSrcBadge}
                <span class="text-slate-400 uppercase text-[10px] font-bold">Data Source:</span>
                <div class="inline-flex rounded-lg bg-slate-900 p-0.5 border border-slate-800">
                    <button type="button" onclick="setFindBestViewMode('combined')" class="${viewBtnCls('combined')}">Combined (${combPts})</button>
                    <button type="button" onclick="setFindBestViewMode('optionchains')" class="${viewBtnCls('optionchains')}">Option Chains Only (${ocPts})</button>
                    <button type="button" onclick="setFindBestViewMode('history')" class="${viewBtnCls('history')}">1m Contract History (${histPts})</button>
                </div>
                <span class="px-1.5 py-0.5 rounded bg-slate-800 text-slate-200 border border-slate-700 text-[10px]" title="All timestamps displayed in your browser timezone: ${escSvg(browserTzName)}">${escSvg(browserTzAbbr)}</span>
            </div>
            <div class="flex flex-wrap items-center gap-3 text-[11px]">
                <span class="text-slate-400">${isOpenTrade ? 'Current Mark' : 'Actual Exit'}: <strong class="${pctCls(actPnlPct)}">${fmtDol(actPnlDol)} (${fmtPct(actPnlPct)})</strong></span>
                <span class="text-slate-500">Scanned ${Number(d.chain_files_scanned || 0)} chain files (${Number(d.chain_files_in_window || 0)} in window)</span>
            </div>
        </div>
    `;

    if (totalPts === 0) {
        pane.innerHTML = sourceBarHtml + `
            <div class="rounded-xl bg-slate-950/60 border border-slate-800 p-8 text-center space-y-2">
                <div class="text-sm font-semibold text-slate-200">No data points found for this source in the ${isOpenTrade ? 'Buy → Now' : 'Buy → Sell'} timeframe</div>
                <p class="text-xs text-slate-400 max-w-xl mx-auto">
                    ${findBestViewMode === 'optionchains'
                        ? `No saved logs/optionchains/*.json snapshots for this contract fell between ${isOpenTrade ? 'buy and now' : 'the buy and sell timestamps'}. Switch to "Combined" or "1m Contract History" above to analyze the 1-minute tracked contract valuation data.`
                        : `No option chain captures or 1-minute contract history points were recorded between ${isOpenTrade ? 'buy and now' : 'the buy and sell timestamps'} for this contract.`}
                </p>
            </div>
        `;
        return;
    }

    // 1. Five Core Summary KPI Cards
    const kpiCardsHtml = `
        <div class="grid grid-cols-1 sm:grid-cols-2 xl:grid-cols-5 gap-3 mono">
            <div class="rounded-xl bg-slate-950/70 border border-slate-800 p-3.5 space-y-1">
                <div class="text-[10px] uppercase tracking-wider text-slate-400 font-bold">Total Data Points</div>
                <div class="text-2xl font-bold text-white">${totalPts}</div>
                <div class="text-[10.5px] text-slate-400">Chain: <span class="text-amber-300 font-semibold">${Number(view.chain_points_count || 0)}</span> · 1m Bars: <span class="text-indigo-300 font-semibold">${Number(view.history_points_count || 0)}</span></div>
                <div class="text-[10px] text-slate-500">Breakeven: ${Number(view.breakeven_count || 0)} · Hold: ${tr.hold_minutes != null ? escSvg(fmtDurationMin(tr.hold_minutes)) : '--'}</div>
            </div>

            <div class="rounded-xl bg-emerald-950/25 border border-emerald-500/40 p-3.5 space-y-1">
                <div class="text-[10px] uppercase tracking-wider text-emerald-300 font-bold">Most Profitable (Peak / MFE)</div>
                <div class="text-lg font-bold ${pctCls(best ? best.pnl_pct : null)}">${best ? `${fmtPct(best.pnl_pct)} (${fmtDol(best.pnl_dollars)})` : '--'}</div>
                <div class="text-[11px] font-semibold text-white" title="${escSvg(bestFmt.title)}">${escSvg(bestFmt.full)}</div>
                <div class="text-[10px] text-slate-300">Price $${best ? Number(best.price).toFixed(2) : '--'} · +${best && best.minutes_after_buy != null ? fmtNum(best.minutes_after_buy, 1) : '--'}m after buy (${best && best.hold_progress_pct != null ? fmtNum(best.hold_progress_pct, 0) : '--'}%)</div>
            </div>

            <div class="rounded-xl bg-slate-950/70 border border-emerald-800/50 p-3.5 space-y-1">
                <div class="text-[10px] uppercase tracking-wider text-emerald-400 font-bold">Profitable Data Points</div>
                <div class="text-xl font-bold text-emerald-300">${Number(view.profitable_count || 0)} <span class="text-xs font-normal text-slate-400">(${fmtNum(view.profitable_pct_of_total, 1)}%)</span></div>
                <div class="text-[11px] text-slate-200">Avg: <strong class="text-emerald-400">${fmtPct(view.profitable_avg_pnl_pct)}</strong> (${fmtDol(view.profitable_avg_pnl_dollars)})</div>
                <div class="text-[10px] text-slate-400">Median: ${fmtPct(view.profitable_median_pnl_pct)}</div>
            </div>

            <div class="rounded-xl bg-slate-950/70 border border-rose-800/50 p-3.5 space-y-1">
                <div class="text-[10px] uppercase tracking-wider text-rose-400 font-bold">Losing Data Points</div>
                <div class="text-xl font-bold text-rose-300">${Number(view.losing_count || 0)} <span class="text-xs font-normal text-slate-400">(${fmtNum(view.losing_pct_of_total, 1)}%)</span></div>
                <div class="text-[11px] text-slate-200">Avg: <strong class="text-rose-400">${fmtPct(view.losing_avg_pnl_pct)}</strong> (${fmtDol(view.losing_avg_pnl_dollars)})</div>
                <div class="text-[10px] text-slate-400" title="${escSvg(worstFmt.title)}">Worst (MAE): <span class="text-rose-300">${worst ? fmtPct(worst.pnl_pct) : '--'}</span> @ ${escSvg(worstFmt.short)}</div>
            </div>

            <div class="rounded-xl bg-slate-950/70 border border-indigo-800/50 p-3.5 space-y-1">
                <div class="text-[10px] uppercase tracking-wider text-indigo-300 font-bold">Exit Efficiency &amp; Peak RSI</div>
                <div class="text-lg font-bold text-white">${view.exit_capture_efficiency_pct != null ? `${fmtNum(view.exit_capture_efficiency_pct, 1)}% captured` : 'No Profit Peak'}</div>
                <div class="text-[10.5px] text-amber-300">Left on table: ${fmtDol(view.profit_left_dollars)} (${fmtPct(view.profit_left_pct)})</div>
                <div class="text-[10px] text-slate-400">Peak RSI: <strong class="text-slate-200">${best && best.rsi != null ? fmtNum(best.rsi, 2) : '--'}</strong>${best && best.rsi_30d != null ? ` · 30D: <strong class="${_rsi30ColorClass(best.rsi_30d)}">${fmtNum(best.rsi_30d, 2)}</strong>` : ''} · v=${best && best.v != null ? (best.v >= 0 ? '+' : '') + fmtNum(best.v, 4) : '--'} · Post-Peak DD: ${fmtNum(view.post_peak_drawdown_pct, 2)}%</div>
            </div>
        </div>
    `;

    // 1b. Dynamic Exit Rules Snapshot (Peak-Ratcheting + Volatility/Spread-Adaptive + Bar-by-Bar First-Trigger Replay)
    const dyn = d.dynamic_rules || null;
    const dynReplay = (dyn && dyn.replay && typeof dyn.replay === 'object') ? dyn.replay : null;
    const dynReplayTriggered = Boolean(dynReplay && dynReplay.triggered);
    const dynamicRulesHtml = dyn ? (() => {
        const dMode = _normalizeDynMode(dyn.mode || liveParams.dynamic_rules_mode);
        const mb = _fmtDynamicModeBadge(dMode);
        const effDynStatus = dynReplayTriggered
            ? (dMode === 'view_and_act' ? 'TRIGGERED' : 'WOULD_EXIT')
            : dyn.status;
        const sb = _fmtDynamicStatusBadge(effDynStatus, dMode);
        const panelCls = dMode === 'view_and_act'
            ? 'bg-emerald-950/15 border-emerald-500/35'
            : (dMode === 'view_only' ? 'bg-amber-950/15 border-amber-500/35' : 'bg-slate-950/60 border-slate-700/80');
        const ladder = Array.isArray(dyn.tier_ladder) ? dyn.tier_ladder : [];
        const ladderHtml = ladder.length > 0 ? `
            <div class="flex flex-wrap items-center gap-1.5 text-[10px]">
                <span class="text-slate-400 uppercase font-bold mr-1">Peak-Ratchet Ladder:</span>
                ${ladder.map(t => {
                    const chipCls = t.active
                        ? 'bg-indigo-500/25 text-indigo-200 border-indigo-400/60 font-bold shadow-sm'
                        : (t.reached
                            ? 'bg-emerald-500/15 text-emerald-300 border-emerald-500/40'
                            : 'bg-slate-900/90 text-slate-400 border-slate-800');
                    return `<span class="px-2 py-0.5 rounded border ${chipCls}">Peak &ge; +${fmtNum(t.peak_pct, 0)}% &rarr; -${fmtNum(t.eff_dd_pct, 2)}% <span class="text-[9px] opacity-75">(base -${fmtNum(t.base_dd_pct, 1)}%)</span>${t.active ? ' ★' : ''}</span>`;
                }).join('')}
            </div>
        ` : '';

        let verdictHtml = '';
        if (dynReplayTriggered) {
            const repTs = _fmtFindBestLocalTs(dynReplay.timestamp_epoch_ms, dynReplay.timestamp_utc);
            const repBoxCls = dMode === 'view_and_act'
                ? 'bg-emerald-950/40 border-emerald-500/45 text-emerald-100'
                : 'bg-amber-950/40 border-amber-500/45 text-amber-100';
            const repTitle = dMode === 'view_and_act'
                ? 'ACTIVE DYNAMIC FIRST TRIGGER (BAR-BY-BAR REPLAY)'
                : 'SHADOW MODE FIRST TRIGGER (BAR-BY-BAR REPLAY — NO ORDER PLACED)';
            const dDol = dynReplay.delta_vs_actual_dollars;
            const dPct = dynReplay.delta_vs_actual_pct;
            const dCls = (dDol == null)
                ? 'text-slate-300'
                : (Number(dDol) > 0 ? 'text-emerald-300' : (Number(dDol) < 0 ? 'text-rose-300' : 'text-slate-200'));
            const refLabel = isOpenTrade ? 'vs Current Mark' : 'vs Actual Exit';
            verdictHtml = `
                <div class="rounded-lg border p-2.5 space-y-2 ${repBoxCls}">
                    <div class="flex flex-wrap items-center justify-between gap-2 text-[10.5px]">
                        <span class="font-bold uppercase tracking-wide">${repTitle}</span>
                        <span class="text-[10px] opacity-85">${escSvg(dynReplay.trigger_reason || '')}</span>
                    </div>
                    <div class="grid grid-cols-1 sm:grid-cols-2 xl:grid-cols-4 gap-2 text-[11px]">
                        <div class="rounded bg-slate-950/75 border border-slate-800/90 px-2.5 py-1.5">
                            <div class="text-[9px] uppercase text-slate-400 font-bold">First Trigger Time</div>
                            <div class="font-bold text-white" title="${escSvg(repTs.title)}">${escSvg(repTs.full)}</div>
                            <div class="text-[9.5px] text-slate-400">+${fmtNum(dynReplay.minutes_after_buy, 1)}m after buy · Bar ${(Number(dynReplay.bar_index) || 0) + 1}/${Number(dynReplay.bars_evaluated || 0)}</div>
                        </div>
                        <div class="rounded bg-slate-950/75 border border-slate-800/90 px-2.5 py-1.5">
                            <div class="text-[9px] uppercase text-amber-300 font-bold">Simulated Sell Price</div>
                            <div class="text-sm font-extrabold text-amber-200">${dynReplay.sim_exit_price != null ? '$' + fmtNum(dynReplay.sim_exit_price, 2) : '--'}</div>
                            <div class="text-[9.5px] text-slate-400">Entry $${fmtNum(tr.entry_price, 2)} · ${isOpenTrade ? 'Mark' : 'Actual'} ${dynReplay.actual_exit_price != null ? '$' + fmtNum(dynReplay.actual_exit_price, 2) : '--'}</div>
                        </div>
                        <div class="rounded bg-slate-950/75 border border-slate-800/90 px-2.5 py-1.5">
                            <div class="text-[9px] uppercase text-indigo-300 font-bold">Simulated P/L</div>
                            <div class="text-sm font-extrabold ${pctCls(dynReplay.sim_pnl_pct)}">${fmtPct(dynReplay.sim_pnl_pct)} <span class="text-xs">(${fmtDol(dynReplay.sim_pnl_dollars)})</span></div>
                            <div class="text-[9.5px] text-slate-400">Peak ${fmtPct(dynReplay.peak_pnl_pct_at_trigger)} · DD -${fmtNum(dynReplay.drawdown_pct_at_trigger, 2)}%</div>
                        </div>
                        <div class="rounded bg-slate-950/75 border border-slate-800/90 px-2.5 py-1.5">
                            <div class="text-[9px] uppercase text-slate-400 font-bold">Delta ${refLabel}</div>
                            <div class="text-sm font-extrabold ${dCls}">${fmtDol(dDol)}</div>
                            <div class="text-[9.5px] text-slate-400">${dPct != null ? (Number(dPct) >= 0 ? '+' : '') + fmtNum(dPct, 2) + ' pts' : '--'} · ${isOpenTrade ? 'Mark' : 'Actual'} ${fmtDol(dynReplay.actual_pnl_dollars)}</div>
                        </div>
                    </div>
                </div>
            `;
        } else if (dyn.would_trigger && dyn.trigger_reason) {
            verdictHtml = `<div class="px-3 py-1.5 rounded-lg border text-[11px] ${dMode === 'view_and_act' ? 'bg-emerald-950/45 border-emerald-500/45 text-emerald-200' : 'bg-amber-950/45 border-amber-500/45 text-amber-200'}">
                    <strong>${dMode === 'view_and_act' ? 'ACTIVE DYNAMIC EXIT TRIGGER:' : 'SHADOW MODE (LOG-ONLY — NO ORDER PLACED):'}</strong> ${escSvg(dyn.trigger_reason)}
               </div>`;
        } else {
            const replayNote = dynReplay && Number(dynReplay.bars_evaluated || 0) > 0
                ? ` · Bar-by-bar replay (${Number(dynReplay.bars_evaluated)} bars): no dynamic exit triggered`
                : '';
            verdictHtml = `<div class="text-[10.5px] text-slate-400 flex flex-wrap items-center justify-between gap-2">
                    <span>Current P/L: <strong class="${pctCls(dyn.pnl_pct)}">${fmtPct(dyn.pnl_pct)}</strong> · Peak: <strong class="${pctCls(dyn.peak_pnl_pct)}">${fmtPct(dyn.peak_pnl_pct)}</strong> · Drawdown: <strong class="text-slate-200">-${fmtNum(dyn.drawdown_pct, 2)}%</strong> · Velocity v=${dyn.underlying_v != null ? (Number(dyn.underlying_v) >= 0 ? '+' : '') + fmtNum(dyn.underlying_v, 4) : '--'} (${dyn.require_neg_vel ? (dyn.vel_ok ? 'v&lt;0 OK' : 'waiting v&lt;0') : 'any v'})${escSvg(replayNote)}</span>
                    <span class="text-slate-500">Config: [option_seller] dynamic_rules_mode = ${escSvg(dMode)}</span>
               </div>`;
        }

        return `
            <div class="rounded-xl border ${panelCls} p-3.5 space-y-2.5 mono">
                <div class="flex flex-wrap items-center justify-between gap-2">
                    <div class="flex flex-wrap items-center gap-2">
                        <span class="text-[11px] font-bold uppercase tracking-wider text-white">Dynamic Exit Rules — Peak-Ratcheting &amp; Vol/Spread-Adaptive</span>
                        <span class="text-[9.5px] px-2 py-0.5 rounded border font-bold ${mb.cls}" title="${escSvg(mb.desc)}">${escSvg(mb.label)}</span>
                        <span class="text-[9.5px] px-2 py-0.5 rounded border font-bold ${sb.cls}">${escSvg(sb.label)}</span>
                    </div>
                    <span class="text-[10px] text-slate-400">${escSvg(mb.desc)}</span>
                </div>
                <div class="grid grid-cols-1 sm:grid-cols-2 xl:grid-cols-4 gap-2.5 text-[11px]">
                    <div class="rounded-lg bg-slate-950/75 border border-slate-800 p-2.5 space-y-0.5">
                        <div class="text-[9.5px] uppercase text-indigo-300 font-bold">Dynamic Trailing Stop</div>
                        <div class="text-sm font-bold text-white">+${fmtNum(dyn.eff_ts_activation_pct, 1)}% / -${fmtNum(dyn.eff_ts_drawdown_pct, 2)}%</div>
                        <div class="text-[10px] text-slate-400">Static: +${fmtNum(dyn.static_ts_activation_pct, 1)}% / -${fmtNum(dyn.static_ts_drawdown_pct, 1)}% · ${dyn.ratchet_armed ? '<span class="text-emerald-300 font-semibold">ARMED</span>' : 'Unarmed'}</div>
                    </div>
                    <div class="rounded-lg bg-slate-950/75 border border-slate-800 p-2.5 space-y-0.5">
                        <div class="text-[9.5px] uppercase text-rose-300 font-bold">Adaptive Soft Stop-Loss</div>
                        <div class="text-sm font-bold ${dyn.dyn_sl_breached ? 'text-rose-400' : 'text-white'}">${Number(dyn.eff_sl_pct || 0) > 0 ? '-' + fmtNum(dyn.eff_sl_pct, 2) + '%' : 'Disabled'}</div>
                        <div class="text-[10px] text-slate-400">Static: ${Number(dyn.static_sl_pct || 0) > 0 ? '-' + fmtNum(dyn.static_sl_pct, 1) + '%' : 'off'} · Hard: -${fmtNum(liveParams.stop_loss_hard_pct, 1)}%</div>
                    </div>
                    <div class="rounded-lg bg-slate-950/75 border border-slate-800 p-2.5 space-y-0.5">
                        <div class="text-[9.5px] uppercase text-teal-300 font-bold">Breakeven Profit Lock</div>
                        <div class="text-sm font-bold ${dyn.breakeven_armed ? 'text-teal-300' : 'text-slate-200'}">${dyn.breakeven_armed ? 'ARMED @ +' + fmtNum(dyn.breakeven_floor_pct, 1) + '%' : (Number(dyn.breakeven_activation_pct || 0) > 0 ? 'Arms @ +' + fmtNum(dyn.breakeven_activation_pct, 1) + '%' : 'Disabled')}</div>
                        <div class="text-[10px] text-slate-400">Protects gains once peak &ge; +${fmtNum(dyn.breakeven_activation_pct, 1)}%</div>
                    </div>
                    <div class="rounded-lg bg-slate-950/75 border border-slate-800 p-2.5 space-y-0.5">
                        <div class="text-[9.5px] uppercase text-amber-300 font-bold">Vol / Spread Scaling</div>
                        <div class="text-sm font-bold text-amber-300">x${fmtNum(dyn.adapt_mult, 2)} <span class="text-[10px] font-normal text-slate-400">(${dyn.vol_adapt_enabled ? 'adaptive' : 'fixed'})</span></div>
                        <div class="text-[10px] text-slate-400">1m &sigma;: ${dyn.vol_sigma_pct != null ? fmtNum(dyn.vol_sigma_pct, 2) + '%' : '--'} · Spread: ${dyn.spread_pct != null ? fmtNum(dyn.spread_pct, 2) + '%' : '--'} · ${Number(dyn.samples || 0)} bars</div>
                    </div>
                </div>
                ${ladderHtml}
                ${verdictHtml}
            </div>
        `;
    })() : '';

    // 2. Tuning Insights for lib/parms.ini
    const insights = Array.isArray(view.tuning_insights) ? view.tuning_insights : [];
    const insightsHtml = insights.length > 0 ? `
        <div class="rounded-xl bg-indigo-950/20 border border-indigo-500/30 p-3.5 space-y-2">
            <div class="flex flex-wrap items-center justify-between gap-2">
                <div class="text-[11px] font-bold uppercase tracking-wider text-indigo-300">lib/parms.ini Parameter Tuning Takeaways</div>
                <div class="text-[10px] mono text-slate-400">
                    Live Config: pt=${fmtNum(liveParams.profit_target_pct, 1)}% · rsi_high=${fmtNum(liveParams.rsi_high, 1)} · ts=${fmtNum(liveParams.trailing_activation_pct, 1)}%/${fmtNum(liveParams.trailing_drawdown_pct, 1)}% (v&lt;0:${liveParams.trailing_require_negative_velocity ? 'on' : 'off'}) · sl=${fmtNum(liveParams.stop_loss_pct, 1)}%/${liveParams.stop_loss_consecutive_minutes}m · grace=${liveParams.min_hold_minutes}m · Dynamic=${escSvg(liveParams.dynamic_rules_mode || 'off')}
                </div>
            </div>
            <ul class="space-y-1 text-[11.5px] text-slate-200 list-disc pl-4">
                ${insights.map(txt => `<li>${escSvg(txt)}</li>`).join('')}
            </ul>
        </div>
    ` : '';

    // 3. Diagnostics Strip (Kinematics / Stop-Loss / Chain Liquidity)
    const diag = view.diagnostics || {};
    const liq = view.liquidity || {};
    const diagStripHtml = `
        <div class="grid grid-cols-1 lg:grid-cols-3 gap-3 text-[11px] mono">
            <div class="rounded-xl bg-slate-950/60 border border-slate-800 p-3 space-y-1">
                <div class="text-[10px] uppercase font-bold text-blue-300">Tier 2 Overbought RSI &amp; Kinematics</div>
                <div class="text-slate-300">Peak RSI: <strong class="text-white">${diag.peak_rsi != null ? fmtNum(diag.peak_rsi, 2) : '--'}</strong> (cfg rsi_high=${fmtNum(liveParams.rsi_high, 1)}) · v=${diag.peak_v != null ? (diag.peak_v >= 0 ? '+' : '') + fmtNum(diag.peak_v, 4) : '--'} · a=${diag.peak_a != null ? (diag.peak_a >= 0 ? '+' : '') + fmtNum(diag.peak_a, 4) : '--'}</div>
                <div class="text-slate-400">Max RSI in hold: <strong class="text-slate-200">${diag.max_rsi != null ? fmtNum(diag.max_rsi, 2) : '--'}</strong> (P/L at max RSI: <span class="${pctCls(diag.max_rsi_pnl_pct)}">${fmtPct(diag.max_rsi_pnl_pct)}</span>)</div>
                <div class="text-slate-400">First RSI &ge; ${fmtNum(liveParams.rsi_high, 1)}: ${diag.first_rsi_high_epoch_ms ? `${escSvg(_fmtFindBestLocalTs(diag.first_rsi_high_epoch_ms).short)} (<span class="${pctCls(diag.first_rsi_high_pnl_pct)}">${fmtPct(diag.first_rsi_high_pnl_pct)}</span>)` : '<span class="text-slate-500">Never crossed</span>'}</div>
            </div>

            <div class="rounded-xl bg-slate-950/60 border border-slate-800 p-3 space-y-1">
                <div class="text-[10px] uppercase font-bold text-rose-300">Tier 4 Stop-Loss &amp; Hold Grace</div>
                <div class="text-slate-300">Max Adverse Excursion (MAE): <strong class="${pctCls(worst ? worst.pnl_pct : null)}">${worst ? `${fmtPct(worst.pnl_pct)} (${fmtDol(worst.pnl_dollars)})` : '--'}</strong></div>
                <div class="text-slate-400">Max consec. pts &le; -${fmtNum(liveParams.stop_loss_pct, 1)}%: <strong class="text-slate-200">${Number(diag.max_consecutive_below_sl || 0)}</strong> (cfg: ${liveParams.stop_loss_consecutive_minutes}m) · Hard SL (-${fmtNum(liveParams.stop_loss_hard_pct, 1)}%): <strong class="${diag.breached_hard_sl ? 'text-rose-400' : 'text-emerald-400'}">${diag.breached_hard_sl ? 'Breached' : 'Not hit'}</strong></div>
                <div class="text-slate-400">Min P/L in first ${liveParams.min_hold_minutes}m grace: <strong class="${pctCls(diag.min_pnl_during_grace)}">${fmtPct(diag.min_pnl_during_grace)}</strong></div>
            </div>

            <div class="rounded-xl bg-slate-950/60 border border-slate-800 p-3 space-y-1">
                <div class="text-[10px] uppercase font-bold text-amber-300">Option Chain Spread &amp; Greeks (${Number(liq.chain_samples || 0)} snaps)</div>
                <div class="text-slate-300">Spread %: avg <strong class="text-white">${liq.avg_spread_pct != null ? fmtNum(liq.avg_spread_pct, 2) + '%' : '--'}</strong> · max ${liq.max_spread_pct != null ? fmtNum(liq.max_spread_pct, 2) + '%' : '--'} (cfg max=${fmtNum(liveParams.buy_max_spread_pct, 1)}%)</div>
                <div class="text-slate-400">Avg Delta: <strong class="text-slate-200">${liq.avg_delta != null ? fmtNum(liq.avg_delta, 3) : '--'}</strong> · Avg IV: ${liq.avg_iv != null ? fmtNum(liq.avg_iv * 100, 1) + '%' : '--'} · Avg Theta: ${liq.avg_theta != null ? fmtNum(liq.avg_theta, 4) : '--'}</div>
                <div class="text-slate-400">Avg Vol: ${liq.avg_volume != null ? Math.round(liq.avg_volume) : '--'} · Avg OI: ${liq.avg_open_interest != null ? Math.round(liq.avg_open_interest) : '--'}</div>
            </div>
        </div>
    `;

    // 4. Side-by-Side Profit Target Ladder & Trailing Stop Replay Tables
    const ptRows = (view.profit_target_ladder || []).map(r => {
        const hitFmt = r.hit ? _fmtFindBestLocalTs(r.first_hit_epoch_ms) : null;
        const rowCls = r.is_current_param ? 'bg-indigo-950/35 border-b border-indigo-800/50' : 'border-b border-slate-800/50';
        return `
            <tr class="${rowCls}">
                <td class="px-2 py-1.5 font-semibold text-white">+${fmtNum(r.target_pct, 1)}%${r.is_current_param ? ' <span class="px-1 py-0.5 rounded bg-indigo-500/25 text-indigo-200 text-[9px]">CFG</span>' : ''}</td>
                <td class="px-2 py-1.5">${r.hit ? '<span class="text-emerald-400 font-semibold">HIT</span>' : '<span class="text-slate-500">MISS</span>'}</td>
                <td class="px-2 py-1.5 text-slate-300">${hitFmt ? `${escSvg(hitFmt.short)} (+${fmtNum(r.first_hit_minutes, 1)}m)` : '--'}</td>
                <td class="px-2 py-1.5 text-right ${pctCls(r.first_hit_pnl_pct)}">${r.hit ? `${fmtPct(r.first_hit_pnl_pct)} (${fmtDol(r.first_hit_pnl_dollars)})` : '--'}</td>
                <td class="px-2 py-1.5 text-right ${pctCls(r.vs_actual_dollars)}">${r.hit ? fmtDol(r.vs_actual_dollars) : '--'}</td>
            </tr>
        `;
    }).join('');

    const tsRows = (view.trailing_stop_grid || []).map(r => {
        const exFmt = r.triggered ? _fmtFindBestLocalTs(r.exit_epoch_ms) : null;
        const rowCls = r.is_best
            ? 'bg-emerald-950/30 border-b border-emerald-700/50'
            : (r.is_current ? 'bg-indigo-950/35 border-b border-indigo-800/50' : 'border-b border-slate-800/50');
        const badges = [
            r.is_current ? '<span class="px-1 py-0.5 rounded bg-indigo-500/25 text-indigo-200 text-[9px]">CFG</span>' : '',
            r.is_best ? '<span class="px-1 py-0.5 rounded bg-emerald-500/25 text-emerald-200 text-[9px]">BEST</span>' : '',
        ].filter(Boolean).join(' ');
        return `
            <tr class="${rowCls}">
                <td class="px-2 py-1.5 font-semibold text-white">+${fmtNum(r.activation_pct, 1)}% / -${fmtNum(r.drawdown_pct, 1)}% ${badges}</td>
                <td class="px-2 py-1.5 text-slate-300">${r.require_neg_vel ? 'v&lt;0' : 'any v'}</td>
                <td class="px-2 py-1.5">${r.triggered ? `<span class="text-emerald-400">EXIT ${escSvg(exFmt.short)}</span>` : (r.armed ? '<span class="text-amber-300">ARMED</span>' : '<span class="text-slate-500">UNARMED</span>')}</td>
                <td class="px-2 py-1.5 text-right ${pctCls(r.exit_pnl_pct)}">${r.triggered ? `${fmtPct(r.exit_pnl_pct)} (${fmtDol(r.exit_pnl_dollars)})` : '--'}</td>
                <td class="px-2 py-1.5 text-right ${pctCls(r.vs_actual_dollars)}">${r.triggered ? fmtDol(r.vs_actual_dollars) : '--'}</td>
            </tr>
        `;
    }).join('');

    const tuningTablesHtml = `
        <div class="grid grid-cols-1 xl:grid-cols-2 gap-3 mono text-[10.5px]">
            <div class="rounded-xl bg-slate-950/60 border border-slate-800 overflow-hidden">
                <div class="px-3 py-2 bg-slate-950 border-b border-slate-800 flex items-center justify-between">
                    <span class="font-bold uppercase text-[10px] text-emerald-300">Fixed Profit Target Ladder ([option_seller] profit_target_pct)</span>
                    <span class="text-[9.5px] text-slate-500">${isOpenTrade ? 'vs Current Mark' : 'vs Actual Exit'}</span>
                </div>
                <div class="overflow-x-auto">
                    <table class="w-full text-left border-collapse">
                        <thead class="text-[9.5px] uppercase text-slate-400 border-b border-slate-800/80">
                            <tr>
                                <th class="px-2 py-1.5">Target</th>
                                <th class="px-2 py-1.5">Status</th>
                                <th class="px-2 py-1.5">First Hit (${escSvg(browserTzAbbr)})</th>
                                <th class="px-2 py-1.5 text-right">Exit P/L</th>
                                <th class="px-2 py-1.5 text-right">&Delta; vs ${isOpenTrade ? 'Mark' : 'Actual'}</th>
                            </tr>
                        </thead>
                        <tbody>${ptRows || '<tr><td colspan="5" class="px-3 py-4 text-center text-slate-500">No targets evaluated</td></tr>'}</tbody>
                    </table>
                </div>
            </div>

            <div class="rounded-xl bg-slate-950/60 border border-slate-800 overflow-hidden">
                <div class="px-3 py-2 bg-slate-950 border-b border-slate-800 flex items-center justify-between">
                    <span class="font-bold uppercase text-[10px] text-amber-300">Trailing Stop Replay (activation / drawdown)</span>
                    <span class="text-[9.5px] text-slate-500">Relative Peak Drawdown</span>
                </div>
                <div class="overflow-x-auto max-h-64 overflow-y-auto">
                    <table class="w-full text-left border-collapse">
                        <thead class="sticky top-0 bg-slate-950 text-[9.5px] uppercase text-slate-400 border-b border-slate-800/80">
                            <tr>
                                <th class="px-2 py-1.5">Act / DD</th>
                                <th class="px-2 py-1.5">Vel</th>
                                <th class="px-2 py-1.5">Outcome (${escSvg(browserTzAbbr)})</th>
                                <th class="px-2 py-1.5 text-right">Sim P/L</th>
                                <th class="px-2 py-1.5 text-right">&Delta; vs ${isOpenTrade ? 'Mark' : 'Actual'}</th>
                            </tr>
                        </thead>
                        <tbody>${tsRows || '<tr><td colspan="5" class="px-3 py-4 text-center text-slate-500">No trailing stop scenarios</td></tr>'}</tbody>
                    </table>
                </div>
            </div>
        </div>
    `;

    // 5. Filterable & Sortable Data Points Timeline Table
    let rawPts = Array.isArray(view.points) ? view.points.slice() : [];
    if (findBestRowFilter === 'profit') rawPts = rawPts.filter(p => Number(p.pnl_pct) > 0);
    else if (findBestRowFilter === 'loss') rawPts = rawPts.filter(p => Number(p.pnl_pct) < 0);
    else if (findBestRowFilter === 'chain') rawPts = rawPts.filter(p => p.source === 'optionchain');

    if (findBestRowSort === 'best') rawPts.sort((a, b) => (Number(b.pnl_pct) || -1e9) - (Number(a.pnl_pct) || -1e9));
    else if (findBestRowSort === 'worst') rawPts.sort((a, b) => (Number(a.pnl_pct) || 1e9) - (Number(b.pnl_pct) || 1e9));
    else rawPts.sort((a, b) => (Number(a.timestamp_epoch_ms) || 0) - (Number(b.timestamp_epoch_ms) || 0));

    const fBtnCls = (k) => findBestRowFilter === k
        ? 'px-2 py-0.5 rounded bg-indigo-600 text-white font-semibold'
        : 'px-2 py-0.5 rounded text-slate-400 hover:text-white';
    const sBtnCls = (k) => findBestRowSort === k
        ? 'px-2 py-0.5 rounded bg-slate-700 text-white font-semibold'
        : 'px-2 py-0.5 rounded text-slate-400 hover:text-white';

    const showFbRsi30 = true;
    const ptsRowsHtml = rawPts.map(p => {
        const tFmt = _fmtFindBestLocalTs(p.timestamp_epoch_ms, p.timestamp_utc);
        const isBest = best && p.timestamp_epoch_ms === best.timestamp_epoch_ms && p.source === best.source;
        const isWorst = worst && p.timestamp_epoch_ms === worst.timestamp_epoch_ms && p.source === worst.source;
        const isDynExit = dynReplayTriggered && p.timestamp_epoch_ms === dynReplay.timestamp_epoch_ms && (!dynReplay.source || p.source === dynReplay.source);
        const rowCls = isBest
            ? 'bg-emerald-500/15 border-b border-emerald-500/40'
            : (isWorst
                ? 'bg-rose-500/15 border-b border-rose-500/40'
                : (isDynExit ? 'bg-amber-500/15 border-b border-amber-500/40' : 'hover:bg-slate-900/70 border-b border-slate-800/50'));
        const srcBadge = p.source === 'optionchain'
            ? `<span class="px-1.5 py-0.5 rounded bg-amber-500/15 text-amber-300 border border-amber-500/30 text-[9.5px] font-bold">CHAIN${p.signal ? '·' + escSvg(p.signal) : ''}</span>`
            : `<span class="px-1.5 py-0.5 rounded bg-indigo-500/15 text-indigo-300 border border-indigo-500/30 text-[9.5px] font-bold">1M BAR</span>`;
        const tagHtml = [
            isBest ? '<span class="ml-1 px-1 py-0.5 rounded bg-emerald-500/25 text-emerald-200 border border-emerald-400/40 text-[8.5px] font-bold">BEST</span>' : '',
            isWorst ? '<span class="ml-1 px-1 py-0.5 rounded bg-rose-500/25 text-rose-200 border border-rose-400/40 text-[8.5px] font-bold">WORST</span>' : '',
            isDynExit ? '<span class="ml-1 px-1 py-0.5 rounded bg-amber-500/25 text-amber-200 border border-amber-400/50 text-[8.5px] font-bold" title="First Dynamic Exit Rules bar-by-bar trigger">Dynamic EXIT</span>' : '',
        ].join('');
        const bidAsk = (p.bid != null || p.ask != null)
            ? `$${p.bid != null ? Number(p.bid).toFixed(2) : '--'} / $${p.ask != null ? Number(p.ask).toFixed(2) : '--'}${p.spread_pct != null ? ` (${fmtNum(p.spread_pct, 1)}%)` : ''}`
            : '--';
        const greeks = (p.delta != null || p.iv != null)
            ? `Δ${p.delta != null ? fmtNum(p.delta, 2) : '--'} · IV${p.iv != null ? fmtNum(p.iv * 100, 0) + '%' : '--'}`
            : '--';
        return `
            <tr class="${rowCls}">
                <td class="px-2.5 py-1.5 whitespace-nowrap text-slate-200" title="${escSvg(tFmt.title)}">${escSvg(tFmt.short)} <span class="text-slate-500">+${fmtNum(p.minutes_after_buy, 1)}m</span>${tagHtml}</td>
                <td class="px-2 py-1.5 whitespace-nowrap">${srcBadge}</td>
                <td class="px-2 py-1.5 text-right text-white font-semibold whitespace-nowrap">$${fmtNum(p.price, 2)}${p.price_field ? ` <span class="text-[9px] text-slate-500">${escSvg(p.price_field)}</span>` : ''}</td>
                <td class="px-2 py-1.5 text-right font-semibold ${pctCls(p.pnl_pct)} whitespace-nowrap">${fmtPct(p.pnl_pct)}</td>
                <td class="px-2 py-1.5 text-right font-semibold ${pctCls(p.pnl_dollars)} whitespace-nowrap">${fmtDol(p.pnl_dollars)}</td>
                <td class="px-2 py-1.5 text-right text-slate-400 whitespace-nowrap">${p.drawdown_from_peak_pct != null ? '-' + fmtNum(p.drawdown_from_peak_pct, 2) + '%' : '--'}</td>
                <td class="px-2 py-1.5 text-right text-slate-300 whitespace-nowrap">${p.stock_price != null ? '$' + fmtNum(p.stock_price, 2) : '--'}</td>
                <td class="px-2 py-1.5 text-right text-slate-200 whitespace-nowrap">${p.rsi != null ? fmtNum(p.rsi, 2) : '--'}</td>
                ${showFbRsi30 ? `<td class="px-2 py-1.5 text-right font-semibold ${_rsi30ColorClass(p.rsi_30d)} whitespace-nowrap">${p.rsi_30d != null ? fmtNum(p.rsi_30d, 2) : '--'}</td>` : ''}
                <td class="px-2 py-1.5 text-right ${pctCls(p.v)} whitespace-nowrap">${p.v != null ? (p.v >= 0 ? '+' : '') + fmtNum(p.v, 4) : '--'}</td>
                <td class="px-2 py-1.5 text-right text-slate-400 whitespace-nowrap">${p.a != null ? (p.a >= 0 ? '+' : '') + fmtNum(p.a, 4) : '--'}</td>
                <td class="px-2 py-1.5 text-slate-400 whitespace-nowrap">${bidAsk}</td>
                <td class="px-2 py-1.5 text-slate-400 whitespace-nowrap">${greeks}</td>
            </tr>
        `;
    }).join('');

    const timelineHtml = `
        <div class="rounded-xl bg-slate-950/60 border border-slate-800 overflow-hidden mono text-[10.5px]">
            <div class="px-3 py-2 bg-slate-950 border-b border-slate-800 flex flex-wrap items-center justify-between gap-2">
                <div class="flex flex-wrap items-center gap-2">
                    <span class="font-bold uppercase text-[10px] text-slate-300">Captured Data Points (${rawPts.length} / ${totalPts})</span>
                    <div class="inline-flex rounded bg-slate-900 p-0.5 border border-slate-800 text-[10px]">
                        <button type="button" onclick="setFindBestRowFilter('all')" class="${fBtnCls('all')}">All</button>
                        <button type="button" onclick="setFindBestRowFilter('profit')" class="${fBtnCls('profit')}">Profitable</button>
                        <button type="button" onclick="setFindBestRowFilter('loss')" class="${fBtnCls('loss')}">Losing</button>
                        <button type="button" onclick="setFindBestRowFilter('chain')" class="${fBtnCls('chain')}">Chains Only</button>
                    </div>
                </div>
                <div class="inline-flex rounded bg-slate-900 p-0.5 border border-slate-800 text-[10px]">
                    <button type="button" onclick="setFindBestRowSort('time')" class="${sBtnCls('time')}">Chronological</button>
                    <button type="button" onclick="setFindBestRowSort('best')" class="${sBtnCls('best')}">Best P/L First</button>
                    <button type="button" onclick="setFindBestRowSort('worst')" class="${sBtnCls('worst')}">Worst P/L First</button>
                </div>
            </div>
            <div class="overflow-x-auto max-h-80 overflow-y-auto">
                <table class="w-full text-left border-collapse">
                    <thead class="sticky top-0 z-10 bg-slate-950 text-[9.5px] uppercase text-slate-400 border-b border-slate-800">
                        <tr>
                            <th class="px-2.5 py-2 whitespace-nowrap">Time (${escSvg(browserTzAbbr)})</th>
                            <th class="px-2 py-2 whitespace-nowrap">Source</th>
                            <th class="px-2 py-2 text-right whitespace-nowrap">Opt Price</th>
                            <th class="px-2 py-2 text-right whitespace-nowrap">P/L %</th>
                            <th class="px-2 py-2 text-right whitespace-nowrap">P/L $</th>
                            <th class="px-2 py-2 text-right whitespace-nowrap">Peak DD</th>
                            <th class="px-2 py-2 text-right whitespace-nowrap">Stock</th>
                            <th class="px-2 py-2 text-right whitespace-nowrap">RSI</th>
                            ${showFbRsi30 ? '<th class="px-2 py-2 text-right whitespace-nowrap">30D RSI</th>' : ''}
                            <th class="px-2 py-2 text-right whitespace-nowrap">v</th>
                            <th class="px-2 py-2 text-right whitespace-nowrap">a</th>
                            <th class="px-2 py-2 whitespace-nowrap">Bid / Ask (Spr)</th>
                            <th class="px-2 py-2 whitespace-nowrap">Greeks</th>
                        </tr>
                    </thead>
                    <tbody>
                        ${ptsRowsHtml || `<tr><td colspan="${showFbRsi30 ? 13 : 12}" class="px-4 py-8 text-center text-slate-500">No points match this filter.</td></tr>`}
                    </tbody>
                </table>
            </div>
        </div>
    `;

    pane.innerHTML = sourceBarHtml + kpiCardsHtml + dynamicRulesHtml + insightsHtml + diagStripHtml + tuningTablesHtml + timelineHtml;
}

// =========================================================================
// ANALYZE DAY — PORTFOLIO FIND BEST & PARMS.INI SYNTHESIZER ([dashboard] analyze_day=true)
// =========================================================================
let latestAnalyzeDay = null;
let latestAnalyzeRatchet = null;
let latestAnalyzeBuy = null;
let _tradeAnalyzerSelectedAction = null; // null | 'overall' | 'buy_side' | 'ratchet' | 'daily_pnl'
let _tradeAnalyzerShowingReadyView = false;
let _analyzeDayMode = 'overall'; // 'overall' | 'buy_side' | 'ratchet' | 'daily_pnl'
let _analyzeRatchetScope = 'trades_only'; // 'trades_only' | 'all_contract_data'
let _analyzeRatchetScopePendingDates = null;
let _ratchetScatterView = 'dd_boundary'; // 'dd_boundary' (Drop Floor: Peak vs -DD%) | 'pnl_envelope' | 'trade_bars'
let _ratchetParmsView = 'optimal'; // 'optimal' | 'baseline'
let _ratchetZoomMode = 'focus'; // 'focus' | 'z25' | 'z50' | 'full'
let _ratchetShowCloud = true;
let _ratchetSourceFilter = 'all';
let _ratchetHiddenIndices = new Set(); // row indices unchecked from plotting on chart (default: empty => all shown)
let _ratchetScatterHoverState = null;
let _ratchetHoveredRowIdx = null;
let _ratchetSelectedRowIdx = null;
let _ratchetMenuPreviewRowIdx = null;
let _ratchetTraceState = {
    active: false,
    rowIdx: null,
    contract: '',
    points: [],
    visibleSegs: 0,
    delayMs: 140,
    timerId: null,
};
let _ratchetCustomViewport = null; // { view, minX, maxX, minY, maxY } when user pans/zooms manually
let _ratchetDragState = {
    active: false,
    startClientX: 0,
    startClientY: 0,
    origMinX: 0,
    origMaxX: 0,
    origMinY: 0,
    origMaxY: 0,
    moved: false,
    suppressCtxUntil: 0,
};
let _dailyPnlWindow = 'all'; // 'all' | 'last10' | 'range'
let _dailyPnlSeriesMode = 'daily'; // 'daily' | 'cumulative'
let _dailyPnlHoverState = null;
let _analyzeBuyChartView = 'signal_map'; // 'signal_map' | 'time_of_day'
let _analyzeBuyAttrTab = 'by_regime'; // 'by_regime' | 'by_forecast' | 'by_time_of_day' | 'by_nasdaq' | 'by_rsi_30d' | 'by_symbol'
let _analyzeBuyTableTab = 'exec_trades'; // 'exec_trades' | 'opt_signals' | 'all_signals'
let _analyzeBuyHoverState = null;
let _analyzeDayAbortCtrl = null;
let _analyzeDayReqSeq = 0;
let _analyzeDayOverallBounds = null;
let _analyzeDayLastDates = [];
let _analyzeDayDailyPnlDates = [];
function _getDailyPnlDatesDesc() {
    if (Array.isArray(_analyzeDayDailyPnlDates) && _analyzeDayDailyPnlDates.length > 0) {
        return _analyzeDayDailyPnlDates;
    }
    return Array.isArray(_analyzeDayLastDates) ? _analyzeDayLastDates : [];
}
let _analyzeDayParamCatalog = null;
let _analyzeDaySelectedParms = null; // null => ALL parameters ON by default
let _analyzeDayMinKeptPct = 40;
let _analyzeDayObjective = 'total_pnl';
let _analyzeDayDraftParms = null;
let _analyzeDayDraftMinKeptPct = 40;
let _analyzeDayDraftObjective = 'total_pnl';
const _ANALYZE_DAY_TIMEOUT_MS = 90000;
const _ANALYZE_BUY_TIMEOUT_MS = 90000;

const _ANALYZE_DAY_FALLBACK_CATALOG = {
    groups: [
        {
            id: 'exits_static',
            label: 'Static Profit & Trailing Exits',
            short_label: 'Static Exits',
            sections: ['option_seller'],
            accent: 'amber',
            can_skip_trades: false,
            description: 'Tiers 1-3 fixed profit target, overbought RSI take-profit, static trailing stop, and hold grace.',
            params: [
                { key: 'profit_target_enabled', section: 'option_seller', ini_key: 'profit_target_enabled', description: 'Enable/disable Tier 1 fixed profit target' },
                { key: 'profit_target_pct', section: 'option_seller', ini_key: 'profit_target_pct', description: 'Tier 1 fixed profit target %' },
                { key: 'rsi_high', section: 'option_seller', ini_key: 'rsi_high', description: 'Tier 2 overbought RSI exit threshold' },
                { key: 'take_profit_require_profit', section: 'option_seller', ini_key: 'take_profit_require_profit', description: 'Require positive P/L on Tier 2 RSI take-profit' },
                { key: 'take_profit_min_pnl_pct', section: 'option_seller', ini_key: 'take_profit_min_pnl_pct', description: 'Minimum P/L % floor for Tier 2 RSI take-profit' },
                { key: 'trailing_stop_enabled', section: 'option_seller', ini_key: 'trailing_stop_enabled', description: 'Enable/disable Tier 3 peak-profit trailing stop' },
                { key: 'trailing_activation_pct', section: 'option_seller', ini_key: 'trailing_activation_pct', description: 'Peak P/L % required to arm Tier 3 trailing stop' },
                { key: 'trailing_drawdown_pct', section: 'option_seller', ini_key: 'trailing_drawdown_pct', description: 'Compound drawdown % from peak to trigger Tier 3 trailing stop' },
                { key: 'trailing_require_negative_velocity', section: 'option_seller', ini_key: 'trailing_require_negative_velocity', description: 'Require negative underlying velocity (v < 0) on Tier 3 trailing stop' },
                { key: 'min_hold_minutes', section: 'option_seller', ini_key: 'min_hold_minutes', description: 'Minimum holding grace period (minutes) for Tiers 2 & 4' },
            ],
        },
        {
            id: 'dynamic_ratchet',
            label: 'Dynamic Ratchet, Breakeven & Stagnant',
            short_label: 'Ratchet & BE',
            sections: ['option_seller'],
            accent: 'emerald',
            can_skip_trades: false,
            description: 'Peak-ratcheting drawdown ladder, dynamic +0.5% breakeven lock, volatility scaling, and Tier 5 stagnant exit.',
            params: [
                { key: 'dynamic_rules_mode', section: 'option_seller', ini_key: 'dynamic_rules_mode', description: 'Enable view_and_act peak-ratcheting trailing stops & breakeven lock' },
                { key: 'dynamic_ratchet_tiers', section: 'option_seller', ini_key: 'dynamic_ratchet_tiers', description: 'Peak:drawdown ratchet ladder tightening drawdown as peak P/L climbs' },
                { key: 'dynamic_breakeven_activation_pct', section: 'option_seller', ini_key: 'dynamic_breakeven_activation_pct', description: 'Arm +0.5% breakeven profit floor once peak P/L reaches threshold %' },
                { key: 'dynamic_vol_adapt_enabled', section: 'option_seller', ini_key: 'dynamic_vol_adapt_enabled', description: 'Scale dynamic drawdown & soft stop-loss by realized 1m sigma & spread %' },
                { key: 'stagnant_exit_enabled', section: 'option_seller', ini_key: 'stagnant_exit_enabled', description: 'Enable Tier 5 theta/dead-money time-stop for flat stalled contracts' },
                { key: 'stagnant_exit_minutes', section: 'option_seller', ini_key: 'stagnant_exit_minutes', description: 'Minimum hold minutes before Tier 5 stagnant exit can fire' },
                { key: 'stagnant_exit_min_pnl_pct', section: 'option_seller', ini_key: 'stagnant_exit_min_pnl_pct', description: 'Lower P/L % bound of the stagnant flat holding band' },
                { key: 'stagnant_exit_max_pnl_pct', section: 'option_seller', ini_key: 'stagnant_exit_max_pnl_pct', description: 'Upper P/L % bound of the stagnant flat holding band' },
                { key: 'stagnant_exit_require_nonpositive_velocity', section: 'option_seller', ini_key: 'stagnant_exit_require_nonpositive_velocity', description: 'Require velocity v <= 0 before Tier 5 stagnant exit triggers' },
            ],
        },
        {
            id: 'stop_loss',
            label: 'Downside Stop-Loss Geometry',
            short_label: 'Stop-Loss',
            sections: ['option_seller'],
            accent: 'rose',
            can_skip_trades: false,
            description: 'Tier 4a hard emergency stop and Tier 4b soft stop-loss threshold, consecutive bars, and kinematics check.',
            params: [
                { key: 'stop_loss_enabled', section: 'option_seller', ini_key: 'stop_loss_enabled', description: 'Enable/disable Tier 4 stop-loss guard' },
                { key: 'stop_loss_pct', section: 'option_seller', ini_key: 'stop_loss_pct', description: 'Tier 4b soft stop-loss breach threshold %' },
                { key: 'stop_loss_consecutive_minutes', section: 'option_seller', ini_key: 'stop_loss_consecutive_minutes', description: 'Contiguous minutes below -stop_loss_pct before Tier 4b fires' },
                { key: 'stop_loss_require_kinematics', section: 'option_seller', ini_key: 'stop_loss_require_kinematics', description: 'Require downward underlying kinematics on Tier 4b soft stop' },
                { key: 'stop_loss_hard_pct', section: 'option_seller', ini_key: 'stop_loss_hard_pct', description: 'Tier 4a immediate hard stop-loss floor %' },
            ],
        },
        {
            id: 'entry_gates',
            label: 'Macro & Liquidity Entry Gates',
            short_label: 'Entry Gates',
            sections: ['general', 'option_buyer'],
            accent: 'violet',
            can_skip_trades: true,
            description: 'NASDAQ (QQQ) direction gate, 30-day daily Wilder RSI minimum, and max entry bid-ask spread filter.',
            params: [
                { key: 'nasdaq_must_be_positive', section: 'general', ini_key: 'nasdaq_must_be_positive', description: 'Require NASDAQ change > 0 vs previous trading day close before entry' },
                { key: 'rsi_30d_enabled', section: 'general', ini_key: 'rsi_30d_enabled', description: 'Enable 30-day daily Wilder RSI minimum entry gate' },
                { key: 'rsi_30d_min', section: 'general', ini_key: 'rsi_30d_min', description: 'Minimum 30-day daily RSI required strictly above threshold on entry' },
                { key: 'buy_max_spread_pct', section: 'option_buyer', ini_key: 'max_spread_pct', description: 'Maximum option bid-ask spread % allowed on entry' },
            ],
        },
        {
            id: 'time_window',
            label: 'Trading Time Window & EOD Flatten',
            short_label: 'Time Window',
            sections: ['option_buyer', 'option_seller'],
            accent: 'sky',
            can_skip_trades: true,
            description: 'US/Eastern entry start/end cutoffs (avoiding open chop or late decay) plus End-of-Day flatten rule.',
            params: [
                { key: 'entry_window_start_et', section: 'option_buyer', ini_key: 'entry_window_start_et', description: 'Earliest US/Eastern entry time (HH:MM) — blank allows 09:30 open' },
                { key: 'entry_window_end_et', section: 'option_buyer', ini_key: 'entry_window_end_et', description: 'Latest US/Eastern entry time (HH:MM) — blank allows until close' },
                { key: 'eod_flatten_enabled', section: 'option_seller', ini_key: 'eod_flatten_enabled', description: 'Flatten open contracts before closing bell to avoid overnight risk' },
                { key: 'eod_flatten_time_et', section: 'option_seller', ini_key: 'eod_flatten_time_et', description: 'US/Eastern cutoff time (HH:MM) to flatten open positions' },
            ],
        },
        {
            id: 'kinematics',
            label: 'Kinematics Smoothing',
            short_label: 'Kinematics',
            sections: ['kinematics'],
            accent: 'cyan',
            can_skip_trades: false,
            description: 'Underlying price smoothing kernel (HMA/EMA/None) and lookback period driving exit velocity checks.',
            params: [
                { key: 'smooth_method', section: 'kinematics', ini_key: 'smooth_method', description: 'Underlying price smoothing method (hma, ema, none)' },
                { key: 'smooth_period', section: 'kinematics', ini_key: 'smooth_period', description: 'Underlying price smoothing lookback period (bars)' },
            ],
        },
    ],
};

function _getAnalyzeDayCatalog() {
    return (_analyzeDayParamCatalog && Array.isArray(_analyzeDayParamCatalog.groups) && _analyzeDayParamCatalog.groups.length > 0)
        ? _analyzeDayParamCatalog
        : _ANALYZE_DAY_FALLBACK_CATALOG;
}

function _getAllAnalyzeDayParmKeys() {
    const out = [];
    for (const g of _getAnalyzeDayCatalog().groups) {
        for (const p of (g.params || [])) out.push(p.key);
    }
    return out;
}

function _getAnalyzeDayActiveSet() {
    const allKeys = _getAllAnalyzeDayParmKeys();
    if (_analyzeDaySelectedParms === null) return new Set(allKeys);
    const valid = new Set(allKeys);
    const out = new Set();
    for (const k of _analyzeDaySelectedParms) {
        if (valid.has(k)) out.add(k);
    }
    return out;
}

function _getAnalyzeDaySelectionCounts(selSet) {
    const cat = _getAnalyzeDayCatalog();
    let selParms = 0;
    let totParms = 0;
    let selGroups = 0;
    const totGroups = cat.groups.length;
    for (const g of cat.groups) {
        const ps = g.params || [];
        totParms += ps.length;
        const cnt = ps.filter(p => selSet.has(p.key)).length;
        selParms += cnt;
        if (cnt > 0) selGroups += 1;
    }
    return { selParms, totParms, selGroups, totGroups };
}

function _analyzeDayObjLabel(obj) {
    if (obj === 'expectancy') return 'Expectancy $/Trade';
    if (obj === 'risk_adjusted') return 'Risk-Adjusted (P/L - ½ DD)';
    if (obj === 'profit_factor') return 'Profit Factor';
    return 'Total P/L ($)';
}

function openAnalyzeDayParmsPopup() {
    if (!ANALYZE_DAY_ENABLED) return;
    _analyzeDayDraftParms = _getAnalyzeDayActiveSet();
    _analyzeDayDraftMinKeptPct = _analyzeDayMinKeptPct;
    _analyzeDayDraftObjective = _analyzeDayObjective;
    renderAnalyzeDayParmsPopupBody();
    const modal = document.getElementById('analyzeDayParmsSelectModal');
    if (modal) modal.classList.remove('hidden');
}

function closeAnalyzeDayParmsPopup() {
    const modal = document.getElementById('analyzeDayParmsSelectModal');
    if (modal) modal.classList.add('hidden');
}

function toggleAnalyzeDayGroupSelection(groupId) {
    const cat = _getAnalyzeDayCatalog();
    const grp = cat.groups.find(g => g.id === groupId);
    if (!grp) return;
    if (!_analyzeDayDraftParms) _analyzeDayDraftParms = _getAnalyzeDayActiveSet();
    const ps = grp.params || [];
    const allOn = ps.length > 0 && ps.every(p => _analyzeDayDraftParms.has(p.key));
    for (const p of ps) {
        if (allOn) _analyzeDayDraftParms.delete(p.key);
        else _analyzeDayDraftParms.add(p.key);
    }
    renderAnalyzeDayParmsPopupBody();
}

function soloAnalyzeDayGroupSelection(groupId) {
    const cat = _getAnalyzeDayCatalog();
    const grp = cat.groups.find(g => g.id === groupId);
    if (!grp) return;
    _analyzeDayDraftParms = new Set((grp.params || []).map(p => p.key));
    if (!grp.can_skip_trades) {
        _analyzeDayDraftMinKeptPct = 100;
    } else if (_analyzeDayDraftMinKeptPct === 100) {
        _analyzeDayDraftMinKeptPct = 40;
    }
    renderAnalyzeDayParmsPopupBody();
}

function toggleAnalyzeDaySingleParm(parmKey) {
    if (!_analyzeDayDraftParms) _analyzeDayDraftParms = _getAnalyzeDayActiveSet();
    if (_analyzeDayDraftParms.has(parmKey)) _analyzeDayDraftParms.delete(parmKey);
    else _analyzeDayDraftParms.add(parmKey);
    renderAnalyzeDayParmsPopupBody();
}

function setAnalyzeDayMinKeptPct(pct) {
    _analyzeDayDraftMinKeptPct = Math.max(0, Math.min(100, Number(pct) || 0));
    renderAnalyzeDayParmsPopupBody();
}

function setAnalyzeDayObjective(obj) {
    _analyzeDayDraftObjective = ['total_pnl', 'expectancy', 'risk_adjusted', 'profit_factor'].includes(obj) ? obj : 'total_pnl';
    renderAnalyzeDayParmsPopupBody();
}

function selectAllAnalyzeDayParmsDefault() {
    _analyzeDayDraftParms = new Set(_getAllAnalyzeDayParmKeys());
    _analyzeDayDraftMinKeptPct = 40;
    _analyzeDayDraftObjective = 'total_pnl';
    renderAnalyzeDayParmsPopupBody();
}

function selectAnalyzeDayPreset(presetName) {
    const cat = _getAnalyzeDayCatalog();
    if (presetName === 'exits_only') {
        const next = new Set();
        for (const g of cat.groups) {
            if (!g.can_skip_trades) {
                for (const p of (g.params || [])) next.add(p.key);
            } else if (g.id === 'time_window') {
                for (const p of (g.params || [])) {
                    if (p.key === 'eod_flatten_enabled' || p.key === 'eod_flatten_time_et') next.add(p.key);
                }
            }
        }
        _analyzeDayDraftParms = next;
        _analyzeDayDraftMinKeptPct = 100;
    } else if (presetName === 'entries_only') {
        const next = new Set();
        for (const g of cat.groups) {
            if (g.id === 'entry_gates' || g.id === 'time_window') {
                for (const p of (g.params || [])) next.add(p.key);
            }
        }
        _analyzeDayDraftParms = next;
        if (_analyzeDayDraftMinKeptPct === 100) _analyzeDayDraftMinKeptPct = 40;
    }
    renderAnalyzeDayParmsPopupBody();
}

function clearAllAnalyzeDayParms() {
    _analyzeDayDraftParms = new Set();
    renderAnalyzeDayParmsPopupBody();
}

function applyAnalyzeDayParmsSelection(runAfterApply = false) {
    const allKeys = _getAllAnalyzeDayParmKeys();
    const draft = _analyzeDayDraftParms ? new Set(_analyzeDayDraftParms) : new Set(allKeys);
    if (draft.size >= allKeys.length) {
        _analyzeDaySelectedParms = null;
    } else {
        _analyzeDaySelectedParms = draft;
    }
    _analyzeDayMinKeptPct = _analyzeDayDraftMinKeptPct;
    _analyzeDayObjective = _analyzeDayDraftObjective;
    closeAnalyzeDayParmsPopup();

    const { fromDate, toDate } = _getTradeAnalyzerStagedDates();
    renderAnalyzeDayQuickDates(_analyzeDayLastDates, fromDate, toDate, _analyzeDayOverallBounds);
    if (_tradeAnalyzerShowingReadyView && _tradeAnalyzerSelectedAction === 'overall') {
        renderTradeAnalyzerActionReady('overall');
    }
    if (runAfterApply) {
        runAnalyzeDay();
    }
}

function _fmtCatalogVal(v) {
    if (v === undefined || v === null) return '--';
    if (v === '') return '"" (off)';
    if (typeof v === 'boolean') return v ? 'true' : 'false';
    return String(v);
}

function renderAnalyzeDayParmsPopupBody() {
    const body = document.getElementById('analyzeDayParmsPopupBody');
    const badge = document.getElementById('analyzeDayParmsPopupBadge');
    const fb = document.getElementById('analyzeDayParmsLiveFeedback');
    if (!body) return;

    const cat = _getAnalyzeDayCatalog();
    const selSet = _analyzeDayDraftParms || _getAnalyzeDayActiveSet();
    const counts = _getAnalyzeDaySelectionCounts(selSet);

    if (badge) {
        badge.textContent = `${counts.selGroups}/${counts.totGroups} Groups · ${counts.selParms}/${counts.totParms} Parms · Min Keep ${ _analyzeDayDraftMinKeptPct }%`;
    }

    const mkBtn = (pct, label, tip) => {
        const active = _analyzeDayDraftMinKeptPct === pct;
        const cls = active
            ? 'px-2.5 py-1 rounded border border-cyan-400 bg-cyan-600/35 text-white font-bold'
            : 'px-2.5 py-1 rounded border border-slate-700/80 bg-slate-900 text-slate-300 hover:border-cyan-500/50 hover:text-white';
        return `<button type="button" onclick="setAnalyzeDayMinKeptPct(${pct})" class="text-[10.5px] mono transition cursor-pointer ${cls}" title="${escSvg(tip)}">${escSvg(label)}</button>`;
    };
    const objBtn = (key, label, tip) => {
        const active = _analyzeDayDraftObjective === key;
        const cls = active
            ? 'px-2.5 py-1 rounded border border-amber-400 bg-amber-600/30 text-white font-bold'
            : 'px-2.5 py-1 rounded border border-slate-700/80 bg-slate-900 text-slate-300 hover:border-amber-500/50 hover:text-white';
        return `<button type="button" onclick="setAnalyzeDayObjective('${escSvg(key)}')" class="text-[10.5px] mono transition cursor-pointer ${cls}" title="${escSvg(tip)}">${escSvg(label)}</button>`;
    };

    const guardrailsHtml = `
        <div class="grid grid-cols-1 lg:grid-cols-2 gap-3 mono">
            <div class="rounded-xl bg-slate-950/75 border border-slate-800 p-3 space-y-2">
                <div class="flex items-center justify-between gap-2">
                    <span class="text-[10.5px] font-bold uppercase text-cyan-300">Min Kept Trades Guardrail</span>
                    <span class="text-[10px] text-slate-400">Prevents 0-trade $0 shortcuts</span>
                </div>
                <div class="flex flex-wrap gap-1.5">
                    ${mkBtn(0, '0% (Allow Skip All)', 'Allow entry/time filters to skip up to 100% of trades')}
                    ${mkBtn(25, '25%', 'Require keeping at least 25% of trades')}
                    ${mkBtn(40, '40% (Recommended)', 'Default: keep at least 40% of trades active so exit/ratchet improvements surface alongside filtering')}
                    ${mkBtn(60, '60%', 'Require keeping at least 60% of trades')}
                    ${mkBtn(100, '100% (No Skips)', 'Keep every trade; evaluate exits/ratchet/stops without skipping')}
                </div>
                <p class="text-[10px] font-sans text-slate-400 leading-relaxed">
                    ${_analyzeDayDraftMinKeptPct === 0
                        ? '<span class="text-amber-300">Warning:</span> On net-negative days, 0% allows entry gates (like high 30D RSI) to skip 100% of trades and report $0.00.'
                        : `Requires keeping at least <strong class="text-slate-200">${_analyzeDayDraftMinKeptPct}%</strong> of closed trades in scope, while always displaying the 100%-kept Exits-Only benchmark.`}
                </p>
            </div>
            <div class="rounded-xl bg-slate-950/75 border border-slate-800 p-3 space-y-2">
                <div class="flex items-center justify-between gap-2">
                    <span class="text-[10.5px] font-bold uppercase text-amber-300">Optimization Objective</span>
                    <span class="text-[10px] text-slate-400">${escSvg(_analyzeDayObjLabel(_analyzeDayDraftObjective))}</span>
                </div>
                <div class="flex flex-wrap gap-1.5">
                    ${objBtn('total_pnl', 'Total P/L ($)', 'Maximize combined portfolio dollar P/L (tie-broken by kept trades & wins)')}
                    ${objBtn('expectancy', 'Expectancy $/Trade', 'Maximize average dollar profit per kept trade')}
                    ${objBtn('risk_adjusted', 'Risk-Adjusted', 'Maximize Total P/L minus 0.5x chronological max drawdown')}
                    ${objBtn('profit_factor', 'Profit Factor', 'Maximize gross profit / gross loss ratio on kept trades')}
                </div>
                <p class="text-[10px] font-sans text-slate-400 leading-relaxed">
                    All runs preserve live-trading guardrails (stop-loss enabled, realistic trailing drawdown floor above spread, and hard SL &ge; soft SL).
                </p>
            </div>
        </div>
    `;

    const accentBorder = (acc, isOn) => {
        if (!isOn) return 'border-slate-800 bg-slate-950/40 opacity-75';
        const map = {
            amber: 'border-amber-500/45 bg-slate-950/75',
            emerald: 'border-emerald-500/45 bg-slate-950/75',
            rose: 'border-rose-500/45 bg-slate-950/75',
            violet: 'border-violet-500/45 bg-slate-950/75',
            sky: 'border-sky-500/45 bg-slate-950/75',
            cyan: 'border-cyan-500/45 bg-slate-950/75',
        };
        return map[acc] || 'border-cyan-500/45 bg-slate-950/75';
    };

    const cardsHtml = cat.groups.map(g => {
        const ps = g.params || [];
        const checkedCnt = ps.filter(p => selSet.has(p.key)).length;
        const allOn = checkedCnt === ps.length && ps.length > 0;
        const partial = checkedCnt > 0 && checkedCnt < ps.length;
        const isOn = checkedCnt > 0;

        const paramRows = ps.map(p => {
            const pOn = selSet.has(p.key);
            return `
                <label class="flex items-start gap-2 px-2 py-1.5 rounded-lg border ${pOn ? 'border-slate-700/80 bg-slate-900/75' : 'border-slate-800/60 bg-slate-950/50 opacity-60'} hover:border-cyan-500/45 transition cursor-pointer">
                    <input type="checkbox" ${pOn ? 'checked' : ''} onchange="toggleAnalyzeDaySingleParm('${escSvg(p.key)}')" class="mt-0.5 rounded border-slate-600 bg-slate-900 text-cyan-400 focus:ring-cyan-400 cursor-pointer shrink-0" />
                    <div class="min-w-0 flex-1">
                        <div class="flex flex-wrap items-center justify-between gap-1.5">
                            <span class="text-[10.5px] font-bold text-white">[${escSvg(p.section)}] <span class="text-cyan-200">${escSvg(p.ini_key)}</span></span>
                            <span class="text-[9.5px] text-amber-300/90 bg-slate-950 px-1.5 py-0.5 rounded border border-slate-800">cur: ${escSvg(_fmtCatalogVal(p.current_value))}</span>
                        </div>
                        <div class="text-[9.5px] font-sans text-slate-400 leading-snug mt-0.5">${escSvg(p.description || '')}</div>
                    </div>
                </label>
            `;
        }).join('');

        return `
            <div class="rounded-xl border ${accentBorder(g.accent, isOn)} p-3.5 space-y-2.5 mono">
                <div class="flex flex-wrap items-start justify-between gap-2">
                    <label class="flex items-start gap-2.5 cursor-pointer flex-1 min-w-0">
                        <input type="checkbox" ${allOn ? 'checked' : ''} data-indeterminate="${partial ? '1' : '0'}" onchange="toggleAnalyzeDayGroupSelection('${escSvg(g.id)}')" class="mt-0.5 rounded border-slate-600 bg-slate-900 text-cyan-400 focus:ring-cyan-400 cursor-pointer shrink-0" />
                        <div class="min-w-0">
                            <div class="flex flex-wrap items-center gap-1.5">
                                <span class="text-xs font-bold text-white">${escSvg(g.label)}</span>
                                <span class="text-[9.5px] px-1.5 py-0.5 rounded bg-slate-900 border border-slate-700 text-slate-300">${checkedCnt}/${ps.length}</span>
                                ${g.can_skip_trades ? '<span class="text-[9px] px-1.5 py-0.5 rounded bg-violet-500/15 border border-violet-500/35 text-violet-200">Can Skip</span>' : ''}
                            </div>
                            <p class="text-[10px] font-sans text-slate-400 mt-0.5">${escSvg(g.description || '')}</p>
                        </div>
                    </label>
                    <button type="button" onclick="soloAnalyzeDayGroupSelection('${escSvg(g.id)}')" class="px-2 py-0.5 rounded bg-slate-900 hover:bg-cyan-500/20 text-slate-300 hover:text-cyan-200 border border-slate-700 hover:border-cyan-500/50 text-[9.5px] font-semibold transition cursor-pointer shrink-0" title="Isolate only this parameter group">Solo</button>
                </div>
                <div class="grid grid-cols-1 gap-1.5 max-h-60 overflow-y-auto pr-0.5">
                    ${paramRows}
                </div>
            </div>
        `;
    }).join('');

    body.innerHTML = guardrailsHtml + `<div class="grid grid-cols-1 lg:grid-cols-2 gap-3">${cardsHtml}</div>`;
    // Apply visual indeterminate state on partial groups
    body.querySelectorAll('input[data-indeterminate="1"]').forEach(el => { el.indeterminate = true; });

    if (fb) {
        const skipActive = selSet.has('nasdaq_must_be_positive') || selSet.has('rsi_30d_enabled') || selSet.has('rsi_30d_min') || selSet.has('buy_max_spread_pct') || selSet.has('entry_window_start_et') || selSet.has('entry_window_end_et');
        const tel = (latestAnalyzeDay && latestAnalyzeDay.telemetry_coverage) || null;
        const telBit = (tel && tel.total_trades > 0)
            ? ` · Data readiness (${tel.total_trades} trades): NASDAQ ${tel.nasdaq_count}/${tel.total_trades}, 30D RSI ${tel.rsi_30d_count}/${tel.total_trades}, Spread ${tel.spread_count}/${tel.total_trades}`
            : '';
        if (counts.selParms === 0) {
            fb.innerHTML = '<span class="text-rose-300 font-bold">0 parameters selected:</span> Analyzer will replay baseline <code class="text-slate-200">parms.ini</code> with zero tuning.';
        } else {
            fb.innerHTML = `<span class="text-cyan-300 font-bold">${counts.selGroups}/${counts.totGroups} groups (${counts.selParms}/${counts.totParms} parms)</span> tunable · ${counts.totParms - counts.selParms} locked at baseline · ${skipActive ? `Entry/Time skips capped by Min Keep &ge;${_analyzeDayDraftMinKeptPct}%` : 'Zero entry skips (100% trade retention)'}${escSvg(telBit)}`;
        }
    }
}

function _analyzeDayTodayIso(offsetDays = 0) {
    const dt = new Date();
    if (offsetDays) dt.setDate(dt.getDate() + offsetDays);
    const y = dt.getFullYear();
    const m = String(dt.getMonth() + 1).padStart(2, '0');
    const d = String(dt.getDate()).padStart(2, '0');
    return `${y}-${m}-${d}`;
}

function _setAnalyzeDayActionsBusy(busyLabel) {
    const runBtn = document.getElementById('btnRunTradeAnalyzerAction');
    if (runBtn) runBtn.disabled = Boolean(busyLabel);
}

function _getTradeAnalyzerStagedDates() {
    const fromInput = document.getElementById('analyzeDayFromInput');
    const toInput = document.getElementById('analyzeDayToInput');
    const todayIso = _analyzeDayTodayIso(0);
    let f = String((fromInput && fromInput.value) || todayIso).trim();
    let t = String((toInput && toInput.value) || f).trim();
    if (/^\d{4}-\d{2}-\d{2}$/.test(f) && /^\d{4}-\d{2}-\d{2}$/.test(t) && f > t) {
        const tmp = f;
        f = t;
        t = tmp;
        if (fromInput) fromInput.value = f;
        if (toInput) toInput.value = t;
    }
    return { fromDate: f, toDate: t };
}

function _syncDailyPnlParamButtons() {
    const setBtn = (id, active) => {
        const el = document.getElementById(id);
        if (!el) return;
        el.className = active
            ? 'px-2 py-0.5 rounded border border-cyan-400 bg-cyan-600/30 text-white font-semibold transition cursor-pointer'
            : 'px-2 py-0.5 rounded border border-slate-700/80 bg-slate-900 text-cyan-200 hover:border-cyan-400/60 hover:text-white transition cursor-pointer';
    };
    setBtn('btnDailyPnlParamAll', _dailyPnlWindow === 'all');
    setBtn('btnDailyPnlParamLast10', _dailyPnlWindow === 'last10');
    setBtn('btnDailyPnlParamRange', _dailyPnlWindow === 'range');
    setBtn('btnDailyPnlParamDaily', _dailyPnlSeriesMode === 'daily');
    setBtn('btnDailyPnlParamCum', _dailyPnlSeriesMode === 'cumulative');
}

function _syncTradeAnalyzerActionUi(fromDate, toDate) {
    const act = _tradeAnalyzerSelectedAction;
    const titleEl = document.getElementById('analyzeDayModalTitle');
    const backBtn = document.getElementById('btnTradeAnalyzerBack');
    const actBadge = document.getElementById('tradeAnalyzerActionBadge');
    const dateBadge = document.getElementById('analyzeDayDateBadge');
    const sub = document.getElementById('analyzeDaySubtitle');
    const paramsBar = document.getElementById('tradeAnalyzerParamsBar');
    const ratchetWrap = document.getElementById('tradeAnalyzerRatchetScopeWrap');
    const dailyWrap = document.getElementById('tradeAnalyzerDailyPnlParamsWrap');
    const runBtn = document.getElementById('btnRunTradeAnalyzerAction');

    if (!act) {
        if (titleEl) titleEl.textContent = 'Analytics';
        if (backBtn) backBtn.classList.add('hidden');
        if (paramsBar) paramsBar.classList.add('hidden');
        if (ratchetWrap) ratchetWrap.classList.add('hidden');
        if (dailyWrap) dailyWrap.classList.add('hidden');
        if (dateBadge) dateBadge.classList.add('hidden');
        if (runBtn) runBtn.classList.add('hidden');
        if (actBadge) {
            actBadge.classList.remove('hidden');
            actBadge.textContent = 'Select an Action';
            actBadge.className = 'text-[10px] mono px-2 py-0.5 rounded-full bg-slate-800/90 text-slate-300 border border-slate-600/80';
        }
        if (sub) {
            sub.textContent = 'Choose an action below to reveal its parameters and run analysis.';
        }
        return;
    }

    if (backBtn) backBtn.classList.remove('hidden');
    if (actBadge) actBadge.classList.add('hidden');
    if (paramsBar) paramsBar.classList.remove('hidden');
    if (dateBadge) dateBadge.classList.remove('hidden');
    if (ratchetWrap) ratchetWrap.classList.toggle('hidden', act !== 'ratchet');
    if (dailyWrap) dailyWrap.classList.toggle('hidden', act !== 'daily_pnl');

    if (act === 'overall') {
        if (titleEl) titleEl.textContent = 'Overall Analysis';
        if (sub) {
            sub.textContent = 'Portfolio Find Best & lib/parms.ini Synthesizer across closed round-trips in the selected timeframe.';
        }
        if (runBtn) {
            runBtn.classList.toggle('hidden', _tradeAnalyzerShowingReadyView);
            runBtn.innerHTML = '<span>Run Overall Analysis</span><span>&rarr;</span>';
        }
    } else if (act === 'buy_side') {
        if (titleEl) titleEl.textContent = 'Analyze \u2013 Buy Side';
        if (sub) {
            sub.textContent = 'Minute-Summary Buy Signal Evaluator, Regime / QQQ / Time-of-Day Edge & Entry Gate Optimizer.';
        }
        if (runBtn) {
            runBtn.classList.toggle('hidden', _tradeAnalyzerShowingReadyView);
            runBtn.innerHTML = '<span>Run Buy Side Analysis</span><span>&rarr;</span>';
        }
    } else if (act === 'ratchet') {
        if (titleEl) titleEl.textContent = 'Analyze \u2013 Ratchet';
        if (sub) {
            sub.textContent = 'Dynamic Ratchet Optimizer & Boundary Scatter for dynamic_ratchet_tiers and break-even rules.';
        }
        if (runBtn) {
            runBtn.classList.toggle('hidden', _tradeAnalyzerShowingReadyView);
            runBtn.innerHTML = '<span>Run Ratchet Analysis</span><span>&rarr;</span>';
        }
        selectAnalyzeRatchetScopeOption(_analyzeRatchetScope || 'trades_only');
    } else if (act === 'daily_pnl') {
        if (titleEl) titleEl.textContent = 'Analyze Daily P/L';
        if (sub) {
            sub.textContent = 'Daily closed-trade P/L line chart across recorded US/Eastern close days (same-day + overnight holds).';
        }
        if (runBtn) runBtn.classList.add('hidden');
        _syncDailyPnlParamButtons();
    }

    const datesObj = (fromDate && toDate) ? { fromDate, toDate } : _getTradeAnalyzerStagedDates();
    _updateAnalyzeDayStagedBadge(datesObj.fromDate, datesObj.toDate);
    renderAnalyzeDayQuickDates(_analyzeDayLastDates, datesObj.fromDate, datesObj.toDate, _analyzeDayOverallBounds);
}

function backToTradeAnalyzerLanding() {
    closeAnalyzeRatchetScopeModal();
    if (typeof closeRatchetScatterContextMenu === 'function') closeRatchetScatterContextMenu();
    if (typeof clearRatchetTradeTrace === 'function') clearRatchetTradeTrace(true);
    if (_analyzeDayAbortCtrl) {
        try { _analyzeDayAbortCtrl.abort(); } catch (_) {}
        _analyzeDayAbortCtrl = null;
    }
    _analyzeDayReqSeq += 1;
    _setAnalyzeDayActionsBusy(null);
    _tradeAnalyzerSelectedAction = null;
    _tradeAnalyzerShowingReadyView = false;
    _syncTradeAnalyzerActionUi();
    renderTradeAnalyzerLanding();
}

function renderTradeAnalyzerLanding() {
    const pane = document.getElementById('analyzeDayPane');
    if (!pane) return;
    _tradeAnalyzerShowingReadyView = false;
    pane.innerHTML = `
        <div class="max-w-5xl mx-auto py-4 sm:py-8 space-y-5">
            <div class="text-center space-y-1.5">
                <div class="text-[10.5px] mono uppercase tracking-wider text-slate-400 font-bold">Select Action</div>
                <h4 class="text-base sm:text-lg font-bold text-white">Choose an Analyzer</h4>
                <p class="text-xs text-slate-400 mono max-w-2xl mx-auto">Select an action below to display only the parameters applicable to that action.</p>
            </div>
            <div class="grid grid-cols-1 md:grid-cols-2 gap-3.5">
                <button type="button" onclick="selectTradeAnalyzerAction('overall')" class="group text-left rounded-2xl bg-slate-950/75 hover:bg-slate-900/95 border border-slate-600/80 hover:border-cyan-300 p-4 transition space-y-2.5 cursor-pointer">
                    <div class="flex items-start justify-between gap-2">
                        <div>
                            <div class="text-xs font-bold text-white group-hover:text-cyan-200 transition">Overall analysis</div>
                            <div class="text-[10.5px] mono text-slate-400 mt-0.5">Portfolio Find Best &amp; parms.ini Synthesizer</div>
                        </div>
                        <span class="px-2 py-0.5 rounded bg-violet-500/15 text-violet-300 border border-violet-500/35 text-[10px] font-semibold mono shrink-0">all parms</span>
                    </div>
                    <p class="text-[11px] text-slate-300 leading-relaxed">Evaluates closed round-trip trades across a date range and synthesizes changed-only <code class="mono text-slate-200">lib/parms.ini</code> overrides maximizing profit.</p>
                    <div class="pt-2 border-t border-slate-800/80 text-[10px] mono text-slate-400 flex items-center justify-between gap-2">
                        <span>Params: Ranges &middot; Single Days &middot; From / Through</span>
                        <span class="text-cyan-300 font-semibold">Select &rarr;</span>
                    </div>
                </button>

                <button type="button" onclick="selectTradeAnalyzerAction('buy_side')" class="group text-left rounded-2xl bg-slate-950/75 hover:bg-slate-900/95 border border-slate-600/80 hover:border-sky-300 p-4 transition space-y-2.5 cursor-pointer">
                    <div class="flex items-start justify-between gap-2">
                        <div>
                            <div class="text-xs font-bold text-white group-hover:text-sky-200 transition">Analyze &ndash; buy side</div>
                            <div class="text-[10.5px] mono text-slate-400 mt-0.5">Minute-Summary Entry Quality &amp; Gate Optimizer</div>
                        </div>
                        <span class="px-2 py-0.5 rounded bg-sky-500/15 text-sky-300 border border-sky-500/35 text-[10px] font-semibold mono shrink-0">minute-summary</span>
                    </div>
                    <p class="text-[11px] text-slate-300 leading-relaxed">Evaluates <code class="mono text-slate-200">logs/minute-summary-*.jsonl</code> forward returns, velocity/regime/QQQ/time-of-day attribution, and entry gates vs. executed trades.</p>
                    <div class="pt-2 border-t border-slate-800/80 text-[10px] mono text-slate-400 flex items-center justify-between gap-2">
                        <span>Params: Ranges &middot; Single Days &middot; From / Through</span>
                        <span class="text-sky-300 font-semibold">Select &rarr;</span>
                    </div>
                </button>

                <button type="button" onclick="selectTradeAnalyzerAction('ratchet')" class="group text-left rounded-2xl bg-slate-950/75 hover:bg-slate-900/95 border border-slate-600/80 hover:border-emerald-300 p-4 transition space-y-2.5 cursor-pointer">
                    <div class="flex items-start justify-between gap-2">
                        <div>
                            <div class="text-xs font-bold text-white group-hover:text-emerald-200 transition">Analyze - ratchet</div>
                            <div class="text-[10.5px] mono text-slate-400 mt-0.5">Dynamic Ratchet Optimizer &amp; Boundary Scatter</div>
                        </div>
                        <span class="px-2 py-0.5 rounded bg-emerald-500/15 text-emerald-300 border border-emerald-500/35 text-[10px] font-semibold mono shrink-0">tier scatter</span>
                    </div>
                    <p class="text-[11px] text-slate-300 leading-relaxed">Optimizes <code class="mono text-slate-200">dynamic_ratchet_tiers</code> &amp; break-even rules with interactive boundary scatter, trace animations, and row toggles.</p>
                    <div class="pt-2 border-t border-slate-800/80 text-[10px] mono text-slate-400 flex items-center justify-between gap-2">
                        <span>Params: Ranges &middot; Single Days &middot; From / Through + Scope</span>
                        <span class="text-emerald-300 font-semibold">Select &rarr;</span>
                    </div>
                </button>

                <button type="button" onclick="selectTradeAnalyzerAction('daily_pnl')" class="group text-left rounded-2xl bg-slate-950/75 hover:bg-slate-900/95 border border-slate-600/80 hover:border-amber-300 p-4 transition space-y-2.5 cursor-pointer">
                    <div class="flex items-start justify-between gap-2">
                        <div>
                            <div class="text-xs font-bold text-white group-hover:text-amber-200 transition">Analyze &ndash; daily P/L</div>
                            <div class="text-[10.5px] mono text-slate-400 mt-0.5">Daily Closed Trade P/L Line Chart (Same-Day + Overnight)</div>
                        </div>
                        <span class="px-2 py-0.5 rounded bg-amber-500/15 text-amber-300 border border-amber-500/35 text-[10px] font-semibold mono shrink-0">daily chart</span>
                    </div>
                    <p class="text-[11px] text-slate-300 leading-relaxed">Plots daily or cumulative realized closed-trade P/L progression (including overnight/multi-day holds) with KPI cards, trade details, and Overall / Ratchet drilldowns.</p>
                    <div class="pt-2 border-t border-slate-800/80 text-[10px] mono text-slate-400 flex items-center justify-between gap-2">
                        <span>Params: Ranges &middot; Closed Days &middot; From / Through + Window / Metric</span>
                        <span class="text-amber-300 font-semibold">Select &rarr;</span>
                    </div>
                </button>

                <button type="button" onclick="selectTradeAnalyzerAction('visualize_trades')" class="md:col-span-2 group text-left rounded-2xl bg-slate-950/75 hover:bg-slate-900/95 border border-slate-600/80 hover:border-indigo-300 p-4 transition space-y-2.5 cursor-pointer">
                    <div class="flex items-start justify-between gap-2">
                        <div>
                            <div class="text-xs font-bold text-white group-hover:text-indigo-200 transition">Visualize Trades</div>
                            <div class="text-[10.5px] mono text-slate-400 mt-0.5">Dynamic Exit Rules &amp; Active parms.ini Map</div>
                        </div>
                        <span class="px-2 py-0.5 rounded bg-indigo-500/15 text-indigo-300 border border-indigo-500/35 text-[10px] font-semibold mono shrink-0">parms.ini</span>
                    </div>
                    <p class="text-[11px] text-slate-300 leading-relaxed">Inspect live <code class="mono text-slate-200">[option_seller]</code> threshold ladders, Tier 0&ndash;5 evaluation paths, and minute-by-minute contract P/L overlays.</p>
                    <div class="pt-2 border-t border-slate-800/80 text-[10px] mono text-slate-400 flex items-center justify-between gap-2">
                        <span>No Parameters &middot; Opens Immediately</span>
                        <span class="text-indigo-300 font-semibold">Open &rarr;</span>
                    </div>
                </button>
            </div>
        </div>
    `;
}

function renderTradeAnalyzerActionReady(actionName) {
    const pane = document.getElementById('analyzeDayPane');
    if (!pane) return;
    _tradeAnalyzerShowingReadyView = true;
    const { fromDate, toDate } = _getTradeAnalyzerStagedDates();
    const spanLabel = fromDate === toDate ? fromDate : `${fromDate} \u2192 ${toDate}`;

    if (actionName === 'buy_side') {
        pane.innerHTML = `
            <div class="max-w-2xl mx-auto my-8 rounded-2xl bg-slate-950/75 border border-sky-500/35 p-6 text-center space-y-4 mono">
                <div class="text-[10.5px] uppercase tracking-wider text-sky-300 font-bold">Configure Parameters &amp; Run</div>
                <div class="flex flex-wrap items-center justify-center gap-2 text-xs">
                    <span class="px-2.5 py-1 rounded-lg bg-slate-900 border border-slate-700/80 text-slate-300"><span class="text-slate-400">Timeframe:</span> <strong class="text-slate-100">${escSvg(spanLabel)}</strong></span>
                    <span class="px-2.5 py-1 rounded-lg bg-slate-900 border border-slate-700/80 text-slate-300"><span class="text-slate-400">Source:</span> <strong class="text-slate-100">minute-summary-*.jsonl + Closed Trades</strong></span>
                </div>
                <p class="text-xs text-slate-400 font-sans">Select <strong class="text-slate-200">Ranges</strong>, <strong class="text-slate-200">Single Days</strong>, or custom <strong class="text-slate-200">From / Through</strong> dates above, then click below to evaluate buy entry gates, forward horizons (+5m..+30m), regime/QQQ attribution, and executed trade filtering.</p>
                <div>
                    <button type="button" onclick="runAnalyzeBuy()" class="px-4 py-2 rounded-lg bg-cyan-500/20 hover:bg-cyan-500/35 text-cyan-200 border border-cyan-400/60 text-xs font-bold transition cursor-pointer inline-flex items-center gap-2">
                        <span>Run Buy Side Analysis</span><span>&rarr;</span>
                    </button>
                </div>
            </div>
        `;
        return;
    }

    if (actionName === 'ratchet') {
        const scopeText = _analyzeRatchetScope === 'all_contract_data'
            ? 'All Contract Data (Executed Trades + Chains + Minute-Summary in Timeframe)'
            : 'Trades Only (Executed Closed Round-Trips)';
        pane.innerHTML = `
            <div class="max-w-2xl mx-auto my-8 rounded-2xl bg-slate-950/75 border border-emerald-500/35 p-6 text-center space-y-4 mono">
                <div class="text-[10.5px] uppercase tracking-wider text-emerald-300 font-bold">Configure Parameters &amp; Run</div>
                <div class="flex flex-wrap items-center justify-center gap-2 text-xs">
                    <span class="px-2.5 py-1 rounded-lg bg-slate-900 border border-slate-700/80 text-slate-300"><span class="text-slate-400">Timeframe:</span> <strong class="text-slate-100">${escSvg(spanLabel)}</strong></span>
                    <span class="px-2.5 py-1 rounded-lg bg-slate-900 border border-slate-700/80 text-slate-300"><span class="text-slate-400">Scope:</span> <strong class="text-slate-100">${escSvg(scopeText)}</strong></span>
                </div>
                <p class="text-xs text-slate-400 font-sans">Select <strong class="text-slate-200">Ranges</strong>, <strong class="text-slate-200">Single Days</strong>, or custom <strong class="text-slate-200">From / Through</strong> dates above, then click below to choose <strong class="text-slate-200">Trades Only</strong> or <strong class="text-slate-200">All Contract Data</strong> and run.</p>
                <div>
                    <button type="button" onclick="openAnalyzeRatchetScopeModal()" class="px-4 py-2 rounded-lg bg-cyan-500/20 hover:bg-cyan-500/35 text-cyan-200 border border-cyan-400/60 text-xs font-bold transition cursor-pointer inline-flex items-center gap-2">
                        <span>Run Ratchet Analysis</span><span>&rarr;</span>
                    </button>
                </div>
            </div>
        `;
        return;
    }

    if (actionName === 'daily_pnl') {
        const dailyDatesCnt = _getDailyPnlDatesDesc().length;
        const winText = _dailyPnlWindow === 'range'
            ? `From\u2013Through (${spanLabel})`
            : (_dailyPnlWindow === 'last10' ? 'Last 10 Trading Days' : `All Recorded Days (${dailyDatesCnt})`);
        const metricText = _dailyPnlSeriesMode === 'cumulative' ? 'Cumulative P/L ($)' : 'Daily P/L ($)';
        pane.innerHTML = `
            <div class="max-w-2xl mx-auto my-8 rounded-2xl bg-slate-950/75 border border-amber-500/35 p-6 text-center space-y-4 mono">
                <div class="text-[10.5px] uppercase tracking-wider text-amber-300 font-bold">Configure Parameters &amp; Run</div>
                <div class="flex flex-wrap items-center justify-center gap-2 text-xs">
                    <span class="px-2.5 py-1 rounded-lg bg-slate-900 border border-slate-700/80 text-slate-300"><span class="text-slate-400">Window:</span> <strong class="text-slate-100">${escSvg(winText)}</strong></span>
                    <span class="px-2.5 py-1 rounded-lg bg-slate-900 border border-slate-700/80 text-slate-300"><span class="text-slate-400">Metric:</span> <strong class="text-slate-100">${escSvg(metricText)}</strong></span>
                </div>
                <p class="text-xs text-slate-400 font-sans">Pick a <strong class="text-slate-200">Window</strong> and <strong class="text-slate-200">Metric</strong>, or select <strong class="text-slate-200">Ranges / Closed Days / From&ndash;Through</strong> and <strong class="text-slate-200">Metric</strong> above, then click below to plot.</p>
                <div>
                    <button type="button" onclick="runAnalyzeDailyPnl()" class="px-4 py-2 rounded-lg bg-cyan-500/20 hover:bg-cyan-500/35 text-cyan-200 border border-cyan-400/60 text-xs font-bold transition cursor-pointer inline-flex items-center gap-2">
                        <span>Show Daily P/L Chart</span><span>&rarr;</span>
                    </button>
                </div>
            </div>
        `;
        return;
    }

    const selSet = _getAnalyzeDayActiveSet();
    const selCounts = _getAnalyzeDaySelectionCounts(selSet);
    const allSelected = selCounts.selParms === selCounts.totParms;
    pane.innerHTML = `
        <div class="max-w-2xl mx-auto my-8 rounded-2xl bg-slate-950/75 border border-cyan-500/35 p-6 text-center space-y-4 mono">
            <div class="text-[10.5px] uppercase tracking-wider text-slate-300 font-bold">Configure Parameters &amp; Run</div>
            <div class="flex flex-wrap items-center justify-center gap-2 text-xs">
                <span class="px-2.5 py-1 rounded-lg bg-slate-900 border border-slate-700/80 text-slate-300"><span class="text-slate-400">Timeframe:</span> <strong class="text-slate-100">${escSvg(spanLabel)}</strong></span>
                <button type="button" onclick="openAnalyzeDayParmsPopup()" class="px-2.5 py-1 rounded-lg bg-slate-900 hover:bg-slate-800 border ${allSelected ? 'border-cyan-500/45 text-cyan-200' : 'border-amber-400/60 text-amber-200'} transition cursor-pointer">
                    <span class="text-slate-400">Parms:</span> <strong>${allSelected ? `All ${selCounts.totGroups}/${selCounts.totGroups} Groups (${selCounts.totParms})` : `${selCounts.selGroups}/${selCounts.totGroups} Groups (${selCounts.selParms}/${selCounts.totParms})`}</strong> &middot; Min Keep &ge;${_analyzeDayMinKeptPct}% &middot; ${_analyzeDayObjLabel(_analyzeDayObjective)} &#9881;
                </button>
            </div>
            <p class="text-xs text-slate-400 font-sans">Select <strong class="text-slate-200">Ranges</strong>, <strong class="text-slate-200">Single Days</strong>, or click <strong class="text-cyan-200">Parms</strong> above to isolate specific parameter groups (Static Exits, Dynamic Ratchet/Breakeven/Stagnant, Stop-Loss, Entry Gates, Time Window, Kinematics) and guardrails.</p>
            <div class="flex flex-wrap items-center justify-center gap-2.5">
                <button type="button" onclick="openAnalyzeDayParmsPopup()" class="px-3.5 py-2 rounded-lg bg-slate-900 hover:bg-slate-800 text-cyan-200 border border-slate-700 hover:border-cyan-400/60 text-xs font-semibold transition cursor-pointer inline-flex items-center gap-1.5">
                    <span>Select Parameters...</span>
                </button>
                <button type="button" onclick="runAnalyzeDay()" class="px-4 py-2 rounded-lg bg-cyan-500/20 hover:bg-cyan-500/35 text-cyan-200 border border-cyan-400/60 text-xs font-bold transition cursor-pointer inline-flex items-center gap-2">
                    <span>Run Overall Analysis</span><span>&rarr;</span>
                </button>
            </div>
        </div>
    `;
}

function selectTradeAnalyzerAction(actionName, opts = null) {
    if (!ANALYZE_DAY_ENABLED) return;
    const optObj = (opts && typeof opts === 'object') ? opts : {};
    const act = String(actionName || '').trim().toLowerCase();
    if (act === 'visualize_trades') {
        if (typeof closeRatchetScatterContextMenu === 'function') closeRatchetScatterContextMenu();
        if (_tradeAnalyzerSelectedAction === null) {
            _syncTradeAnalyzerActionUi();
        }
        if (typeof openDynamicExitRulesModal === 'function') {
            openDynamicExitRulesModal(null, {
                returnToModalId: 'analyzeDayModal',
                returnLabel: 'Back to Analytics',
            });
        }
        return;
    }
    const normalized = ['overall', 'buy_side', 'ratchet', 'daily_pnl'].includes(act) ? act : 'overall';
    _tradeAnalyzerSelectedAction = normalized;
    _tradeAnalyzerShowingReadyView = !optObj.skipReadyView;
    const { fromDate, toDate } = _getTradeAnalyzerStagedDates();
    _syncTradeAnalyzerActionUi(fromDate, toDate);
    if (!optObj.skipReadyView) {
        if (normalized === 'daily_pnl' && _dailyPnlWindow === 'range' && fromDate === _analyzeDayTodayIso(0) && toDate === fromDate && _analyzeDayLastDates.length > 0) {
            // Leave _dailyPnlWindow as set unless user adjusted dates
        }
        renderTradeAnalyzerActionReady(normalized);
    }
}

function runSelectedTradeAnalyzerAction() {
    if (_tradeAnalyzerSelectedAction === 'buy_side') {
        return runAnalyzeBuy();
    }
    if (_tradeAnalyzerSelectedAction === 'ratchet') {
        return openAnalyzeRatchetScopeModal();
    }
    if (_tradeAnalyzerSelectedAction === 'daily_pnl') {
        return runAnalyzeDailyPnl();
    }
    if (_tradeAnalyzerSelectedAction === 'overall') {
        return runAnalyzeDay();
    }
}

async function openAnalyzeDayModal() {
    if (!ANALYZE_DAY_ENABLED) return;
    const modal = document.getElementById('analyzeDayModal');
    if (modal) modal.classList.remove('hidden');
    _tradeAnalyzerSelectedAction = null;
    _tradeAnalyzerShowingReadyView = false;
    const fromInput = document.getElementById('analyzeDayFromInput');
    const toInput = document.getElementById('analyzeDayToInput');
    const todayIso = _analyzeDayTodayIso(0);
    if (fromInput && !fromInput.value) fromInput.value = todayIso;
    if (toInput && !toInput.value) toInput.value = todayIso;
    _syncTradeAnalyzerActionUi();
    renderTradeAnalyzerLanding();
    // Fetch available trade dates, bounds, and live parameter catalog
    try {
        const res = await fetch(`/api/analyze-day?list_dates=1&_ts=${Date.now()}`, { cache: 'no-store' });
        const payload = await res.json();
        if (res.ok && payload && payload.status === 'ok') {
            const dates = Array.isArray(payload.available_dates) ? payload.available_dates : [];
            _analyzeDayLastDates = dates;
            _analyzeDayDailyPnlDates = Array.isArray(payload.daily_pnl_dates) ? payload.daily_pnl_dates : dates;
            _analyzeDayOverallBounds = payload.overall_date_bounds || null;
            if (payload.param_catalog && Array.isArray(payload.param_catalog.groups)) {
                _analyzeDayParamCatalog = payload.param_catalog;
            }
            if (_tradeAnalyzerSelectedAction) {
                const { fromDate, toDate } = _getTradeAnalyzerStagedDates();
                renderAnalyzeDayQuickDates(dates, fromDate, toDate, _analyzeDayOverallBounds);
            }
        }
    } catch (_) {}
}

function closeAnalyzeDayModal() {
    _ratchetDragState.active = false;
    _ratchetDragState.moved = false;
    closeAnalyzeRatchetScopeModal();
    if (typeof clearRatchetTradeTrace === 'function') clearRatchetTradeTrace(true);
    if (typeof closeRatchetScatterContextMenu === 'function') closeRatchetScatterContextMenu();
    if (_analyzeDayAbortCtrl) {
        try { _analyzeDayAbortCtrl.abort(); } catch (_) {}
        _analyzeDayAbortCtrl = null;
    }
    const modal = document.getElementById('analyzeDayModal');
    if (modal) modal.classList.add('hidden');
}

function runActiveAnalyzeDayMode(explicitFrom, explicitTo) {
    if (_analyzeDayMode === 'buy_side') {
        return runAnalyzeBuy(explicitFrom, explicitTo);
    }
    if (_analyzeDayMode === 'ratchet') {
        return runAnalyzeRatchet(explicitFrom, explicitTo, _analyzeRatchetScope);
    }
    if (_analyzeDayMode === 'daily_pnl') {
        return runAnalyzeDailyPnl();
    }
    return runAnalyzeDay(explicitFrom, explicitTo);
}

function _updateAnalyzeDayStagedBadge(fromDate, toDate) {
    const badge = document.getElementById('analyzeDayDateBadge');
    if (!badge) return;
    if (!_tradeAnalyzerSelectedAction) {
        badge.classList.add('hidden');
        return;
    }
    badge.classList.remove('hidden');
    if (_tradeAnalyzerSelectedAction === 'daily_pnl' && _dailyPnlWindow === 'all') {
        badge.textContent = `All Recorded Days (${_getDailyPnlDatesDesc().length})`;
        return;
    }
    if (_tradeAnalyzerSelectedAction === 'daily_pnl' && _dailyPnlWindow === 'last10') {
        badge.textContent = 'Last 10 Days';
        return;
    }
    const scopeLabel = fromDate === toDate ? fromDate : `${fromDate} \u2192 ${toDate}`;
    badge.textContent = _tradeAnalyzerShowingReadyView ? `${scopeLabel} \u00b7 ready` : scopeLabel;
}

function syncAnalyzeDayQuickDatesFromInputs() {
    const { fromDate: f, toDate: t } = _getTradeAnalyzerStagedDates();
    if (_tradeAnalyzerSelectedAction === 'daily_pnl') {
        _dailyPnlWindow = 'range';
        _syncDailyPnlParamButtons();
    }
    if (_tradeAnalyzerSelectedAction === 'ratchet') {
        selectAnalyzeRatchetScopeOption(_analyzeRatchetScope || 'trades_only');
    }
    if (_analyzeDayLastDates.length > 0 || _analyzeDayOverallBounds) {
        renderAnalyzeDayQuickDates(_analyzeDayLastDates, f, t, _analyzeDayOverallBounds);
    }
    if (/^\d{4}-\d{2}-\d{2}$/.test(f) && /^\d{4}-\d{2}-\d{2}$/.test(t)) {
        _updateAnalyzeDayStagedBadge(f, t);
    }
    if (_tradeAnalyzerShowingReadyView && _tradeAnalyzerSelectedAction) {
        renderTradeAnalyzerActionReady(_tradeAnalyzerSelectedAction);
    } else if (_tradeAnalyzerSelectedAction === 'daily_pnl' && _analyzeDayMode === 'daily_pnl') {
        renderAnalyzeDailyPnlModal();
    }
}

function selectAnalyzeDayRange(fromStr, toStr) {
    const fromInput = document.getElementById('analyzeDayFromInput');
    const toInput = document.getElementById('analyzeDayToInput');
    let f = String(fromStr || toStr || _analyzeDayTodayIso(0)).trim();
    let t = String(toStr || fromStr || _analyzeDayTodayIso(0)).trim();
    if (/^\d{4}-\d{2}-\d{2}$/.test(f) && /^\d{4}-\d{2}-\d{2}$/.test(t) && f > t) {
        const tmp = f;
        f = t;
        t = tmp;
    }
    if (fromInput) fromInput.value = f;
    if (toInput) toInput.value = t;
    if (_tradeAnalyzerSelectedAction === 'daily_pnl') {
        _dailyPnlWindow = 'range';
        _syncDailyPnlParamButtons();
    }
    if (_tradeAnalyzerSelectedAction === 'ratchet') {
        selectAnalyzeRatchetScopeOption(_analyzeRatchetScope || 'trades_only');
    }
    if (_analyzeDayLastDates.length > 0 || _analyzeDayOverallBounds) {
        renderAnalyzeDayQuickDates(_analyzeDayLastDates, f, t, _analyzeDayOverallBounds);
    }
    _updateAnalyzeDayStagedBadge(f, t);
    if (_tradeAnalyzerShowingReadyView && _tradeAnalyzerSelectedAction) {
        renderTradeAnalyzerActionReady(_tradeAnalyzerSelectedAction);
    } else if (_tradeAnalyzerSelectedAction === 'daily_pnl' && _analyzeDayMode === 'daily_pnl') {
        renderAnalyzeDailyPnlModal();
    }
}

function selectAnalyzeDayDate(dateStr) {
    selectAnalyzeDayRange(dateStr, dateStr);
}

function openAnalyzeRatchetScopeModal(explicitFrom, explicitTo) {
    if (!ANALYZE_DAY_ENABLED) return;
    if (typeof closeRatchetScatterContextMenu === 'function') closeRatchetScatterContextMenu();
    const staged = _getTradeAnalyzerStagedDates();
    let f = String(explicitFrom || staged.fromDate || _analyzeDayTodayIso(0)).trim();
    let t = String(explicitTo || staged.toDate || f).trim();
    if (/^\d{4}-\d{2}-\d{2}$/.test(f) && /^\d{4}-\d{2}-\d{2}$/.test(t) && f > t) {
        const tmp = f;
        f = t;
        t = tmp;
    }
    _analyzeRatchetScopePendingDates = { fromDate: f, toDate: t };
    const spanLabel = f === t ? f : `${f} \u2192 ${t}`;
    const badge = document.getElementById('analyzeRatchetScopeDateBadge');
    if (badge) badge.textContent = spanLabel;
    const tradesDatesEl = document.getElementById('analyzeRatchetScopeTradesDates');
    if (tradesDatesEl) tradesDatesEl.textContent = spanLabel;
    const allDatesEl = document.getElementById('analyzeRatchetScopeAllDates');
    if (allDatesEl) allDatesEl.textContent = spanLabel;
    selectAnalyzeRatchetScopeOption(_analyzeRatchetScope || 'trades_only');
    const modal = document.getElementById('analyzeRatchetScopeModal');
    if (modal) modal.classList.remove('hidden');
}

function closeAnalyzeRatchetScopeModal() {
    const modal = document.getElementById('analyzeRatchetScopeModal');
    if (modal) modal.classList.add('hidden');
}

function confirmAnalyzeRatchetScopeModal() {
    const pending = _analyzeRatchetScopePendingDates || _getTradeAnalyzerStagedDates();
    closeAnalyzeRatchetScopeModal();
    runAnalyzeRatchet(pending.fromDate, pending.toDate, _analyzeRatchetScope || 'trades_only');
}

function selectAnalyzeRatchetScopeOption(scope) {
    _analyzeRatchetScope = scope === 'all_contract_data' ? 'all_contract_data' : 'trades_only';
    const isAll = _analyzeRatchetScope === 'all_contract_data';

    const cardTrades = document.getElementById('btnRatchetScopeTradesOnly');
    const radioTrades = document.getElementById('radioRatchetScopeTradesOnly');
    const cardAll = document.getElementById('btnRatchetScopeAllData');
    const radioAll = document.getElementById('radioRatchetScopeAllData');
    if (cardTrades) {
        cardTrades.className = !isAll
            ? 'w-full text-left rounded-xl p-3.5 border transition cursor-pointer flex items-start gap-3 border-emerald-400/70 bg-emerald-950/20'
            : 'w-full text-left rounded-xl p-3.5 border transition cursor-pointer flex items-start gap-3 border-slate-700/80 bg-slate-950/60 hover:border-slate-600';
    }
    if (radioTrades) {
        radioTrades.className = !isAll
            ? 'mt-0.5 w-4 h-4 rounded-full border-2 border-emerald-400 flex items-center justify-center shrink-0'
            : 'mt-0.5 w-4 h-4 rounded-full border-2 border-slate-500 flex items-center justify-center shrink-0';
        radioTrades.innerHTML = !isAll ? '<span class="w-2 h-2 rounded-full bg-emerald-400"></span>' : '';
    }
    if (cardAll) {
        cardAll.className = isAll
            ? 'w-full text-left rounded-xl p-3.5 border transition cursor-pointer flex items-start gap-3 border-cyan-400/70 bg-cyan-950/25'
            : 'w-full text-left rounded-xl p-3.5 border transition cursor-pointer flex items-start gap-3 border-slate-700/80 bg-slate-950/60 hover:border-slate-600';
    }
    if (radioAll) {
        radioAll.className = isAll
            ? 'mt-0.5 w-4 h-4 rounded-full border-2 border-cyan-400 flex items-center justify-center shrink-0'
            : 'mt-0.5 w-4 h-4 rounded-full border-2 border-slate-500 flex items-center justify-center shrink-0';
        radioAll.innerHTML = isAll ? '<span class="w-2 h-2 rounded-full bg-cyan-400"></span>' : '';
    }

    const inlineLbl = document.getElementById('analyzeRatchetScopeInlineLabel');
    if (inlineLbl) {
        inlineLbl.textContent = isAll ? 'All Contract Data' : 'Trades Only';
    }
    const tipEl = document.getElementById('analyzeRatchetScopeInlineTip');
    if (tipEl) {
        const { fromDate, toDate } = _getTradeAnalyzerStagedDates();
        const span = fromDate === toDate ? fromDate : `${fromDate}\u2013${toDate}`;
        tipEl.textContent = isAll
            ? `Trades + Chains + Min-Sum (${span})`
            : `Closed Trades (${span})`;
    }
    if (_tradeAnalyzerShowingReadyView && _tradeAnalyzerSelectedAction === 'ratchet') {
        renderTradeAnalyzerActionReady('ratchet');
    }
}

function renderAnalyzeDayQuickDates(dates, activeFrom, activeTo, overallBounds) {
    const bar = document.getElementById('analyzeDayQuickDates');
    if (!bar) return;
    if (Array.isArray(dates)) {
        _analyzeDayLastDates = dates;
    }
    const useDates = Array.isArray(dates) ? dates : _analyzeDayLastDates;
    const todayIso = _analyzeDayTodayIso(0);
    const last7Iso = _analyzeDayTodayIso(-6);
    const last30Iso = _analyzeDayTodayIso(-29);
    const bounds = overallBounds || _analyzeDayOverallBounds || {};

    const presetBtn = (label, f, t) => {
        const isAct = activeFrom === f && activeTo === t;
        const cls = isAct
            ? 'bg-cyan-600/30 border-cyan-400 text-white font-semibold'
            : 'bg-slate-900 border-slate-700/80 text-cyan-200 hover:border-cyan-400/60 hover:text-white';
        return `<button type="button" onclick="selectAnalyzeDayRange('${escSvg(f)}','${escSvg(t)}')" class="px-2 py-0.5 rounded-md border text-[10px] transition ${cls}">${escSvg(label)}</button>`;
    };

    const presetHtmlParts = [
        presetBtn('Today', todayIso, todayIso),
        presetBtn('Last 7d', last7Iso, todayIso),
        presetBtn('Last 30d', last30Iso, todayIso),
    ];
    if (bounds && bounds.min_date && bounds.max_date) {
        const tot = Number(bounds.total_closed_trades || 0);
        presetHtmlParts.push(presetBtn(`All Trades${tot > 0 ? ' (' + tot + ')' : ''}`, bounds.min_date, bounds.max_date));
    }

    let parmsBtnHtml = '';
    if (_tradeAnalyzerSelectedAction === 'overall') {
        const selSet = _getAnalyzeDayActiveSet();
        const cnts = _getAnalyzeDaySelectionCounts(selSet);
        const allOn = cnts.selParms === cnts.totParms;
        const pBtnCls = allOn
            ? 'border-cyan-500/50 bg-cyan-500/15 text-cyan-200 hover:bg-cyan-500/30 hover:border-cyan-400'
            : 'border-amber-400/70 bg-amber-500/20 text-amber-200 hover:bg-amber-500/30';
        const pLabel = allOn
            ? `Parms (${cnts.selGroups}/${cnts.totGroups} · ≥${_analyzeDayMinKeptPct}%)`
            : `Parms (${cnts.selParms}/${cnts.totParms} · ≥${_analyzeDayMinKeptPct}%)`;
        parmsBtnHtml = `<button id="btnOpenAnalyzeDayParmsPopup" type="button" onclick="openAnalyzeDayParmsPopup()" class="px-2 py-0.5 rounded-md border text-[10px] font-semibold transition cursor-pointer inline-flex items-center gap-1 ${pBtnCls}" title="Select which parameter groups, individual lib/parms.ini settings, min-kept-trades floor, and scoring objective to include in Overall Analysis">${escSvg(pLabel)} <span class="text-[9px] opacity-85">&#9662;</span></button>`;
    }

    let dayChipsHtml = '';
    const isDailyPnlView = _tradeAnalyzerSelectedAction === 'daily_pnl';
    const chipSource = isDailyPnlView ? _getDailyPnlDatesDesc() : useDates;
    if (Array.isArray(chipSource) && chipSource.length > 0) {
        const chips = chipSource.slice(0, 10).map(d => {
            const cFrom = (d && d.range_from) ? d.range_from : d.date;
            const cTo = (d && d.range_to) ? d.range_to : d.date;
            const isAct = (activeFrom === cFrom && activeTo === cTo) || (activeFrom === d.date && activeTo === d.date);
            const pnl = Number(d.actual_pnl_dollars || 0);
            const pnlTxt = `${pnl >= 0 ? '+' : '-'}$${Math.abs(pnl).toFixed(0)}`;
            const pnlCls = pnl > 0 ? 'text-emerald-300' : (pnl < 0 ? 'text-rose-300' : 'text-slate-300');
            const btnCls = isAct
                ? 'bg-amber-600/30 border-amber-400 text-white'
                : 'bg-slate-900 border-slate-700/80 text-slate-300 hover:border-amber-500/50 hover:text-white';
            const multiTag = Number(d.multiday_count || 0) > 0 ? ' · multi' : '';
            const clickJs = isDailyPnlView
                ? `selectAnalyzeDayRange('${escSvg(cFrom)}','${escSvg(cTo)}')`
                : `selectAnalyzeDayDate('${escSvg(d.date)}')`;
            return `<button type="button" onclick="${clickJs}" class="px-2 py-0.5 rounded-md border text-[10px] transition ${btnCls}">${escSvg(d.date)} <span class="text-slate-400">(${d.trade_count}${multiTag})</span> <span class="${pnlCls}">${pnlTxt}</span></button>`;
        }).join('');
        const chipsTitle = isDailyPnlView ? 'Closed Days:' : 'Single Days:';
        dayChipsHtml = `<span class="text-slate-700 mx-1">|</span><span class="text-[10px] text-slate-500 uppercase font-bold mr-1">${chipsTitle}</span>${chips}`;
    }

    bar.innerHTML = `<span class="text-[10px] text-slate-500 uppercase font-bold mr-1">Ranges:</span>${presetHtmlParts.join('')}${parmsBtnHtml}${dayChipsHtml}`;
}

async function runAnalyzeDay(explicitFrom, explicitTo) {
    if (!ANALYZE_DAY_ENABLED) return;
    if (typeof closeRatchetScatterContextMenu === 'function') closeRatchetScatterContextMenu();
    _analyzeDayMode = 'overall';
    _tradeAnalyzerShowingReadyView = false;
    selectTradeAnalyzerAction('overall', { skipReadyView: true });
    const fromInput = document.getElementById('analyzeDayFromInput');
    const toInput = document.getElementById('analyzeDayToInput');
    const todayIso = _analyzeDayTodayIso(0);
    let fromDate = String(explicitFrom || (fromInput ? fromInput.value : '') || todayIso).trim();
    let toDate = String(explicitTo || (toInput ? toInput.value : '') || fromDate || todayIso).trim();
    const pane = document.getElementById('analyzeDayPane');
    const badge = document.getElementById('analyzeDayDateBadge');
    if (!/^\d{4}-\d{2}-\d{2}$/.test(fromDate) || !/^\d{4}-\d{2}-\d{2}$/.test(toDate)) {
        if (pane) {
            pane.innerHTML = '<div class="text-xs text-amber-300 text-center py-10 mono">Please select valid From and Through dates (YYYY-MM-DD) above.</div>';
        }
        return;
    }
    if (fromDate > toDate) {
        const tmp = fromDate;
        fromDate = toDate;
        toDate = tmp;
    }
    if (fromInput) fromInput.value = fromDate;
    if (toInput) toInput.value = toDate;
    if (_analyzeDayLastDates.length > 0 || _analyzeDayOverallBounds) {
        renderAnalyzeDayQuickDates(_analyzeDayLastDates, fromDate, toDate, _analyzeDayOverallBounds);
    }
    const selSet = _getAnalyzeDayActiveSet();
    const cnts = _getAnalyzeDaySelectionCounts(selSet);
    const scopeLabel = fromDate === toDate ? fromDate : `${fromDate} → ${toDate}`;
    if (badge) badge.textContent = scopeLabel;
    _setAnalyzeDayActionsBusy('Analyzing...');
    if (pane) {
        pane.innerHTML = `<div class="text-xs text-slate-400 text-center py-14 mono">Optimizing <strong class="text-cyan-300">${cnts.selGroups}/${cnts.totGroups} parameter groups (${cnts.selParms}/${cnts.totParms} parms)</strong> for <strong class="text-amber-300">${escSvg(scopeLabel)}</strong> (Min Keep &ge;${_analyzeDayMinKeptPct}%, ${_analyzeDayObjLabel(_analyzeDayObjective)})...</div>`;
    }
    if (_analyzeDayAbortCtrl) {
        try { _analyzeDayAbortCtrl.abort(); } catch (_) {}
    }
    _analyzeDayAbortCtrl = typeof AbortController !== 'undefined' ? new AbortController() : null;
    const reqSeq = ++_analyzeDayReqSeq;
    let didTimeout = false;
    const timeoutId = _analyzeDayAbortCtrl
        ? setTimeout(() => {
            didTimeout = true;
            try { _analyzeDayAbortCtrl.abort(); } catch (_) {}
        }, _ANALYZE_DAY_TIMEOUT_MS)
        : null;
    try {
        const fetchOpts = { cache: 'no-store' };
        if (_analyzeDayAbortCtrl) fetchOpts.signal = _analyzeDayAbortCtrl.signal;
        const parmsParam = cnts.selParms >= cnts.totParms
            ? 'all'
            : (cnts.selParms === 0 ? 'none' : Array.from(selSet).join(','));
        const url = `/api/analyze-day?from=${encodeURIComponent(fromDate)}&to=${encodeURIComponent(toDate)}&parms=${encodeURIComponent(parmsParam)}&min_kept_pct=${encodeURIComponent(String(_analyzeDayMinKeptPct))}&objective=${encodeURIComponent(_analyzeDayObjective)}&_ts=${Date.now()}`;
        const res = await fetch(url, fetchOpts);
        const payload = await res.json();
        if (reqSeq !== _analyzeDayReqSeq) return;
        if (res.ok && payload && payload.status === 'ok') {
            latestAnalyzeDay = payload;
            if (payload.param_catalog && Array.isArray(payload.param_catalog.groups)) {
                _analyzeDayParamCatalog = payload.param_catalog;
            }
            if (payload.overall_date_bounds) _analyzeDayOverallBounds = payload.overall_date_bounds;
            if (Array.isArray(payload.daily_pnl_dates)) _analyzeDayDailyPnlDates = payload.daily_pnl_dates;
            const normFrom = payload.from_date || fromDate;
            const normTo = payload.to_date || toDate;
            if (fromInput) fromInput.value = normFrom;
            if (toInput) toInput.value = normTo;
            renderAnalyzeDayQuickDates(payload.available_dates || [], normFrom, normTo, payload.overall_date_bounds || _analyzeDayOverallBounds);
            renderAnalyzeDayModal();
        } else if (pane) {
            pane.innerHTML = `<div class="text-xs text-rose-400 text-center py-12 mono">Analyze Day failed: ${escSvg((payload && payload.message) || 'Unknown error')}</div>`;
        }
    } catch (err) {
        if (err && err.name === 'AbortError') {
            if (didTimeout && reqSeq === _analyzeDayReqSeq && pane) {
                pane.innerHTML = `<div class="text-xs text-rose-400 text-center py-12 mono">Analyze Day timed out after ${Math.round(_ANALYZE_DAY_TIMEOUT_MS / 1000)}s while processing <strong class="text-amber-300">${escSvg(scopeLabel)}</strong>. Try a narrower date range or retry.</div>`;
            }
            return;
        }
        if (reqSeq === _analyzeDayReqSeq && pane) {
            pane.innerHTML = `<div class="text-xs text-rose-400 text-center py-12 mono">Analyze Day request error: ${escSvg((err && err.message) || String(err))}</div>`;
        }
    } finally {
        if (timeoutId !== null) clearTimeout(timeoutId);
        if (reqSeq === _analyzeDayReqSeq) {
            _setAnalyzeDayActionsBusy(null);
        }
    }
}

async function runAnalyzeRatchet(explicitFrom, explicitTo, explicitScope) {
    if (!ANALYZE_DAY_ENABLED) return;
    if (typeof closeRatchetScatterContextMenu === 'function') closeRatchetScatterContextMenu();
    _analyzeDayMode = 'ratchet';
    _tradeAnalyzerShowingReadyView = false;
    const effScope = explicitScope === 'all_contract_data'
        ? 'all_contract_data'
        : (explicitScope === 'trades_only' ? 'trades_only' : (_analyzeRatchetScope || 'trades_only'));
    _analyzeRatchetScope = effScope;
    selectTradeAnalyzerAction('ratchet', { skipReadyView: true });

    const fromInput = document.getElementById('analyzeDayFromInput');
    const toInput = document.getElementById('analyzeDayToInput');
    const todayIso = _analyzeDayTodayIso(0);
    let fromDate = String(explicitFrom || (fromInput ? fromInput.value : '') || todayIso).trim();
    let toDate = String(explicitTo || (toInput ? toInput.value : '') || fromDate || todayIso).trim();
    const pane = document.getElementById('analyzeDayPane');
    const badge = document.getElementById('analyzeDayDateBadge');
    if (!/^\d{4}-\d{2}-\d{2}$/.test(fromDate) || !/^\d{4}-\d{2}-\d{2}$/.test(toDate)) {
        if (pane) {
            pane.innerHTML = '<div class="text-xs text-amber-300 text-center py-10 mono">Please select valid From and Through dates (YYYY-MM-DD) above.</div>';
        }
        return;
    }
    if (fromDate > toDate) {
        const tmp = fromDate;
        fromDate = toDate;
        toDate = tmp;
    }
    if (fromInput) fromInput.value = fromDate;
    if (toInput) toInput.value = toDate;
    selectAnalyzeRatchetScopeOption(effScope);
    if (_analyzeDayLastDates.length > 0 || _analyzeDayOverallBounds) {
        renderAnalyzeDayQuickDates(_analyzeDayLastDates, fromDate, toDate, _analyzeDayOverallBounds);
    }
    const scopeLabel = fromDate === toDate ? fromDate : `${fromDate} → ${toDate}`;
    const modeTag = effScope === 'all_contract_data' ? 'All Contract Data' : 'Trades Only';
    if (badge) badge.textContent = `${scopeLabel} · ${modeTag}`;
    _setAnalyzeDayActionsBusy('Optimizing...');
    if (pane) {
        pane.innerHTML = `<div class="text-xs text-slate-400 text-center py-14 mono">Optimizing <strong class="text-emerald-300">Dynamic Ratchet</strong> tiers &amp; boundaries (<strong class="text-amber-300">${escSvg(modeTag)}</strong>) for <strong class="text-amber-300">${escSvg(scopeLabel)}</strong>...</div>`;
    }
    if (_analyzeDayAbortCtrl) {
        try { _analyzeDayAbortCtrl.abort(); } catch (_) {}
    }
    _analyzeDayAbortCtrl = typeof AbortController !== 'undefined' ? new AbortController() : null;
    const reqSeq = ++_analyzeDayReqSeq;
    let didTimeout = false;
    const timeoutId = _analyzeDayAbortCtrl
        ? setTimeout(() => {
            didTimeout = true;
            try { _analyzeDayAbortCtrl.abort(); } catch (_) {}
        }, _ANALYZE_DAY_TIMEOUT_MS)
        : null;
    try {
        const fetchOpts = { cache: 'no-store' };
        if (_analyzeDayAbortCtrl) fetchOpts.signal = _analyzeDayAbortCtrl.signal;
        const url = `/api/analyze-ratchet?from=${encodeURIComponent(fromDate)}&to=${encodeURIComponent(toDate)}&scope=${encodeURIComponent(effScope)}&_ts=${Date.now()}`;
        const res = await fetch(url, fetchOpts);
        const payload = await res.json();
        if (reqSeq !== _analyzeDayReqSeq) return;
        if (res.ok && payload && payload.status === 'ok') {
            latestAnalyzeRatchet = payload;
            _ratchetSourceFilter = 'all';
            _ratchetHiddenIndices = new Set();
            clearRatchetTradeTrace(true);
            _ratchetZoomMode = 'focus';
            _ratchetParmsView = 'optimal';
            _ratchetCustomViewport = null;
            if (payload.overall_date_bounds) _analyzeDayOverallBounds = payload.overall_date_bounds;
            const normFrom = payload.from_date || fromDate;
            const normTo = payload.to_date || toDate;
            if (fromInput) fromInput.value = normFrom;
            if (toInput) toInput.value = normTo;
            renderAnalyzeDayQuickDates(payload.available_dates || [], normFrom, normTo, payload.overall_date_bounds || _analyzeDayOverallBounds);
            renderAnalyzeRatchetModal();
        } else if (pane) {
            pane.innerHTML = `<div class="text-xs text-rose-400 text-center py-12 mono">Analyze - Ratchet failed: ${escSvg((payload && payload.message) || 'Unknown error')}</div>`;
        }
    } catch (err) {
        if (err && err.name === 'AbortError') {
            if (didTimeout && reqSeq === _analyzeDayReqSeq && pane) {
                pane.innerHTML = `<div class="text-xs text-rose-400 text-center py-12 mono">Analyze - Ratchet timed out after ${Math.round(_ANALYZE_DAY_TIMEOUT_MS / 1000)}s while optimizing <strong class="text-amber-300">${escSvg(scopeLabel)}</strong>. Try switching to Trades Only or a shorter range.</div>`;
            }
            return;
        }
        if (reqSeq === _analyzeDayReqSeq && pane) {
            pane.innerHTML = `<div class="text-xs text-rose-400 text-center py-12 mono">Analyze - Ratchet request error: ${escSvg((err && err.message) || String(err))}</div>`;
        }
    } finally {
        if (timeoutId !== null) clearTimeout(timeoutId);
        if (reqSeq === _analyzeDayReqSeq) {
            _setAnalyzeDayActionsBusy(null);
        }
    }
}

function copyAnalyzeRatchetIniSnippet() {
    const txt = (latestAnalyzeRatchet && latestAnalyzeRatchet.changed_ini_snippet) || '';
    if (!txt) return;
    const btn = document.getElementById('btnCopyAnalyzeRatchetIni');
    if (navigator.clipboard && navigator.clipboard.writeText) {
        navigator.clipboard.writeText(txt).then(() => {
            if (btn) {
                const prev = btn.textContent;
                btn.textContent = 'Copied!';
                setTimeout(() => { btn.textContent = prev; }, 1600);
            }
        }).catch(() => {});
    }
}

function setRatchetScatterView(viewName) {
    const nextView = ['dd_boundary', 'pnl_envelope', 'trade_bars'].includes(viewName) ? viewName : 'dd_boundary';
    if (nextView !== _ratchetScatterView) {
        _ratchetCustomViewport = null;
    }
    _ratchetScatterView = nextView;
    renderAnalyzeRatchetModal();
}

function setRatchetParmsView(viewName) {
    _ratchetParmsView = viewName === 'baseline' ? 'baseline' : 'optimal';
    if (_ratchetTraceState.active && latestAnalyzeRatchet && Array.isArray(latestAnalyzeRatchet.rows)) {
        const idx = Number(_ratchetTraceState.rowIdx);
        const r = latestAnalyzeRatchet.rows.find((item) => Number(item.index) === idx) || latestAnalyzeRatchet.rows[idx];
        if (r) {
            const wasDone = _ratchetTraceState.timerId == null;
            const nextSeq = _buildRatchetTraceSequence(r);
            _ratchetTraceState.points = nextSeq;
            if (wasDone) {
                _ratchetTraceState.visibleSegs = Math.max(0, nextSeq.length - 1);
            } else {
                _ratchetTraceState.visibleSegs = Math.min(_ratchetTraceState.visibleSegs, Math.max(0, nextSeq.length - 1));
            }
        }
    }
    renderAnalyzeRatchetModal();
}

function setRatchetZoomMode(zoomName) {
    _ratchetZoomMode = ['focus', 'z25', 'z50', 'full'].includes(zoomName) ? zoomName : 'focus';
    _ratchetCustomViewport = null;
    if (!document.getElementById('ratchetScatterSvgWrap')) {
        renderAnalyzeRatchetModal();
        return;
    }
    _rerenderRatchetScatterOnly();
}

function toggleRatchetCloud() {
    _ratchetShowCloud = !_ratchetShowCloud;
    renderAnalyzeRatchetModal();
}

function setRatchetSourceFilter(srcKey) {
    _ratchetSourceFilter = String(srcKey || 'all');
    renderAnalyzeRatchetModal();
}

function openFindBestFromRatchet(rowIdx) {
    if (!FINDBEST_ENABLED || !latestAnalyzeRatchet || !Array.isArray(latestAnalyzeRatchet.rows)) return;
    const r = latestAnalyzeRatchet.rows[rowIdx];
    if (!r || r.source_kind !== 'executed_trade') return;
    const item = {
        _is_open: false,
        trade_id: r.trade_id,
        contract: r.contract,
        underlying: r.underlying,
        purchased_at_utc: r.buy_utc,
        sold_at_utc: r.sell_utc,
        entry_price: r.entry_price,
        exit_price: r.actual_exit_price,
        qty: r.qty,
    };
    _findBestLastItem = item;
    const badge = document.getElementById('findBestContractBadge');
    if (badge) badge.textContent = item.contract || '--';
    const modal = document.getElementById('findBestModal');
    if (modal) modal.classList.remove('hidden');
    fetchFindBestAnalysis(item);
}

function copyAnalyzeDayIniSnippet() {
    const txt = (latestAnalyzeDay && latestAnalyzeDay.changed_ini_snippet) || '';
    if (!txt) return;
    const btn = document.getElementById('btnCopyAnalyzeDayIni');
    if (navigator.clipboard && navigator.clipboard.writeText) {
        navigator.clipboard.writeText(txt).then(() => {
            if (btn) {
                const prev = btn.textContent;
                btn.textContent = 'Copied!';
                setTimeout(() => { btn.textContent = prev; }, 1600);
            }
        }).catch(() => {});
    }
}

function openFindBestFromAnalyzeDay(tradeIdx) {
    if (!FINDBEST_ENABLED || !latestAnalyzeDay || !Array.isArray(latestAnalyzeDay.trades)) return;
    const tr = latestAnalyzeDay.trades[tradeIdx];
    if (!tr) return;
    const item = {
        _is_open: false,
        trade_id: tr.trade_id,
        contract: tr.contract,
        underlying: tr.underlying,
        purchased_at_utc: tr.buy_utc,
        sold_at_utc: tr.sell_utc,
        entry_price: tr.entry_price,
        exit_price: tr.actual_exit_price,
        qty: tr.qty,
    };
    _findBestLastItem = item;
    const badge = document.getElementById('findBestContractBadge');
    if (badge) badge.textContent = item.contract || '--';
    const modal = document.getElementById('findBestModal');
    if (modal) modal.classList.remove('hidden');
    fetchFindBestAnalysis(item);
}

function renderAnalyzeDayModal() {
    const pane = document.getElementById('analyzeDayPane');
    const badge = document.getElementById('analyzeDayDateBadge');
    const sub = document.getElementById('analyzeDaySubtitle');
    if (!pane || !latestAnalyzeDay) return;

    const d = latestAnalyzeDay;
    const trades = Array.isArray(d.trades) ? d.trades : [];
    const dailyBreakdown = Array.isArray(d.daily_breakdown) ? d.daily_breakdown : [];
    const sum = d.summary || {};
    const changed = Array.isArray(d.changed_parms) ? d.changed_parms : [];
    const fromDate = d.from_date || d.date || '--';
    const toDate = d.to_date || d.date || '--';
    const isRange = Boolean(d.is_range || (fromDate !== toDate));
    const scopeLabel = isRange ? `${fromDate} → ${toDate}` : fromDate;
    const daysCount = Number(sum.trading_days_count || dailyBreakdown.length || (trades.length > 0 ? 1 : 0));

    if (badge) {
        badge.textContent = isRange
            ? `${scopeLabel} · ${trades.length} trade${trades.length === 1 ? '' : 's'} · ${daysCount} day${daysCount === 1 ? '' : 's'}`
            : `${scopeLabel} · ${trades.length} trade${trades.length === 1 ? '' : 's'}`;
    }
    if (sub) {
        sub.textContent = isRange
            ? `All fully executed trades (opened & closed within ${fromDate} to ${toDate} ${d.market_tz || 'US/Eastern'}) · Combined Find Best optimization across ${trades.length} contract${trades.length === 1 ? '' : 's'}.`
            : `Fully executed round-trip trades (opened & closed on ${fromDate} ${d.market_tz || 'US/Eastern'}) · Combined Find Best optimization across ${trades.length} contract${trades.length === 1 ? '' : 's'}.`;
    }

    if (trades.length === 0) {
        pane.innerHTML = `
            <div class="rounded-xl bg-slate-950/70 border border-slate-800 p-8 text-center mono space-y-2">
                <div class="text-sm font-bold text-slate-200">No Fully Executed Trades Found for ${escSvg(scopeLabel)}</div>
                <div class="text-xs text-slate-400">Analyze Day includes closed contracts whose open (buy) and close (sell) both occurred within the selected date range (${escSvg(d.market_tz || 'US/Eastern')}).</div>
                <div class="text-[11px] text-amber-300 pt-1">Adjust the From / To dates or click a range preset (<strong class="text-slate-200">Last 7d</strong>, <strong class="text-slate-200">Last 30d</strong>, <strong class="text-slate-200">All Trades</strong>) or a trading-day chip above.</div>
            </div>
        `;
        return;
    }

    const fmtDol = (v) => v == null ? '--' : `${v >= 0 ? '+' : '-'}$${Math.abs(Number(v)).toFixed(2)}`;
    const fmtPct = (v) => v == null ? '--' : `${v >= 0 ? '+' : ''}${Number(v).toFixed(2)}%`;
    const valCls = (v) => v == null ? 'text-slate-300' : (Number(v) > 0 ? 'text-emerald-400' : (Number(v) < 0 ? 'text-rose-400' : 'text-slate-200'));
    const fmtVal = (v) => {
        if (typeof v === 'boolean') return v ? 'true' : 'false';
        return String(v);
    };
    const fmtTimeShort = (iso, includeDate) => {
        if (!iso) return '--';
        try {
            const dt = new Date(iso);
            const tPart = dt.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', hour12: false });
            if (!includeDate) return tPart;
            const mm = String(dt.getMonth() + 1).padStart(2, '0');
            const dd = String(dt.getDate()).padStart(2, '0');
            return `${mm}/${dd} ${tPart}`;
        } catch (_) {
            return includeDate ? String(iso).slice(5, 16).replace('T', ' ') : String(iso).slice(11, 16);
        }
    };

    const actDol = Number(sum.actual_pnl_dollars || 0);
    const simDol = Number(sum.simulated_pnl_dollars || 0);
    const impDol = Number(sum.pnl_improvement_dollars || 0);
    const impPctPts = sum.pnl_improvement_pct_points;
    const peakDol = sum.theoretical_peak_pnl_dollars;
    const multiDayCount = Number(sum.multiday_trade_count || 0);

    const aCfg = d.analysis_config || {};
    const gfList = Array.isArray(d.group_feedback) ? d.group_feedback : [];
    const eoBench = d.exits_only_benchmark || null;
    const mfeDiag = d.mfe_diagnostic || null;

    const minKeepCount = Number(aCfg.min_kept_count || 0);
    const minKeepPctVal = aCfg.min_kept_pct != null ? Number(aCfg.min_kept_pct) : _analyzeDayMinKeptPct;
    const objName = _analyzeDayObjLabel(aCfg.objective || _analyzeDayObjective);
    const selParmCnt = Number(aCfg.selected_count != null ? aCfg.selected_count : _getAnalyzeDayActiveSet().size);
    const totParmCnt = Number(aCfg.total_count || _getAllAnalyzeDayParmKeys().length);
    const simKeptCnt = Number(sum.simulated_kept_count != null ? sum.simulated_kept_count : trades.length);
    const simSkipCnt = Number(sum.simulated_skipped_count || 0);

    const groupChipsHtml = gfList.map(g => {
        if (!g.enabled) {
            return `<span class="px-2 py-0.5 rounded bg-slate-900/70 border border-slate-800 text-slate-500 text-[10px]" title="${escSvg(g.label)}: Locked at baseline (${escSvg(g.readiness)})">🔒 ${escSvg(g.short_label)} (0/${g.total_count})</span>`;
        }
        const chipCls = g.solo_improved
            ? 'bg-emerald-950/35 border-emerald-500/45 text-emerald-200'
            : 'bg-cyan-950/25 border-cyan-500/35 text-cyan-200';
        const deltaTxt = g.solo_improved
            ? ` Solo ${fmtDol(g.solo_delta_vs_actual_dollars)}`
            : ' Tied';
        return `<span class="px-2 py-0.5 rounded border text-[10px] ${chipCls}" title="${escSvg(g.label)} (${g.selected_count}/${g.total_count} selected) · ${escSvg(g.readiness)} · Solo result: ${fmtDol(g.solo_pnl_dollars)} (${g.solo_kept_count}/${trades.length} kept)">${g.solo_improved ? '✓' : '●'} ${escSvg(g.short_label)} (${g.selected_count}/${g.total_count})${g.synth_changed_count > 0 ? ` · <strong class="text-amber-300">${g.synth_changed_count} chg</strong>` : ''}<span class="opacity-75">${escSvg(deltaTxt)}</span></span>`;
    }).join('');

    const selectionSummaryCardHtml = `
        <div class="rounded-xl bg-slate-950/75 border border-cyan-500/30 p-3.5 mono space-y-2.5">
            <div class="flex flex-wrap items-center justify-between gap-2">
                <div class="flex flex-wrap items-center gap-2 text-[11px]">
                    <span class="font-bold uppercase tracking-wider text-cyan-300">Parameter Selection &amp; Attribution Feedback</span>
                    <span class="px-2 py-0.5 rounded bg-slate-900 border border-slate-700 text-slate-200 text-[10px]">${selParmCnt}/${totParmCnt} Parms Active</span>
                    <span class="px-2 py-0.5 rounded bg-slate-900 border border-slate-700 text-slate-200 text-[10px]">Min Keep: &ge;${minKeepPctVal}% (${minKeepCount}/${trades.length})</span>
                    <span class="px-2 py-0.5 rounded bg-slate-900 border border-slate-700 text-amber-200 text-[10px]">Obj: ${escSvg(objName)}</span>
                </div>
                <button type="button" onclick="openAnalyzeDayParmsPopup()" class="px-2.5 py-1 rounded bg-cyan-500/15 hover:bg-cyan-500/30 text-cyan-200 border border-cyan-500/40 text-[10.5px] font-semibold transition cursor-pointer">&#9881; Edit Parameters &amp; Guardrails</button>
            </div>
            <div class="flex flex-wrap items-center gap-1.5">${groupChipsHtml}</div>
            ${mfeDiag ? `
                <div class="grid grid-cols-1 md:grid-cols-3 gap-2 pt-1.5 border-t border-slate-800/80 text-[10.5px]">
                    <div class="rounded-lg bg-slate-900/70 border border-slate-800 px-3 py-2">
                        <div class="text-[9.5px] uppercase text-emerald-300 font-bold">Green-Peak Giveback (Exit Opportunity)</div>
                        <div class="text-slate-200 mt-0.5"><strong>${Number(mfeDiag.green_peak_giveback_count || 0)}</strong>/${trades.length} trades peaked &ge;+2% then gave back <strong class="text-amber-300">${fmtDol(mfeDiag.green_peak_giveback_dollars)}</strong></div>
                        <div class="text-[9.5px] text-slate-400">Targeted by Static Exits, Ratchet &amp; Breakeven</div>
                    </div>
                    <div class="rounded-lg bg-slate-900/70 border border-slate-800 px-3 py-2">
                        <div class="text-[9.5px] uppercase text-rose-300 font-bold">Never-Green Entries (Filter / Stop Opportunity)</div>
                        <div class="text-slate-200 mt-0.5"><strong>${Number(mfeDiag.never_green_count || 0)}</strong>/${trades.length} trades never cleared +2% (<strong class="text-rose-300">${fmtDol(mfeDiag.never_green_loss_dollars)}</strong>)</div>
                        <div class="text-[9.5px] text-slate-400">Targeted by Entry Gates, Time Window &amp; Stop-Loss</div>
                    </div>
                    <div class="rounded-lg bg-slate-900/70 border border-slate-800 px-3 py-2">
                        <div class="text-[9.5px] uppercase text-cyan-300 font-bold">Exits-Only Benchmark (0 Skips · ${eoBench ? eoBench.kept_count : trades.length}/${trades.length} Kept)</div>
                        <div class="text-slate-200 mt-0.5">${eoBench ? `<strong class="${valCls(eoBench.pnl_dollars)}">${fmtDol(eoBench.pnl_dollars)}</strong> (<span class="${valCls(eoBench.delta_dollars)}">${fmtDol(eoBench.delta_dollars)}</span> vs Actual · ${eoBench.wins}W/${eoBench.losses}L)` : '--'}</div>
                        <div class="text-[9.5px] text-slate-400">${eoBench && eoBench.improved ? `${eoBench.changed_count} exit parm${eoBench.changed_count === 1 ? '' : 's'} lifted all-trade P/L` : `Baseline replay: ${fmtDol(sum.baseline_original_parms_pnl_dollars)}`}</div>
                    </div>
                </div>
            ` : ''}
        </div>
    `;

    const kpiHtml = `
        <div class="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-3 mono">
            <div class="rounded-xl bg-slate-950/70 border border-slate-800 p-3.5">
                <div class="text-[10px] uppercase text-slate-400 font-bold">Actual Combined P/L</div>
                <div class="text-2xl font-extrabold mt-1 ${valCls(actDol)}">${fmtDol(actDol)}</div>
                <div class="text-[11px] mt-0.5 flex items-center justify-between text-slate-400">
                    <span class="${valCls(sum.actual_pnl_pct)} font-semibold">${fmtPct(sum.actual_pnl_pct)}</span>
                    <span>${sum.actual_wins || 0}W / ${sum.actual_losses || 0}L (${Number(sum.actual_win_rate_pct || 0).toFixed(0)}%)</span>
                </div>
            </div>
            <div class="rounded-xl bg-slate-950/70 border border-amber-500/40 p-3.5">
                <div class="text-[10px] uppercase text-amber-300 font-bold">With Synthesized parms.ini</div>
                <div class="text-2xl font-extrabold mt-1 ${valCls(simDol)}">${fmtDol(simDol)}</div>
                <div class="text-[11px] mt-0.5 flex items-center justify-between text-slate-400">
                    <span class="${valCls(sum.simulated_pnl_pct)} font-semibold">${fmtPct(sum.simulated_pnl_pct)}</span>
                    <span>${simKeptCnt}/${trades.length} kept (${sum.simulated_wins || 0}W/${sum.simulated_losses || 0}L${simSkipCnt > 0 ? `, ${simSkipCnt} skip` : ''})</span>
                </div>
            </div>
            <div class="rounded-xl bg-slate-950/70 border ${impDol > 0 ? 'border-emerald-500/40' : 'border-slate-800'} p-3.5">
                <div class="text-[10px] uppercase text-slate-400 font-bold">Net P/L Delta vs Actual</div>
                <div class="text-2xl font-extrabold mt-1 ${valCls(impDol)}">${fmtDol(impDol)}</div>
                <div class="text-[11px] mt-0.5 flex items-center justify-between text-slate-400">
                    <span class="${valCls(impPctPts)} font-semibold">${impPctPts != null ? (impPctPts >= 0 ? '+' : '') + Number(impPctPts).toFixed(2) + ' pts' : '--'}</span>
                    <span title="Sum of per-contract Find Best peaks (hindsight ceiling)">Peak: ${fmtDol(peakDol)}</span>
                </div>
            </div>
            <div class="rounded-xl bg-slate-950/70 border border-slate-800 p-3.5">
                <div class="text-[10px] uppercase text-slate-400 font-bold">${isRange ? 'Range Scope &amp; Changes' : 'Day Scope &amp; Changes'}</div>
                <div class="text-2xl font-extrabold mt-1 text-white">${trades.length} <span class="text-sm font-semibold text-slate-400">contract${trades.length === 1 ? '' : 's'}${isRange ? ` · ${daysCount}d` : ''}</span></div>
                <div class="text-[11px] mt-0.5 flex items-center justify-between text-slate-400">
                    <span>Cost: $${Number(sum.total_cost_basis || 0).toFixed(0)}${multiDayCount > 0 ? ` · ${multiDayCount} overnight` : ''}</span>
                    <span class="text-amber-300 font-semibold">${changed.length} parm${changed.length === 1 ? '' : 's'} changed</span>
                </div>
            </div>
        </div>
    `;

    const cov = d.parms_snapshot_coverage || {};
    const covRecorded = Number(cov.recorded_count || 0);
    const covTotal = Number(cov.total_count || trades.length);
    const covStatus = String(cov.status || (covRecorded >= covTotal && covTotal > 0 ? 'all_recorded' : (covRecorded > 0 ? 'partial_recorded' : 'none_recorded')));
    const refLabel = covStatus === 'all_recorded' ? 'Recorded @ Trade' : 'Current parms.ini';
    const noImp = Boolean(sum.no_improvement_over_actual);
    const scopePhrase = isRange ? `in ${escSvg(scopeLabel)}` : `on ${escSvg(scopeLabel)}`;

    const covIds = Array.isArray(cov.snapshot_ids) ? cov.snapshot_ids : [];
    const covIdNote = covIds.length > 0
        ? ` <span class="text-emerald-300/90">(${covIds.map(id => '#' + escSvg(String(id).slice(0, 8))).join(', ')} in <code>logs/parms_snapshots/</code>)</span>`
        : '';

    const provenanceBannerHtml = covStatus === 'all_recorded'
        ? `
            <div class="rounded-xl bg-emerald-950/20 border border-emerald-500/30 px-3.5 py-2 mono text-[11px] text-emerald-200 flex flex-wrap items-center justify-between gap-2">
                <span><strong>Exact Trade Parms Recorded:</strong> All ${covTotal} trade${covTotal === 1 ? '' : 's'} ${scopePhrase} include the redacted full <code class="text-emerald-300">lib/parms.ini</code> snapshot captured at execution time.${covIdNote}</span>
            </div>
        `
        : `
            <div class="rounded-xl bg-amber-950/25 border border-amber-500/35 px-3.5 py-2 mono text-[11px] text-amber-200/95">
                <strong>Historical Parms Notice:</strong> ${covRecorded === 0 ? `None of the ${covTotal} trade${covTotal === 1 ? '' : 's'} ${scopePhrase} recorded a <code class="text-amber-300">parms.ini</code> snapshot at trade time (pre-v0.1.33)` : `Only ${covRecorded} of ${covTotal} trades ${scopePhrase} recorded a <code class="text-amber-300">parms.ini</code> snapshot`}. Baseline diff is compared against your <strong>current</strong> <code class="text-amber-300">lib/parms.ini</code>; changes are only recommended if they strictly beat Actual Combined P/L (${fmtDol(actDol)}).
            </div>
        `;

    let parmsHtml = '';
    if (changed.length === 0) {
        const baseReplayDiffers = sum.baseline_original_parms_pnl_dollars != null && Math.abs(Number(sum.baseline_original_parms_pnl_dollars) - actDol) > 0.01;
        const noChangeDetail = selParmCnt === 0
            ? 'Zero parameters were selected for tuning — replaying Recorded/Current baseline settings unchanged.'
            : (noImp
                ? `No valid combination across your <strong class="text-cyan-200">${selParmCnt}/${totParmCnt} selected parameters</strong> (keeping &ge;${minKeepCount}/${trades.length} trades) beat Actual Combined P/L (${fmtDol(actDol)}) ${scopePhrase}.`
                : `Your ${escSvg(refLabel)} settings already achieved the highest P/L across the selected parameter scope.`);
        const replayNote = baseReplayDiffers
            ? `<div class="text-slate-400 text-[10.5px] mt-1">Baseline deterministic replay yields <strong class="text-slate-200">${fmtDol(sum.baseline_original_parms_pnl_dollars)}</strong> vs Actual ${fmtDol(actDol)}${minKeepCount > 0 && actDol < 0 ? ' · Lowering <strong>Min Keep %</strong> or inspecting solo groups below shows which filters/exits isolate the losers.' : '.'}</div>`
            : '';
        parmsHtml = `
            <div class="rounded-xl bg-emerald-950/25 border border-emerald-500/35 p-4 mono text-xs flex flex-wrap items-center justify-between gap-3">
                <div>
                    <div class="font-bold text-emerald-300">No lib/parms.ini Changes Recommended</div>
                    <div class="text-slate-300 text-[11px] mt-0.5">${noChangeDetail}</div>
                    ${replayNote}
                </div>
                <button type="button" onclick="openAnalyzeDayParmsPopup()" class="px-3 py-1.5 rounded bg-cyan-500/15 hover:bg-cyan-500/30 text-cyan-200 border border-cyan-500/40 text-[11px] font-semibold transition cursor-pointer shrink-0">Adjust Parameters &amp; Min Keep % &rarr;</button>
            </div>
        `;
    } else {
        const parmRows = changed.map(c => {
            const marg = c.marginal_delta_dollars != null ? Number(c.marginal_delta_dollars) : null;
            const trAff = c.trades_affected != null ? Number(c.trades_affected) : null;
            return `
            <tr class="border-b border-slate-800/60 hover:bg-slate-900/60">
                <td class="px-3 py-2 text-indigo-300 font-semibold whitespace-nowrap">[${escSvg(c.section)}]</td>
                <td class="px-3 py-2 text-white font-bold whitespace-nowrap">${escSvg(c.key)}</td>
                <td class="px-3 py-2 text-right text-slate-400 line-through whitespace-nowrap">${escSvg(fmtVal(c.original))}</td>
                <td class="px-3 py-2 text-right text-amber-300 font-extrabold whitespace-nowrap">${escSvg(fmtVal(c.recommended))}</td>
                <td class="px-3 py-2 text-right text-cyan-200 whitespace-nowrap">${trAff != null ? `${trAff} tr` : '--'}</td>
                <td class="px-3 py-2 text-right font-bold ${valCls(marg)} whitespace-nowrap" title="Leave-one-out P/L contribution of this single parameter">${marg != null ? fmtDol(marg) : '--'}</td>
                <td class="px-3 py-2 text-slate-400 text-[10.5px]">${escSvg(c.reason || '')}</td>
            </tr>
        `;
        }).join('');
        parmsHtml = `
            <div class="grid grid-cols-1 lg:grid-cols-12 gap-3 mono">
                <div class="lg:col-span-8 rounded-xl bg-slate-950/70 border border-amber-500/35 overflow-hidden">
                    <div class="px-3.5 py-2.5 bg-slate-950 border-b border-slate-800 flex items-center justify-between gap-2">
                        <span class="text-[11px] font-bold uppercase tracking-wider text-amber-300">Synthesized lib/parms.ini Updates (${changed.length} Changed From ${escSvg(refLabel)})</span>
                        <span class="text-[10px] text-slate-400">Trades &amp; leave-one-out Marginal &Delta; shown</span>
                    </div>
                    <div class="overflow-x-auto">
                        <table class="w-full text-left border-collapse text-[11px]">
                            <thead class="bg-slate-950/80 text-[9.5px] uppercase text-slate-400 border-b border-slate-800">
                                <tr>
                                    <th class="px-3 py-2">Section</th>
                                    <th class="px-3 py-2">Parameter</th>
                                    <th class="px-3 py-2 text-right">${escSvg(refLabel)}</th>
                                    <th class="px-3 py-2 text-right">Recommended</th>
                                    <th class="px-3 py-2 text-right">Impacted</th>
                                    <th class="px-3 py-2 text-right">Marginal &Delta;</th>
                                    <th class="px-3 py-2">Description</th>
                                </tr>
                            </thead>
                            <tbody>${parmRows}</tbody>
                        </table>
                    </div>
                </div>
                <div class="lg:col-span-4 rounded-xl bg-slate-950/80 border border-slate-800 flex flex-col overflow-hidden">
                    <div class="px-3.5 py-2.5 bg-slate-950 border-b border-slate-800 flex items-center justify-between gap-2">
                        <span class="text-[10.5px] font-bold uppercase text-slate-300">lib/parms.ini Diff Snippet</span>
                        <button id="btnCopyAnalyzeDayIni" type="button" onclick="copyAnalyzeDayIniSnippet()" class="px-2 py-0.5 rounded bg-cyan-500/15 hover:bg-cyan-500/30 text-cyan-300 border border-cyan-500/35 text-[10px] font-semibold mono transition whitespace-nowrap cursor-pointer">Copy INI</button>
                    </div>
                    <pre class="p-3 text-[11px] text-emerald-300 overflow-x-auto flex-1 leading-relaxed whitespace-pre">${escSvg(d.changed_ini_snippet || '')}</pre>
                </div>
            </div>
        `;
    }

    let groupFeedbackTableHtml = '';
    if (gfList.length > 0) {
        const gfRows = gfList.map(g => {
            const stBadge = !g.enabled
                ? '<span class="px-1.5 py-0.5 rounded bg-slate-800 text-slate-400 border border-slate-700 text-[9.5px]">LOCKED</span>'
                : (g.solo_improved
                    ? '<span class="px-1.5 py-0.5 rounded bg-emerald-500/20 text-emerald-300 border border-emerald-500/40 text-[9.5px] font-bold">IMPROVED SOLO</span>'
                    : '<span class="px-1.5 py-0.5 rounded bg-slate-800 text-cyan-200 border border-slate-700 text-[9.5px]">TIED BASELINE</span>');
            const soloMoves = Array.isArray(g.solo_changed_keys) && g.solo_changed_keys.length > 0
                ? escSvg(g.solo_changed_keys.join(', '))
                : (g.enabled ? '<span class="text-slate-500">No solo lift over baseline</span>' : '<span class="text-slate-500">Excluded from optimization</span>');
            return `
                <tr class="border-b border-slate-800/50 hover:bg-slate-900/60">
                    <td class="px-3 py-1.5 font-bold text-white whitespace-nowrap">${escSvg(g.label)} <span class="text-[10px] text-slate-400 font-normal">(${g.selected_count}/${g.total_count})</span></td>
                    <td class="px-3 py-1.5 whitespace-nowrap">${stBadge}</td>
                    <td class="px-3 py-1.5 text-slate-400 text-[10px] whitespace-nowrap">${escSvg(g.readiness || '--')}</td>
                    <td class="px-3 py-1.5 text-right font-semibold ${valCls(g.solo_pnl_dollars)} whitespace-nowrap">${fmtDol(g.solo_pnl_dollars)} <span class="text-[10px] text-slate-400">(${g.solo_kept_count}/${trades.length})</span></td>
                    <td class="px-3 py-1.5 text-right font-bold ${valCls(g.solo_delta_vs_actual_dollars)} whitespace-nowrap">${fmtDol(g.solo_delta_vs_actual_dollars)}</td>
                    <td class="px-3 py-1.5 text-[10px] text-amber-200/90">${soloMoves}${g.synth_changed_count > 0 ? ` <span class="ml-1 px-1 py-0.5 rounded bg-amber-500/20 text-amber-200 border border-amber-500/40 text-[9px] font-bold">${g.synth_changed_count} in Final</span>` : ''}</td>
                </tr>
            `;
        }).join('');
        groupFeedbackTableHtml = `
            <div class="rounded-xl bg-slate-950/60 border border-slate-800 overflow-hidden mono text-[11px]">
                <div class="px-3.5 py-2 bg-slate-950 border-b border-slate-800 flex flex-wrap items-center justify-between gap-2">
                    <span class="text-[10.5px] font-bold uppercase text-cyan-300">Parameter Group Impact Breakdown (Solo-Group Attribution &amp; Telemetry Readiness)</span>
                    <span class="text-[10px] text-slate-500">Tests each selected group isolated by itself against Actual Combined P/L (${fmtDol(actDol)})</span>
                </div>
                <div class="overflow-x-auto">
                    <table class="w-full text-left border-collapse">
                        <thead class="bg-slate-950/80 text-[9.5px] uppercase text-slate-400 border-b border-slate-800">
                            <tr>
                                <th class="px-3 py-1.5">Parameter Group</th>
                                <th class="px-3 py-1.5">Solo Status</th>
                                <th class="px-3 py-1.5">Telemetry Readiness</th>
                                <th class="px-3 py-1.5 text-right">Solo P/L (Kept)</th>
                                <th class="px-3 py-1.5 text-right">Solo &Delta; vs Actual</th>
                                <th class="px-3 py-1.5">Top Solo Parameters / Contribution</th>
                            </tr>
                        </thead>
                        <tbody>${gfRows}</tbody>
                    </table>
                </div>
            </div>
        `;
    }

    let dailyBreakdownHtml = '';
    if (isRange && dailyBreakdown.length > 1) {
        const dayRows = dailyBreakdown.map(day => {
            const cnt = Number(day.trade_count || 0);
            const actW = Number(day.actual_wins || 0);
            const simW = Number(day.simulated_wins || 0);
            return `
                <tr class="border-b border-slate-800/50 hover:bg-slate-900/60">
                    <td class="px-3 py-1.5 whitespace-nowrap">
                        <button type="button" onclick="selectAnalyzeDayDate('${escSvg(day.date)}')" class="text-cyan-300 hover:text-amber-300 font-bold underline decoration-slate-700 hover:decoration-amber-400 transition" title="Drill into ${escSvg(day.date)}">${escSvg(day.date)}</button>
                    </td>
                    <td class="px-3 py-1.5 text-right text-slate-300 whitespace-nowrap">${cnt}</td>
                    <td class="px-3 py-1.5 text-right text-slate-400 whitespace-nowrap">$${Number(day.cost_basis || 0).toFixed(0)}</td>
                    <td class="px-3 py-1.5 text-right font-semibold ${valCls(day.actual_pnl_dollars)} whitespace-nowrap">${fmtDol(day.actual_pnl_dollars)} <span class="text-[10px] text-slate-400">(${actW}W/${cnt - actW}L)</span></td>
                    <td class="px-3 py-1.5 text-right font-bold ${valCls(day.simulated_pnl_dollars)} whitespace-nowrap">${fmtDol(day.simulated_pnl_dollars)} <span class="text-[10px] text-slate-400">(${simW}W/${cnt - simW}L)</span></td>
                    <td class="px-3 py-1.5 text-right font-extrabold ${valCls(day.delta_dollars)} whitespace-nowrap">${fmtDol(day.delta_dollars)}</td>
                </tr>
            `;
        }).join('');
        dailyBreakdownHtml = `
            <div class="rounded-xl bg-slate-950/60 border border-slate-800 overflow-hidden mono text-[11px]">
                <div class="px-3.5 py-2 bg-slate-950 border-b border-slate-800 flex flex-wrap items-center justify-between gap-2">
                    <span class="text-[10.5px] font-bold uppercase text-slate-300">Daily P/L Summary Across Range (${dailyBreakdown.length} Trading Days)</span>
                    <span class="text-[10px] text-slate-500">Grouped by trade close date (${escSvg(d.market_tz || 'US/Eastern')}) · Click any date to drill in</span>
                </div>
                <div class="overflow-x-auto max-h-56 overflow-y-auto">
                    <table class="w-full text-left border-collapse">
                        <thead class="bg-slate-950/90 text-[9.5px] uppercase text-slate-400 border-b border-slate-800 sticky top-0">
                            <tr>
                                <th class="px-3 py-1.5">Close Date</th>
                                <th class="px-3 py-1.5 text-right">Trades</th>
                                <th class="px-3 py-1.5 text-right">Cost</th>
                                <th class="px-3 py-1.5 text-right">Actual P/L</th>
                                <th class="px-3 py-1.5 text-right">Synthesized P/L</th>
                                <th class="px-3 py-1.5 text-right">Delta</th>
                            </tr>
                        </thead>
                        <tbody>${dayRows}</tbody>
                    </table>
                </div>
            </div>
        `;
    }

    const tradeRows = trades.map((t, idx) => {
        const showDate = isRange || Boolean(t.is_multiday);
        const isSkipped = Boolean(t.skipped_by_entry_filter || t.skipped_by_spread_filter);
        let trigBadge = '';
        if (t.simulated_trigger === 'filtered_nasdaq') {
            trigBadge = '<span class="px-1.5 py-0.5 rounded bg-sky-500/20 text-sky-300 border border-sky-500/40 text-[9.5px] font-bold">SKIPPED (NASDAQ)</span>';
        } else if (t.simulated_trigger === 'filtered_rsi_30d') {
            trigBadge = '<span class="px-1.5 py-0.5 rounded bg-violet-500/20 text-violet-300 border border-violet-500/40 text-[9.5px] font-bold">SKIPPED (30D RSI)</span>';
        } else if (t.simulated_trigger === 'filtered_window') {
            trigBadge = '<span class="px-1.5 py-0.5 rounded bg-cyan-500/20 text-cyan-300 border border-cyan-500/40 text-[9.5px] font-bold">SKIPPED (WINDOW)</span>';
        } else if (t.simulated_trigger === 'filtered_spread' || isSkipped) {
            trigBadge = '<span class="px-1.5 py-0.5 rounded bg-indigo-500/20 text-indigo-300 border border-indigo-500/40 text-[9.5px] font-bold">SKIPPED (SPREAD)</span>';
        } else if (t.simulated_trigger === 'dynamic_ratchet') {
            trigBadge = '<span class="px-1.5 py-0.5 rounded bg-emerald-500/20 text-emerald-300 border border-emerald-500/40 text-[9.5px] font-bold">dynamic_ratchet</span>';
        } else if (t.simulated_trigger === 'dynamic_breakeven') {
            trigBadge = '<span class="px-1.5 py-0.5 rounded bg-teal-500/20 text-teal-300 border border-teal-500/40 text-[9.5px] font-bold">dynamic_breakeven</span>';
        } else if (t.simulated_trigger === 'stagnant_exit') {
            trigBadge = '<span class="px-1.5 py-0.5 rounded bg-slate-700/70 text-slate-200 border border-slate-500/50 text-[9.5px] font-bold">stagnant_exit</span>';
        } else if (t.simulated_trigger === 'eod_flatten') {
            trigBadge = '<span class="px-1.5 py-0.5 rounded bg-sky-500/15 text-sky-200 border border-sky-500/40 text-[9.5px] font-bold">eod_flatten</span>';
        } else if (t.simulated_trigger === 'actual_close') {
            trigBadge = '<span class="px-1.5 py-0.5 rounded bg-slate-800 text-slate-400 border border-slate-700 text-[9.5px]">actual_close</span>';
        } else {
            trigBadge = `<span class="px-1.5 py-0.5 rounded bg-amber-500/15 text-amber-300 border border-amber-500/35 text-[9.5px] font-bold">${escSvg(t.simulated_trigger || '--')}</span>`;
        }
        const holdLabel = Number(t.hold_minutes || 0) >= 1440
            ? `${(Number(t.hold_minutes || 0) / 1440).toFixed(1)}d`
            : `${Number(t.hold_minutes || 0).toFixed(0)}m`;
        return `
            <tr class="border-b border-slate-800/50 hover:bg-slate-900/60">
                <td class="px-3 py-2 font-bold text-white whitespace-nowrap">${escSvg(t.contract)} <span class="text-[10px] font-normal text-slate-400">x${t.qty}</span></td>
                <td class="px-3 py-2 text-slate-300 whitespace-nowrap">${escSvg(fmtTimeShort(t.buy_utc, showDate))} &rarr; ${escSvg(fmtTimeShort(t.sell_utc, showDate))} <span class="text-slate-500">(${holdLabel})</span></td>
                <td class="px-3 py-2 text-right text-slate-300 whitespace-nowrap">$${Number(t.cost_basis || 0).toFixed(0)}</td>
                <td class="px-3 py-2 text-right font-semibold ${valCls(t.actual_pnl_dollars)} whitespace-nowrap">${fmtDol(t.actual_pnl_dollars)} <span class="text-[10px] opacity-80">(${fmtPct(t.actual_pnl_pct)})</span></td>
                <td class="px-3 py-2 text-right font-bold ${valCls(t.simulated_pnl_dollars)} whitespace-nowrap">${fmtDol(t.simulated_pnl_dollars)} <span class="text-[10px] opacity-80">(${fmtPct(t.simulated_pnl_pct)})</span></td>
                <td class="px-3 py-2 text-right font-extrabold ${valCls(t.delta_dollars)} whitespace-nowrap">${fmtDol(t.delta_dollars)}</td>
                <td class="px-3 py-2 whitespace-nowrap">${trigBadge}${t.simulated_exit_minutes != null && !isSkipped && t.simulated_trigger !== 'actual_close' ? ` <span class="text-[10px] text-slate-500">+${Number(t.simulated_exit_minutes).toFixed(0)}m</span>` : ''}</td>
                <td class="px-3 py-2 text-right text-emerald-300/90 whitespace-nowrap">${fmtDol(t.best_peak_pnl_dollars)}</td>
                ${FINDBEST_ENABLED ? `<td class="px-2.5 py-2 text-right whitespace-nowrap"><button type="button" onclick="openFindBestFromAnalyzeDay(${idx})" class="px-2 py-0.5 rounded bg-cyan-500/15 hover:bg-cyan-500/30 text-cyan-300 border border-cyan-500/35 text-[10px] font-semibold mono transition whitespace-nowrap cursor-pointer">Find Best &rarr;</button></td>` : ''}
            </tr>
        `;
    }).join('');

    const tel = d.telemetry_coverage || {};
    const telTot = Number(tel.total_trades || trades.length);
    const telNote = telTot > 0
        ? ` · Coverage: NASDAQ ${Number(tel.nasdaq_count || 0)}/${telTot}, 30D RSI ${Number(tel.rsi_30d_count || 0)}/${telTot}, Spread ${Number(tel.spread_count || 0)}/${telTot}, Smooth ${Number(tel.smooth_series_count || 0)}/${telTot}, ET Span ${tel.time_span_et || '--'}`
        : '';

    const tradesTableHtml = `
        <div class="rounded-xl bg-slate-950/60 border border-slate-800 overflow-hidden mono text-[11px]">
            <div class="px-3.5 py-2.5 bg-slate-950 border-b border-slate-800 flex flex-wrap items-center justify-between gap-2">
                <span class="text-[10.5px] font-bold uppercase text-slate-300">Per-Contract Actual vs. Synthesized Replay (${trades.length} ${isRange ? 'Trades in Range' : 'Same-Day Round-Trips'})</span>
                <span class="text-[10px] text-slate-500">Baseline replay w/ ${escSvg(refLabel)}: ${fmtDol(sum.baseline_original_parms_pnl_dollars)}${escSvg(telNote)}</span>
            </div>
            <div class="overflow-x-auto">
                <table class="w-full text-left border-collapse">
                    <thead class="bg-slate-950/80 text-[9.5px] uppercase text-slate-400 border-b border-slate-800">
                        <tr>
                            <th class="px-3 py-2">Contract</th>
                            <th class="px-3 py-2">Buy &rarr; Sell</th>
                            <th class="px-3 py-2 text-right">Cost</th>
                            <th class="px-3 py-2 text-right">Actual P/L</th>
                            <th class="px-3 py-2 text-right">Synthesized P/L</th>
                            <th class="px-3 py-2 text-right">Delta</th>
                            <th class="px-3 py-2">Simulated Trigger</th>
                            <th class="px-3 py-2 text-right">Peak</th>
                            ${FINDBEST_ENABLED ? '<th class="px-2.5 py-2 text-right">Inspect</th>' : ''}
                        </tr>
                    </thead>
                    <tbody>${tradeRows}</tbody>
                </table>
            </div>
        </div>
    `;

    pane.innerHTML = provenanceBannerHtml + selectionSummaryCardHtml + kpiHtml + parmsHtml + groupFeedbackTableHtml + dailyBreakdownHtml + tradesTableHtml;
}

function _spreadRatchetBadgeYs(items, minY, maxY, minGap) {
    if (!items || !items.length) return [];
    const sorted = items.map((it, idx) => ({ ...it, _origIdx: idx, boxY: it.lineY })).sort((a, b) => a.boxY - b.boxY);
    for (let i = 0; i < sorted.length; i++) {
        if (sorted[i].boxY < minY) sorted[i].boxY = minY;
        if (i > 0 && sorted[i].boxY < sorted[i - 1].boxY + minGap) {
            sorted[i].boxY = sorted[i - 1].boxY + minGap;
        }
    }
    const n = sorted.length;
    if (sorted[n - 1].boxY > maxY) {
        sorted[n - 1].boxY = maxY;
        for (let i = n - 2; i >= 0; i--) {
            if (sorted[i].boxY > sorted[i + 1].boxY - minGap) {
                sorted[i].boxY = sorted[i + 1].boxY - minGap;
            }
        }
        if (sorted[0].boxY < minY) {
            sorted[0].boxY = minY;
            for (let i = 1; i < n; i++) {
                if (sorted[i].boxY < sorted[i - 1].boxY + minGap) {
                    sorted[i].boxY = sorted[i - 1].boxY + minGap;
                }
            }
        }
    }
    return sorted;
}

function _ratchetScatterDiamond(cx, cy, r) {
    return `${cx.toFixed(1)},${(cy - r).toFixed(1)} ${(cx + r).toFixed(1)},${cy.toFixed(1)} ${cx.toFixed(1)},${(cy + r).toFixed(1)} ${(cx - r).toFixed(1)},${cy.toFixed(1)}`;
}

function _ratchetScatterStar(cx, cy, rOuter, rInner) {
    const pts = [];
    for (let i = 0; i < 10; i++) {
        const r = (i % 2 === 0) ? rOuter : rInner;
        const a = -Math.PI / 2 + (i * Math.PI) / 5;
        pts.push(`${(cx + r * Math.cos(a)).toFixed(1)},${(cy + r * Math.sin(a)).toFixed(1)}`);
    }
    return pts.join(' ');
}

function _ratchetQuantile(sortedArr, q) {
    if (!sortedArr || !sortedArr.length) return 0;
    const pos = Math.min(sortedArr.length - 1, Math.max(0, (sortedArr.length - 1) * q));
    const lo = Math.floor(pos);
    const hi = Math.ceil(pos);
    if (lo === hi) return sortedArr[lo];
    return sortedArr[lo] + (sortedArr[hi] - sortedArr[lo]) * (pos - lo);
}

function _getRatchetPointOutcome(p, isBaseMode) {
    const useBase = Boolean(isBaseMode && p && p.base_pnl_pct != null);
    const peakRaw = useBase
        ? (p.base_peak_pnl_pct != null ? p.base_peak_pnl_pct : p.peak_pnl_pct)
        : (p ? p.peak_pnl_pct : 0);
    const peakPct = Number((peakRaw != null && Number(peakRaw) !== 0)
        ? peakRaw
        : (p && p.max_mfe_pct != null ? p.max_mfe_pct : 0));
    return {
        peakPct,
        ddPct: Number(useBase ? (p.base_dd_at_exit_pct ?? p.dd_at_exit_pct ?? 0) : ((p && p.dd_at_exit_pct) || 0)),
        pnlPct: Number(useBase ? (p.base_pnl_pct ?? p.opt_pnl_pct ?? 0) : ((p && p.opt_pnl_pct) || 0)),
        pnlDollars: Number(useBase ? (p.base_pnl_dollars ?? p.opt_pnl_dollars ?? 0) : ((p && p.opt_pnl_dollars) || 0)),
        zone: useBase ? (p.base_zone || p.zone || 'held_safe') : ((p && p.zone) || 'held_safe'),
        triggerKind: useBase ? (p.base_trigger_kind || p.opt_trigger_kind || '--') : ((p && p.opt_trigger_kind) || '--'),
        tierLabel: useBase ? p.base_triggered_tier_label : (p && p.opt_triggered_tier_label),
        volSigma: useBase ? (p.base_vol_sigma_pct ?? p.vol_sigma_pct) : (p && p.vol_sigma_pct),
        adaptMult: useBase ? (p.base_adapt_mult ?? p.adapt_mult) : (p && p.adapt_mult),
    };
}

function _pickRatchetGridStep(span) {
    const steps = [0.25, 0.5, 1, 2, 2.5, 5, 10, 20, 25, 50, 100];
    for (let i = 0; i < steps.length; i++) {
        if (span / steps[i] <= 9.5) return steps[i];
    }
    return 100;
}

function _formatRatchetTick(v, showPlus) {
    const clean = Math.abs(v) < 1e-6 ? 0 : Number(v.toFixed(2));
    return `${showPlus && clean > 0 ? '+' : ''}${clean}%`;
}

function _clampRatchetCustomViewport(v, meta) {
    const minSpanX = Number((meta && meta.minSpanX) || 1.0);
    const minSpanY = Number((meta && meta.minSpanY) || 2.0);
    const panMinX = Number.isFinite(Number(meta && meta.panMinX)) ? Number(meta.panMinX) : -30;
    const panMaxX = Number.isFinite(Number(meta && meta.panMaxX)) ? Number(meta.panMaxX) : 120;
    const panMinY = Number.isFinite(Number(meta && meta.panMinY)) ? Number(meta.panMinY) : -60;
    const panMaxY = Number.isFinite(Number(meta && meta.panMaxY)) ? Number(meta.panMaxY) : 200;

    let minX = Number(v.minX);
    let maxX = Number(v.maxX);
    let minY = Number(v.minY);
    let maxY = Number(v.maxY);

    const xSpan = Math.min(panMaxX - panMinX, Math.max(minSpanX, maxX - minX));
    const ySpan = Math.min(panMaxY - panMinY, Math.max(minSpanY, maxY - minY));

    if (minX < panMinX) {
        minX = panMinX;
        maxX = minX + xSpan;
    }
    if (maxX > panMaxX) {
        maxX = panMaxX;
        minX = maxX - xSpan;
    }
    if (minY < panMinY) {
        minY = panMinY;
        maxY = minY + ySpan;
    }
    if (maxY > panMaxY) {
        maxY = panMaxY;
        minY = maxY - ySpan;
    }

    return {
        view: _ratchetScatterView,
        minX,
        maxX: Math.max(minX + minSpanX, maxX),
        minY,
        maxY: Math.max(minY + minSpanY, maxY),
    };
}

function _computeRatchetScatterViewMeta(d) {
    const scatter = (d && d.scatter) || {};
    const bounds = scatter.boundaries || {};
    const optSteps = Array.isArray(bounds.optimal_steps) ? bounds.optimal_steps : [];
    const baseSteps = Array.isArray(bounds.baseline_steps) ? bounds.baseline_steps : [];
    const isBaseMode = _ratchetParmsView === 'baseline';
    const activeSteps = isBaseMode ? baseSteps : optSteps;
    const compSteps = isBaseMode ? optSteps : baseSteps;
    const allPts = Array.isArray(scatter.points) ? scatter.points : [];
    const cloudAll = (isBaseMode && Array.isArray(scatter.base_sample_cloud))
        ? scatter.base_sample_cloud
        : (Array.isArray(scatter.sample_cloud) ? scatter.sample_cloud : []);

    const matchesSource = (p) => {
        if (_ratchetSourceFilter === 'all') return true;
        if (_ratchetSourceFilter === 'contract_data') {
            return p.source_kind === 'open_position' || p.source_kind === 'tracked_price_cache' || p.source_kind === 'optionchain_contract';
        }
        return p.source_kind === _ratchetSourceFilter;
    };
    const enabledTrajIds = new Set();
    const enabledPairKeys = new Set();
    const pts = allPts.filter((p) => {
        if (!matchesSource(p)) return false;
        if (_ratchetHiddenIndices.has(Number(p.index))) return false;
        if (p.id != null) enabledTrajIds.add(String(p.id));
        enabledPairKeys.add(`${p.source_kind || ''}::${p.contract || ''}`);
        return true;
    });
    const cloud = _ratchetShowCloud
        ? cloudAll.filter((c) => {
            if (!matchesSource(c)) return false;
            if (c.traj_id != null) return enabledTrajIds.has(String(c.traj_id));
            return enabledPairKeys.has(`${c.source_kind || ''}::${c.contract || ''}`);
        })
        : [];
    const viewName = ['dd_boundary', 'pnl_envelope', 'trade_bars'].includes(_ratchetScatterView)
        ? _ratchetScatterView
        : 'dd_boundary';
    const isDropFloor = viewName === 'dd_boundary';
    const isEnvelope = viewName === 'pnl_envelope';
    const isTradeBars = viewName === 'trade_bars';

    const ptOut = (p) => _getRatchetPointOutcome(p, isBaseMode);
    const ptPeak = (p) => ptOut(p).peakPct;
    const ptFullPeak = (p) => {
        const outPeak = ptPeak(p);
        const mfe = p.max_mfe_pct != null ? Number(p.max_mfe_pct) : outPeak;
        return Number.isFinite(mfe) ? Math.max(outPeak, mfe) : outPeak;
    };

    const barOrderedPts = isTradeBars
        ? pts.slice().sort((a, b) => {
            const pkDiff = ptFullPeak(b) - ptFullPeak(a);
            if (Math.abs(pkDiff) > 1e-6) return pkDiff;
            const pnlDiff = ptOut(b).pnlPct - ptOut(a).pnlPct;
            if (Math.abs(pnlDiff) > 1e-6) return pnlDiff;
            return Number(a.index || 0) - Number(b.index || 0);
        })
        : [];
    const barSlotByRowIdx = new Map();
    if (isTradeBars) {
        barOrderedPts.forEach((bp, sIdx) => {
            barSlotByRowIdx.set(Number(bp.index), sIdx);
        });
    }

    // Shared Peak MFE % cluster calculations (X in Drop Floor & P/L Envelope)
    const rawMinPeak = Math.min(0, ...pts.map(ptPeak), ...pts.filter(p => p.source_kind === 'executed_trade').map(p => Number(p.max_mfe_pct || 0)));
    const rawMaxPeak = Math.max(
        20,
        Number(bounds.max_peak_x || 20),
        ...activeSteps.map(s => Number(s.peak_max || 0)),
        ...pts.map(p => Math.max(0, ptPeak(p), Number(p.max_mfe_pct || 0))),
        ...cloud.map(c => Number(c.peak_pnl_pct || 0))
    );
    const sortedPeaks = pts.map(ptPeak).filter(Number.isFinite).sort((a, b) => a - b);
    const maxActiveTierMin = activeSteps.length ? Math.max(...activeSteps.map(s => Number(s.peak_min || 0))) : 10;
    const focusClusterPeak = (() => {
        if (!sortedPeaks.length) return 15;
        const q25 = _ratchetQuantile(sortedPeaks, 0.25);
        const q75 = _ratchetQuantile(sortedPeaks, 0.75);
        const fence = q75 + 1.5 * Math.max(5, q75 - q25);
        const inFence = sortedPeaks.filter(v => v <= fence);
        return inFence.length ? inFence[inFence.length - 1] : _ratchetQuantile(sortedPeaks, 0.85);
    })();

    let peakMin = -5;
    let peakMax = 25;
    if (_ratchetZoomMode === 'z25') {
        peakMin = -5;
        peakMax = 25;
    } else if (_ratchetZoomMode === 'z50') {
        peakMin = -5;
        peakMax = 50;
    } else if (_ratchetZoomMode === 'full') {
        peakMin = rawMinPeak < 0 ? Math.max(-25, Math.floor(rawMinPeak / 5) * 5) : 0;
        peakMax = Math.ceil(rawMaxPeak / 5) * 5 + 2;
    } else {
        peakMin = rawMinPeak < -5 ? Math.max(-15, Math.floor(rawMinPeak / 5) * 5) : -5;
        const tierAnchor = Math.min(maxActiveTierMin, 30) + 8;
        const clusterPad = Math.max(20, Math.ceil((Math.max(focusClusterPeak * 1.25, tierAnchor)) / 5) * 5);
        peakMax = Math.min(Math.ceil(rawMaxPeak / 5) * 5 + 2, focusClusterPeak > 32 ? clusterPad : Math.min(40, clusterPad));
        peakMax = Math.max(20, peakMax);
    }

    let minX = 0;
    let maxX = 12;
    let minY = -12;
    let maxY = 1.0;
    let minSpanX = 1.0;
    let minSpanY = 2.0;
    let panMinX = -15;
    let panMaxX = 80;
    let panMinY = -50;
    let panMaxY = 160;

    if (isTradeBars) {
        const barCount = Math.max(1, barOrderedPts.length);
        minX = -0.65;
        maxX = barCount - 0.35;
        const barValsY = [
            0,
            ...pts.map(p => ptFullPeak(p)),
            ...pts.map(p => ptOut(p).pnlPct),
            ...pts.map(p => Number(p.actual_pnl_pct || 0)),
            ...cloud.map(c => Number(c.pnl_pct || 0)),
        ];
        const fullMinY = Math.min(-10, Math.floor(Math.min(...barValsY) / 5) * 5 - 2);
        const fullMaxY = Math.max(15, Math.ceil(Math.max(...barValsY) / 5) * 5 + 3);
        if (_ratchetZoomMode === 'z25') {
            minY = -15;
            maxY = 25;
        } else if (_ratchetZoomMode === 'z50') {
            minY = -20;
            maxY = 50;
        } else if (_ratchetZoomMode === 'full') {
            minY = fullMinY;
            maxY = fullMaxY;
        } else {
            const focusValsY = [
                0,
                ...pts.map(p => ptFullPeak(p)),
                ...pts.map(p => ptOut(p).pnlPct),
                ...pts.map(p => Number(p.actual_pnl_pct || 0)),
            ].filter(Number.isFinite).sort((a, b) => a - b);
            const yQ25 = focusValsY.length ? _ratchetQuantile(focusValsY, 0.25) : -8;
            const yQ75 = focusValsY.length ? _ratchetQuantile(focusValsY, 0.75) : 20;
            const yIqr = Math.max(6, yQ75 - yQ25);
            const inLo = focusValsY.filter(v => v >= yQ25 - 1.5 * yIqr);
            const inHi = focusValsY.filter(v => v <= yQ75 + 1.5 * yIqr);
            const cLo = inLo.length ? inLo[0] : -10;
            const cHi = inHi.length ? inHi[inHi.length - 1] : 20;
            minY = Math.max(fullMinY, Math.min(-6, Math.floor(cLo / 5) * 5 - 2));
            maxY = Math.min(fullMaxY, Math.max(15, Math.ceil(cHi / 5) * 5 + 3));
        }
        minSpanX = Math.min(3, barCount + 0.3);
        minSpanY = 4.0;
        panMinX = -2;
        panMaxX = Math.max(barCount + 2, 10);
        panMinY = Math.min(-100, fullMinY - 25);
        panMaxY = Math.max(150, Math.ceil(fullMaxY * 1.4) + 25);
    } else if (isEnvelope) {
        minX = peakMin;
        maxX = peakMax;
        const valsY = [
            0,
            ...pts.map(p => ptOut(p).pnlPct),
            ...pts.map(p => Number(p.actual_pnl_pct || 0)),
            ...cloud.map(c => Number(c.pnl_pct || 0)),
        ];
        const fullMinY = Math.min(-15, Math.floor(Math.min(...valsY) / 5) * 5 - 2);
        const fullMaxY = Math.max(15, Math.ceil(Math.max(maxX * 0.9, ...valsY) / 5) * 5 + 3);
        if (_ratchetZoomMode === 'z25') {
            minY = -20;
            maxY = 25;
        } else if (_ratchetZoomMode === 'z50') {
            minY = -25;
            maxY = 50;
        } else if (_ratchetZoomMode === 'full') {
            minY = fullMinY;
            maxY = fullMaxY;
        } else {
            const envYs = [...pts.map(p => ptOut(p).pnlPct), ...pts.map(p => Number(p.actual_pnl_pct || 0))].sort((a, b) => a - b);
            const yQ25 = envYs.length ? _ratchetQuantile(envYs, 0.25) : -8;
            const yQ75 = envYs.length ? _ratchetQuantile(envYs, 0.75) : maxX;
            const yIqr = Math.max(6, yQ75 - yQ25);
            const inLo = envYs.filter(v => v >= yQ25 - 1.5 * yIqr);
            const inHi = envYs.filter(v => v <= yQ75 + 1.5 * yIqr);
            const cLo = inLo.length ? inLo[0] : -12;
            const cHi = inHi.length ? inHi[inHi.length - 1] : maxX;
            minY = Math.max(-35, Math.min(-10, Math.floor(cLo / 5) * 5 - 2));
            maxY = Math.min(fullMaxY, Math.max(maxX, Math.ceil(cHi / 5) * 5 + 2));
        }
        minSpanX = 2.0;
        minSpanY = 2.0;
        panMinX = Math.min(-50, Math.floor(rawMinPeak) - 20);
        panMaxX = Math.max(150, Math.ceil(rawMaxPeak * 1.5) + 20);
        panMinY = Math.min(-100, fullMinY - 30);
        panMaxY = Math.max(150, Math.ceil(fullMaxY * 1.5) + 30);
    } else {
        // Drop Floor (Option 1): X = Peak Profit MFE %, Y = Signed Drawdown from Peak (-DD%, 0% top -> negative downward)
        minX = peakMin;
        maxX = peakMax;
        const fullValsDD = [
            0,
            6,
            ...optSteps.map(s => Number(s.eff_dd_pct || 0)),
            ...baseSteps.map(s => Number(s.eff_dd_pct || 0)),
            ...pts.map(p => ptOut(p).ddPct),
            ...pts.map(p => Number(p.actual_post_peak_dd_pct || 0)),
            ...cloud.map(c => Number(c.dd_pct || 0)),
        ];
        const fullMaxDD = Math.min(40, Math.max(7, Math.ceil(Math.max(...fullValsDD) * 1.12)));
        maxY = 1.0;
        if (_ratchetZoomMode === 'z25') {
            minY = -Math.min(fullMaxDD, 12);
        } else if (_ratchetZoomMode === 'z50') {
            minY = -Math.min(fullMaxDD, 20);
        } else if (_ratchetZoomMode === 'full') {
            minY = -fullMaxDD;
        } else {
            const ddSorted = pts.map(p => ptOut(p).ddPct).filter(Number.isFinite).sort((a, b) => a - b);
            const ddClusterTop = (() => {
                if (!ddSorted.length) return 6;
                const d25 = _ratchetQuantile(ddSorted, 0.25);
                const d75 = _ratchetQuantile(ddSorted, 0.75);
                const dFence = d75 + 1.5 * Math.max(3, d75 - d25);
                const inF = ddSorted.filter(v => v <= dFence);
                return inF.length ? inF[inF.length - 1] : _ratchetQuantile(ddSorted, 0.85);
            })();
            const maxTierDD = Math.max(4, ...optSteps.map(s => Number(s.eff_dd_pct || 0)), ...baseSteps.map(s => Number(s.eff_dd_pct || 0)));
            minY = -Math.min(fullMaxDD, Math.max(10, Math.ceil(Math.max(maxTierDD * 2.0, ddClusterTop + 2.0) / 2) * 2));
        }
        minSpanX = 2.0;
        minSpanY = 1.5;
        panMinX = Math.min(-50, Math.floor(rawMinPeak) - 20);
        panMaxX = Math.max(150, Math.ceil(rawMaxPeak * 1.5) + 20);
        panMinY = -Math.max(80, Math.ceil(fullMaxDD * 1.6) + 10);
        panMaxY = 15;
    }

    const presetMinX = minX;
    const presetMaxX = maxX;
    const presetMinY = minY;
    const presetMaxY = maxY;
    let isCustomPanZoom = false;

    const panLimits = { minSpanX, minSpanY, panMinX, panMaxX, panMinY, panMaxY };
    if (_ratchetCustomViewport && _ratchetCustomViewport.view === viewName) {
        const clamped = _clampRatchetCustomViewport(_ratchetCustomViewport, panLimits);
        minX = clamped.minX;
        maxX = clamped.maxX;
        minY = clamped.minY;
        maxY = clamped.maxY;
        isCustomPanZoom = true;
    }

    const zoomFactorX = Math.max(1e-6, presetMaxX - presetMinX) / Math.max(1e-6, maxX - minX);
    const zoomFactorY = Math.max(1e-6, presetMaxY - presetMinY) / Math.max(1e-6, maxY - minY);
    const zoomPct = Math.max(10, Math.round(((zoomFactorX + zoomFactorY) / 2) * 100));

    let clippedCount = 0;
    pts.forEach((p) => {
        const out = ptOut(p);
        const xv = isTradeBars
            ? Number(barSlotByRowIdx.get(Number(p.index)) ?? 0)
            : out.peakPct;
        const yv = isDropFloor
            ? -Math.abs(out.ddPct)
            : out.pnlPct;
        const yCheckLo = isTradeBars ? Math.min(yv, 0) : yv;
        const yCheckHi = isTradeBars ? Math.max(yv, ptFullPeak(p)) : yv;
        if (xv < minX || xv > maxX || yCheckLo < minY || yCheckHi > maxY) {
            clippedCount += 1;
        }
    });

    return {
        viewName,
        pts,
        barOrderedPts,
        barSlotByRowIdx,
        cloud,
        optSteps,
        baseSteps,
        activeSteps,
        compSteps,
        isBaseMode,
        isDropFloor,
        isEnvelope,
        isTradeBars,
        ptPeak,
        ptFullPeak,
        ptOut,
        minX,
        maxX,
        minY,
        maxY,
        presetMinX,
        presetMaxX,
        presetMinY,
        presetMaxY,
        minSpanX,
        minSpanY,
        panMinX,
        panMaxX,
        panMinY,
        panMaxY,
        isCustomPanZoom,
        zoomPct,
        clippedCount,
    };
}

function renderAnalyzeRatchetScatterSvg(d, metaArg) {
    const scatter = (d && d.scatter) || {};
    const bounds = scatter.boundaries || {};
    const optCfg = (d && d.optimal_config) || {};
    const baseCfg = (d && d.baseline_config) || {};
    const meta = metaArg || _computeRatchetScatterViewMeta(d);
    const {
        pts, barOrderedPts, barSlotByRowIdx, cloud, activeSteps, compSteps,
        isBaseMode, isDropFloor, isEnvelope, isTradeBars, ptFullPeak, ptOut, minX, maxX, minY, maxY,
    } = meta;

    const activeCfg = isBaseMode ? baseCfg : optCfg;
    const compCfg = isBaseMode ? optCfg : baseCfg;
    const beAct = Number((isBaseMode
        ? (bounds.baseline_breakeven_activation_pct != null ? bounds.baseline_breakeven_activation_pct : baseCfg.breakeven_activation_pct)
        : (bounds.breakeven_activation_pct != null ? bounds.breakeven_activation_pct : optCfg.breakeven_activation_pct)) || 0);
    const beFloor = Number(bounds.breakeven_floor_pct ?? activeCfg.breakeven_floor_pct ?? 0.5);
    const noiseFloor = Number(bounds.noise_floor_pct ?? activeCfg.noise_floor_pct ?? 1.5);

    const W = 1120;
    const H = 430;
    const PX0 = 58;
    const PX1 = 1102;
    const BADGE_W = 248;
    const BADGE_X = PX1 - BADGE_W;
    const PLOT_X_MAX = BADGE_X - 36;
    const PY_TOP = 30;
    const PY_BOT = 382;
    const PLOT_W = PLOT_X_MAX - PX0;
    const PLOT_H = PY_BOT - PY_TOP;

    const xSpan = Math.max(1e-6, maxX - minX);
    const xRaw = (val) => PX0 + ((val - minX) / xSpan) * PLOT_W;
    const ySpan = Math.max(1e-6, maxY - minY);
    const yRaw = (val) => PY_BOT - ((val - minY) / ySpan) * PLOT_H;

    const els = [];
    els.push(`<defs><clipPath id="ratchetPlotClip"><rect x="${PX0}" y="${PY_TOP}" width="${PLOT_W}" height="${PLOT_H}"/></clipPath></defs>`);
    els.push(`<rect x="0" y="0" width="${W}" height="${H}" rx="10" fill="#020617"/>`);
    els.push(`<rect x="${PX0}" y="${PY_TOP}" width="${PLOT_W}" height="${PLOT_H}" fill="#0f172a" fill-opacity="0.38" stroke="#1e293b" stroke-width="1"/>`);

    // Vertical gridlines / trade bar ticks
    if (isTradeBars) {
        const barCount = barOrderedPts.length;
        const approxVisibleBars = Math.max(1, xSpan);
        const labelStep = approxVisibleBars > 26 ? 3 : (approxVisibleBars > 15 ? 2 : 1);
        barOrderedPts.forEach((bp, sIdx) => {
            const xx = xRaw(sIdx);
            if (xx < PX0 + 4 || xx > PLOT_X_MAX - 4) return;
            els.push(`<line x1="${xx.toFixed(1)}" y1="${PY_TOP}" x2="${xx.toFixed(1)}" y2="${PY_BOT}" stroke="#1e293b" stroke-opacity="0.65" stroke-width="0.8"/>`);
            if (sIdx % labelStep === 0 || sIdx === barCount - 1) {
                const rawLabel = String(bp.underlying || bp.contract || `#${sIdx + 1}`);
                const shortLbl = rawLabel.length > 7 ? rawLabel.slice(0, 6) : rawLabel;
                els.push(`<text x="${xx.toFixed(1)}" y="${PY_BOT + 15}" text-anchor="middle" fill="#94a3b8" font-size="8.6" font-weight="600" font-family="ui-monospace, monospace">${escSvg(shortLbl)}</text>`);
            }
        });
    } else {
        const xStep = _pickRatchetGridStep(xSpan);
        const firstTickX = Math.ceil((minX - 1e-9) / xStep) * xStep;
        for (let i = 0; i < 60; i++) {
            const xv = Number((firstTickX + i * xStep).toFixed(4));
            if (xv > maxX + 1e-6) break;
            const xx = xRaw(xv);
            if (xx < PX0 - 1 || xx > PLOT_X_MAX + 1) continue;
            const isZeroX = Math.abs(xv) < 1e-6;
            els.push(`<line x1="${xx.toFixed(1)}" y1="${PY_TOP}" x2="${xx.toFixed(1)}" y2="${PY_BOT}" stroke="${isZeroX ? '#475569' : '#1e293b'}" stroke-width="${isZeroX ? 1.4 : 0.8}"/>`);
            const lblX = _formatRatchetTick(xv, true);
            els.push(`<text x="${xx.toFixed(1)}" y="${PY_BOT + 16}" text-anchor="middle" fill="${isZeroX ? '#f8fafc' : '#94a3b8'}" font-size="9.5" font-weight="${isZeroX ? '700' : '400'}" font-family="ui-monospace, monospace">${lblX}</text>`);
        }
    }

    // Horizontal gridlines (signed -DD% on Drop Floor; signed P/L% on Envelope & Trade Bars)
    const yStep = _pickRatchetGridStep(ySpan);
    const firstTickY = Math.ceil((minY - 1e-9) / yStep) * yStep;
    for (let i = 0; i < 60; i++) {
        const yv = Number((firstTickY + i * yStep).toFixed(4));
        if (yv > maxY + 1e-6) break;
        if (isDropFloor && yv > 1e-6) continue;
        const yy = yRaw(yv);
        if (yy < PY_TOP + 6 || yy > PY_BOT - 4) continue;
        const isZero = Math.abs(yv) < 1e-6;
        els.push(`<line x1="${PX0}" y1="${yy.toFixed(1)}" x2="${PLOT_X_MAX}" y2="${yy.toFixed(1)}" stroke="${isZero ? '#475569' : '#1e293b'}" stroke-width="${isZero ? 1.4 : 0.8}"/>`);
        els.push(`<text x="${PX0 - 7}" y="${(yy + 3.5).toFixed(1)}" text-anchor="end" fill="${isZero ? '#f8fafc' : '#94a3b8'}" font-size="9.5" font-weight="${isZero ? '700' : '400'}" font-family="ui-monospace, monospace">${_formatRatchetTick(yv, !isDropFloor)}</text>`);
    }

    const threshItems = [];
    const clippedEls = [];
    const barSlotPx = isTradeBars ? (PLOT_W / Math.max(1, xSpan)) : 0;
    const barWidthPx = isTradeBars ? Math.max(6, Math.min(26, barSlotPx * 0.56)) : 0;

    if (isDropFloor) {
        // MODE A: DROP FLOOR VIEW (X = Peak MFE %, Y = Signed Drawdown from Peak: 0% top -> -DD% down)
        const topZeroY = Math.min(PY_BOT, Math.max(PY_TOP - 20, yRaw(0)));
        const leftEdgeX = PX0 - 40;
        const rightEdgeX = PLOT_X_MAX + 40;
        const botEdgeY = PY_BOT + 40;

        if (activeSteps.length > 0) {
            const firstArmPk = Number(activeSteps[0].peak_min || 0);
            const firstArmX = xRaw(firstArmPk);
            if (firstArmX > PX0) {
                const unarmedW = Math.min(PLOT_W, Math.max(0, firstArmX - PX0));
                clippedEls.push(`<rect x="${PX0}" y="${PY_TOP}" width="${unarmedW.toFixed(1)}" height="${PLOT_H}" fill="#475569" fill-opacity="0.22"/>`);
                if (unarmedW >= 68) {
                    els.push(`<text x="${(PX0 + unarmedW / 2).toFixed(1)}" y="${PY_BOT - 8}" text-anchor="middle" fill="#94a3b8" font-size="8.0" font-weight="700" font-family="ui-monospace, monospace">UNARMED (&lt; +${firstArmPk}%)</text>`);
                }
            }

            const maxPeakExt = Math.max(maxX + 25, ...activeSteps.map(s => Number(s.peak_max || s.peak_min || 0) + 25));
            let floorPath = '';
            const safePolyPts = [];
            const trigPolyPts = [];
            let started = false;

            activeSteps.forEach((st, i) => {
                const isLast = i === activeSteps.length - 1;
                const pkA = Number(st.peak_min || 0);
                const pkB = isLast ? maxPeakExt : Number(st.peak_max || maxPeakExt);
                const xA = xRaw(pkA);
                const xB = xRaw(pkB);
                const yFloor = yRaw(-Number(st.eff_dd_pct || 0));

                if (!started) {
                    floorPath += `M ${xA.toFixed(1)},${(PY_TOP - 20).toFixed(1)} L ${xA.toFixed(1)},${yFloor.toFixed(1)} L ${xB.toFixed(1)},${yFloor.toFixed(1)}`;
                    safePolyPts.push(`${xA.toFixed(1)},${(PY_TOP - 20).toFixed(1)}`, `${xA.toFixed(1)},${yFloor.toFixed(1)}`, `${xB.toFixed(1)},${yFloor.toFixed(1)}`);
                    trigPolyPts.push(`${xA.toFixed(1)},${botEdgeY.toFixed(1)}`, `${xA.toFixed(1)},${yFloor.toFixed(1)}`, `${xB.toFixed(1)},${yFloor.toFixed(1)}`);
                    started = true;
                } else {
                    floorPath += ` L ${xA.toFixed(1)},${yFloor.toFixed(1)} L ${xB.toFixed(1)},${yFloor.toFixed(1)}`;
                    safePolyPts.push(`${xA.toFixed(1)},${yFloor.toFixed(1)}`, `${xB.toFixed(1)},${yFloor.toFixed(1)}`);
                    trigPolyPts.push(`${xA.toFixed(1)},${yFloor.toFixed(1)}`, `${xB.toFixed(1)},${yFloor.toFixed(1)}`);
                }

                clippedEls.push(`<line x1="${xA.toFixed(1)}" y1="${PY_TOP}" x2="${xA.toFixed(1)}" y2="${PY_BOT}" stroke="#10b981" stroke-opacity="0.32" stroke-width="1" stroke-dasharray="4,4"/>`);
                clippedEls.push(`<line x1="${xA.toFixed(1)}" y1="${yFloor.toFixed(1)}" x2="${PLOT_X_MAX}" y2="${yFloor.toFixed(1)}" stroke="#10b981" stroke-opacity="0.24" stroke-width="1" stroke-dasharray="3,4"/>`);
                if (xA >= PX0 + 4 && xA <= PLOT_X_MAX - 46) {
                    els.push(`<text x="${(xA + 4).toFixed(1)}" y="${(PY_TOP + 12).toFixed(1)}" fill="#34d399" font-size="8.4" font-weight="700" font-family="ui-monospace, monospace">T${i + 1} +${st.peak_min}%</text>`);
                }

                threshItems.push({
                    lineY: yFloor,
                    anchorX: PLOT_X_MAX,
                    color: i === 0 ? '#10b981' : (isLast ? '#34d399' : '#2dd4bf'),
                    bg: '#052e22',
                    title: `RATCHET T${i + 1} >=+${st.peak_min}%`,
                    sub: `-${st.eff_dd_pct}% floor`,
                });
            });

            if (started) {
                const rightClipX = Math.max(rightEdgeX, xRaw(maxPeakExt));
                safePolyPts.push(`${rightClipX.toFixed(1)},${(PY_TOP - 20).toFixed(1)}`);
                trigPolyPts.push(`${rightClipX.toFixed(1)},${botEdgeY.toFixed(1)}`);
                clippedEls.push(`<polygon points="${safePolyPts.join(' ')}" fill="#10b981" fill-opacity="0.22"/>`);
                clippedEls.push(`<polygon points="${trigPolyPts.join(' ')}" fill="#f59e0b" fill-opacity="0.16"/>`);
                clippedEls.push(`<path d="${floorPath}" fill="none" stroke="#34d399" stroke-width="2.8"/>`);
            }

            els.push(`<text x="${PLOT_X_MAX - 8}" y="${Math.max(PY_TOP + 14, Math.min(PY_BOT - 24, topZeroY + 12)).toFixed(1)}" text-anchor="end" fill="#34d399" fill-opacity="0.95" font-size="8.4" font-weight="700" font-family="ui-monospace, monospace">SAFE HOLD (&gt;= FLOOR)</text>`);
            els.push(`<text x="${PLOT_X_MAX - 8}" y="${PY_BOT - 8}" text-anchor="end" fill="#fbbf24" fill-opacity="0.94" font-size="8.4" font-weight="700" font-family="ui-monospace, monospace">RATCHET EXIT TRIGGER ZONE (&lt; FLOOR)</text>`);

            // Comparison stepped floor (Baseline when What-If, or What-If when In-Place)
            if (compSteps.length > 0 && optCfg.tiers_str !== baseCfg.tiers_str) {
                const compMaxPeakExt = Math.max(maxX + 25, ...compSteps.map(s => Number(s.peak_max || s.peak_min || 0) + 25));
                let compPath = '';
                compSteps.forEach((st, i) => {
                    const isLastC = i === compSteps.length - 1;
                    const pkA = Number(st.peak_min || 0);
                    const pkB = isLastC ? compMaxPeakExt : Number(st.peak_max || compMaxPeakExt);
                    const xA = xRaw(pkA);
                    const xB = xRaw(pkB);
                    const yFloor = yRaw(-Number(st.eff_dd_pct || 0));
                    compPath += (compPath === '' ? `M ${xA.toFixed(1)},${(PY_TOP - 20).toFixed(1)} L ${xA.toFixed(1)},${yFloor.toFixed(1)}` : ` L ${xA.toFixed(1)},${yFloor.toFixed(1)}`) + ` L ${xB.toFixed(1)},${yFloor.toFixed(1)}`;
                });
                if (compPath) {
                    clippedEls.push(`<path d="${compPath}" fill="none" stroke="#94a3b8" stroke-opacity="0.72" stroke-width="1.6" stroke-dasharray="5,4"/>`);
                }
                threshItems.push({
                    lineY: PY_BOT - 18,
                    anchorX: PLOT_X_MAX,
                    isLegendOnly: true,
                    color: '#94a3b8',
                    bg: '#1e293b',
                    title: isBaseMode ? 'WHAT-IF (Optimal)' : 'BASELINE parms.ini',
                    sub: compCfg.tiers_str || '--',
                });
            }
        }

        // -1.5% Engine Min Noise Floor horizontal reference line
        const yNoise = yRaw(-noiseFloor);
        if (yNoise >= PY_TOP && yNoise <= PY_BOT) {
            clippedEls.push(`<line x1="${PX0}" y1="${yNoise.toFixed(1)}" x2="${PLOT_X_MAX}" y2="${yNoise.toFixed(1)}" stroke="#64748b" stroke-width="1.2" stroke-dasharray="2,3"/>`);
            els.push(`<text x="${PX0 + 8}" y="${Math.max(PY_TOP + 12, yNoise - 4).toFixed(1)}" fill="#94a3b8" font-size="8.2" font-weight="600" font-family="ui-monospace, monospace">Min Floor -${noiseFloor}%</text>`);
        }

        // Break-Even vertical activation threshold (X = Peak MFE %)
        if (beAct > 0) {
            const xBe = xRaw(beAct);
            clippedEls.push(`<line x1="${xBe.toFixed(1)}" y1="${PY_TOP}" x2="${xBe.toFixed(1)}" y2="${PY_BOT}" stroke="#38bdf8" stroke-width="1.5" stroke-dasharray="5,3"/>`);
            if (xBe >= PX0 + 4 && xBe <= PLOT_X_MAX - 58) {
                els.push(`<text x="${(xBe + 4).toFixed(1)}" y="${(PY_TOP + 24).toFixed(1)}" fill="#38bdf8" font-size="8.4" font-weight="700" font-family="ui-monospace, monospace">BE +${beAct}%</text>`);
            }
            threshItems.push({
                lineY: Math.max(PY_TOP + 14, yRaw(-noiseFloor) - 6),
                anchorX: PLOT_X_MAX,
                color: '#38bdf8',
                bg: '#0c2d48',
                title: `Break-Even Arm >=+${beAct}%`,
                sub: `+${beFloor}% floor`,
            });
        }
    } else if (isEnvelope) {
        // MODE B: P/L ENVELOPE VIEW (X = Peak MFE %, Y = Realized / Exit P/L %)
        const diagStart = Math.min(minX, minY) - 10;
        const diagEnd = Math.max(maxX, maxY) + 10;
        clippedEls.push(`<line x1="${xRaw(diagStart).toFixed(1)}" y1="${yRaw(diagStart).toFixed(1)}" x2="${xRaw(diagEnd).toFixed(1)}" y2="${yRaw(diagEnd).toFixed(1)}" stroke="#64748b" stroke-width="1.2" stroke-dasharray="4,4"/>`);
        const lblDiagV = Math.min(maxX, maxY) - 0.16 * Math.min(xSpan, ySpan);
        const lblDiagX = xRaw(lblDiagV);
        const lblDiagY = yRaw(lblDiagV) - 6;
        if (lblDiagX >= PX0 + 12 && lblDiagX <= PLOT_X_MAX - 95 && lblDiagY >= PY_TOP + 12 && lblDiagY <= PY_BOT - 8) {
            els.push(`<text x="${lblDiagX.toFixed(1)}" y="${lblDiagY.toFixed(1)}" fill="#94a3b8" font-size="8.6" font-family="ui-monospace, monospace">100% Peak (MFE)</text>`);
        }

        if (beAct > 0) {
            const yBe = yRaw(beFloor);
            const xBe = xRaw(beAct);
            clippedEls.push(`<line x1="${xBe.toFixed(1)}" y1="${yBe.toFixed(1)}" x2="${(PLOT_X_MAX + 40).toFixed(1)}" y2="${yBe.toFixed(1)}" stroke="#38bdf8" stroke-width="1.7" stroke-dasharray="4,3"/>`);
            clippedEls.push(`<line x1="${xBe.toFixed(1)}" y1="${PY_TOP}" x2="${xBe.toFixed(1)}" y2="${PY_BOT}" stroke="#0284c7" stroke-opacity="0.35" stroke-width="1.2" stroke-dasharray="4,4"/>`);
            threshItems.push({
                lineY: yBe,
                anchorX: PLOT_X_MAX,
                color: '#38bdf8',
                bg: '#0c2d48',
                title: `Break-Even Floor +${beFloor}%`,
                sub: `arms at peak >= +${beAct}%`,
            });
        }

        if (activeSteps.length > 0) {
            const maxPeakExt = Math.max(maxX + 25, ...activeSteps.map(s => Number(s.peak_max || s.peak_min || 0) + 25));
            let floorPath = '';
            const bandPts = [];
            let firstVisPeak = null;
            let lastVisPeak = maxPeakExt;
            activeSteps.forEach((st, i) => {
                const pkA = Number(st.peak_min || 0);
                const isLast = i === activeSteps.length - 1;
                const pkB = isLast ? maxPeakExt : Number(st.peak_max || maxPeakExt);
                const fA = ((1 + pkA / 100) * (1 - st.eff_dd_pct / 100) - 1) * 100;
                const fB = ((1 + pkB / 100) * (1 - st.eff_dd_pct / 100) - 1) * 100;
                if (firstVisPeak === null) firstVisPeak = pkA;
                lastVisPeak = pkB;
                const xA = xRaw(pkA), yA = yRaw(fA);
                const xB = xRaw(pkB), yB = yRaw(fB);
                floorPath += (floorPath === '' ? `M ${xA.toFixed(1)},${yA.toFixed(1)}` : ` L ${xA.toFixed(1)},${yA.toFixed(1)}`) + ` L ${xB.toFixed(1)},${yB.toFixed(1)}`;
                bandPts.push(`${xA.toFixed(1)},${yA.toFixed(1)}`, `${xB.toFixed(1)},${yB.toFixed(1)}`);

                const visEndX = isLast ? maxX : Math.min(maxX, pkB);
                const visEndFloor = ((1 + visEndX / 100) * (1 - st.eff_dd_pct / 100) - 1) * 100;
                threshItems.push({
                    lineY: yRaw(visEndFloor),
                    anchorX: PLOT_X_MAX,
                    color: '#10b981',
                    bg: '#052e22',
                    title: `T${i + 1} Floor (>=+${pkA}%)`,
                    sub: `-${st.eff_dd_pct}% DD (${fA >= 0 ? '+' : ''}${fA.toFixed(1)}%+)`,
                });
            });
            if (bandPts.length > 0 && firstVisPeak !== null) {
                const polyClosed = [...bandPts, `${xRaw(lastVisPeak).toFixed(1)},${yRaw(lastVisPeak).toFixed(1)}`, `${xRaw(firstVisPeak).toFixed(1)},${yRaw(firstVisPeak).toFixed(1)}`];
                clippedEls.push(`<polygon points="${polyClosed.join(' ')}" fill="#10b981" fill-opacity="0.24"/>`);
                clippedEls.push(`<path d="${floorPath}" fill="none" stroke="#34d399" stroke-width="2.7"/>`);
            }

            if (compSteps.length > 0 && optCfg.tiers_str !== baseCfg.tiers_str) {
                const compMaxPeakExt = Math.max(maxX + 25, ...compSteps.map(s => Number(s.peak_max || s.peak_min || 0) + 25));
                let compFloorPath = '';
                compSteps.forEach((st, i) => {
                    const pkA = Number(st.peak_min || 0);
                    const isLastC = i === compSteps.length - 1;
                    const pkB = isLastC ? compMaxPeakExt : Number(st.peak_max || compMaxPeakExt);
                    const fA = ((1 + pkA / 100) * (1 - st.eff_dd_pct / 100) - 1) * 100;
                    const fB = ((1 + pkB / 100) * (1 - st.eff_dd_pct / 100) - 1) * 100;
                    const xA = xRaw(pkA), yA = yRaw(fA);
                    const xB = xRaw(pkB), yB = yRaw(fB);
                    compFloorPath += (compFloorPath === '' ? `M ${xA.toFixed(1)},${yA.toFixed(1)}` : ` L ${xA.toFixed(1)},${yA.toFixed(1)}`) + ` L ${xB.toFixed(1)},${yB.toFixed(1)}`;
                });
                if (compFloorPath) {
                    clippedEls.push(`<path d="${compFloorPath}" fill="none" stroke="#94a3b8" stroke-opacity="0.7" stroke-width="1.6" stroke-dasharray="5,4"/>`);
                }
                threshItems.push({
                    lineY: PY_BOT - 18,
                    anchorX: PLOT_X_MAX,
                    isLegendOnly: true,
                    color: '#94a3b8',
                    bg: '#1e293b',
                    title: isBaseMode ? 'WHAT-IF (Optimal)' : 'BASELINE parms.ini',
                    sub: compCfg.tiers_str || '--',
                });
            }
        }
    } else {
        // MODE C: TRADE BARS VIEW (X = Trades Sorted by Peak MFE %, Y = Peak MFE vs Kept P/L %)
        const yZero = yRaw(0);
        const halfW = barWidthPx / 2;
        const zoneFill = (zone) => {
            if (zone === 'ratchet_triggered') return '#10b981';
            if (zone === 'breakeven_locked') return '#38bdf8';
            if (zone === 'profit_target') return '#f59e0b';
            if (zone === 'stop_loss' || zone === 'unarmed_loss') return '#fb7185';
            return '#818cf8';
        };
        barOrderedPts.forEach((p, sIdx) => {
            const out = ptOut(p);
            const fullPeak = ptFullPeak(p);
            const barCenterX = xRaw(sIdx);
            const bx = barCenterX - halfW;
            const yPnl = yRaw(out.pnlPct);
            const yPeak = yRaw(fullPeak);

            // Peak MFE ghost backdrop bar (0% -> Peak MFE %)
            if (fullPeak > 0) {
                const ghostTop = Math.min(yZero, yPeak);
                const ghostH = Math.max(1.5, Math.abs(yZero - yPeak));
                clippedEls.push(`<rect x="${bx.toFixed(1)}" y="${ghostTop.toFixed(1)}" width="${barWidthPx.toFixed(1)}" height="${ghostH.toFixed(1)}" rx="2" fill="#334155" fill-opacity="0.34" stroke="#64748b" stroke-opacity="0.55" stroke-width="0.9"/>`);
                if (fullPeak > out.pnlPct && out.pnlPct >= 0) {
                    const ddTop = yPeak;
                    const ddH = Math.max(0, yPnl - yPeak);
                    if (ddH > 1.5) {
                        clippedEls.push(`<rect x="${(bx + 1).toFixed(1)}" y="${ddTop.toFixed(1)}" width="${Math.max(2, barWidthPx - 2).toFixed(1)}" height="${ddH.toFixed(1)}" fill="#f43f5e" fill-opacity="0.18"/>`);
                    }
                }
                clippedEls.push(`<line x1="${(bx - 1).toFixed(1)}" y1="${yPeak.toFixed(1)}" x2="${(bx + barWidthPx + 1).toFixed(1)}" y2="${yPeak.toFixed(1)}" stroke="#94a3b8" stroke-opacity="0.85" stroke-width="1.6"/>`);
            }

            // Solid Kept / Exit P/L bar (0% -> Exit P/L %)
            const solidTop = Math.min(yZero, yPnl);
            const solidH = Math.max(2.0, Math.abs(yZero - yPnl));
            const barCol = zoneFill(out.zone);
            clippedEls.push(`<rect x="${(bx + 1.2).toFixed(1)}" y="${solidTop.toFixed(1)}" width="${Math.max(3.5, barWidthPx - 2.4).toFixed(1)}" height="${solidH.toFixed(1)}" rx="1.5" fill="${barCol}" fill-opacity="0.46" stroke="${barCol}" stroke-opacity="0.82" stroke-width="1"/>`);
        });

        threshItems.push(
            {
                lineY: PY_TOP + 54,
                anchorX: PLOT_X_MAX,
                isLegendOnly: true,
                color: '#94a3b8',
                bg: '#0f172a',
                title: 'Ghost Bar = Peak MFE',
                sub: 'hold high water',
            },
            {
                lineY: PY_TOP + 86,
                anchorX: PLOT_X_MAX,
                isLegendOnly: true,
                color: '#10b981',
                bg: '#052e22',
                title: isBaseMode ? 'Solid Bar = In-Place' : 'Solid Bar = What-If',
                sub: activeCfg.tiers_str || '--',
            },
            {
                lineY: PY_TOP + 118,
                anchorX: PLOT_X_MAX,
                isLegendOnly: true,
                color: '#fb7185',
                bg: '#2b0f1b',
                title: 'Rose Gap = Given Back',
                sub: 'Peak -> Exit drop',
            },
            {
                lineY: PY_TOP + 150,
                anchorX: PLOT_X_MAX,
                isLegendOnly: true,
                color: '#94a3b8',
                bg: '#1e293b',
                title: '\u2605 = Actual Exit P/L',
                sub: 'click/hover for diff',
            }
        );
    }

    // Plot Minute Sample Cloud inside clip group
    if (isTradeBars) {
        const barLookup = new Map();
        barOrderedPts.forEach((bp, sIdx) => {
            if (bp.id != null) barLookup.set(`id::${String(bp.id)}`, sIdx);
            barLookup.set(`pk::${bp.source_kind || ''}::${bp.contract || ''}`, sIdx);
        });
        cloud.forEach((c) => {
            const slotIdx = c.traj_id != null
                ? barLookup.get(`id::${String(c.traj_id)}`)
                : barLookup.get(`pk::${c.source_kind || ''}::${c.contract || ''}`);
            if (slotIdx === undefined) return;
            const xv = Number(slotIdx);
            const yv = Number(c.pnl_pct || 0);
            if (xv < minX || xv > maxX || yv < minY || yv > maxY) return;
            const cx = xRaw(xv);
            const cy = yRaw(yv);
            const fill = c.triggered ? 'rgba(16,185,129,0.58)' : 'rgba(148,163,184,0.28)';
            clippedEls.push(`<circle cx="${cx.toFixed(1)}" cy="${cy.toFixed(1)}" r="${c.triggered ? '2.5' : '1.9'}" fill="${fill}"/>`);
        });
    } else {
        cloud.forEach((c) => {
            const xv = Number(c.peak_pnl_pct || 0);
            const yv = isDropFloor ? -Math.abs(Number(c.dd_pct || 0)) : Number(c.pnl_pct || 0);
            if (xv < minX || xv > maxX || yv < minY || yv > maxY) return;
            const cx = xRaw(xv);
            const cy = yRaw(yv);
            const fill = c.triggered ? 'rgba(16,185,129,0.55)' : 'rgba(148,163,184,0.28)';
            clippedEls.push(`<circle cx="${cx.toFixed(1)}" cy="${cy.toFixed(1)}" r="${c.triggered ? '2.6' : '2.0'}" fill="${fill}"/>`);
        });
    }

    const traceInner = _renderRatchetTraceLayerInnerHtml({
        PX0, PLOT_X_MAX, PY_TOP, PY_BOT, PLOT_W, PLOT_H, minX, maxX, minY, maxY,
        isDropFloor, isEnvelope, isTradeBars, barSlotByRowIdx,
    });
    els.push(`<g clip-path="url(#ratchetPlotClip)">${clippedEls.join('')}<g id="ratchetTraceLayer">${traceInner}</g></g>`);

    // Place right-side stacked badge boxes (Visualize Trades style), reserving top-right headroom for Reset Chart
    const placedBadges = _spreadRatchetBadgeYs(threshItems, PY_TOP + 26, PY_BOT - 16, 25);
    placedBadges.forEach((it) => {
        const by = it.boxY - 10.5;
        if (it.isLegendOnly) {
            els.push(`<line x1="${BADGE_X - 20}" y1="${it.boxY.toFixed(1)}" x2="${BADGE_X - 4}" y2="${it.boxY.toFixed(1)}" stroke="${it.color}" stroke-width="1.6" stroke-dasharray="4,3"/>`);
        } else {
            const connStart = Math.min(PLOT_X_MAX, it.anchorX || PLOT_X_MAX);
            const rawY = Number(it.lineY);
            const isOutOfViewY = rawY < PY_TOP || rawY > PY_BOT;
            const connStartY = Math.max(PY_TOP + 2, Math.min(PY_BOT - 2, rawY));
            els.push(`<polyline points="${connStart.toFixed(1)},${connStartY.toFixed(1)} ${(BADGE_X - 12).toFixed(1)},${it.boxY.toFixed(1)} ${BADGE_X},${it.boxY.toFixed(1)}" fill="none" stroke="${it.color}" stroke-opacity="${isOutOfViewY ? '0.32' : '0.72'}" stroke-width="1.2"${isOutOfViewY ? ' stroke-dasharray="2,2"' : ''}/>`);
        }
        els.push(`<rect x="${BADGE_X}" y="${by.toFixed(1)}" width="${BADGE_W}" height="21" rx="4" fill="${it.bg}" stroke="${it.color}" stroke-width="1.15"/>`);
        els.push(`<text x="${BADGE_X + 7}" y="${(it.boxY + 3.5).toFixed(1)}" fill="#f8fafc" font-size="9.0" font-weight="700" font-family="ui-monospace, monospace">${escSvg(it.title)}</text>`);
        els.push(`<text x="${BADGE_X + BADGE_W - 7}" y="${(it.boxY + 3.5).toFixed(1)}" text-anchor="end" fill="#cbd5e1" font-size="8.4" font-family="ui-monospace, monospace">${escSvg(it.sub)}</text>`);
    });

    // Plot Primary Trajectory Outcome Points & build hover coordinate cache
    const hoverPts = [];
    const linkEls = [];
    const markerEls = [];
    const actualStarEls = [];
    const clampPlotX = (val) => Math.max(PX0 + 6, Math.min(PLOT_X_MAX - 6, xRaw(val)));
    const clampPlotY = (val) => Math.max(PY_TOP + 6, Math.min(PY_BOT - 6, yRaw(val)));
    const renderList = isTradeBars ? barOrderedPts : pts;

    renderList.forEach((p, listIdx) => {
        const out = ptOut(p);
        const slotIdx = isTradeBars ? listIdx : 0;
        const xVal = isTradeBars ? slotIdx : out.peakPct;
        const yVal = isDropFloor ? -Math.abs(out.ddPct) : out.pnlPct;
        const isClipped = xVal < minX || xVal > maxX || yVal < minY || yVal > maxY;
        const cx = clampPlotX(xVal);
        const cy = clampPlotY(yVal);

        let starMeta = null;
        // Actual exit comparison ghost link for executed trades
        if (p.source_kind === 'executed_trade') {
            const rawActX = isTradeBars
                ? slotIdx
                : Number(p.max_mfe_pct != null ? p.max_mfe_pct : xVal);
            const rawActY = isDropFloor
                ? -Math.abs(Number(p.actual_post_peak_dd_pct || 0))
                : Number(p.actual_pnl_pct || 0);
            const actClipped = rawActX < minX || rawActX > maxX || rawActY < minY || rawActY > maxY;
            const actX = clampPlotX(rawActX);
            const actY = clampPlotY(rawActY);
            if (!isClipped && !actClipped && Math.hypot(cx - actX, cy - actY) > 4) {
                linkEls.push(`<line x1="${actX.toFixed(1)}" y1="${actY.toFixed(1)}" x2="${cx.toFixed(1)}" y2="${cy.toFixed(1)}" stroke="#cbd5e1" stroke-opacity="0.8" stroke-width="1.6" stroke-dasharray="4,3"/>`);
            }
            if (!actClipped) {
                const starPts = _ratchetScatterStar(actX, actY, 5.8, 2.5);
                actualStarEls.push(`<polygon points="${starPts}" fill="#94a3b8" fill-opacity="0.92" stroke="#020617" stroke-width="0.95"/>`);
            }
            starMeta = { actX, actY, rawActX, rawActY, actClipped, simClipped: isClipped };
        }

        let col = '#34d399';
        let shapeHtml = '';
        if (out.zone === 'ratchet_triggered') {
            col = '#10b981';
            shapeHtml = `<polygon points="${_ratchetScatterDiamond(cx, cy, 6.2)}" fill="${col}" fill-opacity="0.92" stroke="#020617" stroke-width="1.2"/>`;
        } else if (out.zone === 'breakeven_locked') {
            col = '#38bdf8';
            shapeHtml = `<rect x="${(cx - 4.8).toFixed(1)}" y="${(cy - 4.8).toFixed(1)}" width="9.6" height="9.6" rx="1.5" fill="${col}" fill-opacity="0.92" stroke="#020617" stroke-width="1.2"/>`;
        } else if (out.zone === 'profit_target') {
            col = '#f59e0b';
            shapeHtml = `<polygon points="${_ratchetScatterStar(cx, cy, 7.0, 3.0)}" fill="${col}" fill-opacity="0.94" stroke="#020617" stroke-width="1.15"/>`;
        } else if (out.zone === 'stop_loss' || out.zone === 'unarmed_loss') {
            col = '#fb7185';
            shapeHtml = `<circle cx="${cx.toFixed(1)}" cy="${cy.toFixed(1)}" r="5.0" fill="${col}" fill-opacity="0.92" stroke="#020617" stroke-width="1.2"/>`;
        } else {
            col = '#818cf8';
            shapeHtml = `<circle cx="${cx.toFixed(1)}" cy="${cy.toFixed(1)}" r="5.0" fill="${col}" fill-opacity="0.92" stroke="#020617" stroke-width="1.2"/>`;
        }
        if (isClipped) {
            markerEls.push(`<circle cx="${cx.toFixed(1)}" cy="${cy.toFixed(1)}" r="8.2" fill="none" stroke="#f59e0b" stroke-opacity="0.75" stroke-width="1.1" stroke-dasharray="2,2"/>`);
        }
        markerEls.push(shapeHtml);
        hoverPts.push({ ...p, _isBaseMode: isBaseMode, svgX: cx, svgY: cy, _barSlotIdx: slotIdx, color: col, _starMeta: starMeta });
    });
    els.push(...linkEls, ...markerEls, ...actualStarEls);

    if (pts.length === 0) {
        els.push(`<text x="${((PX0 + PLOT_X_MAX) / 2).toFixed(1)}" y="${((PY_TOP + PY_BOT) / 2).toFixed(1)}" text-anchor="middle" fill="#94a3b8" font-size="11" font-weight="600" font-family="ui-monospace, monospace">No trade rows selected &mdash; check rows in Per-Trajectory Ratchet Replay below to plot</text>`);
    }

    // Axis captions
    const xCaption = isTradeBars
        ? `Trades Sorted by Peak MFE % (${barOrderedPts.length} trade${barOrderedPts.length === 1 ? '' : 's'})`
        : `Peak Profit MFE (%) During Hold [${_formatRatchetTick(minX, true)} .. ${_formatRatchetTick(maxX, true)}] &rarr;`;
    const yCaption = isDropFloor
        ? `Drawdown From Peak (${_formatRatchetTick(minY, false)} .. 0%, Drop Downward)`
        : (isTradeBars
            ? `${isBaseMode ? 'Peak MFE vs In-Place Kept P/L %' : 'Peak MFE vs What-If Kept P/L %'} [${_formatRatchetTick(minY, true)} .. ${_formatRatchetTick(maxY, true)}]`
            : `${isBaseMode ? 'In-Place Exit / Retained P/L %' : 'What-If Exit / Retained P/L %'} [${_formatRatchetTick(minY, true)} .. ${_formatRatchetTick(maxY, true)}]`);
    const rightColTitle = isTradeBars
        ? 'Trade Bar Legend'
        : (isBaseMode ? 'In-Place Ratchet Tiers' : 'What-If Ratchet Tiers');
    els.push(`<text x="${((PX0 + PLOT_X_MAX) / 2).toFixed(1)}" y="${PY_BOT + 32}" text-anchor="middle" fill="#64748b" font-size="9.5" font-weight="600" font-family="ui-monospace, monospace">${xCaption}</text>`);
    els.push(`<text x="${BADGE_X + BADGE_W / 2}" y="${PY_BOT + 32}" text-anchor="middle" fill="#64748b" font-size="9.2" font-family="ui-monospace, monospace">${rightColTitle}</text>`);
    els.push(`<text x="${PX0 + 8}" y="${PY_TOP - 10}" fill="#94a3b8" font-size="9.5" font-weight="700" font-family="ui-monospace, monospace">${yCaption}</text>`);

    _ratchetScatterHoverState = {
        W, H, PX0, PLOT_X_MAX, PY_TOP, PY_BOT, PLOT_W, PLOT_H,
        minX, maxX, minY, maxY, isDropFloor, isEnvelope, isTradeBars, isBaseMode,
        barSlotByRowIdx, barWidthPx,
        points: hoverPts,
    };

    // Highlighted Actual Exit star layer (renders above scatter markers)
    els.push(`<g id="ratchetActualStarFocusLayer" style="pointer-events:none;">${_renderRatchetActualStarFocusInnerHtml(_ratchetScatterHoverState)}</g>`);

    // Hover crosshair overlay
    els.push(`<g id="ratchetScatterCrosshair" style="display:none;pointer-events:none;">
        <line id="ratchetScatterCrossV" x1="0" y1="${PY_TOP}" x2="0" y2="${PY_BOT}" stroke="#94a3b8" stroke-width="1" stroke-dasharray="3,3"/>
        <line id="ratchetScatterCrossH" x1="${PX0}" y1="0" x2="${PLOT_X_MAX}" y2="0" stroke="#94a3b8" stroke-width="1" stroke-dasharray="3,3"/>
        <circle id="ratchetScatterCrossDot" cx="0" cy="0" r="7.5" fill="none" stroke="#f8fafc" stroke-width="1.6"/>
    </g>`);

    const cursorStyle = _ratchetDragState.active ? 'grabbing' : 'grab';
    const ctxAttr = hoverPts.length ? ' oncontextmenu="onRatchetScatterContextMenu(event)"' : '';
    return `<svg id="ratchetScatterSvg" viewBox="0 0 ${W} ${H}" style="cursor:${cursorStyle};touch-action:none;" class="w-full h-auto block select-none" onmousedown="onRatchetScatterMouseDown(event)" ondblclick="onRatchetScatterDblClick(event)" onmousemove="onRatchetScatterHover(event)" onmouseleave="onRatchetScatterLeave()"${ctxAttr}>${els.join('')}</svg>`;
}

const _RATCHET_READOUT_DEFAULT_HTML = '<span class="text-slate-400">Hover any marker to inspect &middot; <strong class="text-slate-300">Drag</strong> to pan &middot; <strong class="text-slate-300">Scroll / +/-</strong> to zoom &middot; <strong class="text-slate-300">Double-click / Reset</strong> &middot; <strong class="text-slate-300">Right-click</strong> a marker to <strong class="text-slate-200">Visualize Trade</strong>.</span>';

function _buildRatchetScaleControlsHtml(scatterMeta) {
    const toggleBtn = (active, onClickJs, label) => {
        const cls = active
            ? 'bg-cyan-600/30 border-cyan-400 text-white font-semibold'
            : 'bg-slate-900 border-slate-700/80 text-cyan-200 hover:border-cyan-400/60 hover:text-white';
        return `<button type="button" onclick="${onClickJs}" class="px-2 py-0.5 rounded border text-[10px] mono transition whitespace-nowrap cursor-pointer ${cls}">${label}</button>`;
    };
    const isCustom = Boolean(scatterMeta && scatterMeta.isCustomPanZoom);
    const zPct = scatterMeta && Number.isFinite(scatterMeta.zoomPct) ? scatterMeta.zoomPct : 100;
    const resetCls = isCustom
        ? 'bg-amber-500/20 border-amber-400/70 text-amber-200 hover:bg-amber-500/30 font-semibold'
        : 'bg-slate-900 border-slate-700/80 text-slate-400 hover:border-cyan-400/60 hover:text-white';
    return `
        <span class="text-[9.5px] uppercase text-slate-500 mono font-bold">Scale:</span>
        ${toggleBtn(_ratchetZoomMode === 'focus' && !isCustom, "setRatchetZoomMode('focus')", 'Focus')}
        ${toggleBtn(_ratchetZoomMode === 'z25' && !isCustom, "setRatchetZoomMode('z25')", '-5%..+25%')}
        ${toggleBtn(_ratchetZoomMode === 'z50' && !isCustom, "setRatchetZoomMode('z50')", '-5%..+50%')}
        ${toggleBtn(_ratchetZoomMode === 'full' && !isCustom, "setRatchetZoomMode('full')", 'Full')}
        <span class="text-slate-700 mx-0.5">|</span>
        <button type="button" onclick="zoomRatchetScatter(1.35)" title="Zoom out" class="px-1.5 py-0.5 rounded border bg-slate-900 border-slate-700/80 text-cyan-200 hover:border-cyan-400/60 hover:text-white text-[10px] mono font-bold transition cursor-pointer">&minus;</button>
        <button type="button" onclick="resetRatchetScatterPanZoom()" title="Reset pan &amp; zoom to active preset scale (or double-click chart)" class="px-2 py-0.5 rounded border text-[10px] mono transition whitespace-nowrap cursor-pointer ${resetCls}">${isCustom ? `Reset (${zPct}%)` : '100%'}</button>
        <button type="button" onclick="zoomRatchetScatter(1 / 1.35)" title="Zoom in" class="px-1.5 py-0.5 rounded border bg-slate-900 border-slate-700/80 text-cyan-200 hover:border-cyan-400/60 hover:text-white text-[10px] mono font-bold transition cursor-pointer">+</button>
    `;
}

function _buildRatchetClipBadgeHtml(scatterMeta) {
    if (!scatterMeta || !(scatterMeta.clippedCount > 0)) return '';
    return `<button type="button" onclick="setRatchetZoomMode('full')" class="px-2 py-0.5 rounded bg-amber-500/15 hover:bg-amber-500/25 text-amber-300 border border-amber-500/40 text-[10px] mono transition cursor-pointer" title="Outlier points pinned to border edge — click to view Full range">${scatterMeta.clippedCount} outlier${scatterMeta.clippedCount === 1 ? '' : 's'} &gt; window &middot; Full</button>`;
}

function _buildRatchetResetChartBtnHtml(scatterMeta) {
    const isCustom = Boolean(scatterMeta && scatterMeta.isCustomPanZoom);
    const hasChanges = isCustom || _ratchetZoomMode !== 'focus' || Boolean(_ratchetTraceState && _ratchetTraceState.active);
    const btnCls = hasChanges
        ? 'bg-slate-900/95 hover:bg-cyan-950/90 border-amber-400/70 text-amber-200 hover:border-cyan-400 hover:text-white shadow-md shadow-black/40'
        : 'bg-slate-900/90 hover:bg-slate-800 border-slate-700/80 text-cyan-200 hover:border-cyan-400/60 hover:text-white shadow-sm shadow-black/30';
    return `<button id="btnRatchetResetChart" type="button" onclick="resetRatchetChart()" onmousedown="event.stopPropagation()" title="Reset chart pan, zoom, and active trace line (or double-click plot to reset zoom)" class="px-2.5 py-0.5 rounded border text-[10px] font-semibold mono transition whitespace-nowrap cursor-pointer ${btnCls}">&#8634; Reset Chart</button>`;
}

function _buildRatchetExitReasonTotalsHtml(scatterMeta) {
    const pts = (scatterMeta && Array.isArray(scatterMeta.pts)) ? scatterMeta.pts : [];
    const isBaseMode = Boolean(scatterMeta && scatterMeta.isBaseMode);
    const ptOut = (scatterMeta && typeof scatterMeta.ptOut === 'function')
        ? scatterMeta.ptOut
        : (p) => _getRatchetPointOutcome(p, isBaseMode);

    const buckets = [
        {
            key: 'ratchet_triggered',
            label: 'Ratchet',
            fullLabel: 'Ratchet Trigger',
            iconHtml: '<span class="w-2 h-2 rotate-45 bg-emerald-500 inline-block shrink-0"></span>',
            countCls: 'text-emerald-300',
            count: 0,
            dollars: 0,
            pctSum: 0,
        },
        {
            key: 'breakeven_locked',
            label: 'BE',
            fullLabel: 'Break-Even Lock',
            iconHtml: '<span class="w-2 h-2 bg-sky-400 inline-block shrink-0"></span>',
            countCls: 'text-sky-300',
            count: 0,
            dollars: 0,
            pctSum: 0,
        },
        {
            key: 'held_safe',
            label: 'Safe',
            fullLabel: 'Held Safe',
            iconHtml: '<span class="w-2 h-2 rounded-full bg-indigo-400 inline-block shrink-0"></span>',
            countCls: 'text-indigo-300',
            count: 0,
            dollars: 0,
            pctSum: 0,
        },
        {
            key: 'profit_target',
            label: 'Target',
            fullLabel: 'Profit Target',
            iconHtml: '<span class="text-amber-400 leading-none shrink-0">&#9733;</span>',
            countCls: 'text-amber-300',
            count: 0,
            dollars: 0,
            pctSum: 0,
        },
        {
            key: 'stop_loss',
            label: 'Stop/Loss',
            fullLabel: 'Stop/Loss',
            iconHtml: '<span class="w-2 h-2 rounded-full bg-rose-400 inline-block shrink-0"></span>',
            countCls: 'text-rose-300',
            count: 0,
            dollars: 0,
            pctSum: 0,
            slSubCount: 0,
            unarmedSubCount: 0,
        },
    ];
    const bucketMap = {
        ratchet_triggered: buckets[0],
        breakeven_locked: buckets[1],
        held_safe: buckets[2],
        profit_target: buckets[3],
        stop_loss: buckets[4],
        unarmed_loss: buckets[4],
    };

    pts.forEach((p) => {
        const out = ptOut(p);
        const zoneKey = out && out.zone ? String(out.zone) : 'held_safe';
        const b = bucketMap[zoneKey] || buckets[2];
        const dol = Number(out && out.pnlDollars);
        const pct = Number(out && out.pnlPct);
        b.count += 1;
        if (Number.isFinite(dol)) b.dollars += dol;
        if (Number.isFinite(pct)) b.pctSum += pct;
        if (b === buckets[4]) {
            if (zoneKey === 'unarmed_loss') b.unarmedSubCount += 1;
            else b.slSubCount += 1;
        }
    });

    const fmtDol = (v) => `${v >= 0 ? '+' : '-'}$${Math.abs(v).toFixed(2)}`;
    const pillsHtml = buckets.map((b) => {
        const hasAny = b.count > 0;
        const dolCls = b.dollars >= 0 ? 'text-emerald-300' : 'text-rose-300';
        const avgPct = hasAny ? (b.pctSum / b.count) : 0;
        let subNote = '';
        if (b === buckets[4] && hasAny && b.unarmedSubCount > 0) {
            subNote = ` (${b.slSubCount} SL / ${b.unarmedSubCount} Unarmed Loss)`;
        }
        const tip = hasAny
            ? `${b.fullLabel}: ${b.count} trade${b.count === 1 ? '' : 's'}${subNote} · Total ${fmtDol(b.dollars)} · Avg ${avgPct >= 0 ? '+' : ''}${avgPct.toFixed(2)}%`
            : `${b.fullLabel}: 0 selected trades`;
        return `<span title="${escSvg(tip)}" class="inline-flex items-center gap-1 px-1.5 py-0.5 rounded bg-slate-900/90 border border-slate-800 ${hasAny ? '' : 'opacity-45'}">${b.iconHtml}<span class="text-slate-300">${b.label}</span><strong class="${hasAny ? b.countCls : 'text-slate-500'}">${b.count}</strong>${hasAny ? `<span class="${dolCls} font-semibold">(${fmtDol(b.dollars)})</span>` : ''}</span>`;
    }).join('');

    return `<span class="text-[9.5px] uppercase text-slate-500 font-bold whitespace-nowrap">${isBaseMode ? 'In-Place' : 'What-If'} Totals (${pts.length}):</span>${pillsHtml}`;
}

function _rerenderRatchetScatterOnly() {
    if (!latestAnalyzeRatchet || _analyzeDayMode !== 'ratchet') return;
    const svgWrap = document.getElementById('ratchetScatterSvgWrap');
    if (!svgWrap) {
        renderAnalyzeRatchetModal();
        return;
    }
    const meta = _computeRatchetScatterViewMeta(latestAnalyzeRatchet);
    svgWrap.innerHTML = renderAnalyzeRatchetScatterSvg(latestAnalyzeRatchet, meta);
    const clipSlot = document.getElementById('ratchetClipBadgeSlot');
    if (clipSlot) clipSlot.innerHTML = _buildRatchetClipBadgeHtml(meta);
    const traceSlot = document.getElementById('ratchetTraceStatusSlot');
    if (traceSlot) traceSlot.innerHTML = _buildRatchetTraceStatusHtml();
    const scaleSlot = document.getElementById('ratchetScaleControlsSlot');
    if (scaleSlot) scaleSlot.innerHTML = _buildRatchetScaleControlsHtml(meta);
    const totalsSlot = document.getElementById('ratchetExitReasonTotalsSlot');
    if (totalsSlot) totalsSlot.innerHTML = _buildRatchetExitReasonTotalsHtml(meta);
    const resetSlot = document.getElementById('ratchetResetChartSlot');
    if (resetSlot) resetSlot.innerHTML = _buildRatchetResetChartBtnHtml(meta);
    _attachRatchetScatterEvents();
}

function _buildRatchetTraceSequence(r) {
    if (!r) return [];
    const isBaseMode = _ratchetParmsView === 'baseline';
    const out = _getRatchetPointOutcome(r, isBaseMode);
    const exitIso = isBaseMode ? (r.base_sell_utc || r.sell_utc) : r.sell_utc;
    const exitMs = exitIso ? Date.parse(exitIso) : NaN;
    const exitPt = {
        timestamp: exitIso || null,
        pnl_pct: Number(Number(out.pnlPct || 0).toFixed(2)),
        peak_pnl_pct: Number(Number(out.peakPct || 0).toFixed(2)),
        dd_pct: Number(Number(out.ddPct || 0).toFixed(2)),
    };

    const hist = Array.isArray(r.history) ? r.history.slice() : [];
    hist.sort((a, b) => {
        const ta = a && a.timestamp ? Date.parse(a.timestamp) : 0;
        const tb = b && b.timestamp ? Date.parse(b.timestamp) : 0;
        return ta - tb;
    });
    const rawSeq = [];
    let runPeak = null;
    for (let i = 0; i < hist.length; i++) {
        const h = hist[i];
        if (!h || h.pnl_pct == null) continue;
        const ptMs = h.timestamp ? Date.parse(h.timestamp) : NaN;
        if (Number.isFinite(exitMs) && Number.isFinite(ptMs) && ptMs > exitMs) {
            break;
        }
        const pnl = Number(h.pnl_pct);
        if (!Number.isFinite(pnl)) continue;
        let pk = h.peak_pnl_pct != null ? Number(h.peak_pnl_pct) : null;
        let dd = h.dd_pct != null ? Number(h.dd_pct) : null;
        if (pk == null || !Number.isFinite(pk) || dd == null || !Number.isFinite(dd)) {
            runPeak = runPeak === null ? pnl : Math.max(runPeak, pnl);
            pk = runPeak;
            const pf = 1 + pk / 100;
            const cf = 1 + pnl / 100;
            dd = (pf > 0 && cf < pf) ? ((pf - cf) / pf) * 100 : 0;
        } else {
            runPeak = runPeak === null ? pk : Math.max(runPeak, pk);
        }
        rawSeq.push({
            timestamp: h.timestamp || null,
            pnl_pct: Number(pnl.toFixed(2)),
            peak_pnl_pct: Number(pk.toFixed(2)),
            dd_pct: Number(dd.toFixed(2)),
        });
    }
    if (!rawSeq.length) {
        rawSeq.push({ timestamp: r.buy_utc || null, pnl_pct: 0, peak_pnl_pct: 0, dd_pct: 0 });
        if (exitPt.peak_pnl_pct !== 0) {
            rawSeq.push({ timestamp: null, pnl_pct: exitPt.peak_pnl_pct, peak_pnl_pct: exitPt.peak_pnl_pct, dd_pct: 0 });
        }
        rawSeq.push(exitPt);
    } else {
        const lastRaw = rawSeq[rawSeq.length - 1];
        if (
            Math.abs(lastRaw.dd_pct - exitPt.dd_pct) >= 0.02 ||
            Math.abs(lastRaw.peak_pnl_pct - exitPt.peak_pnl_pct) >= 0.02 ||
            Math.abs(lastRaw.pnl_pct - exitPt.pnl_pct) >= 0.02
        ) {
            rawSeq.push(exitPt);
        }
    }
    // Coalesce consecutive nearly-identical dots so every step draws a visible line segment
    const compact = [];
    for (let i = 0; i < rawSeq.length; i++) {
        const pt = rawSeq[i];
        const isFirst = i === 0;
        const isLast = i === rawSeq.length - 1;
        if (isFirst || isLast) {
            if (isLast && compact.length) {
                const prev = compact[compact.length - 1];
                if (Math.abs(pt.dd_pct - prev.dd_pct) < 0.02 && Math.abs(pt.peak_pnl_pct - prev.peak_pnl_pct) < 0.02 && Math.abs(pt.pnl_pct - prev.pnl_pct) < 0.02) {
                    compact[compact.length - 1] = pt;
                    continue;
                }
            }
            compact.push(pt);
            continue;
        }
        const prev = compact[compact.length - 1];
        if (Math.abs(pt.dd_pct - prev.dd_pct) >= 0.05 || Math.abs(pt.peak_pnl_pct - prev.peak_pnl_pct) >= 0.05 || Math.abs(pt.pnl_pct - prev.pnl_pct) >= 0.05) {
            compact.push(pt);
        }
    }
    if (compact.length > 90) {
        const stride = Math.ceil(compact.length / 88);
        const reduced = [];
        for (let i = 0; i < compact.length; i += stride) reduced.push(compact[i]);
        if (reduced[reduced.length - 1] !== compact[compact.length - 1]) {
            reduced.push(compact[compact.length - 1]);
        }
        return reduced;
    }
    return compact;
}

function _renderRatchetTraceLayerInnerHtml(st) {
    if (!_ratchetTraceState.active || !st || !Array.isArray(_ratchetTraceState.points) || !_ratchetTraceState.points.length) {
        return '';
    }
    const pts = _ratchetTraceState.points;
    const maxIdx = Math.max(0, Math.min(pts.length - 1, Number(_ratchetTraceState.visibleSegs || 0)));
    const xSpan = Math.max(1e-6, st.maxX - st.minX);
    const ySpan = Math.max(1e-6, st.maxY - st.minY);
    const fixedBarSlot = st.isTradeBars && st.barSlotByRowIdx
        ? st.barSlotByRowIdx.get(Number(_ratchetTraceState.rowIdx))
        : null;
    const toX = (p) => {
        if (st.isTradeBars && fixedBarSlot != null) {
            return st.PX0 + ((Number(fixedBarSlot) - st.minX) / xSpan) * st.PLOT_W;
        }
        return st.PX0 + ((Number(p.peak_pnl_pct || 0) - st.minX) / xSpan) * st.PLOT_W;
    };
    const toY = (p) => {
        const yVal = st.isDropFloor ? -Math.abs(Number(p.dd_pct || 0)) : Number(p.pnl_pct || 0);
        return st.PY_BOT - ((yVal - st.minY) / ySpan) * st.PLOT_H;
    };

    const coords = [];
    for (let i = 0; i <= maxIdx; i++) {
        coords.push({ x: toX(pts[i]), y: toY(pts[i]), pt: pts[i] });
    }
    const out = [];
    for (let i = 0; i < coords.length - 1; i++) {
        const a = coords[i];
        const b = coords[i + 1];
        const isNewest = i === coords.length - 2;
        const col = isNewest ? '#facc15' : '#22d3ee';
        const op = isNewest ? '0.96' : '0.78';
        const sw = isNewest ? '2.8' : '2.0';
        out.push(`<line x1="${a.x.toFixed(1)}" y1="${a.y.toFixed(1)}" x2="${b.x.toFixed(1)}" y2="${b.y.toFixed(1)}" stroke="${col}" stroke-opacity="${op}" stroke-width="${sw}" stroke-linecap="round"/>`);
    }
    for (let i = 0; i < coords.length; i++) {
        const c = coords[i];
        const isStart = i === 0;
        const isHead = i === coords.length - 1;
        if (isHead) {
            out.push(`<circle cx="${c.x.toFixed(1)}" cy="${c.y.toFixed(1)}" r="7.5" fill="none" stroke="#facc15" stroke-opacity="0.7" stroke-width="1.6"/>`);
            out.push(`<circle cx="${c.x.toFixed(1)}" cy="${c.y.toFixed(1)}" r="4.0" fill="#facc15" stroke="#020617" stroke-width="1.2"/>`);
        } else if (isStart) {
            out.push(`<circle cx="${c.x.toFixed(1)}" cy="${c.y.toFixed(1)}" r="4.2" fill="#38bdf8" stroke="#020617" stroke-width="1.2"/>`);
        } else {
            out.push(`<circle cx="${c.x.toFixed(1)}" cy="${c.y.toFixed(1)}" r="2.9" fill="#22d3ee" fill-opacity="0.9" stroke="#020617" stroke-width="0.9"/>`);
        }
    }
    if (coords.length) {
        const start = coords[0];
        out.push(`<text x="${(start.x + 6).toFixed(1)}" y="${(start.y - 5).toFixed(1)}" fill="#38bdf8" font-size="8.2" font-weight="700" font-family="ui-monospace, monospace">START</text>`);
        if (maxIdx >= pts.length - 1 && coords.length > 1) {
            const head = coords[coords.length - 1];
            out.push(`<text x="${(head.x + 6).toFixed(1)}" y="${(head.y - 6).toFixed(1)}" fill="#facc15" font-size="8.2" font-weight="700" font-family="ui-monospace, monospace">END</text>`);
        }
    }
    return out.join('');
}

function _buildRatchetTraceStatusHtml() {
    if (!_ratchetTraceState.active || !_ratchetTraceState.points.length) return '';
    const pts = _ratchetTraceState.points;
    const idx = Math.max(0, Math.min(pts.length - 1, Number(_ratchetTraceState.visibleSegs || 0)));
    const cur = pts[idx];
    const done = idx >= pts.length - 1;
    let timeLbl = '';
    if (cur && cur.timestamp) {
        try {
            timeLbl = new Date(cur.timestamp).toLocaleTimeString('en-US', {
                timeZone: 'America/New_York', hour12: false, hour: '2-digit', minute: '2-digit', second: '2-digit',
            }) + ' ET';
        } catch (_) {}
    }
    const statLbl = cur
        ? `Peak ${cur.peak_pnl_pct >= 0 ? '+' : ''}${Number(cur.peak_pnl_pct).toFixed(1)}% · DD -${Number(cur.dd_pct).toFixed(1)}% · P/L ${cur.pnl_pct >= 0 ? '+' : ''}${Number(cur.pnl_pct).toFixed(1)}%`
        : '';
    return `
        <span class="inline-flex items-center gap-1.5 px-2 py-0.5 rounded bg-amber-500/15 border border-amber-400/50 text-[10px] mono text-amber-200">
            <span class="font-bold text-amber-300">${done ? 'Traced' : 'Tracing'} ${escSvg(_ratchetTraceState.contract)}</span>
            <span class="text-slate-300">${idx + 1}/${pts.length}${timeLbl ? ` (${escSvg(timeLbl)})` : ''}</span>
            <span class="text-slate-400 hidden sm:inline">&middot; ${escSvg(statLbl)}</span>
            <button type="button" onclick="traceTradeOnRatchetChart(${Number(_ratchetTraceState.rowIdx)})" title="Replay trace from entry to exit" class="px-1.5 py-0.2 rounded bg-slate-900/90 hover:bg-slate-800 border border-slate-700 text-cyan-300 text-[9.5px] cursor-pointer">&#8634; Replay</button>
            <button type="button" onclick="clearRatchetTradeTrace()" title="Clear trace line from chart" class="px-1.5 py-0.2 rounded bg-slate-900/90 hover:bg-rose-950/60 border border-slate-700 text-slate-300 hover:text-rose-300 text-[9.5px] cursor-pointer">&times;</button>
        </span>
    `;
}

function _renderRatchetActualStarFocusInnerHtml(st) {
    if (!st || !Array.isArray(st.points) || !st.points.length) return '';
    const focusIds = [];
    const addFocusId = (val) => {
        if (val === null || val === undefined) return;
        const n = Number(val);
        if (!Number.isFinite(n) || focusIds.includes(n)) return;
        focusIds.push(n);
    };
    addFocusId(_ratchetMenuPreviewRowIdx);
    addFocusId(_ratchetHoveredRowIdx);
    addFocusId(_ratchetSelectedRowIdx);
    if (_ratchetTraceState && _ratchetTraceState.active) {
        addFocusId(_ratchetTraceState.rowIdx);
    }
    if (!focusIds.length) return '';

    const out = [];
    focusIds.forEach((rowIdx) => {
        const pt = st.points.find((item) => Number(item.index) === rowIdx);
        if (!pt || !pt._starMeta) return;
        const { actX, actY, rawActX, rawActY, actClipped } = pt._starMeta;
        const cx = pt.svgX;
        const cy = pt.svgY;
        const sameSpot = !actClipped && Math.hypot(cx - actX, cy - actY) <= 4;

        if (!sameSpot) {
            out.push(`<line x1="${actX.toFixed(1)}" y1="${actY.toFixed(1)}" x2="${cx.toFixed(1)}" y2="${cy.toFixed(1)}" stroke="#facc15" stroke-opacity="0.95" stroke-width="2.2" stroke-dasharray="5,3"/>`);
        }
        out.push(`<circle cx="${actX.toFixed(1)}" cy="${actY.toFixed(1)}" r="10.8" fill="#facc15" fill-opacity="0.18" stroke="#facc15" stroke-width="1.6"${actClipped ? ' stroke-dasharray="2,2"' : ''}/>`);
        const hiStarPts = _ratchetScatterStar(actX, actY, 8.2, 3.6);
        out.push(`<polygon points="${hiStarPts}" fill="#fde047" fill-opacity="0.98" stroke="#020617" stroke-width="1.3"/>`);

        const actPctVal = pt.actual_pnl_pct != null ? Number(pt.actual_pnl_pct) : null;
        const actPctTxt = (actPctVal != null && Number.isFinite(actPctVal))
            ? `${actPctVal >= 0 ? '+' : ''}${actPctVal.toFixed(2)}%`
            : '--';
        let suffixTxt = '';
        if (actClipped) {
            const clipMetric = st.isDropFloor
                ? `DD -${Math.abs(Number(rawActY)).toFixed(1)}%`
                : `${Number(rawActY) >= 0 ? '+' : ''}${Number(rawActY).toFixed(1)}%`;
            suffixTxt = ` (${clipMetric})`;
        }
        const lblText = `\u2605 Actual ${actPctTxt}${suffixTxt}`;
        const nearRight = actX > (st.PLOT_X_MAX - 115);
        const anchor = nearRight ? 'end' : 'start';
        const lx = nearRight ? (actX - 13) : (actX + 13);
        const ly = sameSpot
            ? (actY < (st.PY_TOP + 24) ? (actY + 20) : (actY - 14))
            : Math.max(st.PY_TOP + 12, Math.min(st.PY_BOT - 6, actY + 3));
        out.push(`<text x="${lx.toFixed(1)}" y="${ly.toFixed(1)}" text-anchor="${anchor}" fill="#fef08a" font-size="9.5" font-weight="700" font-family="ui-monospace, monospace" paint-order="stroke" stroke="#020617" stroke-width="3.5" stroke-linejoin="round">${escSvg(lblText)}</text>`);
    });
    return out.join('');
}

function _updateRatchetActualStarHighlight() {
    const focusLayer = document.getElementById('ratchetActualStarFocusLayer');
    if (focusLayer && _ratchetScatterHoverState) {
        focusLayer.innerHTML = _renderRatchetActualStarFocusInnerHtml(_ratchetScatterHoverState);
    }
}

function _updateRatchetTraceDom() {
    const layer = document.getElementById('ratchetTraceLayer');
    if (layer && _ratchetScatterHoverState) {
        layer.innerHTML = _renderRatchetTraceLayerInnerHtml(_ratchetScatterHoverState);
    }
    _updateRatchetActualStarHighlight();
    const traceSlot = document.getElementById('ratchetTraceStatusSlot');
    if (traceSlot) traceSlot.innerHTML = _buildRatchetTraceStatusHtml();
    const resetSlot = document.getElementById('ratchetResetChartSlot');
    if (resetSlot && latestAnalyzeRatchet) {
        resetSlot.innerHTML = _buildRatchetResetChartBtnHtml(_computeRatchetScatterViewMeta(latestAnalyzeRatchet));
    }
}

function clearRatchetTradeTrace(silent) {
    if (_ratchetTraceState.timerId != null) {
        clearTimeout(_ratchetTraceState.timerId);
    }
    _ratchetTraceState = {
        active: false,
        rowIdx: null,
        contract: '',
        points: [],
        visibleSegs: 0,
        delayMs: 140,
        timerId: null,
    };
    if (!silent) {
        _updateRatchetTraceDom();
    }
}

function _stepRatchetTradeTrace() {
    if (!_ratchetTraceState.active) return;
    const totalSegs = Math.max(0, _ratchetTraceState.points.length - 1);
    if (_ratchetTraceState.visibleSegs >= totalSegs) {
        _ratchetTraceState.timerId = null;
        _updateRatchetTraceDom();
        return;
    }
    _ratchetTraceState.visibleSegs += 1;
    _updateRatchetTraceDom();
    if (_ratchetTraceState.visibleSegs < totalSegs) {
        _ratchetTraceState.timerId = setTimeout(_stepRatchetTradeTrace, _ratchetTraceState.delayMs);
    } else {
        _ratchetTraceState.timerId = null;
    }
}

function traceTradeOnRatchetChart(rowIdx) {
    if (!latestAnalyzeRatchet || !Array.isArray(latestAnalyzeRatchet.rows)) return;
    const idx = Number(rowIdx);
    const r = latestAnalyzeRatchet.rows.find((item) => Number(item.index) === idx) || latestAnalyzeRatchet.rows[idx];
    if (!r) return;
    clearRatchetTradeTrace(true);
    if (_ratchetHiddenIndices.has(Number(r.index))) {
        _ratchetHiddenIndices.delete(Number(r.index));
        _syncRatchetCheckboxesUi();
    }
    const seq = _buildRatchetTraceSequence(r);
    if (!seq.length) return;
    const totalSegs = Math.max(1, seq.length - 1);
    const delayMs = Math.max(70, Math.min(240, Math.round(3200 / totalSegs)));
    _ratchetTraceState = {
        active: true,
        rowIdx: Number(r.index),
        contract: r.contract || '--',
        points: seq,
        visibleSegs: 0,
        delayMs,
        timerId: null,
    };
    _rerenderRatchetScatterOnly();
    if (seq.length > 1) {
        _ratchetTraceState.timerId = setTimeout(_stepRatchetTradeTrace, delayMs);
    }
}

function _attachRatchetScatterEvents() {
    const svg = document.getElementById('ratchetScatterSvg');
    if (svg && typeof svg.addEventListener === 'function' && !svg._jboaWheelBound) {
        svg.addEventListener('wheel', onRatchetScatterWheel, { passive: false });
        svg._jboaWheelBound = true;
    }
    if (typeof window !== 'undefined' && !window._jboaRatchetPanListenersBound && typeof document !== 'undefined') {
        window._jboaRatchetPanListenersBound = true;
        document.addEventListener('mousemove', (e) => {
            if (!_ratchetDragState.active || !latestAnalyzeRatchet || _analyzeDayMode !== 'ratchet') return;
            const st = _ratchetScatterHoverState;
            const el = document.getElementById('ratchetScatterSvg');
            if (!st || !el || typeof el.getBoundingClientRect !== 'function') return;
            const dxClient = e.clientX - _ratchetDragState.startClientX;
            const dyClient = e.clientY - _ratchetDragState.startClientY;
            if (!_ratchetDragState.moved && Math.hypot(dxClient, dyClient) < 4) return;
            _ratchetDragState.moved = true;
            const rect = el.getBoundingClientRect();
            if (!rect.width || !rect.height) return;
            const dxSvg = (dxClient / rect.width) * st.W;
            const dySvg = (dyClient / rect.height) * st.H;
            const origSpanX = _ratchetDragState.origMaxX - _ratchetDragState.origMinX;
            const origSpanY = _ratchetDragState.origMaxY - _ratchetDragState.origMinY;
            const dX = (dxSvg / st.PLOT_W) * origSpanX;
            const dY = (dySvg / st.PLOT_H) * origSpanY;
            const meta = _computeRatchetScatterViewMeta(latestAnalyzeRatchet);
            _ratchetCustomViewport = _clampRatchetCustomViewport({
                minX: _ratchetDragState.origMinX - dX,
                maxX: _ratchetDragState.origMaxX - dX,
                minY: _ratchetDragState.origMinY + dY,
                maxY: _ratchetDragState.origMaxY + dY,
            }, meta);
            _rerenderRatchetScatterOnly();
        });
        document.addEventListener('mouseup', () => {
            if (!_ratchetDragState.active) return;
            const wasMoved = _ratchetDragState.moved;
            _ratchetDragState.active = false;
            _ratchetDragState.moved = false;
            if (wasMoved) {
                _ratchetDragState.suppressCtxUntil = Date.now() + 180;
            }
            const el = document.getElementById('ratchetScatterSvg');
            if (el) el.style.cursor = 'grab';
        });
    }
}

function zoomRatchetScatter(factor) {
    if (!latestAnalyzeRatchet || _analyzeDayMode !== 'ratchet') return;
    const f = Number(factor);
    if (!Number.isFinite(f) || f <= 0) return;
    const meta = _computeRatchetScatterViewMeta(latestAnalyzeRatchet);
    const curSpanX = meta.maxX - meta.minX;
    const curSpanY = meta.maxY - meta.minY;
    const cx = (meta.minX + meta.maxX) / 2;
    const cy = (meta.minY + meta.maxY) / 2;
    const newSpanX = Math.min(meta.panMaxX - meta.panMinX, Math.max(meta.minSpanX, curSpanX * f));
    const newSpanY = Math.min(meta.panMaxY - meta.panMinY, Math.max(meta.minSpanY, curSpanY * f));
    _ratchetCustomViewport = _clampRatchetCustomViewport({
        minX: cx - newSpanX / 2,
        maxX: cx + newSpanX / 2,
        minY: cy - newSpanY / 2,
        maxY: cy + newSpanY / 2,
    }, meta);
    _rerenderRatchetScatterOnly();
}

function resetRatchetScatterPanZoom() {
    _ratchetCustomViewport = null;
    if (!document.getElementById('ratchetScatterSvgWrap')) {
        renderAnalyzeRatchetModal();
        return;
    }
    _rerenderRatchetScatterOnly();
}

function resetRatchetChart() {
    _ratchetCustomViewport = null;
    _ratchetZoomMode = 'focus';
    _ratchetHoveredRowIdx = null;
    _ratchetSelectedRowIdx = null;
    _ratchetMenuPreviewRowIdx = null;
    clearRatchetTradeTrace(true);
    if (typeof closeRatchetScatterContextMenu === 'function') {
        closeRatchetScatterContextMenu();
    }
    const readout = document.getElementById('ratchetScatterHoverReadout');
    if (readout) readout.innerHTML = _RATCHET_READOUT_DEFAULT_HTML;
    if (!document.getElementById('ratchetScatterSvgWrap')) {
        renderAnalyzeRatchetModal();
        return;
    }
    _rerenderRatchetScatterOnly();
}

function onRatchetScatterWheel(evt) {
    if (!latestAnalyzeRatchet || _analyzeDayMode !== 'ratchet') return;
    const svg = document.getElementById('ratchetScatterSvg');
    const st = _ratchetScatterHoverState;
    if (!svg || !st) return;
    const rect = svg.getBoundingClientRect();
    if (!rect.width || !rect.height) return;
    const sx = ((evt.clientX - rect.left) / rect.width) * st.W;
    const sy = ((evt.clientY - rect.top) / rect.height) * st.H;
    if (sx < st.PX0 || sx > st.PLOT_X_MAX || sy < st.PY_TOP || sy > st.PY_BOT) return;
    if (typeof evt.preventDefault === 'function') evt.preventDefault();
    if (typeof evt.stopPropagation === 'function') evt.stopPropagation();

    const meta = _computeRatchetScatterViewMeta(latestAnalyzeRatchet);
    const factor = evt.deltaY < 0 ? 0.82 : 1.22;
    const relX = Math.max(0, Math.min(1, (sx - st.PX0) / st.PLOT_W));
    const relY = Math.max(0, Math.min(1, (st.PY_BOT - sy) / st.PLOT_H));

    const curSpanX = meta.maxX - meta.minX;
    const curSpanY = meta.maxY - meta.minY;
    const anchorX = meta.minX + relX * curSpanX;
    const anchorY = meta.minY + relY * curSpanY;

    const newSpanX = Math.min(meta.panMaxX - meta.panMinX, Math.max(meta.minSpanX, curSpanX * factor));
    const newSpanY = Math.min(meta.panMaxY - meta.panMinY, Math.max(meta.minSpanY, curSpanY * factor));

    const nextMinX = anchorX - relX * newSpanX;
    const nextMinY = anchorY - relY * newSpanY;

    _ratchetCustomViewport = _clampRatchetCustomViewport({
        minX: nextMinX,
        maxX: nextMinX + newSpanX,
        minY: nextMinY,
        maxY: nextMinY + newSpanY,
    }, meta);
    _rerenderRatchetScatterOnly();
}

function onRatchetScatterMouseDown(evt) {
    if (!evt || evt.button !== 0 || !latestAnalyzeRatchet || _analyzeDayMode !== 'ratchet') return;
    const svg = document.getElementById('ratchetScatterSvg');
    const st = _ratchetScatterHoverState;
    if (!svg || !st) return;
    const rect = svg.getBoundingClientRect();
    if (!rect.width || !rect.height) return;
    const sx = ((evt.clientX - rect.left) / rect.width) * st.W;
    const sy = ((evt.clientY - rect.top) / rect.height) * st.H;
    if (sx < st.PX0 || sx > st.PLOT_X_MAX || sy < st.PY_TOP || sy > st.PY_BOT) return;
    if (typeof closeRatchetScatterContextMenu === 'function') closeRatchetScatterContextMenu();
    const meta = _computeRatchetScatterViewMeta(latestAnalyzeRatchet);
    _ratchetDragState = {
        active: true,
        startClientX: evt.clientX,
        startClientY: evt.clientY,
        origMinX: meta.minX,
        origMaxX: meta.maxX,
        origMinY: meta.minY,
        origMaxY: meta.maxY,
        moved: false,
        suppressCtxUntil: _ratchetDragState.suppressCtxUntil || 0,
    };
    svg.style.cursor = 'grabbing';
}

function onRatchetScatterDblClick(evt) {
    if (!latestAnalyzeRatchet || _analyzeDayMode !== 'ratchet') return;
    const svg = document.getElementById('ratchetScatterSvg');
    const st = _ratchetScatterHoverState;
    if (svg && st && evt) {
        const rect = svg.getBoundingClientRect();
        if (rect.width && rect.height) {
            const sx = ((evt.clientX - rect.left) / rect.width) * st.W;
            const sy = ((evt.clientY - rect.top) / rect.height) * st.H;
            if (sx < st.PX0 || sx > st.PLOT_X_MAX || sy < st.PY_TOP || sy > st.PY_BOT) return;
        }
    }
    resetRatchetScatterPanZoom();
}

function onRatchetScatterHover(evt) {
    if (_ratchetDragState.active && _ratchetDragState.moved) return;
    const st = _ratchetScatterHoverState;
    const svg = document.getElementById('ratchetScatterSvg');
    const grp = document.getElementById('ratchetScatterCrosshair');
    const readout = document.getElementById('ratchetScatterHoverReadout');
    if (!st || !svg || !grp || !st.points.length) return;
    const rect = svg.getBoundingClientRect();
    if (!rect.width || !rect.height) return;
    const sx = ((evt.clientX - rect.left) / rect.width) * st.W;
    const sy = ((evt.clientY - rect.top) / rect.height) * st.H;
    if (sx < st.PX0 - 10 || sx > st.PLOT_X_MAX + 12) {
        onRatchetScatterLeave();
        return;
    }
    const pointDist = (pt) => st.isTradeBars
        ? Math.hypot((sx - pt.svgX) * 1.8, (sy - pt.svgY) * 0.25)
        : Math.hypot(sx - pt.svgX, sy - pt.svgY);
    let best = st.points[0];
    let bestDist = pointDist(best);
    for (let i = 1; i < st.points.length; i++) {
        const d = pointDist(st.points[i]);
        if (d < bestDist) {
            bestDist = d;
            best = st.points[i];
        }
    }
    grp.style.display = '';
    const vEl = document.getElementById('ratchetScatterCrossV');
    const hEl = document.getElementById('ratchetScatterCrossH');
    const dEl = document.getElementById('ratchetScatterCrossDot');
    if (vEl) { vEl.setAttribute('x1', best.svgX.toFixed(1)); vEl.setAttribute('x2', best.svgX.toFixed(1)); }
    if (hEl) { hEl.setAttribute('y1', best.svgY.toFixed(1)); hEl.setAttribute('y2', best.svgY.toFixed(1)); }
    if (dEl) { dEl.setAttribute('cx', best.svgX.toFixed(1)); dEl.setAttribute('cy', best.svgY.toFixed(1)); dEl.setAttribute('stroke', best.color || '#f8fafc'); }
    _ratchetHoveredRowIdx = Number(best.index);
    _updateRatchetActualStarHighlight();
    if (readout) {
        const isBaseMode = Boolean(st.isBaseMode || best._isBaseMode);
        const out = _getRatchetPointOutcome(best, isBaseMode);
        const simCls = out.pnlPct >= 0 ? 'text-emerald-400' : 'text-rose-400';
        const actCls = Number(best.actual_pnl_pct || 0) >= 0 ? 'text-emerald-300' : 'text-rose-300';
        readout.innerHTML = `
            <strong class="text-white">${escSvg(best.contract)}</strong>
            <span class="text-slate-500 mx-1">&middot;</span>
            <span class="text-slate-400">${escSvg(best.source_label)}</span>
            <span class="text-slate-500 mx-1">&middot;</span>
            <span>Peak <strong class="text-emerald-300">${out.peakPct >= 0 ? '+' : ''}${out.peakPct.toFixed(2)}%</strong></span>
            <span class="text-slate-500 mx-1">&middot;</span>
            <span>Exit DD <strong class="text-amber-300">-${out.ddPct.toFixed(2)}%</strong></span>
            <span class="text-slate-500 mx-1">&middot;</span>
            <span>${isBaseMode ? 'In-Place Exit' : 'What-If Exit'} <strong class="${simCls}">${out.pnlPct >= 0 ? '+' : ''}${out.pnlPct.toFixed(2)}%</strong></span>
            <span class="text-slate-500 mx-1">&middot;</span>
            <span>Actual/End <strong class="${actCls}">${Number(best.actual_pnl_pct) >= 0 ? '+' : ''}${Number(best.actual_pnl_pct).toFixed(2)}%</strong></span>
            ${out.tierLabel ? `<span class="text-slate-500 mx-1">&middot;</span><span class="text-emerald-300">${escSvg(out.tierLabel)}</span>` : ''}
            ${out.volSigma != null ? `<span class="text-slate-500 mx-1">&middot;</span><span class="text-slate-300">&sigma;=${Number(out.volSigma).toFixed(2)}% x${Number(out.adaptMult || 1).toFixed(2)}</span>` : ''}
            <span class="text-slate-500 mx-1">&middot;</span>
            <span class="text-slate-400">Right-click &rarr; Visualize</span>
        `;
    }
}

function onRatchetScatterLeave() {
    const grp = document.getElementById('ratchetScatterCrosshair');
    const readout = document.getElementById('ratchetScatterHoverReadout');
    if (grp) grp.style.display = 'none';
    if (readout) readout.innerHTML = _RATCHET_READOUT_DEFAULT_HTML;
    _ratchetHoveredRowIdx = null;
    _updateRatchetActualStarHighlight();
}

function onRatchetRowHover(rowIdx) {
    const grp = document.getElementById('ratchetScatterCrosshair');
    const st = _ratchetScatterHoverState;
    if (rowIdx === null || rowIdx === undefined) {
        _ratchetHoveredRowIdx = null;
        if (grp) grp.style.display = 'none';
        _updateRatchetActualStarHighlight();
        return;
    }
    const idx = Number(rowIdx);
    _ratchetHoveredRowIdx = Number.isFinite(idx) ? idx : null;
    if (st && Array.isArray(st.points) && grp) {
        const pt = st.points.find((item) => Number(item.index) === idx);
        if (pt) {
            grp.style.display = '';
            const vEl = document.getElementById('ratchetScatterCrossV');
            const hEl = document.getElementById('ratchetScatterCrossH');
            const dEl = document.getElementById('ratchetScatterCrossDot');
            if (vEl) { vEl.setAttribute('x1', pt.svgX.toFixed(1)); vEl.setAttribute('x2', pt.svgX.toFixed(1)); }
            if (hEl) { hEl.setAttribute('y1', pt.svgY.toFixed(1)); hEl.setAttribute('y2', pt.svgY.toFixed(1)); }
            if (dEl) { dEl.setAttribute('cx', pt.svgX.toFixed(1)); dEl.setAttribute('cy', pt.svgY.toFixed(1)); dEl.setAttribute('stroke', pt.color || '#f8fafc'); }
        } else {
            grp.style.display = 'none';
        }
    }
    _updateRatchetActualStarHighlight();
}

function previewRatchetContextStar(rowIdx) {
    _ratchetMenuPreviewRowIdx = (rowIdx === null || rowIdx === undefined) ? null : Number(rowIdx);
    _updateRatchetActualStarHighlight();
}

function closeRatchetScatterContextMenu() {
    const menu = document.getElementById('ratchetScatterContextMenu');
    _ratchetSelectedRowIdx = null;
    _ratchetMenuPreviewRowIdx = null;
    _updateRatchetActualStarHighlight();
    if (!menu) return;
    menu.classList.add('hidden');
    menu.innerHTML = '';
}

function _resolveRatchetHoverCandidates(evt) {
    const st = _ratchetScatterHoverState;
    const svg = document.getElementById('ratchetScatterSvg');
    if (!st || !svg || !Array.isArray(st.points) || !st.points.length) return [];
    const rect = svg.getBoundingClientRect();
    if (!rect.width || !rect.height) return [];
    const sx = ((evt.clientX - rect.left) / rect.width) * st.W;
    const sy = ((evt.clientY - rect.top) / rect.height) * st.H;
    if (sx < st.PX0 - 14 || sx > st.PLOT_X_MAX + 16) return [];

    const pointDist = (pt) => st.isTradeBars
        ? Math.hypot((sx - pt.svgX) * 1.4, (sy - pt.svgY) * 0.3)
        : Math.hypot(sx - pt.svgX, sy - pt.svgY);
    const ranked = st.points
        .map((pt) => ({ pt, dist: pointDist(pt) }))
        .sort((a, b) => a.dist - b.dist);
    if (!ranked.length || ranked[0].dist > (st.isTradeBars ? 46 : 28)) return [];

    const best = ranked[0].pt;
    const out = [best];
    if (!st.isTradeBars) {
        for (let i = 1; i < ranked.length && out.length < 6; i++) {
            const cand = ranked[i];
            if (cand.dist <= 28 && Math.hypot(cand.pt.svgX - best.svgX, cand.pt.svgY - best.svgY) <= 10) {
                out.push(cand.pt);
            }
        }
    }
    return out;
}

function _openRatchetContextPopup(candidates, clientX, clientY) {
    const menu = document.getElementById('ratchetScatterContextMenu');
    if (!menu || !Array.isArray(candidates) || !candidates.length) return;
    _ratchetSelectedRowIdx = Number(candidates[0].index);
    _ratchetMenuPreviewRowIdx = null;
    _updateRatchetActualStarHighlight();
    const fmtPct = (v) => (v == null || !Number.isFinite(Number(v)))
        ? '--'
        : `${Number(v) >= 0 ? '+' : ''}${Number(v).toFixed(2)}%`;

    let html = '';
    if (candidates.length === 1) {
        const pt = candidates[0];
        const idx = Number(pt.index);
        const actVal = pt.actual_pnl_pct != null ? Number(pt.actual_pnl_pct) : null;
        const actCls = actVal == null ? 'text-slate-300' : (actVal >= 0 ? 'text-emerald-300' : 'text-rose-300');
        const peakVal = pt.peak_pnl_pct != null ? pt.peak_pnl_pct : pt.max_mfe_pct;
        html += `
            <div class="px-3 py-1.5 border-b border-slate-800/90">
                <div class="text-[11px] font-bold text-white truncate">${escSvg(pt.contract || '--')}</div>
                <div class="text-[9.5px] text-slate-400 flex items-center justify-between gap-2 mt-0.5">
                    <span>${escSvg(pt.source_label || '--')}</span>
                    <span class="${actCls}">Actual ${fmtPct(actVal)} &middot; Peak ${fmtPct(peakVal)}</span>
                </div>
            </div>
            <button type="button" role="menuitem" onclick="closeRatchetScatterContextMenu(); visualizeTradeFromRatchet(${idx})" class="w-full text-left px-3 py-2 text-cyan-300 hover:bg-cyan-600/20 hover:text-white flex items-center justify-between gap-2 transition cursor-pointer font-semibold">
                <span>Visualize Trade</span>
                <span class="text-xs">&rarr;</span>
            </button>
            <button type="button" role="menuitem" onclick="closeRatchetScatterContextMenu(); openExitDetailsFromRatchet(${idx})" class="w-full text-left px-3 py-2 text-sky-300 hover:bg-sky-600/20 hover:text-white flex items-center justify-between gap-2 transition cursor-pointer font-semibold border-t border-slate-800/70">
                <span>Exit Details</span>
                <span class="text-xs">&rarr;</span>
            </button>
            <button type="button" role="menuitem" onclick="closeRatchetScatterContextMenu(); traceTradeOnRatchetChart(${idx})" class="w-full text-left px-3 py-2 text-emerald-300 hover:bg-emerald-600/20 hover:text-white flex items-center justify-between gap-2 transition cursor-pointer font-semibold border-t border-slate-800/70">
                <span>Trace trade</span>
                <span class="text-xs">&#8627;</span>
            </button>
        `;
        if (FINDBEST_ENABLED && pt.source_kind === 'executed_trade') {
            html += `
                <button type="button" role="menuitem" onclick="closeRatchetScatterContextMenu(); openFindBestFromRatchet(${idx})" class="w-full text-left px-3 py-2 text-amber-300 hover:bg-amber-600/20 hover:text-white flex items-center justify-between gap-2 transition cursor-pointer font-semibold border-t border-slate-800/70">
                    <span>Find Best</span>
                    <span class="text-xs">&rarr;</span>
                </button>
            `;
        }
    } else {
        const primary = candidates[0];
        html += `<div class="px-3 py-1.5 border-b border-slate-800/90 text-[9.5px] uppercase tracking-wider text-slate-400 font-bold">${candidates.length} Overlapping Markers &middot; Actions</div>`;
        html += candidates.map((pt) => {
            const idx = Number(pt.index);
            const actVal = pt.actual_pnl_pct != null ? Number(pt.actual_pnl_pct) : null;
            const actCls = actVal == null ? 'text-slate-300' : (actVal >= 0 ? 'text-emerald-300' : 'text-rose-300');
            return `
                <div onmouseenter="previewRatchetContextStar(${idx})" onmouseleave="previewRatchetContextStar(null)" class="flex items-center border-b border-slate-800/40 last:border-b-0">
                    <button type="button" role="menuitem" onclick="closeRatchetScatterContextMenu(); visualizeTradeFromRatchet(${idx})" class="flex-1 min-w-0 text-left px-3 py-1.5 text-cyan-300 hover:bg-cyan-600/20 hover:text-white flex items-center justify-between gap-2 transition cursor-pointer">
                        <span class="truncate">
                            <span class="font-semibold">${escSvg(pt.contract || '--')}</span>
                            <span class="text-[9.5px] text-slate-400 ml-1">(${escSvg(pt.source_label || '')})</span>
                        </span>
                        <span class="shrink-0 text-[10px] ${actCls}">${fmtPct(actVal)} &rarr;</span>
                    </button>
                    <button type="button" role="menuitem" onclick="closeRatchetScatterContextMenu(); openExitDetailsFromRatchet(${idx})" title="Inspect Exit Details for ${escSvg(pt.contract || '--')}" class="px-2 py-1.5 text-sky-300 hover:bg-sky-600/20 hover:text-white border-l border-slate-800/70 text-[10px] font-semibold transition cursor-pointer shrink-0">Exit</button>
                    <button type="button" role="menuitem" onclick="closeRatchetScatterContextMenu(); traceTradeOnRatchetChart(${idx})" title="Trace ${escSvg(pt.contract || '--')} on chart" class="px-2 py-1.5 text-emerald-300 hover:bg-emerald-600/20 hover:text-white border-l border-slate-800/70 text-[10px] font-semibold transition cursor-pointer shrink-0">Trace</button>
                </div>
            `;
        }).join('');
        if (FINDBEST_ENABLED && primary && primary.source_kind === 'executed_trade') {
            html += `
                <button type="button" role="menuitem" onclick="closeRatchetScatterContextMenu(); openFindBestFromRatchet(${Number(primary.index)})" class="w-full text-left px-3 py-2 text-amber-300 hover:bg-amber-600/20 hover:text-white flex items-center justify-between gap-2 transition cursor-pointer font-semibold border-t border-slate-800/70">
                    <span>Find Best (${escSvg(primary.contract || '--')})</span>
                    <span class="text-xs">&rarr;</span>
                </button>
            `;
        }
    }

    menu.innerHTML = html;
    menu.classList.remove('hidden');

    const winW = (typeof window !== 'undefined' && window.innerWidth) ? window.innerWidth : 1280;
    const winH = (typeof window !== 'undefined' && window.innerHeight) ? window.innerHeight : 720;
    const mRect = (typeof menu.getBoundingClientRect === 'function') ? menu.getBoundingClientRect() : null;
    const menuW = (mRect && mRect.width) ? mRect.width : 256;
    const menuH = (mRect && mRect.height) ? mRect.height : 120;
    const cx = Number.isFinite(Number(clientX)) ? Number(clientX) : 200;
    const cy = Number.isFinite(Number(clientY)) ? Number(clientY) : 200;
    const left = Math.max(8, Math.min(winW - menuW - 8, cx + 4));
    const top = Math.max(8, Math.min(winH - menuH - 8, cy + 4));
    menu.style.left = `${Math.round(left)}px`;
    menu.style.top = `${Math.round(top)}px`;
}

function onRatchetScatterContextMenu(evt) {
    if (_ratchetDragState.suppressCtxUntil && Date.now() < _ratchetDragState.suppressCtxUntil) {
        if (evt && typeof evt.preventDefault === 'function') evt.preventDefault();
        return;
    }
    const candidates = _resolveRatchetHoverCandidates(evt);
    if (!candidates.length) {
        closeRatchetScatterContextMenu();
        return;
    }
    if (evt && typeof evt.preventDefault === 'function') evt.preventDefault();
    if (evt && typeof evt.stopPropagation === 'function') evt.stopPropagation();
    onRatchetScatterHover(evt);
    _openRatchetContextPopup(candidates, evt.clientX, evt.clientY);
}

function onRatchetRowContextMenu(evt, rowIdx) {
    if (!latestAnalyzeRatchet || !Array.isArray(latestAnalyzeRatchet.rows)) return;
    const rows = latestAnalyzeRatchet.rows;
    const r = rows.find((item) => Number(item.index) === Number(rowIdx)) || rows[rowIdx];
    if (!r) return;
    if (evt && typeof evt.preventDefault === 'function') evt.preventDefault();
    if (evt && typeof evt.stopPropagation === 'function') evt.stopPropagation();
    _openRatchetContextPopup([r], evt.clientX, evt.clientY);
}

function _findOptionHistoryMatchForRatchetRow(r) {
    const hist = (typeof latestOptionHistory === 'object' && latestOptionHistory) ? latestOptionHistory : {};
    const openList = Array.isArray(hist.open_contracts) ? hist.open_contracts : [];
    const closedList = Array.isArray(hist.closed_contracts) ? hist.closed_contracts : [];

    let matchedKey = null;
    let matchedItem = null;
    let isClosed = true;
    if (!r) return { matchedKey, matchedItem, isClosed };

    if (r.source_kind === 'open_position' && r.contract) {
        const openHit = openList.find((c) => String(c.contract || '') === String(r.contract));
        if (openHit && openHit.contract) {
            matchedKey = `open:${openHit.contract}`;
            matchedItem = openHit;
            isClosed = false;
        }
    } else if (r.source_kind === 'executed_trade') {
        if (r.trade_id) {
            const tidHit = closedList.find((c) => String(c.trade_id || '') === String(r.trade_id));
            if (tidHit && tidHit.trade_id) {
                matchedKey = `closed:${tidHit.trade_id}`;
                matchedItem = tidHit;
            }
        }
        if (!matchedKey && r.contract) {
            const cHits = closedList.filter((c) => String(c.contract || '') === String(r.contract));
            if (cHits.length === 1 && cHits[0].trade_id) {
                matchedKey = `closed:${cHits[0].trade_id}`;
                matchedItem = cHits[0];
            } else if (cHits.length > 1) {
                const rowBuyMs = Date.parse(r.buy_utc || '');
                let bestHit = cHits[0];
                let bestDiff = Number.isFinite(rowBuyMs)
                    ? Math.abs((Date.parse(bestHit.purchased_at_utc || '') || 0) - rowBuyMs)
                    : Infinity;
                for (let i = 1; i < cHits.length; i++) {
                    const diff = Number.isFinite(rowBuyMs)
                        ? Math.abs((Date.parse(cHits[i].purchased_at_utc || '') || 0) - rowBuyMs)
                        : Infinity;
                    if (diff < bestDiff) {
                        bestDiff = diff;
                        bestHit = cHits[i];
                    }
                }
                if (bestHit && bestHit.trade_id) {
                    matchedKey = `closed:${bestHit.trade_id}`;
                    matchedItem = bestHit;
                }
            }
        }
    }
    return { matchedKey, matchedItem, isClosed };
}

function visualizeTradeFromRatchet(rowIdx) {
    if (!latestAnalyzeRatchet || !Array.isArray(latestAnalyzeRatchet.rows)) return;
    const rows = latestAnalyzeRatchet.rows;
    const r = rows.find((item) => Number(item.index) === Number(rowIdx)) || rows[rowIdx];
    if (!r) return;

    const { matchedKey } = _findOptionHistoryMatchForRatchetRow(r);

    const rawHist = Array.isArray(r.history) ? r.history : [];
    const syntheticId = String(r.trade_id || r.id || `row_${rowIdx}`);
    const previewVal = `ratchet:${syntheticId}`;
    const actPctVal = (r.actual_pnl_pct !== undefined && r.actual_pnl_pct !== null) ? Number(r.actual_pnl_pct) : null;
    const pctSuffix = (actPctVal !== null && Number.isFinite(actPctVal))
        ? `${actPctVal >= 0 ? '+' : ''}${actPctVal.toFixed(2)}%`
        : '--';

    const previewObj = {
        val: previewVal,
        label: `[RATCHET] ${r.contract || '--'} (${pctSuffix})`,
        isClosed: true,
        item: {
            trade_id: r.trade_id || syntheticId,
            contract: r.contract || '--',
            underlying: r.underlying || '',
            qty: r.qty ?? 1,
            entry_price: r.entry_price,
            exit_price: r.actual_exit_price,
            purchased_at_utc: r.buy_utc || null,
            sold_at_utc: r.sell_utc || null,
            hold_minutes: r.hold_minutes ?? 0,
            total_pnl_pct: actPctVal,
            total_pnl_dollars: (r.actual_pnl_dollars !== undefined && r.actual_pnl_dollars !== null) ? Number(r.actual_pnl_dollars) : null,
            parms_snapshot_id: r.parms_snapshot_id || null,
            history: rawHist,
        },
    };

    if (typeof setDynamicExitRatchetPreviewTarget === 'function') {
        setDynamicExitRatchetPreviewTarget(matchedKey ? null : previewObj);
    }
    if (typeof openDynamicExitRulesModal === 'function') {
        openDynamicExitRulesModal(matchedKey || previewVal, {
            returnToModalId: 'analyzeDayModal',
            returnLabel: 'Back to Ratchet Chart',
            preservePreview: !matchedKey,
        });
    }
}

async function openExitDetailsFromRatchet(rowIdx) {
    if (!latestAnalyzeRatchet || !Array.isArray(latestAnalyzeRatchet.rows)) return;
    if (typeof openClosingRulePopup !== 'function') return;
    const d = latestAnalyzeRatchet;
    const rows = d.rows;
    const r = rows.find((item) => Number(item.index) === Number(rowIdx)) || rows[rowIdx];
    if (!r) return;

    const useBaseline = _ratchetParmsView === 'baseline';
    const trigKind = useBaseline ? r.base_trigger_kind : r.opt_trigger_kind;
    const tierLabel = useBaseline ? r.base_triggered_tier_label : r.opt_triggered_tier_label;
    const simPnlPct = useBaseline ? r.base_pnl_pct : r.opt_pnl_pct;
    const simPnlDol = useBaseline ? r.base_pnl_dollars : r.opt_pnl_dollars;
    const simExitPrice = useBaseline ? r.base_exit_price : r.opt_exit_price;
    const simSellUtc = useBaseline ? r.base_sell_utc : r.sell_utc;
    const simPeakPct = useBaseline ? r.base_peak_pnl_pct : r.peak_pnl_pct;
    const simDdPct = useBaseline ? r.base_dd_at_exit_pct : r.dd_at_exit_pct;
    const simHoldMin = useBaseline ? r.base_exit_minutes : r.opt_exit_minutes;
    const simAdaptMult = useBaseline ? r.base_adapt_mult : r.adapt_mult;
    const simVolSigma = useBaseline ? r.base_vol_sigma_pct : r.vol_sigma_pct;
    const cfgSrc = useBaseline ? (d.baseline_config || {}) : (d.optimal_config || {});

    const liveCfg = (typeof _resolveActiveExitRulesConfig === 'function')
        ? _resolveActiveExitRulesConfig()
        : {
            profit_target_enabled: true, profit_target_pct: 12,
            rsi_high: 70, trailing_stop_enabled: true, trailing_activation_pct: 5, trailing_drawdown_pct: 2,
            trailing_require_negative_velocity: true, stop_loss_enabled: true, stop_loss_pct: 10,
            stop_loss_hard_pct: 20, stop_loss_consecutive_minutes: 3, min_hold_minutes: 3,
            stagnant_exit_enabled: false, stagnant_exit_minutes: 45,
            stagnant_exit_min_pnl_pct: -2, stagnant_exit_max_pnl_pct: 2,
            dynamic_breakeven_floor_pct: 0.5, dynamic_min_drawdown_floor_pct: 1.5,
            eod_flatten_enabled: false, eod_flatten_time_et: '15:50',
        };
    const mergedTiers = Array.isArray(cfgSrc.tiers_list) && cfgSrc.tiers_list.length
        ? cfgSrc.tiers_list
        : (liveCfg.dynamic_ratchet_tiers_parsed || []);
    const effCfg = {
        ...liveCfg,
        dynamic_rules_mode: 'view_and_act',
        dynamic_ratchet_tiers: cfgSrc.tiers_str || liveCfg.dynamic_ratchet_tiers || '',
        dynamic_ratchet_tiers_parsed: mergedTiers,
        dynamic_breakeven_activation_pct: cfgSrc.breakeven_activation_pct != null ? Number(cfgSrc.breakeven_activation_pct) : liveCfg.dynamic_breakeven_activation_pct,
        dynamic_vol_adapt_enabled: cfgSrc.vol_adapt_enabled != null ? Boolean(cfgSrc.vol_adapt_enabled) : liveCfg.dynamic_vol_adapt_enabled,
        dynamic_min_samples: cfgSrc.min_samples != null ? Number(cfgSrc.min_samples) : liveCfg.dynamic_min_samples,
        trailing_require_negative_velocity: cfgSrc.require_neg_vel != null ? Boolean(cfgSrc.require_neg_vel) : liveCfg.trailing_require_negative_velocity,
    };

    const fmtPct = (v) => (v == null || !Number.isFinite(Number(v))) ? '--' : `${Number(v) >= 0 ? '+' : ''}${Number(v).toFixed(2)}%`;
    const fmtDol = (v) => (v == null || !Number.isFinite(Number(v))) ? '--' : `${Number(v) >= 0 ? '+' : '-'}$${Math.abs(Number(v)).toFixed(2)}`;
    const trigNiceMap = {
        profit_target: 'Tier 1 · Fixed Profit Target',
        dynamic_trailing_stop: 'Tier 3a · Dynamic Ratchet Stop',
        dynamic_breakeven: 'Tier 3b · Break-Even Floor',
        hard_stop_loss: 'Tier 4a · Hard Stop-Loss',
        dynamic_adaptive_sl: 'Tier 4b · Dynamic Soft Stop-Loss',
        actual_close: 'Held to Actual Close',
        window_close: 'Held to Window End',
    };
    const trigLabelNice = trigNiceMap[trigKind] || String(trigKind || 'Window End');
    const viewLabel = useBaseline ? 'In-Place (Baseline)' : 'What-If (Optimal)';
    const simCls = Number(simPnlDol || 0) >= 0 ? 'text-emerald-300' : 'text-rose-300';
    const actDol = r.actual_pnl_dollars != null ? Number(r.actual_pnl_dollars) : null;
    const deltaDol = (simPnlDol != null && actDol != null) ? (Number(simPnlDol) - actDol) : null;
    const deltaCls = deltaDol == null ? 'text-slate-300' : (deltaDol >= 0 ? 'text-emerald-300' : 'text-rose-300');

    const ratchetBannerHtml = `
        <div class="p-3 rounded-xl border border-emerald-500/35 bg-emerald-950/15 space-y-1.5 text-[11px] mono">
            <div class="flex flex-wrap items-center justify-between gap-2">
                <span class="font-bold text-emerald-300 uppercase text-[10px]">Analyze &ndash; Ratchet Replay (${escSvg(viewLabel)})</span>
                <span class="px-2 py-0.5 rounded bg-slate-950 border border-slate-700 text-slate-200 text-[10px]">${escSvg(trigLabelNice)}${tierLabel ? ` &middot; ${escSvg(tierLabel)}` : ''}</span>
            </div>
            <div class="flex flex-wrap items-center justify-between gap-2 text-slate-300">
                <span>Replay P/L: <strong class="${simCls}">${fmtPct(simPnlPct)} (${fmtDol(simPnlDol)})</strong> &middot; Peak ${fmtPct(simPeakPct)} &middot; DD -${simDdPct != null ? Number(simDdPct).toFixed(2) : '0.00'}%${simAdaptMult != null ? ` &middot; x${Number(simAdaptMult).toFixed(2)}` : ''}${simVolSigma != null ? ` (&sigma;=${Number(simVolSigma).toFixed(2)}%)` : ''}</span>
                ${deltaDol != null ? `<span>&Delta; vs Actual: <strong class="${deltaCls}">${fmtDol(deltaDol)}</strong></span>` : ''}
            </div>
        </div>
    `;

    if ((r.source_kind === 'executed_trade' || r.source_kind === 'open_position')
        && (!latestOptionHistory || typeof latestOptionHistory !== 'object')
        && typeof fetch === 'function') {
        try {
            const res = await fetch(`/api/option-history?_ts=${Date.now()}`, { cache: 'no-store' });
            if (res && res.ok) {
                const oh = await res.json();
                if (oh && oh.status === 'ok') {
                    latestOptionHistory = oh;
                }
            }
        } catch (_) {}
    }

    const match = _findOptionHistoryMatchForRatchetRow(r);
    if (match.matchedItem) {
        const snapMeta = (typeof _extractContractParmsSnapshotMeta === 'function')
            ? _extractContractParmsSnapshotMeta(match.matchedItem, match.isClosed)
            : { hasSnapshot: false, snapId: r.parms_snapshot_id || null, timingLabel: '' };
        let realCfg = (typeof _resolveActiveExitRulesConfig === 'function') ? _resolveActiveExitRulesConfig() : effCfg;
        let usingTradeSnapshot = false;
        if (snapMeta.hasSnapshot && typeof _buildExitRulesConfigFromSnapshot === 'function') {
            const cacheEntry = (snapMeta.snapId && typeof _dynExitParmsSnapshotCache === 'object') ? _dynExitParmsSnapshotCache[snapMeta.snapId] : null;
            const fullSnap = (cacheEntry && cacheEntry.status === 'loaded') ? cacheEntry.snapshot : null;
            realCfg = _buildExitRulesConfigFromSnapshot(snapMeta.inlineSnap, fullSnap, realCfg);
            usingTradeSnapshot = true;
        }
        openClosingRulePopup({
            selectedContract: match.matchedItem,
            isClosed: match.isClosed,
            cfg: realCfg,
            usingTradeSnapshot,
            snapMeta,
            liveDyn: null,
            allowLogLookup: match.isClosed,
            ratchetBannerHtml,
        });
        return;
    }

    const numDd = simDdPct != null ? Number(simDdPct) : 0;
    const numPk = simPeakPct != null ? Number(simPeakPct) : 0;
    const numPnl = simPnlPct != null ? Number(simPnlPct) : 0;
    const multTag = simAdaptMult != null ? `[dynamic:x${Number(simAdaptMult).toFixed(2)}]` : '';
    let synthReason = 'ratchet_window_close';
    if (trigKind === 'profit_target') {
        synthReason = `profit_target(+${effCfg.profit_target_pct.toFixed(1)}%)`;
    } else if (trigKind === 'dynamic_trailing_stop') {
        let limDd = effCfg.trailing_drawdown_pct;
        if (tierLabel) {
            const m = String(tierLabel).match(/:([0-9.]+)%\)/);
            if (m) limDd = Number(m[1]) * Number(simAdaptMult || 1);
        }
        synthReason = `trailing_stop(peak=${numPk.toFixed(2)}%,dd=${numDd.toFixed(2)}%>${limDd.toFixed(2)}%${multTag}${effCfg.trailing_require_negative_velocity ? '&v<0' : '&velocity_bypassed'})`;
    } else if (trigKind === 'dynamic_breakeven') {
        synthReason = `dynamic_breakeven(peak=${numPk.toFixed(2)}%>=${effCfg.dynamic_breakeven_activation_pct.toFixed(1)}%,pnl=${numPnl.toFixed(2)}%<=+${effCfg.dynamic_breakeven_floor_pct.toFixed(1)}%${effCfg.trailing_require_negative_velocity ? '&v<0' : '&velocity_bypassed'})`;
    } else if (trigKind === 'hard_stop_loss') {
        synthReason = `hard_stop_loss(<-${effCfg.stop_loss_hard_pct.toFixed(1)}%)`;
    } else if (trigKind === 'dynamic_adaptive_sl') {
        const effSl = effCfg.stop_loss_pct * Number(simAdaptMult || 1);
        const stMin = effCfg.stop_loss_consecutive_minutes || 1;
        synthReason = `stop_loss(<-${effSl.toFixed(2)}%,streak=${stMin}/${stMin}${multTag})`;
    }

    const syntheticContract = {
        trade_id: r.trade_id || r.id || `ratchet_${rowIdx}`,
        contract: r.contract || '--',
        underlying: r.underlying || '',
        qty: r.qty ?? 1,
        entry_price: r.entry_price,
        exit_price: simExitPrice != null ? simExitPrice : r.actual_exit_price,
        purchased_at_utc: r.buy_utc || null,
        sold_at_utc: simSellUtc || r.sell_utc || null,
        hold_minutes: simHoldMin != null ? simHoldMin : (r.hold_minutes ?? 0),
        total_pnl_pct: simPnlPct != null ? Number(simPnlPct) : (r.actual_pnl_pct != null ? Number(r.actual_pnl_pct) : null),
        total_pnl_dollars: simPnlDol != null ? Number(simPnlDol) : (r.actual_pnl_dollars != null ? Number(r.actual_pnl_dollars) : null),
        reason: synthReason,
        parms_snapshot_id: r.parms_snapshot_id || null,
        history: Array.isArray(r.history) ? r.history : [],
    };

    openClosingRulePopup({
        selectedContract: syntheticContract,
        isClosed: true,
        cfg: effCfg,
        usingTradeSnapshot: false,
        snapMeta: { hasSnapshot: false, snapId: r.parms_snapshot_id || null, timingLabel: '' },
        liveDyn: null,
        allowLogLookup: false,
        explicitPeakPct: simPeakPct,
        explicitDdPct: simDdPct,
        statusBadgeLabel: useBaseline ? 'BASELINE REPLAY' : 'RATCHET REPLAY',
        exitDateLabel: 'Replay',
        subtitleOverride: `${r.source_label || 'Trajectory'} exit audit · Evaluated under ${viewLabel} Ratchet rules`,
        logLookupLabel: `Simulated ${r.source_label || 'Trajectory'} replay`,
        ratchetBannerHtml,
    });
}

if (typeof document !== 'undefined' && typeof document.addEventListener === 'function' && !window._jboaRatchetCtxListenersBound) {
    window._jboaRatchetCtxListenersBound = true;
    document.addEventListener('mousedown', (evt) => {
        const menu = document.getElementById('ratchetScatterContextMenu');
        if (!menu || menu.classList.contains('hidden')) return;
        const target = evt && evt.target;
        if (target && typeof menu.contains === 'function' && menu.contains(target)) return;
        if (evt && evt.button === 2 && target && typeof target.closest === 'function' && target.closest('#ratchetScatterSvg')) {
            return;
        }
        closeRatchetScatterContextMenu();
    });
    if (typeof window !== 'undefined' && typeof window.addEventListener === 'function') {
        window.addEventListener('resize', closeRatchetScatterContextMenu);
        window.addEventListener('scroll', (evt) => {
            const menu = document.getElementById('ratchetScatterContextMenu');
            if (!menu || menu.classList.contains('hidden')) return;
            const scroller = evt && evt.target;
            if (scroller === document || scroller === window || (scroller && scroller.id === 'analyzeDayPane')) {
                closeRatchetScatterContextMenu();
            }
        }, true);
    }
}

function renderAnalyzeRatchetModal() {
    if (typeof closeRatchetScatterContextMenu === 'function') closeRatchetScatterContextMenu();
    const pane = document.getElementById('analyzeDayPane');
    const badge = document.getElementById('analyzeDayDateBadge');
    const sub = document.getElementById('analyzeDaySubtitle');
    if (!pane || !latestAnalyzeRatchet) return;

    const d = latestAnalyzeRatchet;
    const sum = d.summary || {};
    const optCfg = d.optimal_config || {};
    const baseCfg = d.baseline_config || {};
    const changed = Array.isArray(d.changed_parms) ? d.changed_parms : [];
    const topCands = Array.isArray(d.top_candidates) ? d.top_candidates : [];
    const rows = Array.isArray(d.rows) ? d.rows : [];
    const sc = d.source_counts || {};
    const fromDate = d.from_date || d.date || '--';
    const toDate = d.to_date || d.date || '--';
    const isRange = Boolean(d.is_range || (fromDate !== toDate));
    const dateSpanLabel = isRange ? `${fromDate} → ${toDate}` : fromDate;
    const scopeTitle = d.scope === 'all_contract_data' ? 'All Contract Data' : 'Trades Only';

    if (badge) {
        badge.textContent = `${dateSpanLabel} · ${scopeTitle} · ${rows.length} sample${rows.length === 1 ? '' : 's'}`;
    }
    if (sub) {
        sub.textContent = `Analyze - Ratchet (${scopeTitle}) · ${dateSpanLabel} (${d.market_tz || 'US/Eastern'}) · Evaluated ${sum.candidates_evaluated || 0} Dynamic Ratchet schedules across ${rows.length} trajectories.`;
    }

    if (rows.length === 0) {
        pane.innerHTML = `
            <div class="rounded-xl bg-slate-950/70 border border-slate-800 p-8 text-center mono space-y-2">
                <div class="text-sm font-bold text-slate-200">No ${escSvg(scopeTitle)} Samples Found for ${escSvg(dateSpanLabel)}</div>
                <div class="text-xs text-slate-400">Adjust the <strong class="text-slate-200">From / Through</strong> date range, presets, or inline <strong class="text-emerald-300">Scope</strong> toggle above and run again.</div>
            </div>
        `;
        return;
    }

    const fmtDol = (v) => v == null ? '--' : `${v >= 0 ? '+' : '-'}$${Math.abs(Number(v)).toFixed(2)}`;
    const fmtPct = (v) => v == null ? '--' : `${v >= 0 ? '+' : ''}${Number(v).toFixed(2)}%`;
    const valCls = (v) => v == null ? 'text-slate-300' : (Number(v) > 0 ? 'text-emerald-400' : (Number(v) < 0 ? 'text-rose-400' : 'text-slate-200'));
    const fmtVal = (v) => (typeof v === 'boolean') ? (v ? 'true' : 'false') : String(v);

    const isBaseMode = _ratchetParmsView === 'baseline';
    const activeCfg = isBaseMode ? baseCfg : optCfg;

    const optDol = Number(sum.optimal_pnl_dollars || 0);
    const actDol = Number(sum.actual_pnl_dollars || 0);
    const baseDol = Number(sum.baseline_pnl_dollars || 0);
    const activeDol = isBaseMode ? baseDol : optDol;
    const compDol = isBaseMode ? optDol : baseDol;
    const vsCompDol = activeDol - compDol;
    const vsActDol = activeDol - actDol;
    const activeMeanPct = isBaseMode ? sum.baseline_mean_pnl_pct : sum.optimal_mean_pnl_pct;
    const activeWins = isBaseMode ? (sum.baseline_wins ?? 0) : (sum.optimal_wins || 0);
    const activeLosses = isBaseMode ? (sum.baseline_losses ?? Math.max(0, rows.length - activeWins)) : (sum.optimal_losses || 0);
    const activeWinRate = isBaseMode ? Number(sum.baseline_win_rate_pct || 0) : Number(sum.optimal_win_rate_pct || 0);
    const activeCaptureEff = isBaseMode ? Number(sum.baseline_capture_efficiency_pct || 0) : Number(sum.capture_efficiency_pct || 0);
    const compCaptureEff = isBaseMode ? Number(sum.capture_efficiency_pct || 0) : Number(sum.baseline_capture_efficiency_pct || 0);

    const execActiveDol = isBaseMode ? sum.executed_baseline_pnl_dollars : sum.executed_optimal_pnl_dollars;

    const scopeBannerHtml = `
        <div class="rounded-xl bg-emerald-950/20 border border-emerald-500/35 px-3.5 py-2 mono text-[11px] text-emerald-200 flex flex-wrap items-center justify-between gap-2">
            <span>
                <strong class="text-emerald-300">Scope: ${escSvg(scopeTitle)} (${escSvg(dateSpanLabel)})</strong>
                &middot; Executed Trades: <strong class="text-white">${Number(sc.executed_trade || 0)}</strong>
                ${d.scope === 'all_contract_data' ? ` &middot; Open: <strong class="text-white">${Number(sc.open_position || 0)}</strong> &middot; Price Cache: <strong class="text-white">${Number(sc.tracked_price_cache || 0)}</strong> &middot; Chain Bars: <strong class="text-white">${Number(sc.optionchain_contract || 0)}</strong> &middot; Min-Summary Windows: <strong class="text-white">${Number(sc.minute_summary_window || 0)}</strong> (${Number(sc.minute_summary_bars || 0)} bars)` : ''}
            </span>
            ${d.scope === 'all_contract_data' && Number(sum.executed_trades_count || 0) > 0 ? `<span class="text-slate-300">Trades Subset: Actual ${fmtDol(sum.executed_actual_pnl_dollars)} &rarr; ${isBaseMode ? 'In-Place Baseline' : 'What-If Ratchet'} <strong class="${valCls(execActiveDol)}">${fmtDol(execActiveDol)}</strong></span>` : ''}
        </div>
    `;

    const kpiHtml = `
        <div class="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-3 mono">
            <div class="rounded-xl bg-slate-950/70 border ${isBaseMode ? 'border-slate-700' : 'border-emerald-500/30'} p-3.5">
                <div class="text-[10px] uppercase ${isBaseMode ? 'text-amber-300' : 'text-emerald-300'} font-bold">${isBaseMode ? 'In-Place Baseline Parms' : 'What-If Dynamic Ratchet'}</div>
                <div class="text-2xl font-extrabold mt-1 ${valCls(activeDol)}">${fmtDol(activeDol)}</div>
                <div class="text-[11px] mt-0.5 flex items-center justify-between text-slate-400">
                    <span class="${valCls(activeMeanPct)} font-semibold">Avg ${fmtPct(activeMeanPct)}</span>
                    <span>${activeWins}W / ${activeLosses}L (${activeWinRate.toFixed(0)}%)</span>
                </div>
            </div>
            <div class="rounded-xl bg-slate-950/70 border ${vsCompDol > 0 ? 'border-emerald-500/40' : 'border-slate-800'} p-3.5">
                <div class="text-[10px] uppercase text-slate-400 font-bold">${isBaseMode ? 'vs What-If Optimal Parms' : 'vs In-Place Baseline Parms'}</div>
                <div class="text-2xl font-extrabold mt-1 ${valCls(vsCompDol)}">${fmtDol(vsCompDol)}</div>
                <div class="text-[11px] mt-0.5 flex items-center justify-between text-slate-400">
                    <span>${isBaseMode ? 'What-If' : 'In-Place'}: <strong class="${valCls(compDol)}">${fmtDol(compDol)}</strong></span>
                    <span>Actual: <strong class="${valCls(actDol)}">${fmtDol(actDol)}</strong> (${fmtDol(vsActDol)})</span>
                </div>
            </div>
            <div class="rounded-xl bg-slate-950/70 border border-slate-800 p-3.5">
                <div class="text-[10px] uppercase text-slate-400 font-bold">Peak Capture Efficiency</div>
                <div class="text-2xl font-extrabold mt-1 text-emerald-300">${activeCaptureEff.toFixed(1)}%</div>
                <div class="text-[11px] mt-0.5 flex items-center justify-between text-slate-400">
                    <span>${isBaseMode ? 'What-If' : 'In-Place'}: ${compCaptureEff.toFixed(1)}%</span>
                    <span>MFE Pool: ${fmtDol(sum.theoretical_peak_pnl_dollars)}</span>
                </div>
            </div>
            <div class="rounded-xl bg-slate-950/70 border ${isBaseMode ? 'border-amber-500/35' : 'border-emerald-500/35'} p-3.5">
                <div class="text-[10px] uppercase ${isBaseMode ? 'text-amber-300' : 'text-emerald-300'} font-bold">${isBaseMode ? 'In-Place Ratchet Tiers' : 'What-If Ratchet Tiers'}</div>
                <div class="text-sm font-extrabold mt-1.5 text-white break-all">${escSvg(activeCfg.tiers_str || '--')}</div>
                <div class="text-[11px] mt-1 flex flex-wrap items-center gap-x-2 text-slate-400">
                    <span>BE: <strong class="text-indigo-300">${Number(activeCfg.breakeven_activation_pct || 0) > 0 ? '+' + activeCfg.breakeven_activation_pct + '%' : 'off'}</strong></span>
                    <span>&middot;</span>
                    <span>VolAdapt: <strong class="text-slate-200">${activeCfg.vol_adapt_enabled ? 'ON (' + (activeCfg.min_samples || 3) + 'm)' : 'OFF'}</strong></span>
                    <span>&middot;</span>
                    <span>v&lt;0: <strong class="text-slate-200">${activeCfg.require_neg_vel ? 'REQ' : 'ANY'}</strong></span>
                    ${isBaseMode ? `<span>&middot;</span><span>Mode: <strong class="text-slate-200">${escSvg(baseCfg.mode || '--')}</strong></span>` : ''}
                </div>
            </div>
        </div>
    `;

    // Toggle helper styles (Section 5.2 toggle groups)
    const toggleBtn = (active, onClickJs, label) => {
        const cls = active
            ? 'bg-cyan-600/30 border-cyan-400 text-white font-semibold'
            : 'bg-slate-900 border-slate-700/80 text-cyan-200 hover:border-cyan-400/60 hover:text-white';
        return `<button type="button" onclick="${onClickJs}" class="px-2 py-0.5 rounded border text-[10px] mono transition whitespace-nowrap cursor-pointer ${cls}">${label}</button>`;
    };

    const scatterMeta = _computeRatchetScatterViewMeta(d);
    const scatterSvgHtml = renderAnalyzeRatchetScatterSvg(d, scatterMeta);
    const clipBadgeHtml = _buildRatchetClipBadgeHtml(scatterMeta);
    const scaleControlsHtml = _buildRatchetScaleControlsHtml(scatterMeta);
    const exitReasonTotalsHtml = _buildRatchetExitReasonTotalsHtml(scatterMeta);
    const resetChartBtnHtml = _buildRatchetResetChartBtnHtml(scatterMeta);
    const scatterCardHtml = `
        <div class="rounded-xl bg-slate-950/75 border border-slate-800 p-3.5 space-y-2.5">
            <div class="flex flex-wrap items-center justify-between gap-2">
                <div class="flex flex-wrap items-center gap-2 mono">
                    <span class="text-xs font-bold text-white uppercase tracking-wider">Ratchet Boundary &amp; Data Scatter</span>
                    <span class="text-[10px] px-2 py-0.5 rounded bg-slate-900/90 ${isBaseMode ? 'text-amber-200 border-amber-500/50' : 'text-emerald-200 border-emerald-500/50'} border border-dashed">${escSvg(activeCfg.tiers_str || '--')} &middot; ${isBaseMode ? 'In-Place' : 'What-If'}</span>
                    <span id="ratchetClipBadgeSlot">${clipBadgeHtml}</span>
                    <span id="ratchetTraceStatusSlot">${_buildRatchetTraceStatusHtml()}</span>
                </div>
                <div class="flex flex-wrap items-center gap-1.5">
                    <span class="text-[9.5px] uppercase text-slate-500 mono font-bold">Parms:</span>
                    ${toggleBtn(!isBaseMode, "setRatchetParmsView('optimal')", 'What-If (Optimal)')}
                    ${toggleBtn(isBaseMode, "setRatchetParmsView('baseline')", 'In-Place (Baseline)')}
                    <span class="text-slate-700 mx-0.5">|</span>
                    ${toggleBtn(_ratchetScatterView === 'dd_boundary', "setRatchetScatterView('dd_boundary')", 'Drop Floor (Peak vs -DD%)')}
                    ${toggleBtn(_ratchetScatterView === 'pnl_envelope', "setRatchetScatterView('pnl_envelope')", 'P/L Envelope (Peak vs P/L%)')}
                    ${toggleBtn(_ratchetScatterView === 'trade_bars', "setRatchetScatterView('trade_bars')", 'Trade Bars (Peak vs Kept)')}
                    <span class="text-slate-700 mx-0.5">|</span>
                    <span id="ratchetScaleControlsSlot" class="inline-flex flex-wrap items-center gap-1.5">${scaleControlsHtml}</span>
                    <span class="text-slate-700 mx-0.5">|</span>
                    ${toggleBtn(_ratchetShowCloud, 'toggleRatchetCloud()', _ratchetShowCloud ? 'Minute Cloud: ON' : 'Minute Cloud: OFF')}
                </div>
            </div>
            <div class="flex flex-wrap items-center justify-between gap-2 text-[10.5px] mono text-slate-300 px-1">
                <div class="flex flex-wrap items-center gap-3">
                    <span class="inline-flex items-center gap-1.5"><span class="w-2.5 h-2.5 rotate-45 bg-emerald-500 inline-block"></span>Ratchet Trigger</span>
                    <span class="inline-flex items-center gap-1.5"><span class="w-2.5 h-2.5 bg-sky-400 inline-block"></span>Break-Even Lock</span>
                    <span class="inline-flex items-center gap-1.5"><span class="w-2.5 h-2.5 rounded-full bg-indigo-400 inline-block"></span>Held Safe</span>
                    <span class="inline-flex items-center gap-1.5"><span class="text-amber-400">&#9733;</span>Profit Target</span>
                    <span class="inline-flex items-center gap-1.5"><span class="w-2.5 h-2.5 rounded-full bg-rose-400 inline-block"></span>Stop/Loss</span>
                    <span class="inline-flex items-center gap-1.5"><span class="text-slate-400">&#9733;</span>Actual Exit</span>
                </div>
                <div id="ratchetExitReasonTotalsSlot" class="flex flex-wrap items-center gap-1.5 text-[10px]">${exitReasonTotalsHtml}</div>
            </div>
            <div id="ratchetScatterHoverReadout" class="px-3 py-1.5 rounded-lg bg-slate-900/90 border border-slate-800 text-[11px] mono text-slate-300 min-h-[28px] flex flex-wrap items-center">
                ${_RATCHET_READOUT_DEFAULT_HTML}
            </div>
            <div class="relative">
                <div id="ratchetScatterSvgWrap" class="overflow-x-auto">${scatterSvgHtml}</div>
                <span id="ratchetResetChartSlot" class="absolute top-1.5 right-3 z-10">${resetChartBtnHtml}</span>
            </div>
        </div>
    `;

    // parms.ini recommended diff + runner-ups
    let parmsSectionHtml = '';
    const changedRowsHtml = changed.length > 0
        ? changed.map(c => `
            <tr class="border-b border-slate-800/60 hover:bg-slate-900/60">
                <td class="px-3 py-2 text-white font-bold whitespace-nowrap">${escSvg(c.key)}</td>
                <td class="px-3 py-2 text-right text-slate-400 line-through whitespace-nowrap">${escSvg(fmtVal(c.original))}</td>
                <td class="px-3 py-2 text-right text-emerald-300 font-extrabold whitespace-nowrap">${escSvg(fmtVal(c.recommended))}</td>
                <td class="px-3 py-2 text-slate-400 text-[10.5px]">${escSvg(c.reason || '')}</td>
            </tr>
        `).join('')
        : '<tr><td colspan="4" class="px-3 py-4 text-center text-emerald-300">Baseline [option_seller] Dynamic Ratchet parameters already match the top configuration for this range.</td></tr>';

    const snippetBlockHtml = changed.length > 0
        ? `
            <div class="lg:col-span-4 rounded-xl bg-slate-950/80 border border-slate-800 flex flex-col overflow-hidden">
                <div class="px-3.5 py-2.5 bg-slate-950 border-b border-slate-800 flex items-center justify-between gap-2">
                    <span class="text-[10.5px] font-bold uppercase text-slate-300">lib/parms.ini [option_seller]</span>
                    <button id="btnCopyAnalyzeRatchetIni" type="button" onclick="copyAnalyzeRatchetIniSnippet()" class="px-2 py-0.5 rounded bg-cyan-500/15 hover:bg-cyan-500/30 text-cyan-300 border border-cyan-500/35 text-[10px] font-semibold mono transition whitespace-nowrap cursor-pointer">Copy INI</button>
                </div>
                <pre class="p-3 text-[11px] text-emerald-300 overflow-x-auto flex-1 leading-relaxed whitespace-pre">${escSvg(d.changed_ini_snippet || '')}</pre>
            </div>
        `
        : '';

    parmsSectionHtml = `
        <div class="grid grid-cols-1 lg:grid-cols-12 gap-3 mono">
            <div class="${changed.length > 0 ? 'lg:col-span-8' : 'lg:col-span-12'} rounded-xl bg-slate-950/70 border border-emerald-500/35 overflow-hidden">
                <div class="px-3.5 py-2.5 bg-slate-950 border-b border-slate-800 flex items-center justify-between">
                    <span class="text-[11px] font-bold uppercase tracking-wider text-emerald-300">Optimal [option_seller] Dynamic Ratchet Settings (${changed.length} Changed)</span>
                    <span class="text-[10px] text-slate-400">Baseline tiers: ${escSvg(baseCfg.tiers_str || '--')}</span>
                </div>
                <div class="overflow-x-auto">
                    <table class="w-full text-left border-collapse text-[11px]">
                        <thead class="bg-slate-950/80 text-[9.5px] uppercase text-slate-400 border-b border-slate-800">
                            <tr>
                                <th class="px-3 py-2">Parameter</th>
                                <th class="px-3 py-2 text-right">Baseline</th>
                                <th class="px-3 py-2 text-right">Optimal</th>
                                <th class="px-3 py-2">Impact</th>
                            </tr>
                        </thead>
                        <tbody>${changedRowsHtml}</tbody>
                    </table>
                </div>
            </div>
            ${snippetBlockHtml}
        </div>
    `;

    // Top 6 Candidate Schedules comparison
    const candRowsHtml = topCands.map(c => `
        <tr class="border-b border-slate-800/50 hover:bg-slate-900/60 ${c.rank === 1 ? 'bg-emerald-950/20' : ''}">
            <td class="px-3 py-1.5 font-bold ${c.rank === 1 ? 'text-emerald-300' : 'text-slate-300'}">#${c.rank}</td>
            <td class="px-3 py-1.5 font-semibold text-white whitespace-nowrap">${escSvg(c.tiers_str)}</td>
            <td class="px-3 py-1.5 text-right text-slate-300 whitespace-nowrap">${Number(c.breakeven_activation_pct) > 0 ? '+' + c.breakeven_activation_pct + '%' : 'off'}</td>
            <td class="px-3 py-1.5 text-center text-slate-300 whitespace-nowrap">${c.vol_adapt_enabled ? `ON (${c.min_samples}m)` : 'OFF'}</td>
            <td class="px-3 py-1.5 text-center text-slate-300 whitespace-nowrap">${c.require_neg_vel ? 'v &lt; 0' : 'Any v'}</td>
            <td class="px-3 py-1.5 text-right font-bold ${valCls(c.total_pnl_dollars)} whitespace-nowrap">${fmtDol(c.total_pnl_dollars)}</td>
            <td class="px-3 py-1.5 text-right ${valCls(c.mean_pnl_pct)} whitespace-nowrap">${fmtPct(c.mean_pnl_pct)}</td>
            <td class="px-3 py-1.5 text-right text-slate-200 whitespace-nowrap">${Number(c.win_rate_pct).toFixed(0)}%</td>
            <td class="px-3 py-1.5 text-right text-emerald-300 whitespace-nowrap">${Number(c.capture_efficiency_pct).toFixed(1)}%</td>
            <td class="px-3 py-1.5 text-right font-bold ${valCls(c.delta_vs_baseline_dollars)} whitespace-nowrap">${fmtDol(c.delta_vs_baseline_dollars)}</td>
        </tr>
    `).join('');

    const topCandsHtml = topCands.length ? `
        <div class="rounded-xl bg-slate-950/60 border border-slate-800 overflow-hidden mono text-[11px]">
            <div class="px-3.5 py-2 bg-slate-950 border-b border-slate-800 flex items-center justify-between">
                <span class="text-[10.5px] font-bold uppercase text-slate-300">Top Candidate Dynamic Ratchet Schedules</span>
                <span class="text-[10px] text-slate-500">Ranked by combined P/L, win rate &amp; MFE capture</span>
            </div>
            <div class="overflow-x-auto">
                <table class="w-full text-left border-collapse">
                    <thead class="bg-slate-950/90 text-[9.5px] uppercase text-slate-400 border-b border-slate-800">
                        <tr>
                            <th class="px-3 py-1.5">Rank</th>
                            <th class="px-3 py-1.5">dynamic_ratchet_tiers</th>
                            <th class="px-3 py-1.5 text-right">BE Arm</th>
                            <th class="px-3 py-1.5 text-center">VolAdapt</th>
                            <th class="px-3 py-1.5 text-center">Velocity</th>
                            <th class="px-3 py-1.5 text-right">Sim P/L</th>
                            <th class="px-3 py-1.5 text-right">Avg %</th>
                            <th class="px-3 py-1.5 text-right">Win%</th>
                            <th class="px-3 py-1.5 text-right">Capture%</th>
                            <th class="px-3 py-1.5 text-right">vs Base</th>
                        </tr>
                    </thead>
                    <tbody>${candRowsHtml}</tbody>
                </table>
            </div>
        </div>
    ` : '';

    // Detailed Trajectory Breakdown Table
    const filteredRows = _getRatchetFilteredRows(d);
    const enabledShownCount = filteredRows.filter((r) => !_ratchetHiddenIndices.has(Number(r.index))).length;
    const allShownEnabled = filteredRows.length > 0 && enabledShownCount === filteredRows.length;
    const tableRowsHtml = filteredRows.map((r) => {
        const idx = Number(r.index);
        const isChecked = !_ratchetHiddenIndices.has(idx);
        const isExec = r.source_kind === 'executed_trade';
        const out = _getRatchetPointOutcome(r, isBaseMode);
        const deltaComp = isBaseMode
            ? (out.pnlDollars - Number(r.opt_pnl_dollars || 0))
            : r.delta_vs_baseline_dollars;
        return `
            <tr data-ratchet-row-idx="${idx}" onmouseenter="onRatchetRowHover(${idx})" onmouseleave="onRatchetRowHover(null)" oncontextmenu="onRatchetRowContextMenu(event, ${idx})" title="Hover to highlight on chart or Right-click to inspect${FINDBEST_ENABLED && isExec ? ' / Find Best' : ''}" class="border-b border-slate-800/50 hover:bg-slate-900/60 cursor-context-menu transition-opacity ${isChecked ? '' : 'opacity-55'}">
                <td class="px-2.5 py-2 text-center w-8" onclick="event.stopPropagation()">
                    <input type="checkbox" data-ratchet-row-cb="${idx}" ${isChecked ? 'checked' : ''} onchange="toggleRatchetRowVisible(${idx}, this.checked)" title="Show or hide this trade/window on the chart" class="w-3.5 h-3.5 accent-cyan-400 rounded cursor-pointer align-middle">
                </td>
                <td class="px-3 py-2 font-bold text-white whitespace-nowrap">${escSvg(r.contract)}</td>
                <td class="px-3 py-2 whitespace-nowrap"><span class="px-1.5 py-0.5 rounded bg-slate-900 border border-slate-700 text-slate-300 text-[9.5px]">${escSvg(r.source_label)}</span></td>
                <td class="px-3 py-2 text-right text-emerald-300 whitespace-nowrap">${fmtPct(r.max_mfe_pct)}</td>
                <td class="px-3 py-2 text-right text-amber-300 whitespace-nowrap">-${out.ddPct.toFixed(2)}%</td>
                <td class="px-3 py-2 text-right font-semibold ${valCls(r.actual_pnl_dollars)} whitespace-nowrap">${fmtDol(r.actual_pnl_dollars)} <span class="text-[10px] opacity-80">(${fmtPct(r.actual_pnl_pct)})</span></td>
                <td class="px-3 py-2 text-right font-bold ${valCls(out.pnlDollars)} whitespace-nowrap">${fmtDol(out.pnlDollars)} <span class="text-[10px] opacity-80">(${fmtPct(out.pnlPct)})</span></td>
                <td class="px-3 py-2 text-right font-bold ${valCls(deltaComp)} whitespace-nowrap">${fmtDol(deltaComp)}</td>
                <td class="px-3 py-2 whitespace-nowrap text-slate-300">${escSvg(out.tierLabel || out.triggerKind || '--')}</td>
                ${FINDBEST_ENABLED ? `<td class="px-2.5 py-2 text-right whitespace-nowrap">${isExec ? `<button type="button" onclick="openFindBestFromRatchet(${idx})" class="px-2 py-0.5 rounded bg-cyan-500/15 hover:bg-cyan-500/30 text-cyan-300 border border-cyan-500/35 text-[10px] font-semibold mono transition whitespace-nowrap cursor-pointer">Find Best &rarr;</button>` : '<span class="text-slate-600 text-[10px]">--</span>'}</td>` : ''}
            </tr>
        `;
    }).join('');

    const sourceFilterBtns = d.scope === 'all_contract_data' ? `
        <div class="flex flex-wrap items-center gap-1.5">
            ${toggleBtn(_ratchetSourceFilter === 'all', "setRatchetSourceFilter('all')", `All (${rows.length})`)}
            ${toggleBtn(_ratchetSourceFilter === 'executed_trade', "setRatchetSourceFilter('executed_trade')", `Trades (${Number(sc.executed_trade || 0)})`)}
            ${toggleBtn(_ratchetSourceFilter === 'contract_data', "setRatchetSourceFilter('contract_data')", `Chains/Cache (${Number(sc.open_position || 0) + Number(sc.tracked_price_cache || 0) + Number(sc.optionchain_contract || 0)})`)}
            ${toggleBtn(_ratchetSourceFilter === 'minute_summary_window', "setRatchetSourceFilter('minute_summary_window')", `Min-Summary (${Number(sc.minute_summary_window || 0)})`)}
        </div>
    ` : '';

    const breakdownTableHtml = `
        <div class="rounded-xl bg-slate-950/60 border border-slate-800 overflow-hidden mono text-[11px]">
            <div class="px-3.5 py-2.5 bg-slate-950 border-b border-slate-800 flex flex-wrap items-center justify-between gap-2">
                <div class="flex flex-wrap items-center gap-2.5">
                    <span class="text-[10.5px] font-bold uppercase text-slate-300">Per-Trajectory Ratchet Replay (${filteredRows.length} Shown · ${isBaseMode ? 'In-Place Baseline' : 'What-If Optimal'})</span>
                    <label class="inline-flex items-center gap-1.5 px-2 py-0.5 rounded bg-slate-900 border border-slate-700/80 hover:border-cyan-400/60 text-[10px] text-slate-200 cursor-pointer select-none transition" title="Enable or disable all visible rows on the scatter chart">
                        <input id="ratchetSelectAllTitleCheckbox" type="checkbox" ${allShownEnabled ? 'checked' : ''} onchange="toggleAllRatchetRowsVisible(this.checked)" class="w-3.5 h-3.5 accent-cyan-400 rounded cursor-pointer">
                        <span id="ratchetShownChartCount" class="font-semibold">${enabledShownCount}/${filteredRows.length} on Chart</span>
                    </label>
                </div>
                ${sourceFilterBtns}
            </div>
            <div class="overflow-x-auto max-h-72 overflow-y-auto">
                <table class="w-full text-left border-collapse">
                    <thead class="bg-slate-950/80 text-[9.5px] uppercase text-slate-400 border-b border-slate-800 sticky top-0 z-10">
                        <tr>
                            <th class="px-2.5 py-2 text-center w-8">
                                <input id="ratchetSelectAllColCheckbox" type="checkbox" ${allShownEnabled ? 'checked' : ''} onchange="toggleAllRatchetRowsVisible(this.checked)" title="Enable or disable all visible rows on chart" class="w-3.5 h-3.5 accent-cyan-400 rounded cursor-pointer align-middle">
                            </th>
                            <th class="px-3 py-2">Contract / Window</th>
                            <th class="px-3 py-2">Source</th>
                            <th class="px-3 py-2 text-right">Peak MFE</th>
                            <th class="px-3 py-2 text-right">Exit DD</th>
                            <th class="px-3 py-2 text-right">Actual / End</th>
                            <th class="px-3 py-2 text-right">${isBaseMode ? 'In-Place Ratchet' : 'What-If Ratchet'}</th>
                            <th class="px-3 py-2 text-right">${isBaseMode ? 'vs What-If' : 'vs In-Place'}</th>
                            <th class="px-3 py-2">Trigger / Tier</th>
                            ${FINDBEST_ENABLED ? '<th class="px-2.5 py-2 text-right">Inspect</th>' : ''}
                        </tr>
                    </thead>
                    <tbody>${tableRowsHtml}</tbody>
                </table>
            </div>
        </div>
    `;

    pane.innerHTML = scopeBannerHtml + kpiHtml + scatterCardHtml + parmsSectionHtml + topCandsHtml + breakdownTableHtml;
    _attachRatchetScatterEvents();
    _syncRatchetCheckboxesUi();
}

function _getRatchetFilteredRows(d) {
    const rows = (d && Array.isArray(d.rows)) ? d.rows : [];
    return rows.filter((r) => {
        if (_ratchetSourceFilter === 'all') return true;
        if (_ratchetSourceFilter === 'contract_data') {
            return r.source_kind === 'open_position' || r.source_kind === 'tracked_price_cache' || r.source_kind === 'optionchain_contract';
        }
        return r.source_kind === _ratchetSourceFilter;
    });
}

function _syncRatchetCheckboxesUi() {
    const shown = _getRatchetFilteredRows(latestAnalyzeRatchet);
    const enabledCount = shown.filter((r) => !_ratchetHiddenIndices.has(Number(r.index))).length;
    const allChecked = shown.length > 0 && enabledCount === shown.length;
    const someChecked = enabledCount > 0 && enabledCount < shown.length;

    const titleCb = document.getElementById('ratchetSelectAllTitleCheckbox');
    if (titleCb) {
        titleCb.checked = allChecked;
        titleCb.indeterminate = someChecked;
    }
    const colCb = document.getElementById('ratchetSelectAllColCheckbox');
    if (colCb) {
        colCb.checked = allChecked;
        colCb.indeterminate = someChecked;
    }
    const countEl = document.getElementById('ratchetShownChartCount');
    if (countEl) {
        countEl.textContent = `${enabledCount}/${shown.length} on Chart`;
    }
    if (typeof document !== 'undefined' && typeof document.querySelectorAll === 'function') {
        document.querySelectorAll('input[data-ratchet-row-cb]').forEach((cb) => {
            const idx = Number(cb.getAttribute('data-ratchet-row-cb'));
            cb.checked = !_ratchetHiddenIndices.has(idx);
        });
        document.querySelectorAll('tr[data-ratchet-row-idx]').forEach((tr) => {
            const idx = Number(tr.getAttribute('data-ratchet-row-idx'));
            if (_ratchetHiddenIndices.has(idx)) {
                tr.classList.add('opacity-55');
            } else {
                tr.classList.remove('opacity-55');
            }
        });
    }
}

function toggleRatchetRowVisible(rowIdx, isChecked) {
    const idx = Number(rowIdx);
    if (!Number.isFinite(idx)) return;
    if (isChecked) {
        _ratchetHiddenIndices.delete(idx);
    } else {
        _ratchetHiddenIndices.add(idx);
        if (_ratchetTraceState.active && Number(_ratchetTraceState.rowIdx) === idx) {
            clearRatchetTradeTrace(true);
        }
    }
    _syncRatchetCheckboxesUi();
    _rerenderRatchetScatterOnly();
}

function toggleAllRatchetRowsVisible(isChecked) {
    const shown = _getRatchetFilteredRows(latestAnalyzeRatchet);
    shown.forEach((r) => {
        const idx = Number(r.index);
        if (isChecked) {
            _ratchetHiddenIndices.delete(idx);
        } else {
            _ratchetHiddenIndices.add(idx);
        }
    });
    if (!isChecked && _ratchetTraceState.active && _ratchetHiddenIndices.has(Number(_ratchetTraceState.rowIdx))) {
        clearRatchetTradeTrace(true);
    }
    _syncRatchetCheckboxesUi();
    _rerenderRatchetScatterOnly();
}

function setDailyPnlWindow(winName) {
    _dailyPnlWindow = ['all', 'last10', 'range'].includes(winName) ? winName : 'all';
    _syncDailyPnlParamButtons();
    if (_tradeAnalyzerSelectedAction === 'daily_pnl') {
        const { fromDate, toDate } = _getTradeAnalyzerStagedDates();
        _updateAnalyzeDayStagedBadge(fromDate, toDate);
    }
    if (_tradeAnalyzerShowingReadyView && _tradeAnalyzerSelectedAction === 'daily_pnl') {
        renderTradeAnalyzerActionReady('daily_pnl');
        return;
    }
    renderAnalyzeDailyPnlModal();
}

function setDailyPnlSeriesMode(modeName) {
    _dailyPnlSeriesMode = modeName === 'cumulative' ? 'cumulative' : 'daily';
    _syncDailyPnlParamButtons();
    if (_tradeAnalyzerShowingReadyView && _tradeAnalyzerSelectedAction === 'daily_pnl') {
        renderTradeAnalyzerActionReady('daily_pnl');
        return;
    }
    renderAnalyzeDailyPnlModal();
}

async function runAnalyzeDailyPnl() {
    if (!ANALYZE_DAY_ENABLED) return;
    if (typeof closeRatchetScatterContextMenu === 'function') closeRatchetScatterContextMenu();
    _analyzeDayMode = 'daily_pnl';
    _tradeAnalyzerShowingReadyView = false;
    selectTradeAnalyzerAction('daily_pnl', { skipReadyView: true });
    const pane = document.getElementById('analyzeDayPane');
    const sub = document.getElementById('analyzeDaySubtitle');
    if (sub) {
        sub.textContent = 'Daily closed-trade P/L progression across recorded US/Eastern close days (same-day + overnight holds).';
    }
    _setAnalyzeDayActionsBusy('Loading...');
    if (pane && _getDailyPnlDatesDesc().length === 0) {
        pane.innerHTML = '<div class="text-xs text-center py-14 mono temp-info-blink">Loading Daily P/L history...</div>';
    }
    if (_analyzeDayAbortCtrl) {
        try { _analyzeDayAbortCtrl.abort(); } catch (_) {}
    }
    _analyzeDayAbortCtrl = typeof AbortController !== 'undefined' ? new AbortController() : null;
    const reqSeq = ++_analyzeDayReqSeq;
    let didTimeout = false;
    const timeoutId = _analyzeDayAbortCtrl
        ? setTimeout(() => {
            didTimeout = true;
            try { _analyzeDayAbortCtrl.abort(); } catch (_) {}
        }, _ANALYZE_DAY_TIMEOUT_MS)
        : null;
    try {
        const fetchOpts = { cache: 'no-store' };
        if (_analyzeDayAbortCtrl) fetchOpts.signal = _analyzeDayAbortCtrl.signal;
        const res = await fetch(`/api/analyze-day?list_dates=1&_ts=${Date.now()}`, fetchOpts);
        const payload = await res.json();
        if (reqSeq !== _analyzeDayReqSeq) return;
        if (res.ok && payload && payload.status === 'ok') {
            _analyzeDayLastDates = Array.isArray(payload.available_dates) ? payload.available_dates : [];
            _analyzeDayDailyPnlDates = Array.isArray(payload.daily_pnl_dates) ? payload.daily_pnl_dates : _analyzeDayLastDates;
            if (payload.overall_date_bounds) _analyzeDayOverallBounds = payload.overall_date_bounds;
            const fromInput = document.getElementById('analyzeDayFromInput');
            const toInput = document.getElementById('analyzeDayToInput');
            const todayIso = _analyzeDayTodayIso(0);
            renderAnalyzeDayQuickDates(
                _analyzeDayLastDates,
                (fromInput && fromInput.value) || todayIso,
                (toInput && toInput.value) || todayIso,
                _analyzeDayOverallBounds
            );
            renderAnalyzeDailyPnlModal();
        } else if (pane) {
            pane.innerHTML = `<div class="text-xs text-rose-400 text-center py-12 mono">Analyze \u2013 daily P/L failed: ${escSvg((payload && payload.message) || 'Unknown error')}</div>`;
        }
    } catch (err) {
        if (err && err.name === 'AbortError') {
            if (didTimeout && reqSeq === _analyzeDayReqSeq && pane) {
                pane.innerHTML = '<div class="text-xs text-rose-400 text-center py-12 mono">Analyze \u2013 daily P/L request timed out. Please retry.</div>';
            }
            return;
        }
        if (reqSeq === _analyzeDayReqSeq && pane) {
            pane.innerHTML = `<div class="text-xs text-rose-400 text-center py-12 mono">Analyze \u2013 daily P/L error: ${escSvg((err && err.message) || String(err))}</div>`;
        }
    } finally {
        if (timeoutId !== null) clearTimeout(timeoutId);
        if (reqSeq === _analyzeDayReqSeq) {
            _setAnalyzeDayActionsBusy(null);
        }
    }
}

function _dailyPnlNiceTickStep(span, targetTicks = 6) {
    const raw = Math.max(1e-6, span) / Math.max(1, targetTicks);
    const pow10 = Math.pow(10, Math.floor(Math.log10(raw)));
    const frac = raw / pow10;
    let nice = 1;
    if (frac <= 1.2) nice = 1;
    else if (frac <= 2.2) nice = 2;
    else if (frac <= 2.7) nice = 2.5;
    else if (frac <= 5.2) nice = 5;
    else nice = 10;
    return nice * pow10;
}

function renderDailyPnlChartSvg(series) {
    const pts = Array.isArray(series) ? series : [];
    const isCum = _dailyPnlSeriesMode === 'cumulative';
    const valOf = (p) => Number(isCum ? p.cum_pnl_dollars : p.actual_pnl_dollars) || 0;

    const W = 1120;
    const H = 420;
    const PX0 = 80;
    const PX1 = 1094;
    const PY_TOP = 32;
    const PY_BOT = 356;
    const PLOT_W = PX1 - PX0;
    const PLOT_H = PY_BOT - PY_TOP;

    const rawVals = pts.map(valOf);
    const dataMin = Math.min(0, ...rawVals);
    const dataMax = Math.max(0, ...rawVals);
    const rawSpan = Math.max(20, dataMax - dataMin);
    const yStep = _dailyPnlNiceTickStep(rawSpan, 6);
    let minY = Math.floor((dataMin - rawSpan * 0.08) / yStep) * yStep;
    let maxY = Math.ceil((dataMax + rawSpan * 0.08) / yStep) * yStep;
    if (minY > 0) minY = 0;
    if (maxY < 0) maxY = 0;
    if (maxY - minY < yStep * 2) {
        minY -= yStep;
        maxY += yStep;
    }

    const ySpan = Math.max(1e-6, maxY - minY);
    const yOf = (v) => PY_BOT - ((Math.max(minY, Math.min(maxY, v)) - minY) / ySpan) * PLOT_H;
    const yZero = yOf(0);

    const n = pts.length;
    const xPad = n <= 1 ? PLOT_W * 0.5 : Math.min(48, Math.max(24, PLOT_W / (n * 2.2)));
    const innerW = Math.max(1, PLOT_W - xPad * 2);
    const xOfIdx = (i) => (n <= 1 ? (PX0 + PLOT_W * 0.5) : (PX0 + xPad + (i / (n - 1)) * innerW));

    const fmtAxisDol = (v) => {
        const av = Math.abs(v);
        const s = Math.abs(v) < 1e-6 ? '$0' : `${v > 0 ? '+' : '-'}$${av >= 1000 ? av.toLocaleString(undefined, { maximumFractionDigits: 0 }) : (Number.isInteger(av) ? av : av.toFixed(0))}`;
        return s;
    };
    const fmtTagDol = (v) => {
        const av = Math.abs(v);
        const body = Math.abs(av - Math.round(av)) < 0.01 ? Math.round(av).toLocaleString() : av.toFixed(2);
        return `${v > 0 ? '+' : (v < 0 ? '-' : '')}$${body}`;
    };

    const els = [];
    els.push(`<defs>
        <clipPath id="dailyPnlPlotClip"><rect x="${PX0}" y="${PY_TOP}" width="${PLOT_W}" height="${PLOT_H}"/></clipPath>
        <clipPath id="dailyPnlPosClip"><rect x="${PX0}" y="${PY_TOP}" width="${PLOT_W}" height="${Math.max(0, yZero - PY_TOP).toFixed(1)}"/></clipPath>
        <clipPath id="dailyPnlNegClip"><rect x="${PX0}" y="${yZero.toFixed(1)}" width="${PLOT_W}" height="${Math.max(0, PY_BOT - yZero).toFixed(1)}"/></clipPath>
    </defs>`);

    els.push(`<rect x="0" y="0" width="${W}" height="${H}" rx="10" fill="#020617"/>`);
    els.push(`<rect x="${PX0}" y="${PY_TOP}" width="${PLOT_W}" height="${PLOT_H}" fill="#0f172a" fill-opacity="0.38" stroke="#1e293b" stroke-width="1"/>`);

    // Horizontal Y gridlines (P/L Amount on Left Axis)
    const firstTickY = Math.ceil(minY / yStep) * yStep;
    for (let yv = firstTickY; yv <= maxY + yStep * 0.001; yv += yStep) {
        const yy = yOf(yv);
        if (yy < PY_TOP - 2 || yy > PY_BOT + 2) continue;
        const isZero = Math.abs(yv) < 1e-6;
        els.push(`<line x1="${PX0}" y1="${yy.toFixed(1)}" x2="${PX1}" y2="${yy.toFixed(1)}" stroke="${isZero ? '#64748b' : '#1e293b'}" stroke-width="${isZero ? 1.5 : 0.9}" ${isZero ? '' : 'stroke-dasharray="3,3"'}/>`);
        els.push(`<text x="${PX0 - 8}" y="${(yy + 3.5).toFixed(1)}" text-anchor="end" fill="${isZero ? '#f8fafc' : (yv > 0 ? '#6ee7b7' : '#fda4af')}" font-size="9.5" font-weight="${isZero ? '700' : '500'}" font-family="ui-monospace, monospace">${fmtAxisDol(yv)}</text>`);
    }

    // Vertical gridlines & Bottom Axis (Day)
    const maxLabels = 12;
    const labelStride = Math.max(1, Math.ceil(n / maxLabels));
    const plotPts = [];
    pts.forEach((p, idx) => {
        const val = valOf(p);
        const cx = xOfIdx(idx);
        const cy = yOf(val);
        plotPts.push({ ...p, value: val, svgX: cx, svgY: cy, idx });
        els.push(`<line x1="${cx.toFixed(1)}" y1="${PY_TOP}" x2="${cx.toFixed(1)}" y2="${PY_BOT}" stroke="#1e293b" stroke-width="0.8"/>`);
        const showLabel = (idx % labelStride === 0) || (idx === n - 1);
        if (showLabel) {
            const lbl = n <= 8 ? String(p.date || '') : String(p.date || '').slice(5);
            els.push(`<text x="${cx.toFixed(1)}" y="${PY_BOT + 16}" text-anchor="middle" fill="#cbd5e1" font-size="9.5" font-weight="600" font-family="ui-monospace, monospace">${escSvg(lbl)}</text>`);
            if (n <= 14) {
                els.push(`<text x="${cx.toFixed(1)}" y="${PY_BOT + 28}" text-anchor="middle" fill="#64748b" font-size="8.4" font-family="ui-monospace, monospace">(${Number(p.trade_count || 0)})</text>`);
            }
        }
    });

    // Shaded areas above/below $0 & P/L line
    if (plotPts.length >= 2) {
        const lineCoords = plotPts.map((pt) => `${pt.svgX.toFixed(1)},${pt.svgY.toFixed(1)}`).join(' ');
        const polyCoords = `${plotPts[0].svgX.toFixed(1)},${yZero.toFixed(1)} ${lineCoords} ${plotPts[plotPts.length - 1].svgX.toFixed(1)},${yZero.toFixed(1)}`;
        els.push(`<polygon points="${polyCoords}" fill="#10b981" fill-opacity="0.24" clip-path="url(#dailyPnlPosClip)"/>`);
        els.push(`<polygon points="${polyCoords}" fill="#f43f5e" fill-opacity="0.24" clip-path="url(#dailyPnlNegClip)"/>`);
        els.push(`<polyline points="${lineCoords}" fill="none" stroke="#38bdf8" stroke-width="2.7" stroke-linejoin="round" stroke-linecap="round" clip-path="url(#dailyPnlPlotClip)"/>`);
    } else if (plotPts.length === 1) {
        const pt = plotPts[0];
        const barW = 56;
        const topY = Math.min(pt.svgY, yZero);
        const hRect = Math.max(2, Math.abs(pt.svgY - yZero));
        els.push(`<rect x="${(pt.svgX - barW / 2).toFixed(1)}" y="${topY.toFixed(1)}" width="${barW}" height="${hRect.toFixed(1)}" fill="${pt.value >= 0 ? '#10b981' : '#f43f5e'}" fill-opacity="0.24"/>`);
        els.push(`<line x1="${(pt.svgX - barW / 2).toFixed(1)}" y1="${pt.svgY.toFixed(1)}" x2="${(pt.svgX + barW / 2).toFixed(1)}" y2="${pt.svgY.toFixed(1)}" stroke="#38bdf8" stroke-width="2.8"/>`);
    }

    // Data point dots + value tags
    plotPts.forEach((pt) => {
        const col = pt.value > 0 ? '#10b981' : (pt.value < 0 ? '#fb7185' : '#94a3b8');
        els.push(`<circle cx="${pt.svgX.toFixed(1)}" cy="${pt.svgY.toFixed(1)}" r="5.5" fill="${col}" stroke="#020617" stroke-width="1.5"/>`);
        if (plotPts.length <= 16) {
            const above = pt.value >= 0;
            const rawLblY = above ? (pt.svgY - 10) : (pt.svgY + 16);
            const lblY = Math.max(PY_TOP + 12, Math.min(PY_BOT - 6, rawLblY));
            els.push(`<text x="${pt.svgX.toFixed(1)}" y="${lblY.toFixed(1)}" text-anchor="middle" fill="${pt.value > 0 ? '#6ee7b7' : (pt.value < 0 ? '#fda4af' : '#cbd5e1')}" font-size="8.8" font-weight="700" font-family="ui-monospace, monospace">${fmtTagDol(pt.value)}</text>`);
        }
    });

    // Axis titles
    const yAxisLabel = isCum ? 'Cumulative P/L ($)' : 'Daily P/L ($)';
    els.push(`<text x="${PX0 + 8}" y="${PY_TOP - 11}" fill="#94a3b8" font-size="9.5" font-weight="700" font-family="ui-monospace, monospace">${yAxisLabel}</text>`);
    els.push(`<text x="${((PX0 + PX1) / 2).toFixed(1)}" y="${H - 12}" text-anchor="middle" fill="#64748b" font-size="9.5" font-weight="600" font-family="ui-monospace, monospace">Trading Day (US/Eastern) &rarr;</text>`);

    // Hover crosshair overlay
    els.push(`<g id="dailyPnlCrosshair" style="display:none;pointer-events:none;">
        <line id="dailyPnlCrossV" x1="0" y1="${PY_TOP}" x2="0" y2="${PY_BOT}" stroke="#94a3b8" stroke-width="1" stroke-dasharray="3,3"/>
        <line id="dailyPnlCrossH" x1="${PX0}" y1="0" x2="${PX1}" y2="0" stroke="#94a3b8" stroke-width="1" stroke-dasharray="3,3"/>
        <circle id="dailyPnlCrossDot" cx="0" cy="0" r="8" fill="none" stroke="#f8fafc" stroke-width="1.7"/>
    </g>`);

    _dailyPnlHoverState = { W, H, PX0, PX1, points: plotPts };
    const handlers = plotPts.length
        ? ' onmousemove="onDailyPnlChartHover(event)" onmouseleave="onDailyPnlChartLeave()"'
        : '';
    return `<svg id="dailyPnlChartSvg" viewBox="0 0 ${W} ${H}" class="w-full h-auto block select-none"${handlers}>${els.join('')}</svg>`;
}

const _DAILY_PNL_READOUT_DEFAULT = '<span class="text-slate-400">Hover any point on the chart to inspect exact Trading Day, Closed Trades, Daily P/L ($), and Cumulative P/L ($).</span>';

function onDailyPnlChartHover(evt) {
    const st = _dailyPnlHoverState;
    const svg = document.getElementById('dailyPnlChartSvg');
    const grp = document.getElementById('dailyPnlCrosshair');
    const readout = document.getElementById('dailyPnlHoverReadout');
    if (!st || !svg || !grp || !st.points.length) return;
    const rect = svg.getBoundingClientRect();
    if (!rect.width || !rect.height) return;
    const sx = ((evt.clientX - rect.left) / rect.width) * st.W;
    if (sx < st.PX0 - 12 || sx > st.PX1 + 12) {
        onDailyPnlChartLeave();
        return;
    }
    let best = st.points[0];
    let bestDx = Math.abs(sx - best.svgX);
    for (let i = 1; i < st.points.length; i++) {
        const dx = Math.abs(sx - st.points[i].svgX);
        if (dx < bestDx) {
            bestDx = dx;
            best = st.points[i];
        }
    }
    grp.style.display = '';
    const vEl = document.getElementById('dailyPnlCrossV');
    const hEl = document.getElementById('dailyPnlCrossH');
    const dEl = document.getElementById('dailyPnlCrossDot');
    if (vEl) { vEl.setAttribute('x1', best.svgX.toFixed(1)); vEl.setAttribute('x2', best.svgX.toFixed(1)); }
    if (hEl) { hEl.setAttribute('y1', best.svgY.toFixed(1)); hEl.setAttribute('y2', best.svgY.toFixed(1)); }
    if (dEl) {
        dEl.setAttribute('cx', best.svgX.toFixed(1));
        dEl.setAttribute('cy', best.svgY.toFixed(1));
        dEl.setAttribute('stroke', best.value > 0 ? '#10b981' : (best.value < 0 ? '#fb7185' : '#f8fafc'));
    }
    if (readout) {
        const dayVal = Number(best.actual_pnl_dollars || 0);
        const cumVal = Number(best.cum_pnl_dollars || 0);
        const fmtDol = (v) => `${v >= 0 ? '+' : '-'}$${Math.abs(v).toFixed(2)}`;
        const dCls = dayVal > 0 ? 'text-emerald-400' : (dayVal < 0 ? 'text-rose-400' : 'text-slate-200');
        const cCls = cumVal > 0 ? 'text-emerald-300' : (cumVal < 0 ? 'text-rose-300' : 'text-slate-200');
        const multiCnt = Number(best.multiday_count || 0);
        const multiTag = multiCnt > 0 ? ` <span class="text-amber-300 text-[10px]">(${multiCnt} multi-day)</span>` : '';
        readout.innerHTML = `
            <strong class="text-white">${escSvg(best.date)}</strong>
            <span class="text-slate-500 mx-1">&middot;</span>
            <span>Trades: <strong class="text-slate-200">${Number(best.trade_count || 0)}</strong>${multiTag}</span>
            <span class="text-slate-500 mx-1">&middot;</span>
            <span>Daily P/L: <strong class="${dCls}">${fmtDol(dayVal)}</strong></span>
            <span class="text-slate-500 mx-1">&middot;</span>
            <span>Cumulative P/L: <strong class="${cCls}">${fmtDol(cumVal)}</strong></span>
        `;
    }
}

function onDailyPnlChartLeave() {
    const grp = document.getElementById('dailyPnlCrosshair');
    const readout = document.getElementById('dailyPnlHoverReadout');
    if (grp) grp.style.display = 'none';
    if (readout) readout.innerHTML = _DAILY_PNL_READOUT_DEFAULT;
}

function renderAnalyzeDailyPnlModal() {
    const pane = document.getElementById('analyzeDayPane');
    const badge = document.getElementById('analyzeDayDateBadge');
    const sub = document.getElementById('analyzeDaySubtitle');
    if (!pane) return;

    const allDatesDesc = _getDailyPnlDatesDesc();
    const fromInput = document.getElementById('analyzeDayFromInput');
    const toInput = document.getElementById('analyzeDayToInput');
    const todayIso = _analyzeDayTodayIso(0);
    let fDate = String((fromInput && fromInput.value) || todayIso).trim();
    let tDate = String((toInput && toInput.value) || fDate).trim();
    if (fDate > tDate) {
        const tmp = fDate;
        fDate = tDate;
        tDate = tmp;
    }

    let filteredDesc = allDatesDesc.slice();
    if (_dailyPnlWindow === 'last10') {
        filteredDesc = allDatesDesc.slice(0, 10);
    } else if (_dailyPnlWindow === 'range') {
        filteredDesc = allDatesDesc.filter((item) => item && item.date >= fDate && item.date <= tDate);
    }

    const chronological = filteredDesc
        .slice()
        .sort((a, b) => String(a.date || '').localeCompare(String(b.date || '')));

    let runCum = 0;
    const series = chronological.map((item) => {
        const pnl = Number(item.actual_pnl_dollars || 0);
        runCum = Math.round((runCum + pnl) * 100) / 100;
        const trCnt = Number(item.trade_count || 0);
        const multiCnt = Number(item.multiday_count || 0);
        const sameCnt = item.same_day_count !== undefined && item.same_day_count !== null
            ? Number(item.same_day_count)
            : Math.max(0, trCnt - multiCnt);
        return {
            date: String(item.date || ''),
            range_from: String(item.range_from || item.date || ''),
            range_to: String(item.range_to || item.date || ''),
            trade_count: trCnt,
            same_day_count: sameCnt,
            multiday_count: multiCnt,
            actual_pnl_dollars: pnl,
            cum_pnl_dollars: runCum,
            trades: Array.isArray(item.trades) ? item.trades : [],
        };
    });

    const totalTrades = series.reduce((acc, s) => acc + s.trade_count, 0);
    const sameTotal = series.reduce((acc, s) => acc + s.same_day_count, 0);
    const multiTotal = series.reduce((acc, s) => acc + s.multiday_count, 0);
    if (badge) {
        const spanText = series.length > 0
            ? (series[0].date === series[series.length - 1].date ? series[0].date : `${series[0].date} \u2192 ${series[series.length - 1].date}`)
            : 'No Closed Days';
        badge.textContent = `${spanText} \u00b7 ${series.length} day${series.length === 1 ? '' : 's'} \u00b7 ${totalTrades} trade${totalTrades === 1 ? '' : 's'}`;
    }
    if (sub) {
        const mixNote = multiTotal > 0 ? `${sameTotal} same-day + ${multiTotal} multi-day` : 'same-day + overnight holds';
        sub.textContent = `Analyze \u2013 Daily P/L \u00b7 Realized closed-trade P/L across ${series.length} trading day${series.length === 1 ? '' : 's'} (${mixNote}).`;
    }

    if (series.length === 0) {
        const resetHint = allDatesDesc.length > 0
            ? '<button type="button" onclick="setDailyPnlWindow(\'all\')" class="mt-2 px-3 py-1 rounded-lg bg-cyan-600/25 hover:bg-cyan-600/40 border border-cyan-400/50 text-cyan-200 text-xs mono cursor-pointer">Show All Closed Days (' + allDatesDesc.length + ')</button>'
            : '';
        pane.innerHTML = `
            <div class="rounded-xl bg-slate-950/70 border border-slate-800 p-8 text-center mono space-y-2">
                <div class="text-sm font-bold text-slate-200">No Closed Trades Found</div>
                <div class="text-xs text-slate-400">${_dailyPnlWindow === 'range' ? `No closed trades settled between ${escSvg(fDate)} \u2192 ${escSvg(tDate)}.` : 'No closed trades are currently recorded in option_history.'}</div>
                ${resetHint}
            </div>
        `;
        return;
    }

    const fmtDol = (v) => v == null ? '--' : `${v >= 0 ? '+' : '-'}$${Math.abs(Number(v)).toFixed(2)}`;
    const valCls = (v) => v == null ? 'text-slate-300' : (Number(v) > 0 ? 'text-emerald-400' : (Number(v) < 0 ? 'text-rose-400' : 'text-slate-200'));

    const totalPnl = series.reduce((acc, s) => acc + s.actual_pnl_dollars, 0);
    const avgPnl = totalPnl / series.length;
    const greenDays = series.filter((s) => s.actual_pnl_dollars > 0).length;
    const redDays = series.filter((s) => s.actual_pnl_dollars < 0).length;
    const dayWinPct = (greenDays / series.length) * 100;
    let bestDay = series[0];
    let worstDay = series[0];
    series.forEach((s) => {
        if (s.actual_pnl_dollars > bestDay.actual_pnl_dollars) bestDay = s;
        if (s.actual_pnl_dollars < worstDay.actual_pnl_dollars) worstDay = s;
    });

    const toggleBtn = (active, onClickJs, label) => {
        const cls = active
            ? 'bg-cyan-600/30 border-cyan-400 text-white font-semibold'
            : 'bg-slate-900 border-slate-700/80 text-cyan-200 hover:border-cyan-400/60 hover:text-white';
        return `<button type="button" onclick="${onClickJs}" class="px-2 py-0.5 rounded border text-[10px] mono transition whitespace-nowrap cursor-pointer ${cls}">${label}</button>`;
    };

    const kpiHtml = `
        <div class="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-3 mono">
            <div class="rounded-xl bg-slate-950/70 border border-slate-800 p-3.5">
                <div class="text-[10px] uppercase text-slate-400 font-bold">Total Realized P/L</div>
                <div class="text-2xl font-extrabold mt-1 ${valCls(totalPnl)}">${fmtDol(totalPnl)}</div>
                <div class="text-[11px] mt-0.5 flex items-center justify-between text-slate-400">
                    <span>${totalTrades} closed trade${totalTrades === 1 ? '' : 's'}</span>
                    <span>${multiTotal > 0 ? `${sameTotal} 1d &middot; ${multiTotal} multi-day` : `${greenDays}G / ${redDays}R (${dayWinPct.toFixed(0)}%)`}</span>
                </div>
            </div>
            <div class="rounded-xl bg-slate-950/70 border border-slate-800 p-3.5">
                <div class="text-[10px] uppercase text-slate-400 font-bold">Average Daily P/L</div>
                <div class="text-2xl font-extrabold mt-1 ${valCls(avgPnl)}">${fmtDol(avgPnl)}</div>
                <div class="text-[11px] mt-0.5 flex items-center justify-between text-slate-400">
                    <span>Across ${series.length} trading day${series.length === 1 ? '' : 's'}</span>
                    <span>${(totalTrades / series.length).toFixed(1)} trades/day</span>
                </div>
            </div>
            <div class="rounded-xl bg-slate-950/70 border border-emerald-500/30 p-3.5">
                <div class="text-[10px] uppercase text-emerald-300 font-bold">Best Trading Day</div>
                <div class="text-2xl font-extrabold mt-1 ${valCls(bestDay.actual_pnl_dollars)}">${fmtDol(bestDay.actual_pnl_dollars)}</div>
                <div class="text-[11px] mt-0.5 flex items-center justify-between text-slate-400">
                    <span class="text-slate-200 font-semibold">${escSvg(bestDay.date)}</span>
                    <span>${bestDay.trade_count} trade${bestDay.trade_count === 1 ? '' : 's'}</span>
                </div>
            </div>
            <div class="rounded-xl bg-slate-950/70 border border-rose-500/30 p-3.5">
                <div class="text-[10px] uppercase text-rose-300 font-bold">Worst Trading Day</div>
                <div class="text-2xl font-extrabold mt-1 ${valCls(worstDay.actual_pnl_dollars)}">${fmtDol(worstDay.actual_pnl_dollars)}</div>
                <div class="text-[11px] mt-0.5 flex items-center justify-between text-slate-400">
                    <span class="text-slate-200 font-semibold">${escSvg(worstDay.date)}</span>
                    <span>${worstDay.trade_count} trade${worstDay.trade_count === 1 ? '' : 's'}</span>
                </div>
            </div>
        </div>
    `;

    const chartSvgHtml = renderDailyPnlChartSvg(series);
    const multiChipHtml = multiTotal > 0
        ? `<span class="text-[10px] px-2 py-0.5 rounded bg-indigo-500/15 text-indigo-200 border border-indigo-400/40">${multiTotal} Multi-Day Hold${multiTotal === 1 ? '' : 's'}</span>`
        : '';
    const chartCardHtml = `
        <div class="rounded-xl bg-slate-950/75 border border-slate-800 p-3.5 space-y-2.5">
            <div class="flex flex-wrap items-center justify-between gap-2">
                <div class="flex flex-wrap items-center gap-2 mono">
                    <span class="text-xs font-bold text-white uppercase tracking-wider">Daily Closed-Trade P/L Chart</span>
                    <span class="text-[10px] px-2 py-0.5 rounded bg-slate-900/90 text-amber-200 border border-dashed border-amber-500/50">${series.length} Trading Day${series.length === 1 ? '' : 's'}</span>
                    ${multiChipHtml}
                </div>
                <div class="flex flex-wrap items-center gap-1.5">
                    <span class="text-[9.5px] uppercase text-slate-500 mono font-bold">Metric:</span>
                    ${toggleBtn(_dailyPnlSeriesMode === 'daily', "setDailyPnlSeriesMode('daily')", 'Daily P/L ($)')}
                    ${toggleBtn(_dailyPnlSeriesMode === 'cumulative', "setDailyPnlSeriesMode('cumulative')", 'Cumulative P/L ($)')}
                    <span class="text-slate-700 mx-0.5">|</span>
                    <span class="text-[9.5px] uppercase text-slate-500 mono font-bold">Days:</span>
                    ${toggleBtn(_dailyPnlWindow === 'all', "setDailyPnlWindow('all')", `All (${allDatesDesc.length})`)}
                    ${toggleBtn(_dailyPnlWindow === 'last10', "setDailyPnlWindow('last10')", 'Last 10')}
                    ${toggleBtn(_dailyPnlWindow === 'range', "setDailyPnlWindow('range')", 'From\u2013To')}
                </div>
            </div>
            <div class="flex flex-wrap items-center gap-3 text-[10.5px] mono text-slate-300 px-1">
                <span class="inline-flex items-center gap-1.5"><span class="w-3 h-0.5 bg-sky-400 inline-block"></span>P/L Line</span>
                <span class="inline-flex items-center gap-1.5"><span class="w-2.5 h-2.5 rounded-full bg-emerald-500 inline-block"></span>Profit Day (&gt;$0)</span>
                <span class="inline-flex items-center gap-1.5"><span class="w-2.5 h-2.5 rounded-full bg-rose-400 inline-block"></span>Loss Day (&lt;$0)</span>
            </div>
            <div id="dailyPnlHoverReadout" class="px-3 py-1.5 rounded-lg bg-slate-900/90 border border-slate-800 text-[11px] mono text-slate-300 min-h-[28px] flex flex-wrap items-center">
                ${_DAILY_PNL_READOUT_DEFAULT}
            </div>
            <div class="overflow-x-auto">${chartSvgHtml}</div>
        </div>
    `;

    const tableRowsHtml = series.slice().reverse().map((s) => {
        const rowFrom = s.range_from || s.date;
        const rowTo = s.date;
        const tradesList = Array.isArray(s.trades) ? s.trades : [];
        const detailsHtml = tradesList.length > 0
            ? `<div class="mt-1 space-y-0.5">${tradesList.slice(0, 6).map((tr) => {
                const symLbl = escSvg(tr.contract || tr.symbol || '--');
                const spanTag = tr.is_multiday
                    ? `<span class="px-1 py-0.2 rounded bg-indigo-500/15 text-indigo-200 border border-indigo-400/35 text-[9px]">${escSvg(tr.buy_date)} &rarr; ${escSvg(tr.sell_date)}</span>`
                    : '';
                const pxTag = (tr.entry_price != null && tr.exit_price != null)
                    ? `<span class="text-slate-400">$${Number(tr.entry_price).toFixed(2)}&rarr;$${Number(tr.exit_price).toFixed(2)}</span>`
                    : '';
                const pctStr = tr.pnl_pct != null ? ` (${Number(tr.pnl_pct) >= 0 ? '+' : ''}${Number(tr.pnl_pct).toFixed(1)}%)` : '';
                const rsnTag = tr.exit_reason ? `<span class="text-slate-500">&middot; ${escSvg(tr.exit_reason)}</span>` : '';
                return `<div class="flex flex-wrap items-center gap-1.5 text-[10px]">
                    <span class="text-cyan-200 font-semibold">${symLbl}</span>
                    ${spanTag}
                    ${pxTag}
                    <span class="${valCls(tr.pnl_dollars)} font-semibold">${fmtDol(tr.pnl_dollars)}${pctStr}</span>
                    ${rsnTag}
                </div>`;
            }).join('')}${tradesList.length > 6 ? `<div class="text-[9.5px] text-slate-500">+${tradesList.length - 6} more closed trade(s)</div>` : ''}</div>`
            : '';
        const spanHint = rowFrom !== rowTo
            ? `<div class="text-[9.5px] text-indigo-300 mt-0.5">Hold span: ${escSvg(rowFrom)} &rarr; ${escSvg(rowTo)}</div>`
            : '';
        return `
        <tr class="border-b border-slate-800/50 hover:bg-slate-900/60 align-top">
            <td class="px-3 py-2 font-bold text-white whitespace-nowrap">${escSvg(s.date)}${spanHint}</td>
            <td class="px-3 py-2 text-right text-slate-300 whitespace-nowrap">${s.trade_count}${s.multiday_count > 0 ? `<div class="text-[9.5px] text-indigo-300">${s.multiday_count} multi-day</div>` : ''}</td>
            <td class="px-3 py-2 text-slate-300 min-w-[240px]">${detailsHtml || '<span class="text-slate-500">--</span>'}</td>
            <td class="px-3 py-2 text-right font-bold ${valCls(s.actual_pnl_dollars)} whitespace-nowrap">${fmtDol(s.actual_pnl_dollars)}</td>
            <td class="px-3 py-2 text-right font-semibold ${valCls(s.cum_pnl_dollars)} whitespace-nowrap">${fmtDol(s.cum_pnl_dollars)}</td>
            <td class="px-3 py-2 text-right whitespace-nowrap">
                <div class="inline-flex items-center gap-1.5">
                    <button type="button" onclick="selectAnalyzeDayRange('${escSvg(rowFrom)}','${escSvg(rowTo)}'); runAnalyzeDay('${escSvg(rowFrom)}','${escSvg(rowTo)}');" class="px-2 py-0.5 rounded bg-cyan-500/15 hover:bg-cyan-500/30 text-cyan-300 border border-cyan-500/35 text-[10px] font-semibold mono transition cursor-pointer">Overall &rarr;</button>
                    <button type="button" onclick="selectAnalyzeDayRange('${escSvg(rowFrom)}','${escSvg(rowTo)}'); openAnalyzeRatchetScopeModal('${escSvg(rowFrom)}','${escSvg(rowTo)}');" class="px-2 py-0.5 rounded bg-emerald-500/15 hover:bg-emerald-500/30 text-emerald-300 border border-emerald-500/35 text-[10px] font-semibold mono transition cursor-pointer">Ratchet &rarr;</button>
                </div>
            </td>
        </tr>`;
    }).join('');

    const tableHtml = `
        <div class="rounded-xl bg-slate-950/60 border border-slate-800 overflow-hidden mono text-[11px]">
            <div class="px-3.5 py-2.5 bg-slate-950 border-b border-slate-800 flex items-center justify-between gap-2">
                <span class="text-[10.5px] font-bold uppercase text-slate-300">Daily Closed-Trade P/L Breakdown (${series.length} Day${series.length === 1 ? '' : 's'})</span>
                <span class="text-[10px] text-slate-500">Realized P/L by US/Eastern close day (same-day + overnight holds)</span>
            </div>
            <div class="overflow-x-auto max-h-72 overflow-y-auto">
                <table class="w-full text-left border-collapse">
                    <thead class="bg-slate-950/80 text-[9.5px] uppercase text-slate-400 border-b border-slate-800 sticky top-0">
                        <tr>
                            <th class="px-3 py-2">Close Day</th>
                            <th class="px-3 py-2 text-right">Closed Trades</th>
                            <th class="px-3 py-2">Closed Trade Details</th>
                            <th class="px-3 py-2 text-right">Daily P/L</th>
                            <th class="px-3 py-2 text-right">Cumulative P/L</th>
                            <th class="px-3 py-2 text-right">Inspect Range</th>
                        </tr>
                    </thead>
                    <tbody>${tableRowsHtml}</tbody>
                </table>
            </div>
        </div>
    `;

    pane.innerHTML = kpiHtml + chartCardHtml + tableHtml;
}

// =========================================================================================
// ANALYZE - BUY SIDE (Minute-Summary Entry Quality & Gate Optimizer)
// =========================================================================================
const _ANALYZE_BUY_READOUT_DEFAULT = 'Hover a minute-summary dot, executed trade star, or time bucket to inspect entry kinematics &amp; forward returns.';

async function runAnalyzeBuy(explicitFrom, explicitTo) {
    if (!ANALYZE_DAY_ENABLED) return;
    if (typeof closeRatchetScatterContextMenu === 'function') closeRatchetScatterContextMenu();
    _analyzeDayMode = 'buy_side';
    _tradeAnalyzerShowingReadyView = false;
    selectTradeAnalyzerAction('buy_side', { skipReadyView: true });

    const fromInput = document.getElementById('analyzeDayFromInput');
    const toInput = document.getElementById('analyzeDayToInput');
    const todayIso = _analyzeDayTodayIso(0);
    let fromDate = String(explicitFrom || (fromInput ? fromInput.value : '') || todayIso).trim();
    let toDate = String(explicitTo || (toInput ? toInput.value : '') || fromDate || todayIso).trim();
    const pane = document.getElementById('analyzeDayPane');
    const badge = document.getElementById('analyzeDayDateBadge');
    if (!/^\d{4}-\d{2}-\d{2}$/.test(fromDate) || !/^\d{4}-\d{2}-\d{2}$/.test(toDate)) {
        if (pane) {
            pane.innerHTML = '<div class="text-xs text-amber-300 text-center py-10 mono">Please select valid From and Through dates (YYYY-MM-DD) above.</div>';
        }
        return;
    }
    if (fromDate > toDate) {
        const tmp = fromDate;
        fromDate = toDate;
        toDate = tmp;
    }
    if (fromInput) fromInput.value = fromDate;
    if (toInput) toInput.value = toDate;
    if (_analyzeDayLastDates.length > 0 || _analyzeDayOverallBounds) {
        renderAnalyzeDayQuickDates(_analyzeDayLastDates, fromDate, toDate, _analyzeDayOverallBounds);
    }
    const scopeLabel = fromDate === toDate ? fromDate : `${fromDate} \u2192 ${toDate}`;
    if (badge) badge.textContent = scopeLabel;
    _setAnalyzeDayActionsBusy('Scanning...');
    if (pane) {
        pane.innerHTML = `<div class="text-xs text-center py-14 mono temp-info-blink">Scanning <strong class="text-sky-300">logs/minute-summary-*.jsonl</strong> bars &amp; evaluating buy-side entry gates for <strong class="text-amber-300">${escSvg(scopeLabel)}</strong>...</div>`;
    }
    if (_analyzeDayAbortCtrl) {
        try { _analyzeDayAbortCtrl.abort(); } catch (_) {}
    }
    _analyzeDayAbortCtrl = typeof AbortController !== 'undefined' ? new AbortController() : null;
    const reqSeq = ++_analyzeDayReqSeq;
    let didTimeout = false;
    const timeoutId = _analyzeDayAbortCtrl
        ? setTimeout(() => {
            didTimeout = true;
            try { _analyzeDayAbortCtrl.abort(); } catch (_) {}
        }, _ANALYZE_BUY_TIMEOUT_MS)
        : null;
    try {
        const fetchOpts = { cache: 'no-store' };
        if (_analyzeDayAbortCtrl) fetchOpts.signal = _analyzeDayAbortCtrl.signal;
        const url = `/api/analyze-buy?from=${encodeURIComponent(fromDate)}&to=${encodeURIComponent(toDate)}&_ts=${Date.now()}`;
        const res = await fetch(url, fetchOpts);
        const payload = await res.json();
        if (reqSeq !== _analyzeDayReqSeq) return;
        if (res.ok && payload && payload.status === 'ok') {
            latestAnalyzeBuy = payload;
            _analyzeBuyHoverState = null;
            if (payload.overall_date_bounds) _analyzeDayOverallBounds = payload.overall_date_bounds;
            const normFrom = payload.from_date || fromDate;
            const normTo = payload.to_date || toDate;
            if (fromInput) fromInput.value = normFrom;
            if (toInput) toInput.value = normTo;
            renderAnalyzeDayQuickDates(payload.available_dates || _analyzeDayLastDates, normFrom, normTo, payload.overall_date_bounds || _analyzeDayOverallBounds);
            renderAnalyzeBuyModal();
        } else if (pane) {
            pane.innerHTML = `<div class="text-xs text-rose-400 text-center py-12 mono">Analyze \u2013 Buy Side failed: ${escSvg((payload && payload.message) || 'Unknown error')}</div>`;
        }
    } catch (err) {
        if (err && err.name === 'AbortError') {
            if (didTimeout && reqSeq === _analyzeDayReqSeq && pane) {
                pane.innerHTML = `<div class="text-xs text-rose-400 text-center py-12 mono">Analyze \u2013 Buy Side timed out after ${Math.round(_ANALYZE_BUY_TIMEOUT_MS / 1000)}s while scanning <strong class="text-amber-300">${escSvg(scopeLabel)}</strong>. Try a narrower date range or retry.</div>`;
            }
            return;
        }
        if (reqSeq === _analyzeDayReqSeq && pane) {
            pane.innerHTML = `<div class="text-xs text-rose-400 text-center py-12 mono">Analyze \u2013 Buy Side request error: ${escSvg((err && err.message) || String(err))}</div>`;
        }
    } finally {
        if (timeoutId !== null) clearTimeout(timeoutId);
        if (reqSeq === _analyzeDayReqSeq) {
            _setAnalyzeDayActionsBusy(null);
        }
    }
}

function copyAnalyzeBuyIniSnippet() {
    const txt = (latestAnalyzeBuy && latestAnalyzeBuy.changed_ini_snippet) || '';
    if (!txt) return;
    const btn = document.getElementById('btnCopyAnalyzeBuyIni');
    if (navigator.clipboard && navigator.clipboard.writeText) {
        navigator.clipboard.writeText(txt).then(() => {
            if (btn) {
                const prev = btn.textContent;
                btn.textContent = 'Copied!';
                setTimeout(() => { btn.textContent = prev; }, 1600);
            }
        }).catch(() => {});
    }
}

function setAnalyzeBuyChartView(viewName) {
    _analyzeBuyChartView = viewName === 'time_of_day' ? 'time_of_day' : 'signal_map';
    _analyzeBuyHoverState = null;
    renderAnalyzeBuyModal();
}

function setAnalyzeBuyAttrTab(tabName) {
    const allowed = ['by_regime', 'by_forecast', 'by_time_of_day', 'by_nasdaq', 'by_rsi_30d', 'by_symbol'];
    _analyzeBuyAttrTab = allowed.includes(tabName) ? tabName : 'by_regime';
    renderAnalyzeBuyModal();
}

function setAnalyzeBuyTableTab(tabName) {
    const allowed = ['exec_trades', 'opt_signals', 'all_signals'];
    _analyzeBuyTableTab = allowed.includes(tabName) ? tabName : 'exec_trades';
    renderAnalyzeBuyModal();
}

function _fmtBuyVal(v) {
    if (v === true) return 'true';
    if (v === false) return 'false';
    if (v === null || v === undefined || v === '') return '(none)';
    return String(v);
}

function _buildAnalyzeBuySignalMapSvg(d) {
    const pts = Array.isArray(d.scatter_points) ? d.scatter_points : [];
    const baseCfg = d.baseline_config || {};
    const optCfg = d.optimal_config || {};

    const W = 980;
    const H = 370;
    const padL = 64;
    const padR = 26;
    const padT = 26;
    const padB = 46;
    const plotW = W - padL - padR;
    const plotH = H - padT - padB;

    const baseRsiLow = Number(baseCfg.rsi_low || 35);
    const optRsiLow = Number(optCfg.rsi_low || baseRsiLow);
    const xVals = pts.map(p => Number(p.rsi)).filter(Number.isFinite);
    xVals.push(baseRsiLow, optRsiLow, 22, 46);
    let minX = Math.max(10, Math.floor(Math.min(...xVals) - 2));
    let maxX = Math.min(80, Math.ceil(Math.max(...xVals) + 2));
    if (maxX - minX < 16) maxX = minX + 16;

    const vVals = pts.map(p => Number(p.v)).filter(Number.isFinite);
    let maxAbsV = vVals.length > 0 ? Math.max(...vVals.map(v => Math.abs(v))) : 0.08;
    maxAbsV = Math.max(0.03, maxAbsV * 1.18);
    const minY = -maxAbsV;
    const maxY = maxAbsV;

    const px = (x) => padL + ((x - minX) / (maxX - minX || 1)) * plotW;
    const py = (y) => padT + (1 - (y - minY) / (maxY - minY || 1)) * plotH;
    const clampX = (x) => Math.max(padL, Math.min(padL + plotW, x));
    const clampY = (y) => Math.max(padT, Math.min(padT + plotH, y));

    const yZero = clampY(py(0));
    const xOptWall = clampX(px(optRsiLow));
    const xBaseWall = clampX(px(baseRsiLow));

    const gridEls = [];
    // Horizontal zero & velocity ticks
    const yTicks = [-maxAbsV, -maxAbsV * 0.5, 0, maxAbsV * 0.5, maxAbsV];
    for (const yv of yTicks) {
        const yy = py(yv);
        const isZ = Math.abs(yv) < 1e-6;
        gridEls.push(`<line x1="${padL}" y1="${yy.toFixed(1)}" x2="${padL + plotW}" y2="${yy.toFixed(1)}" stroke="${isZ ? '#64748b' : '#1e293b'}" stroke-width="${isZ ? '1.3' : '0.9'}" ${isZ ? 'stroke-dasharray="4,3"' : ''} />`);
        const lbl = isZ ? 'v = 0' : `${yv >= 0 ? '+' : ''}${yv.toFixed(3)}`;
        gridEls.push(`<text x="${padL - 8}" y="${(yy + 3).toFixed(1)}" text-anchor="end" fill="${isZ ? '#cbd5e1' : '#64748b'}" font-size="9.5" class="mono">${lbl}</text>`);
    }
    // Vertical RSI ticks
    const xStep = (maxX - minX) > 28 ? 5 : 4;
    const xStartTick = Math.ceil(minX / xStep) * xStep;
    for (let xv = xStartTick; xv <= maxX; xv += xStep) {
        const xx = px(xv);
        gridEls.push(`<line x1="${xx.toFixed(1)}" y1="${padT}" x2="${xx.toFixed(1)}" y2="${padT + plotH}" stroke="#1e293b" stroke-width="0.9" />`);
        gridEls.push(`<text x="${xx.toFixed(1)}" y="${padT + plotH + 16}" text-anchor="middle" fill="#64748b" font-size="9.5" class="mono">${xv}</text>`);
    }

    // Optimal Buy Qualification shaded box
    const optReqPosV = Boolean(optCfg.require_positive_velocity);
    const zoneYTop = padT;
    const zoneYBottom = optReqPosV ? yZero : (padT + plotH);
    const zoneH = Math.max(0, zoneYBottom - zoneYTop);
    const zoneW = Math.max(0, xOptWall - padL);
    const zoneHtml = `
        <rect x="${padL}" y="${zoneYTop}" width="${zoneW.toFixed(1)}" height="${zoneH.toFixed(1)}" fill="rgba(56,189,248,0.09)" />
        <text x="${padL + 8}" y="${padT + 14}" fill="#7dd3fc" font-size="9.5" font-weight="700" class="mono">OPTIMAL QUALIFY ZONE (RSI &lt;= ${optRsiLow}${optReqPosV ? ', v &gt; 0' : ''})</text>
        ${Math.abs(baseRsiLow - optRsiLow) > 0.05 ? `<line x1="${xBaseWall.toFixed(1)}" y1="${padT}" x2="${xBaseWall.toFixed(1)}" y2="${padT + plotH}" stroke="#94a3b8" stroke-width="1.4" stroke-dasharray="5,4" /><text x="${(xBaseWall + 4).toFixed(1)}" y="${padT + 26}" fill="#94a3b8" font-size="9" class="mono">Base RSI ${baseRsiLow}</text>` : ''}
        <line x1="${xOptWall.toFixed(1)}" y1="${padT}" x2="${xOptWall.toFixed(1)}" y2="${padT + plotH}" stroke="#38bdf8" stroke-width="1.8" stroke-dasharray="5,3" />
        <text x="${Math.max(padL + 6, xOptWall - 4).toFixed(1)}" y="${padT + plotH - 7}" text-anchor="end" fill="#38bdf8" font-size="9.5" font-weight="700" class="mono">Opt RSI &lt;= ${optRsiLow}</text>
    `;

    // Candidate dots first, then executed trade stars on foreground layer
    const dotEls = [];
    const execEls = [];
    const mappedPoints = [];

    pts.forEach((p, idx) => {
        const rsiVal = Number(p.rsi);
        const vVal = Number(p.v);
        if (!Number.isFinite(rsiVal) || !Number.isFinite(vVal)) return;
        const cx = clampX(px(rsiVal));
        const cy = clampY(py(vVal));
        mappedPoints.push({ idx, cx, cy, pt: p });

        if (p.kind === 'executed_trade') {
            const isWin = Number(p.actual_pnl_pct || 0) > 0;
            const starColor = isWin ? '#10b981' : '#f43f5e';
            const ringColor = p.opt_pass ? '#facc15' : '#94a3b8';
            // 5-point star centered at (cx, cy)
            const starPts = [];
            for (let k = 0; k < 10; k++) {
                const ang = (-Math.PI / 2) + (k * Math.PI / 5);
                const r = (k % 2 === 0) ? 7.2 : 3.2;
                starPts.push(`${(cx + r * Math.cos(ang)).toFixed(1)},${(cy + r * Math.sin(ang)).toFixed(1)}`);
            }
            execEls.push(`
                <g class="cursor-pointer">
                    <circle cx="${cx.toFixed(1)}" cy="${cy.toFixed(1)}" r="10" fill="none" stroke="${ringColor}" stroke-width="1.3" stroke-dasharray="${p.opt_pass ? '' : '2,2'}" opacity="0.85" />
                    <polygon points="${starPts.join(' ')}" fill="${starColor}" stroke="#020617" stroke-width="1.2" />
                </g>
            `);
        } else {
            let fill = '#94a3b8';
            if (p.outcome === 'winner') fill = '#10b981';
            else if (p.outcome === 'immediate_red') fill = '#f43f5e';
            else fill = '#f59e0b';
            const r = p.opt_pass ? 4.3 : 3.0;
            const op = p.opt_pass ? '0.92' : '0.42';
            const stroke = p.opt_pass ? '#e0f2fe' : '#0f172a';
            const sw = p.opt_pass ? '1.1' : '0.6';
            dotEls.push(`<circle cx="${cx.toFixed(1)}" cy="${cy.toFixed(1)}" r="${r}" fill="${fill}" fill-opacity="${op}" stroke="${stroke}" stroke-width="${sw}" />`);
        }
    });

    _analyzeBuyHoverState = { mode: 'signal_map', W, H, padL, padT, plotW, plotH, points: mappedPoints };

    const emptyNotice = mappedPoints.length === 0
        ? `<text x="${padL + plotW / 2}" y="${padT + plotH / 2}" text-anchor="middle" fill="#64748b" font-size="11.5" class="mono">No oversold minute-summary points or executed trade coordinates in selected date range</text>`
        : '';

    return `
        <svg id="analyzeBuyChartSvg" viewBox="0 0 ${W} ${H}" class="w-full h-auto rounded-lg bg-slate-950/90 border border-slate-800/80 select-none"
            onmousemove="_onAnalyzeBuyChartMouseMove(event)" onmouseleave="_onAnalyzeBuyChartMouseLeave()">
            ${zoneHtml}
            ${gridEls.join('')}
            <rect x="${padL}" y="${padT}" width="${plotW}" height="${plotH}" fill="none" stroke="#334155" stroke-width="1" />
            <text x="${padL + plotW / 2}" y="${H - 10}" text-anchor="middle" fill="#94a3b8" font-size="10.5" class="mono">1-Minute Oversold RSI (Entry Trigger Axis)</text>
            <text x="16" y="${padT + plotH / 2}" text-anchor="middle" transform="rotate(-90 16 ${padT + plotH / 2})" fill="#94a3b8" font-size="10.5" class="mono">Price Velocity (v)</text>
            ${dotEls.join('')}
            ${execEls.join('')}
            ${emptyNotice}
            <g id="analyzeBuyCrosshairLayer" class="pointer-events-none"></g>
        </svg>
    `;
}

function _buildAnalyzeBuyTimeBarSvg(d) {
    const buckets = (d.attribution && Array.isArray(d.attribution.by_time_of_day)) ? d.attribution.by_time_of_day : [];
    const W = 980;
    const H = 340;
    const padL = 62;
    const padR = 24;
    const padT = 30;
    const padB = 54;
    const plotW = W - padL - padR;
    const plotH = H - padT - padB;

    const vals = buckets.map(b => Number(b.avg_ret_15m_pct || 0));
    let maxAbs = vals.length ? Math.max(...vals.map(v => Math.abs(v))) : 5.0;
    maxAbs = Math.max(4.0, Math.ceil(maxAbs * 1.25));
    const py = (v) => padT + (1 - (v + maxAbs) / (2 * maxAbs)) * plotH;
    const y0 = py(0);

    const gridEls = [];
    for (const frac of [-1, -0.5, 0, 0.5, 1]) {
        const yv = frac * maxAbs;
        const yy = py(yv);
        gridEls.push(`<line x1="${padL}" y1="${yy.toFixed(1)}" x2="${padL + plotW}" y2="${yy.toFixed(1)}" stroke="${frac === 0 ? '#64748b' : '#1e293b'}" stroke-width="${frac === 0 ? '1.3' : '0.9'}" />`);
        gridEls.push(`<text x="${padL - 8}" y="${(yy + 3).toFixed(1)}" text-anchor="end" fill="#64748b" font-size="9.5" class="mono">${yv >= 0 ? '+' : ''}${yv.toFixed(1)}%</text>`);
    }

    const barEls = [];
    const mappedBuckets = [];
    const nB = Math.max(1, buckets.length);
    const slotW = plotW / nB;
    const barW = Math.min(82, slotW * 0.56);

    buckets.forEach((b, idx) => {
        const avg15 = Number(b.avg_ret_15m_pct || 0);
        const cnt = Number(b.count || 0);
        const cx = padL + slotW * (idx + 0.5);
        const bx = cx - barW / 2;
        const yVal = py(avg15);
        const topY = Math.min(y0, yVal);
        const barH = Math.max(cnt > 0 ? 3 : 0, Math.abs(yVal - y0));
        const col = avg15 >= 0 ? '#10b981' : '#f43f5e';
        const shortLbl = String(b.key || b.label || '').slice(0, 14);
        mappedBuckets.push({ idx, bx: padL + slotW * idx, bw: slotW, cx, topY, barH, col, b });

        barEls.push(`
            <g>
                <rect x="${bx.toFixed(1)}" y="${topY.toFixed(1)}" width="${barW.toFixed(1)}" height="${barH.toFixed(1)}" rx="4" fill="${col}" fill-opacity="${cnt > 0 ? '0.82' : '0.18'}" stroke="${col}" stroke-width="1" />
                <text x="${cx.toFixed(1)}" y="${(avg15 >= 0 ? Math.max(padT + 11, topY - 6) : Math.min(padT + plotH - 4, topY + barH + 12)).toFixed(1)}" text-anchor="middle" fill="${avg15 >= 0 ? '#6ee7b7' : '#fda4af'}" font-size="10" font-weight="700" class="mono">${cnt > 0 ? `${avg15 >= 0 ? '+' : ''}${avg15.toFixed(1)}%` : '--'}</text>
                <text x="${cx.toFixed(1)}" y="${padT + plotH + 16}" text-anchor="middle" fill="#cbd5e1" font-size="9.5" font-weight="600" class="mono">${escSvg(shortLbl)}</text>
                <text x="${cx.toFixed(1)}" y="${padT + plotH + 30}" text-anchor="middle" fill="#64748b" font-size="9" class="mono">n=${cnt} · W ${Number(b.win_rate_pct || 0).toFixed(0)}%</text>
            </g>
        `);
    });

    _analyzeBuyHoverState = { mode: 'time_of_day', W, H, padL, padT, plotW, plotH, buckets: mappedBuckets };

    return `
        <svg id="analyzeBuyChartSvg" viewBox="0 0 ${W} ${H}" class="w-full h-auto rounded-lg bg-slate-950/90 border border-slate-800/80 select-none"
            onmousemove="_onAnalyzeBuyChartMouseMove(event)" onmouseleave="_onAnalyzeBuyChartMouseLeave()">
            ${gridEls.join('')}
            <rect x="${padL}" y="${padT}" width="${plotW}" height="${plotH}" fill="none" stroke="#334155" stroke-width="1" />
            <text x="16" y="${padT + plotH / 2}" text-anchor="middle" transform="rotate(-90 16 ${padT + plotH / 2})" fill="#94a3b8" font-size="10" class="mono">Avg +15m Option-Eq Return %</text>
            ${barEls.join('')}
            <g id="analyzeBuyCrosshairLayer" class="pointer-events-none"></g>
        </svg>
    `;
}

function _onAnalyzeBuyChartMouseMove(evt) {
    const svg = document.getElementById('analyzeBuyChartSvg');
    const layer = document.getElementById('analyzeBuyCrosshairLayer');
    const readout = document.getElementById('analyzeBuyHoverReadout');
    const st = _analyzeBuyHoverState;
    if (!svg || !layer || !readout || !st) return;

    const rect = svg.getBoundingClientRect();
    if (!rect.width || !rect.height) return;
    const mx = ((evt.clientX - rect.left) / rect.width) * st.W;
    const my = ((evt.clientY - rect.top) / rect.height) * st.H;

    if (st.mode === 'time_of_day') {
        const hit = st.buckets.find(item => mx >= item.bx && mx <= item.bx + item.bw);
        if (!hit) {
            layer.innerHTML = '';
            readout.innerHTML = _ANALYZE_BUY_READOUT_DEFAULT;
            return;
        }
        const b = hit.b;
        layer.innerHTML = `<rect x="${(hit.cx - 32).toFixed(1)}" y="${st.padT}" width="64" height="${st.plotH}" fill="rgba(56,189,248,0.08)" stroke="#38bdf8" stroke-width="1" stroke-dasharray="3,3" />`;
        const a15 = Number(b.avg_ret_15m_pct || 0);
        const a5 = Number(b.avg_ret_5m_pct || 0);
        const a30 = Number(b.avg_ret_30m_pct || 0);
        readout.innerHTML = `
            <span class="font-bold text-white mr-2">${escSvg(b.label)}</span>
            <span class="text-slate-400 mr-2">Signals: <strong class="text-slate-100">${b.count}</strong></span>
            <span class="text-slate-400 mr-2">Win Rate: <strong class="${Number(b.win_rate_pct) >= 50 ? 'text-emerald-300' : 'text-amber-300'}">${Number(b.win_rate_pct || 0).toFixed(1)}%</strong></span>
            <span class="text-slate-400 mr-2">Immed-Red: <strong class="${Number(b.immediate_red_pct) >= 35 ? 'text-rose-300' : 'text-slate-200'}">${Number(b.immediate_red_pct || 0).toFixed(1)}%</strong></span>
            <span class="text-slate-400 mr-2">+5m: <strong class="${a5 >= 0 ? 'text-emerald-300' : 'text-rose-300'}">${a5 >= 0 ? '+' : ''}${a5.toFixed(2)}%</strong></span>
            <span class="text-slate-400 mr-2">+15m: <strong class="${a15 >= 0 ? 'text-emerald-300' : 'text-rose-300'}">${a15 >= 0 ? '+' : ''}${a15.toFixed(2)}%</strong></span>
            <span class="text-slate-400">+30m: <strong class="${a30 >= 0 ? 'text-emerald-300' : 'text-rose-300'}">${a30 >= 0 ? '+' : ''}${a30.toFixed(2)}%</strong></span>
        `;
        return;
    }

    // Signal map nearest-point search (prioritizing executed stars when close)
    let best = null;
    let bestD2 = Infinity;
    for (const item of st.points) {
        const dx = item.cx - mx;
        const dy = item.cy - my;
        let d2 = dx * dx + dy * dy;
        if (item.pt.kind === 'executed_trade') d2 *= 0.65;
        if (d2 < bestD2) {
            bestD2 = d2;
            best = item;
        }
    }
    if (!best || bestD2 > 1800) {
        layer.innerHTML = '';
        readout.innerHTML = _ANALYZE_BUY_READOUT_DEFAULT;
        return;
    }
    const p = best.pt;
    layer.innerHTML = `
        <line x1="${best.cx.toFixed(1)}" y1="${st.padT}" x2="${best.cx.toFixed(1)}" y2="${st.padT + st.plotH}" stroke="#38bdf8" stroke-width="1" stroke-dasharray="3,3" opacity="0.7" />
        <line x1="${st.padL}" y1="${best.cy.toFixed(1)}" x2="${st.padL + st.plotW}" y2="${best.cy.toFixed(1)}" stroke="#38bdf8" stroke-width="1" stroke-dasharray="3,3" opacity="0.7" />
        <circle cx="${best.cx.toFixed(1)}" cy="${best.cy.toFixed(1)}" r="10" fill="none" stroke="#fde047" stroke-width="1.6" />
    `;
    const isExec = p.kind === 'executed_trade';
    const qqqTxt = p.qqq_positive === true ? '<span class="text-emerald-300">QQQ+</span>' : (p.qqq_positive === false ? '<span class="text-rose-300">QQQ-</span>' : '<span class="text-slate-400">QQQ?</span>');
    const fmtEtInBrowser = (dStr, hhmmStr) => {
        if (typeof _etClockToBrowserClock === 'function' && hhmmStr) {
            const conv = _etClockToBrowserClock(hhmmStr, dStr || null);
            if (conv) return `${conv.dateIso} ${conv.hhmm} ${conv.tzAbbr}`;
        }
        return `${dStr || ''} ${hhmmStr || ''} ET`.trim();
    };
    const optWhyTxt = (typeof _formatReasonInBrowserTz === 'function')
        ? _formatReasonInBrowserTz(p.opt_reason || 'gate', p.et_date || null)
        : (p.opt_reason || 'gate');
    const optBadge = p.opt_pass
        ? '<span class="px-1.5 py-0.5 rounded bg-emerald-500/20 text-emerald-300 border border-emerald-500/40">OPT KEPT</span>'
        : `<span class="px-1.5 py-0.5 rounded bg-rose-500/20 text-rose-300 border border-rose-500/40">FILTERED (${escSvg(optWhyTxt)})</span>`;
    const metricsHtml = isExec
        ? `<span class="text-amber-300 font-bold mr-2">&#9733; ${escSvg(p.contract || p.symbol)}</span>
           <span class="text-slate-400 mr-2">Actual: <strong class="${Number(p.actual_pnl_dollars) >= 0 ? 'text-emerald-300' : 'text-rose-300'}">${Number(p.actual_pnl_dollars) >= 0 ? '+' : '-'}$${Math.abs(Number(p.actual_pnl_dollars || 0)).toFixed(2)} (${Number(p.actual_pnl_pct || 0).toFixed(1)}%)</strong></span>
           <span class="text-slate-400 mr-2">Peak MFE: <strong class="text-cyan-300">+${Number(p.peak_mfe_pct || 0).toFixed(1)}%</strong></span>`
        : `<span class="text-sky-300 font-bold mr-2">${escSvg(p.symbol)}</span>
           <span class="text-slate-400 mr-2">+15m: <strong class="${Number(p.ret_15m) >= 0 ? 'text-emerald-300' : 'text-rose-300'}">${p.ret_15m != null ? `${Number(p.ret_15m) >= 0 ? '+' : ''}${Number(p.ret_15m).toFixed(1)}%` : '--'}</strong></span>
           <span class="text-slate-400 mr-2">MFE/MAE 30m: <strong class="text-emerald-300">${p.mfe_30m != null ? `+${Number(p.mfe_30m).toFixed(1)}%` : '--'}</strong>/<strong class="text-rose-300">${p.mae_30m != null ? `${Number(p.mae_30m).toFixed(1)}%` : '--'}</strong></span>`;
    readout.innerHTML = `
        ${metricsHtml}
        <span class="text-slate-400 mr-2">${escSvg(fmtEtInBrowser(p.et_date, p.et_hhmm))}</span>
        <span class="text-slate-300 mr-2">RSI <strong>${p.rsi != null ? Number(p.rsi).toFixed(1) : '--'}</strong> &middot; v <strong>${p.v != null ? (Number(p.v) >= 0 ? '+' : '') + Number(p.v).toFixed(3) : '--'}</strong> &middot; a <strong>${p.a != null ? (Number(p.a) >= 0 ? '+' : '') + Number(p.a).toFixed(3) : '--'}</strong></span>
        <span class="mr-2">${qqqTxt} &middot; <span class="text-slate-300">${escSvg(p.regime || '--')}</span></span>
        ${optBadge}
    `;
}

function _onAnalyzeBuyChartMouseLeave() {
    const layer = document.getElementById('analyzeBuyCrosshairLayer');
    const readout = document.getElementById('analyzeBuyHoverReadout');
    if (layer) layer.innerHTML = '';
    if (readout) readout.innerHTML = _ANALYZE_BUY_READOUT_DEFAULT;
}

function renderAnalyzeBuyModal() {
    const pane = document.getElementById('analyzeDayPane');
    const d = latestAnalyzeBuy;
    if (!pane || !d) return;

    const sum = d.summary || {};
    const barsScanned = Number(sum.bars_scanned || 0);
    const filesScanned = Number(sum.minute_summary_files || 0);
    const symsList = Array.isArray(sum.symbols_covered) ? sum.symbols_covered : [];
    const effBeta = Number(sum.empirical_option_beta || 10);

    const fmtPct = (v, signed = false) => {
        const n = Number(v || 0);
        return `${signed && n >= 0 ? '+' : ''}${n.toFixed(1)}%`;
    };
    const fmtDol = (v) => {
        const n = Number(v || 0);
        return `${n >= 0 ? '+' : '-'}$${Math.abs(n).toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`;
    };
    const toggleBtn = (active, fnCall, lbl) => `
        <button type="button" onclick="${fnCall}" class="px-2.5 py-1 rounded-md border text-[10.5px] mono transition cursor-pointer ${active ? 'bg-sky-600/35 border-sky-400 text-white font-bold' : 'bg-slate-900 border-slate-700/80 text-slate-300 hover:border-sky-400/60 hover:text-white'}">${lbl}</button>
    `;

    // Notice banner when no minute-summary-*.jsonl snapshots matched the date range
    const missingBanner = barsScanned === 0
        ? `
        <div class="rounded-xl bg-amber-950/30 border border-amber-500/40 px-4 py-3 text-xs mono text-amber-200 flex flex-wrap items-center justify-between gap-2">
            <div>
                <strong>No <code>logs/minute-summary-*.jsonl</code> bars found in ${escSvg(d.from_date)} &ndash; ${escSvg(d.to_date)}</strong>
                <span class="text-slate-300 ml-1">(${filesScanned} minute-summary file${filesScanned === 1 ? '' : 's'} inspected on disk). Showing any closed trade entry audits captured from history caches.</span>
            </div>
        </div>`
        : '';

    // 1. Summary KPI Cards (5 cards)
    const baseWin = Number(sum.baseline_win_rate_pct || 0);
    const optWin = Number(sum.optimal_win_rate_pct || 0);
    const baseImRed = Number(sum.baseline_immediate_red_pct || 0);
    const optImRed = Number(sum.optimal_immediate_red_pct || 0);
    const optDeltaWin = optWin - baseWin;
    const savedDol = Number(sum.opt_prevented_loss_dollars || 0);
    const execCount = Number(sum.exec_trades_count || 0);

    const kpiHtml = `
        <div class="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-5 gap-3 mono">
            <div class="rounded-xl bg-slate-950/75 border border-slate-800 p-3.5">
                <div class="text-[10px] uppercase text-slate-400 font-bold">Minute-Summary Bars</div>
                <div class="text-xl font-extrabold text-sky-300 mt-1">${barsScanned.toLocaleString('en-US')}</div>
                <div class="text-[10.5px] text-slate-400 mt-1">${filesScanned} file${filesScanned === 1 ? '' : 's'} &middot; ${Number(sum.days_covered || 0)}d &middot; ${symsList.length} sym &middot; ${effBeta.toFixed(1)}x &beta;</div>
            </div>
            <div class="rounded-xl bg-slate-950/75 border border-slate-800 p-3.5">
                <div class="text-[10px] uppercase text-slate-400 font-bold">Baseline Entry Signals</div>
                <div class="text-xl font-extrabold text-white mt-1">${Number(sum.baseline_signals_count || 0)} <span class="text-xs font-semibold ${baseWin >= 50 ? 'text-emerald-300' : 'text-amber-300'}">(${baseWin.toFixed(1)}% Win)</span></div>
                <div class="text-[10.5px] text-slate-400 mt-1">Avg +15m: <strong class="${Number(sum.baseline_avg_ret_15m_pct || 0) >= 0 ? 'text-emerald-300' : 'text-rose-300'}">${fmtPct(sum.baseline_avg_ret_15m_pct, true)}</strong> &middot; MFE ${fmtPct(sum.baseline_avg_mfe_30m_pct, true)}</div>
            </div>
            <div class="rounded-xl bg-slate-950/75 border border-sky-500/40 p-3.5">
                <div class="text-[10px] uppercase text-sky-300 font-bold">Optimal Entry Gate</div>
                <div class="text-xl font-extrabold text-white mt-1">${Number(sum.optimal_signals_count || 0)} <span class="text-xs font-semibold ${optWin >= 50 ? 'text-emerald-300' : 'text-amber-300'}">(${optWin.toFixed(1)}% Win)</span></div>
                <div class="text-[10.5px] text-slate-400 mt-1">Avg +15m: <strong class="${Number(sum.optimal_avg_ret_15m_pct || 0) >= 0 ? 'text-emerald-300' : 'text-rose-300'}">${fmtPct(sum.optimal_avg_ret_15m_pct, true)}</strong> <span class="${optDeltaWin >= 0 ? 'text-emerald-300' : 'text-rose-300'}">(${optDeltaWin >= 0 ? '+' : ''}${optDeltaWin.toFixed(1)}pp Win)</span></div>
            </div>
            <div class="rounded-xl bg-slate-950/75 border border-slate-800 p-3.5">
                <div class="text-[10px] uppercase text-slate-400 font-bold">Immediate-Red Risk (&lt;3% MFE)</div>
                <div class="text-xl font-extrabold ${optImRed <= baseImRed ? 'text-emerald-300' : 'text-rose-300'} mt-1">${optImRed.toFixed(1)}% <span class="text-xs font-normal text-slate-400">vs ${baseImRed.toFixed(1)}%</span></div>
                <div class="text-[10.5px] text-slate-400 mt-1">Hits &le;-3% within 15m w/o arming</div>
            </div>
            <div class="rounded-xl bg-slate-950/75 border border-emerald-500/35 p-3.5">
                <div class="text-[10px] uppercase text-slate-400 font-bold">Executed Trade Audit (${execCount})</div>
                <div class="text-xl font-extrabold ${savedDol > 0 ? 'text-emerald-300' : 'text-slate-200'} mt-1">${Number(sum.opt_kept_exec_trades || 0)}/${execCount} Kept</div>
                <div class="text-[10.5px] text-slate-400 mt-1">${Number(sum.opt_prevented_losses || 0)} losers filtered (<strong class="text-emerald-300">+$${savedDol.toFixed(0)} saved</strong>) &middot; ${Number(sum.exec_unarmed_loss_count || 0)} unarmed</div>
            </div>
        </div>
    `;

    // 2. Interactive Buy-Side Chart Card
    const chartSvgHtml = _analyzeBuyChartView === 'time_of_day'
        ? _buildAnalyzeBuyTimeBarSvg(d)
        : _buildAnalyzeBuySignalMapSvg(d);

    const chartLegendHtml = _analyzeBuyChartView === 'signal_map'
        ? `
            <span class="inline-flex items-center gap-1.5"><span class="w-2.5 h-2.5 rounded-full bg-emerald-500 inline-block"></span>Win-First Bar (&ge;+3.5% MFE)</span>
            <span class="inline-flex items-center gap-1.5"><span class="w-2.5 h-2.5 rounded-full bg-rose-500 inline-block"></span>Immediate Red (&le;-3% / Unarmed)</span>
            <span class="inline-flex items-center gap-1.5"><span class="w-2.5 h-2.5 rounded-full bg-amber-500 inline-block"></span>Mixed Drift</span>
            <span class="inline-flex items-center gap-1.5 text-amber-200">&#9733; Executed Trade Overlay (Emerald Win / Rose Loss)</span>
        `
        : `
            <span class="inline-flex items-center gap-1.5"><span class="w-2.5 h-2.5 rounded bg-emerald-500 inline-block"></span>Positive +15m Edge</span>
            <span class="inline-flex items-center gap-1.5"><span class="w-2.5 h-2.5 rounded bg-rose-500 inline-block"></span>Negative +15m Drag</span>
            <span class="text-slate-400">Grouped across US/Eastern RTH windows from oversold candidate snapshots</span>
        `;

    const chartCardHtml = `
        <div class="rounded-xl bg-slate-950/75 border border-slate-800 p-3.5 space-y-2.5">
            <div class="flex flex-wrap items-center justify-between gap-2">
                <div class="flex flex-wrap items-center gap-2 mono">
                    <span class="text-xs font-bold text-white uppercase tracking-wider">Buy-Side Signal &amp; Entry Gate Telemetry</span>
                    <span class="text-[10px] px-2 py-0.5 rounded bg-slate-900 text-sky-300 border border-sky-500/35">${Number(sum.candidate_bars_count || 0)} Oversold Snapshots (5m deduped)</span>
                </div>
                <div class="flex flex-wrap items-center gap-1.5">
                    ${toggleBtn(_analyzeBuyChartView === 'signal_map', "setAnalyzeBuyChartView('signal_map')", 'Signal Map (RSI vs Velocity v)')}
                    ${toggleBtn(_analyzeBuyChartView === 'time_of_day', "setAnalyzeBuyChartView('time_of_day')", 'Time-of-Day Edge (ET)')}
                </div>
            </div>
            <div class="flex flex-wrap items-center gap-3 text-[10.5px] mono text-slate-300 px-1">${chartLegendHtml}</div>
            <div id="analyzeBuyHoverReadout" class="px-3 py-1.5 rounded-lg bg-slate-900/90 border border-slate-800 text-[11px] mono text-slate-300 min-h-[28px] flex flex-wrap items-center">${_ANALYZE_BUY_READOUT_DEFAULT}</div>
            <div class="overflow-x-auto">${chartSvgHtml}</div>
        </div>
    `;

    // 3. Optimal Entry Settings Diff + Copyable lib/parms.ini + Top 6 Candidates
    const changed = Array.isArray(d.changed_parms) ? d.changed_parms : [];
    const iniSnippet = String(d.changed_ini_snippet || '');
    const changedRowsHtml = changed.length > 0
        ? changed.map((c) => `
            <tr class="border-b border-slate-800/50 hover:bg-slate-900/50">
                <td class="px-3 py-2 font-bold text-sky-300 whitespace-nowrap">[${escSvg(c.section)}] ${escSvg(c.ini_key)}</td>
                <td class="px-3 py-2 text-slate-400 whitespace-nowrap">${escSvg(_fmtBuyVal(c.original))}</td>
                <td class="px-3 py-2 font-bold text-emerald-300 whitespace-nowrap">${escSvg(_fmtBuyVal(c.recommended))}</td>
                <td class="px-3 py-2 text-slate-300">${escSvg(c.reason || '')}</td>
            </tr>
        `).join('')
        : `<tr><td colspan="4" class="px-3 py-5 text-center text-slate-400">Baseline <code class="text-slate-200">[general]</code> / <code class="text-slate-200">[option_buyer]</code> gates already maximize risk-adjusted buy-side score on these bars.</td></tr>`;

    const cands = Array.isArray(d.top_candidates) ? d.top_candidates : [];
    const candRowsHtml = cands.length > 0
        ? cands.map((c) => `
            <tr class="border-b border-slate-800/50 hover:bg-slate-900/50 ${c.rank === 1 ? 'bg-sky-950/20' : ''}">
                <td class="px-2.5 py-2 font-bold ${c.rank === 1 ? 'text-sky-300' : 'text-slate-300'}">#${c.rank}</td>
                <td class="px-2.5 py-2 text-slate-200 whitespace-nowrap">${escSvg(c.entry_mode)}</td>
                <td class="px-2.5 py-2 text-right font-bold text-white">${c.rsi_low}</td>
                <td class="px-2.5 py-2 text-center">${c.require_positive_velocity ? '<span class="text-emerald-300">v&gt;0</span>' : '<span class="text-slate-500">any</span>'}</td>
                <td class="px-2.5 py-2 text-center">${c.nasdaq_must_be_positive ? '<span class="text-emerald-300">QQQ+</span>' : '<span class="text-slate-500">off</span>'}</td>
                <td class="px-2.5 py-2 text-center whitespace-nowrap">${c.rsi_30d_enabled ? `<span class="text-cyan-300">&gt;${c.rsi_30d_min}</span>` : '<span class="text-slate-500">off</span>'}</td>
                <td class="px-2.5 py-2 text-slate-300 whitespace-nowrap">${escSvg(c.entry_window)}</td>
                <td class="px-2.5 py-2 text-right text-slate-200">${c.signals_count}</td>
                <td class="px-2.5 py-2 text-right font-bold ${Number(c.win_rate_pct) >= 50 ? 'text-emerald-300' : 'text-amber-300'}">${Number(c.win_rate_pct || 0).toFixed(1)}%</td>
                <td class="px-2.5 py-2 text-right ${Number(c.immediate_red_pct) >= 35 ? 'text-rose-300' : 'text-slate-300'}">${Number(c.immediate_red_pct || 0).toFixed(1)}%</td>
                <td class="px-2.5 py-2 text-right font-bold ${Number(c.avg_ret_15m_pct) >= 0 ? 'text-emerald-300' : 'text-rose-300'}">${fmtPct(c.avg_ret_15m_pct, true)}</td>
                <td class="px-2.5 py-2 text-right text-emerald-300">${c.prevented_losses > 0 ? `${c.prevented_losses} (+$${Number(c.prevented_loss_dollars || 0).toFixed(0)})` : '--'}</td>
            </tr>
        `).join('')
        : `<tr><td colspan="12" class="px-3 py-5 text-center text-slate-400">No candidate buy schedules scored yet.</td></tr>`;

    const diffAndCandsHtml = `
        <div class="grid grid-cols-1 lg:grid-cols-3 gap-3 mono text-[11px]">
            <div class="lg:col-span-2 rounded-xl bg-slate-950/65 border border-slate-800 overflow-hidden">
                <div class="px-3.5 py-2.5 bg-slate-950 border-b border-slate-800 flex items-center justify-between gap-2">
                    <span class="text-[10.5px] font-bold uppercase text-sky-300">Optimal Buy Gate Diff (${changed.length} Changed)</span>
                    <span class="text-[10px] text-slate-400">Baseline: ${escSvg((d.baseline_config && d.baseline_config.entry_mode) || '--')} &middot; RSI &le; ${(d.baseline_config && d.baseline_config.rsi_low) || '--'}</span>
                </div>
                <div class="overflow-x-auto">
                    <table class="w-full text-left border-collapse">
                        <thead class="bg-slate-950/80 text-[9.5px] uppercase text-slate-400 border-b border-slate-800">
                            <tr>
                                <th class="px-3 py-2">Parameter</th>
                                <th class="px-3 py-2">Baseline</th>
                                <th class="px-3 py-2">Optimal</th>
                                <th class="px-3 py-2">Impact</th>
                            </tr>
                        </thead>
                        <tbody>${changedRowsHtml}</tbody>
                    </table>
                </div>
            </div>
            <div class="rounded-xl bg-slate-950/65 border border-slate-800 flex flex-col overflow-hidden">
                <div class="px-3.5 py-2.5 bg-slate-950 border-b border-slate-800 flex items-center justify-between gap-2">
                    <span class="text-[10.5px] font-bold uppercase text-slate-200">lib/parms.ini Snippet</span>
                    <button id="btnCopyAnalyzeBuyIni" type="button" onclick="copyAnalyzeBuyIniSnippet()" ${iniSnippet ? '' : 'disabled'} class="px-2.5 py-0.5 rounded bg-cyan-500/15 hover:bg-cyan-500/30 disabled:opacity-40 text-cyan-300 border border-cyan-500/35 text-[10px] font-semibold transition cursor-pointer">Copy INI</button>
                </div>
                <pre class="p-3.5 text-[11px] text-emerald-300 overflow-x-auto flex-1 leading-relaxed">${iniSnippet ? escSvg(iniSnippet) : '; No changes required — baseline entry gates match top score.'}</pre>
            </div>
        </div>

        <div class="rounded-xl bg-slate-950/60 border border-slate-800 overflow-hidden mono text-[11px]">
            <div class="px-3.5 py-2.5 bg-slate-950 border-b border-slate-800 flex items-center justify-between gap-2">
                <span class="text-[10.5px] font-bold uppercase text-slate-300">Top ${cands.length} Candidate Buy Gate Schedules</span>
                <span class="text-[10px] text-slate-500">Ranked by causal +15m expectancy, win-first rate &amp; avoided losers</span>
            </div>
            <div class="overflow-x-auto">
                <table class="w-full text-left border-collapse">
                    <thead class="bg-slate-950/80 text-[9.5px] uppercase text-slate-400 border-b border-slate-800">
                        <tr>
                            <th class="px-2.5 py-2">Rank</th>
                            <th class="px-2.5 py-2">Entry Mode</th>
                            <th class="px-2.5 py-2 text-right">RSI &le;</th>
                            <th class="px-2.5 py-2 text-center">Vel</th>
                            <th class="px-2.5 py-2 text-center">QQQ</th>
                            <th class="px-2.5 py-2 text-center">30D RSI</th>
                            <th class="px-2.5 py-2">Window ET</th>
                            <th class="px-2.5 py-2 text-right">Signals</th>
                            <th class="px-2.5 py-2 text-right">Win%</th>
                            <th class="px-2.5 py-2 text-right">Immed-Red</th>
                            <th class="px-2.5 py-2 text-right">Avg +15m</th>
                            <th class="px-2.5 py-2 text-right">Filtered Losers</th>
                        </tr>
                    </thead>
                    <tbody>${candRowsHtml}</tbody>
                </table>
            </div>
        </div>
    `;

    // 4. Feature Attribution Tabs + Executed Trade Audit & Qualifying Minute-Summary Signals Table
    const attrMap = d.attribution || {};
    const attrTabs = [
        ['by_regime', 'Regime'],
        ['by_forecast', 'Forecast / Cross'],
        ['by_time_of_day', 'Time of Day (ET)'],
        ['by_nasdaq', 'NASDAQ (QQQ)'],
        ['by_rsi_30d', '30D RSI Band'],
        ['by_symbol', 'Symbol'],
    ];
    const activeAttrRows = Array.isArray(attrMap[_analyzeBuyAttrTab]) ? attrMap[_analyzeBuyAttrTab] : [];
    const attrRowsHtml = activeAttrRows.length > 0
        ? activeAttrRows.map((r) => {
            const winP = Number(r.win_rate_pct || 0);
            const cnt = Number(r.count || 0);
            return `
            <tr class="border-b border-slate-800/50 hover:bg-slate-900/50">
                <td class="px-3 py-2 font-bold text-white whitespace-nowrap">${escSvg(r.label)}</td>
                <td class="px-3 py-2 text-right text-slate-300">${cnt}</td>
                <td class="px-3 py-2 text-right whitespace-nowrap">
                    <div class="inline-flex items-center gap-2 justify-end">
                        <div class="w-16 h-1.5 rounded-full bg-slate-800 overflow-hidden"><div class="h-full ${winP >= 50 ? 'bg-emerald-400' : 'bg-amber-400'}" style="width:${Math.max(0, Math.min(100, winP))}%"></div></div>
                        <span class="font-bold ${winP >= 50 ? 'text-emerald-300' : 'text-amber-300'}">${cnt > 0 ? winP.toFixed(1) + '%' : '--'}</span>
                    </div>
                </td>
                <td class="px-3 py-2 text-right ${Number(r.immediate_red_pct || 0) >= 35 ? 'text-rose-300' : 'text-slate-300'}">${cnt > 0 ? Number(r.immediate_red_pct || 0).toFixed(1) + '%' : '--'}</td>
                <td class="px-3 py-2 text-right ${Number(r.avg_ret_5m_pct || 0) >= 0 ? 'text-emerald-300' : 'text-rose-300'}">${cnt > 0 ? fmtPct(r.avg_ret_5m_pct, true) : '--'}</td>
                <td class="px-3 py-2 text-right ${Number(r.avg_ret_10m_pct || 0) >= 0 ? 'text-emerald-300' : 'text-rose-300'}">${cnt > 0 ? fmtPct(r.avg_ret_10m_pct, true) : '--'}</td>
                <td class="px-3 py-2 text-right font-bold ${Number(r.avg_ret_15m_pct || 0) >= 0 ? 'text-emerald-300' : 'text-rose-300'}">${cnt > 0 ? fmtPct(r.avg_ret_15m_pct, true) : '--'}</td>
                <td class="px-3 py-2 text-right ${Number(r.avg_ret_30m_pct || 0) >= 0 ? 'text-emerald-300' : 'text-rose-300'}">${cnt > 0 ? fmtPct(r.avg_ret_30m_pct, true) : '--'}</td>
                <td class="px-3 py-2 text-right text-emerald-300">${cnt > 0 ? fmtPct(r.avg_mfe_30m_pct, true) : '--'}</td>
                <td class="px-3 py-2 text-right text-rose-300">${cnt > 0 ? fmtPct(r.avg_mae_30m_pct, true) : '--'}</td>
            </tr>`;
        }).join('')
        : `<tr><td colspan="10" class="px-3 py-5 text-center text-slate-400">No oversold minute-summary cohorts available for this dimension.</td></tr>`;

    const attrPanelHtml = `
        <div class="rounded-xl bg-slate-950/60 border border-slate-800 overflow-hidden mono text-[11px]">
            <div class="px-3.5 py-2.5 bg-slate-950 border-b border-slate-800 flex flex-wrap items-center justify-between gap-2">
                <span class="text-[10.5px] font-bold uppercase text-sky-300">Minute-Summary Attribution (5m-Deduped Oversold Snapshots)</span>
                <div class="flex flex-wrap items-center gap-1.5">
                    ${attrTabs.map(([k, lbl]) => toggleBtn(_analyzeBuyAttrTab === k, `setAnalyzeBuyAttrTab('${k}')`, lbl)).join('')}
                </div>
            </div>
            <div class="overflow-x-auto">
                <table class="w-full text-left border-collapse">
                    <thead class="bg-slate-950/80 text-[9.5px] uppercase text-slate-400 border-b border-slate-800">
                        <tr>
                            <th class="px-3 py-2">Cohort</th>
                            <th class="px-3 py-2 text-right">Count</th>
                            <th class="px-3 py-2 text-right">Win-First Rate</th>
                            <th class="px-3 py-2 text-right">Immed-Red</th>
                            <th class="px-3 py-2 text-right">Avg +5m</th>
                            <th class="px-3 py-2 text-right">Avg +10m</th>
                            <th class="px-3 py-2 text-right">Avg +15m</th>
                            <th class="px-3 py-2 text-right">Avg +30m</th>
                            <th class="px-3 py-2 text-right">MFE 30m</th>
                            <th class="px-3 py-2 text-right">MAE 30m</th>
                        </tr>
                    </thead>
                    <tbody>${attrRowsHtml}</tbody>
                </table>
            </div>
        </div>
    `;

    // Executed Trades & Signals Table
    const execRows = Array.isArray(d.exec_audit_rows) ? d.exec_audit_rows : [];
    const sigRowsAll = Array.isArray(d.signal_rows) ? d.signal_rows : [];
    const sigRowsOpt = sigRowsAll.filter(r => r.opt_pass);
    const activeRows = _analyzeBuyTableTab === 'exec_trades'
        ? execRows
        : (_analyzeBuyTableTab === 'opt_signals' ? sigRowsOpt : sigRowsAll);

    const { tzName: buyTzName, tzAbbr: buyTzAbbr } = (typeof _getBrowserLocalTzInfo === 'function')
        ? _getBrowserLocalTzInfo()
        : ((typeof _getBrowserTzInfo === 'function') ? _getBrowserTzInfo() : { tzName: 'US/Eastern', tzAbbr: 'ET' });
    const isExecTab = _analyzeBuyTableTab === 'exec_trades';
    const detailRowsHtml = activeRows.length > 0
        ? activeRows.map((r) => {
            const qqqPill = r.qqq_positive === true
                ? '<span class="text-emerald-300">+</span>'
                : (r.qqq_positive === false ? '<span class="text-rose-300">&minus;</span>' : '<span class="text-slate-500">--</span>');
            const fmtReason = (txt) => (typeof _formatReasonInBrowserTz === 'function')
                ? _formatReasonInBrowserTz(txt, r.et_date || null, buyTzAbbr)
                : String(txt || '');
            const entryTimeDisp = (typeof _etClockToBrowserClock === 'function' && r.et_hhmm)
                ? (() => {
                    const c = _etClockToBrowserClock(r.et_hhmm, r.et_date || null);
                    return c ? `${c.dateIso} ${c.hhmm}` : `${r.et_date || ''} ${r.et_hhmm || ''}`.trim();
                })()
                : `${r.et_date || ''} ${r.et_hhmm || ''}`.trim();
            const optGate = r.opt_pass
                ? '<span class="px-1.5 py-0.5 rounded bg-emerald-500/15 text-emerald-300 border border-emerald-500/35 text-[10px]">KEPT</span>'
                : `<span class="px-1.5 py-0.5 rounded bg-rose-500/15 text-rose-300 border border-rose-500/35 text-[10px]">FILTER (${escSvg(fmtReason(r.opt_reason || ''))})</span>`;
            const baseGate = r.base_pass
                ? '<span class="text-slate-300">PASS</span>'
                : `<span class="text-slate-500">${escSvg(fmtReason(r.base_reason || 'skip'))}</span>`;
            const outcomeCol = isExecTab
                ? `<td class="px-2.5 py-2 text-right text-cyan-300 whitespace-nowrap">+${Number(r.peak_mfe_pct || 0).toFixed(1)}%</td>
                   <td class="px-2.5 py-2 text-right font-bold ${Number(r.actual_pnl_dollars || 0) >= 0 ? 'text-emerald-300' : 'text-rose-300'} whitespace-nowrap">${fmtDol(r.actual_pnl_dollars)} (${fmtPct(r.actual_pnl_pct, true)})</td>
                   <td class="px-2.5 py-2 text-slate-300 whitespace-nowrap">${escSvg(fmtReason(r.reason || '--'))}</td>`
                : `<td class="px-2.5 py-2 text-right font-bold ${Number(r.ret_15m || 0) >= 0 ? 'text-emerald-300' : 'text-rose-300'} whitespace-nowrap">${r.ret_15m != null ? fmtPct(r.ret_15m, true) : '--'}</td>
                   <td class="px-2.5 py-2 text-right whitespace-nowrap"><span class="text-emerald-300">${r.mfe_30m != null ? fmtPct(r.mfe_30m, true) : '--'}</span> / <span class="text-rose-300">${r.mae_30m != null ? fmtPct(r.mae_30m, true) : '--'}</span></td>
                   <td class="px-2.5 py-2 whitespace-nowrap">${r.hit_win_before_loss ? '<span class="text-emerald-300 font-bold">WIN-FIRST</span>' : (r.immediate_red ? '<span class="text-rose-300 font-bold">IMMED-RED</span>' : '<span class="text-amber-300">MIXED</span>')}</td>`;
            return `
            <tr class="border-b border-slate-800/50 hover:bg-slate-900/55">
                <td class="px-2.5 py-2 font-bold text-white whitespace-nowrap">${escSvg(isExecTab ? (r.contract || r.symbol) : r.symbol)}</td>
                <td class="px-2.5 py-2 text-slate-300 whitespace-nowrap" title="Market ET: ${escSvg(r.et_date || '')} ${escSvg(r.et_hhmm || '')} ET">${escSvg(entryTimeDisp)}</td>
                <td class="px-2.5 py-2 text-right text-slate-200">${r.rsi != null ? Number(r.rsi).toFixed(1) : '--'}</td>
                <td class="px-2.5 py-2 text-right ${Number(r.v || 0) > 0 ? 'text-emerald-300' : 'text-rose-300'}">${r.v != null ? (Number(r.v) >= 0 ? '+' : '') + Number(r.v).toFixed(3) : '--'}</td>
                <td class="px-2.5 py-2 text-right ${Number(r.a || 0) > 0 ? 'text-emerald-300' : 'text-rose-300'}">${r.a != null ? (Number(r.a) >= 0 ? '+' : '') + Number(r.a).toFixed(3) : '--'}</td>
                <td class="px-2.5 py-2 text-right text-slate-300">${r.rsi_30d != null ? Number(r.rsi_30d).toFixed(1) : '--'}</td>
                <td class="px-2.5 py-2 text-center">${qqqPill}</td>
                <td class="px-2.5 py-2 text-slate-300 whitespace-nowrap">${escSvg(r.regime || '--')}</td>
                ${outcomeCol}
                <td class="px-2.5 py-2 whitespace-nowrap">${baseGate}</td>
                <td class="px-2.5 py-2 whitespace-nowrap">${optGate}</td>
            </tr>`;
        }).join('')
        : `<tr><td colspan="13" class="px-3 py-5 text-center text-slate-400">No rows in this view for ${escSvg(d.from_date)} &ndash; ${escSvg(d.to_date)}.</td></tr>`;

    const auditPanelHtml = `
        <div class="rounded-xl bg-slate-950/60 border border-slate-800 overflow-hidden mono text-[11px]">
            <div class="px-3.5 py-2.5 bg-slate-950 border-b border-slate-800 flex flex-wrap items-center justify-between gap-2">
                <span class="text-[10.5px] font-bold uppercase text-slate-200">Entry Gate Audit &amp; Minute-Summary Signals</span>
                <div class="flex flex-wrap items-center gap-1.5">
                    ${toggleBtn(_analyzeBuyTableTab === 'exec_trades', "setAnalyzeBuyTableTab('exec_trades')", `Executed Trades (${execRows.length})`)}
                    ${toggleBtn(_analyzeBuyTableTab === 'opt_signals', "setAnalyzeBuyTableTab('opt_signals')", `Optimal Signals (${sigRowsOpt.length})`)}
                    ${toggleBtn(_analyzeBuyTableTab === 'all_signals', "setAnalyzeBuyTableTab('all_signals')", `All Signals (${sigRowsAll.length})`)}
                </div>
            </div>
            <div class="overflow-x-auto max-h-80 overflow-y-auto">
                <table class="w-full text-left border-collapse">
                    <thead class="bg-slate-950/80 text-[9.5px] uppercase text-slate-400 border-b border-slate-800 sticky top-0">
                        <tr>
                            <th class="px-2.5 py-2">${isExecTab ? 'Contract' : 'Ticker'}</th>
                            <th class="px-2.5 py-2" title="Timestamps displayed in browser timezone: ${escSvg(buyTzName)}">Entry (${escSvg(buyTzAbbr)})</th>
                            <th class="px-2.5 py-2 text-right">RSI</th>
                            <th class="px-2.5 py-2 text-right">Vel v</th>
                            <th class="px-2.5 py-2 text-right">Acc a</th>
                            <th class="px-2.5 py-2 text-right">30D RSI</th>
                            <th class="px-2.5 py-2 text-center">QQQ</th>
                            <th class="px-2.5 py-2">Regime</th>
                            ${isExecTab
                                ? '<th class="px-2.5 py-2 text-right">Peak MFE</th><th class="px-2.5 py-2 text-right">Actual P/L</th><th class="px-2.5 py-2">Exit Reason</th>'
                                : '<th class="px-2.5 py-2 text-right">Avg +15m</th><th class="px-2.5 py-2 text-right">MFE / MAE 30m</th><th class="px-2.5 py-2">Outcome</th>'}
                            <th class="px-2.5 py-2">Base Gate</th>
                            <th class="px-2.5 py-2">Optimal Gate</th>
                        </tr>
                    </thead>
                    <tbody>${detailRowsHtml}</tbody>
                </table>
            </div>
        </div>
    `;

    pane.innerHTML = missingBanner + kpiHtml + chartCardHtml + diffAndCandsHtml + attrPanelHtml + auditPanelHtml;
}

let latestStrikeAnalysis = null;
let strikeAnalysisSymbolFilter = '';
let strikeAnalysisLimit = 25;
let selectedStrikeEventId = null;
let _strikeAbortCtrl = null;
let _strikeReqSeq = 0;
let _strikeSearchDebounce = null;

async function openStrikeAnalysisPanel(symbolFilter = '') {
    if (!STRIKE_ANALYZER_ENABLED) return;
    if (typeof symbolFilter === 'string') {
        strikeAnalysisSymbolFilter = symbolFilter.trim().toUpperCase();
    }
    const inp = document.getElementById('strikeSymbolInput');
    if (inp) inp.value = strikeAnalysisSymbolFilter;
    const limSel = document.getElementById('strikeLimitSelect');
    if (limSel) limSel.value = String(strikeAnalysisLimit || 25);

    const modal = document.getElementById('strikeAnalysisModal');
    if (modal) modal.classList.remove('hidden');
    await fetchStrikeAnalysis(false);
}

function closeStrikeAnalysisModal() {
    if (_strikeSearchDebounce) {
        clearTimeout(_strikeSearchDebounce);
        _strikeSearchDebounce = null;
    }
    if (_strikeAbortCtrl) {
        try { _strikeAbortCtrl.abort(); } catch (_) {}
        _strikeAbortCtrl = null;
    }
    const modal = document.getElementById('strikeAnalysisModal');
    if (modal) modal.classList.add('hidden');
}

function onStrikeSymbolInput(val) {
    strikeAnalysisSymbolFilter = String(val || '').trim().toUpperCase();
    if (_strikeSearchDebounce) clearTimeout(_strikeSearchDebounce);
    _strikeSearchDebounce = setTimeout(() => {
        _strikeSearchDebounce = null;
        fetchStrikeAnalysis(false);
    }, 280);
}

function onStrikeLimitChange(val) {
    const n = parseInt(val, 10);
    strikeAnalysisLimit = (Number.isFinite(n) && n > 0) ? n : 25;
    fetchStrikeAnalysis(false);
}

function selectStrikeEvent(evId) {
    selectedStrikeEventId = evId;
    renderStrikeAnalysisModal();
}

async function fetchStrikeAnalysis(forceRefresh = false) {
    if (!STRIKE_ANALYZER_ENABLED) return;
    const pane = document.getElementById('strikeAnalysisPane');
    const btn = document.getElementById('btnStrikeReanalyze');
    if (btn) {
        btn.disabled = true;
        btn.textContent = forceRefresh ? 'Analyzing...' : 'Loading...';
    }
    if (pane && (!latestStrikeAnalysis || forceRefresh)) {
        pane.innerHTML = `<div class="text-xs text-center py-12 mono temp-info-blink">Scanning saved BUY option chains, linking trades &amp; fetching 1m option bars...</div>`;
    }
    if (_strikeAbortCtrl) {
        try { _strikeAbortCtrl.abort(); } catch (_) {}
    }
    _strikeAbortCtrl = typeof AbortController !== 'undefined' ? new AbortController() : null;
    const reqSeq = ++_strikeReqSeq;
    try {
        const params = new URLSearchParams();
        if (strikeAnalysisSymbolFilter) params.set('symbol', strikeAnalysisSymbolFilter);
        params.set('limit', String(strikeAnalysisLimit || 25));
        if (forceRefresh) params.set('force', '1');
        params.set('_ts', String(Date.now()));
        const fetchOpts = { cache: 'no-store' };
        if (_strikeAbortCtrl) fetchOpts.signal = _strikeAbortCtrl.signal;
        const res = await fetch(`/api/strike-analysis?${params.toString()}`, fetchOpts);
        const data = await res.json();
        if (reqSeq !== _strikeReqSeq) return;
        if (res.ok && data && data.status === 'ok') {
            latestStrikeAnalysis = data;
            const evs = Array.isArray(data.events) ? data.events : [];
            if (evs.length > 0 && !evs.some(e => e.event_id === selectedStrikeEventId)) {
                selectedStrikeEventId = evs[0].event_id;
            } else if (evs.length === 0) {
                selectedStrikeEventId = null;
            }
            renderStrikeAnalysisModal();
        } else if (pane) {
            pane.innerHTML = `<div class="text-xs text-rose-400 text-center py-10 mono">Failed to run strike analysis: ${escSvg((data && data.message) || 'Unknown error')}</div>`;
        }
    } catch (err) {
        if (err && err.name === 'AbortError') return;
        if (pane) {
            pane.innerHTML = `<div class="text-xs text-rose-400 text-center py-10 mono">Strike analysis error: ${escSvg(err.message)}</div>`;
        }
    } finally {
        if (btn) {
            btn.disabled = false;
            btn.textContent = 'Re-analyze';
        }
    }
}

function _fmtStrikePct(v) {
    if (v === null || v === undefined || !Number.isFinite(Number(v))) return '<span class="text-slate-500">--</span>';
    const n = Number(v);
    const cls = n > 0 ? 'text-emerald-400' : (n < 0 ? 'text-rose-400' : 'text-slate-300');
    return `<span class="font-semibold ${cls}">${n > 0 ? '+' : ''}${n.toFixed(1)}%</span>`;
}

function _fmtStrikeNum(v, decimals = 2, prefix = '') {
    if (v === null || v === undefined || !Number.isFinite(Number(v))) return '--';
    return `${prefix}${Number(v).toFixed(decimals)}`;
}

function _fmtStrikeCell(hObj) {
    if (!hObj || hObj.ret_pct === null || hObj.ret_pct === undefined) {
        return `<span class="text-slate-500">--</span>`;
    }
    const pct = Number(hObj.ret_pct);
    const cls = pct > 0 ? 'text-emerald-400' : (pct < 0 ? 'text-rose-400' : 'text-slate-300');
    const pxTxt = Number.isFinite(Number(hObj.price)) ? `@${Number(hObj.price).toFixed(2)}` : '';
    return `<div class="font-semibold ${cls}">${pct > 0 ? '+' : ''}${pct.toFixed(1)}%</div>${pxTxt ? `<div class="text-[9px] text-slate-500">${pxTxt}</div>` : ''}`;
}

function renderStrikeAnalysisModal() {
    const pane = document.getElementById('strikeAnalysisPane');
    const badge = document.getElementById('strikeModalBadge');
    const sub = document.getElementById('strikeModalSubtitle');
    if (!pane) return;

    const data = latestStrikeAnalysis || {};
    const events = Array.isArray(data.events) ? data.events : [];
    const summary = data.summary || {};
    const byRank = Array.isArray(summary.by_rank) ? summary.by_rank : [];

    if (badge) {
        badge.textContent = `${events.length} BUY signal${events.length === 1 ? '' : 's'}`;
    }
    if (sub) {
        const symLbl = data.symbol_filter ? `Symbol: ${data.symbol_filter}` : 'All Symbols';
        const barInfo = data.bars_note ? ` · ${data.bars_note}` : '';
        sub.textContent = `${symLbl} · ${summary.executed_signals || 0} executed trades matched · ${summary.exit_chains_matched || 0} exit chains captured${barInfo}`;
    }

    if (events.length === 0) {
        pane.innerHTML = `
            <div class="flex-1 flex flex-col items-center justify-center text-center p-8 space-y-2">
                <div class="text-sm font-semibold text-slate-300">No BUY Option Chain Snapshots Found</div>
                <p class="text-xs text-slate-400 max-w-lg">
                    Option chain snapshots saved under <code class="mono text-indigo-300">logs/optionchains/*-BUY-*.json</code>
                    ${data.symbol_filter ? `for <strong class="text-white">${escSvg(data.symbol_filter)}</strong>` : ''} will appear here for multi-strike return comparison.
                </p>
            </div>`;
        return;
    }

    const curRow = byRank.find(r => r.otm_rank === 2) || null;
    const best15 = summary.best_rank_15m;
    const bestAct = summary.best_rank_actual;
    const insightParts = [];
    if (curRow && curRow.avg_ret_15m !== null && curRow.avg_ret_15m !== undefined) {
        insightParts.push(`Current +2 OTM avg +15m: <strong class="${curRow.avg_ret_15m >= 0 ? 'text-emerald-300' : 'text-rose-300'}">${curRow.avg_ret_15m >= 0 ? '+' : ''}${Number(curRow.avg_ret_15m).toFixed(1)}%</strong> (${curRow.win_rate_15m !== null ? `${Number(curRow.win_rate_15m).toFixed(0)}% win` : 'n/a'})`);
    }
    if (best15 && best15.label) {
        insightParts.push(`Top +15m Strike Rank: <strong class="text-indigo-300">${escSvg(best15.label)}</strong> (<span class="${best15.avg_ret >= 0 ? 'text-emerald-300' : 'text-rose-300'}">${best15.avg_ret >= 0 ? '+' : ''}${Number(best15.avg_ret).toFixed(1)}%</span>)`);
    }
    if (bestAct && bestAct.label) {
        insightParts.push(`Top Actual-Exit Rank: <strong class="text-amber-300">${escSvg(bestAct.label)}</strong> (<span class="${bestAct.avg_ret >= 0 ? 'text-emerald-300' : 'text-rose-300'}">${bestAct.avg_ret >= 0 ? '+' : ''}${Number(bestAct.avg_ret).toFixed(1)}%</span>)`);
    }

    const scoreboardRows = byRank.map(r => {
        const isCur = r.otm_rank === 2;
        const isBest15 = best15 && best15.otm_rank === r.otm_rank;
        const rowBg = isCur ? 'bg-indigo-950/35 border-indigo-500/40' : 'hover:bg-slate-900/60';
        return `
            <tr class="border-b border-slate-800/60 ${rowBg}">
                <td class="px-2.5 py-1.5 whitespace-nowrap font-semibold ${isCur ? 'text-indigo-200' : 'text-slate-200'}">
                    ${escSvg(r.label)}
                    ${isCur ? `<span class="ml-1 text-[9px] px-1 py-0.5 rounded bg-indigo-500/25 text-indigo-200 border border-indigo-400/40">CURRENT</span>` : ''}
                    ${isBest15 ? `<span class="ml-1 text-[9px] px-1 py-0.5 rounded bg-emerald-500/20 text-emerald-300 border border-emerald-500/40">BEST 15m</span>` : ''}
                </td>
                <td class="px-2 py-1.5 text-right text-slate-300">${r.count || 0}</td>
                <td class="px-2 py-1.5 text-right text-slate-200">${_fmtStrikeNum(r.avg_entry_ask, 2, '$')}</td>
                <td class="px-2 py-1.5 text-right text-slate-300">${r.avg_spread_pct !== null && r.avg_spread_pct !== undefined ? `${Number(r.avg_spread_pct).toFixed(1)}%` : '--'}</td>
                <td class="px-2 py-1.5 text-right text-slate-300">${_fmtStrikeNum(r.avg_delta, 2)}</td>
                <td class="px-2 py-1.5 text-right">${_fmtStrikePct(r.avg_ret_5m)}</td>
                <td class="px-2 py-1.5 text-right">${_fmtStrikePct(r.avg_ret_10m)}</td>
                <td class="px-2 py-1.5 text-right">${_fmtStrikePct(r.avg_ret_15m)}</td>
                <td class="px-2 py-1.5 text-right">${_fmtStrikePct(r.avg_ret_30m)}</td>
                <td class="px-2 py-1.5 text-right">${_fmtStrikePct(r.avg_ret_60m)}</td>
                <td class="px-2 py-1.5 text-right">${_fmtStrikePct(r.avg_ret_actual)}</td>
                <td class="px-2 py-1.5 text-right">${_fmtStrikePct(r.avg_ret_peak)}</td>
                <td class="px-2 py-1.5 text-right text-slate-300">${r.win_rate_15m !== null && r.win_rate_15m !== undefined ? `${Number(r.win_rate_15m).toFixed(0)}%` : '--'}</td>
                <td class="px-2 py-1.5 text-right text-slate-200">${r.best_count_15m || 0} / ${r.best_count_actual || 0}</td>
            </tr>
        `;
    }).join('');

    const activeEv = events.find(e => e.event_id === selectedStrikeEventId) || events[0];
    const eventListHtml = events.map(ev => {
        const isSel = activeEv && ev.event_id === activeEv.event_id;
        const tr = ev.matched_trade;
        const pnlBadge = tr && tr.total_pnl_pct !== null && tr.total_pnl_pct !== undefined
            ? `<span class="text-[9.5px] px-1.5 py-0.5 rounded border ${tr.total_pnl_pct >= 0 ? 'bg-emerald-500/15 text-emerald-300 border-emerald-500/35' : 'bg-rose-500/15 text-rose-300 border-rose-500/35'}">${tr.total_pnl_pct >= 0 ? '+' : ''}${Number(tr.total_pnl_pct).toFixed(1)}%</span>`
            : `<span class="text-[9.5px] px-1.5 py-0.5 rounded bg-slate-800 text-slate-400 border border-slate-700">Signal</span>`;
        const bestTag = ev.best_rank_15m_label
            ? `<span class="text-emerald-300">Best 15m: ${escSvg(ev.best_rank_15m_label)}</span>`
            : `<span class="text-slate-500">${ev.expiry || ''}</span>`;
        return `
            <button type="button" onclick="selectStrikeEvent('${escSvg(ev.event_id)}')" class="w-full text-left p-2.5 rounded-xl border transition ${isSel ? 'bg-indigo-950/50 border-indigo-500/60' : 'bg-slate-950/60 border-slate-800/80 hover:border-slate-700 hover:bg-slate-900/70'}">
                <div class="flex items-center justify-between gap-2">
                    <span class="font-bold text-white text-xs mono">${escSvg(ev.symbol)} <span class="text-[10px] font-normal text-slate-400">RSI ${ev.rsi !== null && ev.rsi !== undefined ? Number(ev.rsi).toFixed(1) : '--'}${ev.rsi_30d !== null && ev.rsi_30d !== undefined ? ` · 30D ${Number(ev.rsi_30d).toFixed(1)}` : ''}</span></span>
                    ${pnlBadge}
                </div>
                <div class="flex items-center justify-between gap-2 text-[10px] mono text-slate-400 mt-1">
                    <span>${escSvg(ev.timestamp_short || ev.timestamp_display || '--')}</span>
                    <span>${ev.spot_price ? `$${Number(ev.spot_price).toFixed(2)}` : '--'}</span>
                </div>
                <div class="flex items-center justify-between gap-2 text-[10px] mono mt-1">
                    ${bestTag}
                    <span class="text-slate-500">${ev.expiry || ''}</span>
                </div>
            </button>
        `;
    }).join('');

    let detailHtml = `<div class="text-xs text-slate-500 text-center py-10 mono">Select a BUY signal on the left.</div>`;
    if (activeEv) {
        const kin = activeEv.kinematics || {};
        const tr = activeEv.matched_trade || null;
        const candRows = (Array.isArray(activeEv.candidates) ? activeEv.candidates : []).map(c => {
            const isPicked = !!c.is_current_pick || !!c.is_matched_contract;
            const isBest15 = activeEv.best_rank_15m !== null && activeEv.best_rank_15m === c.otm_rank;
            const isBestAct = activeEv.best_rank_actual !== null && activeEv.best_rank_actual === c.otm_rank;
            const h = c.horizons || {};
            const exitSpread = (c.exit_bid !== null && c.exit_bid !== undefined && c.exit_ask !== null && c.exit_ask !== undefined)
                ? `$${Number(c.exit_bid).toFixed(2)}/${Number(c.exit_ask).toFixed(2)}${c.exit_spread_pct !== null && c.exit_spread_pct !== undefined ? ` (${Number(c.exit_spread_pct).toFixed(1)}%)` : ''}`
                : '--';
            return `
                <tr class="border-b border-slate-800/60 ${isPicked ? 'bg-indigo-950/35' : 'hover:bg-slate-900/50'}">
                    <td class="px-2.5 py-2 whitespace-nowrap">
                        <span class="font-semibold ${isPicked ? 'text-indigo-200' : 'text-slate-200'}">${escSvg(c.label)}</span>
                        ${c.is_matched_contract ? `<div class="text-[9px] text-emerald-300 font-semibold">BOUGHT</div>` : (isPicked ? `<div class="text-[9px] text-indigo-300">CURRENT +2</div>` : '')}
                        ${isBest15 ? `<span class="inline-block text-[8.5px] px-1 rounded bg-emerald-500/20 text-emerald-300 border border-emerald-500/40 mr-1">Best 15m</span>` : ''}
                        ${isBestAct ? `<span class="inline-block text-[8.5px] px-1 rounded bg-amber-500/20 text-amber-300 border border-amber-500/40">Best Exit</span>` : ''}
                    </td>
                    <td class="px-2 py-2 whitespace-nowrap text-slate-300">${escSvg(c.contract)}</td>
                    <td class="px-2 py-2 text-right font-semibold text-white">$${Number(c.strike).toFixed(2)}</td>
                    <td class="px-2 py-2 text-right text-slate-300 whitespace-nowrap">${_fmtStrikeNum(c.bid, 2, '$')} / <span class="text-white font-semibold">${_fmtStrikeNum(c.ask, 2, '$')}</span></td>
                    <td class="px-2 py-2 text-right ${c.spread_pct > 15 ? 'text-amber-300' : 'text-slate-300'}">${c.spread_pct !== null && c.spread_pct !== undefined ? `${Number(c.spread_pct).toFixed(1)}%` : '--'}</td>
                    <td class="px-2 py-2 text-right text-slate-300 whitespace-nowrap">${_fmtStrikeNum(c.delta, 2)} · ${c.iv !== null && c.iv !== undefined ? `${(Number(c.iv) * 100).toFixed(0)}%` : '--'} · ${c.open_interest ?? '--'}</td>
                    <td class="px-2 py-2 text-right">${_fmtStrikeCell(h['5m'])}</td>
                    <td class="px-2 py-2 text-right">${_fmtStrikeCell(h['10m'])}</td>
                    <td class="px-2 py-2 text-right">${_fmtStrikeCell(h['15m'])}</td>
                    <td class="px-2 py-2 text-right">${_fmtStrikeCell(h['30m'])}</td>
                    <td class="px-2 py-2 text-right">${_fmtStrikeCell(h['60m'])}</td>
                    <td class="px-2 py-2 text-right">${_fmtStrikeCell(h['actual'])}</td>
                    <td class="px-2 py-2 text-right">${_fmtStrikeCell(h['peak'])}</td>
                    <td class="px-2 py-2 text-right text-slate-300 whitespace-nowrap">${exitSpread}</td>
                </tr>
            `;
        }).join('');

        detailHtml = `
            <div class="space-y-3">
                <div class="p-3 rounded-xl bg-slate-950/60 border border-slate-800/80 flex flex-wrap items-center justify-between gap-3 text-[11px] mono">
                    <div class="space-y-0.5">
                        <div class="flex flex-wrap items-center gap-2">
                            <span class="text-sm font-bold text-white">${escSvg(activeEv.symbol)}</span>
                            <span class="px-1.5 py-0.5 rounded bg-slate-800 text-slate-300 border border-slate-700">${escSvg(activeEv.timestamp_display || '--')}</span>
                            <span class="px-1.5 py-0.5 rounded bg-indigo-500/15 text-indigo-300 border border-indigo-500/30">Spot $${_fmtStrikeNum(activeEv.spot_price, 2)} (${escSvg(activeEv.spot_source || 'chain')})</span>
                            <span class="text-slate-400">Exp ${escSvg(activeEv.expiry || '--')}</span>
                        </div>
                        <div class="text-[10px] text-slate-400">
                            RSI=${_fmtStrikeNum(activeEv.rsi, 2)} · 30D RSI=${_fmtStrikeNum(activeEv.rsi_30d, 2)} · v=${_fmtStrikeNum(kin.v, 4)} · a=${_fmtStrikeNum(kin.a, 4)} · Regime=${escSvg(kin.regime || 'n/a')} · File: ${escSvg(activeEv.filename || '')}
                        </div>
                    </div>
                    <div class="text-right space-y-0.5">
                        ${tr ? `
                            <div class="text-xs font-semibold ${Number(tr.total_pnl_pct || 0) >= 0 ? 'text-emerald-400' : 'text-rose-400'}">
                                Executed ${escSvg(tr.status || 'trade').toUpperCase()}: ${escSvg(tr.contract)} (${tr.total_pnl_pct !== null && tr.total_pnl_pct !== undefined ? `${Number(tr.total_pnl_pct) >= 0 ? '+' : ''}${Number(tr.total_pnl_pct).toFixed(1)}%` : '--'})
                            </div>
                            <div class="text-[10px] text-slate-400">Entry $${_fmtStrikeNum(tr.entry_price, 2)} · Exit $${_fmtStrikeNum(tr.exit_price, 2)} · Hold ${tr.hold_minutes !== null && tr.hold_minutes !== undefined ? `${Number(tr.hold_minutes).toFixed(1)}m` : '--'} ${tr.reason ? `· ${escSvg(tr.reason)}` : ''}</div>
                        ` : `<div class="text-[11px] text-slate-400">No executed BUY trade matched within window (signal-only chain)</div>`}
                    </div>
                </div>

                <div class="overflow-x-auto rounded-xl border border-slate-800/80 bg-slate-950/60">
                    <table class="w-full text-left text-[11px] mono border-collapse">
                        <thead class="bg-slate-950 text-slate-400 border-b border-slate-800 text-[10px] uppercase">
                            <tr>
                                <th class="px-2.5 py-2">Rank</th>
                                <th class="px-2 py-2">Contract</th>
                                <th class="px-2 py-2 text-right">Strike</th>
                                <th class="px-2 py-2 text-right">Entry Bid/Ask</th>
                                <th class="px-2 py-2 text-right">Sprd%</th>
                                <th class="px-2 py-2 text-right">&Delta; · IV · OI</th>
                                <th class="px-2 py-2 text-right">+5m</th>
                                <th class="px-2 py-2 text-right">+10m</th>
                                <th class="px-2 py-2 text-right">+15m</th>
                                <th class="px-2 py-2 text-right">+30m</th>
                                <th class="px-2 py-2 text-right">+60m</th>
                                <th class="px-2 py-2 text-right">Actual Exit</th>
                                <th class="px-2 py-2 text-right">Peak</th>
                                <th class="px-2 py-2 text-right">Exit Chain B/A</th>
                            </tr>
                        </thead>
                        <tbody>
                            ${candRows || `<tr><td colspan="14" class="px-4 py-8 text-center text-slate-500">No candidate strikes around spot in this snapshot.</td></tr>`}
                        </tbody>
                    </table>
                </div>
            </div>
        `;
    }

    pane.innerHTML = `
        ${insightParts.length ? `
            <div class="px-3.5 py-2 rounded-xl bg-slate-950/70 border border-indigo-500/30 text-[11px] mono text-slate-300 flex flex-wrap items-center justify-between gap-2 shrink-0">
                <div class="flex flex-wrap items-center gap-x-4 gap-y-1">${insightParts.join(' <span class="text-slate-600">|</span> ')}</div>
                <span class="text-[10px] text-slate-500">Buy rule: +2 OTM unchanged</span>
            </div>
        ` : ''}

        <div class="rounded-xl border border-slate-800/80 bg-slate-950/60 overflow-hidden shrink-0">
            <div class="px-3.5 py-1.5 bg-slate-950/90 border-b border-slate-800 flex items-center justify-between text-[10px] font-bold uppercase tracking-wider text-slate-400">
                <span>Aggregate Strike-Rank Comparison Across Analyzed Signals</span>
                <span class="font-normal text-slate-500">Returns measured vs entry Ask</span>
            </div>
            <div class="overflow-x-auto">
                <table class="w-full text-left text-[11px] mono border-collapse">
                    <thead class="bg-slate-950 text-slate-400 border-b border-slate-800 text-[10px] uppercase">
                        <tr>
                            <th class="px-2.5 py-1.5">Strike Rank</th>
                            <th class="px-2 py-1.5 text-right">N</th>
                            <th class="px-2 py-1.5 text-right">Avg Ask</th>
                            <th class="px-2 py-1.5 text-right">Sprd%</th>
                            <th class="px-2 py-1.5 text-right">Avg &Delta;</th>
                            <th class="px-2 py-1.5 text-right">+5m</th>
                            <th class="px-2 py-1.5 text-right">+10m</th>
                            <th class="px-2 py-1.5 text-right">+15m</th>
                            <th class="px-2 py-1.5 text-right">+30m</th>
                            <th class="px-2 py-1.5 text-right">+60m</th>
                            <th class="px-2 py-1.5 text-right">Actual Exit</th>
                            <th class="px-2 py-1.5 text-right">Peak</th>
                            <th class="px-2 py-1.5 text-right">15m Win%</th>
                            <th class="px-2 py-1.5 text-right">Best 15m/Exit</th>
                        </tr>
                    </thead>
                    <tbody>
                        ${scoreboardRows || `<tr><td colspan="14" class="px-3 py-4 text-center text-slate-500">No strike aggregate metrics available yet.</td></tr>`}
                    </tbody>
                </table>
            </div>
        </div>

        <div class="flex-1 min-h-0 flex flex-col lg:flex-row gap-3 overflow-hidden">
            <div class="w-full lg:w-72 shrink-0 rounded-xl border border-slate-800/80 bg-slate-950/40 flex flex-col max-h-48 lg:max-h-full overflow-hidden">
                <div class="px-3 py-1.5 border-b border-slate-800 text-[10px] font-bold uppercase tracking-wider text-slate-400 flex justify-between">
                    <span>BUY Signals (${events.length})</span>
                    <span class="font-normal text-slate-500">Newest first</span>
                </div>
                <div class="flex-1 overflow-y-auto p-2 space-y-1.5">
                    ${eventListHtml}
                </div>
            </div>
            <div class="flex-1 min-w-0 overflow-y-auto pr-1">
                ${detailHtml}
            </div>
        </div>
    `;
}

// --- Documentation (.md) Viewer Modal (Escape-First Safe Markdown Renderer) ---
let _docsFilesList = [];
let _docsActiveId = null;
let _docsActiveContent = '';
let _docsRawMode = false;
let _docsRootPath = '';

function _docEsc(s) {
    return String(s ?? '')
        .replace(/&/g, '&amp;')
        .replace(/</g, '&lt;')
        .replace(/>/g, '&gt;')
        .replace(/"/g, '&quot;')
        .replace(/'/g, '&#39;');
}

function _docSlug(text) {
    return String(text || '')
        .toLowerCase()
        .replace(/`([^`]+)`/g, '$1')
        .replace(/[^\w\s-]/g, '')
        .trim()
        .replace(/\s+/g, '-');
}

function _renderInlineMd(rawText) {
    const codeSpans = [];
    let s = String(rawText || '').replace(/`([^`]+)`/g, (_, code) => {
        const idx = codeSpans.length;
        codeSpans.push(`<code class="px-1.5 py-0.5 rounded bg-slate-800/90 text-indigo-300 border border-slate-700/70 mono text-[11px]">${_docEsc(code)}</code>`);
        return `\u0000CODE${idx}\u0000`;
    });
    s = _docEsc(s);
    // Links: [label](url) - validate schemes strictly and route local .md / #anchor safely
    s = s.replace(/\[([^\]]+)\]\(([^)\s]+)\)/g, (_, label, rawHref) => {
        const href = rawHref.replace(/&amp;/g, '&').trim();
        if (href.startsWith('#')) {
            const anchor = href.slice(1);
            return `<button type="button" data-doc-anchor="${_docEsc(anchor)}" class="text-cyan-400 hover:text-cyan-300 underline decoration-cyan-500/40 underline-offset-2 cursor-pointer">${label}</button>`;
        }
        const mdMatch = href.match(/^([./A-Za-z0-9_-]+\.md)(#[^#]*)?$/i);
        if (mdMatch) {
            const targetPath = mdMatch[1];
            const anchor = (mdMatch[2] || '').replace(/^#/, '');
            return `<button type="button" data-doc-link="${_docEsc(targetPath)}" data-doc-anchor="${_docEsc(anchor)}" class="text-indigo-300 hover:text-indigo-200 underline decoration-indigo-400/50 underline-offset-2 cursor-pointer">${label}</button>`;
        }
        if (/^https?:\/\//i.test(href)) {
            return `<a href="${_docEsc(href)}" target="_blank" rel="noopener noreferrer" class="text-cyan-400 hover:text-cyan-300 underline decoration-cyan-500/40 underline-offset-2">${label}</a>`;
        }
        return label;
    });
    s = s.replace(/\*\*([^*]+)\*\*/g, '<strong class="font-semibold text-white">$1</strong>');
    s = s.replace(/\*([^*]+)\*/g, '<em class="italic text-slate-200">$1</em>');
    s = s.replace(/\u0000CODE(\d+)\u0000/g, (_, idx) => codeSpans[Number(idx)] || '');
    return s;
}

function renderSafeMarkdown(mdText) {
    const lines = String(mdText || '').replace(/\r\n/g, '\n').split('\n');
    const out = [];
    let i = 0;
    const slugCounts = {};
    const nextSlug = (rawHeading) => {
        const base = _docSlug(rawHeading) || 'section';
        const n = slugCounts[base] || 0;
        slugCounts[base] = n + 1;
        return n === 0 ? base : `${base}-${n}`;
    };

    while (i < lines.length) {
        const line = lines[i];
        const trimmed = line.trim();

        // Fenced code blocks
        const fenceMatch = trimmed.match(/^```([A-Za-z0-9_+-]*)/);
        if (fenceMatch) {
            const lang = fenceMatch[1] || '';
            i += 1;
            const codeLines = [];
            while (i < lines.length && !lines[i].trim().startsWith('```')) {
                codeLines.push(lines[i]);
                i += 1;
            }
            if (i < lines.length) i += 1;
            const rawCode = codeLines.join('\n');
            if (lang.toLowerCase() === 'mermaid') {
                out.push(
                    `<div class="doc-mermaid-block my-3 rounded-xl border border-slate-800 bg-slate-950/90 overflow-hidden">` +
                    `<div class="px-3 py-1.5 bg-slate-900/90 border-b border-slate-800 flex flex-wrap items-center justify-between gap-2">` +
                    `<div class="flex items-center gap-2"><span class="text-[10px] mono uppercase tracking-wider text-indigo-300 font-semibold">MERMAID</span>` +
                    `<span class="doc-mermaid-status text-[10px] mono temp-info-blink">rendering diagram...</span></div>` +
                    `<div class="flex flex-wrap items-center gap-1">` +
                    `<div class="doc-mermaid-controls hidden items-center gap-1 mr-1">` +
                    `<button type="button" data-mermaid-zoom="out" class="px-2 py-0.5 rounded bg-cyan-500/15 hover:bg-cyan-500/30 text-cyan-300 border border-cyan-500/35 text-[10px] font-semibold mono leading-none transition whitespace-nowrap cursor-pointer" title="Zoom Out (-)">&minus;</button>` +
                    `<span class="doc-mermaid-zoom-label min-w-[42px] text-center text-[10px] mono text-slate-200 select-none">100%</span>` +
                    `<button type="button" data-mermaid-zoom="in" class="px-2 py-0.5 rounded bg-cyan-500/15 hover:bg-cyan-500/30 text-cyan-300 border border-cyan-500/35 text-[10px] font-semibold mono leading-none transition whitespace-nowrap cursor-pointer" title="Zoom In (+)">+</button>` +
                    `<button type="button" data-mermaid-zoom="100" class="px-2 py-0.5 rounded bg-cyan-500/15 hover:bg-cyan-500/30 text-cyan-300 border border-cyan-500/35 text-[10px] font-semibold mono transition whitespace-nowrap cursor-pointer" title="Actual Size (100%)">1:1</button>` +
                    `<button type="button" data-mermaid-zoom="fit" class="px-2 py-0.5 rounded bg-cyan-500/15 hover:bg-cyan-500/30 text-cyan-300 border border-cyan-500/35 text-[10px] font-semibold mono transition whitespace-nowrap cursor-pointer" title="Fit Diagram to View">Fit</button>` +
                    `<button type="button" data-mermaid-expand="1" class="doc-mermaid-expand px-2 py-0.5 rounded bg-cyan-500/15 hover:bg-cyan-500/30 text-cyan-300 border border-cyan-500/35 text-[10px] font-semibold mono transition whitespace-nowrap cursor-pointer" title="Toggle Fullscreen Diagram">Expand</button>` +
                    `</div>` +
                    `<button type="button" data-mermaid-toggle="1" class="doc-mermaid-toggle hidden px-2 py-0.5 rounded bg-cyan-500/15 hover:bg-cyan-500/30 text-cyan-300 border border-cyan-500/35 text-[10px] font-semibold mono transition whitespace-nowrap cursor-pointer">Source</button>` +
                    `</div>` +
                    `</div>` +
                    `<div class="doc-mermaid-diagram hidden">` +
                    `<div class="doc-mermaid-viewport">` +
                    `<div class="doc-mermaid-stage"></div>` +
                    `<div class="pointer-events-none absolute bottom-2 right-2.5 px-2 py-0.5 rounded-md bg-slate-950/75 border border-slate-800/80 text-[9.5px] mono text-slate-400">Drag to pan &bull; Wheel to zoom &bull; Double-click to zoom in</div>` +
                    `</div></div>` +
                    `<pre class="doc-mermaid-source p-3.5 overflow-x-auto text-[11.5px] leading-relaxed mono text-slate-200"><code>${_docEsc(rawCode)}</code></pre></div>`
                );
            } else {
                out.push(
                    `<div class="my-3 rounded-xl border border-slate-800 bg-slate-950/90 overflow-hidden">` +
                    (lang ? `<div class="px-3 py-1 bg-slate-900/90 border-b border-slate-800 text-[10px] mono uppercase tracking-wider text-slate-400">${_docEsc(lang)}</div>` : '') +
                    `<pre class="p-3.5 overflow-x-auto text-[11.5px] leading-relaxed mono text-slate-200"><code>${_docEsc(rawCode)}</code></pre></div>`
                );
            }
            continue;
        }

        // Blank line
        if (!trimmed) {
            i += 1;
            continue;
        }

        // Horizontal rule
        if (/^(-{3,}|\*{3,}|_{3,})$/.test(trimmed)) {
            out.push('<hr class="my-5 border-slate-800/90" />');
            i += 1;
            continue;
        }

        // Headings
        const hMatch = line.match(/^(#{1,6})\s+(.*)$/);
        if (hMatch) {
            const level = hMatch[1].length;
            const text = hMatch[2].replace(/\s+#+\s*$/, '').trim();
            const slug = nextSlug(text);
            const clsMap = {
                1: 'text-xl font-extrabold text-white mt-2 mb-3 pb-2 border-b border-slate-800',
                2: 'text-base font-bold text-indigo-200 mt-6 mb-2.5 pb-1.5 border-b border-slate-800/80',
                3: 'text-sm font-bold text-indigo-200 mt-4 mb-2',
                4: 'text-xs font-bold uppercase tracking-wider text-slate-300 mt-3.5 mb-1.5',
                5: 'text-xs font-semibold text-slate-300 mt-3 mb-1',
                6: 'text-xs font-semibold text-slate-400 mt-2.5 mb-1',
            };
            out.push(`<h${level} id="doc-h-${_docEsc(slug)}" class="${clsMap[level] || clsMap[4]}">${_renderInlineMd(text)}</h${level}>`);
            i += 1;
            continue;
        }

        // Markdown tables
        if (line.includes('|') && i + 1 < lines.length && /^\s*\|?\s*:?-{2,}:?\s*(\|\s*:?-{2,}:?\s*)+\|?\s*$/.test(lines[i + 1])) {
            const splitRow = (r) => r.trim().replace(/^\|/, '').replace(/\|$/, '').split('|').map((c) => c.trim());
            const headers = splitRow(line);
            i += 2;
            const rows = [];
            while (i < lines.length && lines[i].trim() && lines[i].includes('|')) {
                rows.push(splitRow(lines[i]));
                i += 1;
            }
            const thHtml = headers.map((h) => `<th class="px-3 py-2 text-left text-[11px] font-semibold text-slate-200 bg-slate-900/90 border-b border-slate-800">${_renderInlineMd(h)}</th>`).join('');
            const tbHtml = rows.map((r) => `<tr class="border-b border-slate-800/60 hover:bg-slate-900/40">${headers.map((_, ci) => `<td class="px-3 py-2 text-[11.5px] text-slate-300 align-top">${_renderInlineMd(r[ci] || '')}</td>`).join('')}</tr>`).join('');
            out.push(`<div class="my-3 overflow-x-auto rounded-xl border border-slate-800/90"><table class="w-full border-collapse">${`<thead><tr>${thHtml}</tr></thead><tbody>${tbHtml}</tbody>`}</table></div>`);
            continue;
        }

        // Blockquotes
        if (trimmed.startsWith('>')) {
            const qLines = [];
            while (i < lines.length && lines[i].trim().startsWith('>')) {
                qLines.push(lines[i].trim().replace(/^>\s?/, ''));
                i += 1;
            }
            out.push(`<blockquote class="my-3 pl-3.5 pr-3 py-2 border-l-2 border-indigo-500/70 bg-slate-900/60 rounded-r-lg text-xs text-slate-300 space-y-1">${qLines.map((q) => `<p>${_renderInlineMd(q)}</p>`).join('')}</blockquote>`);
            continue;
        }

        // Unordered / ordered lists
        if (/^\s*([-*+]|\d+\.)\s+/.test(line)) {
            const isOrdered = /^\s*\d+\.\s+/.test(line);
            const tag = isOrdered ? 'ol' : 'ul';
            const listCls = isOrdered ? 'list-decimal' : 'list-disc';
            const items = [];
            while (i < lines.length && /^\s*([-*+]|\d+\.)\s+/.test(lines[i])) {
                items.push(lines[i].replace(/^\s*([-*+]|\d+\.)\s+/, ''));
                i += 1;
            }
            out.push(`<${tag} class="my-2.5 pl-5 ${listCls} space-y-1 text-xs text-slate-300 leading-relaxed">${items.map((it) => `<li>${_renderInlineMd(it)}</li>`).join('')}</${tag}>`);
            continue;
        }

        // Paragraph
        const pLines = [];
        while (
            i < lines.length &&
            lines[i].trim() &&
            !lines[i].trim().startsWith('```') &&
            !/^(#{1,6})\s+/.test(lines[i]) &&
            !lines[i].trim().startsWith('>') &&
            !/^\s*([-*+]|\d+\.)\s+/.test(lines[i]) &&
            !/^(-{3,}|\*{3,}|_{3,})$/.test(lines[i].trim())
        ) {
            pLines.push(lines[i].trim());
            i += 1;
        }
        out.push(`<p class="my-2 text-xs sm:text-[13px] text-slate-300 leading-relaxed">${_renderInlineMd(pLines.join(' '))}</p>`);
    }
    return `<article class="max-w-4xl mx-auto pb-8">${out.join('\n')}</article>`;
}

function _resolveRelativeDocId(rawLink) {
    const clean = String(rawLink || '').trim().replace(/^\.\//, '').replace(/^\.\.\//, '');
    const byExact = _docsFilesList.find((f) => f.id.toLowerCase() === clean.toLowerCase());
    if (byExact) return byExact.id;
    const base = clean.split('/').pop().toLowerCase();
    const byBase = _docsFilesList.find((f) => f.filename.toLowerCase() === base);
    return byBase ? byBase.id : null;
}

function _scrollDocsToAnchor(anchor) {
    if (!anchor) return;
    const pane = document.getElementById('docsContentPane');
    if (!pane) return;
    const target = pane.querySelector(`#doc-h-${CSS.escape(_docSlug(anchor))}`) || pane.querySelector(`#doc-h-${CSS.escape(anchor)}`);
    if (target) target.scrollIntoView({ behavior: 'smooth', block: 'start' });
}

function renderDocsFileList() {
    const listEl = document.getElementById('docsFileList');
    const countEl = document.getElementById('docsCountBadge');
    if (countEl) countEl.textContent = String(_docsFilesList.length);
    if (!listEl) return;
    if (!_docsFilesList.length) {
        listEl.innerHTML = `<div class="text-[11px] text-slate-500 p-3 text-center mono">No .md files found</div>`;
        return;
    }
    listEl.innerHTML = _docsFilesList.map((f) => {
        const active = f.id === _docsActiveId;
        const kb = Math.max(0.1, (Number(f.size_bytes || 0) / 1024)).toFixed(1);
        return `<button type="button" data-doc-select="${_docEsc(f.id)}" class="w-full text-left px-3 py-2 rounded-xl border transition ${
            active
                ? 'bg-cyan-500/15 border-cyan-500/40 text-white'
                : 'bg-slate-900/50 border-slate-800/70 text-slate-300 hover:bg-slate-800/70 hover:text-white'
        }">
            <div class="text-xs font-semibold truncate">${_docEsc(f.title || f.filename)}</div>
            <div class="flex justify-between items-center gap-2 mt-0.5 text-[10px] mono text-slate-400">
                <span class="truncate">${_docEsc(f.id)}</span>
                <span class="shrink-0">${kb} KB</span>
            </div>
        </button>`;
    }).join('');
}

let _docsMermaidLoadPromise = null;
let _docsMermaidInitialized = false;
let _docsMermaidRenderSeq = 0;

function _loadScriptWithTimeout(url, timeoutMs = 6000) {
    return new Promise((resolve, reject) => {
        const script = document.createElement('script');
        let settled = false;
        const done = (ok, err) => {
            if (settled) return;
            settled = true;
            clearTimeout(timer);
            if (ok) resolve();
            else {
                try { script.remove(); } catch (_) {}
                reject(err || new Error('Script load failed'));
            }
        };
        const timer = setTimeout(() => done(false, new Error('Timed out loading script')), timeoutMs);
        script.src = url;
        script.async = true;
        script.crossOrigin = 'anonymous';
        script.onload = () => done(true);
        script.onerror = () => done(false, new Error('Network error loading script'));
        document.head.appendChild(script);
    });
}

function _ensureMermaidLoaded() {
    if (window.mermaid && typeof window.mermaid.render === 'function') {
        if (!_docsMermaidInitialized) {
            window.mermaid.initialize({
                startOnLoad: false,
                securityLevel: 'strict',
                theme: 'dark',
                flowchart: { htmlLabels: true, useMaxWidth: false, curve: 'basis' },
                themeVariables: {
                    darkMode: true,
                    background: '#080d19',
                    primaryColor: '#1e293b',
                    primaryTextColor: '#f1f5f9',
                    primaryBorderColor: '#38bdf8',
                    lineColor: '#94a3b8',
                    secondaryColor: '#0f172a',
                    tertiaryColor: '#1e1b4b',
                    clusterBkg: '#0f172a',
                    clusterBorder: '#334155',
                    edgeLabelBackground: '#0f172a',
                    fontFamily: 'Plus Jakarta Sans, sans-serif',
                },
            });
            _docsMermaidInitialized = true;
        }
        return Promise.resolve(window.mermaid);
    }
    if (_docsMermaidLoadPromise) return _docsMermaidLoadPromise;
    const cdns = [
        'https://cdn.jsdelivr.net/npm/mermaid@11/dist/mermaid.min.js',
        'https://unpkg.com/mermaid@11/dist/mermaid.min.js',
    ];
    _docsMermaidLoadPromise = (async () => {
        for (const url of cdns) {
            try {
                await _loadScriptWithTimeout(url, 6000);
                if (window.mermaid && typeof window.mermaid.render === 'function') {
                    return await _ensureMermaidLoaded();
                }
            } catch (_) {
                // Try next CDN or gracefully fall back to raw source
            }
        }
        _docsMermaidLoadPromise = null;
        return null;
    })();
    return _docsMermaidLoadPromise;
}

function _attachMermaidPanZoom(blk, viewportEl, stageEl) {
    if (!blk || !viewportEl || !stageEl) return null;
    const svg = stageEl.querySelector('svg');
    if (!svg) return null;
    const zoomLabel = blk.querySelector('.doc-mermaid-zoom-label');

    // Resolve intrinsic natural SVG dimensions so zooming stays razor-sharp
    let natW = 0;
    let natH = 0;
    try {
        if (svg.viewBox && svg.viewBox.baseVal && svg.viewBox.baseVal.width > 0 && svg.viewBox.baseVal.height > 0) {
            natW = svg.viewBox.baseVal.width;
            natH = svg.viewBox.baseVal.height;
        } else {
            const vbAttr = (svg.getAttribute('viewBox') || '').trim().split(/[\s,]+/).map(Number);
            if (vbAttr.length === 4 && vbAttr[2] > 0 && vbAttr[3] > 0) {
                natW = vbAttr[2];
                natH = vbAttr[3];
            }
        }
    } catch (_) {}
    if (!natW || !natH) {
        const bbox = svg.getBoundingClientRect();
        natW = parseFloat(svg.getAttribute('width')) || bbox.width || 800;
        natH = parseFloat(svg.getAttribute('height')) || bbox.height || 400;
    }

    svg.setAttribute('width', String(natW));
    svg.setAttribute('height', String(natH));
    svg.style.width = `${natW}px`;
    svg.style.height = `${natH}px`;
    svg.style.maxWidth = 'none';

    // Size inline viewport comfortably for the diagram's aspect ratio
    const initialRect = viewportEl.getBoundingClientRect();
    const availW = Math.max(320, initialRect.width || 820);
    const approxFitH = Math.ceil((availW - 48) * (natH / natW)) + 48;
    const inlineHeight = Math.max(280, Math.min(540, approxFitH));
    viewportEl.style.height = `${inlineHeight}px`;

    const state = { scale: 1, tx: 0, ty: 0, minScale: 0.12, maxScale: 8.0, fitScale: 1 };

    const apply = () => {
        stageEl.style.transform = `translate(${state.tx.toFixed(2)}px, ${state.ty.toFixed(2)}px) scale(${state.scale.toFixed(4)})`;
        if (zoomLabel) zoomLabel.textContent = `${Math.round(state.scale * 100)}%`;
    };

    const getVpSize = () => {
        const r = viewportEl.getBoundingClientRect();
        return { w: Math.max(100, r.width || availW), h: Math.max(100, r.height || inlineHeight) };
    };

    const fit = () => {
        const { w, h } = getVpSize();
        const pad = 24;
        const sx = (w - pad * 2) / natW;
        const sy = (h - pad * 2) / natH;
        const s = Math.max(0.12, Math.min(1.5, Math.min(sx, sy)));
        state.fitScale = s;
        state.minScale = Math.min(0.15, s * 0.5);
        state.scale = s;
        state.tx = (w - natW * s) / 2;
        state.ty = (h - natH * s) / 2;
        apply();
    };

    const setNative100 = () => {
        const { w, h } = getVpSize();
        state.scale = 1.0;
        state.tx = natW <= w ? (w - natW) / 2 : 24;
        state.ty = natH <= h ? (h - natH) / 2 : 24;
        apply();
    };

    const zoomAt = (factor, clientX, clientY) => {
        const rect = viewportEl.getBoundingClientRect();
        const px = typeof clientX === 'number' ? (clientX - rect.left) : rect.width / 2;
        const py = typeof clientY === 'number' ? (clientY - rect.top) : rect.height / 2;
        const nextScale = Math.max(state.minScale, Math.min(state.maxScale, state.scale * factor));
        if (Math.abs(nextScale - state.scale) < 1e-5) return;
        const cx = (px - state.tx) / state.scale;
        const cy = (py - state.ty) / state.scale;
        state.scale = nextScale;
        state.tx = px - cx * nextScale;
        state.ty = py - cy * nextScale;
        apply();
    };

    // Mouse wheel / trackpad pinch zoom centered on cursor
    viewportEl.addEventListener('wheel', (e) => {
        e.preventDefault();
        e.stopPropagation();
        const clampedDelta = Math.max(-180, Math.min(180, e.deltaY));
        const factor = Math.exp(-clampedDelta * 0.0022);
        zoomAt(factor, e.clientX, e.clientY);
    }, { passive: false });

    // Double-click to zoom in around cursor (or reset to Fit when deeply zoomed)
    viewportEl.addEventListener('dblclick', (e) => {
        e.preventDefault();
        if (state.scale >= 3.0) {
            fit();
        } else {
            const targetFactor = state.scale < 0.85 ? (1.15 / state.scale) : 1.65;
            zoomAt(targetFactor, e.clientX, e.clientY);
        }
    });

    // Unified Pointer Events for click-drag panning and 2-finger pinch zoom
    const pointers = new Map();
    let lastPanX = 0;
    let lastPanY = 0;
    let lastPinchDist = 0;

    const getPinchInfo = () => {
        const pts = Array.from(pointers.values());
        const dx = pts[1].x - pts[0].x;
        const dy = pts[1].y - pts[0].y;
        return {
            dist: Math.hypot(dx, dy),
            midX: (pts[0].x + pts[1].x) / 2,
            midY: (pts[0].y + pts[1].y) / 2,
        };
    };

    viewportEl.addEventListener('pointerdown', (e) => {
        if (e.pointerType === 'mouse' && e.button !== 0) return;
        viewportEl.setPointerCapture(e.pointerId);
        pointers.set(e.pointerId, { x: e.clientX, y: e.clientY });
        if (pointers.size === 1) {
            lastPanX = e.clientX;
            lastPanY = e.clientY;
            viewportEl.classList.add('is-dragging');
        } else if (pointers.size === 2) {
            const info = getPinchInfo();
            lastPinchDist = info.dist;
            lastPanX = info.midX;
            lastPanY = info.midY;
        }
    });

    viewportEl.addEventListener('pointermove', (e) => {
        if (!pointers.has(e.pointerId)) return;
        pointers.set(e.pointerId, { x: e.clientX, y: e.clientY });
        if (pointers.size === 1) {
            const dx = e.clientX - lastPanX;
            const dy = e.clientY - lastPanY;
            lastPanX = e.clientX;
            lastPanY = e.clientY;
            state.tx += dx;
            state.ty += dy;
            apply();
        } else if (pointers.size === 2) {
            const info = getPinchInfo();
            const dx = info.midX - lastPanX;
            const dy = info.midY - lastPanY;
            state.tx += dx;
            state.ty += dy;
            if (lastPinchDist > 5 && info.dist > 5) {
                zoomAt(info.dist / lastPinchDist, info.midX, info.midY);
            } else {
                apply();
            }
            lastPinchDist = info.dist;
            lastPanX = info.midX;
            lastPanY = info.midY;
        }
    });

    const releasePointer = (e) => {
        if (!pointers.has(e.pointerId)) return;
        pointers.delete(e.pointerId);
        try { viewportEl.releasePointerCapture(e.pointerId); } catch (_) {}
        if (pointers.size === 1) {
            const remaining = Array.from(pointers.values())[0];
            lastPanX = remaining.x;
            lastPanY = remaining.y;
            lastPinchDist = 0;
        } else if (pointers.size === 0) {
            lastPinchDist = 0;
            viewportEl.classList.remove('is-dragging');
        }
    };
    viewportEl.addEventListener('pointerup', releasePointer);
    viewportEl.addEventListener('pointercancel', releasePointer);

    const api = {
        fit,
        setNative100,
        zoomIn: () => zoomAt(1.25),
        zoomOut: () => zoomAt(0.8),
    };
    blk._mermaidPZ = api;
    requestAnimationFrame(() => fit());
    return api;
}

async function renderDocsMermaidDiagrams(pane) {
    if (!pane) return;
    const blocks = Array.from(pane.querySelectorAll('.doc-mermaid-block'));
    if (!blocks.length) return;
    const seq = ++_docsMermaidRenderSeq;
    const mermaidLib = await _ensureMermaidLoaded();
    if (seq !== _docsMermaidRenderSeq) return;
    if (!mermaidLib) {
        for (const blk of blocks) {
            const st = blk.querySelector('.doc-mermaid-status');
            if (st) st.textContent = 'offline — raw source';
        }
        return;
    }
    for (let idx = 0; idx < blocks.length; idx++) {
        if (seq !== _docsMermaidRenderSeq) return;
        const blk = blocks[idx];
        const srcEl = blk.querySelector('.doc-mermaid-source');
        const codeEl = srcEl ? srcEl.querySelector('code') : null;
        const diagEl = blk.querySelector('.doc-mermaid-diagram');
        const viewportEl = blk.querySelector('.doc-mermaid-viewport');
        const stageEl = blk.querySelector('.doc-mermaid-stage');
        const statusEl = blk.querySelector('.doc-mermaid-status');
        const controlsEl = blk.querySelector('.doc-mermaid-controls');
        const toggleBtn = blk.querySelector('.doc-mermaid-toggle');
        const sourceText = codeEl ? codeEl.textContent.trim() : '';
        if (!sourceText || !diagEl || !viewportEl || !stageEl) continue;
        try {
            const renderId = `jboa-mermaid-${seq}-${idx}`;
            const rendered = await mermaidLib.render(renderId, sourceText);
            if (seq !== _docsMermaidRenderSeq) return;
            const svgHtml = typeof rendered === 'string' ? rendered : (rendered && rendered.svg ? rendered.svg : '');
            if (!svgHtml) throw new Error('Empty SVG output');
            stageEl.innerHTML = svgHtml;
            if (typeof rendered === 'object' && typeof rendered.bindFunctions === 'function') {
                try { rendered.bindFunctions(stageEl); } catch (_) {}
            }
            diagEl.classList.remove('hidden');
            if (srcEl) srcEl.classList.add('hidden');
            if (statusEl) {
                statusEl.textContent = 'diagram';
                statusEl.className = 'doc-mermaid-status text-[10px] mono text-emerald-400/90';
            }
            if (controlsEl) {
                controlsEl.classList.remove('hidden');
                controlsEl.classList.add('flex');
            }
            if (toggleBtn) {
                toggleBtn.textContent = 'Source';
                toggleBtn.classList.remove('hidden');
            }
            _attachMermaidPanZoom(blk, viewportEl, stageEl);
        } catch (_) {
            if (diagEl) diagEl.classList.add('hidden');
            if (controlsEl) {
                controlsEl.classList.add('hidden');
                controlsEl.classList.remove('flex');
            }
            if (srcEl) srcEl.classList.remove('hidden');
            if (statusEl) {
                statusEl.textContent = 'render fallback — raw source';
                statusEl.className = 'doc-mermaid-status text-[10px] mono text-amber-400/90';
            }
        }
    }
}

function renderDocsContent(anchorToScroll = '') {
    const pane = document.getElementById('docsContentPane');
    const badge = document.getElementById('docsActiveFileBadge');
    const rawBtn = document.getElementById('btnDocsToggleRaw');
    if (badge) badge.textContent = _docsActiveId || '--';
    if (rawBtn) {
        rawBtn.textContent = _docsRawMode ? 'Rendered' : 'Raw MD';
        rawBtn.className = _docsRawMode
            ? 'px-2 py-0.5 rounded bg-cyan-500/30 text-white border border-cyan-400/60 text-[10px] font-semibold mono transition whitespace-nowrap cursor-pointer'
            : 'px-2 py-0.5 rounded bg-cyan-500/15 hover:bg-cyan-500/30 text-cyan-300 border border-cyan-500/35 text-[10px] font-semibold mono transition whitespace-nowrap cursor-pointer';
    }
    if (!pane) return;
    if (!_docsActiveId) {
        pane.innerHTML = `<div class="max-w-2xl mx-auto py-10 text-center space-y-2">
            <div class="text-sm font-semibold text-slate-200">No Markdown documentation files found</div>
            <p class="text-xs text-slate-400">Place <span class="mono text-slate-200">README.md</span> and <span class="mono text-slate-200">docs/*.md</span> (including <span class="mono text-slate-200">docs/CHANGELOG.md</span>) inside the application directory on the server running <span class="mono text-slate-200">multiStreamRSI.py</span>:</p>
            <div class="p-3 rounded-xl bg-slate-950 border border-slate-800 mono text-[11px] text-indigo-300 break-all">${_docEsc(_docsRootPath || '(unresolved)')}</div>
        </div>`;
        return;
    }
    if (_docsRawMode) {
        _docsMermaidRenderSeq += 1;
        pane.innerHTML = `<pre class="max-w-5xl mx-auto p-4 rounded-xl bg-slate-950 border border-slate-800 text-[11.5px] leading-relaxed mono text-slate-200 whitespace-pre-wrap break-words">${_docEsc(_docsActiveContent)}</pre>`;
    } else {
        pane.innerHTML = renderSafeMarkdown(_docsActiveContent);
        renderDocsMermaidDiagrams(pane);
    }
    if (anchorToScroll && !_docsRawMode) {
        requestAnimationFrame(() => _scrollDocsToAnchor(anchorToScroll));
    } else {
        pane.scrollTop = 0;
    }
}

async function loadDocFile(docId, anchorToScroll = '') {
    const pane = document.getElementById('docsContentPane');
    if (pane) {
        pane.innerHTML = `<div class="text-xs text-center py-12 mono temp-info-blink">Loading ${_docEsc(docId)}...</div>`;
    }
    try {
        const res = await fetch(`/api/docs?file=${encodeURIComponent(docId)}`, { cache: 'no-store' });
        const data = await res.json();
        if (!res.ok || data.status !== 'ok') {
            throw new Error(data.message || `HTTP ${res.status}`);
        }
        if (Array.isArray(data.files)) _docsFilesList = data.files;
        if (data.docs_root) _docsRootPath = data.docs_root;
        _docsActiveId = (data.file && data.file.id) || docId;
        _docsActiveContent = String(data.content || '');
        const sub = document.getElementById('docsRootSubtitle');
        if (sub) {
            sub.classList.remove('temp-info-blink');
            sub.textContent = `Server docs directory: ${_docsRootPath}`;
        }
        renderDocsFileList();
        renderDocsContent(anchorToScroll);
    } catch (err) {
        if (pane) {
            pane.innerHTML = `<div class="text-xs text-rose-300 text-center py-12 mono">Failed to load document: ${_docEsc(err.message || err)}</div>`;
        }
    }
}

async function openDocsModal(initialDocId = '') {
    const modal = document.getElementById('docsModal');
    if (modal) modal.classList.remove('hidden');
    await refreshDocsModal(initialDocId);
}

async function refreshDocsModal(preferredDocId = '') {
    const pane = document.getElementById('docsContentPane');
    const subEl = document.getElementById('docsRootSubtitle');
    if (subEl) {
        subEl.classList.add('temp-info-blink');
        subEl.textContent = 'Loading documentation directory...';
    }
    try {
        const res = await fetch('/api/docs', { cache: 'no-store' });
        const data = await res.json();
        if (!res.ok || data.status !== 'ok') {
            throw new Error(data.message || `HTTP ${res.status}`);
        }
        _docsFilesList = Array.isArray(data.files) ? data.files : [];
        _docsRootPath = data.docs_root || '';
        const sub = document.getElementById('docsRootSubtitle');
        if (sub) {
            sub.classList.remove('temp-info-blink');
            sub.textContent = `Server docs directory: ${_docsRootPath || '(not found)'}`;
        }
        renderDocsFileList();
        const targetId = preferredDocId || (_docsFilesList.some((f) => f.id === _docsActiveId) ? _docsActiveId : (_docsFilesList[0] ? _docsFilesList[0].id : ''));
        if (targetId) {
            await loadDocFile(targetId);
        } else {
            _docsActiveId = null;
            _docsActiveContent = '';
            renderDocsContent();
        }
    } catch (err) {
        if (subEl) subEl.classList.remove('temp-info-blink');
        if (pane) {
            pane.innerHTML = `<div class="text-xs text-rose-300 text-center py-12 mono">Unable to fetch documentation catalog: ${_docEsc(err.message || err)}</div>`;
        }
    }
}

function toggleDocsRawMode() {
    _docsRawMode = !_docsRawMode;
    renderDocsContent();
}

function _collapseExpandedMermaidBlocks() {
    document.querySelectorAll('.doc-mermaid-block.is-expanded').forEach((blk) => {
        blk.classList.remove('is-expanded');
        const expBtn = blk.querySelector('.doc-mermaid-expand');
        if (expBtn) expBtn.textContent = 'Expand';
        if (blk._mermaidPZ) requestAnimationFrame(() => blk._mermaidPZ.fit());
    });
}

function closeDocsModal() {
    _collapseExpandedMermaidBlocks();
    const modal = document.getElementById('docsModal');
    if (modal) modal.classList.add('hidden');
}

document.getElementById('docsFileList')?.addEventListener('click', (e) => {
    const btn = e.target.closest('[data-doc-select]');
    if (btn) {
        const id = btn.getAttribute('data-doc-select');
        if (id) loadDocFile(id);
    }
});

document.getElementById('docsContentPane')?.addEventListener('click', (e) => {
    const zoomBtn = e.target.closest('[data-mermaid-zoom]');
    if (zoomBtn) {
        const blk = zoomBtn.closest('.doc-mermaid-block');
        const pz = blk && blk._mermaidPZ;
        const action = zoomBtn.getAttribute('data-mermaid-zoom');
        if (pz) {
            if (action === 'in') pz.zoomIn();
            else if (action === 'out') pz.zoomOut();
            else if (action === '100') pz.setNative100();
            else if (action === 'fit') pz.fit();
        }
        return;
    }
    const expandBtn = e.target.closest('[data-mermaid-expand]');
    if (expandBtn) {
        const blk = expandBtn.closest('.doc-mermaid-block');
        if (blk) {
            const willExpand = !blk.classList.contains('is-expanded');
            _collapseExpandedMermaidBlocks();
            if (willExpand) {
                blk.classList.add('is-expanded');
                expandBtn.textContent = 'Collapse';
            }
            if (blk._mermaidPZ) requestAnimationFrame(() => blk._mermaidPZ.fit());
        }
        return;
    }
    const mermaidBtn = e.target.closest('[data-mermaid-toggle]');
    if (mermaidBtn) {
        const blk = mermaidBtn.closest('.doc-mermaid-block');
        if (blk) {
            const diagEl = blk.querySelector('.doc-mermaid-diagram');
            const srcEl = blk.querySelector('.doc-mermaid-source');
            const controlsEl = blk.querySelector('.doc-mermaid-controls');
            if (diagEl && srcEl) {
                const showingDiagram = !diagEl.classList.contains('hidden');
                if (showingDiagram && blk.classList.contains('is-expanded')) {
                    _collapseExpandedMermaidBlocks();
                }
                diagEl.classList.toggle('hidden', showingDiagram);
                srcEl.classList.toggle('hidden', !showingDiagram);
                if (controlsEl) {
                    controlsEl.classList.toggle('hidden', showingDiagram);
                    controlsEl.classList.toggle('flex', !showingDiagram);
                }
                mermaidBtn.textContent = showingDiagram ? 'Diagram' : 'Source';
                if (!showingDiagram && blk._mermaidPZ) {
                    requestAnimationFrame(() => blk._mermaidPZ.fit());
                }
            }
        }
        return;
    }
    const linkBtn = e.target.closest('[data-doc-link]');
    if (linkBtn) {
        const targetId = _resolveRelativeDocId(linkBtn.getAttribute('data-doc-link'));
        const anchor = linkBtn.getAttribute('data-doc-anchor') || '';
        if (targetId) {
            loadDocFile(targetId, anchor);
        } else {
            showToast(`Document not found on server: ${linkBtn.getAttribute('data-doc-link')}`, 'error');
        }
        return;
    }
    const anchorBtn = e.target.closest('[data-doc-anchor]');
    if (anchorBtn) {
        _scrollDocsToAnchor(anchorBtn.getAttribute('data-doc-anchor') || '');
    }
});

document.addEventListener('keydown', (e) => {
    const expandedMermaid = document.querySelector('.doc-mermaid-block.is-expanded');
    if (expandedMermaid) {
        if (e.key === 'Escape') {
            _collapseExpandedMermaidBlocks();
            return;
        }
        if (expandedMermaid._mermaidPZ && !e.metaKey && !e.ctrlKey && !e.altKey) {
            if (e.key === '+' || e.key === '=') { e.preventDefault(); expandedMermaid._mermaidPZ.zoomIn(); return; }
            if (e.key === '-' || e.key === '_') { e.preventDefault(); expandedMermaid._mermaidPZ.zoomOut(); return; }
            if (e.key === '0') { e.preventDefault(); expandedMermaid._mermaidPZ.fit(); return; }
            if (e.key === '1') { e.preventDefault(); expandedMermaid._mermaidPZ.setNative100(); return; }
        }
    }
    if (e.key === 'Escape') {
        const ratchetCtxMenu = document.getElementById('ratchetScatterContextMenu');
        if (ratchetCtxMenu && !ratchetCtxMenu.classList.contains('hidden')) {
            closeRatchetScatterContextMenu();
            return;
        }
        const docsModal = document.getElementById('docsModal');
        if (docsModal && !docsModal.classList.contains('hidden')) {
            closeDocsModal();
        }
        const strikeModal = document.getElementById('strikeAnalysisModal');
        if (strikeModal && !strikeModal.classList.contains('hidden')) {
            closeStrikeAnalysisModal();
        }
        const buyNowModal = document.getElementById('buyNowConfirmModal');
        if (buyNowModal && !buyNowModal.classList.contains('hidden')) {
            if (typeof closeBuyNowConfirmModal === 'function') closeBuyNowConfirmModal();
            return;
        }
        const ohShitModal = document.getElementById('ohShitConfirmModal');
        if (ohShitModal && !ohShitModal.classList.contains('hidden')) {
            if (typeof closeOhShitConfirmModal === 'function') closeOhShitConfirmModal();
            return;
        }
        const closingRuleModal = document.getElementById('closingRulePopupModal');
        if (closingRuleModal && !closingRuleModal.classList.contains('hidden')) {
            if (typeof closeClosingRulePopup === 'function') closeClosingRulePopup();
            return;
        }
        const logsModal = document.getElementById('optionLogsModal');
        if (logsModal && !logsModal.classList.contains('hidden')) {
            closeOptionLogsModal();
            return;
        }
        const dynExitModal = document.getElementById('dynamicExitRulesModal');
        if (dynExitModal && !dynExitModal.classList.contains('hidden')) {
            if (typeof closeDynamicExitRulesModal === 'function') closeDynamicExitRulesModal();
            return;
        }
        const contractParmsModal = document.getElementById('contractParmsModal');
        if (contractParmsModal && !contractParmsModal.classList.contains('hidden')) {
            if (typeof closeContractParmsModal === 'function') closeContractParmsModal();
            return;
        }
        const findBestModal = document.getElementById('findBestModal');
        if (findBestModal && !findBestModal.classList.contains('hidden')) {
            closeFindBestModal();
            return;
        }
        const logDetailsModal = document.getElementById('optionLogDetailsModal');
        if (logDetailsModal && !logDetailsModal.classList.contains('hidden')) {
            closeOptionLogDetailsModal();
            return;
        }
        const parmsSelectModal = document.getElementById('analyzeDayParmsSelectModal');
        if (parmsSelectModal && !parmsSelectModal.classList.contains('hidden')) {
            closeAnalyzeDayParmsPopup();
            return;
        }
        const ratchetScopeModal = document.getElementById('analyzeRatchetScopeModal');
        if (ratchetScopeModal && !ratchetScopeModal.classList.contains('hidden')) {
            closeAnalyzeRatchetScopeModal();
            return;
        }
        const analyzeDayModal = document.getElementById('analyzeDayModal');
        if (analyzeDayModal && !analyzeDayModal.classList.contains('hidden')) {
            closeAnalyzeDayModal();
            return;
        }
        const modal = document.getElementById('optionDrilldownModal');
        if (modal && !modal.classList.contains('hidden')) {
            closeOptionDrilldown();
        }
    }
});

