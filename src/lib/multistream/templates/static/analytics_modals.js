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
        pane.innerHTML = `<div class="text-xs text-slate-400 text-center py-14 mono">${isOpenReq ? 'Scanning option chain captures, 1-minute history &amp; dynamic rules from buy to now...' : 'Scanning option chain captures &amp; 1-minute contract history between buy and sell...'}</div>`;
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
let _analyzeDayMode = 'overall'; // 'overall' | 'ratchet'
let _analyzeRatchetScope = 'trades_only'; // 'trades_only' | 'all_contract_data'
let _ratchetScatterView = 'dd_boundary'; // 'dd_boundary' | 'pnl_envelope'
let _ratchetParmsView = 'optimal'; // 'optimal' | 'baseline'
let _ratchetZoomMode = 'focus'; // 'focus' | 'z25' | 'z50' | 'full'
let _ratchetShowCloud = true;
let _ratchetSourceFilter = 'all';
let _ratchetScatterHoverState = null;
let _dailyPnlWindow = 'all'; // 'all' | 'last10' | 'range'
let _dailyPnlSeriesMode = 'daily'; // 'daily' | 'cumulative'
let _dailyPnlHoverState = null;
let _analyzeDayAbortCtrl = null;
let _analyzeDayReqSeq = 0;
let _analyzeDayOverallBounds = null;
let _analyzeDayLastDates = [];
const _ANALYZE_DAY_TIMEOUT_MS = 45000;

function _analyzeDayTodayIso(offsetDays = 0) {
    const dt = new Date();
    if (offsetDays) dt.setDate(dt.getDate() + offsetDays);
    const y = dt.getFullYear();
    const m = String(dt.getMonth() + 1).padStart(2, '0');
    const d = String(dt.getDate()).padStart(2, '0');
    return `${y}-${m}-${d}`;
}

function _setAnalyzeDayActionsBusy(busyLabel) {
    const btn = document.getElementById('btnAnalyzeDayActions');
    const lbl = document.getElementById('btnAnalyzeDayActionsLabel');
    if (btn) btn.disabled = Boolean(busyLabel);
    if (lbl) lbl.textContent = busyLabel || 'Actions';
}

async function openAnalyzeDayModal() {
    if (!ANALYZE_DAY_ENABLED) return;
    const modal = document.getElementById('analyzeDayModal');
    if (modal) modal.classList.remove('hidden');
    const fromInput = document.getElementById('analyzeDayFromInput');
    const toInput = document.getElementById('analyzeDayToInput');
    const todayIso = _analyzeDayTodayIso(0);
    if (fromInput && !fromInput.value) fromInput.value = todayIso;
    if (toInput && !toInput.value) toInput.value = todayIso;
    const badge = document.getElementById('analyzeDayDateBadge');
    if (badge && !latestAnalyzeDay && !latestAnalyzeRatchet && fromInput && toInput) {
        badge.textContent = fromInput.value === toInput.value ? fromInput.value : `${fromInput.value} → ${toInput.value}`;
    }
    // Fetch available trade dates & overall range bounds for quick presets without overriding today's default
    try {
        const res = await fetch(`/api/analyze-day?list_dates=1&_ts=${Date.now()}`, { cache: 'no-store' });
        const payload = await res.json();
        if (res.ok && payload && payload.status === 'ok') {
            const dates = Array.isArray(payload.available_dates) ? payload.available_dates : [];
            _analyzeDayLastDates = dates;
            _analyzeDayOverallBounds = payload.overall_date_bounds || null;
            renderAnalyzeDayQuickDates(
                dates,
                fromInput ? fromInput.value : todayIso,
                toInput ? toInput.value : todayIso,
                _analyzeDayOverallBounds
            );
        }
    } catch (_) {}
    if (fromInput) {
        try { fromInput.focus(); } catch (_) {}
    }
}

function closeAnalyzeDayModal() {
    if (typeof closeRatchetScatterContextMenu === 'function') closeRatchetScatterContextMenu();
    closeAnalyzeRatchetScopeModal();
    if (_analyzeDayAbortCtrl) {
        try { _analyzeDayAbortCtrl.abort(); } catch (_) {}
        _analyzeDayAbortCtrl = null;
    }
    const modal = document.getElementById('analyzeDayModal');
    if (modal) modal.classList.add('hidden');
}

function runActiveAnalyzeDayMode(explicitFrom, explicitTo) {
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
    const scopeLabel = fromDate === toDate ? fromDate : `${fromDate} → ${toDate}`;
    badge.textContent = `${scopeLabel} · select Actions`;
}

function syncAnalyzeDayQuickDatesFromInputs() {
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
    if (_analyzeDayLastDates.length > 0 || _analyzeDayOverallBounds) {
        renderAnalyzeDayQuickDates(_analyzeDayLastDates, f, t, _analyzeDayOverallBounds);
    }
    if (/^\d{4}-\d{2}-\d{2}$/.test(f) && /^\d{4}-\d{2}-\d{2}$/.test(t)) {
        _updateAnalyzeDayStagedBadge(f, t);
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
    if (_analyzeDayLastDates.length > 0 || _analyzeDayOverallBounds) {
        renderAnalyzeDayQuickDates(_analyzeDayLastDates, f, t, _analyzeDayOverallBounds);
    }
    _updateAnalyzeDayStagedBadge(f, t);
}

function selectAnalyzeDayDate(dateStr) {
    selectAnalyzeDayRange(dateStr, dateStr);
}

function openAnalyzeRatchetScopeModal() {
    if (!ANALYZE_DAY_ENABLED) return;
    const fromInput = document.getElementById('analyzeDayFromInput');
    const toInput = document.getElementById('analyzeDayToInput');
    const todayIso = _analyzeDayTodayIso(0);
    const f = String((fromInput && fromInput.value) || todayIso).trim();
    const t = String((toInput && toInput.value) || f).trim();
    const badge = document.getElementById('analyzeRatchetScopeDateBadge');
    if (badge) badge.textContent = f === t ? f : `${f} → ${t}`;
    selectAnalyzeRatchetScopeOption(_analyzeRatchetScope || 'trades_only');
    const modal = document.getElementById('analyzeRatchetScopeModal');
    if (modal) modal.classList.remove('hidden');
}

function closeAnalyzeRatchetScopeModal() {
    const modal = document.getElementById('analyzeRatchetScopeModal');
    if (modal) modal.classList.add('hidden');
}

function selectAnalyzeRatchetScopeOption(scope) {
    _analyzeRatchetScope = scope === 'all_contract_data' ? 'all_contract_data' : 'trades_only';
    const btnTrades = document.getElementById('btnRatchetScopeTradesOnly');
    const btnAll = document.getElementById('btnRatchetScopeAllData');
    const dotTrades = document.getElementById('ratchetScopeDotTrades');
    const dotAll = document.getElementById('ratchetScopeDotAll');

    const applyCardState = (btn, dot, active) => {
        if (btn) {
            btn.className = active
                ? 'w-full text-left p-3.5 rounded-xl border border-cyan-500 bg-cyan-500/15 transition cursor-pointer flex items-start gap-3'
                : 'w-full text-left p-3.5 rounded-xl border border-slate-700 bg-slate-950/70 hover:border-cyan-500/50 transition cursor-pointer flex items-start gap-3';
        }
        if (dot) {
            dot.className = active
                ? 'mt-0.5 w-4 h-4 rounded-full border-2 border-cyan-400 flex items-center justify-center shrink-0'
                : 'mt-0.5 w-4 h-4 rounded-full border-2 border-slate-500 flex items-center justify-center shrink-0';
            const inner = dot.firstElementChild;
            if (inner) {
                inner.className = active ? 'w-2 h-2 rounded-full bg-cyan-300' : 'w-2 h-2 rounded-full bg-transparent';
            }
        }
    };
    applyCardState(btnTrades, dotTrades, _analyzeRatchetScope === 'trades_only');
    applyCardState(btnAll, dotAll, _analyzeRatchetScope === 'all_contract_data');
}

function confirmAnalyzeRatchetScope() {
    closeAnalyzeRatchetScopeModal();
    runAnalyzeRatchet(undefined, undefined, _analyzeRatchetScope);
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

    let dayChipsHtml = '';
    if (Array.isArray(useDates) && useDates.length > 0) {
        const chips = useDates.slice(0, 10).map(d => {
            const isAct = activeFrom === d.date && activeTo === d.date;
            const pnl = Number(d.actual_pnl_dollars || 0);
            const pnlTxt = `${pnl >= 0 ? '+' : '-'}$${Math.abs(pnl).toFixed(0)}`;
            const pnlCls = pnl > 0 ? 'text-emerald-300' : (pnl < 0 ? 'text-rose-300' : 'text-slate-300');
            const btnCls = isAct
                ? 'bg-amber-600/30 border-amber-400 text-white'
                : 'bg-slate-900 border-slate-700/80 text-slate-300 hover:border-amber-500/50 hover:text-white';
            return `<button type="button" onclick="selectAnalyzeDayDate('${escSvg(d.date)}')" class="px-2 py-0.5 rounded-md border text-[10px] transition ${btnCls}">${escSvg(d.date)} <span class="text-slate-400">(${d.trade_count})</span> <span class="${pnlCls}">${pnlTxt}</span></button>`;
        }).join('');
        dayChipsHtml = `<span class="text-slate-700 mx-1">|</span><span class="text-[10px] text-slate-500 uppercase font-bold mr-1">Single Days:</span>${chips}`;
    }

    bar.classList.remove('hidden');
    bar.innerHTML = `<span class="text-[10px] text-slate-500 uppercase font-bold mr-1">Ranges:</span>${presetHtmlParts.join('')}${dayChipsHtml}`;
}

async function runAnalyzeDay(explicitFrom, explicitTo) {
    if (!ANALYZE_DAY_ENABLED) return;
    if (typeof closeRatchetScatterContextMenu === 'function') closeRatchetScatterContextMenu();
    _analyzeDayMode = 'overall';
    const titleEl = document.getElementById('analyzeDayModalTitle');
    if (titleEl) titleEl.textContent = 'Analyze Day — Portfolio Find Best & parms.ini Synthesizer';
    const fromInput = document.getElementById('analyzeDayFromInput');
    const toInput = document.getElementById('analyzeDayToInput');
    const todayIso = _analyzeDayTodayIso(0);
    let fromDate = String(explicitFrom || (fromInput ? fromInput.value : '') || todayIso).trim();
    let toDate = String(explicitTo || (toInput ? toInput.value : '') || fromDate || todayIso).trim();
    const pane = document.getElementById('analyzeDayPane');
    const badge = document.getElementById('analyzeDayDateBadge');
    if (!/^\d{4}-\d{2}-\d{2}$/.test(fromDate) || !/^\d{4}-\d{2}-\d{2}$/.test(toDate)) {
        if (pane) {
            pane.innerHTML = '<div class="text-xs text-amber-300 text-center py-10 mono">Please select valid From and To dates (YYYY-MM-DD) above.</div>';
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
    const scopeLabel = fromDate === toDate ? fromDate : `${fromDate} → ${toDate}`;
    if (badge) badge.textContent = scopeLabel;
    _setAnalyzeDayActionsBusy('Analyzing...');
    if (pane) {
        pane.innerHTML = `<div class="text-xs text-slate-400 text-center py-14 mono">Running Find Best timeline extraction &amp; portfolio parameter synthesis for <strong class="text-amber-300">${escSvg(scopeLabel)}</strong>...</div>`;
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
        const url = `/api/analyze-day?from=${encodeURIComponent(fromDate)}&to=${encodeURIComponent(toDate)}&_ts=${Date.now()}`;
        const res = await fetch(url, fetchOpts);
        const payload = await res.json();
        if (reqSeq !== _analyzeDayReqSeq) return;
        if (res.ok && payload && payload.status === 'ok') {
            latestAnalyzeDay = payload;
            if (payload.overall_date_bounds) _analyzeDayOverallBounds = payload.overall_date_bounds;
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
    const effScope = explicitScope === 'all_contract_data'
        ? 'all_contract_data'
        : (explicitScope === 'trades_only' ? 'trades_only' : (_analyzeRatchetScope || 'trades_only'));
    _analyzeRatchetScope = effScope;
    const titleEl = document.getElementById('analyzeDayModalTitle');
    if (titleEl) titleEl.textContent = 'Analyze - Ratchet — Dynamic Ratchet Optimizer & Boundary Scatter';

    const fromInput = document.getElementById('analyzeDayFromInput');
    const toInput = document.getElementById('analyzeDayToInput');
    const todayIso = _analyzeDayTodayIso(0);
    let fromDate = String(explicitFrom || (fromInput ? fromInput.value : '') || todayIso).trim();
    let toDate = String(explicitTo || (toInput ? toInput.value : '') || fromDate || todayIso).trim();
    const pane = document.getElementById('analyzeDayPane');
    const badge = document.getElementById('analyzeDayDateBadge');
    if (!/^\d{4}-\d{2}-\d{2}$/.test(fromDate) || !/^\d{4}-\d{2}-\d{2}$/.test(toDate)) {
        if (pane) {
            pane.innerHTML = '<div class="text-xs text-amber-300 text-center py-10 mono">Please select valid From and To dates (YYYY-MM-DD) above.</div>';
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
            _ratchetZoomMode = 'focus';
            _ratchetParmsView = 'optimal';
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
    _ratchetScatterView = viewName === 'pnl_envelope' ? 'pnl_envelope' : 'dd_boundary';
    renderAnalyzeRatchetModal();
}

function setRatchetParmsView(viewName) {
    _ratchetParmsView = viewName === 'baseline' ? 'baseline' : 'optimal';
    renderAnalyzeRatchetModal();
}

function setRatchetZoomMode(zoomName) {
    _ratchetZoomMode = ['focus', 'z25', 'z50', 'full'].includes(zoomName) ? zoomName : 'focus';
    renderAnalyzeRatchetModal();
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
                    <span>${sum.simulated_wins || 0}W / ${sum.simulated_losses || 0}L (${Number(sum.simulated_win_rate_pct || 0).toFixed(0)}%)</span>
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
                <strong>Historical Parms Notice:</strong> ${covRecorded === 0 ? `None of the ${covTotal} trade${covTotal === 1 ? '' : 's'} ${scopePhrase} recorded a <code class="text-amber-300">parms.ini</code> snapshot at trade time (pre-v0.1.33)` : `Only ${covRecorded} of ${covTotal} trades ${scopePhrase} recorded a <code class="text-amber-300">parms.ini</code> snapshot`}. Baseline diff is compared against your <strong>current</strong> <code class="text-amber-300">lib/parms.ini</code>; changes are only recommended if they strictly beat Actual Combined P/L (${fmtDol(actDol)}). New trades automatically snapshot the redacted full <code class="text-amber-300">lib/parms.ini</code> in <code class="text-amber-300">logs/parms_snapshots/</code>.
            </div>
        `;

    let parmsHtml = '';
    if (changed.length === 0) {
        const baseReplayDiffers = sum.baseline_original_parms_pnl_dollars != null && Math.abs(Number(sum.baseline_original_parms_pnl_dollars) - actDol) > 0.01;
        const noChangeDetail = noImp
            ? `No single <code class="text-slate-200">lib/parms.ini</code> rule combination strictly beat the Actual Combined P/L (${fmtDol(actDol)}) across all ${trades.length} contract${trades.length === 1 ? '' : 's'} ${scopePhrase}.`
            : `Your ${escSvg(refLabel)} settings already achieved the highest simulated combined P/L across all trades ${scopePhrase}.`;
        const replayNote = baseReplayDiffers
            ? `<div class="text-slate-500 text-[10.5px] mt-1">Note: Replaying these trades under ${escSvg(refLabel)} yields ${fmtDol(sum.baseline_original_parms_pnl_dollars)}${covStatus !== 'all_recorded' ? ' (historical settings active during these trades were not recorded)' : ''}. No changes are suggested unless a unified rule set strictly beats Actual Combined P/L.</div>`
            : '';
        parmsHtml = `
            <div class="rounded-xl bg-emerald-950/25 border border-emerald-500/35 p-4 mono text-xs flex items-center justify-between gap-3">
                <div>
                    <div class="font-bold text-emerald-300">No lib/parms.ini Changes Recommended</div>
                    <div class="text-slate-300 text-[11px] mt-0.5">${noChangeDetail}</div>
                    ${replayNote}
                </div>
            </div>
        `;
    } else {
        const parmRows = changed.map(c => `
            <tr class="border-b border-slate-800/60 hover:bg-slate-900/60">
                <td class="px-3 py-2 text-indigo-300 font-semibold whitespace-nowrap">[${escSvg(c.section)}]</td>
                <td class="px-3 py-2 text-white font-bold whitespace-nowrap">${escSvg(c.key)}</td>
                <td class="px-3 py-2 text-right text-slate-400 line-through whitespace-nowrap">${escSvg(fmtVal(c.original))}</td>
                <td class="px-3 py-2 text-right text-amber-300 font-extrabold whitespace-nowrap">${escSvg(fmtVal(c.recommended))}</td>
                <td class="px-3 py-2 text-slate-400 text-[10.5px]">${escSvg(c.reason || '')}</td>
            </tr>
        `).join('');
        parmsHtml = `
            <div class="grid grid-cols-1 lg:grid-cols-12 gap-3 mono">
                <div class="lg:col-span-8 rounded-xl bg-slate-950/70 border border-amber-500/35 overflow-hidden">
                    <div class="px-3.5 py-2.5 bg-slate-950 border-b border-slate-800 flex items-center justify-between">
                        <span class="text-[11px] font-bold uppercase tracking-wider text-amber-300">Synthesized lib/parms.ini Updates (${changed.length} Changed From ${escSvg(refLabel)})</span>
                        <span class="text-[10px] text-slate-400">Best overall profit across ${isRange ? 'date range' : 'day'}</span>
                    </div>
                    <div class="overflow-x-auto">
                        <table class="w-full text-left border-collapse text-[11px]">
                            <thead class="bg-slate-950/80 text-[9.5px] uppercase text-slate-400 border-b border-slate-800">
                                <tr>
                                    <th class="px-3 py-2">Section</th>
                                    <th class="px-3 py-2">Parameter</th>
                                    <th class="px-3 py-2 text-right">${escSvg(refLabel)}</th>
                                    <th class="px-3 py-2 text-right">Recommended</th>
                                    <th class="px-3 py-2">Impact</th>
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
        } else if (t.simulated_trigger === 'filtered_spread' || isSkipped) {
            trigBadge = '<span class="px-1.5 py-0.5 rounded bg-indigo-500/20 text-indigo-300 border border-indigo-500/40 text-[9.5px] font-bold">SKIPPED (SPREAD)</span>';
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
        ? ` · Coverage: NASDAQ ${Number(tel.nasdaq_count || 0)}/${telTot}, 30D RSI ${Number(tel.rsi_30d_count || 0)}/${telTot}, Spread ${Number(tel.spread_count || 0)}/${telTot}, Smooth ${Number(tel.smooth_series_count || 0)}/${telTot}`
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

    pane.innerHTML = provenanceBannerHtml + kpiHtml + parmsHtml + dailyBreakdownHtml + tradesTableHtml;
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
    const pts = allPts.filter(matchesSource);
    const cloud = _ratchetShowCloud ? cloudAll.filter(matchesSource) : [];
    const isEnvelope = _ratchetScatterView === 'pnl_envelope';

    const ptOut = (p) => _getRatchetPointOutcome(p, isBaseMode);
    const ptPeak = (p) => ptOut(p).peakPct;

    // Shared Peak MFE % cluster calculations (X in P/L Envelope, Y in DD Boundary)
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
    let minY = -5;
    let maxY = 25;

    if (isEnvelope) {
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
    } else {
        // DD Boundary (Option 1): X = Drawdown % from Peak MFE, Y = Peak Profit MFE %
        minY = peakMin;
        maxY = peakMax;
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
        if (_ratchetZoomMode === 'z25') {
            minX = -0.5;
            maxX = Math.min(fullMaxDD, 12);
        } else if (_ratchetZoomMode === 'z50') {
            minX = -0.5;
            maxX = Math.min(fullMaxDD, 20);
        } else if (_ratchetZoomMode === 'full') {
            minX = -0.5;
            maxX = fullMaxDD;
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
            minX = -0.5;
            maxX = Math.min(fullMaxDD, Math.max(10, Math.ceil(Math.max(maxTierDD * 2.0, ddClusterTop + 2.0) / 2) * 2));
        }
    }

    let clippedCount = 0;
    pts.forEach((p) => {
        const out = ptOut(p);
        const xv = isEnvelope ? out.peakPct : out.ddPct;
        const yv = isEnvelope ? out.pnlPct : out.peakPct;
        if (xv < minX || xv > maxX || yv < minY || yv > maxY) {
            clippedCount += 1;
        }
    });

    return { pts, cloud, optSteps, baseSteps, activeSteps, compSteps, isBaseMode, isEnvelope, ptPeak, ptOut, minX, maxX, minY, maxY, clippedCount };
}

function renderAnalyzeRatchetScatterSvg(d, metaArg) {
    const scatter = (d && d.scatter) || {};
    const bounds = scatter.boundaries || {};
    const optCfg = (d && d.optimal_config) || {};
    const baseCfg = (d && d.baseline_config) || {};
    const meta = metaArg || _computeRatchetScatterViewMeta(d);
    const { pts, cloud, optSteps, baseSteps, activeSteps, compSteps, isBaseMode, isEnvelope, ptOut, minX, maxX, minY, maxY } = meta;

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
    const xOf = (val) => PX0 + ((Math.max(minX, Math.min(maxX, val)) - minX) / xSpan) * PLOT_W;
    const ySpan = Math.max(1e-6, maxY - minY);
    const yOf = (val) => PY_BOT - ((Math.max(minY, Math.min(maxY, val)) - minY) / ySpan) * PLOT_H;

    const els = [];
    // Dark slate background canvas matching Visualize Trades
    els.push(`<defs><clipPath id="ratchetPlotClip"><rect x="${PX0}" y="${PY_TOP}" width="${PLOT_W}" height="${PLOT_H}"/></clipPath></defs>`);
    els.push(`<rect x="0" y="0" width="${W}" height="${H}" rx="10" fill="#020617"/>`);
    els.push(`<rect x="${PX0}" y="${PY_TOP}" width="${PLOT_W}" height="${PLOT_H}" fill="#0f172a" fill-opacity="0.38" stroke="#1e293b" stroke-width="1"/>`);

    // Vertical gridlines
    const xStep = !isEnvelope
        ? (xSpan <= 14 ? 2 : (xSpan <= 32 ? 4 : 5))
        : (xSpan <= 40 ? 5 : (xSpan <= 85 ? 10 : (xSpan <= 160 ? 20 : 25)));
    const firstTickX = Math.ceil(minX / xStep) * xStep;
    for (let xv = firstTickX; xv <= maxX; xv += xStep) {
        const xx = xOf(xv);
        const isZeroX = Math.abs(xv) < 1e-6;
        els.push(`<line x1="${xx.toFixed(1)}" y1="${PY_TOP}" x2="${xx.toFixed(1)}" y2="${PY_BOT}" stroke="${isZeroX ? '#475569' : '#1e293b'}" stroke-width="${isZeroX ? 1.4 : 0.8}"/>`);
        const lblX = (!isEnvelope || xv <= 0) ? `${xv}%` : `+${xv}%`;
        els.push(`<text x="${xx.toFixed(1)}" y="${PY_BOT + 16}" text-anchor="middle" fill="${isZeroX ? '#f8fafc' : '#94a3b8'}" font-size="9.5" font-weight="${isZeroX ? '700' : '400'}" font-family="ui-monospace, monospace">${lblX}</text>`);
    }

    // Horizontal gridlines
    const yStep = ySpan <= 14 ? 2 : (ySpan <= 36 ? 5 : (ySpan <= 80 ? 10 : 25));
    const firstTickY = Math.ceil(minY / yStep) * yStep;
    for (let yv = firstTickY; yv <= maxY; yv += yStep) {
        const yy = yOf(yv);
        if (yy < PY_TOP + 6 || yy > PY_BOT - 4) continue;
        const isZero = Math.abs(yv) < 1e-6;
        els.push(`<line x1="${PX0}" y1="${yy.toFixed(1)}" x2="${PLOT_X_MAX}" y2="${yy.toFixed(1)}" stroke="${isZero ? '#475569' : '#1e293b'}" stroke-width="${isZero ? 1.4 : 0.8}"/>`);
        els.push(`<text x="${PX0 - 7}" y="${(yy + 3.5).toFixed(1)}" text-anchor="end" fill="${isZero ? '#f8fafc' : '#94a3b8'}" font-size="9.5" font-weight="${isZero ? '700' : '400'}" font-family="ui-monospace, monospace">${yv > 0 ? '+' : ''}${yv}%</text>`);
    }

    const threshItems = [];
    const clippedEls = [];
    const hTagColLastY = [9999, 9999];
    const placeHorizTierLabel = (yPx, text, fill) => {
        if (yPx < PY_TOP + 10 || yPx > PY_BOT - 4) return;
        let colIdx = 0;
        if (Math.abs(hTagColLastY[0] - yPx) < 11) {
            colIdx = 1;
        }
        hTagColLastY[colIdx] = yPx;
        const xOff = (colIdx === 0 ? xOf(0) + 6 : xOf(0) + 64);
        els.push(`<text x="${xOff.toFixed(1)}" y="${(yPx - 3.5).toFixed(1)}" fill="${fill}" font-size="8.6" font-weight="700" font-family="ui-monospace, monospace">${text}</text>`);
    };

    if (!isEnvelope) {
        // MODE A (Option 1): DD BOUNDARY VIEW (X = Drawdown from Peak %, Y = Peak Profit MFE %)
        if (activeSteps.length > 0) {
            const firstArmPk = Number(activeSteps[0].peak_min || 0);
            const firstArmY = yOf(firstArmPk);
            if (firstArmY < PY_BOT - 4) {
                clippedEls.push(`<rect x="${PX0}" y="${firstArmY.toFixed(1)}" width="${PLOT_W}" height="${(PY_BOT - firstArmY).toFixed(1)}" fill="#475569" fill-opacity="0.24"/>`);
                if (PY_BOT - firstArmY >= 16) {
                    const labelY = Math.min(PY_BOT - 5, firstArmY + 13);
                    els.push(`<text x="${PLOT_X_MAX - 8}" y="${labelY.toFixed(1)}" text-anchor="end" fill="#94a3b8" font-size="8.2" font-weight="700" font-family="ui-monospace, monospace">UNARMED (&lt; +${firstArmPk}% Peak)</text>`);
                }
            }

            let stepPath = '';
            const safePolyPts = [];
            const trigPolyPts = [];
            let started = false;
            let lastWallX = null;

            activeSteps.forEach((st, i) => {
                const isLast = i === activeSteps.length - 1;
                const pkA = Number(st.peak_min || 0);
                const pkB = isLast ? maxY : Number(st.peak_max || maxY);
                const yLo = yOf(pkA);
                const yHi = isLast ? PY_TOP : yOf(pkB);
                const xx = xOf(st.eff_dd_pct);

                if (pkA < maxY) {
                    if (!started) {
                        stepPath += `M ${PX0},${yLo.toFixed(1)} L ${xx.toFixed(1)},${yLo.toFixed(1)} L ${xx.toFixed(1)},${yHi.toFixed(1)}`;
                        safePolyPts.push(`${PX0},${yLo.toFixed(1)}`, `${xx.toFixed(1)},${yLo.toFixed(1)}`, `${xx.toFixed(1)},${yHi.toFixed(1)}`);
                        trigPolyPts.push(`${PLOT_X_MAX},${yLo.toFixed(1)}`, `${xx.toFixed(1)},${yLo.toFixed(1)}`, `${xx.toFixed(1)},${yHi.toFixed(1)}`);
                        started = true;
                    } else {
                        stepPath += ` L ${xx.toFixed(1)},${yLo.toFixed(1)} L ${xx.toFixed(1)},${yHi.toFixed(1)}`;
                        safePolyPts.push(`${xx.toFixed(1)},${yLo.toFixed(1)}`, `${xx.toFixed(1)},${yHi.toFixed(1)}`);
                        trigPolyPts.push(`${xx.toFixed(1)},${yLo.toFixed(1)}`, `${xx.toFixed(1)},${yHi.toFixed(1)}`);
                    }
                    lastWallX = xx;
                    clippedEls.push(`<line x1="${PX0}" y1="${yLo.toFixed(1)}" x2="${PLOT_X_MAX}" y2="${yLo.toFixed(1)}" stroke="#10b981" stroke-opacity="0.34" stroke-width="1" stroke-dasharray="4,4"/>`);
                    placeHorizTierLabel(yLo, `T${i + 1} +${st.peak_min}%`, '#34d399');
                }

                threshItems.push({
                    lineY: yLo,
                    anchorX: PLOT_X_MAX,
                    color: i === 0 ? '#10b981' : (isLast ? '#34d399' : '#2dd4bf'),
                    bg: '#052e22',
                    title: `RATCHET T${i + 1} >=+${st.peak_min}%`,
                    sub: `${st.eff_dd_pct}% max DD`,
                });
            });

            if (started) {
                safePolyPts.push(`${PX0},${PY_TOP}`);
                trigPolyPts.push(`${PLOT_X_MAX},${PY_TOP}`);
                clippedEls.push(`<polygon points="${safePolyPts.join(' ')}" fill="#10b981" fill-opacity="0.24"/>`);
                clippedEls.push(`<polygon points="${trigPolyPts.join(' ')}" fill="#f59e0b" fill-opacity="0.16"/>`);
                clippedEls.push(`<path d="${stepPath}" fill="none" stroke="#34d399" stroke-width="2.8"/>`);
            }
            const safeLblX = xOf(0) + 6;
            if (!lastWallX || lastWallX - safeLblX >= 52) {
                els.push(`<text x="${safeLblX.toFixed(1)}" y="${PY_TOP + 14}" fill="#34d399" fill-opacity="0.95" font-size="8.4" font-weight="700" font-family="ui-monospace, monospace">SAFE HOLD</text>`);
            }
            els.push(`<text x="${PLOT_X_MAX - 8}" y="${PY_TOP + 14}" text-anchor="end" fill="#fbbf24" fill-opacity="0.94" font-size="8.6" font-weight="700" font-family="ui-monospace, monospace">RATCHET EXIT TRIGGER ZONE (&gt; DD CEILING)</text>`);

            // Comparison stepped DD wall (Baseline when viewing What-If, or What-If when viewing In-Place Baseline)
            if (compSteps.length > 0 && optCfg.tiers_str !== baseCfg.tiers_str) {
                let compPath = '';
                compSteps.forEach((st, i) => {
                    const pkA = Number(st.peak_min || 0);
                    if (pkA >= maxY) return;
                    const isLastC = i === compSteps.length - 1;
                    const pkB = isLastC ? maxY : Number(st.peak_max || maxY);
                    const yLo = yOf(pkA);
                    const yHi = isLastC ? PY_TOP : yOf(pkB);
                    const xx = xOf(st.eff_dd_pct);
                    compPath += (compPath === '' ? `M ${PX0},${yLo.toFixed(1)} L ${xx.toFixed(1)},${yLo.toFixed(1)}` : ` L ${xx.toFixed(1)},${yLo.toFixed(1)}`) + ` L ${xx.toFixed(1)},${yHi.toFixed(1)}`;
                });
                if (compPath) {
                    clippedEls.push(`<path d="${compPath}" fill="none" stroke="#94a3b8" stroke-opacity="0.7" stroke-width="1.6" stroke-dasharray="5,4"/>`);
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

        // 1.5% Engine Min Noise Floor vertical reference line
        const xNoise = xOf(noiseFloor);
        if (noiseFloor >= minX && noiseFloor <= maxX) {
            clippedEls.push(`<line x1="${xNoise.toFixed(1)}" y1="${PY_TOP}" x2="${xNoise.toFixed(1)}" y2="${PY_BOT}" stroke="#64748b" stroke-width="1.2" stroke-dasharray="2,3"/>`);
            els.push(`<text x="${(xNoise + 4).toFixed(1)}" y="${PY_BOT - 6}" fill="#94a3b8" font-size="8.2" font-weight="600" font-family="ui-monospace, monospace">Min Floor ${noiseFloor}%</text>`);
        }

        // Break-Even horizontal activation threshold (Y = Peak MFE %)
        if (beAct > 0 && beAct <= maxY) {
            const yBe = yOf(beAct);
            clippedEls.push(`<line x1="${PX0}" y1="${yBe.toFixed(1)}" x2="${PLOT_X_MAX}" y2="${yBe.toFixed(1)}" stroke="#38bdf8" stroke-width="1.5" stroke-dasharray="5,3"/>`);
            placeHorizTierLabel(yBe, `BE +${beAct}%`, '#38bdf8');
            threshItems.push({
                lineY: yBe,
                anchorX: PLOT_X_MAX,
                color: '#38bdf8',
                bg: '#0c2d48',
                title: `Break-Even Arm >=+${beAct}%`,
                sub: `+${beFloor}% floor`,
            });
        }
    } else {
        // MODE B: P/L ENVELOPE VIEW (X = Peak MFE %, Y = Realized / Exit P/L %)
        const diagEnd = Math.min(maxX, maxY);
        clippedEls.push(`<line x1="${xOf(0).toFixed(1)}" y1="${yOf(0).toFixed(1)}" x2="${xOf(diagEnd).toFixed(1)}" y2="${yOf(diagEnd).toFixed(1)}" stroke="#64748b" stroke-width="1.2" stroke-dasharray="4,4"/>`);
        els.push(`<text x="${xOf(diagEnd * 0.72).toFixed(1)}" y="${(yOf(diagEnd * 0.72) - 6).toFixed(1)}" fill="#94a3b8" font-size="8.6" font-family="ui-monospace, monospace">100% Peak (MFE)</text>`);

        if (beAct > 0 && beAct <= maxX) {
            const yBe = yOf(beFloor);
            const xBe = xOf(beAct);
            clippedEls.push(`<line x1="${xBe.toFixed(1)}" y1="${yBe.toFixed(1)}" x2="${PLOT_X_MAX}" y2="${yBe.toFixed(1)}" stroke="#38bdf8" stroke-width="1.7" stroke-dasharray="4,3"/>`);
            els.push(`<line x1="${xBe.toFixed(1)}" y1="${PY_TOP}" x2="${xBe.toFixed(1)}" y2="${PY_BOT}" stroke="#0284c7" stroke-opacity="0.35" stroke-width="1.2" stroke-dasharray="4,4"/>`);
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
            let floorPath = '';
            const bandPts = [];
            let firstVisPeak = null;
            activeSteps.forEach((st, i) => {
                const pkA = Number(st.peak_min || 0);
                const isLast = i === activeSteps.length - 1;
                const pkB = Math.min(maxX, isLast ? maxX : Number(st.peak_max || maxX));
                const fA = ((1 + pkA / 100) * (1 - st.eff_dd_pct / 100) - 1) * 100;
                const fB = ((1 + pkB / 100) * (1 - st.eff_dd_pct / 100) - 1) * 100;
                if (pkA < maxX) {
                    if (firstVisPeak === null) firstVisPeak = pkA;
                    const xA = xOf(pkA), yA = yOf(fA);
                    const xB = isLast ? PLOT_X_MAX : xOf(pkB), yB = yOf(fB);
                    floorPath += (floorPath === '' ? `M ${xA.toFixed(1)},${yA.toFixed(1)}` : ` L ${xA.toFixed(1)},${yA.toFixed(1)}`) + ` L ${xB.toFixed(1)},${yB.toFixed(1)}`;
                    bandPts.push(`${xA.toFixed(1)},${yA.toFixed(1)}`, `${xB.toFixed(1)},${yB.toFixed(1)}`);
                }
                threshItems.push({
                    lineY: yOf(fB),
                    anchorX: PLOT_X_MAX,
                    color: '#10b981',
                    bg: '#052e22',
                    title: `T${i + 1} Floor (>=+${pkA}%)`,
                    sub: `-${st.eff_dd_pct}% DD (${fA >= 0 ? '+' : ''}${fA.toFixed(1)}%+)`,
                });
            });
            if (bandPts.length > 0 && firstVisPeak !== null) {
                const lastX = Math.min(maxX, maxY);
                const polyClosed = [...bandPts, `${xOf(lastX).toFixed(1)},${yOf(lastX).toFixed(1)}`, `${xOf(firstVisPeak).toFixed(1)},${yOf(firstVisPeak).toFixed(1)}`];
                clippedEls.push(`<polygon points="${polyClosed.join(' ')}" fill="#10b981" fill-opacity="0.24"/>`);
                clippedEls.push(`<path d="${floorPath}" fill="none" stroke="#34d399" stroke-width="2.7"/>`);
            }

            if (compSteps.length > 0 && optCfg.tiers_str !== baseCfg.tiers_str) {
                let compFloorPath = '';
                compSteps.forEach((st, i) => {
                    const pkA = Number(st.peak_min || 0);
                    if (pkA >= maxX) return;
                    const isLastC = i === compSteps.length - 1;
                    const pkB = Math.min(maxX, isLastC ? maxX : Number(st.peak_max || maxX));
                    const fA = ((1 + pkA / 100) * (1 - st.eff_dd_pct / 100) - 1) * 100;
                    const fB = ((1 + pkB / 100) * (1 - st.eff_dd_pct / 100) - 1) * 100;
                    const xA = xOf(pkA), yA = yOf(fA);
                    const xB = isLastC ? PLOT_X_MAX : xOf(pkB), yB = yOf(fB);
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
    }

    // Plot Minute Sample Cloud inside clip group
    cloud.forEach((c) => {
        const xv = isEnvelope ? Number(c.peak_pnl_pct || 0) : Number(c.dd_pct || 0);
        const yv = isEnvelope ? Number(c.pnl_pct || 0) : Number(c.peak_pnl_pct || 0);
        if (xv < minX || xv > maxX || yv < minY || yv > maxY) return;
        const cx = xOf(xv);
        const cy = yOf(yv);
        const fill = c.triggered ? 'rgba(16,185,129,0.55)' : 'rgba(148,163,184,0.28)';
        clippedEls.push(`<circle cx="${cx.toFixed(1)}" cy="${cy.toFixed(1)}" r="${c.triggered ? '2.6' : '2.0'}" fill="${fill}"/>`);
    });

    if (clippedEls.length) {
        els.push(`<g clip-path="url(#ratchetPlotClip)">${clippedEls.join('')}</g>`);
    }

    // Place right-side stacked badge boxes (Visualize Trades style)
    const placedBadges = _spreadRatchetBadgeYs(threshItems, PY_TOP + 16, PY_BOT - 16, 25);
    placedBadges.forEach((it) => {
        const by = it.boxY - 10.5;
        if (it.isLegendOnly) {
            els.push(`<line x1="${BADGE_X - 20}" y1="${it.boxY.toFixed(1)}" x2="${BADGE_X - 4}" y2="${it.boxY.toFixed(1)}" stroke="${it.color}" stroke-width="1.6" stroke-dasharray="4,3"/>`);
        } else {
            const connStart = Math.min(PLOT_X_MAX, it.anchorX || PLOT_X_MAX);
            els.push(`<polyline points="${connStart.toFixed(1)},${it.lineY.toFixed(1)} ${(BADGE_X - 12).toFixed(1)},${it.boxY.toFixed(1)} ${BADGE_X},${it.boxY.toFixed(1)}" fill="none" stroke="${it.color}" stroke-opacity="0.72" stroke-width="1.2"/>`);
        }
        els.push(`<rect x="${BADGE_X}" y="${by.toFixed(1)}" width="${BADGE_W}" height="21" rx="4" fill="${it.bg}" stroke="${it.color}" stroke-width="1.15"/>`);
        els.push(`<text x="${BADGE_X + 7}" y="${(it.boxY + 3.5).toFixed(1)}" fill="#f8fafc" font-size="9.0" font-weight="700" font-family="ui-monospace, monospace">${escSvg(it.title)}</text>`);
        els.push(`<text x="${BADGE_X + BADGE_W - 7}" y="${(it.boxY + 3.5).toFixed(1)}" text-anchor="end" fill="#cbd5e1" font-size="8.4" font-family="ui-monospace, monospace">${escSvg(it.sub)}</text>`);
    });

    // Plot Primary Trajectory Outcome Points & build hover coordinate cache
    const hoverPts = [];
    const clampPlotX = (val) => Math.max(PX0 + 6, Math.min(PLOT_X_MAX - 6, xOf(val)));
    const clampPlotY = (val) => Math.max(PY_TOP + 6, Math.min(PY_BOT - 6, yOf(val)));

    pts.forEach((p) => {
        const out = ptOut(p);
        const xVal = isEnvelope ? out.peakPct : out.ddPct;
        const yVal = isEnvelope ? out.pnlPct : out.peakPct;
        const isClipped = xVal < minX || xVal > maxX || yVal < minY || yVal > maxY;
        const cx = clampPlotX(xVal);
        const cy = clampPlotY(yVal);

        // Actual exit comparison ghost link for executed trades
        if (p.source_kind === 'executed_trade') {
            const rawActX = isEnvelope
                ? Number(p.max_mfe_pct != null ? p.max_mfe_pct : xVal)
                : Number(p.actual_post_peak_dd_pct || 0);
            const rawActY = isEnvelope
                ? Number(p.actual_pnl_pct || 0)
                : Number(p.max_mfe_pct != null ? p.max_mfe_pct : yVal);
            const actClipped = rawActX < minX || rawActX > maxX || rawActY < minY || rawActY > maxY;
            const actX = clampPlotX(rawActX);
            const actY = clampPlotY(rawActY);
            if (!isClipped && !actClipped && Math.hypot(cx - actX, cy - actY) > 4) {
                els.push(`<line x1="${actX.toFixed(1)}" y1="${actY.toFixed(1)}" x2="${cx.toFixed(1)}" y2="${cy.toFixed(1)}" stroke="#64748b" stroke-opacity="0.55" stroke-width="1" stroke-dasharray="2,2"/>`);
            }
            if (!actClipped) {
                const starPts = _ratchetScatterStar(actX, actY, 5.8, 2.5);
                els.push(`<polygon points="${starPts}" fill="#94a3b8" fill-opacity="0.85" stroke="#020617" stroke-width="0.9"/>`);
            }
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
            els.push(`<circle cx="${cx.toFixed(1)}" cy="${cy.toFixed(1)}" r="8.2" fill="none" stroke="#f59e0b" stroke-opacity="0.75" stroke-width="1.1" stroke-dasharray="2,2"/>`);
        }
        els.push(shapeHtml);
        hoverPts.push({ ...p, _isBaseMode: isBaseMode, svgX: cx, svgY: cy, color: col });
    });

    // Axis captions
    const xCaption = !isEnvelope
        ? `Drawdown % From Peak MFE [0% .. ${maxX}%] &rarr;`
        : `Peak Profit MFE (%) During Hold [${minX > 0 ? '+' : ''}${minX}% .. +${maxX}%] &rarr;`;
    const yCaption = !isEnvelope
        ? 'Peak Profit MFE (%) During Hold'
        : (isBaseMode ? 'In-Place Exit / Retained P/L %' : 'What-If Exit / Retained P/L %');
    els.push(`<text x="${((PX0 + PLOT_X_MAX) / 2).toFixed(1)}" y="${PY_BOT + 32}" text-anchor="middle" fill="#64748b" font-size="9.5" font-weight="600" font-family="ui-monospace, monospace">${xCaption}</text>`);
    els.push(`<text x="${BADGE_X + BADGE_W / 2}" y="${PY_BOT + 32}" text-anchor="middle" fill="#64748b" font-size="9.2" font-family="ui-monospace, monospace">${isBaseMode ? 'In-Place Ratchet Tiers' : 'What-If Ratchet Tiers'}</text>`);
    els.push(`<text x="${PX0 + 8}" y="${PY_TOP - 10}" fill="#94a3b8" font-size="9.5" font-weight="700" font-family="ui-monospace, monospace">${yCaption}</text>`);

    // Hover crosshair overlay
    els.push(`<g id="ratchetScatterCrosshair" style="display:none;pointer-events:none;">
        <line id="ratchetScatterCrossV" x1="0" y1="${PY_TOP}" x2="0" y2="${PY_BOT}" stroke="#94a3b8" stroke-width="1" stroke-dasharray="3,3"/>
        <line id="ratchetScatterCrossH" x1="${PX0}" y1="0" x2="${PLOT_X_MAX}" y2="0" stroke="#94a3b8" stroke-width="1" stroke-dasharray="3,3"/>
        <circle id="ratchetScatterCrossDot" cx="0" cy="0" r="7.5" fill="none" stroke="#f8fafc" stroke-width="1.6"/>
    </g>`);

    _ratchetScatterHoverState = { W, H, PX0, PLOT_X_MAX, isBaseMode, points: hoverPts };
    const handlers = hoverPts.length
        ? ' onmousemove="onRatchetScatterHover(event)" onmouseleave="onRatchetScatterLeave()" oncontextmenu="onRatchetScatterContextMenu(event)"'
        : '';
    return `<svg id="ratchetScatterSvg" viewBox="0 0 ${W} ${H}" class="w-full h-auto block select-none"${handlers}>${els.join('')}</svg>`;
}

const _RATCHET_READOUT_DEFAULT_HTML = '<span class="text-slate-400">Hover any scatter marker to inspect Peak MFE %, Drawdown %, Triggered Ratchet Tier, and Simulated vs Actual Exit &middot; <strong class="text-slate-300">Right-click</strong> a marker to <strong class="text-slate-200">Visualize Trade</strong>.</span>';

function onRatchetScatterHover(evt) {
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
    let best = st.points[0];
    let bestDist = Math.hypot(sx - best.svgX, sy - best.svgY);
    for (let i = 1; i < st.points.length; i++) {
        const d = Math.hypot(sx - st.points[i].svgX, sy - st.points[i].svgY);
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
}

function closeRatchetScatterContextMenu() {
    const menu = document.getElementById('ratchetScatterContextMenu');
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

    const ranked = st.points
        .map((pt) => ({ pt, dist: Math.hypot(sx - pt.svgX, sy - pt.svgY) }))
        .sort((a, b) => a.dist - b.dist);
    if (!ranked.length || ranked[0].dist > 28) return [];

    const best = ranked[0].pt;
    const out = [best];
    for (let i = 1; i < ranked.length && out.length < 6; i++) {
        const cand = ranked[i];
        if (cand.dist <= 28 && Math.hypot(cand.pt.svgX - best.svgX, cand.pt.svgY - best.svgY) <= 10) {
            out.push(cand.pt);
        }
    }
    return out;
}

function _openRatchetContextPopup(candidates, clientX, clientY) {
    const menu = document.getElementById('ratchetScatterContextMenu');
    if (!menu || !Array.isArray(candidates) || !candidates.length) return;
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
        html += `<div class="px-3 py-1.5 border-b border-slate-800/90 text-[9.5px] uppercase tracking-wider text-slate-400 font-bold">${candidates.length} Overlapping Markers &middot; Visualize Trade</div>`;
        html += candidates.map((pt) => {
            const idx = Number(pt.index);
            const actVal = pt.actual_pnl_pct != null ? Number(pt.actual_pnl_pct) : null;
            const actCls = actVal == null ? 'text-slate-300' : (actVal >= 0 ? 'text-emerald-300' : 'text-rose-300');
            return `
                <button type="button" role="menuitem" onclick="closeRatchetScatterContextMenu(); visualizeTradeFromRatchet(${idx})" class="w-full text-left px-3 py-1.5 text-cyan-300 hover:bg-cyan-600/20 hover:text-white flex items-center justify-between gap-2 transition cursor-pointer">
                    <span class="truncate">
                        <span class="font-semibold">${escSvg(pt.contract || '--')}</span>
                        <span class="text-[9.5px] text-slate-400 ml-1">(${escSvg(pt.source_label || '')})</span>
                    </span>
                    <span class="shrink-0 text-[10px] ${actCls}">${fmtPct(actVal)} &rarr;</span>
                </button>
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

function visualizeTradeFromRatchet(rowIdx) {
    if (!latestAnalyzeRatchet || !Array.isArray(latestAnalyzeRatchet.rows)) return;
    const rows = latestAnalyzeRatchet.rows;
    const r = rows.find((item) => Number(item.index) === Number(rowIdx)) || rows[rowIdx];
    if (!r) return;

    const hist = (typeof latestOptionHistory === 'object' && latestOptionHistory) ? latestOptionHistory : {};
    const openList = Array.isArray(hist.open_contracts) ? hist.open_contracts : [];
    const closedList = Array.isArray(hist.closed_contracts) ? hist.closed_contracts : [];

    let matchedKey = null;
    if (r.source_kind === 'open_position' && r.contract) {
        const openHit = openList.find((c) => String(c.contract || '') === String(r.contract));
        if (openHit && openHit.contract) matchedKey = `open:${openHit.contract}`;
    } else if (r.source_kind === 'executed_trade') {
        if (r.trade_id) {
            const tidHit = closedList.find((c) => String(c.trade_id || '') === String(r.trade_id));
            if (tidHit && tidHit.trade_id) matchedKey = `closed:${tidHit.trade_id}`;
        }
        if (!matchedKey && r.contract) {
            const cHits = closedList.filter((c) => String(c.contract || '') === String(r.contract));
            if (cHits.length === 1 && cHits[0].trade_id) {
                matchedKey = `closed:${cHits[0].trade_id}`;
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
                if (bestHit && bestHit.trade_id) matchedKey = `closed:${bestHit.trade_id}`;
            }
        }
    }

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
                <div class="text-xs text-slate-400">Adjust the <strong class="text-slate-200">From / To</strong> date range above, or switch scope via <strong class="text-emerald-300">Actions &blacktriangledown; &rarr; Analyze - ratchet</strong>.</div>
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
                <strong class="text-emerald-300">Scope: ${escSvg(scopeTitle)}</strong>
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
    const clipBadgeHtml = scatterMeta.clippedCount > 0
        ? `<button type="button" onclick="setRatchetZoomMode('full')" class="px-2 py-0.5 rounded bg-amber-500/15 hover:bg-amber-500/25 text-amber-300 border border-amber-500/40 text-[10px] mono transition cursor-pointer" title="Outlier points pinned to border edge — click to view Full range">${scatterMeta.clippedCount} outlier${scatterMeta.clippedCount === 1 ? '' : 's'} &gt; window · Full</button>`
        : '';
    const scatterCardHtml = `
        <div class="rounded-xl bg-slate-950/75 border border-slate-800 p-3.5 space-y-2.5">
            <div class="flex flex-wrap items-center justify-between gap-2">
                <div class="flex flex-wrap items-center gap-2 mono">
                    <span class="text-xs font-bold text-white uppercase tracking-wider">Ratchet Boundary &amp; Data Scatter</span>
                    <span class="text-[10px] px-2 py-0.5 rounded bg-slate-900/90 ${isBaseMode ? 'text-amber-200 border-amber-500/50' : 'text-emerald-200 border-emerald-500/50'} border border-dashed">${escSvg(activeCfg.tiers_str || '--')} &middot; ${isBaseMode ? 'In-Place' : 'What-If'}</span>
                    ${clipBadgeHtml}
                </div>
                <div class="flex flex-wrap items-center gap-1.5">
                    <span class="text-[9.5px] uppercase text-slate-500 mono font-bold">Parms:</span>
                    ${toggleBtn(!isBaseMode, "setRatchetParmsView('optimal')", 'What-If (Optimal)')}
                    ${toggleBtn(isBaseMode, "setRatchetParmsView('baseline')", 'In-Place (Baseline)')}
                    <span class="text-slate-700 mx-0.5">|</span>
                    ${toggleBtn(_ratchetScatterView === 'dd_boundary', "setRatchetScatterView('dd_boundary')", 'DD Boundary (DD% vs Peak)')}
                    ${toggleBtn(_ratchetScatterView === 'pnl_envelope', "setRatchetScatterView('pnl_envelope')", 'P/L Envelope (Peak vs P/L%)')}
                    <span class="text-slate-700 mx-0.5">|</span>
                    <span class="text-[9.5px] uppercase text-slate-500 mono font-bold">Scale:</span>
                    ${toggleBtn(_ratchetZoomMode === 'focus', "setRatchetZoomMode('focus')", 'Focus')}
                    ${toggleBtn(_ratchetZoomMode === 'z25', "setRatchetZoomMode('z25')", '-5%..+25%')}
                    ${toggleBtn(_ratchetZoomMode === 'z50', "setRatchetZoomMode('z50')", '-5%..+50%')}
                    ${toggleBtn(_ratchetZoomMode === 'full', "setRatchetZoomMode('full')", 'Full')}
                    <span class="text-slate-700 mx-0.5">|</span>
                    ${toggleBtn(_ratchetShowCloud, 'toggleRatchetCloud()', _ratchetShowCloud ? 'Minute Cloud: ON' : 'Minute Cloud: OFF')}
                </div>
            </div>
            <div class="flex flex-wrap items-center gap-3 text-[10.5px] mono text-slate-300 px-1">
                <span class="inline-flex items-center gap-1.5"><span class="w-2.5 h-2.5 rotate-45 bg-emerald-500 inline-block"></span>Ratchet Trigger</span>
                <span class="inline-flex items-center gap-1.5"><span class="w-2.5 h-2.5 bg-sky-400 inline-block"></span>Break-Even Lock</span>
                <span class="inline-flex items-center gap-1.5"><span class="w-2.5 h-2.5 rounded-full bg-indigo-400 inline-block"></span>Held Safe</span>
                <span class="inline-flex items-center gap-1.5"><span class="text-amber-400">&#9733;</span>Profit Target</span>
                <span class="inline-flex items-center gap-1.5"><span class="w-2.5 h-2.5 rounded-full bg-rose-400 inline-block"></span>Stop/Loss</span>
                <span class="inline-flex items-center gap-1.5"><span class="text-slate-400">&#9733;</span>Actual Exit</span>
            </div>
            <div id="ratchetScatterHoverReadout" class="px-3 py-1.5 rounded-lg bg-slate-900/90 border border-slate-800 text-[11px] mono text-slate-300 min-h-[28px] flex flex-wrap items-center">
                <span class="text-slate-400">Hover any scatter marker to inspect Peak MFE %, Drawdown %, Triggered Ratchet Tier, and Simulated vs Actual Exit &middot; <strong class="text-slate-300">Right-click</strong> a marker to <strong class="text-slate-200">Visualize Trade</strong>.</span>
            </div>
            <div class="overflow-x-auto">${scatterSvgHtml}</div>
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
    const filteredRows = rows.filter((r) => {
        if (_ratchetSourceFilter === 'all') return true;
        if (_ratchetSourceFilter === 'contract_data') {
            return r.source_kind === 'open_position' || r.source_kind === 'tracked_price_cache' || r.source_kind === 'optionchain_contract';
        }
        return r.source_kind === _ratchetSourceFilter;
    });
    const tableRowsHtml = filteredRows.map((r) => {
        const isExec = r.source_kind === 'executed_trade';
        const out = _getRatchetPointOutcome(r, isBaseMode);
        const deltaComp = isBaseMode
            ? (out.pnlDollars - Number(r.opt_pnl_dollars || 0))
            : r.delta_vs_baseline_dollars;
        return `
            <tr oncontextmenu="onRatchetRowContextMenu(event, ${Number(r.index)})" title="Right-click to Visualize Trade${FINDBEST_ENABLED && isExec ? ' or open Find Best' : ''}" class="border-b border-slate-800/50 hover:bg-slate-900/60 cursor-context-menu">
                <td class="px-3 py-2 font-bold text-white whitespace-nowrap">${escSvg(r.contract)}</td>
                <td class="px-3 py-2 whitespace-nowrap"><span class="px-1.5 py-0.5 rounded bg-slate-900 border border-slate-700 text-slate-300 text-[9.5px]">${escSvg(r.source_label)}</span></td>
                <td class="px-3 py-2 text-right text-emerald-300 whitespace-nowrap">${fmtPct(r.max_mfe_pct)}</td>
                <td class="px-3 py-2 text-right text-amber-300 whitespace-nowrap">-${out.ddPct.toFixed(2)}%</td>
                <td class="px-3 py-2 text-right font-semibold ${valCls(r.actual_pnl_dollars)} whitespace-nowrap">${fmtDol(r.actual_pnl_dollars)} <span class="text-[10px] opacity-80">(${fmtPct(r.actual_pnl_pct)})</span></td>
                <td class="px-3 py-2 text-right font-bold ${valCls(out.pnlDollars)} whitespace-nowrap">${fmtDol(out.pnlDollars)} <span class="text-[10px] opacity-80">(${fmtPct(out.pnlPct)})</span></td>
                <td class="px-3 py-2 text-right font-bold ${valCls(deltaComp)} whitespace-nowrap">${fmtDol(deltaComp)}</td>
                <td class="px-3 py-2 whitespace-nowrap text-slate-300">${escSvg(out.tierLabel || out.triggerKind || '--')}</td>
                ${FINDBEST_ENABLED ? `<td class="px-2.5 py-2 text-right whitespace-nowrap">${isExec ? `<button type="button" onclick="openFindBestFromRatchet(${Number(r.index)})" class="px-2 py-0.5 rounded bg-cyan-500/15 hover:bg-cyan-500/30 text-cyan-300 border border-cyan-500/35 text-[10px] font-semibold mono transition whitespace-nowrap cursor-pointer">Find Best &rarr;</button>` : '<span class="text-slate-600 text-[10px]">--</span>'}</td>` : ''}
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
                <span class="text-[10.5px] font-bold uppercase text-slate-300">Per-Trajectory Ratchet Replay (${filteredRows.length} Shown · ${isBaseMode ? 'In-Place Baseline' : 'What-If Optimal'})</span>
                ${sourceFilterBtns}
            </div>
            <div class="overflow-x-auto max-h-72 overflow-y-auto">
                <table class="w-full text-left border-collapse">
                    <thead class="bg-slate-950/80 text-[9.5px] uppercase text-slate-400 border-b border-slate-800 sticky top-0">
                        <tr>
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
}

function setDailyPnlWindow(winName) {
    _dailyPnlWindow = ['all', 'last10', 'range'].includes(winName) ? winName : 'all';
    renderAnalyzeDailyPnlModal();
}

function setDailyPnlSeriesMode(modeName) {
    _dailyPnlSeriesMode = modeName === 'cumulative' ? 'cumulative' : 'daily';
    renderAnalyzeDailyPnlModal();
}

async function runAnalyzeDailyPnl() {
    if (!ANALYZE_DAY_ENABLED) return;
    if (typeof closeRatchetScatterContextMenu === 'function') closeRatchetScatterContextMenu();
    _analyzeDayMode = 'daily_pnl';
    const titleEl = document.getElementById('analyzeDayModalTitle');
    if (titleEl) titleEl.textContent = 'Analyze \u2013 Daily P/L \u2014 Single-Day Closed Trade P/L Chart';
    const pane = document.getElementById('analyzeDayPane');
    const sub = document.getElementById('analyzeDaySubtitle');
    if (sub) {
        sub.textContent = 'Daily closed-trade P/L progression across recorded US/Eastern trading days (Single Days dataset).';
    }
    _setAnalyzeDayActionsBusy('Loading...');
    if (pane && (!Array.isArray(_analyzeDayLastDates) || _analyzeDayLastDates.length === 0)) {
        pane.innerHTML = '<div class="text-xs text-slate-400 text-center py-14 mono">Loading Single-Day P/L history...</div>';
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
        readout.innerHTML = `
            <strong class="text-white">${escSvg(best.date)}</strong>
            <span class="text-slate-500 mx-1">&middot;</span>
            <span>Trades: <strong class="text-slate-200">${Number(best.trade_count || 0)}</strong></span>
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

    const allDatesDesc = Array.isArray(_analyzeDayLastDates) ? _analyzeDayLastDates : [];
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
        return {
            date: String(item.date || ''),
            trade_count: Number(item.trade_count || 0),
            actual_pnl_dollars: pnl,
            cum_pnl_dollars: runCum,
        };
    });

    const totalTrades = series.reduce((acc, s) => acc + s.trade_count, 0);
    if (badge) {
        const spanText = series.length > 0
            ? (series[0].date === series[series.length - 1].date ? series[0].date : `${series[0].date} \u2192 ${series[series.length - 1].date}`)
            : 'No Single Days';
        badge.textContent = `${spanText} \u00b7 ${series.length} day${series.length === 1 ? '' : 's'} \u00b7 ${totalTrades} trade${totalTrades === 1 ? '' : 's'}`;
    }
    if (sub) {
        sub.textContent = `Analyze \u2013 Daily P/L \u00b7 Closed same-day trade P/L across ${series.length} trading day${series.length === 1 ? '' : 's'} (Single Days dataset).`;
    }

    if (series.length === 0) {
        const resetHint = allDatesDesc.length > 0
            ? '<button type="button" onclick="setDailyPnlWindow(\'all\')" class="mt-2 px-3 py-1 rounded-lg bg-cyan-600/25 hover:bg-cyan-600/40 border border-cyan-400/50 text-cyan-200 text-xs mono cursor-pointer">Show All Single Days (' + allDatesDesc.length + ')</button>'
            : '';
        pane.innerHTML = `
            <div class="rounded-xl bg-slate-950/70 border border-slate-800 p-8 text-center mono space-y-2">
                <div class="text-sm font-bold text-slate-200">No Single-Day Closed Trades Found</div>
                <div class="text-xs text-slate-400">${_dailyPnlWindow === 'range' ? `No single-day closed trades match ${escSvg(fDate)} \u2192 ${escSvg(tDate)}.` : 'No closed same-day trades are currently recorded in option_history.'}</div>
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
                <div class="text-[10px] uppercase text-slate-400 font-bold">Total Single-Day P/L</div>
                <div class="text-2xl font-extrabold mt-1 ${valCls(totalPnl)}">${fmtDol(totalPnl)}</div>
                <div class="text-[11px] mt-0.5 flex items-center justify-between text-slate-400">
                    <span>${totalTrades} closed trade${totalTrades === 1 ? '' : 's'}</span>
                    <span>${greenDays}G / ${redDays}R (${dayWinPct.toFixed(0)}%)</span>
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
    const chartCardHtml = `
        <div class="rounded-xl bg-slate-950/75 border border-slate-800 p-3.5 space-y-2.5">
            <div class="flex flex-wrap items-center justify-between gap-2">
                <div class="flex flex-wrap items-center gap-2 mono">
                    <span class="text-xs font-bold text-white uppercase tracking-wider">Daily Closed-Trade P/L Chart</span>
                    <span class="text-[10px] px-2 py-0.5 rounded bg-slate-900/90 text-amber-200 border border-dashed border-amber-500/50">${series.length} Single Day${series.length === 1 ? '' : 's'}</span>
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

    const tableRowsHtml = series.slice().reverse().map((s) => `
        <tr class="border-b border-slate-800/50 hover:bg-slate-900/60">
            <td class="px-3 py-2 font-bold text-white whitespace-nowrap">${escSvg(s.date)}</td>
            <td class="px-3 py-2 text-right text-slate-300 whitespace-nowrap">${s.trade_count}</td>
            <td class="px-3 py-2 text-right font-bold ${valCls(s.actual_pnl_dollars)} whitespace-nowrap">${fmtDol(s.actual_pnl_dollars)}</td>
            <td class="px-3 py-2 text-right font-semibold ${valCls(s.cum_pnl_dollars)} whitespace-nowrap">${fmtDol(s.cum_pnl_dollars)}</td>
            <td class="px-3 py-2 text-right whitespace-nowrap">
                <div class="inline-flex items-center gap-1.5">
                    <button type="button" onclick="selectAnalyzeDayRange('${escSvg(s.date)}','${escSvg(s.date)}'); runAnalyzeDay('${escSvg(s.date)}','${escSvg(s.date)}');" class="px-2 py-0.5 rounded bg-cyan-500/15 hover:bg-cyan-500/30 text-cyan-300 border border-cyan-500/35 text-[10px] font-semibold mono transition cursor-pointer">Overall &rarr;</button>
                    <button type="button" onclick="selectAnalyzeDayRange('${escSvg(s.date)}','${escSvg(s.date)}'); runAnalyzeRatchet('${escSvg(s.date)}','${escSvg(s.date)}', _analyzeRatchetScope);" class="px-2 py-0.5 rounded bg-emerald-500/15 hover:bg-emerald-500/30 text-emerald-300 border border-emerald-500/35 text-[10px] font-semibold mono transition cursor-pointer">Ratchet &rarr;</button>
                </div>
            </td>
        </tr>
    `).join('');

    const tableHtml = `
        <div class="rounded-xl bg-slate-950/60 border border-slate-800 overflow-hidden mono text-[11px]">
            <div class="px-3.5 py-2.5 bg-slate-950 border-b border-slate-800 flex items-center justify-between gap-2">
                <span class="text-[10.5px] font-bold uppercase text-slate-300">Single-Day Closed Trade P/L Breakdown (${series.length} Days)</span>
                <span class="text-[10px] text-slate-500">Same-day closed US/Eastern trades</span>
            </div>
            <div class="overflow-x-auto max-h-72 overflow-y-auto">
                <table class="w-full text-left border-collapse">
                    <thead class="bg-slate-950/80 text-[9.5px] uppercase text-slate-400 border-b border-slate-800 sticky top-0">
                        <tr>
                            <th class="px-3 py-2">Trading Day</th>
                            <th class="px-3 py-2 text-right">Closed Trades</th>
                            <th class="px-3 py-2 text-right">Daily P/L</th>
                            <th class="px-3 py-2 text-right">Cumulative P/L</th>
                            <th class="px-3 py-2 text-right">Inspect Day</th>
                        </tr>
                    </thead>
                    <tbody>${tableRowsHtml}</tbody>
                </table>
            </div>
        </div>
    `;

    pane.innerHTML = kpiHtml + chartCardHtml + tableHtml;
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
        pane.innerHTML = `<div class="text-xs text-slate-400 text-center py-12 mono">Scanning saved BUY option chains, linking trades &amp; fetching 1m option bars...</div>`;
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
                    `<span class="doc-mermaid-status text-[10px] mono text-slate-500">rendering diagram...</span></div>` +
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
        pane.innerHTML = `<div class="text-xs text-slate-400 text-center py-12 mono">Loading ${_docEsc(docId)}...</div>`;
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
        if (sub) sub.textContent = `Server docs directory: ${_docsRootPath}`;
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
    try {
        const res = await fetch('/api/docs', { cache: 'no-store' });
        const data = await res.json();
        if (!res.ok || data.status !== 'ok') {
            throw new Error(data.message || `HTTP ${res.status}`);
        }
        _docsFilesList = Array.isArray(data.files) ? data.files : [];
        _docsRootPath = data.docs_root || '';
        const sub = document.getElementById('docsRootSubtitle');
        if (sub) sub.textContent = `Server docs directory: ${_docsRootPath || '(not found)'}`;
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
        const ratchetScopeModal = document.getElementById('analyzeRatchetScopeModal');
        if (ratchetScopeModal && !ratchetScopeModal.classList.contains('hidden')) {
            closeAnalyzeRatchetScopeModal();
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

