// JBOA-RSI Operational Dashboard — Kinematics Crossover & Option History SVG Charts
// Loaded 2nd after app.js.

window._cxHoverIdx = null;
window._cxChartState = null;
window._cxWindowBars = 20;
window._cxPanOffset = 0;
window._cxAnchorTs = null;
window._cxHistoryCache = {};
window._cxHistoryInFlight = {};
window._cxDragState = { active: false, startX: 0, lastX: 0, accumPx: 0, moved: false };
window._cxRangeDragging = false;
window._cxActiveRenderParams = null;

window._optPanState = {
    windowBars: 60, // 20 | 60 | 120 | 240 | 390 | 0 (All)
    panOffset: 0,
    anchorTs: null,
    dragState: { active: false, startX: 0, lastX: 0, accumPx: 0 },
    rangeDragging: false,
    activeContractKey: null,
    hoverIdx: null,
};
window._optChartState = null;
window._optActiveRenderParams = null;

function formatMinuteTick(point, idx) {
    const raw = point && (point.timestamp || point.minute);
    if (!raw) return `t${idx}`;
    const formatted = fmtTzClock(raw, { hour: '2-digit', minute: '2-digit' });
    if (formatted && formatted !== '--' && formatted !== String(raw)) {
        return formatted;
    }
    const m = String(raw).match(/(\d{2}:\d{2})/);
    return m ? m[1] : `t${idx}`;
}

function escSvg(str) {
    return String(str ?? '')
        .replace(/&/g, '&amp;')
        .replace(/</g, '&lt;')
        .replace(/>/g, '&gt;')
        .replace(/"/g, '&quot;');
}

function svgStarPoints(cx, cy, outerR = 6.5, innerR = 2.8) {
    const pts = [];
    for (let i = 0; i < 10; i++) {
        const r = i % 2 === 0 ? outerR : innerR;
        const angle = (-Math.PI / 2) + (i * Math.PI / 5);
        pts.push(`${(cx + r * Math.cos(angle)).toFixed(1)},${(cy + r * Math.sin(angle)).toFixed(1)}`);
    }
    return pts.join(' ');
}

function applyCxHover(idx) {
    const st = window._cxChartState;
    const grp = document.getElementById('cxHoverGroup');
    const hud = document.getElementById('cxHoverHud');
    if (!st || !Array.isArray(st.cols) || st.cols.length === 0) return;

    if (idx === null || idx === undefined || idx < 0 || idx >= st.cols.length) {
        if (grp) grp.style.display = 'none';
        if (hud) {
            const lastCol = st.cols[Math.min(st.cols.length - 1, Math.max(0, st.n - 1))];
            const isHist = (window._cxPanOffset || 0) > 0;
            const hint = st.canPan
                ? `Hover to inspect · Grab &amp; slide chart to view history (${escSvg(displayTzAbbr)})`
                : `Flyover cursor over chart to inspect values (${escSvg(displayTzAbbr)})`;
            const isLiveEdge = Boolean(!isHist && lastCol && lastCol.isLiveTick);
            const edgeLbl = isHist ? 'Window End' : (isLiveEdge ? 'Live Tick' : 'Latest');
            const edgeClock = (isLiveEdge && lastCol && lastCol.tickClock) ? lastCol.tickClock : (lastCol ? lastCol.tick : '');
            const edgeDatePrefix = (lastCol && lastCol.dateLabel && lastCol.dateLabel !== '--') ? `${lastCol.dateLabel}, ` : '';
            const lastR30Part = lastCol
                ? ` · 30D=${lastCol.rsi30 !== null ? lastCol.rsi30.toFixed(1) : '--'}`
                : '';
            hud.innerHTML = `<span class="text-slate-400">${hint}</span>`
                + (lastCol ? `<span class="text-slate-300">${edgeLbl} <strong class="${isLiveEdge ? 'text-cyan-300' : 'text-white'}">${escSvg(edgeDatePrefix + edgeClock)} ${escSvg(displayTzAbbr)}</strong> · P=${fmtPrice(lastCol.close)} · RSI=${lastCol.rsi !== null ? lastCol.rsi.toFixed(1) : '--'}${lastR30Part}</span>` : '');
        }
        return;
    }

    const col = st.cols[idx];
    if (!col) return;
    const x = col.x;
    const W = st.W || 640;

    if (grp) {
        grp.style.display = 'inline';
        const lineEl = document.getElementById('cxHoverLine');
        if (lineEl) {
            lineEl.setAttribute('x1', x.toFixed(1));
            lineEl.setAttribute('x2', x.toFixed(1));
        }
        const tBg = document.getElementById('cxHoverTimeBg');
        const tTxt = document.getElementById('cxHoverTimeText');
        const lbl = col.isProj ? '+1m' : `${col.shortDate ? col.shortDate + ' ' : ''}${col.tick}`;
        const pillW = Math.max(38, lbl.length * 5.6 + 10);
        const pillX = Math.max(2, Math.min(W - pillW - 2, x - pillW / 2));
        if (tBg) {
            tBg.setAttribute('x', pillX.toFixed(1));
            tBg.setAttribute('width', pillW.toFixed(1));
        }
        if (tTxt) {
            tTxt.setAttribute('x', (pillX + pillW / 2).toFixed(1));
            tTxt.textContent = lbl;
        }

        const setDot = (id, yVal) => {
            const el = document.getElementById(id);
            if (!el) return;
            if (yVal === null || yVal === undefined || Number.isNaN(yVal)) {
                el.style.display = 'none';
            } else {
                el.style.display = 'inline';
                el.setAttribute('cx', x.toFixed(1));
                el.setAttribute('cy', yVal.toFixed(1));
            }
        };
        setDot('cxDotClose', col.yClose);
        setDot('cxDotSmooth', col.ySmooth);
        setDot('cxDotVel', col.yVel);
        setDot('cxDotAcc', col.yAcc);
        setDot('cxDotRsi', col.yRsi);

        // Inline SVG panel value badges aligned at Price / v-a / RSI heights
        const setBadge = (bgId, txtId, anchorY, textStr, strokeCol) => {
            const bg = document.getElementById(bgId);
            const tx = document.getElementById(txtId);
            if (!bg || !tx) return;
            if (!textStr) {
                bg.style.display = 'none';
                tx.style.display = 'none';
                return;
            }
            bg.style.display = 'inline';
            tx.style.display = 'inline';
            const boxW = Math.max(58, textStr.length * 5.1 + 10);
            const placeLeft = x > (W * 0.64);
            const bx = placeLeft ? Math.max(4, x - boxW - 6) : Math.min(W - boxW - 4, x + 6);
            bg.setAttribute('x', bx.toFixed(1));
            bg.setAttribute('y', anchorY.toFixed(1));
            bg.setAttribute('width', boxW.toFixed(1));
            bg.setAttribute('stroke', strokeCol || '#475569');
            tx.setAttribute('x', (bx + 5).toFixed(1));
            tx.setAttribute('y', (anchorY + 10.5).toFixed(1));
            tx.textContent = textStr;
        };

        const pLbl = col.isProj
            ? `P̂ ${fmtPrice(col.close)}`
            : `P ${fmtPrice(col.close)}${col.smooth !== null ? ' · S ' + fmtPrice(col.smooth) : ''}`;
        const vaLbl = col.isProj
            ? ''
            : `v ${fmtNum(col.vel, 2, '+')} · a ${fmtNum(col.acc, 2, '+')}`;
        const rsiLbl = col.rsi !== null
            ? `RSI ${col.rsi.toFixed(1)}${col.rsi30 !== null ? ' · 30D ' + col.rsi30.toFixed(1) : ''}`
            : (col.rsi30 !== null ? `30D ${col.rsi30.toFixed(1)}` : '');

        setBadge('cxTagPriceBg', 'cxTagPriceTxt', 11, pLbl, col.isProj ? '#22d3ee' : '#94a3b8');
        setBadge('cxTagVaBg', 'cxTagVaTxt', 81, vaLbl, '#38bdf8');
        setBadge('cxTagRsiBg', 'cxTagRsiTxt', 160, rsiLbl, '#c084fc');
    }

    if (hud) {
        const hoverDatePrefix = (!col.isProj && col.dateLabel && col.dateLabel !== '--') ? `${col.dateLabel}, ` : '';
        const hoverClock = (!col.isProj && col.isLiveTick && col.tickClock) ? col.tickClock : col.tick;
        const timeBadge = col.isProj
            ? `<span class="text-indigo-300 font-bold">+1m Projection</span>`
            : `<span class="${col.isLiveTick ? 'text-cyan-300' : 'text-white'} font-bold">${escSvg(hoverDatePrefix + hoverClock)} ${escSvg(displayTzAbbr)}</span>`;
        const closePart = col.isProj
            ? `<span>P̂: <strong class="text-indigo-300">${fmtPrice(col.close)}</strong></span>`
            : `<span>Close: <strong class="text-slate-100">${fmtPrice(col.close)}</strong></span>`;
        const smoothPart = (!col.isProj && col.smooth !== null)
            ? `<span>Smooth: <strong class="text-indigo-300">${fmtPrice(col.smooth)}</strong></span>`
            : '';
        const vaPart = !col.isProj
            ? `<span>v: <strong class="text-sky-300">${fmtNum(col.vel, 3, '+')}</strong></span><span>a: <strong class="text-orange-300">${fmtNum(col.acc, 3, '+')}</strong></span>`
            : '';
        const rsiPart = col.rsi !== null
            ? `<span>RSI: <strong class="text-purple-300">${col.rsi.toFixed(1)}</strong></span>`
            : '';
        const rsi30Part = col.rsi30 !== null
            ? `<span>30D RSI: <strong class="${_rsi30ColorClass(col.rsi30)}">${col.rsi30.toFixed(1)}</strong></span>`
            : '';
        const sigPart = col.crossover && col.crossover !== 'none'
            ? `<span class="text-amber-300 font-semibold">[${escSvg(col.crossover.replace('_', ' '))}]</span>`
            : '';
        const buyPart = col.buyNote
            ? `<span class="text-rose-400 font-semibold">&#9733; BUY: ${escSvg(col.buyNote)}</span>`
            : '';
        const sellPart = col.sellNote
            ? `<span class="text-amber-300 font-semibold">&#9733; SELL: ${escSvg(col.sellNote)}</span>`
            : '';
        const cancelPart = col.cancelNote
            ? `<span class="text-red-400 font-semibold">&#8856; CANCELED: ${escSvg(col.cancelNote)}</span>`
            : '';
        hud.innerHTML = `<div class="flex flex-wrap items-center gap-x-3 gap-y-0.5">${timeBadge}${closePart}${smoothPart}${vaPart}${rsiPart}${rsi30Part}${sigPart}${buyPart}${sellPart}${cancelPart}</div>`;
    }
}

function onCxChartMouseMove(ev) {
    if (window._cxDragState && window._cxDragState.active) return;
    const st = window._cxChartState;
    const svg = document.getElementById('cxCrossoverSvg');
    if (!st || !svg || !Array.isArray(st.cols) || st.cols.length === 0) return;
    const rect = svg.getBoundingClientRect();
    if (!rect || rect.width <= 0) return;
    const svgX = ((ev.clientX - rect.left) / rect.width) * (st.W || 640);
    let bestIdx = 0;
    let bestDist = Infinity;
    for (let i = 0; i < st.cols.length; i++) {
        const d = Math.abs(st.cols[i].x - svgX);
        if (d < bestDist) {
            bestDist = d;
            bestIdx = i;
        }
    }
    window._cxHoverIdx = bestIdx;
    applyCxHover(bestIdx);
}

function onCxChartMouseLeave() {
    if (window._cxDragState && window._cxDragState.active) return;
    window._cxHoverIdx = null;
    applyCxHover(null);
}

function _mergeCxHistorySeries(deepPoints, liveWindow) {
    const byKey = new Map();
    const allowLiveTick = window._trackerUpdateCadence === '5s';
    const addList = (arr) => {
        if (!Array.isArray(arr)) return;
        for (const pt of arr) {
            if (!pt || !pt.timestamp) continue;
            if (!allowLiveTick && pt.is_live_tick) continue;
            const k = String(pt.timestamp);
            const prev = byKey.get(k);
            if (!prev) {
                byKey.set(k, pt);
                continue;
            }
            const prevIsLive = Boolean(prev.is_live_tick);
            const nextIsLive = Boolean(pt.is_live_tick);
            if (prevIsLive && !nextIsLive) {
                byKey.set(k, pt);
                continue;
            }
            if (!prevIsLive && nextIsLive) {
                continue;
            }
            const prevTickMs = Date.parse(prev.tick_time_utc || prev.timestamp || '') || 0;
            const nextTickMs = Date.parse(pt.tick_time_utc || pt.timestamp || '') || 0;
            if (nextTickMs >= prevTickMs) {
                byKey.set(k, pt);
            }
        }
    };
    addList(deepPoints);
    addList(liveWindow);
    const merged = Array.from(byKey.values());
    merged.sort((a, b) => Date.parse(a.timestamp) - Date.parse(b.timestamp));
    const maxKeep = Math.max(60, Number((latestData && latestData.history_max_bars) || 2400));
    if (merged.length > maxKeep) {
        return merged.slice(merged.length - maxKeep);
    }
    return merged;
}

function _mergeCxTradeEvents(cachedEvents, liveEvents) {
    const out = [];
    const seenOid = new Map();
    const addEv = (ev) => {
        if (!ev || ev.dry_run) return;
        const oid = ev.order_id ? String(ev.order_id).trim() : null;
        const execIso = String(ev.canceled_at_utc || ev.executed_at_utc || ev.minute_utc || '');
        const ms = Date.parse(execIso);
        if (Number.isNaN(ms)) return;
        const con = ev.contract ? String(ev.contract).trim().toUpperCase() : null;
        if (oid && seenOid.has(oid)) {
            const idx = seenOid.get(oid);
            out[idx] = { ...out[idx], ...ev };
            return;
        }
        const matchIdx = out.findIndex(cur => {
            const curOid = cur.order_id ? String(cur.order_id).trim() : null;
            if (oid && curOid && oid !== curOid) return false;
            const curCon = cur.contract ? String(cur.contract).trim().toUpperCase() : null;
            if (con && curCon && con !== curCon) return false;
            const curMs = Date.parse(String(cur.canceled_at_utc || cur.executed_at_utc || cur.minute_utc || ''));
            return !Number.isNaN(curMs) && Math.abs(ms - curMs) <= 90000;
        });
        if (matchIdx >= 0) {
            out[matchIdx] = { ...out[matchIdx], ...ev };
            if (oid) seenOid.set(oid, matchIdx);
        } else {
            const idx = out.length;
            out.push({ ...ev });
            if (oid) seenOid.set(oid, idx);
        }
    };
    (Array.isArray(cachedEvents) ? cachedEvents : []).forEach(addEv);
    (Array.isArray(liveEvents) ? liveEvents : []).forEach(addEv);
    out.sort((a, b) => Date.parse(a.canceled_at_utc || a.executed_at_utc || a.minute_utc || 0) - Date.parse(b.canceled_at_utc || b.executed_at_utc || b.minute_utc || 0));
    return out;
}

async function ensureDeepHistoryForSymbol(sym, totalHint = 0, forceRefresh = false) {
    if (!sym) return;
    const is5s = window._trackerUpdateCadence === '5s';
    const cache = window._cxHistoryCache[sym];
    const nowMs = Date.now();
    const cachedLen = cache && Array.isArray(cache.points) ? cache.points.length : 0;
    const needsInitial = !cache;
    const needsCatchup = totalHint > cachedLen + 1;
    const staleMs = is5s ? 4500 : 30000;
    const isStale = cache && ((nowMs - (cache.fetchedAtMs || 0) >= staleMs) || Boolean(cache.is5s) !== is5s);
    if (!forceRefresh && !needsInitial && !needsCatchup && !isStale) return;
    if (window._cxHistoryInFlight[sym]) return;

    window._cxHistoryInFlight[sym] = true;
    try {
        const maxLimit = Math.max(60, Number((latestData && latestData.history_max_bars) || 2400));
        const liveParam = is5s ? '&include_live_ticks=1' : '';
        const res = await fetch(`/api/kinematics/history?symbol=${encodeURIComponent(sym)}&limit=${maxLimit}${liveParam}&_ts=${Date.now()}`, { cache: 'no-store' });
        if (!res || !res.ok) return;
        const data = await res.json();
        if (!data || data.status !== 'ok') return;
        window._cxHistoryCache[sym] = {
            points: Array.isArray(data.history) ? data.history : [],
            buyEvents: Array.isArray(data.buy_events) ? data.buy_events : [],
            sellEvents: Array.isArray(data.sell_events) ? data.sell_events : [],
            cancelEvents: Array.isArray(data.cancel_events) ? data.cancel_events : [],
            totalBars: Number(data.total_bars || 0),
            provider: data.provider || null,
            is5s,
            fetchedAtMs: Date.now(),
        };
        if (selectedSymbol === sym && !window._cxDragState.active && !window._cxRangeDragging) {
            renderSymbolDeepDive();
        }
    } catch (_) {
        // ignore transient network errors; 2.5s snapshot still renders
    } finally {
        delete window._cxHistoryInFlight[sym];
    }
}

function _fmtCxRangeStamp(pt) {
    if (!pt || !pt.timestamp) return '--';
    const d = new Date(pt.timestamp);
    if (Number.isNaN(d.getTime())) return formatMinuteTick(pt, 0);
    try {
        if (displayTzIana) {
            return new Intl.DateTimeFormat('en-US', {
                timeZone: displayTzIana,
                month: 'short',
                day: 'numeric',
                year: 'numeric',
                hour: '2-digit',
                minute: '2-digit',
                hour12: false,
            }).format(d);
        }
    } catch (_) {}
    return formatMinuteTick(pt, 0);
}

function _updateCxToolbarControls(totalBars, visibleCount, maxOffset, offsetFromRight, startPt, endPt) {
    document.querySelectorAll('.cx-win-btn').forEach(btn => {
        const w = Number(btn.getAttribute('data-cx-win'));
        if (w === window._cxWindowBars) {
            btn.className = 'cx-win-btn px-1.5 py-0.5 rounded bg-indigo-600 text-white font-semibold transition';
        } else {
            btn.className = 'cx-win-btn px-1.5 py-0.5 rounded text-slate-400 hover:text-white transition';
        }
    });

    const modeBadge = document.getElementById('cxModeBadge');
    if (modeBadge) {
        const is5s = window._trackerUpdateCadence === '5s';
        if (offsetFromRight > 0) {
            modeBadge.innerHTML = `<span class="w-1.5 h-1.5 rounded-full bg-amber-400 shrink-0"></span><span>HISTORY -${offsetFromRight}m</span>`;
            modeBadge.className = 'inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full text-[10px] mono font-semibold border whitespace-nowrap bg-amber-500/15 text-amber-300 border-amber-500/40';
        } else if (is5s) {
            modeBadge.innerHTML = '<span class="w-1.5 h-1.5 rounded-full bg-cyan-400 animate-pulse shrink-0"></span><span>LIVE · 5s</span>';
            modeBadge.className = 'inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full text-[10px] mono font-semibold border whitespace-nowrap bg-cyan-500/15 text-cyan-300 border-cyan-500/40';
        } else {
            modeBadge.innerHTML = '<span class="w-1.5 h-1.5 rounded-full bg-emerald-400 shrink-0"></span><span>LIVE</span>';
            modeBadge.className = 'inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full text-[10px] mono font-semibold border whitespace-nowrap bg-emerald-500/15 text-emerald-300 border-emerald-500/40';
        }
    }

    const bar = document.getElementById('cxTimelineBar');
    if (!bar) return;
    if (totalBars < 2) {
        bar.classList.add('hidden');
        return;
    }
    bar.classList.remove('hidden');

    const dateBadge = document.getElementById('cxActiveDateBadge');
    if (dateBadge) {
        const sIso = startPt && (startPt.timestamp || startPt.minute_utc);
        const eIso = endPt && (endPt.timestamp || endPt.minute_utc);
        dateBadge.textContent = fmtDateRangeSpan(sIso, eIso);
    }

    const rangeEl = document.getElementById('cxPanRange');
    if (rangeEl) {
        rangeEl.max = String(maxOffset);
        // Slider value: 0 (left) = oldest, maxOffset (right) = Live
        const sliderVal = Math.max(0, maxOffset - offsetFromRight);
        if (!window._cxRangeDragging) {
            rangeEl.value = String(sliderVal);
        }
        rangeEl.disabled = maxOffset <= 0;
    }

    const btnOldest = document.getElementById('btnCxOldest');
    const btnBack = document.getElementById('btnCxBack');
    const btnFwd = document.getElementById('btnCxForward');
    const btnLive = document.getElementById('btnCxLive');
    if (btnOldest) btnOldest.disabled = offsetFromRight >= maxOffset;
    if (btnBack) btnBack.disabled = offsetFromRight >= maxOffset;
    if (btnFwd) btnFwd.disabled = offsetFromRight <= 0;
    if (btnLive) {
        if (offsetFromRight > 0) {
            btnLive.className = 'px-2 py-0.5 rounded bg-cyan-500/15 hover:bg-cyan-500/30 text-cyan-300 border border-cyan-500/35 text-[10px] font-semibold mono transition whitespace-nowrap cursor-pointer';
            btnLive.disabled = false;
        } else {
            btnLive.className = 'px-2 py-0.5 rounded text-[10px] font-semibold mono transition whitespace-nowrap border bg-slate-900 text-emerald-400 border-emerald-500/30 opacity-75 cursor-default';
            btnLive.disabled = true;
        }
    }

    const summaryEl = document.getElementById('cxRangeSummary');
    if (summaryEl) {
        const sIso = startPt && (startPt.timestamp || startPt.minute_utc);
        const eIso = endPt && (endPt.timestamp || endPt.minute_utc);
        const sameDay = sIso && eIso && _localDateKey(sIso) === _localDateKey(eIso);
        if (sameDay) {
            const dStr = fmtDateWithYear(sIso);
            summaryEl.textContent = `${dStr} · ${fmtClockShort(sIso)}–${fmtClockShort(eIso)} ${displayTzAbbr} · ${visibleCount}/${totalBars}m`
                + (offsetFromRight > 0 ? ` · -${offsetFromRight}m` : '');
        } else {
            const startTxt = _fmtCxRangeStamp(startPt);
            const endTxt = _fmtCxRangeStamp(endPt);
            summaryEl.textContent = `${startTxt} – ${endTxt} ${displayTzAbbr} · ${visibleCount}/${totalBars}m`
                + (offsetFromRight > 0 ? ` · -${offsetFromRight}m` : '');
        }
    }
}

function _rerenderActiveCxChart() {
    const p = window._cxActiveRenderParams;
    if (!p || !p.container) return;
    renderCrossoverChart(p.container, p.allPoints, p.projectedNext, p.buyEvents, p.sellEvents, true, p.cancelEvents);
}

function setCxWindowBars(bars) {
    const nextWin = Math.max(10, Math.min(600, Number(bars) || 20));
    if (window._cxWindowBars === nextWin) return;
    window._cxWindowBars = nextWin;
    window._cxHoverIdx = null;
    _rerenderActiveCxChart();
}

function stepCxPan(dir) {
    const p = window._cxActiveRenderParams;
    if (!p || !Array.isArray(p.allPoints)) return;
    const total = p.allPoints.length;
    const winSize = Math.min(total, Math.max(2, window._cxWindowBars));
    const maxOffset = Math.max(0, total - winSize);
    const step = Math.max(1, Math.round(winSize / 2));
    if (dir === 'oldest') {
        window._cxPanOffset = maxOffset;
    } else if (dir === 'back') {
        window._cxPanOffset = Math.min(maxOffset, (window._cxPanOffset || 0) + step);
    } else if (dir === 'forward') {
        window._cxPanOffset = Math.max(0, (window._cxPanOffset || 0) - step);
    }
    window._cxHoverIdx = null;
    _rerenderActiveCxChart();
}

function snapCxToLive() {
    window._cxPanOffset = 0;
    window._cxAnchorTs = null;
    window._cxHoverIdx = null;
    _rerenderActiveCxChart();
}

(function initCxPanListeners() {
    const rangeEl = document.getElementById('cxPanRange');
    if (rangeEl) {
        rangeEl.addEventListener('pointerdown', () => { window._cxRangeDragging = true; });
        rangeEl.addEventListener('input', () => {
            const maxOff = Number(rangeEl.max) || 0;
            const sliderVal = Number(rangeEl.value) || 0;
            window._cxPanOffset = Math.max(0, Math.min(maxOff, maxOff - sliderVal));
            window._cxHoverIdx = null;
            _rerenderActiveCxChart();
        });
        const endRangeDrag = () => { window._cxRangeDragging = false; };
        rangeEl.addEventListener('pointerup', endRangeDrag);
        rangeEl.addEventListener('change', endRangeDrag);
    }

    window.addEventListener('pointermove', (ev) => {
        const ds = window._cxDragState;
        if (!ds || !ds.active) return;
        const st = window._cxChartState;
        const svg = document.getElementById('cxCrossoverSvg');
        if (!st || !svg) return;
        const dx = ev.clientX - ds.lastX;
        ds.lastX = ev.clientX;
        if (Math.abs(ev.clientX - ds.startX) > 3) ds.moved = true;
        ds.accumPx += dx;

        const rect = svg.getBoundingClientRect();
        const plotPxW = rect && rect.width > 0 ? rect.width * ((st.plotW || 570) / (st.W || 640)) : 500;
        const pxPerBar = Math.max(2, plotPxW / Math.max(1, (st.n || 20) - 1));
        const barShift = Math.trunc(ds.accumPx / pxPerBar);
        if (barShift !== 0) {
            ds.accumPx -= barShift * pxPerBar;
            const p = window._cxActiveRenderParams;
            const total = p && Array.isArray(p.allPoints) ? p.allPoints.length : (st.n || 0);
            const winSize = Math.min(total, Math.max(2, window._cxWindowBars));
            const maxOff = Math.max(0, total - winSize);
            const nextOff = Math.max(0, Math.min(maxOff, (window._cxPanOffset || 0) + barShift));
            if (nextOff !== window._cxPanOffset) {
                window._cxPanOffset = nextOff;
                window._cxHoverIdx = null;
                _rerenderActiveCxChart();
            }
        }
    });

    const finishDrag = () => {
        const ds = window._cxDragState;
        if (!ds || !ds.active) return;
        ds.active = false;
        const overlay = document.getElementById('cxHoverOverlay');
        if (overlay) {
            overlay.style.cursor = (window._cxChartState && window._cxChartState.canPan) ? 'grab' : 'crosshair';
        }
    };
    window.addEventListener('pointerup', finishDrag);
    window.addEventListener('pointercancel', finishDrag);
})();

function renderCrossoverChart(container, allPoints, projectedNext, buyEvents = [], sellEvents = [], fromInteraction = false, cancelEvents = []) {
    if (!container) return;
    window._cxActiveRenderParams = { container, allPoints, projectedNext, buyEvents, sellEvents, cancelEvents };
    if (!fromInteraction && ((window._cxDragState && window._cxDragState.active) || window._cxRangeDragging)) {
        return;
    }
    if (!allPoints || allPoints.length < 2) {
        window._cxChartState = null;
        _updateCxToolbarControls(0, 0, 0, 0, null, null);
        container.innerHTML = '<div class="text-xs text-slate-500 py-8 text-center">Need at least 2 closed minute bars to draw synchronized Price / Velocity / Acceleration / RSI panels.</div>';
        return;
    }

    const total = allPoints.length;
    const winSize = Math.min(total, Math.max(2, window._cxWindowBars || 20));
    const maxOffset = Math.max(0, total - winSize);

    // Preserve viewed historical slice across live 2.5s polls when panned back
    if (!fromInteraction && window._cxPanOffset > 0 && window._cxAnchorTs) {
        const anchorIdx = allPoints.findIndex(pt => pt && pt.timestamp === window._cxAnchorTs);
        if (anchorIdx >= 0) {
            window._cxPanOffset = Math.max(0, (total - 1) - anchorIdx);
        }
    }
    window._cxPanOffset = Math.max(0, Math.min(maxOffset, window._cxPanOffset || 0));
    const offset = window._cxPanOffset;
    const endIdx = total - offset;
    const startIdx = Math.max(0, endIdx - winSize);
    const points = allPoints.slice(startIdx, endIdx);
    const effProjectedNext = offset === 0 ? projectedNext : null;
    if (offset > 0) {
        window._cxAnchorTs = points[points.length - 1]?.timestamp || null;
    } else {
        window._cxAnchorTs = null;
    }

    _updateCxToolbarControls(total, points.length, maxOffset, offset, points[0], points[points.length - 1]);

    const W = 640, padL = 44, padR = 26;
    const plotW = W - padL - padR;
    const n = points.length;
    const xAt = (i) => padL + (i / Math.max(1, n)) * plotW;

    const prices = points.map(p => safeNum(p.close)).filter(v => v !== null);
    const smooths = points.map(p => safeNum(p.smoothed_close)).filter(v => v !== null);
    const allP = [...prices, ...smooths];
    if (effProjectedNext !== null) allP.push(effProjectedNext);
    const minP = Math.min(...allP), maxP = Math.max(...allP);
    const spanP = Math.max(0.01, maxP - minP);
    const yP = (val) => 12 + (1 - (val - minP) / spanP) * 52;

    const vels = points.map(p => safeNum(p.smoothed_velocity ?? p.price_velocity) ?? 0);
    const accs = points.map(p => safeNum(p.smoothed_acceleration ?? p.price_acceleration) ?? 0);
    const maxVA = Math.max(0.05, ...vels.map(Math.abs), ...accs.map(Math.abs));
    const yVA = (val) => 112 - (val / maxVA) * 28;

    const yR = (val) => 162 + (1 - Math.min(100, Math.max(0, val)) / 100) * 48;

    const poly = (vals, yFn, idxOffset = 0) => vals.map((v, i) => v === null ? null : `${xAt(i + idxOffset).toFixed(1)},${yFn(v).toFixed(1)}`).filter(Boolean).join(' ');

    const closePts = poly(points.map(p => safeNum(p.close)), yP);
    const smoothPts = poly(points.map(p => safeNum(p.smoothed_close)), yP);
    const velPts = poly(vels, yVA);
    const accPts = poly(accs, yVA);
    const rsiCoords = points.map((p, i) => {
        const rv = safeNum(p.rsi);
        return rv === null ? null : { x: xAt(i), y: yR(rv), v: rv };
    }).filter(Boolean);
    const rsiPts = rsiCoords.map(c => `${c.x.toFixed(1)},${c.y.toFixed(1)}`).join(' ');

    const lastX = xAt(n - 1);
    const lastY = yP(points[n - 1].close);
    const nextX = xAt(n);
    const nextY = effProjectedNext !== null ? yP(effProjectedNext) : lastY;

    // Adaptive vertical time gridlines + legible axis ticks + date markers across 20m..390m viewports
    const labelStep = n <= 8 ? 1 : (n <= 24 ? 4 : (n <= 90 ? 15 : 30));
    const gridInterval = n <= 30 ? 1 : (n <= 90 ? 5 : (n <= 240 ? 15 : 30));
    let minuteGrid = '';
    let lastLabelX = -999;
    let lastDateMarkerX = padL + 14;
    let hasRolloverLabel = false;
    const latestBarX = xAt(n - 1);
    const firstWindowTs = points[0]?.timestamp || points[0]?.minute_utc || '';
    let prevDayKey = _localDateKey(firstWindowTs);

    for (let i = 0; i < n; i++) {
        const xNum = xAt(i);
        const x = xNum.toFixed(1);
        const ptTs = points[i]?.timestamp || points[i]?.minute_utc || '';
        const curDayKey = _localDateKey(ptTs);
        const tickStr = formatMinuteTick(points[i], i);
        const minNum = parseInt((tickStr.split(':')[1] || ''), 10);
        const isMajor5m = !Number.isNaN(minNum) && minNum % 5 === 0;
        const isMajor15m = !Number.isNaN(minNum) && minNum % 15 === 0;
        const isMajor30m = !Number.isNaN(minNum) && minNum % 30 === 0;
        const isLatest = i === n - 1;
        const isDayRollover = i > 0 && curDayKey && prevDayKey && curDayKey !== prevDayKey;
        if (curDayKey) prevDayKey = curDayKey;

        const showGridLine = i === 0 || isLatest || isDayRollover || (gridInterval === 1)
            || (gridInterval === 5 && isMajor5m)
            || (gridInterval === 15 && isMajor15m)
            || (gridInterval === 30 && isMajor30m);

        if (showGridLine) {
            const isMajor = isDayRollover || (gridInterval === 1 ? isMajor5m : (gridInterval <= 15 ? isMajor15m : isMajor30m));
            const strokeColor = isDayRollover ? '#38bdf8' : (isMajor ? '#64748b' : '#475569');
            const strokeOpacity = isDayRollover ? '0.60' : (isMajor ? '0.75' : '0.45');
            const dash = isDayRollover ? '4,2' : (isMajor ? '3,2' : '2,3');
            minuteGrid += `<line x1="${x}" y1="10" x2="${x}" y2="212" stroke="${strokeColor}" stroke-opacity="${strokeOpacity}" stroke-dasharray="${dash}" stroke-width="1"><title>Bar ${tickStr} ${escSvg(displayTzAbbr)}</title></line>`;
        }

        if (isDayRollover && xNum > lastDateMarkerX && (W - padR - xNum) > 22) {
            minuteGrid += `<text x="${x}" y="239" text-anchor="middle" fill="#7dd3fc" font-size="8.2" font-weight="bold" font-family="monospace">${escSvg(fmtShortDateOnly(ptTs))}</text>`;
            lastDateMarkerX = xNum + 58;
            hasRolloverLabel = true;
        }

        const fitsSpacing = (xNum - lastLabelX >= 42) && (isLatest || (latestBarX - xNum >= 42));
        const isCandidate = i === 0 || (n <= 30 ? isMajor5m : (n <= 90 ? isMajor15m : isMajor30m)) || (i % labelStep === 0) || isLatest;
        if (isCandidate && fitsSpacing) {
            const textColor = isLatest ? '#cbd5e1' : '#94a3b8';
            minuteGrid += `<text x="${x}" y="224" text-anchor="middle" fill="${textColor}" font-size="8.5" font-family="monospace">${tickStr}</text>`;
            lastLabelX = xNum;
        }
    }
    if (effProjectedNext !== null) {
        const px = xAt(n).toFixed(1);
        minuteGrid += `<line x1="${px}" y1="10" x2="${px}" y2="212" stroke="#22d3ee" stroke-opacity="0.45" stroke-dasharray="2,3" stroke-width="1" />`;
        minuteGrid += `<text x="${px}" y="224" text-anchor="middle" fill="#22d3ee" fill-opacity="0.90" font-size="8.5" font-family="monospace">+1m</text>`;
    }
    const H = hasRolloverLabel ? 246 : 232;

    const crossMarkers = points.map((p, i) => {
        if (p.crossover_signal === 'leading_bearish' || p.crossover_signal === 'leading_bullish') {
            return `<circle cx="${xAt(i).toFixed(1)}" cy="${yVA(accs[i]).toFixed(1)}" r="${n > 90 ? 2.5 : 3.5}" fill="#fb923c" stroke="#0f172a" stroke-width="0.9"><title>Leading Signal (${p.crossover_signal})</title></circle>`;
        }
        if (p.crossover_signal === 'confirmed_bearish' || p.crossover_signal === 'confirmed_bullish') {
            return `<circle cx="${xAt(i).toFixed(1)}" cy="${yVA(vels[i]).toFixed(1)}" r="${n > 90 ? 2.5 : 3.5}" fill="#38bdf8" stroke="#0f172a" stroke-width="0.9"><title>Velocity Crossover (${p.crossover_signal})</title></circle>`;
        }
        return '';
    }).join('');

    // Executed option buy & sell star markers aligned accurately across all visible history bars
    const toMinIdx = (raw) => {
        if (!raw) return null;
        const ms = Date.parse(raw);
        return Number.isNaN(ms) ? null : Math.floor(ms / 60000);
    };
    const barMinIndices = points.map(p => toMinIdx(p.timestamp || p.minute));
    const firstBarMinIdx = barMinIndices.find(m => m !== null) ?? null;
    const lastBarMinIdx = barMinIndices[n - 1] ?? null;

    const resolveEventPlacement = (ev) => {
        const evMin = toMinIdx(ev.canceled_at_utc || ev.minute_utc || ev.executed_at_utc);
        const trigMin = toMinIdx(ev.trigger_minute_utc);
        for (const cand of [evMin, trigMin]) {
            if (cand !== null) {
                const exactIdx = barMinIndices.indexOf(cand);
                if (exactIdx >= 0) {
                    const bp = safeNum(points[exactIdx].close);
                    return { colIdx: exactIdx, bx: xAt(exactIdx), by: bp !== null ? yP(bp) : lastY };
                }
            }
        }
        if (effProjectedNext !== null && lastBarMinIdx !== null && (evMin === lastBarMinIdx + 1 || trigMin === lastBarMinIdx + 1)) {
            return { colIdx: n, bx: nextX, by: nextY };
        }
        if (firstBarMinIdx !== null && lastBarMinIdx !== null) {
            for (const cand of [evMin, trigMin]) {
                if (cand === null || cand < firstBarMinIdx || cand > lastBarMinIdx) continue;
                let bestIdx = null;
                let bestDist = Infinity;
                for (let i = 0; i < barMinIndices.length; i++) {
                    const bm = barMinIndices[i];
                    if (bm === null) continue;
                    const dist = Math.abs(bm - cand);
                    if (dist <= 2 && dist < bestDist) {
                        bestDist = dist;
                        bestIdx = i;
                    }
                }
                if (bestIdx !== null) {
                    const bp = safeNum(points[bestIdx].close);
                    return { colIdx: bestIdx, bx: xAt(bestIdx), by: bp !== null ? yP(bp) : lastY };
                }
            }
        }
        return null;
    };

    const buyNoteByCol = {};
    const sellNoteByCol = {};
    const cancelNoteByCol = {};
    const placedBuys = [];
    const buyCols = new Set();
    (Array.isArray(buyEvents) ? buyEvents : []).forEach(ev => {
        if (!ev || ev.dry_run) return;
        const pl = resolveEventPlacement(ev);
        if (!pl) return;
        buyCols.add(pl.colIdx);
        placedBuys.push({ ev, ...pl });
    });
    const placedSells = [];
    const sellCols = new Set();
    (Array.isArray(sellEvents) ? sellEvents : []).forEach(ev => {
        if (!ev || ev.dry_run) return;
        const pl = resolveEventPlacement(ev);
        if (!pl) return;
        sellCols.add(pl.colIdx);
        placedSells.push({ ev, ...pl });
    });
    const placedCancels = [];
    const cancelCols = new Set();
    (Array.isArray(cancelEvents) ? cancelEvents : []).forEach(ev => {
        if (!ev || ev.dry_run) return;
        const pl = resolveEventPlacement(ev);
        if (!pl) return;
        cancelCols.add(pl.colIdx);
        placedCancels.push({ ev, ...pl });
    });

    const getColOffset = (colIdx, kind) => {
        const kinds = [];
        if (buyCols.has(colIdx)) kinds.push('buy');
        if (sellCols.has(colIdx)) kinds.push('sell');
        if (cancelCols.has(colIdx)) kinds.push('cancel');
        if (kinds.length <= 1) return { dx: 0, dy: 0 };
        const pos = kinds.indexOf(kind);
        const center = (kinds.length - 1) / 2;
        const step = pos - center;
        return { dx: step * 2.2, dy: step * 5.0 };
    };

    const buildTradeStarSvg = (placedList, colorHex, sideLabel, noteMap, kind) => {
        return placedList.map(({ ev, colIdx, bx, by }) => {
            const rawTs = ev.canceled_at_utc || ev.executed_at_utc;
            const execDate = rawTs ? new Date(rawTs) : null;
            const execLabel = (execDate && !Number.isNaN(execDate.getTime()))
                ? `${fmtTzClock(execDate, { hour: '2-digit', minute: '2-digit', second: '2-digit' })} ${displayTzAbbr}`
                : (ev.minute_utc || '');
            const reasonTag = ev.reason ? ` (${String(ev.reason).slice(0, 36)})` : '';
            const sideTag = kind === 'cancel' && ev.side ? `${String(ev.side).toUpperCase()} ` : '';
            const summary = `${sideTag}${ev.contract || ev.symbol || ''} x${ev.qty || 1} @ ${execLabel}${reasonTag}`;
            noteMap[colIdx] = noteMap[colIdx] ? `${noteMap[colIdx]} | ${summary}` : summary;
            const statusHeading = kind === 'cancel'
                ? `${sideTag || ''}ORDER CANCELED`
                : (ev && ev.canceled ? `${sideLabel} SUBMITTED (CANCELED)` : (ev && ev.submitted_only ? `${sideLabel} WORKING (OPEN)` : `${sideLabel} EXECUTED`));
            const tip = `${statusHeading}: ${summary}${ev.order_id ? ' · Order ' + ev.order_id : ''}`;
            const { dx, dy } = getColOffset(colIdx, kind);
            const drawX = bx + dx;
            const drawY = Math.max(12, Math.min(64, by + dy));
            if (kind === 'cancel') {
                const rC = 3.6;
                const dOff = 2.45;
                return `<g><line x1="${drawX.toFixed(1)}" y1="10" x2="${drawX.toFixed(1)}" y2="212" stroke="${colorHex}" stroke-opacity="0.40" stroke-dasharray="2,2" stroke-width="1.05" /><circle cx="${drawX.toFixed(1)}" cy="${drawY.toFixed(1)}" r="6.5" fill="transparent"><title>${escSvg(tip)}</title></circle><circle cx="${drawX.toFixed(1)}" cy="${drawY.toFixed(1)}" r="${rC}" fill="#020617" fill-opacity="0.72" stroke="${colorHex}" stroke-width="1.4" /><line x1="${(drawX - dOff).toFixed(1)}" y1="${(drawY + dOff).toFixed(1)}" x2="${(drawX + dOff).toFixed(1)}" y2="${(drawY - dOff).toFixed(1)}" stroke="${colorHex}" stroke-width="1.4" stroke-linecap="round" /><title>${escSvg(tip)}</title></g>`;
            }
            const starPts = svgStarPoints(drawX, drawY, 6.5, 2.8);
            return `<g><line x1="${drawX.toFixed(1)}" y1="10" x2="${drawX.toFixed(1)}" y2="212" stroke="${colorHex}" stroke-opacity="0.42" stroke-dasharray="2,2" stroke-width="1.2" /><polygon points="${starPts}" fill="${colorHex}" stroke="#020617" stroke-width="1"><title>${escSvg(tip)}</title></polygon></g>`;
        }).join('');
    };

    const buyMarkers = buildTradeStarSvg(placedBuys, '#ef4444', 'BUY', buyNoteByCol, 'buy');
    const sellMarkers = buildTradeStarSvg(placedSells, '#f59e0b', 'SELL', sellNoteByCol, 'sell');
    const cancelMarkers = buildTradeStarSvg(placedCancels, '#ff3b30', 'CANCELED', cancelNoteByCol, 'cancel');

    const cols = points.map((p, i) => {
        const cVal = safeNum(p.close);
        const sVal = safeNum(p.smoothed_close);
        const vVal = safeNum(p.smoothed_velocity ?? p.price_velocity);
        const aVal = safeNum(p.smoothed_acceleration ?? p.price_acceleration);
        const rVal = safeNum(p.rsi);
        const r30Val = safeNum(p.rsi_30d);
        const ptTs = p.timestamp || p.minute_utc || '';
        const tickStr = formatMinuteTick(p, i);
        const isLiveTick = Boolean(p.is_live_tick);
        const tickClock = (isLiveTick && p.tick_time_utc && typeof fmtTzClock === 'function')
            ? fmtTzClock(p.tick_time_utc, { hour: '2-digit', minute: '2-digit', second: '2-digit' })
            : tickStr;
        return {
            x: xAt(i),
            tick: tickStr,
            tickClock,
            dateLabel: ptTs ? fmtDateWithYear(ptTs) : '--',
            shortDate: ptTs ? fmtShortDateOnly(ptTs) : '',
            isProj: false,
            isLiveTick,
            tickTimeUtc: p.tick_time_utc || ptTs,
            close: cVal,
            smooth: sVal,
            vel: vVal,
            acc: aVal,
            rsi: rVal,
            rsi30: r30Val,
            yClose: cVal !== null ? yP(cVal) : null,
            ySmooth: sVal !== null ? yP(sVal) : null,
            yVel: yVA(vels[i]),
            yAcc: yVA(accs[i]),
            yRsi: rVal !== null ? yR(rVal) : null,
            crossover: p.crossover_signal || 'none',
            buyNote: buyNoteByCol[i] || null,
            sellNote: sellNoteByCol[i] || null,
            cancelNote: cancelNoteByCol[i] || null,
        };
    });
    if (effProjectedNext !== null) {
        cols.push({
            x: nextX,
            tick: '+1m',
            dateLabel: '',
            shortDate: '',
            isProj: true,
            close: effProjectedNext,
            smooth: null,
            vel: null,
            acc: null,
            rsi: null,
            rsi30: null,
            yClose: nextY,
            ySmooth: null,
            yVel: null,
            yAcc: null,
            yRsi: null,
            crossover: 'projection',
            buyNote: buyNoteByCol[n] || null,
            sellNote: sellNoteByCol[n] || null,
            cancelNote: cancelNoteByCol[n] || null,
        });
    }
    const canPan = maxOffset > 0;
    window._cxChartState = { W, H, plotW, n, cols, canPan };

    const overlayX = Math.max(0, padL - 10);
    const overlayW = W - overlayX - Math.max(0, padR - 14);
    const cursorStyle = (window._cxDragState && window._cxDragState.active)
        ? 'grabbing'
        : (canPan ? 'grab' : 'crosshair');

    container.innerHTML = `
        <div id="cxHoverHud" class="w-full mb-1.5 px-2.5 py-1 rounded-lg bg-slate-900/90 border border-slate-800/80 text-[10.5px] mono flex flex-wrap items-center justify-between gap-2 text-slate-400"></div>
        <svg id="cxCrossoverSvg" viewBox="0 0 ${W} ${H}" class="w-full h-auto overflow-visible select-none" style="touch-action: pan-y;">
            ${minuteGrid}

            <text x="4" y="20" fill="#94a3b8" font-size="9" font-family="monospace">Price</text>
            <text x="4" y="31" fill="#64748b" font-size="7.5" font-family="monospace">${maxP.toFixed(2)}</text>
            <text x="4" y="64" fill="#64748b" font-size="7.5" font-family="monospace">${minP.toFixed(2)}</text>
            <text x="4" y="102" fill="#94a3b8" font-size="9" font-family="monospace">v / a</text>
            <text x="4" y="176" fill="#94a3b8" font-size="9" font-family="monospace">RSI</text>

            <line x1="${padL}" y1="74" x2="${W - padR}" y2="74" stroke="#1e293b" stroke-width="1" />
            <line x1="${padL}" y1="112" x2="${W - padR}" y2="112" stroke="#334155" stroke-dasharray="3,3" stroke-width="1" />
            <line x1="${padL}" y1="150" x2="${W - padR}" y2="150" stroke="#1e293b" stroke-width="1" />

            <rect x="${padL}" y="${yR(100).toFixed(1)}" width="${plotW}" height="${(yR(70) - yR(100)).toFixed(1)}" fill="#f43f5e" fill-opacity="0.20" />
            <rect x="${padL}" y="${yR(30).toFixed(1)}" width="${plotW}" height="${(yR(0) - yR(30)).toFixed(1)}" fill="#10b981" fill-opacity="0.20" />
            <line x1="${padL}" y1="${yR(70).toFixed(1)}" x2="${W - padR}" y2="${yR(70).toFixed(1)}" stroke="#f43f5e" stroke-dasharray="2,2" stroke-opacity="0.72" />
            <line x1="${padL}" y1="${yR(30).toFixed(1)}" x2="${W - padR}" y2="${yR(30).toFixed(1)}" stroke="#10b981" stroke-dasharray="2,2" stroke-opacity="0.72" />

            <polyline fill="none" stroke="#e2e8f0" stroke-width="1.6" points="${closePts}" />
            ${smoothPts ? `<polyline fill="none" stroke="#818cf8" stroke-width="1.4" stroke-dasharray="4,2" points="${smoothPts}" />` : ''}
            ${points[n - 1]?.is_live_tick && Number.isFinite(lastX) && Number.isFinite(lastY) ? `<circle cx="${lastX.toFixed(1)}" cy="${lastY.toFixed(1)}" r="3.1" fill="#22d3ee" stroke="#020617" stroke-width="1"><title>Developing intra-minute live tick</title></circle>` : ''}
            ${effProjectedNext !== null ? `<line x1="${lastX.toFixed(1)}" y1="${lastY.toFixed(1)}" x2="${nextX.toFixed(1)}" y2="${nextY.toFixed(1)}" stroke="#22d3ee" stroke-dasharray="3,2" stroke-width="1.5" /><circle cx="${nextX.toFixed(1)}" cy="${nextY.toFixed(1)}" r="3.5" fill="#22d3ee" />` : ''}

            <polyline fill="none" stroke="#38bdf8" stroke-width="1.5" points="${velPts}" />
            <polyline fill="none" stroke="#fb923c" stroke-width="1.5" points="${accPts}" />
            ${crossMarkers}

            ${rsiCoords.length >= 2 ? `<polyline fill="none" stroke="#c084fc" stroke-width="1.6" points="${rsiPts}" /><circle cx="${rsiCoords[rsiCoords.length - 1].x.toFixed(1)}" cy="${rsiCoords[rsiCoords.length - 1].y.toFixed(1)}" r="2.6" fill="#c084fc" stroke="#0f172a" stroke-width="0.9" />` : (rsiCoords.length === 1 ? `<circle cx="${rsiCoords[0].x.toFixed(1)}" cy="${rsiCoords[0].y.toFixed(1)}" r="3.0" fill="#c084fc" stroke="#0f172a" stroke-width="1" />` : '')}
            ${cancelMarkers}
            ${buyMarkers}
            ${sellMarkers}

            <g id="cxHoverGroup" style="display:none; pointer-events:none;">
                <line id="cxHoverLine" x1="0" y1="8" x2="0" y2="214" stroke="#f8fafc" stroke-opacity="0.80" stroke-width="1.25" stroke-dasharray="3,2" />
                <rect id="cxHoverTimeBg" x="0" y="214" width="38" height="15" rx="3" fill="#0f172a" stroke="#38bdf8" stroke-width="0.9" />
                <text id="cxHoverTimeText" x="0" y="224.5" text-anchor="middle" fill="#e0f2fe" font-size="8.5" font-family="monospace" font-weight="700"></text>
                <circle id="cxDotSmooth" cx="0" cy="0" r="3.0" fill="#818cf8" stroke="#020617" stroke-width="1" />
                <circle id="cxDotClose" cx="0" cy="0" r="3.5" fill="#f8fafc" stroke="#020617" stroke-width="1" />
                <circle id="cxDotAcc" cx="0" cy="0" r="3.2" fill="#fb923c" stroke="#020617" stroke-width="1" />
                <circle id="cxDotVel" cx="0" cy="0" r="3.2" fill="#38bdf8" stroke="#020617" stroke-width="1" />
                <circle id="cxDotRsi" cx="0" cy="0" r="3.4" fill="#c084fc" stroke="#020617" stroke-width="1" />
                <rect id="cxTagPriceBg" x="0" y="11" width="90" height="15" rx="3" fill="#020617" fill-opacity="0.90" stroke="#94a3b8" stroke-width="0.7" />
                <text id="cxTagPriceTxt" x="0" y="21.5" fill="#f8fafc" font-size="8.2" font-family="monospace"></text>
                <rect id="cxTagVaBg" x="0" y="81" width="90" height="15" rx="3" fill="#020617" fill-opacity="0.90" stroke="#38bdf8" stroke-width="0.7" />
                <text id="cxTagVaTxt" x="0" y="91.5" fill="#e0f2fe" font-size="8.2" font-family="monospace"></text>
                <rect id="cxTagRsiBg" x="0" y="160" width="66" height="15" rx="3" fill="#020617" fill-opacity="0.90" stroke="#c084fc" stroke-width="0.7" />
                <text id="cxTagRsiTxt" x="0" y="170.5" fill="#f3e8ff" font-size="8.2" font-family="monospace"></text>
            </g>

            <rect id="cxHoverOverlay" x="${overlayX}" y="6" width="${overlayW}" height="222" fill="transparent" style="cursor: ${cursorStyle};" />
        </svg>
    `;

    const overlayEl = document.getElementById('cxHoverOverlay');
    if (overlayEl) {
        overlayEl.addEventListener('mousemove', onCxChartMouseMove);
        overlayEl.addEventListener('mouseleave', onCxChartMouseLeave);
        overlayEl.addEventListener('pointerdown', (ev) => {
            if (ev.button !== undefined && ev.button !== 0) return;
            if (!window._cxChartState || !window._cxChartState.canPan) return;
            ev.preventDefault();
            window._cxDragState = {
                active: true,
                startX: ev.clientX,
                lastX: ev.clientX,
                accumPx: 0,
                moved: false,
            };
            overlayEl.style.cursor = 'grabbing';
        });
        overlayEl.addEventListener('wheel', (ev) => {
            const p = window._cxActiveRenderParams;
            if (!p || !Array.isArray(p.allPoints)) return;
            const isHorizontal = Math.abs(ev.deltaX) > Math.abs(ev.deltaY) || ev.shiftKey;
            if (!isHorizontal) return;
            ev.preventDefault();
            const rawDelta = Math.abs(ev.deltaX) > Math.abs(ev.deltaY) ? ev.deltaX : ev.deltaY;
            const stepBars = Math.round(-rawDelta / 16) || (rawDelta < 0 ? 1 : -1);
            const totalLen = p.allPoints.length;
            const wSize = Math.min(totalLen, Math.max(2, window._cxWindowBars || 20));
            const maxOff = Math.max(0, totalLen - wSize);
            const nextOff = Math.max(0, Math.min(maxOff, (window._cxPanOffset || 0) + stepBars));
            if (nextOff !== window._cxPanOffset) {
                window._cxPanOffset = nextOff;
                window._cxHoverIdx = null;
                _rerenderActiveCxChart();
            }
        }, { passive: false });
    }
    if (window._cxHoverIdx !== null && window._cxHoverIdx !== undefined) {
        const clamped = Math.min(cols.length - 1, Math.max(0, window._cxHoverIdx));
        window._cxHoverIdx = clamped;
        applyCxHover(clamped);
    } else {
        applyCxHover(null);
    }
}


function buildMiniSparklineSvg(points, positive) {
    if (!Array.isArray(points) || points.length < 2) {
        return `<span class="text-[9px] text-slate-500 mono">1 pt</span>`;
    }
    const vals = points.map(p => safeNum(p.price)).filter(v => v !== null);
    if (vals.length < 2) return '';
    const minV = Math.min(...vals);
    const maxV = Math.max(...vals);
    const span = Math.max(0.0001, maxV - minV);
    const w = 68, h = 20;
    const pts = vals.map((v, i) => {
        const x = ((i / Math.max(1, vals.length - 1)) * (w - 4) + 2).toFixed(1);
        const y = (h - 2 - ((v - minV) / span) * (h - 4)).toFixed(1);
        return `${x},${y}`;
    }).join(' ');
    const stroke = positive ? '#34d399' : '#fb7185';
    return `<svg viewBox="0 0 ${w} ${h}" class="w-[68px] h-[20px] shrink-0"><polyline fill="none" stroke="${stroke}" stroke-width="1.6" points="${pts}" /></svg>`;
}

function _mergeOptionContractPoints(item) {
    if (!item) return [];
    const byMin = new Map();
    const addArr = (arr, forcePre) => {
        if (!Array.isArray(arr)) return;
        for (const pt of arr) {
            if (!pt) continue;
            const key = String(pt.minute_utc || pt.timestamp || '');
            if (!key) continue;
            const prev = byMin.get(key);
            if (prev && !prev.pre_entry && forcePre) continue;
            const nextPt = {
                ...pt,
                pre_entry: forcePre ? true : !!pt.pre_entry,
            };
            if (nextPt.stock_price == null && prev && prev.stock_price != null) {
                nextPt.stock_price = prev.stock_price;
            }
            byMin.set(key, nextPt);
        }
    };
    addArr(item.pre_entry_history, true);
    addArr(item.history, false);
    const merged = Array.from(byMin.values());
    merged.sort((a, b) => Date.parse(a.minute_utc || a.timestamp || 0) - Date.parse(b.minute_utc || b.timestamp || 0));
    return merged;
}

function _optWinLabel(w) {
    if (w === 0) return 'All';
    if (w === 20) return '20m';
    if (w === 60) return '1h';
    if (w === 120) return '2h';
    if (w === 240) return '4h';
    if (w === 390) return '6.5h';
    return `${w}m`;
}

function setOptWindowBars(bars) {
    const val = Number(bars);
    const nextWin = val === 0 ? 0 : Math.max(10, Math.min(2400, val || 60));
    if (window._optPanState.windowBars === nextWin) return;
    window._optPanState.windowBars = nextWin;
    window._optPanState.hoverIdx = null;
    _rerenderActiveOptChart();
}

function stepOptPan(dir) {
    const p = window._optActiveRenderParams;
    if (!p || !Array.isArray(p.allPoints) || p.allPoints.length === 0) return;
    const total = p.allPoints.length;
    const winBars = window._optPanState.windowBars;
    const winSize = winBars === 0 ? total : Math.min(total, Math.max(2, winBars));
    const maxOffset = Math.max(0, total - winSize);
    const step = Math.max(1, Math.round(winSize / 2));
    if (dir === 'oldest') {
        window._optPanState.panOffset = maxOffset;
    } else if (dir === 'back') {
        window._optPanState.panOffset = Math.min(maxOffset, (window._optPanState.panOffset || 0) + step);
    } else if (dir === 'forward') {
        window._optPanState.panOffset = Math.max(0, (window._optPanState.panOffset || 0) - step);
    }
    window._optPanState.hoverIdx = null;
    _rerenderActiveOptChart();
}

function snapOptToLive() {
    window._optPanState.panOffset = 0;
    window._optPanState.anchorTs = null;
    window._optPanState.hoverIdx = null;
    _rerenderActiveOptChart();
}

function onOptRangeInput(rangeEl) {
    if (!rangeEl) return;
    const maxOff = Number(rangeEl.max) || 0;
    const sliderVal = Number(rangeEl.value) || 0;
    window._optPanState.panOffset = Math.max(0, Math.min(maxOff, maxOff - sliderVal));
    window._optPanState.hoverIdx = null;
    _rerenderActiveOptChart();
}

function _updateOptToolbarControls(totalBars, visibleCount, maxOffset, offsetFromRight, startPt, endPt) {
    document.querySelectorAll('.opt-win-btn').forEach(btn => {
        const w = Number(btn.getAttribute('data-opt-win'));
        if (w === window._optPanState.windowBars) {
            btn.className = 'opt-win-btn px-1.5 py-0.5 rounded bg-cyan-600 text-white font-semibold transition';
        } else {
            btn.className = 'opt-win-btn px-1.5 py-0.5 rounded text-slate-400 hover:text-white transition';
        }
    });

    const modeBadge = document.getElementById('optModeBadge');
    if (modeBadge) {
        if (offsetFromRight > 0) {
            modeBadge.innerHTML = `<span class="w-1.5 h-1.5 rounded-full bg-amber-400 shrink-0"></span><span>HISTORY -${offsetFromRight}m</span>`;
            modeBadge.className = 'inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full text-[10px] mono font-semibold border whitespace-nowrap bg-amber-500/15 text-amber-300 border-amber-500/40';
        } else {
            modeBadge.innerHTML = '<span class="w-1.5 h-1.5 rounded-full bg-emerald-400 shrink-0"></span><span>LIVE</span>';
            modeBadge.className = 'inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full text-[10px] mono font-semibold border whitespace-nowrap bg-emerald-500/15 text-emerald-300 border-emerald-500/40';
        }
    }

    const bar = document.getElementById('optTimelineBar');
    if (!bar) return;
    if (totalBars < 2) {
        bar.classList.add('hidden');
        return;
    }
    bar.classList.remove('hidden');

    const startIso = startPt ? (startPt.timestamp || startPt.minute_utc) : '';
    const endIso = endPt ? (endPt.timestamp || endPt.minute_utc) : '';
    const optDateBadge = document.getElementById('optActiveDateBadge');
    if (optDateBadge) {
        optDateBadge.textContent = fmtDateRangeSpan(startIso, endIso);
    }

    const rangeEl = document.getElementById('optPanRange');
    if (rangeEl) {
        rangeEl.max = String(maxOffset);
        const sliderVal = Math.max(0, maxOffset - offsetFromRight);
        if (!window._optPanState.rangeDragging) {
            rangeEl.value = String(sliderVal);
        }
        rangeEl.disabled = maxOffset <= 0;
    }

    const btnOldest = document.getElementById('btnOptOldest');
    const btnBack = document.getElementById('btnOptBack');
    const btnFwd = document.getElementById('btnOptForward');
    const btnLive = document.getElementById('btnOptLive');
    if (btnOldest) btnOldest.disabled = offsetFromRight >= maxOffset;
    if (btnBack) btnBack.disabled = offsetFromRight >= maxOffset;
    if (btnFwd) btnFwd.disabled = offsetFromRight <= 0;
    if (btnLive) {
        if (offsetFromRight > 0) {
            btnLive.className = 'px-2 py-0.5 rounded bg-cyan-500/15 hover:bg-cyan-500/30 text-cyan-300 border border-cyan-500/35 text-[10px] font-semibold mono transition whitespace-nowrap cursor-pointer';
            btnLive.disabled = false;
        } else {
            btnLive.className = 'px-2 py-0.5 rounded text-[10px] font-semibold mono transition whitespace-nowrap border bg-slate-900 text-emerald-400 border-emerald-500/30 opacity-75 cursor-default';
            btnLive.disabled = true;
        }
    }

    const summaryEl = document.getElementById('optRangeSummary');
    if (summaryEl) {
        const sameDay = startIso && endIso && _localDateKey(startIso) === _localDateKey(endIso);
        if (sameDay) {
            summaryEl.textContent = `${fmtDateWithYear(startIso)} · ${fmtClockShort(startIso)}–${fmtClockShort(endIso)} ${displayTzAbbr} · ${visibleCount}/${totalBars}m`
                + (offsetFromRight > 0 ? ` · -${offsetFromRight}m` : '');
        } else {
            const startTxt = startIso ? fmtShortLocalTsWithYear(startIso) : '--';
            const endTxt = endIso ? fmtShortLocalTsWithYear(endIso) : '--';
            summaryEl.textContent = `${startTxt} – ${endTxt} · ${visibleCount}/${totalBars}m`
                + (offsetFromRight > 0 ? ` · -${offsetFromRight}m` : '');
        }
    }
}

function _rerenderActiveOptChart() {
    const p = window._optActiveRenderParams;
    const host = document.getElementById('optChartHost');
    if (!p || !host) return;
    host.innerHTML = buildOptionHistoryChartSvg(p.allPoints, p.contract, p.isClosed, true);
    mountOptionChartInteractions();
}

(function initOptPanListeners() {
    window.addEventListener('pointermove', (ev) => {
        const ds = window._optPanState && window._optPanState.dragState;
        if (!ds || !ds.active) return;
        const st = window._optChartState;
        const svg = document.getElementById('optHistorySvg');
        if (!st || !svg) return;
        const dx = ev.clientX - ds.lastX;
        ds.lastX = ev.clientX;
        ds.accumPx += dx;

        const rect = svg.getBoundingClientRect();
        const plotPxW = rect && rect.width > 0 ? rect.width * ((st.plotW || 620) / (st.W || 740)) : 560;
        const pxPerBar = Math.max(2, plotPxW / Math.max(1, (st.n || 20) - 1));
        const barShift = Math.trunc(ds.accumPx / pxPerBar);
        if (barShift !== 0) {
            ds.accumPx -= barShift * pxPerBar;
            const p = window._optActiveRenderParams;
            const total = p && Array.isArray(p.allPoints) ? p.allPoints.length : (st.n || 0);
            const winBars = window._optPanState.windowBars;
            const winSize = winBars === 0 ? total : Math.min(total, Math.max(2, winBars));
            const maxOff = Math.max(0, total - winSize);
            const nextOff = Math.max(0, Math.min(maxOff, (window._optPanState.panOffset || 0) + barShift));
            if (nextOff !== window._optPanState.panOffset) {
                window._optPanState.panOffset = nextOff;
                window._optPanState.hoverIdx = null;
                _rerenderActiveOptChart();
            }
        }
    });

    const finishOptDrag = () => {
        const ds = window._optPanState && window._optPanState.dragState;
        if (ds && ds.active) {
            ds.active = false;
            const overlay = document.getElementById('optHoverOverlay');
            if (overlay) {
                overlay.style.cursor = (window._optChartState && window._optChartState.canPan) ? 'grab' : 'crosshair';
            }
        }
        if (window._optPanState) {
            window._optPanState.rangeDragging = false;
        }
    };
    window.addEventListener('pointerup', finishOptDrag);
    window.addEventListener('pointercancel', finishOptDrag);
})();

function _buildGapAwarePath(values, xFn, yFn) {
    let d = '';
    let inSeg = false;
    for (let i = 0; i < values.length; i++) {
        const v = values[i];
        if (v === null || v === undefined || Number.isNaN(v)) {
            inSeg = false;
            continue;
        }
        const x = xFn(i).toFixed(1);
        const y = yFn(v).toFixed(1);
        d += inSeg ? ` L ${x} ${y}` : ` M ${x} ${y}`;
        inSeg = true;
    }
    return d.trim();
}

function _buildOptionAreaPaths(values, xFn, yFn, baselineY) {
    let paths = '';
    let seg = [];
    const flush = () => {
        if (seg.length >= 2) {
            const first = seg[0], last = seg[seg.length - 1];
            const pts = `${first.x},${baselineY} ` + seg.map(s => `${s.x},${s.y}`).join(' ') + ` ${last.x},${baselineY}`;
            paths += `<polygon points="${pts}" fill="url(#optPriceGrad)" />`;
        }
        seg = [];
    };
    for (let i = 0; i < values.length; i++) {
        const v = values[i];
        if (v === null || v === undefined || Number.isNaN(v)) {
            flush();
            continue;
        }
        seg.push({ x: xFn(i).toFixed(1), y: yFn(v).toFixed(1) });
    }
    flush();
    return paths;
}

function buildOptionHistoryChartSvg(allPoints, contract, isClosed, fromInteraction = false) {
    window._optActiveRenderParams = { allPoints, contract, isClosed };
    if (!Array.isArray(allPoints) || allPoints.length === 0) {
        window._optChartState = null;
        _updateOptToolbarControls(0, 0, 0, 0, null, null);
        return `<div class="text-xs text-slate-500 py-10 text-center">No minute-by-minute points recorded yet for this contract.</div>`;
    }

    const total = allPoints.length;
    const reqWin = window._optPanState.windowBars;
    const winSize = reqWin === 0 ? total : Math.min(total, Math.max(2, reqWin || 60));
    const maxOffset = Math.max(0, total - winSize);

    if (!fromInteraction && window._optPanState.panOffset > 0 && window._optPanState.anchorTs) {
        const anchorIdx = allPoints.findIndex(pt => pt && (pt.minute_utc || pt.timestamp) === window._optPanState.anchorTs);
        if (anchorIdx >= 0) {
            window._optPanState.panOffset = Math.max(0, (total - 1) - anchorIdx);
        }
    }
    window._optPanState.panOffset = Math.max(0, Math.min(maxOffset, window._optPanState.panOffset || 0));
    const offset = window._optPanState.panOffset;
    const endIdx = total - offset;
    const startIdx = Math.max(0, endIdx - winSize);
    const points = allPoints.slice(startIdx, endIdx);
    window._optPanState.anchorTs = offset > 0
        ? (points[points.length - 1]?.minute_utc || points[points.length - 1]?.timestamp || null)
        : null;

    _updateOptToolbarControls(total, points.length, maxOffset, offset, points[0], points[points.length - 1]);

    const W = 740, padL = 56, padR = 62;
    const plotW = W - padL - padR;
    const n = points.length;
    const xAt = (i) => n === 1 ? (padL + plotW * 0.5) : (padL + (i / Math.max(1, n - 1)) * plotW);

    const entryPrice = safeNum(contract.entry_price) ?? safeNum(points.find(p => !p.pre_entry && p.price != null)?.price) ?? 0;
    const pricesRaw = points.map(p => safeNum(p.price));
    const validPrices = pricesRaw.filter(v => v !== null && v >= 0);
    const allPriceVals = validPrices.length ? [...validPrices, entryPrice] : [entryPrice];
    const rawMinP = Math.min(...allPriceVals);
    const rawMaxP = Math.max(...allPriceVals);
    const padP = Math.max(0.02, (rawMaxP - rawMinP) * 0.14);
    const loP = Math.max(0, rawMinP - padP);
    const hiP = rawMaxP + padP;
    const spanP = Math.max(0.01, hiP - loP);
    const pTop = 26, pBot = 142;
    const yPrice = (v) => pTop + (1 - (v - loP) / spanP) * (pBot - pTop);

    // Underlying Stock Price series (right Y-axis)
    const stockRaw = points.map(p => {
        const sv = safeNum(p.stock_price);
        return (sv !== null && sv > 0) ? sv : null;
    });
    const validStocks = stockRaw.filter(v => v !== null);
    const hasStock = validStocks.length > 0;
    let loS = 0, hiS = 1, spanS = 1;
    if (hasStock) {
        const rawMinS = Math.min(...validStocks);
        const rawMaxS = Math.max(...validStocks);
        const padS = Math.max(0.05, (rawMaxS - rawMinS) * 0.15);
        loS = Math.max(0, rawMinS - padS);
        hiS = rawMaxS + padS;
        spanS = Math.max(0.01, hiS - loS);
    }
    const yStock = (v) => pTop + (1 - (v - loS) / spanS) * (pBot - pTop);

    // P/L series (only for post-entry bars where pnl_dollars !== null)
    const pnlDollarsRaw = points.map(p => p.pre_entry ? null : safeNum(p.pnl_dollars));
    const pnlPctsRaw = points.map(p => p.pre_entry ? null : safeNum(p.pnl_pct));
    const validPnlD = pnlDollarsRaw.filter(v => v !== null);
    const validPnlPct = pnlPctsRaw.filter(v => v !== null);
    const maxAbsD = Math.max(1.0, ...(validPnlD.length ? validPnlD.map(Math.abs) : [1.0]));
    const maxAbsPct = Math.max(1.0, ...(validPnlPct.length ? validPnlPct.map(Math.abs) : [1.0]));
    const qTop = 176, qBot = 272, qMid = (qTop + qBot) / 2;
    const qHalf = (qBot - qTop) / 2;
    const yPnl = (dVal) => qMid - (dVal / maxAbsD) * qHalf;

    // Time grid ticks + day rollover markers
    let gridHtml = '';
    const maxTicks = 7;
    const step = Math.max(1, Math.ceil(n / maxTicks));
    const optFirstIso = points[0]?.timestamp || points[0]?.minute_utc || '';
    let prevOptDay = _localDateKey(optFirstIso);
    let lastOptDateX = padL + 14;
    let hasOptRolloverLabel = false;
    for (let i = 0; i < n; i++) {
        const ptIso = points[i]?.timestamp || points[i]?.minute_utc || '';
        const curDay = _localDateKey(ptIso);
        const isDayRoll = i > 0 && curDay && prevOptDay && curDay !== prevOptDay;
        if (curDay) prevOptDay = curDay;
        const xNum = xAt(i);
        const x = xNum.toFixed(1);

        if (isDayRoll) {
            gridHtml += `<line x1="${x}" y1="${pTop}" x2="${x}" y2="${qBot}" stroke="#22d3ee" stroke-opacity="0.55" stroke-dasharray="4,2" stroke-width="1.1" />`;
            if (xNum > lastOptDateX && (W - padR - xNum) > 26) {
                gridHtml += `<text x="${x}" y="307" text-anchor="middle" fill="#67e8f9" font-size="8.8" font-weight="bold" font-family="monospace">${escSvg(fmtShortDateOnly(ptIso))}</text>`;
                lastOptDateX = xNum + 64;
                hasOptRolloverLabel = true;
            }
        }
        if (i === 0 || i === n - 1 || i % step === 0) {
            const lbl = fmtClockShort(ptIso);
            if (!isDayRoll) {
                gridHtml += `<line x1="${x}" y1="${pTop}" x2="${x}" y2="${qBot}" stroke="#334155" stroke-opacity="0.45" stroke-dasharray="2,3" stroke-width="1" />`;
            }
            gridHtml += `<text x="${x}" y="289" text-anchor="middle" fill="#94a3b8" font-size="9" font-family="monospace">${escSvg(lbl)}</text>`;
        }
    }
    const H = hasOptRolloverLabel ? 318 : 300;

    // Option price path & area
    const pricePathD = _buildGapAwarePath(pricesRaw, xAt, yPrice);
    const priceAreas = _buildOptionAreaPaths(pricesRaw, xAt, yPrice, pBot);
    const entryY = yPrice(entryPrice).toFixed(1);

    // Stock price path (purple dashed/solid overlay on secondary Y-axis)
    const stockPathD = hasStock ? _buildGapAwarePath(stockRaw, xAt, yStock) : '';

    // Buy Entry vertical boundary when pre_entry bars transition into post-entry hold
    const hasPreEntry = points.some(p => p.pre_entry);
    const firstPostIdx = points.findIndex(p => !p.pre_entry);
    let entryDividerHtml = '';
    if (hasPreEntry && firstPostIdx >= 0) {
        const ex = xAt(firstPostIdx).toFixed(1);
        entryDividerHtml = `
            <line x1="${ex}" y1="${pTop}" x2="${ex}" y2="${qBot}" stroke="#10b981" stroke-opacity="0.78" stroke-dasharray="3,2" stroke-width="1.4" />
            <rect x="${Math.min(W - padR - 58, Math.max(padL + 2, xAt(firstPostIdx) - 27)).toFixed(1)}" y="${pTop + 2}" width="54" height="12" rx="3" fill="#064e3b" fill-opacity="0.9" stroke="#10b981" stroke-width="0.7" />
            <text x="${Math.min(W - padR - 31, Math.max(padL + 29, xAt(firstPostIdx))).toFixed(1)}" y="${pTop + 10.5}" text-anchor="middle" fill="#6ee7b7" font-size="7.5" font-weight="bold" font-family="monospace">BUY ENTRY</text>
        `;
    }

    // Bottom panel: P/L segments (post-entry only)
    let pnlSegments = '';
    let lastValidPnlIdx = -1;
    let firstValidPnlIdx = -1;
    for (let i = 0; i < n; i++) {
        if (pnlDollarsRaw[i] !== null) {
            if (firstValidPnlIdx < 0) firstValidPnlIdx = i;
            if (lastValidPnlIdx >= 0 && lastValidPnlIdx === i - 1) {
                const x1 = xAt(i - 1).toFixed(1), y1 = yPnl(pnlDollarsRaw[i - 1]).toFixed(1);
                const x2 = xAt(i).toFixed(1), y2 = yPnl(pnlDollarsRaw[i]).toFixed(1);
                const col = pnlDollarsRaw[i] >= 0 ? '#10b981' : '#f43f5e';
                pnlSegments += `<line x1="${x1}" y1="${y1}" x2="${x2}" y2="${y2}" stroke="${col}" stroke-width="2" />`;
            }
            lastValidPnlIdx = i;
        }
    }

    const lastPnlD = lastValidPnlIdx >= 0 ? pnlDollarsRaw[lastValidPnlIdx] : 0;
    const lastPnlPct = lastValidPnlIdx >= 0 ? (pnlPctsRaw[lastValidPnlIdx] ?? 0) : 0;
    const lastPnlColor = lastPnlD >= 0 ? '#10b981' : '#f43f5e';

    let pnlAreaSvg = '';
    if (firstValidPnlIdx >= 0 && lastValidPnlIdx > firstValidPnlIdx) {
        const postPts = [];
        for (let i = firstValidPnlIdx; i <= lastValidPnlIdx; i++) {
            if (pnlDollarsRaw[i] !== null) {
                postPts.push(`${xAt(i).toFixed(1)},${yPnl(pnlDollarsRaw[i]).toFixed(1)}`);
            }
        }
        if (postPts.length >= 2) {
            const areaStr = `${xAt(firstValidPnlIdx).toFixed(1)},${qMid.toFixed(1)} ${postPts.join(' ')} ${xAt(lastValidPnlIdx).toFixed(1)},${qMid.toFixed(1)}`;
            pnlAreaSvg = `<polygon points="${areaStr}" fill="${lastPnlColor}" fill-opacity="0.22" />`;
        }
    }

    // Start & End markers for option & stock
    const buyMarkerIdx = firstPostIdx >= 0 ? firstPostIdx : 0;
    const buyPriceVal = pricesRaw[buyMarkerIdx];
    const lastOptIdx = (() => { for (let i = n - 1; i >= 0; i--) if (pricesRaw[i] !== null) return i; return -1; })();
    const lastStkIdx = (() => { for (let i = n - 1; i >= 0; i--) if (stockRaw[i] !== null) return i; return -1; })();

    const lowPVal = validPrices.length ? Math.min(...validPrices) : entryPrice;
    const highPVal = validPrices.length ? Math.max(...validPrices) : entryPrice;
    const undSym = contract.underlying || 'STOCK';
    const stockHeaderTxt = hasStock
        ? `${undSym}: $${Math.min(...validStocks).toFixed(2)}–$${Math.max(...validStocks).toFixed(2)}`
        : `${undSym}: N/A`;

    // Precompute hover columns for interactive scrub/hover overlay
    const cols = points.map((pt, i) => {
        const pv = pricesRaw[i];
        const sv = stockRaw[i];
        const qd = pnlDollarsRaw[i];
        return {
            x: xAt(i),
            yPrice: pv !== null ? yPrice(pv) : null,
            yStock: sv !== null ? yStock(sv) : null,
            yPnl: qd !== null ? yPnl(qd) : null,
            pt,
        };
    });
    const canPan = maxOffset > 0;
    window._optChartState = { W, H, padL, padR, plotW, pTop, pBot, qTop, qBot, n, cols, canPan, undSym };
    const cursorStyle = (window._optPanState.dragState.active) ? 'grabbing' : (canPan ? 'grab' : 'crosshair');

    return `
        <svg id="optHistorySvg" viewBox="0 0 ${W} ${H}" class="w-full h-auto select-none">
            <defs>
                <linearGradient id="optPriceGrad" x1="0" y1="0" x2="0" y2="1">
                    <stop offset="0%" stop-color="#22d3ee" stop-opacity="0.36" />
                    <stop offset="100%" stop-color="#22d3ee" stop-opacity="0.05" />
                </linearGradient>
            </defs>

            ${gridHtml}

            <!-- Top Panel Header -->
            <text x="${padL}" y="14" fill="#cbd5e1" font-size="9.5" font-weight="bold" font-family="monospace">OPTION PRICE ($ · LEFT) &amp; ${escSvg(undSym)} STOCK ($ · RIGHT)</text>
            <text x="${W - padR}" y="14" text-anchor="end" fill="#94a3b8" font-size="8.8" font-family="monospace">Entry: $${entryPrice.toFixed(2)} · Opt: $${lowPVal.toFixed(2)}–$${highPVal.toFixed(2)} · <tspan fill="#d8b4fe">${escSvg(stockHeaderTxt)}</tspan></text>

            <rect x="${padL}" y="${pTop}" width="${plotW}" height="${pBot - pTop}" fill="#020617" fill-opacity="0.45" stroke="#1e293b" stroke-width="1" rx="4" />
            <line x1="${padL}" y1="${entryY}" x2="${W - padR}" y2="${entryY}" stroke="#eab308" stroke-opacity="0.7" stroke-dasharray="4,3" stroke-width="1.1" />

            <!-- Left Y-axis: Option ($) -->
            <text x="${padL - 6}" y="${pTop + 8}" text-anchor="end" fill="#22d3ee" font-size="8.5" font-family="monospace">$${hiP.toFixed(2)}</text>
            <text x="${padL - 6}" y="${entryY}" text-anchor="end" fill="#facc15" font-size="8.5" font-family="monospace">$${entryPrice.toFixed(2)}</text>
            <text x="${padL - 6}" y="${pBot - 2}" text-anchor="end" fill="#22d3ee" font-size="8.5" font-family="monospace">$${loP.toFixed(2)}</text>

            <!-- Right Y-axis: Underlying Stock ($) -->
            ${hasStock ? `
                <text x="${W - padR + 6}" y="${pTop + 8}" text-anchor="start" fill="#c084fc" font-size="8.5" font-family="monospace">$${hiS.toFixed(2)}</text>
                <text x="${W - padR + 6}" y="${((pTop + pBot) / 2 + 3).toFixed(1)}" text-anchor="start" fill="#a855f7" font-size="8.5" font-family="monospace">$${((hiS + loS) / 2).toFixed(2)}</text>
                <text x="${W - padR + 6}" y="${pBot - 2}" text-anchor="start" fill="#c084fc" font-size="8.5" font-family="monospace">$${loS.toFixed(2)}</text>
            ` : `
                <text x="${W - padR + 6}" y="${((pTop + pBot) / 2 + 3).toFixed(1)}" text-anchor="start" fill="#64748b" font-size="8" font-family="monospace">Stock N/A</text>
            `}

            ${priceAreas}
            ${pricePathD ? `<path d="${pricePathD}" fill="none" stroke="#22d3ee" stroke-width="2" />` : ''}
            ${stockPathD ? `<path d="${stockPathD}" fill="none" stroke="#c084fc" stroke-width="1.75" stroke-opacity="0.9" />` : ''}
            ${entryDividerHtml}

            ${buyPriceVal !== null && buyPriceVal !== undefined ? `<circle cx="${xAt(buyMarkerIdx).toFixed(1)}" cy="${yPrice(buyPriceVal).toFixed(1)}" r="4" fill="#38bdf8" stroke="#020617" stroke-width="1.2"><title>Buy @ $${buyPriceVal.toFixed(2)}</title></circle>` : ''}
            ${lastOptIdx >= 0 ? `<circle cx="${xAt(lastOptIdx).toFixed(1)}" cy="${yPrice(pricesRaw[lastOptIdx]).toFixed(1)}" r="4.5" fill="${isClosed ? '#f59e0b' : '#22d3ee'}" stroke="#020617" stroke-width="1.2"><title>${isClosed ? 'Sold' : 'Current'} @ $${pricesRaw[lastOptIdx].toFixed(2)}</title></circle>` : ''}
            ${lastStkIdx >= 0 ? `<circle cx="${xAt(lastStkIdx).toFixed(1)}" cy="${yStock(stockRaw[lastStkIdx]).toFixed(1)}" r="3.4" fill="#c084fc" stroke="#020617" stroke-width="1.1"><title>${escSvg(undSym)} @ $${stockRaw[lastStkIdx].toFixed(2)}</title></circle>` : ''}

            <!-- Bottom Panel: P/L ($ and %) -->
            <text x="${padL}" y="166" fill="#cbd5e1" font-size="9.5" font-weight="bold" font-family="monospace">PROFIT / LOSS ($ &amp; %) — MINUTE BY MINUTE</text>
            <text x="${W - padR}" y="166" text-anchor="end" fill="${lastValidPnlIdx >= 0 ? lastPnlColor : '#94a3b8'}" font-size="9.5" font-weight="bold" font-family="monospace">${lastValidPnlIdx >= 0 ? `${isClosed ? 'Realized:' : 'Current P/L:'} ${fmtSignedDollars(lastPnlD)} (${lastPnlPct >= 0 ? '+' : ''}${lastPnlPct.toFixed(2)}%)` : 'PRE-ENTRY STOCK CONTEXT'}</text>

            <rect x="${padL}" y="${qTop}" width="${plotW}" height="${qBot - qTop}" fill="#020617" fill-opacity="0.45" stroke="#1e293b" stroke-width="1" rx="4" />
            <line x1="${padL}" y1="${qMid.toFixed(1)}" x2="${W - padR}" y2="${qMid.toFixed(1)}" stroke="#475569" stroke-dasharray="3,3" stroke-width="1" />

            <text x="${padL - 6}" y="${qTop + 8}" text-anchor="end" fill="#34d399" font-size="8.5" font-family="monospace">+$${maxAbsD.toFixed(0)}</text>
            <text x="${padL - 6}" y="${(qMid + 3).toFixed(1)}" text-anchor="end" fill="#64748b" font-size="8.5" font-family="monospace">$0</text>
            <text x="${padL - 6}" y="${qBot - 2}" text-anchor="end" fill="#fb7185" font-size="8.5" font-family="monospace">-$${maxAbsD.toFixed(0)}</text>

            <text x="${W - padR + 6}" y="${qTop + 8}" text-anchor="start" fill="#34d399" font-size="8.5" font-family="monospace">+${maxAbsPct.toFixed(1)}%</text>
            <text x="${W - padR + 6}" y="${(qMid + 3).toFixed(1)}" text-anchor="start" fill="#64748b" font-size="8.5" font-family="monospace">0%</text>
            <text x="${W - padR + 6}" y="${qBot - 2}" text-anchor="start" fill="#fb7185" font-size="8.5" font-family="monospace">-${maxAbsPct.toFixed(1)}%</text>

            ${pnlAreaSvg}
            ${pnlSegments}
            ${lastValidPnlIdx >= 0 ? `<circle cx="${xAt(lastValidPnlIdx).toFixed(1)}" cy="${yPnl(lastPnlD).toFixed(1)}" r="4" fill="${lastPnlColor}" stroke="#020617" stroke-width="1.2" />` : ''}

            <!-- Interactive Crosshair & Inline Value Popouts Layer -->
            <g id="optHoverGroup" style="display:none; pointer-events:none;">
                <line id="optHoverLine" x1="0" y1="${pTop}" x2="0" y2="${qBot}" stroke="#f8fafc" stroke-opacity="0.75" stroke-dasharray="3,2" stroke-width="1.2" />
                <rect id="optHoverTimeBg" x="0" y="${qBot + 4}" width="64" height="16" rx="3" fill="#0f172a" stroke="#38bdf8" stroke-width="0.9" />
                <text id="optHoverTimeTxt" x="0" y="${qBot + 15}" text-anchor="middle" fill="#e0f2fe" font-size="8.5" font-family="monospace" font-weight="700"></text>

                <circle id="optHoverDotP" cx="0" cy="0" r="4" fill="#22d3ee" stroke="#020617" stroke-width="1.5" />
                <circle id="optHoverDotStk" cx="0" cy="0" r="3.8" fill="#c084fc" stroke="#020617" stroke-width="1.5" />
                <circle id="optHoverDotPnl" cx="0" cy="0" r="4" fill="#f8fafc" stroke="#020617" stroke-width="1.5" />

                <rect id="optTagOptBg" x="0" y="${pTop + 3}" width="72" height="16" rx="3" fill="#020617" fill-opacity="0.92" stroke="#22d3ee" stroke-width="0.85" />
                <text id="optTagOptTxt" x="0" y="${pTop + 14}" fill="#cffafe" font-size="8.4" font-family="monospace" font-weight="600"></text>

                <rect id="optTagStkBg" x="0" y="${pTop + 22}" width="84" height="16" rx="3" fill="#020617" fill-opacity="0.92" stroke="#c084fc" stroke-width="0.85" />
                <text id="optTagStkTxt" x="0" y="${pTop + 33}" fill="#f3e8ff" font-size="8.4" font-family="monospace" font-weight="600"></text>

                <rect id="optTagPnlBg" x="0" y="${qTop + 6}" width="110" height="16" rx="3" fill="#020617" fill-opacity="0.92" stroke="#10b981" stroke-width="0.85" />
                <text id="optTagPnlTxt" x="0" y="${qTop + 17}" fill="#a7f3d0" font-size="8.4" font-family="monospace" font-weight="600"></text>
            </g>

            <rect id="optHoverOverlay" x="${padL}" y="${pTop}" width="${plotW}" height="${qBot - pTop}" fill="transparent" style="cursor: ${cursorStyle};" />
        </svg>
    `;
}

function mountOptionChartInteractions() {
    const overlay = document.getElementById('optHoverOverlay');
    if (!overlay) return;
    overlay.addEventListener('mousemove', onOptChartMouseMove);
    overlay.addEventListener('mouseleave', () => {
        if (window._optPanState.dragState.active) return;
        window._optPanState.hoverIdx = null;
        clearOptionChartHighlight();
    });
    overlay.addEventListener('pointerdown', (ev) => {
        if (ev.button !== undefined && ev.button !== 0) return;
        if (!window._optChartState || !window._optChartState.canPan) return;
        ev.preventDefault();
        window._optPanState.dragState = {
            active: true,
            startX: ev.clientX,
            lastX: ev.clientX,
            accumPx: 0,
        };
        overlay.style.cursor = 'grabbing';
    });
    overlay.addEventListener('wheel', (ev) => {
        const p = window._optActiveRenderParams;
        if (!p || !Array.isArray(p.allPoints) || p.allPoints.length < 2) return;
        const isHorizontal = Math.abs(ev.deltaX) > Math.abs(ev.deltaY) || ev.shiftKey;
        if (!isHorizontal) return;
        ev.preventDefault();
        const rawDelta = Math.abs(ev.deltaX) > Math.abs(ev.deltaY) ? ev.deltaX : ev.deltaY;
        const stepBars = Math.round(-rawDelta / 16) || (rawDelta < 0 ? 1 : -1);
        const totalLen = p.allPoints.length;
        const winBars = window._optPanState.windowBars;
        const wSize = winBars === 0 ? totalLen : Math.min(totalLen, Math.max(2, winBars));
        const maxOff = Math.max(0, totalLen - wSize);
        const nextOff = Math.max(0, Math.min(maxOff, (window._optPanState.panOffset || 0) + stepBars));
        if (nextOff !== window._optPanState.panOffset) {
            window._optPanState.panOffset = nextOff;
            window._optPanState.hoverIdx = null;
            _rerenderActiveOptChart();
        }
    }, { passive: false });

    if (window._optPanState.hoverIdx !== null && window._optChartState && Array.isArray(window._optChartState.cols) && window._optChartState.cols.length > 0) {
        const clamped = Math.min(window._optChartState.cols.length - 1, Math.max(0, window._optPanState.hoverIdx));
        applyOptChartHover(clamped);
    }
}

function onOptChartMouseMove(ev) {
    if (window._optPanState.dragState.active) return;
    const st = window._optChartState;
    const svg = document.getElementById('optHistorySvg');
    if (!st || !svg || !Array.isArray(st.cols) || st.cols.length === 0) return;
    const rect = svg.getBoundingClientRect();
    if (!rect || rect.width <= 0) return;
    const svgX = ((ev.clientX - rect.left) / rect.width) * (st.W || 740);
    let bestIdx = 0;
    let bestDist = Infinity;
    for (let i = 0; i < st.cols.length; i++) {
        const d = Math.abs(st.cols[i].x - svgX);
        if (d < bestDist) {
            bestDist = d;
            bestIdx = i;
        }
    }
    window._optPanState.hoverIdx = bestIdx;
    applyOptChartHover(bestIdx);
}

function applyOptChartHover(idx) {
    const st = window._optChartState;
    if (!st || !Array.isArray(st.cols) || idx === null || idx === undefined) {
        clearOptionChartHighlight();
        return;
    }
    const col = st.cols[idx];
    if (!col || !col.pt) return;
    const pt = col.pt;
    const W = st.W || 740;
    const padL = st.padL ?? 56;
    const padR = st.padR ?? 62;
    const plotW = st.plotW ?? (W - padL - padR);
    const pTop = st.pTop ?? 26;
    const pBot = st.pBot ?? 142;
    const qTop = st.qTop ?? 176;
    const qBot = st.qBot ?? 272;
    const cx = col.x.toFixed(1);

    const grp = document.getElementById('optHoverGroup');
    const line = document.getElementById('optHoverLine');
    const dotP = document.getElementById('optHoverDotP');
    const dotS = document.getElementById('optHoverDotStk');
    const dotQ = document.getElementById('optHoverDotPnl');
    const readout = document.getElementById('optChartHoverReadout');

    const optVal = safeNum(pt.price);
    const stkVal = safeNum(pt.stock_price);

    if (grp) {
        grp.style.display = 'inline';
        if (line) {
            line.setAttribute('x1', cx);
            line.setAttribute('x2', cx);
        }

        // Bottom X-axis hovered timestamp pill
        const tBg = document.getElementById('optHoverTimeBg');
        const tTxt = document.getElementById('optHoverTimeTxt');
        const ptIso = pt.timestamp || pt.minute_utc || '';
        const shortDate = fmtShortDateOnly(ptIso);
        const shortClk = fmtClockShort(ptIso);
        const timeLbl = (shortDate && shortDate !== '--') ? `${shortDate} ${shortClk}` : shortClk;
        const pillW = Math.max(44, timeLbl.length * 5.6 + 12);
        const pillX = Math.max(4, Math.min(W - pillW - 4, col.x - pillW / 2));
        if (tBg) {
            tBg.setAttribute('x', pillX.toFixed(1));
            tBg.setAttribute('width', pillW.toFixed(1));
        }
        if (tTxt) {
            tTxt.setAttribute('x', (pillX + pillW / 2).toFixed(1));
            tTxt.textContent = timeLbl;
        }

        // Crosshair dots
        if (dotP) {
            if (col.yPrice !== null) {
                dotP.setAttribute('cx', cx);
                dotP.setAttribute('cy', col.yPrice.toFixed(1));
                dotP.style.display = 'inline';
            } else {
                dotP.style.display = 'none';
            }
        }
        if (dotS) {
            if (col.yStock !== null) {
                dotS.setAttribute('cx', cx);
                dotS.setAttribute('cy', col.yStock.toFixed(1));
                dotS.style.display = 'inline';
            } else {
                dotS.style.display = 'none';
            }
        }
        if (dotQ) {
            if (col.yPnl !== null) {
                dotQ.setAttribute('cx', cx);
                dotQ.setAttribute('cy', col.yPnl.toFixed(1));
                dotQ.setAttribute('fill', (pt.pnl_dollars ?? 0) >= 0 ? '#10b981' : '#f43f5e');
                dotQ.style.display = 'inline';
            } else {
                dotQ.style.display = 'none';
            }
        }

        // Inline floating value popout badges with edge-flip and vertical de-collision
        const placeLeft = col.x > (padL + plotW * 0.62);
        const placeTag = (bgId, txtId, anchorY, textStr, strokeCol, fillCol) => {
            const bg = document.getElementById(bgId);
            const tx = document.getElementById(txtId);
            if (!bg || !tx) return;
            if (!textStr || anchorY === null || anchorY === undefined || Number.isNaN(anchorY)) {
                bg.style.display = 'none';
                tx.style.display = 'none';
                return;
            }
            bg.style.display = 'inline';
            tx.style.display = 'inline';
            const boxW = Math.max(54, textStr.length * 5.4 + 12);
            const bx = placeLeft
                ? Math.max(padL + 3, col.x - boxW - 8)
                : Math.min(W - padR - boxW - 3, col.x + 8);
            bg.setAttribute('x', bx.toFixed(1));
            bg.setAttribute('y', anchorY.toFixed(1));
            bg.setAttribute('width', boxW.toFixed(1));
            bg.setAttribute('stroke', strokeCol || '#475569');
            tx.setAttribute('x', (bx + 6).toFixed(1));
            tx.setAttribute('y', (anchorY + 11).toFixed(1));
            if (fillCol) tx.setAttribute('fill', fillCol);
            tx.textContent = textStr;
        };

        const undSym = st.undSym || 'STK';
        const optLbl = (optVal !== null && col.yPrice !== null) ? `Opt $${optVal.toFixed(2)}` : '';
        const stkLbl = (stkVal !== null && col.yStock !== null) ? `${undSym} $${stkVal.toFixed(2)}` : '';

        const minTopY = pTop + 3;
        const maxTopY = pBot - 19;
        let yOptTag = (optLbl && col.yPrice !== null) ? Math.max(minTopY, Math.min(maxTopY, col.yPrice - 8)) : null;
        let yStkTag = (stkLbl && col.yStock !== null) ? Math.max(minTopY, Math.min(maxTopY, col.yStock - 8)) : null;

        if (yOptTag !== null && yStkTag !== null && Math.abs(yOptTag - yStkTag) < 18) {
            const gap = 19;
            const midY = (yOptTag + yStkTag) / 2;
            const hiY = Math.max(minTopY, Math.min(maxTopY - gap, midY - gap / 2));
            const loY = hiY + gap;
            if (col.yPrice <= col.yStock) {
                yOptTag = hiY;
                yStkTag = loY;
            } else {
                yStkTag = hiY;
                yOptTag = loY;
            }
        }

        placeTag('optTagOptBg', 'optTagOptTxt', yOptTag, optLbl, '#22d3ee', '#cffafe');
        placeTag('optTagStkBg', 'optTagStkTxt', yStkTag, stkLbl, '#c084fc', '#f3e8ff');

        if (!pt.pre_entry && col.yPnl !== null) {
            const dPnl = safeNum(pt.pnl_dollars) ?? 0;
            const pPnl = safeNum(pt.pnl_pct) ?? 0;
            const pnlPos = dPnl >= 0;
            const pnlLbl = `P/L ${fmtSignedDollars(dPnl)} (${pPnl >= 0 ? '+' : ''}${pPnl.toFixed(1)}%)`;
            const yPnlTag = Math.max(qTop + 3, Math.min(qBot - 19, col.yPnl - 8));
            placeTag('optTagPnlBg', 'optTagPnlTxt', yPnlTag, pnlLbl, pnlPos ? '#10b981' : '#f43f5e', pnlPos ? '#a7f3d0' : '#fecdd3');
        } else if (pt.pre_entry) {
            placeTag('optTagPnlBg', 'optTagPnlTxt', qTop + 6, 'PRE-ENTRY', '#10b981', '#6ee7b7');
        } else {
            placeTag('optTagPnlBg', 'optTagPnlTxt', null, '', '#475569', '#cbd5e1');
        }
    }

    if (readout) {
        const stkPart = stkVal !== null ? ` · Stock <strong class="text-purple-300">$${stkVal.toFixed(2)}</strong>` : '';
        const optPart = optVal !== null ? ` · Opt <strong class="text-slate-100">$${optVal.toFixed(2)}</strong>` : ' · Opt <span class="text-slate-500">--</span>';
        const hoverTsFull = fmtShortLocalTsWithYear(pt.timestamp || pt.minute_utc);
        if (pt.pre_entry) {
            readout.innerHTML = `<span class="px-1.5 py-0.5 rounded bg-emerald-950/70 text-emerald-300 border border-emerald-700/60 text-[9px] font-bold mr-1">PRE-ENTRY</span><span class="text-slate-200 font-semibold">${escSvg(hoverTsFull)}</span>${stkPart}${optPart} <span class="text-slate-500">[${escSvg(pt.source || 'pre_entry_bar')}]</span>`;
        } else {
            const dPnl = safeNum(pt.pnl_dollars) ?? 0;
            const pPnl = safeNum(pt.pnl_pct) ?? 0;
            const pDiff = safeNum(pt.price_change_dollars) ?? 0;
            const cls = dPnl >= 0 ? 'text-emerald-300' : 'text-rose-300';
            const diffTxt = optVal !== null ? ` (${pDiff >= 0 ? '+' : '-'}$${Math.abs(pDiff).toFixed(2)})` : '';
            const mvTxt = pt.market_value != null ? ` · Value <strong class="text-slate-100">$${Number(pt.market_value).toFixed(2)}</strong>` : '';
            readout.innerHTML = `<span class="text-slate-200 font-semibold">${escSvg(hoverTsFull)}</span>${optPart}${diffTxt}${stkPart}${mvTxt} · P/L <strong class="${cls}">${fmtSignedDollars(dPnl)} (${pPnl >= 0 ? '+' : ''}${pPnl.toFixed(2)}%)</strong> <span class="text-slate-500">[${escSvg(pt.source || 'poll')}]</span>`;
        }
    }
}

function clearOptionChartHighlight() {
    const grp = document.getElementById('optHoverGroup');
    const readout = document.getElementById('optChartHoverReadout');
    if (grp) grp.style.display = 'none';
    if (readout) readout.innerHTML = `<span class="text-slate-500">Hover over any minute on the chart to inspect exact option price, underlying stock price, and P/L ($ and %).</span>`;
}

