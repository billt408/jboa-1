<div align="center">

# JBOA-RSI PERMANENT CHANGELOG

### Versioned Release History Tied to `APP_VERSION` in `multiStreamRSI.py`

**Document ID:** `JBOA-RSI-CHANGELOG`  
**Versioning Policy:** `major.minor.build` (increment `build` on every `multiStreamRSI.py` modification; change `major` or `minor` only on explicit user instruction)

</div>

**Navigation:** [Overview (`README.md`)](../README.md) · **Changelog (`docs/CHANGELOG.md`)** · [Trading Algorithms & Risk](./TRADING_ALGORITHMS_AND_RISK.md) · [Option Buyer Guide](./OPTION_BUYER_GUIDE.md) · [Option Seller & Stop-Loss Guide](./OPTION_SELLER_AND_STOP_LOSS_GUIDE.md) · [Frontend Dashboard](./FRONTEND_DASHBOARD.md) · [UI Style Guide](./UI_STYLE_GUIDE.md) · [Deployment & Operations](./DEPLOYMENT_AND_OPERATIONS.md) · [Configuration & API Reference](./CONFIGURATION_AND_API_REFERENCE.md)

---

> **Append Policy (`AGENTS.md` Rule 8):** Every time `APP_VERSION` in `multiStreamRSI.py` is incremented, append a dated entry tied to the new version number below so operators can inspect the full release history directly inside the live dashboard **Docs** viewer (or by clicking the **`vX.Y.Z`** version badge in the header).

---

## `v0.1.211` — 2026-12-18

- **Resolve `Symbol/Option Price Tracker` Stuck Loading State & Harden Kinematics Snapshot Telemetry (`multiStreamRSI.py`, `lib/multistream/analytics/kinematics_snapshot.py`, `lib/multistream/web/admin_server.py`, `lib/multistream/templates/static/app.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Frontend `_getBuyRsiThreshold()` Undefined Crash & Error Recovery (`app.js`):** Fixed `_getBuyRsiThreshold()` returning `undefined` (`latestData && latestData.buy_threshold_config && safeNum(...)` bypassed `!== null` when `buy_threshold_config` was absent), which threw `TypeError: Cannot read properties of undefined (reading 'toFixed')` in `_syncTrackerCandidatesIndicators()` before table rows rendered. Added `_fetchJsonResponse()`, `_applyKinematicsResponse()`, and `_renderKinematicsConnectionState()` so invalid JSON, HTTP 500s, timeouts, or network failures replace `"Connecting to engine telemetry stream..."` with an explicit diagnostic + **`Retry Now`** prompt and fast automatic retry rather than failing silently. Decoupled slow `/api/option-history` and `/api/option-logs` fetches from stalling `/api/kinematics` / `/cli/status` rendering on startup, and hardened `renderKinematics()`, `updateBottomSymbolDropdown()`, `renderQuadrantMatrix()`, and `applyFilters()` DOM/zero-symbol guards.
  - **Backend Snapshot Sanitization & Thread-Safety (`kinematics_snapshot.py`, `admin_server.py`):** Added `_finite_float()`, `_safe_round()`, and retry-safe dict/sequence snapshot helpers (`_snapshot_dict_items()`, `_snapshot_dict_keys()`, `_snapshot_seq()`) across `build_kinematics_snapshot_data()` and `build_symbol_kinematics_history()` so non-finite floats (`NaN`/`Inf`) and concurrent `coordinator` dict mutations cannot produce invalid JSON or request failures; added single-pass `_build_trade_events_preindex()` to eliminate N-way lock/log contention during snapshot builds; wrapped `/api/kinematics`, `/api/kinematics/history`, and `/cli/status` payloads with `_sanitize_json_payload()` and `Cache-Control: no-store` plus structured JSON 500 error responses. Zero changes to `lib/parms.ini` or live trading/risk logic.

## `v0.1.210` — 2026-12-18

- **Exclude `SQQQ` from Regular `OptionBuyer` Tracker Candidates Unless Eligible for `SqqqBuyer` (`multiStreamRSI.py`, `lib/multistream/analytics/kinematics_snapshot.py`, `lib/multistream/web/admin_server.py`, `lib/multistream/templates/static/app.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Backend Candidate Gate & Log Isolation (`kinematics_snapshot.py`, `admin_server.py`):** Included `sqqq_tracking_market` and `sqqq_buyer_config` in `build_kinematics_snapshot_data()` (`/api/kinematics`) and gated `cand_syms` lookup (`include_candidate_logs=1`) so when `SQQQ_BUY_ENABLED = True`, `SQQQ_BUY_PURCHASE_SYMBOL` (`SQQQ`) is excluded from generic `OptionBuyer` candidate log queries unless `SqqqBuyer`'s `evaluate_negative_buy_gate()` (`tracking_symbol < 0` vs. `prev_close`) passes; also prevented `OPTION_BUYER` log entries from surfacing for `SQQQ` in `_read_merged_latest_buy_decisions()`.
  - **Dashboard Candidate Filtering (`app.js`):** Added `_syncSqqqTrackingState()` and `_isSqqqCandidateAllowed()` and updated `_isRsiBuyCandidate()` so `SQQQ` no longer increments `Active Candidates` / `Candidate N`, gets highlighted with a candidate border, or expands a `BUY LOG` sub-row (`sqqq_tracking_not_negative`) when `QQQ >= 0`, surfacing as a candidate only when `[sqqq_buyer]` is enabled and `tracking_symbol < 0`. Zero changes to `lib/parms.ini` or live trading/risk logic.

## `v0.1.209` — 2026-12-18

- **Include Multi-Day / Overnight Closed Trades & Per-Trade Details in `Analyze Daily P/L` (`multiStreamRSI.py`, `lib/multistream/analytics/day_analysis.py`, `lib/multistream/templates/static/analytics_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Realized Close-Day Dataset (`day_analysis.py`):** Fixed `Analyze Daily P/L` reporting `No Single Days · 0 days · 0 trades` / `No Single-Day Closed Trades Found` when an account only had multi-day/overnight closed trades (`b_day != s_day`, which showed up in `All Trades (N)` but were excluded by `available_dates`'s `b_day == s_day` filter). `analyze_day_trades()` now returns `daily_pnl_dates` aggregating all non-dry-run closed trades (same-day + overnight holds) by US/Eastern close day (`sell_date`), alongside `range_from`, `same_day_count`, `multiday_count`, and per-trade summary details (`contract`, `buy_date`, `sell_date`, `entry_price`, `exit_price`, `pnl_dollars`, `pnl_pct`, `exit_reason`), while keeping `available_dates` intact for `Single Days:` chips.
  - **Daily P/L Chart, Breakdown & Drilldown Scope (`analytics_modals.js`):** Updated `Analyze Daily P/L` (`_analyzeDayDailyPnlDates`, `renderAnalyzeDailyPnlModal()`, `renderAnalyzeDayQuickDates()`) to plot `daily_pnl_dates`, display multi-day badges and inline closed-trade details in the breakdown table, and automatically stage each row's full `[range_from, date]` hold span on **`Overall →`** / **`Ratchet →`** drilldowns. Zero changes to `lib/parms.ini` or live trading/risk logic.

## `v0.1.208` — 2026-12-17

- **Point-in-Time Portfolio & Option-Chain Evaluation for Historical Bars in `Visualize Buy` / `Visualize SQQQ` (`multiStreamRSI.py`, `lib/multistream/analytics/visualize_buy.py`, `lib/multistream/templates/static/visualize_buy.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Point-in-Time Gate 8 Evaluation (`visualize_buy.py`, `visualize_buy.js`):** Fixed earlier intra-day bars (such as executed `★ BUY` / `QUALIFIED_SUBMITTED` bars) incorrectly showing **`GATE 8: FAIL ✗ HELD · Blocked: holding_underlying`** and **`CLOSE ~ (8/9)`** when the position remained open at the current live edge. `_evaluate_bar_gates()` now applies live portfolio caps, duplicate-underlying checks, cooldown, and cached option-chain spread checks strictly on the live-edge bar (`is_live_edge`), while reconstructing prior open-contract timelines (`open_at_bar`, `holding_at_bar`, `cooldown_at_bar`) point-in-time for earlier bars and honoring `QUALIFIED_SUBMITTED` / submitted buy events as `PASS`. `_buildRightGateCardsData()` mirrors those per-bar counts in Gate 8 tags and labels Gate 9's footer **`Current live chain:`** when inspecting historical bars. Zero changes to `lib/parms.ini` or live trading/risk logic.

## `v0.1.207` — 2026-12-17

- **Preserve `★ Buy` Submission Markers Alongside Canceled Orders & Shrink `⊘` Marker (`multiStreamRSI.py`, `lib/multistream/trackers/history_tracker.py`, `lib/multistream/trackers/history_backfill.py`, `lib/multistream/engine/coordinator.py`, `lib/multistream/analytics/kinematics_snapshot.py`, `lib/multistream/analytics/visualize_buy.py`, `lib/multistream/chart_renderer.py`, `lib/multistream/templates/static/visualize_buy.js`, `lib/multistream/templates/static/charts.js`, `lib/multistream/templates/static/app.js`, `lib/multistream/templates/dashboard.html`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Restored `★ Buy` Markers for Open & Canceled Buy Orders:** Captured `submitted_at_utc` across live cancellations (`coordinator.py`, `history_tracker.py`), broker backfill (`history_backfill.py`, including working `open_orders_history`), and disk persistence (`open_orders_history` + `canceled_orders_history`). Updated `_gather_symbol_trade_events()` (`kinematics_snapshot.py`) and `app.js` / `visualize_buy.js` to reconstruct and display `★ Buy` submission stars at `submitted_at` (with `BUY SUBMITTED (CANCELED)` / `BUY WORKING (OPEN)` tooltips and `★ BUY` + `⊘ CANCELED` badges) alongside `⊘` cancel markers without affecting open/closed positions, P/L, or `OptionSeller` hold duration. Also included cancel-only sessions in `Visualize Buy` `available_dates` and enabled `OPTION_*_ANALYSIS` parsing in `_parse_single_trade_log_file()`.
  - **Smaller, Unified Hollow Bright Red `⊘` Cancel Marker:** Shrunk the hollow red `⊘` SVG circle/slash in `Visualize Buy` / `Visualize SQQQ` (`r=3.6`, legend `w-2.5 h-2.5`) and unified the **3-Panel Synchronized Kinematic Crossover Chart** (`charts.js`, `dashboard.html`) and pure-Python PNG renderer (`chart_renderer.py`) from slate-grey stars to the matching compact hollow bright red `⊘` marker. Zero changes to `lib/parms.ini` or live trading/risk logic.

## `v0.1.206` — 2026-12-17

- **Distinct Hollow Bright Red `⊘` Canceled-Order Marker & Legend in `Visualize Buy` / `Visualize SQQQ` (`multiStreamRSI.py`, `lib/multistream/templates/static/visualize_buy.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - Replaced slate-grey cancel stars (`#94a3b8`) on Band 1 with a hollow bright red `⊘` SVG marker (`#ff3b30` stroke + matching vertical guide line) so canceled/unfilled orders are immediately distinguishable from executed `★` fills.
  - Added a matching hollow bright red `⊘ Canceled` item to `#vizBuyChartLegend` and `⊘ CANCELED` status badges in the hover readout and minute-by-minute proximity table. Zero changes to `lib/parms.ini` or live trading/risk logic.

## `v0.1.205` — 2026-12-17

- **Standard Cyan Color Scheme on `Visualize SQQQ` Buttons (`multiStreamRSI.py`, `lib/multistream/templates/dashboard.html`, `docs/FRONTEND_DASHBOARD.md`):**
  - Updated all `Visualize SQQQ` buttons (Engine Details SQQQ Buyer card, Contracts Workspace SQQQ Buyer block, Tracker toolbar `#btnTrackerVisualizeSqqq`, Option Telemetry Last SQQQ Order row, and Drilldown modal header `#btnOptHeaderVisualizeSqqq`) from violet to the dashboard's standard cyan action button palette (`bg-cyan-500/15 hover:bg-cyan-500/30 text-cyan-300 border border-cyan-500/35`) matching `Visualize Trades`. Zero changes to `lib/parms.ini` or live trading/risk logic.

## `v0.1.204` — 2026-12-16

- **Dual-Timezone (`PST` + `ET`) Entry Window in `Visualize Buy` / `Visualize SQQQ` (`multiStreamRSI.py`, `lib/multistream/analytics/visualize_buy.py`, `lib/multistream/templates/static/visualize_buy.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Gate 1 & Backend Conversion (`visualize_buy.py`):** Added `_convert_et_hhmm_to_display()` and `_format_entry_window_labels()` to include converted display-timezone bounds (e.g., `06:45–12:15 PST`) alongside `entry_window_start_et`–`entry_window_end_et` (`09:45–15:15 ET`) and dual-clock `actual`/`detail` strings on every evaluated bar's `entry_window` gate without altering canonical `outside_entry_window_et(...)` log tokens or live trading rules.
  - **Chart Inspect Header, Gate 1 & Shading (`visualize_buy.js`):** Updated `#vizBuySummaryBanner`, `#vizBuyHoverReadout`, `#vizBuyRightHint`, and `#vizBuyGateCard_entry_window` to show both active display time and Eastern Time (`12:59 PST (15:59 ET)`), added an inline `#vizBuyChartWindowBadge` (**`Window: 06:45–12:15 PST (09:45–15:15 ET)`**) in the inspect chart header, and shaded out-of-window intervals on the SVG chart. Zero changes to `lib/parms.ini` or live buy/risk logic.

## `v0.1.203` — 2026-12-16

- **Remove `Visualize SQQQ` From Regular `Option Buyer` / `Option Seller` Drilldown Menu (`multiStreamRSI.py`, `lib/multistream/templates/static/trade_modals.js`, `lib/multistream/templates/dashboard.html`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Symmetrical Scope Isolation (`trade_modals.js`, `dashboard.html`):** Defaulted `#btnOptDrilldownVisualizeSqqq` (**`Visualize SQQQ`**) to `hidden` and toggled it strictly inside `_applyOptionDrilldownHeaderShell()`, so **`Option Buyer`** / **`Option Seller`** drilldown panels show **`Visualize Trades`** without **`Visualize SQQQ`**, while **`SQQQ Buyer`** drilldown panels show **`Visualize SQQQ`** without **`Visualize Trades`**. Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.202` — 2026-12-16

- **Remove `Visualize Trades` From `SQQQ Buyer` Drilldown Menus (`multiStreamRSI.py`, `lib/multistream/templates/static/trade_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **SQQQ-Specific `Actions ▾` Menus (`trade_modals.js`):** Hid **`Visualize Trades`** (`#btnOptDrilldownExitMap`) inside the header `Actions ▾` menu whenever `#optionDrilldownModal` is in `SQQQ Buyer` scope (`optionDrilldownScope === 'sqqq'`, leaving **`Visualize SQQQ`** pinned at the top while restoring **`Visualize Trades`** in generic `Option Buyer` / `Option Seller` views), and replaced **`Visualize Trades`** inside `#optDynCardActionsMenu` on open SQQQ contracts with **`Visualize SQQQ`**. Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.201` — 2026-12-16

- **Scope Option Drilldown Panel to `SQQQ Buyer` & Surface Direct `Visualize SQQQ` Entry Points (`multiStreamRSI.py`, `lib/multistream/templates/static/trade_modals.js`, `lib/multistream/templates/dashboard.html`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Dedicated `SQQQ Buyer` Drilldown Scope (`trade_modals.js`, `dashboard.html`):** Clicking any **`SQQQ Buyer`** card or **`Inspect SQQQ Contracts`** entry now invokes `openOptionDrilldown('sqqq_buyer', ...)` (`optionDrilldownScope = 'sqqq'`), displaying **`SQQQ Buyer (1m Sync) — Open Contracts`** / **`Closed Contracts`** with a violet status dot, `[sqqq_buyer]` subtitle (`inverse QQQ < 0 · ignores open gate`), `SQQQ`-filtered Open/Closed tab counts, contracts list, and aggregate P/L summary, `SQQQ`-tailored empty-state messaging + direct **`Open Realtime Visualize SQQQ →`** CTA, `SQQQ Only · Show All` scope toggle (`toggleOptionDrilldownScope()`), and `streamFilter: 'SQQQ'` log deep-linking (`openOptionLogsFromDrilldown()`).
  - **Direct Header & Action Menu Access (`dashboard.html`, `trade_modals.js`):** Added `#btnOptHeaderVisualizeSqqq` (**`Visualize SQQQ`**) directly beside **`Actions ▾`** inside `SQQQ Buyer` drilldown headers, promoted `#btnOptDrilldownVisualizeSqqq` to the top of `#optHeaderActionsMenu` when in `SQQQ Buyer` scope, and added **`Visualize SQQQ`** (`openVisualizeSqqqModal()`) to `Contract Details` **`Inspect Actions ▾`** (`_buildContractLedgerInspectDropdown`) for `SQQQ` contracts. Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.200` — 2026-12-15

- **Add Realtime `Visualize SQQQ` Panel & Multi-Entry Navigation Links (`multiStreamRSI.py`, `lib/multistream/analytics/visualize_buy.py`, `lib/multistream/web/admin_server.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/visualize_buy.js`, `lib/multistream/templates/static/app.js`, `lib/multistream/templates/static/trade_modals.js`, `docs/CONFIGURATION_AND_API_REFERENCE.md`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Dedicated `/api/visualize-sqqq` Endpoint & `build_visualize_sqqq_payload()` (`visualize_buy.py`, `admin_server.py`):** Added `GET /api/visualize-sqqq` (plus `?mode=sqqq` on `/api/visualize-buy`) defaulting cleanly to `[sqqq_buyer] purchase_symbol` (`SQQQ`), binding the `SQQQ_BUYER` router, resolving live snapshots from `coordinator.sqqq_tracker` when tracking custom symbols, and returning `is_sqqq_view=True` even when `[sqqq_buyer] enabled = false`.
  - **Realtime `Visualize SQQQ` Workspace (`visualize_buy.js`, `trade_modals.js`):** Added `openVisualizeSqqqModal()` opening directly in **Realtime Today** mode (auto-polling every 5s with `5s | 1m` cadence switcher, `1m` countdown, violet pulsing live status dot, **`Visualize SQQQ & Active [sqqq_buyer] Map`** header, inverse `QQQ (< 0)` and bypassed `vs Open` chips, header `Change` lookback date prompt, `Buy Now! · SQQQ`, and `Buy/Sell Log · SQQQ` pre-filtering `streamFilter: 'SQQQ'`).
  - **One-Click Navigation Entry Points (`dashboard.html`, `app.js`):** Added **`Visualize SQQQ`** buttons/menu entries inside the top Header **`Actions ▾`** menu (`#btnVisualizeSqqqHeader`), Hub & Legacy **`SQQQ Buyer`** cards, **Contract Details** `Contract Actions ▾` & `SQQQ Buyer` execution block, **Symbol/Option Price Tracker** toolbar (`#btnTrackerVisualizeSqqq`) and `SQQQ` row `Actions ▾` dropdown, and **Option Drilldown** `Actions ▾` menu (`#btnOptDrilldownVisualizeSqqq`). Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.199` — 2026-12-15

- **Add Dedicated `SQQQ Buyer` Automated Task, `[sqqq_buyer]` Config, Inverse Gating, Analytics & Dashboard Panels (`multiStreamRSI.py`, `lib/parms.ini`, `lib/multistream/ini_parser.py`, `lib/multistream/parms_snapshots.py`, `lib/multistream/parms_watcher.py`, `lib/multistream/config.py`, `lib/multistream/trackers/market_trackers.py`, `lib/multistream/trackers/history_tracker.py`, `lib/multistream/execution/buyer.py`, `lib/multistream/execution/__init__.py`, `lib/multistream/analytics/option_logs.py`, `lib/multistream/analytics/visualize_buy.py`, `lib/multistream/web/admin_server.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/app.js`, `lib/multistream/templates/static/trade_modals.js`, `lib/multistream/templates/static/visualize_buy.js`, `docs/CONFIGURATION_AND_API_REFERENCE.md`, `docs/OPTION_BUYER_GUIDE.md`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Single New Config Section & Symbol Ownership Split (`lib/parms.ini`, `config.py`, `ini_parser.py`, `parms_watcher.py`, `parms_snapshots.py`, `multiStreamRSI.py`):** Added **1 new `[sqqq_buyer]` section** (`enabled = true`, `tracking_symbol = QQQ`, `purchase_symbol = SQQQ`) while inheriting all other buy/risk/sizing/contract parameters from `[option_buyer]` and `[general]`. When `enabled = true`, `load_settings()` automatically merges `purchase_symbol` into tracked `symbols`, `SqqqBuyer` (`SQQQ_BUYER`) exclusively evaluates/buys `purchase_symbol` (and manages its unfilled limit cancellations), and regular `OptionBuyer` automatically excludes `purchase_symbol` while continuing to evaluate `QQQ` and all other `target_symbols` untouched.
  - **Inverse Benchmark Gate & Ignored Intraday Open Gate (`market_trackers.py`, `buyer.py`, `visualize_buy.py`):** Added `NasdaqMarketTracker.evaluate_negative_buy_gate()` and `coordinator.sqqq_tracker` so `SqqqBuyer` always ignores `[general] nasdaq_must_be_positive` and unconditionally enforces `tracking_symbol` (`QQQ`) **strictly negative vs. previous trading day's close** (`diff < 0.0`, logging `sqqq_tracking_not_negative`), while completely ignoring `[general] nasdaq_must_be_above_open`. Updated `Visualize Buy` to reflect **`INVERSE (< 0)`** (`GATE 6`) and **`IGNORED (SQQQ)`** (`GATE 7`) when inspecting `SQQQ`.
  - **Isolated Summary Metrics, Audit Logs & Dashboard UI Panels (`history_tracker.py`, `option_logs.py`, `admin_server.py`, `dashboard.html`, `app.js`, `trade_modals.js`, `visualize_buy.js`):** Added per-symbol filtering (`include_symbols`/`exclude_symbols`) on `OptionContractHistoryTracker.get_buyer_summary()`, tagged `buyer_source=SQQQ_BUYER` audit logs (`GET /api/option-logs?stream=SQQQ`), published `/cli/status` `sqqq_buyer` and `sqqq_tracking_market`, added **`SQQQ Buyer`** cards across **Engine Details**, **Contract Details**, and **Legacy Main Panel**, added **`SQQQ Buyer`** filtering and violet `SQQQ` badges in **Option Logs**, **Log Details**, **Option Drilldown**, and **Tracker** candidate sub-rows, and routed **`Buy Now!`** cleanly to `SqqqBuyer` when targeting `SQQQ`.

## `v0.1.198` — 2026-12-15

- **Live `[dashboard] password` Reload From `parms.ini` & Automatic Session Invalidation (`multiStreamRSI.py`, `lib/multistream/config.py`, `lib/multistream/web/tls_auth.py`, `lib/multistream/web/admin_server.py`, `lib/multistream/templates/static/app.js`, `docs/FRONTEND_DASHBOARD.md`, `docs/CONFIGURATION_AND_API_REFERENCE.md`):**
  - **Live On-Disk Auth Reader (`config.py`, `tls_auth.py`):** Added `_read_dashboard_auth_config_from_ini(..., raise_on_error=True)` and wired `AdminTlsAuthMixin._refresh_live_auth_credentials()` (`_is_auth_active()`, `_password_fingerprint()`, `_verify_password()`) to check `[dashboard] auth_enabled` and `password` directly from `parms.ini` on disk (`force_reload=True` on `/login`, `/auth/login`, `X-Dashboard-Password`, and after `POST /api/parms/ini`; `2.0s` + `(mtime_ns, size)` stat cache on background polls so Windows bind mounts and Linux containers pick up external edits without restarting). Read/parse errors or empty truncated writes fail closed and retain the previous valid credentials.
  - **Automatic Session Invalidation & Lockout Reset (`tls_auth.py`, `admin_server.py`, `app.js`):** Whenever `[dashboard]` password changes (or auth is disabled) on disk, all active session tokens in `_active_sessions` are cleared immediately, prior `_auth_failures` lockouts clear when the password hash actually rotates so operators who locked themselves out and edited `parms.ini` can unlock immediately, stale sessions return HTTP `401` (`reason="password_changed"`) or `302 /login?reason=password_changed`, and both `window.fetch` and `_sendActivityHeartbeat()` redirect cleanly to `/login?reason=password_changed`. Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.197` — 2026-12-15

- **Fix Symbol/Option Price Tracker Row `Actions ▾` Drop-Down Menu (`multiStreamRSI.py`, `lib/multistream/templates/static/trade_modals.js`, `lib/multistream/templates/static/app.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **`document.body` Portaling & Outside-Click / Escape Lifecycle (`trade_modals.js`):** Updated `_positionFloatingActionMenu()`, `closeAllActionMenus()`, `toggleActionMenu()`, and global click/scroll/resize handlers so floating table menus (`data-action-menu-float="true"`, including Symbol/Option Price Tracker `rowActionsMenu_cons_*` / `rowActionsMenu_stream_*` and Contract Details `wsContractInspectMenu_*`) portal cleanly onto `document.body` with explicit `position: fixed; display: block; z-index: 120` layout styles (escaping `overflow-hidden` / `overflow-y-auto` table wrappers, auto-flipping upward when near the viewport bottom, recognizing clicks inside portaled `[data-action-menu]` nodes, and restoring cleanly into their trigger wrappers on close without orphaned DOM nodes).
  - **Poll-Safe Menu Persistence & Action Cell Click Isolation (`app.js`, `trade_modals.js`):** Added `syncOpenFloatingActionMenuAfterRender()` and `suppressActionMenuScrollClose()`, prevented `tbody.innerHTML` / `renderContractWorkspaceLedger()` refreshes from destroying or duplicate-ID-shadowing an open portaled menu or closing it during programmatic `scrollTop` restoration, stopped row-selection click bubbling (`onclick="event.stopPropagation()"`) on Actions `<td>` cells, and deduplicated stream-row menu IDs. Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.196` — 2026-12-15

- **Fix Missing & Intermittent Candidate `BUY LOG` Rows on Symbol/Option Price Tracker (`multiStreamRSI.py`, `lib/multistream/execution/buyer.py`, `lib/multistream/analytics/option_logs.py`, `lib/multistream/analytics/__init__.py`, `lib/multistream/web/admin_server.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/app.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Default-Enabled Toggle & Windows/Container File-Stat Resilience (`dashboard.html`, `app.js`, `option_logs.py`, `buyer.py`):** Enabled `candidateBuyRowsEnabled` by default on fresh browser origins (`localStorage` persists opt-out `'0'`; updated `#btnCandidateToggle` `aria-pressed="true"`), added an instant thread-safe `OptionBuyer.latest_buy_decisions` snapshot merged with disk logs inside `admin_server.py` (`_read_merged_latest_buy_decisions`), sanitized newlines/tabs in logged `reason=` strings so single-line log regex parsing never breaks, bypassed empty `st_size == 0` stat-cache poisoning on Windows/Docker bind mounts in `_load_cached_option_log_file()`, and stopped skipping the newest active buyer log file via `mtime_cutoff`.
  - **Eliminate Intermittent Poll Races & Clock/Timezone Skew (`admin_server.py`, `option_logs.py`, `app.js`):** Exposed authoritative server `today_start_ms` (`display_today_start_epoch()`) on `/api/kinematics` and `/api/option-logs/latest-buy` and clamped future-skewed `start_epoch` queries, aligned frontend `_getTodayStartMs()` to server clock + `displayTzIana`, added sequence guards across concurrent `fetchAllData()` and `_fetchTracker5sSnapshot()` polls, switched `_applyCandidateBuyDecisionsPayload()` to monotonic per-symbol merging, guarded candidate RSI parsing against non-finite values, and added throttled auto-fetch (`_maybeFetchMissingCandidateLogs()`) when active candidates lack a cached sub-row. Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.195` — 2026-12-15

- **Fix `parms.ini` Save Error (`[Errno 16] Device or resource busy`) Inside Windows/Linux Containers (`multiStreamRSI.py`, `lib/multistream/ini_parser.py`, `lib/multistream/parms_watcher.py`):**
  - **Root Cause:** When running inside a Docker/Podman container on Windows (or Linux) with `parms.ini` single-file bind-mounted (e.g., `-v C:\...\parms.ini:/home/jboa/app/src/parms.ini`), saving via temp file + `os.replace()` fails with `[Errno 16] Device or resource busy` (`EBUSY`) because Linux cannot `rename()` over an active file mountpoint.
  - **Atomic-or-In-Place Helper (`write_bytes_atomic_or_inplace`):** Added `write_bytes_atomic_or_inplace()` in `ini_parser.py` and wired it into both `save_parms_ini_with_secret_preservation()` (`Edit parms.ini` modal) and `update_chart_capture_ini_file()` (`[chart_capture] enabled` toggles). On `EBUSY`, `EXDEV`, `EPERM`, `EACCES`, or `EROFS` (when the mounted target file itself is writable), it falls back cleanly to in-place `r+b` overwrite + `truncate()` + `fsync()` and unlinks any temporary file, updating the host `parms.ini` without altering the mountpoint. Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.194` — 2026-12-14

- **Fix `Visualize Buy` `get_option_log_date_counts` ImportError & Auto-Consolidate Skipped Releases (`multiStreamRSI.py`, `lib/multistream/analytics/visualize_buy.py`, `sh/download_release.sh`):**
  - **Resilient Date-Count Lookup (`visualize_buy.py`):** Replaced the hard top-level import `from lib.multistream.analytics.option_logs import get_option_log_date_counts` with module-level attribute resolution (`getattr(_option_logs_mod, "get_option_log_date_counts", None)`) plus an automatic `read_option_analysis_logs(...)` fallback, and guarded `NASDAQ_MUST_BE_ABOVE_OPEN` via `getattr` so `Visualize Buy` never fails with `ImportError` if `v0.1.192` files were not deployed before `v0.1.193`.
  - **Automatic Skipped-Release Catch-Up (`sh/download_release.sh`):** Updated `download_release.sh` to detect the currently installed `APP_VERSION` in `multiStreamRSI.py` and automatically expand deploy downloads to include any skipped intermediate releases (e.g., deploying `v0.1.194` onto a host still on `v0.1.191` automatically consolidates `v0.1.192..v0.1.194`). Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.193` — 2026-12-14

- **Add Separate `QQQ` Intraday Open / Gap-Fade Entry Gate (`[general] nasdaq_must_be_above_open`) & Track Separately Across All UI Panels (`multiStreamRSI.py`, `lib/parms.ini`, `lib/multistream/config.py`, `lib/multistream/parms_watcher.py`, `lib/multistream/parms_snapshots.py`, `lib/multistream/trackers/market_trackers.py`, `lib/multistream/execution/buyer.py`, `lib/multistream/web/admin_server.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/app.js`, `lib/multistream/analytics/visualize_buy.py`, `lib/multistream/templates/static/visualize_buy.js`):**
  - **Config & Validation (`lib/parms.ini`, `config.py`, `parms_watcher.py`, `parms_snapshots.py`):** Added `[general] nasdaq_must_be_above_open = true` in `lib/parms.ini` (code/env `NASDAQ_MUST_BE_ABOVE_OPEN` fallback `false`), registered it in `ParmsWatcher` hot-reload validation and redacted `parms_snapshots`, and exposed it via `/cli/status` (`option_buyer.nasdaq_must_be_above_open`) and `window.__DASHBOARD_CONFIG__.nasdaqMustBeAboveOpen`. Leaves `[general] nasdaq_must_be_positive` (`current > prev_close`) and CALL-only order routing completely untouched.
  - **Dedicated 09:30 ET RTH Open Capture & Enforcement (`market_trackers.py`, `buyer.py`):** Added dedicated `_fetch_today_rth_open_sync()` (`yfinance` / `Alpaca` / `MinuteCoordinator` / `Tastytrade` quote) so `NasdaqMarketTracker` always captures today's `09:30 ET` RTH open independently of `prev_close`, logs `NASDAQ_OPEN_PRICE` and `open_price=`/`open_diff=`/`open_diff_pct=`/`above_open=`/`open_gate_enabled=` on every `NASDAQ_MINUTE` line, and exposes `evaluate_above_open_gate()` (`nasdaq_above_open` / `nasdaq_below_open`). `OptionBuyer` enforces `evaluate_above_open_gate()` separately from `evaluate_buy_gate()`, rejecting gap-up intraday fades (`QQQ <= 09:30 open`) even when `QQQ > prev_close`.
  - **Separate Tracking Across All Dashboard Panels & `Visualize Buy` (`dashboard.html`, `app.js`, `visualize_buy.py`, `visualize_buy.js`):** Added `#nasdaqOpenHeaderBadge`, `#hubTelemetryNasdaqOpenRow` / `#telemetryNasdaqOpenRow`, and companion `.nasdaq-open-panel-chip` (`vs Open $...`) badges across every workspace card and modal header; updated Symbol Tracker candidate/header pills to distinguish `QQQ Blocked` (`prev_close`), `QQQ < Open` (`09:30 open`), and `QQQ < Close & Open`; and added `#vizBuyNasdaqOpenChip` plus **`GATE 7` (`nasdaq_open` · `G7 NQ Open` · `vsOpen ...`)** inside `Visualize Buy` (`9` total gates, keeping `GATE 6` prev-close separate).

## `v0.1.192` — 2026-12-14

- **Optimize `Visualize Buy & Active parms.ini Map` Loading & Refresh Speed (`multiStreamRSI.py`, `lib/multistream/analytics/option_logs.py`, `lib/multistream/analytics/kinematics_snapshot.py`, `lib/multistream/analytics/visualize_buy.py`, `lib/multistream/templates/static/visualize_buy.js`):**
  - **Incremental Log & Summary Caching (`visualize_buy.py`, `option_logs.py`, `kinematics_snapshot.py`):** Added thread-safe LRU incremental/tail caches (`_MINUTE_SUMMARY_NQ_CACHE`, `_NASDAQ_LOG_CACHE`) to `_build_nasdaq_minute_map()` so unchanged files incur zero disk reads/JSON parses and growing active logs only seek/parse newly appended lines. Added `get_option_log_date_counts()` in `option_logs.py` and `_fast_count_bar_dates_for_symbol()` for fast `dates_only=1` modal opening, bounded BUY/SELL option log queries in `build_visualize_buy_payload()` to the selected `day_start_ep..day_stop_ep` window instead of scanning full multi-day history, added per-file LRU caching + `target_symbol` filtering in `_read_logged_submitted_trade_events()`, and memoized timestamp/minute parsing (`@lru_cache`).
  - **Client Request Cancellation & Short-TTL Cache (`visualize_buy.js`):** Added `AbortController` cancellation + request sequencing for `dates_only` and full telemetry fetches, an in-flight guard for 5-second live polling, and a short-TTL per-`(symbol, date, cadence)` client cache (`viewCache`) for snappy symbol/date/cadence switching with background refresh. Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.191` — 2026-12-14

- **Fix `5s` Resolution Toggle Not Responding in Dynamic Exit Rules Modal (`multiStreamRSI.py`, `lib/multistream/templates/static/trade_modals.js`):**
  - **Root Cause (`setDynamicExitMapResolution`):** Clicking `5s (<count>)` (or `1m`) in the **Live P/L % Threshold Ladder** header checked `_findSelectedDynExitContract ? _findSelectedDynExitContract() : null`, which threw `ReferenceError: _findSelectedDynExitContract is not defined` before updating `_dynExitMapResolution` or re-rendering the modal. Replaced that lookup with `_buildDynExitTargetOptions()` and `_resolveDynExitOption(opts, _dynExitMapSelectedTarget)` so switching between `1m` bars and recorded `5s` live ticks (plus the `Full` / `15m` / `5m` zoom controls) works immediately. Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.190` — 2026-12-14

- **Fix Option Buyer Drilldown Stuck Loading on Main Hub & Pre-Sync `/api/option-history` (`multiStreamRSI.py`, `lib/multistream/web/admin_server.py`, `lib/multistream/templates/static/app.js`, `lib/multistream/templates/static/trade_modals.js`):**
  - **Main Hub Pre-Hydration & Count Reconciliation (`app.js`):** Updated `fetchAllData()` so `needOptionHistorySync` includes `!latestOptionHistory` (hydrating `latestOptionHistory` on the Main Hub instead of waiting for the Contract Details workspace or modal), added cache-busting (`_ts`), and updated `renderStatusMetrics()` to trigger a background `fetchOptionHistory` whenever `latestOptionHistory` is missing or its `open_contracts` / `closed_contracts` counts diverge from `/cli/status`.
  - **Immediate Drilldown Shell, Cached Render, & Drag-Lock Reset (`trade_modals.js`):** Added `_applyOptionDrilldownHeaderShell()`, updated `openOptionDrilldown()` and `switchOptionDrilldownMode()` to always clear stale `_optPanState` drag flags (`dragState.active`, `rangeDragging`), render cached `latestOptionHistory` immediately when available, and harden `fetchOptionHistory()` with request sequencing (`_optHistoryReqSeq`), `_fetchWithTimeout(..., 15000)`, automatic retry once after `350ms`, and an explicit error fallback with a **Retry** button (`_renderOptionHistoryLoadError()`) instead of leaving `Loading contracts...` indefinitely.
  - **Backend JSON & Error Hardening (`admin_server.py`):** Added `_sanitize_json_payload()` to convert non-finite floats (`NaN`/`Inf`) to `None`, wrapped `/api/option-history` and `/api/option-history/refresh` snapshot serialization in `try/except` with logging, and added `Cache-Control: no-store` response headers. Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.189` — 2026-12-14

- **Add `Buy Now!` Button to `Visualize Buy` & Slow-Blink Color Rotation for Temporary Info Messages (`multiStreamRSI.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/dashboard.css`, `lib/multistream/templates/static/visualize_buy.js`, `lib/multistream/templates/static/app.js`, `lib/multistream/templates/static/analytics_modals.js`, `lib/multistream/templates/static/trade_modals.js`):**
  - **`Buy Now!` Inside `Visualize Buy` (`visualize_buy.js`, `app.js`):** Added the urgent glowing `Buy Now! · <SYMBOL>` button (`#btnVizBuyNow` with `DRY` badge support when `dry_run=true`) to the `Inspect Kinematics & Minute Buy-Threshold Overlay` toolbar to the right of the window timeframe selector (`20m`–`6.5h`). Extended `openBuyNowConfirmModal(explicitSym, fallbackRec)` so clicking `Buy Now!` inside `Visualize Buy` opens the `Buy Now!` confirmation modal for the modal's active symbol (`state.symbol`) cleanly above `#visualizeBuyModal`, displays an in-modal confirmation banner (`#vizBuyBuyNowBanner`) upon submission, guards `Escape` key handling while `#buyNowConfirmModal` or `#optionLogsModal` is open, and refreshes `Visualize Buy` telemetry.
  - **Slow-Blink + Standard Color Rotation for Temporary Informational Messages (`dashboard.css`, `dashboard.html`, `visualize_buy.js`, `app.js`, `analytics_modals.js`, `trade_modals.js`):** Added `.temp-info-blink` (`tempInfoBlinkColorRotate`, `7.5s` smooth opacity pulse cycling across sky cyan, emerald, amber, indigo, and rose) and applied it to temporary loading, scanning, fetching, checking, connecting, restarting, and awaiting-telemetry messages across the dashboard and modals (automatically removing it once background actions complete). Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.188` — 2026-12-14

- **Distinguish Bounce-Lookback RSI Dots in Cyan Instead of Green (`multiStreamRSI.py`, `lib/multistream/analytics/visualize_buy.py`, `lib/multistream/templates/static/visualize_buy.js`):**
  - **Reserve Green Strictly for `RSI <= rsi_low` (`via_bounce`, `_buildSvgChart`):** Added `via_bounce` to `gates.rsi_entry` in `visualize_buy.py` and updated Band 3 RSI vertex dots so direct oversold bars (`RSI <= rsi_low`) remain green (`#10b981`), bounce-lookback passes (`rsi_low < RSI <= bounce_rsi_max` within `oversold_lookback_minutes`) render in cyan (`#22d3ee`, matching the `Bounce <= 45` line), `CLOSE` bars render in amber (`#f59e0b`), and `FAIL` bars render in purple (`#c084fc`), with hover `<title>` tooltips and matching cyan `BNC` table chips. Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.187` — 2026-12-14

- **Color-Match Band 2 `v`/`a` Header & Add Band 3 `SELL` Threshold Label (`multiStreamRSI.py`, `lib/multistream/templates/static/visualize_buy.js`):**
  - **Matched `VELOCITY (v)` & `ACCEL (a)` Colors (`_buildSvgChart`):** Styled `VELOCITY (v)` in sky blue (`#38bdf8`) and `ACCEL (a)` in orange (`#fb923c`) inside the Band 2 header so they directly match the solid velocity and dashed acceleration lines below.
  - **Labeled `SELL` Overbought Threshold on Band 3 & Legend:** Included `rsi_high` in Band 3 domain scaling, added a subtle rose overbought shading band and dashed line with a `SELL <rsi_high>` right-axis label (`#fb7185`, suppressing the top `rMax` label only when within `11px` to prevent overlap), and added `SELL >= <rsi_high>` to the chart legend. Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.186` — 2026-12-14

- **Always Plot Per-Minute RSI Dots on Band 3 (`multiStreamRSI.py`, `lib/multistream/templates/static/visualize_buy.js`):**
  - **Fix Missing Dots Above `rsi_low + 5` (`_buildSvgChart`):** Previously Band 3 (`RSI (14) & BUY ZONES`) only rendered `<circle>` markers when `gates.rsi_entry.status` was `PASS` (green) or `CLOSE` (amber, within `+5` of `rsi_low`), leaving bars above `rsi_low + 5` (without an active 5m oversold bounce lookback) with no vertex dots. Now every bar with valid RSI renders a dot—green (`#10b981`) for `PASS`, amber (`#f59e0b`) for `CLOSE`, and purple (`#c084fc`) when above the buy/near-buy zone. Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.185` — 2026-12-14

- **Preserve Scroll & Slider Position Across 5-Second Live Updates in `Visualize Buy` (`multiStreamRSI.py`, `lib/multistream/templates/static/visualize_buy.js`):**
  - **Surgical In-Place View Updates (`_mountViewSkeleton`, `_updateViewInPlace`, `_syncRightGateCards`):** Previously `_renderBody()` replaced `#vizBuyBody.innerHTML` on every 5-second poll, destroying `#vizBuyRightCol` (whose scroll position was never restored) and clearing `#vizBuyBody` children mid-drag, which aborted grabbed scrollbar-thumb drags and reset scroll positions. Now `#vizBuyViewRoot` mounts once and subsequent 5-second polls update only changed banner, chart, table-body, reason, and per-gate card DOM slots in place—holding scroll positions on `#vizBuyBody`, `#vizBuyRightCol`, and `#vizBuyTableScroll` while continuing live updates to all gates and telemetry. Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.184` — 2026-12-13

- **Do Not Flag Active Buy Candidates When US Market Is Closed (`multiStreamRSI.py`, `lib/multistream/analytics/kinematics_snapshot.py`, `lib/multistream/web/admin_server.py`, `lib/multistream/templates/static/app.js`):**
  - **Root Cause & Backend Market Status (`kinematics_snapshot.py`, `admin_server.py`):** On weekends, holidays, and outside regular market hours (e.g., Sunday `12/13`), persisted last-session bars from the prior trading day (`12/11`) with `RSI <= 35` remained in `kinematics_history`, causing `Active Candidates` and `CANDIDATE` rows to evaluate stale off-hours bars as live buy candidates. Added `market_status` (`is_regular_open`, `is_extended_open`, `is_trading_day`, `session_mode`) to both `build_kinematics_snapshot_data()` (`/api/kinematics`) and `/cli/status`, and skipped `latest_buy_decisions` candidate-row hydration whenever `is_regular_open` is `false`.
  - **Market-Hours & Same-Day Bar Freshness Guard (`app.js`):** Updated `_isRsiBuyCandidate()` with `_isMarketOpenForCandidates()` and same-day bar timestamp verification (`_isEpochFromToday`), ensuring `Active Candidates` on both the Main Hub card and Symbol Tracker header, the **`Candidate`** filter toggle count, and table `CANDIDATE` rows cleanly read **`0 · Mkt Closed`** with zero false buy-candidate banners outside regular trading hours. Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.183` — 2026-12-13

- **Plot `★ Buy` (Including `QUALIFIED_SUBMITTED`) & `★ Close/Sell` Stars on `Visualize Buy` Chart (`multiStreamRSI.py`, `lib/multistream/analytics/visualize_buy.py`, `lib/multistream/templates/static/visualize_buy.js`):**
  - **Fix Missing `buy_events` / `sell_events` / `cancel_events` (`visualize_buy.py`):** Trade events returned by `build_symbol_kinematics_history` carry `trigger_minute_utc`, `minute_utc`, and `executed_at_utc` rather than `timestamp`, so filtering on `ev.get("timestamp")` previously dropped every trade event. Added `_trade_event_ts()` and `_normalize_trade_event()` to preserve and date-filter all Buy, Sell/Close, and Cancel events, and added automatic log synthesis for `QUALIFIED_SUBMITTED` / `QUALIFIED_DRY_RUN` entries in `OPTION_BUY_ANALYSIS` and submitted/executed exits in `OPTION_SELL_ANALYSIS`.
  - **Plot `★ Buy`, `★ Close/Sell`, & Clear Legend Labels (`visualize_buy.js`):** Updated `_buildSvgChart()` to resolve events by minute epoch across `trigger_minute_utc` / `minute_utc` / `executed_at_utc` / `timestamp` (plus `logged_decision` `QUALIFIED_SUBMITTED` fallback), draw vertical dashed guides and Band-1 `★` markers for **Buy** (red `#ef4444`), **Close/Sell** (amber `#f59e0b`), and **Canceled** (slate `#94a3b8`) orders with tooltips and col-staggering, relabeled `● Close` to `● Near Buy` (Band 3 RSI proximity dots), added `★ Close/Sell` to the legend (with a clickable off-window clock shortcut to `6.5h`), and surfaced `★ BUY` / `★ CLOSE` badges in the readout and minute table. Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.182` — 2026-12-13

- **Fix `Visualize Buy` Active Gate Denominator (`?/8`) & Restore Persisted Historical `QQQ` Data (`multiStreamRSI.py`, `lib/multistream/analytics/visualize_buy.py`):**
  - **Include All `parms.ini`-Enabled Gates in Active Count (`?/8`) (`_evaluate_bar_gates`):** Fixed gate tally calculation so `total_enabled` counts all gates enabled in `parms.ini` (e.g. `nasdaq_must_be_positive=true` always counts as active, giving **`?/8`** when all 8 gates are enabled even if a gate lacks bar data and shows `N/A`; only gates disabled in `parms.ini` lower the denominator).
  - **Read Already-Persisted `QQQ` Logs on Lookback Dates (`_build_nasdaq_minute_map`):** `QQQ` (`nasdaq_market` and `NASDAQ_MINUTE` / `NASDAQ_PREV_CLOSE`) is already persisted to disk in `logs/minute-summary-*.jsonl` and `logs/nasdaq/*.log` without requiring any new persistence mechanism. `Visualize Buy` now loads historical per-minute `QQQ` prices, `prev_close`, `diff`, `diff_pct`, and `is_positive` directly from those persisted log files (plus `prev_close` fallback from `OPTION_BUY_ANALYSIS` logs) and syncs the lookback header pill (`nasdaq_market`) so `GATE 6` evaluates real `PASS`/`CLOSE`/`FAIL` states instead of `N/A`. Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.181` — 2026-12-13

- **Compact `Visualize Buy` Chart & Exact 3-Row Centered Table Window (`multiStreamRSI.py`, `lib/multistream/templates/static/visualize_buy.js`):**
  - **Compact 4-Band SVG & Independent Right Column Scroll (`visualize_buy.js`):** Resized the 4-band inspect SVG from `760x530` to `840x376` and tightened modal padding (`#vizBuyBody` `p-3 sm:p-4`), while giving the right gate-cards column independent scrolling (`xl:max-h-[calc(94vh-136px)] xl:overflow-y-auto`) so both the full chart and the minute-by-minute table stay simultaneously visible inside the modal viewport without clipping at the bottom.
  - **Exact 3-Row Minute Table Centered on Clicked Minute (`_fitThreeRowTableHeight`):** Dynamically measured `thead` plus the 3-row window `[prevRow, selectedRow, nextRow]` so `#vizBuyTableScroll` displays exactly **3 whole rows** with the clicked chart bar centered and `PIN`-highlighted (or top/bottom 3 rows at list edges) and auto-scrolled into view. Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.180` — 2026-12-13

- **Unify All 8 Option-Buyer Execution Gates in `Visualize Buy` & Reconcile Gate Count/Tally (`multiStreamRSI.py`, `lib/multistream/analytics/visualize_buy.py`, `lib/multistream/templates/static/visualize_buy.js`):**
  - **Fix `?/5` vs. 8-Gate Mismatch (`visualize_buy.py`, `visualize_buy.js`):** Previously `_evaluate_bar_gates()` evaluated only 6 technical gates (`GATE 1..6`), and any `N/A` gate (such as historical `QQQ prev_close` delta unavailable on past dates) reduced the denominator from `6` to `5` while `GATE 7` (Portfolio Caps) and `GATE 8` (Contract Selection) were only static client cards and the Master Switch occupied `GATE 0`. Now `_evaluate_bar_gates()` evaluates all **8 execution gates (`GATE 1`–`GATE 8`)**: `entry_window`, `rsi_entry`, `kinematics`, `projection`, `rsi_30d`, `nasdaq`, `portfolio` (`GATE 7`), and `contract_sel` (`GATE 8`).
  - **Clear Active / Disabled / `N/A` Tally & Master Switch Label (`visualize_buy.js`):** Relabeled the top control card from `GATE 0` to **`MASTER`** so the numbered list strictly represents `GATE 1`–`GATE 8`, expanded the per-row gate indicator strip to all **8 pips (`G1`–`G8`)**, and displayed active denominators with explicit disabled/`N/A` badges (e.g., `6/7 · 1 N/A`) plus a hover tooltip breaking down passed, close, failed, disabled, and `N/A` counts out of `8`.
  - **Sync `GATE 7`/`GATE 8` Rejections & Recover Historical `rsi_30d` from Logs (`visualize_buy.py`):** Matched per-minute `OPTION_BUY_ANALYSIS` logs before computing gate results so `GATE 8` accurately reflects logged `no_candidate_matched` / spread rejections (instead of showing `PASS ✓`), `GATE 7` reflects logged cooldown/open-cap rejections, and missing historical `rsi_30d` values are backfilled from matching log records.
  - **Chart Click Scrolls Minute Table to Matching Row (`visualize_buy.js`):** Clicking a minute on the 4-band chart automatically scrolls `#vizBuyTableScroll` to center and highlight (`PIN` badge + cyan ring) the matching minute row below the sticky header, expanding table capacity to `450` rows and switching back to `All` filter when the clicked bar is outside the active filter. Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.179` — 2026-12-13

- **Enforce Realtime Today-Only Logs in Inspect/Tracker & Add Lookback Date Prompt to `Visualize Buy` (`multiStreamRSI.py`, `lib/multistream/analytics/option_logs.py`, `lib/multistream/analytics/visualize_buy.py`, `lib/multistream/web/admin_server.py`, `lib/multistream/templates/static/app.js`, `lib/multistream/templates/static/visualize_buy.js`):**
  - **Fix Stale Multi-Day `BUY LOG` Rows in Inspect / Symbol Tracker (`option_logs.py`, `admin_server.py`, `app.js`):** Defaulted `read_latest_buy_decisions_by_symbol()` to today's `DISPLAY_TZ` midnight (`start_epoch`), forwarded browser today-midnight `start_ms` / `cand_start_ms` bounds from `app.js`, and added client-side today guards on both `_buildCandidateBuyDecisionRow()` and `renderDetailBuySellMiniLog()` so prior-session logs (e.g. `12-11` entries appearing on `12-13`) never render as live realtime logs.
  - **Date Lookback Prompt Before Showing `Visualize Buy` (`visualize_buy.py`, `admin_server.py`, `visualize_buy.js`):** Added `dates_only` session discovery and `target_date` (`YYYY-MM-DD`) filtering (including log-only minute bar synthesis when historical bars are absent from memory) plus a Date Selection Prompt screen inside `#visualizeBuyModal` with `<input type="date">`, quick-pick session cards, and a header **`Change`** date toggle. Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.178` — 2026-12-13

- **Modular `Visualize Buy` Modal & Minute-by-Minute Buy-Gate Telemetry (`multiStreamRSI.py`, `lib/multistream/analytics/visualize_buy.py`, `lib/multistream/web/admin_server.py`, `lib/multistream/templates/__init__.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/visualize_buy.js`, `lib/multistream/templates/static/app.js`):**
  - **Minimal Existing-UI Touchpoint (`app.js`):** Added a single **`Visualize Buy`** option inside the `Actions` dropdown menu on the `Symbol/Option Price Tracker` symbol list (`_buildKinematicsRowActionDropdown`), leaving all other existing panels unchanged.
  - **Modular Inspect + `parms.ini` Buy-Gate Map (`visualize_buy.py`, `/api/visualize-buy`, `visualize_buy.js`):** Added an isolated backend evaluator and self-contained frontend modal patterned off `Visualize Trades` and built on the `Inspect` 4-band chart (Price/Smooth/`+1m P̂` · Kinematics `v`/`a` · RSI with `BUY <= rsi_low`, `bounce_rsi_max`, and amber `CLOSE` halo · Minute Buy-Gate Readiness strip), paired with `GATE 0`–`GATE 8` `[option_buyer]` `parms.ini` cards showing enabled/disabled status and live proximity plus a filterable minute-by-minute Reason/Details breakdown. Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.177` — 2026-12-12

- **Harden Dashboard TLS Certificate Loading & Self-Signed Recovery (`multiStreamRSI.py`, `lib/multistream/web/tls_auth.py`):**
  - **Auto-Regenerate Corrupt/Mismatched Certs & Prevent Silent HTTP Fallback (`tls_auth.py`):** Updated `AdminTlsAuthMixin._ensure_dashboard_ssl_context()` and `_generate_self_signed_cert()` so existing empty/corrupt/mismatched `certs/dashboard.crt` & `dashboard.key` files are automatically regenerated when `[dashboard] ssl_auto_self_signed = true`, falls back to a writable temp runtime cert directory if `certs/` is unwritable, retries `openssl req` without `-addext` on older OpenSSL builds, and sets explicit `0600` key permissions + `TLSv1_2` minimum protocol — preventing silent HTTP-only fallbacks that cause `ERR_SSL_PROTOCOL_ERROR` on HTTPS dashboard requests (`:5001` / `:6001`). Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.176` — 2026-12-12

- **Fix `FEATURE_CONFIG` Startup Logging `TypeError` (`multiStreamRSI.py`, `lib/multistream/config.py`):**
  - **Root Cause & Fix:** Added the missing `primary_only=%s` placeholder inside `early_finalize=%s(min=%.1fs,quorum=%.0f%%,primary_only=%s)` in `lib/multistream/config.py` (`load_ini_config()`), restoring 107-for-107 alignment between `%` format specifiers and arguments so `EARLY_FINALIZE_PRIMARY_ONLY` no longer shifts every subsequent parameter by one slot and raises `TypeError: must be real number, not str` during `load_settings()` startup logging. Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.175` — 2026-12-11

- **Clear Stale `Dynamic Exit Rules` Contracts Immediately After Position Close (`multiStreamRSI.py`, `lib/multistream/execution/seller.py`, `lib/multistream/execution/position_monitor.py`, `lib/multistream/web/admin_server.py`, `lib/multistream/templates/static/trade_modals.js`, `lib/multistream/templates/static/app.js`):**
  - **Root Cause Fixed (`seller.py`, `position_monitor.py`):** When the last open option position closed, `OptionSeller._evaluate_and_sell_locked()` cleared `stop_loss_state_by_symbol` and `peak_profit_state_by_symbol` and returned early (`no_open_positions`) without clearing `dynamic_rules_state_by_symbol` or `first_seen_at_by_symbol`, and `_execute_sell_order()` did not pop `dynamic_rules_state_by_symbol` on sell submission. Additionally, `PositionMonitor.poll()` skipped calling `on_positions_callback` when `positions` became empty, so stale contracts remained shown under `Dynamic Exit Rules` (`1 live · 0 act`) after market close.
  - **Backend & UI Reconciliation (`seller.py`, `admin_server.py`, `trade_modals.js`, `app.js`):** Added unified `_prune_stale_position_state()` cleanup across `_execute_sell_order()`, `evaluate_fast_pnl_exits()`, `_evaluate_and_sell_locked()`, and `PositionMonitor` empty/closed-position callbacks; filtered `/cli/status` `dynamic_rules_by_symbol` and watch maps against the latest broker position snapshot; and guarded `renderOptionSellerDynamicRulesCard()` so `0` broker positions never displays stale `live` contracts. Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.174` — 2026-12-11

- **Accurate 5-Second Replay Gating, Full 1x Tick Stepping & `fast_history` Preservation (`multiStreamRSI.py`, `lib/multistream/templates/static/trade_modals.js`, `lib/multistream/trackers/history_tracker.py`, `lib/multistream/trackers/history_backfill.py`):**
  - **Fix Misleading `5s` Mode on Single-Tick Trades (`trade_modals.js`):** Previously, having just `1` point in `fast_history` (`5s (1)`) triggered `fastPts.length > 0`, automatically switching Replay to `5s`, showing `5s TICKS`, prepending all 1m bars, and stepping 1-minute bars under `"Tick"` labels. Now `5s` mode requires at least `2` recorded `5s` ticks (`hasReplayable5s = fastPts.length >= 2`); contracts with `< 2` `5s` ticks cleanly stay on `1m` bars with the `5s` toggle disabled and explanatory tooltip.
  - **True 1x Tick-by-Tick 5s Replay & Honest Prefix Labeling (`trade_modals.js`):** Raised the `1x` replay frame cap in `_computeDynExitReplayPace()` from `370` to `1500` frames so `1x` steps through every single recorded `5s` tick without skipping multi-tick strides, and tagged `1m` backfill prefix bars vs `fast_history` points (`isFastTick`) so replay labels each frame accurately (`Bar` vs `Tick`).
  - **Closed-Trade `fast_history` Preservation (`history_tracker.py`, `history_backfill.py`):** Added `(contract, sold_at ±90s)` fallback matching in `record_sell()` and `_publish_closed_contracts()` so previously captured `fast_history` 5s ticks are never dropped if a trade is reconciled with a different `trade_id`. Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.173` — 2026-12-11

- **Clearer Plain-English Tier 5 Stagnant P/L Range Wording (`multiStreamRSI.py`, `lib/multistream/templates/static/trade_modals.js`):**
  - Replaced the cramped `-2.5% <= P/L <= +2.5%` mathematical inequality string on the **Tier 5 (`Stagnant / Dead-Money Time-Stop`)** rule card, hover summary, and Exit Details breakdown with plain-English phrasing (`AND P/L stayed flat between -2.5% and +2.5%`). Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.172` — 2026-12-10

- **Tracker Hub KPI Grid & Workspace Toolbar Alignment Fixes (`multiStreamRSI.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/app.js`):**
  - **Hub Card KPI Layout (`dashboard.html`, `app.js`):** Updated `#hubTrackerCard` footer from a cramped 5-column desktop grid (`sm:grid-cols-5`, which caused `#hubTrackerCandidatesCount`'s `QQQ Blocked` badge to collide with `#hubTrackerRegimeSplit` and forced `3B / 25S / 0N` to wrap onto multiple lines when Analytics is enabled) to a balanced `sm:grid-cols-3` layout giving `Regime Split` a `sm:col-span-2 whitespace-nowrap` slot and tightening the hub `QQQ Blocked` pill (`text-[8.5px] px-1 py-0.5 leading-none`).
  - **Workspace Toolbar Row & Button Height Alignment (`dashboard.html`, `app.js`):** Top-aligned the left and right workspace toolbar groups (`sm:items-start`) so wrapping the `QQQ` proxy chip onto a second row no longer pulls the right-hand filter buttons down mid-row, tightened `#symbolSearch` (`sm:w-48 lg:w-52`), and locked `#symbolSearch`, the View Switcher (`#btnViewConsolidated` / `#btnViewStreams`), `#btnCandidateToggle` (including its `QQQ Blocked` pill), and all `.filter-btn` pills to a uniform `h-[30px]` height across both initial HTML and dynamic JS state updates. Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.171` — 2026-12-10

- **Per-Account Option History Isolation & Clean Reset on New/Empty Broker Accounts (`multiStreamRSI.py`, `lib/multistream/trackers/history_tracker.py`, `lib/multistream/trackers/history_backfill.py`, `lib/multistream/execution/position_monitor.py`, `docs/TRADING_ALGORITHMS_AND_RISK.md`):**
  - **Root Cause Fixed:** When resetting or switching Alpaca credentials to a new paper account (e.g. `PA3FWM07Q`), `OptionContractHistoryTracker` previously keyed its JSON cache strictly by `alpaca_paper` (ignoring `account_number`), and `startup_backfill()` skipped rebuilding `closed_contracts` whenever `closed_matches` was empty (`[]`), leaving previous-account closed contracts, buy/sell counts, realized P/L, and `Last Order` / `Last Sell` symbols displayed in the Option Buyer / Option Seller panels.
  - **Account-Scoped Persistence (`history_tracker.py`, `position_monitor.py`):** Added `sync_account_number()` (invoked from both `startup_backfill()` and `PositionMonitor.poll()`), isolating `option_history_state_<provider>_<env>_<account>.json` and `option_history_prices_<provider>_<env>_<account>.json` per broker `account_number` plus an active-account pointer (`option_history_active_<provider>_<env>.json`), and immediately wiping in-memory contracts/orders/events whenever an account change is detected.
  - **Broker-Authoritative Empty Closed Reconciliation (`history_backfill.py`):** Updated `_publish_closed_contracts()` so whenever `get_orders()` succeeds (`orders_fetch_ok=True`) with fewer than 490 orders and `0` closed matches, stale pre-restart closed trades from a prior or reset account are cleared cleanly instead of remaining pinned on disk. Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.170` — 2026-12-10

- **Clearer Loss Threshold Wording on Closed-Contract Quick Exit Badges (`multiStreamRSI.py`, `lib/multistream/templates/static/trade_modals.js`):**
  - Updated Tier `4a` (`Hard Stop-Loss`) and Tier `4b` (`Soft Stop-Loss`) inline `#dynExitQuickExitBadge` labels from signed `(< -X.X%)` P/L notation to unambiguous `(> X.X% loss)` wording (plus matching `~TIER 4a` / `~TIER 4b` inferred labels) so operators immediately see when a loss exceeded the configured stop-loss threshold. Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.169` — 2026-12-10

- **Quick Exit-Reason Indicator Next to `Exit Details` for Closed Contracts (`multiStreamRSI.py`, `lib/multistream/templates/static/trade_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Inline Exit Summary Pill (`trade_modals.js`):** Added `#dynExitQuickExitBadge` (`_buildDynExitQuickBadgeHtml()`) immediately next to `#btnDynExitClosingRule` (`Exit Details`) whenever inspecting a `[CLOSED]` contract in `#dynamicExitRulesModal`, displaying a color-coded Tier & concise exit reason (e.g., `Exit: TIER 2 · RSI Overbought`, `TIER 3a · Ratchet Stop`, `TIER 3b · Break-Even Floor`, `TIER 4a/4b` Stop-Loss, `EXPIRED`, `MANUAL`, or reconstructed `~TIER`), with hover tooltip context and one-click opening of the full `#closingRulePopupModal` audit.
  - **Automatic SELL Log Recovery for Reconciled Closes (`trade_modals.js`):** Added explicit `EXPIRED` / `MANUAL` parsing plus concise `quickLabel` strings across `_parseClosingRuleAnalysis()` and non-flickering cached `/api/option-logs?stream=SELL` background lookup (`_ensureDynExitQuickSellLogLoaded()`) so broker-reconciled trades automatically resolve and display their OptionSeller trigger without opening the popup first. Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.168` — 2026-12-10

- **UI-Only `QQQ Blocked` Candidate Indicator & Calm Resting State in Dynamic Exit Rules Modal (`multiStreamRSI.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/app.js`, `lib/multistream/templates/static/trade_modals.js`, `lib/multistream/templates/static/dashboard.css`, `docs/FRONTEND_DASHBOARD.md`):**
  - **`QQQ Blocked` UI Indicator on Active Candidates (`dashboard.html`, `app.js`):** Updated `renderNasdaqAndRsi30Telemetry()`, `_syncTrackerCandidatesIndicators()`, and `syncCandidateToggleButton()` to track `nasdaq_must_be_positive` gate status live and display an amber/rose **`QQQ Blocked`** pill + explanatory tooltip alongside **`Active Candidates`** (`#hubTrackerCandidatesCount`, `#wsTrackerCandidatesCount`) and the **`Candidate`** toolbar button (`#btnCandidateToggle`) whenever `QQQ <= 0` blocks new auto-buys—preserving the underlying `RSI <= rsi_low` count and `BUY LOG` drilldown without changing `buyer.py`.
  - **No Resting Highlights in Dynamic Exit Rules Modal (`trade_modals.js`, `dashboard.css`):** Neutralized the unhighlighted resting state (`#dynExitMapBody:not(.dyn-has-highlight)`) across all Priority Tier cards (`TIER 0`–`TIER 5`), Execution Loop cards, mini-legend chips, SVG threshold pills/lines, and zone overlays so nothing looks highlighted when no tier is armed, clicked, or rolled over (keeping the contract P/L% curve sharp and prominent), while restoring full per-tier colors, tinted fills, and glow exclusively on the active armed, hovered, or clicked tier(s). Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.167` — 2026-12-10

- **Auto-Highlighted Armed Tier & Click-Only Selection in Dynamic Exit Rules Modal (`multiStreamRSI.py`, `lib/multistream/templates/static/trade_modals.js`, `lib/multistream/templates/static/dashboard.css`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Automatic Armed-Tier Highlighting (`trade_modals.js`):** Added `_resolveAutoArmedDynHighlight()` so opening `#dynamicExitRulesModal` (or stepping through closed-trade replay) automatically highlights whichever tier/guard is currently armed or active (`Dynamic SL GRACE` / `0-Nm GRACE` on Tiers 4a/4b, `SL_WATCH` / `SL_READY`, `BE_ARMED` / `BE_HOLD_VEL` on Tier 3b, `RATCHET_ARMED` / `RATCHET_HOLD_VEL` on Tier 3a, `WOULD_EXIT`, or `TRIGGERED`), emphasizing its matching Tier card(s), parameter sub-chips (`grace`, `ratchet`, `breakeven`), and left-side chart zones/threshold lines immediately.
  - **Replaced Left Hover Rollover with Click-to-Highlight When Armed (`trade_modals.js`, `dashboard.css`):** When an armed tier is active (`#dynExitMapBody.dyn-armed-mode`), disabled hover-rollover cross-highlighting (`onDynExitLinkEnter`/`Leave`), suppressed the floating upper-left `#dynExitMapLinkPopup` overlay box so the chart stays unobstructed, displayed the armed/selected status inline inside `#dynExitMapHoverReadout`, and required clicking a Tier card, chart threshold badge, legend chip, or loop card to switch highlights (clicking again or clicking **`Restore Armed`** returns to the armed tier). Curve P/L crosshair hover remains active, and full hover rollover cross-highlighting remains unchanged when no tier is armed. Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.166` — 2026-12-10

- **Active Candidates Count on Tracker Hub Card & Header Bar (`multiStreamRSI.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/app.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Hub Card & Workspace Strip Metric (`dashboard.html`):** Added **`Active Candidates`** (`#hubTrackerCandidatesCount`) in a 5-column footer grid on `#hubTrackerCard` between **`Active Streams`** and **`Regime Split`**, plus the matching **`Active Candidates:`** readout (`#wsTrackerCandidatesCount`) in `#trackerHeaderInfoBar`.
  - **Cadence-Aligned Live RSI Updates (`app.js`):** Updated `renderKinematics()` to count unique tracked symbols meeting `RSI <= rsi_low` (`_isRsiBuyCandidate`), styling non-zero counts in emerald with a hover tooltip listing the configured threshold, active refresh cadence (`5s live tick` vs `1m finalized`), evaluation timestamp, and qualifying symbols so the count refreshes automatically after every `5s` or `1m` RSI evaluation. Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.165` — 2026-12-10

- **Brighter Dark-Mode Section Borders & Luminous Highlight Rings (`multiStreamRSI.py`, `lib/multistream/templates/static/dashboard.css`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/login.html`, `lib/multistream/templates/static/analytics_modals.js`, `lib/multistream/templates/static/trade_modals.js`, `docs/UI_STYLE_GUIDE.md`):**
  - **Higher-Contrast Resting Section Borders (`dashboard.css`, `dashboard.html`, `login.html`):** Raised dark-mode `border-slate-800*`, `border-slate-700*`, `border-slate-500/75`, `divide-slate-800*`, and 4-Quadrant Matrix phase borders (`border-blue-500/55`, `border-emerald-500/55`, `border-rose-500/55`, `border-amber-500/55`) plus modal outline borders (`#analyzeDayModal`, `#findBestModal`, `#contractParmsModal`, `#closingRulePopupModal`, `#optionLogDetailsModal`, `#parmsEditorModal`, etc.) so all section frames, sub-cards, rows, and dividers read crisply against the `#080d19` canvas.
  - **Brighter Interactive Highlight & Glow (`dashboard.css`, `dashboard.html`, `analytics_modals.js`, `trade_modals.js`):** Upgraded hover, focus, and selected border states across Main Hub cards (`#hubTrackerCard`, `#hubContractsCard`, `#hubTradeAnalyzerCard`, `#hubLegacyCard`), Option Buyer/Seller/Strike Analyzer blocks (`ws-exec-block-*`), Analytics landing cards, `.dyn-tier-card`, and Option Drilldown contract selectors to bright `-300` accents with crisp matching `1px` border rings and soft outer luminescent glow. Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.164` — 2026-12-10

- **Smooth Adaptive Replay Pacing & Continuous Chart Updates on Long Trades (`multiStreamRSI.py`, `lib/multistream/templates/static/trade_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Adaptive Smooth-FPS Replay & Milestone Snapping (`trade_modals.js`):** Replaced fixed `+1` index stepping (`1x=600ms .. 10x=55ms`) with `_computeDynExitReplayPace()` and `_nextDynExitReplayIndex()`, scaling long multi-day/multi-hour trajectories (`2400` 1m bars or `4800+` `5s` ticks) smoothly to `40–75ms` visual ticks so full playback finishes cleanly in `~4–28s` instead of creeping sub-pixel per step over 12–36 minutes, while preserving exact `±1` stepping (`◀`/`▶`) and always stopping cleanly on tier triggers, Ratchet/Break-Even arming transitions, floor step-ups, or `>=1.5%` P/L jumps.
  - **Continuous Visual Playhead, `O(1)` Polyline Slicing & Poll-Jank Prevention (`trade_modals.js`):** Added a vertical sweeping playhead (`#dynExitReplayPlayhead`) and active cursor halo (`#dynExitReplayEndHalo`) so horizontal flat/gap segments show constant progression, precomputed deduplicated SVG polyline coordinates (`compactTokens` / `compactEndAtIdx`) so per-frame SVG updates avoid re-mapping `2400–7200` points, added explanatory tooltips on the `1m FALLBACK` badge when `fast_history` is empty, and skipped redundant full SVG/DOM rebuilds on background telemetry polls (`lastClosedRenderKey`) while closed replay is playing. Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.163` — 2026-12-09

- **Split Tier 3 into Tier 3a (Dynamic Ratchet Trailing Stop) and Tier 3b (Break-Even) in Exit Rules Map (`multiStreamRSI.py`, `lib/multistream/templates/static/trade_modals.js`, `lib/multistream/templates/static/analytics_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Dedicated `TIER 3a` & `TIER 3b` Priority Cards & Cross-Highlighting (`trade_modals.js`, `analytics_modals.js`):** Separated the combined Tier 3 evaluation card in `#dynamicExitRulesModal` into emerald **`TIER 3a Dynamic Ratchet Trailing Stop`** (`tier3a`: `dynamic_ratchet_tiers` + `Static TS`) and cyan **`TIER 3b Break-Even`** (`tier3b`: `dynamic_breakeven_activation_pct` -> `dynamic_breakeven_floor_pct`) matching live `dynamic_rules.py` evaluation order and cleanly linking left-side chart lines/badges/arcs/mini-legend chips (`Ratchet Tiers` vs `Break-Even`) and Execution Loop attribution (`Tiers 0, 1, 3a, 3b, 4a`).
  - **Independent Replay Badges & `Exit Details` Attribution (`trade_modals.js`):** Updated `_computeDynExitReplayStates()`, `_applyDynExitReplayFrame()`, and `#closingRulePopupModal` (`Exit Details`) to track and label `TIER 3a` (`RATCHET +X%` / `TS ARMED`) and `TIER 3b` (`BE ARMED` / Break-Even Floor) independently during closed-contract replay and exit audits. Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.162` — 2026-12-09

- **Interactive Closed-Contract Replay & Live Tier/Ratchet State Playback (`multiStreamRSI.py`, `lib/multistream/templates/static/trade_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Replay Controls & 5s Auto-Selection with 1m Fallback (`trade_modals.js`):** Added `#dynExitReplayBar` directly above the `#dynamicExitRulesModal` chart whenever inspecting a closed contract (`Play/Pause/Resume`, `◀`/`▶` step buttons, `Full` reset, `1x`/`2x`/`5x`/`10x` speed selector, `5s TICKS` / `1m VIEW` / `1m FALLBACK` badge, and timeline `<input type="range">` scrubber). Starting playback auto-switches to `5s` ticks whenever `fast_history` ticks exist and falls back cleanly to `1m` bars otherwise, while preserving timestamp alignment across live `1m` ↔ `5s` resolution switches and cleaning up interval timers on close or target switch without flickering on 2.5s live polls.
  - **Causal Per-Tick Tier 0–5 & Ratchet/Break-Even Stop Floor Playback (`trade_modals.js`):** Added `_computeDynExitReplayStates()` and zero-flicker SVG animation in `_buildDynamicExitRulesChartSvg()` / `_applyDynExitReplayFrame()` rendering a dashed ghost full-trade curve behind the progressive P/L% line, a moving **Ratchet / Break-Even stop-floor line** (`#dynExitReplayFloorGroup`), synced Contract Banner metrics (`Hold`, `P/L`, `Peak`, `DD`, armed/triggered pill), and live state badges/notes (`UNARMED`, `RATCHET +X%`, `BE ARMED`, `GRACE`, `STREAK k/N`, `TRIGGERED`) plus winner ring highlights across all Tier 0–5 Priority Cards. Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.161` — 2026-12-09

- **Dynamic Kinematics Table Window Expansion for Active RSI Candidates (`multiStreamRSI.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/app.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Auto-Sized Candidate Scroll Window (`dashboard.html`, `app.js`):** Added `#kinematicsTableScrollWrap` with smooth height transition (`transition-[max-height] duration-200`) and `_syncKinematicsTableWindowHeight()`, tagging qualifying RSI candidate rows and `_buildCandidateBuyDecisionRow()` `BUY LOG` rows (`data-cand-row="1"` / `data-cand-log="1"`) across both **`Consolidated Symbols`** and **`All Provider Feeds`** views. Whenever **`Candidate`** is toggled ON and visible candidate rows exist, the table container dynamically expands to show **all** visible RSI candidates and their multi-line `BUY LOG` messages without clipping (re-measuring on table renders, tracker tab activation, and window resizes, while preserving the `380px` floor and reverting cleanly to `max-h-[380px]` when `Candidate` is OFF or no candidates match). Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.160` — 2026-12-09

- **Full Isolated `parms.ini` Dry-Run Validation & Editor Error Highlighting (`multiStreamRSI.py`, `lib/multistream/parms_watcher.py`, `lib/multistream/web/admin_server.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/app.js`, `docs/CONFIGURATION_AND_API_REFERENCE.md`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Full Isolated Dry-Run Validator (`parms_watcher.py`):** Upgraded `validate_parms_ini_text()` and `save_parms_ini_with_secret_preservation()` to validate every INI section (`[general]`, `[market_signal_providers]`, `[symbols]`, `[alpaca_api]`/`[alpaca]`, `[tradier]`, `[twelvedata_api]`, `[tastytrade_api]`, `[option_trading]`, `[option_history]`, `[kinematics]`, `[option_buyer]`, `[option_seller]`, `[chart_capture]`, `[dashboard]`, `[webhook]`, `[logging]`, `[llm_configuration]`) in isolation without mutating live runtime state—verifying INI syntax, duplicate sections/keys, unknown sections/keys (with typo hints), `JsonIniParser` blocks, types, enums, numeric bounds, time windows, cross-field rules (`rsi_oversold < rsi_overbought`, `option_seller.rsi_high > option_buyer.rsi_low`, `contract_delta_min <= contract_delta_max`, non-conflicting `dashboard`/`webhook` ports, TLS cert/key checks), and active provider/option-broker credentials before `parms.ini` is touched on disk.
  - **Structured Save Errors API (`admin_server.py`):** Updated `POST /api/parms/ini` to catch `ParmsValidationError` and return HTTP `400` with both the human-readable `message` and structured `errors` entries (`section`, `key`, `line`, `value`, `value_start_col`, `value_end_col`, `reason`).
  - **Editor Value Highlighting & Jump-to-Error UX (`dashboard.html`, `app.js`):** Upgraded `#parmsEditorModal` with a clickable validation error list (`#parmsEditorErrorBanner` / `#parmsEditorErrorList`) displaying exact `L<line>`, `[section] key`, offending `value`, and `reason`, plus a scroll-synchronized `#parmsEditorHighlightBackdrop` overlay highlighting every offending line and exact value range (`setSelectionRange` + smooth jump on click). Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.159` — 2026-12-09

- **Background `parms.ini` Watcher, Header Change Indicator, Secret-Redacted Editor Modal & Graceful Restart (`multiStreamRSI.py`, `lib/multistream/parms_watcher.py`, `lib/multistream/engine/tradingview_webhook.py`, `lib/multistream/web/tls_auth.py`, `lib/multistream/web/admin_server.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/app.js`, `docs/CONFIGURATION_AND_API_REFERENCE.md`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Dedicated `PARMS_WATCHER` Service & Graceful `os.execv` Restart (`parms_watcher.py`, `multiStreamRSI.py`, `tradingview_webhook.py`):** Added `ParmsWatcher` as a standalone async watcher task polling `resolve_parms_ini_path()` every `2.0s` against the startup SHA-256 baseline (auto-clearing back to `changed=false` if restored to baseline). Added `request_graceful_restart()` in `multiStreamRSI.py` (`shutdown_event` orchestration cleanly cancels async tasks, releases HTTP server sockets in `AdminCliProvider` and `TradingviewProvider`, flushes caches, and re-execs via `os.execv` preserving PID and CLI flags).
  - **Secret-Redacted Config API & CSRF-Guarded Restart Endpoints (`parms_watcher.py`, `admin_server.py`, `tls_auth.py`):** Raised `MAX_CONTENT_LENGTH` to `262144` (256 KB) and added `GET|POST /api/parms/ini` (`Cache-Control: no-store`, redacting credentials/API keys/tokens/passwords including `[alpaca_api] credentials` JSON values via `<REDACTED>`, validating INI syntax, atomically merging edits with existing secrets whenever `<REDACTED>` placeholders remain untouched, and waking `PARMS_WATCHER`), added `POST /cli/restart` (same-origin CSRF checked), and exposed `parms_watcher` telemetry inside `GET|POST /cli/status`.
  - **Header Status Field, `Edit parms.ini` Action & Restart Prompt (`dashboard.html`, `app.js`):** Added `#parmsStatusHeaderBtn` in Header Row 2 (`Parms: In Sync` when unchanged; amber clickable `Parms: Changed · Restart` when dirty), added **`Edit parms.ini`** (`#btnEditParmsIni`) to the main `Actions` dropdown, and built `#parmsEditorModal` (`Cancel`/`Esc` discards without writing, section jump selector, secret-preserving `Save Changes`) plus `#gracefulRestartModal` offering immediate graceful restart on exit/save or header click while tracking `/cli/status` reconnect to the new `run_id`. Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.158` — 2026-12-09

- **15-Second Buy-Zone Re-Evaluation & Display Cadence (`multiStreamRSI.py`, `lib/parms.ini`, `lib/multistream/config.py`, `lib/multistream/parms_snapshots.py`, `lib/multistream/analytics/kinematics_snapshot.py`, `lib/multistream/analytics/option_logs.py`, `lib/multistream/execution/buyer.py`, `lib/multistream/web/admin_server.py`, `lib/multistream/templates/static/app.js`, `lib/multistream/templates/static/trade_modals.js`, `docs/OPTION_BUYER_GUIDE.md`, `docs/CONFIGURATION_AND_API_REFERENCE.md`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Configurable 15s Cadence with Legacy Buying Default (`lib/parms.ini`, `config.py`, `parms_snapshots.py`, `admin_server.py`):** Added `[option_buyer] buy_eval_cadence = 15s_log_only` (valid: `1m | 15s_log_only | 15s`, env `OPTION_BUY_EVAL_CADENCE`) and `buy_eval_15s_confirm_ticks = 2` (min `1`, env `OPTION_BUY_EVAL_15S_CONFIRM_TICKS`). `15s_log_only` *(default)* keeps all order execution strictly on finalized `1m` bars while enabling 15-second intra-minute decision log updates; `1m` restores minute-only logging; `15s` opts into intra-minute buying.
  - **Non-Mutating 15s Live Preview & Guarded Execution (`kinematics_snapshot.py`, `execution/buyer.py`):** Added `select_live_preview_kinematics_entry()` combining `pending` and `MinuteCoordinator.get_all_live_quotes()` without mutating `1m` bars/history. On aligned `:02 / :17 / :32 / :47` UTC wakes (skipped within `5s` of a finalized `1m` evaluation), `OptionBuyer.evaluate_and_buy_15s_candidates()` filters strictly to active RSI buy-zone symbols with fresh (`<= 120s`) live ticks (zero work/logs for out-of-zone symbols), re-evaluates identical ex-ante/chain/spread/budget checks with `_eval_lock`, emits `OPTION_BUY_ANALYSIS ... cadence=15s` (`PREVIEW_PASS` or `REJECTED` in `15s_log_only`), and when opted into `buy_eval_cadence = 15s` requires `buy_eval_15s_confirm_ticks` consecutive qualifying ticks (`PREVIEW_CONFIRM(k/N)`) plus duplicate-buy protection (`attempted_minutes`, `last_buy_by_symbol`, `open_underlyings`).
  - **Parser & Live UI 15s Telemetry (`option_logs.py`, `app.js`, `trade_modals.js`):** Parsed optional `cadence=15s` cleanly (preserving `cadence = "1m"` for legacy lines and keeping `PREVIEW_PASS` / `PREVIEW_CONFIRM` excluded from `QUALIFIED` order counts and `BUY TRIGGER`), added `rec.cadence` to `_candidateBuyDecisionSignature()` so Candidate `BUY LOG` rows update & flash every 15s, rendered cyan **`PREVIEW_*`** & **`15s`** badges in Candidate `BUY LOG` and Buy/Sell Log modals, and surfaced active `buy_eval_cadence` in Option Buyer tooltips. Zero changes to `_evaluate_kinematics` math, RSI/velocity/acceleration thresholds, sizing, or order routing.

## `v0.1.157` — 2026-12-09

- **Flash Candidate `BUY LOG` on First Presentation (`multiStreamRSI.py`, `lib/multistream/templates/static/app.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Initial & Toggle-On Presentation Flash (`app.js`):** Removed the initial-load guard in `_applyCandidateBuyDecisionsPayload()` and reset cached signatures when toggling `Candidate` off in `toggleCandidateBuyRows()`, so `BUY LOG` rows flash for `~2.9s` on first presentation (page load, toggle-on, or newly qualifying symbols) as well as on every subsequent line update. Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.156` — 2026-12-09

- **Double Candidate `BUY LOG` Flash Hold Duration (`multiStreamRSI.py`, `lib/multistream/templates/static/dashboard.css`, `lib/multistream/templates/static/app.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **2.9s Peak-Hold Flash (`dashboard.css`, `app.js`):** Extended `.cand-buy-flash-*` keyframes and `_CANDIDATE_BUY_FLASH_MS` from `1.45s` (`1450ms`) to `2.9s` (`2900ms`) with a `0%–35%` peak-brightness plateau hold before fading back down to the resting tint. Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.155` — 2026-12-09

- **Brief Background Brightening Flash on Candidate `BUY LOG` Line Updates (`multiStreamRSI.py`, `lib/multistream/templates/static/dashboard.css`, `lib/multistream/templates/static/app.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **CSS Brightening Animations (`dashboard.css`):** Added `candBuyFlashRose` (vivid rose/crimson background brightening + border glow fading smoothly over `1.45s` back to the dark rose resting state) along with matching `candBuyFlashEmerald`, `candBuyFlashAmber`, and `candBuyFlashCyan` transitions (`cand-buy-flash-*`).
  - **Change-Only Flash Detection & Animation Sync (`app.js`):** Added per-symbol BUY LOG content fingerprinting (`_candidateBuyDecisionSignature()`) inside `_applyCandidateBuyDecisionsPayload()` so only symbols whose decision line actually updated on a live poll receive `_candidateBuyFlashStateBySymbol` (`~1.45s` window), tagged via `_buildCandidateBuyDecisionRow()`, playback-synchronized across mid-flash table re-renders (`_syncCandidateBuyFlashAnimations()`), and cleanly removed on expiration (`_scheduleCandidateBuyFlashCleanup()`). Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.154` — 2026-12-09

- **Fix `45s` Timeout in Overall Analysis via Portfolio Replay Caching, Tuple Hot-Loops & `90s` Client Budget (`multiStreamRSI.py`, `lib/multistream/analytics/day_analysis.py`, `lib/multistream/templates/static/analytics_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Shared Portfolio Simulation Cache & Pre-Flattened Per-Bar Tuples (`day_analysis.py`):** Added `@lru_cache` parsing for `_hhmm_to_mod()` and `_parse_tiers_cached()`, precomputed immutable per-bar tuples (`_sim_pts_base` / `_sim_pts_by_sm`) in `_precompute_trade_timeline_caches()` consumed directly inside `_simulate_trade_with_parms()`, extracted `_score_portfolio_metrics()`, and cached simulation results across `GET /api/analyze-day` (`shared_sim_cache` reused across the full 34-parameter optimization, `exits_only_benchmark`, all 6 `group_feedback` solo runs, and leave-one-out `marginal_delta_dollars` evaluations).
  - **Combinatorial Stage Pruning (`day_analysis.py`):** Capped observed MFE/30D-RSI quantiles at 6, decoupled Stage 1a profit-target vs. trailing-stop coarse scans, capped Stage 2 coordinate-descent starts to the top 5 diverse seeds (`converged_stage2_keys`), skipped inactive dynamic/stop blocks, hoisted invariant baseline evaluations out of parsimony pruning loops, and short-circuited duplicate `exits_only`/`group_feedback` runs—cutting 18-trade `Last 30d` optimizer time from ~40.6s (`32,692` evaluations) down to ~1.1s (`>35x` faster).
  - **Increased Request Timeout (`analytics_modals.js`):** Raised `_ANALYZE_DAY_TIMEOUT_MS` from `45000` (`45s`) to `90000` (`90s`, matching `_ANALYZE_BUY_TIMEOUT_MS`) to accommodate multi-month closed-trade archives. Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.153` — 2026-12-08

- **Overall Analysis Selectable Parameter Groups Popup, Expanded Simulation & Attribution Feedback (`multiStreamRSI.py`, `lib/multistream/parms_snapshots.py`, `lib/multistream/analytics/__init__.py`, `lib/multistream/analytics/strike_analysis.py`, `lib/multistream/analytics/day_analysis.py`, `lib/multistream/web/admin_server.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/analytics_modals.js`, `docs/FRONTEND_DASHBOARD.md`, `docs/CONFIGURATION_AND_API_REFERENCE.md`):**
  - **6 Selectable Parameter Groups (34 Settings, All On by Default) & Expanded Causal Simulator (`parms_snapshots.py`, `strike_analysis.py`, `day_analysis.py`, `analytics/__init__.py`, `admin_server.py`):** Expanded `_ANALYZE_DAY_PARAM_GROUPS` and `_ANALYZE_DAY_PARM_META` to 34 `lib/parms.ini` settings across **`Static Profit & Trailing Exits`**, **`Dynamic Ratchet, Breakeven & Stagnant`**, **`Downside Stop-Loss Geometry`**, **`Macro & Liquidity Entry Gates`**, **`Trading Time Window & EOD Flatten`**, and **`Kinematics Smoothing`**, added `entry_window_start_et`/`entry_window_end_et` to recorded snapshots, added causal replay support for `dynamic_ratchet_tiers`, `dynamic_breakeven_activation_pct`, `dynamic_vol_adapt_enabled`, `stagnant_exit_*`, entry time windows, and EOD flatten, and wired `parms`, `min_kept_pct` (default `40%` guardrail), and `objective` (`total_pnl` | `expectancy` | `risk_adjusted` | `profit_factor`) query parameters on `GET /api/analyze-day`. Also computes `group_feedback` (solo runs), `exits_only_benchmark`, `mfe_diagnostic`, and leave-one-out `marginal_delta_dollars` / `trades_affected`.
  - **`Parameters ▾` Toolbar Trigger, Selection Popup & Rich Attribution UI (`dashboard.html`, `analytics_modals.js`):** Added `#btnOpenAnalyzeDayParmsPopup` immediately after `All Trades (...)` before `| SINGLE DAYS:` in **Overall Analysis**, opening **`#analyzeDayParmsSelectModal`** (`z-[66]`) with presets (`All On (Default)`, `Exits & Ratchet Only`, `Entries & Timing Only`, `Clear All`), per-group **`Solo`** buttons, individual parameter checkboxes, guardrail & objective controls, and live selection feedback. Upgraded the results view with **Parameter Selection & Attribution Feedback** (MFE Green-Peak Giveback vs. Never-Green split + `Exits-Only` benchmark), **Parameter Group Impact Breakdown** table, `Impacted` + leave-one-out `Marginal Δ` columns in the Synthesized Diff table, and new trigger badges (`dynamic_ratchet`, `dynamic_breakeven`, `stagnant_exit`, `eod_flatten`, `SKIPPED (WINDOW)`). Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.152` — 2026-12-08

- **Visual Row Shading & Candidate `BUY LOG` Block Separation (`multiStreamRSI.py`, `lib/multistream/templates/static/app.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Alternating Table Shading & Candidate Inset Panel (`app.js`):** Added subtle alternating zebra shading across Tracker table rows (`renderConsolidatedTableRows()`, `renderStreamTableRows()`), highlighted active Candidate parent rows (`bg-slate-800/55` / `bg-slate-800/35` with `border-l-cyan-400/65`), and styled each **`BUY LOG`** sub-row (`_buildCandidateBuyDecisionRow()`) inside a recessed, decision-tinted panel (`bg-rose-950/35`, `bg-emerald-950/45`, `bg-amber-950/35`, or `bg-slate-900/85`) over a `bg-slate-950/95` track with a thicker `border-b-slate-700/80` bottom divider so every symbol and buy-decision block separates cleanly. Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.151` — 2026-12-08

- **Tracker `Candidate` Toggle Button, Live Buy-Decision Row & Default RSI Ascending Sort (`multiStreamRSI.py`, `lib/multistream/analytics/option_logs.py`, `lib/multistream/analytics/kinematics_snapshot.py`, `lib/multistream/web/admin_server.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/app.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Latest Buy Decision Lookup (`option_logs.py`, `kinematics_snapshot.py`, `admin_server.py`):** Added cached `read_latest_buy_decisions_by_symbol()`, `buy_threshold_config` on kinematics snapshots (`rsi_low` from active `[option_buyer]`), optional `include_candidate_logs=1` payload attachment on `GET /api/kinematics`, and `GET /api/option-logs/latest-buy`.
  - **`Candidate` Toggle & Dynamic Buy-Log Sub-Rows (`dashboard.html`, `app.js`):** Added **`Candidate`** toggle button (`#btnCandidateToggle`) with live qualifying count badge (`RSI <= [option_buyer] rsi_low`) to the Symbol/Option Price Tracker toolbar. When selected, renders a dynamically updated **`BUY LOG`** sub-row immediately beneath each qualifying symbol row showing the newest `option_buyer` decision, local timestamp, contract, metrics, and reason, refreshed on every 2.5s `fetchAllData()` and 5s `_fetchTracker5sSnapshot()` poll without altering trading/risk logic or `lib/parms.ini`.
  - **Default Candidate-First Sort Order (`app.js`):** Set the Tracker table default sort to **`RSI (14)` ascending** (`tableSortKey = 'rsi'`, `tableSortDir = 'asc'`) with header `▲` indicator highlighted on load so lowest-RSI BUY candidates appear at the top.

## `v0.1.150` — 2026-12-08

- **Convert Contract Ledger `Inspect Actions` into a Dropdown Menu (`multiStreamRSI.py`, `lib/multistream/templates/static/trade_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **`Inspect Actions ▾` Dropdown (`trade_modals.js`):** Replaced the 3-segment inline `Inspect Actions` button bar in `renderContractWorkspaceLedger()` (`#wsContractLedgerBody`) with `_buildContractLedgerInspectDropdown()`, rendering a floating **`Inspect Actions ▾`** dropdown button styled identically to **`Contract Actions ▾`** (`toggleActionMenu()` + `_positionFloatingActionMenu()`), containing **`Chart`**, **`Parms`** (`openContractParmsModal()`), and **`Visualize Trades`** (`openDynamicExitRulesModal()`), while preserving scroll position and open dropdown placement across live polls. Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.149` — 2026-12-08

- **Fix `5s` Live Tracker Update Stalls via DXLink `Trade`/`Quote` Streaming & Clarify `Pos Poll` vs. `5s` Header Label (`multiStreamRSI.py`, `lib/multistream/engine/coordinator.py`, `lib/multistream/engine/providers.py`, `lib/multistream/analytics/kinematics_snapshot.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/app.js`, `lib/multistream/templates/static/charts.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Clarify `Pos 15s Poll` / `Pos 5s Live` vs. Tracker `5s` (`dashboard.html`, `app.js`):** Renamed the header broker poll chip from generic `15s Poll:` to **`Pos 15s Poll:`** (idle, 0 open options) / **`Pos 5s Live:`** (holding open options in RTH) with explanatory tooltips clarifying that `PositionMonitor` polls broker balances/option contracts separately from the underlying stock market-data Tracker **`5s` | `1m`** toggle.
  - **DXLink Channel-3 `Trade` & Tight-Spread `Quote` Live Preview (`coordinator.py`, `providers.py`, `kinematics_snapshot.py`):** Added thread-safe `MinuteCoordinator.record_live_quote()` / `get_all_live_quotes()` (prioritizing `Trade` prints for `4.0s` and rejecting wide-spread quotes `> 2%`) fed by a secondary error-isolated DXLink WS `channel: 3` subscription (`Trade` + `Quote`, `acceptAggregationPeriod: 2.0`) alongside `channel: 1` `Candle{=1m}`. Updated `build_kinematics_snapshot_data()` and `build_symbol_kinematics_history()` (`include_live_ticks=True` only) to use `_resolve_live_preview_candidate()`, filling post-finalization gaps before new 1m candles arrive and exposing `tick_time_utc` + `is_live_tick` without altering 1m bars, `ChartCaptureManager`, `OptionBuyer`/`OptionSeller` risk filters, or `lib/parms.ini`.
  - **Independent Frontend `5s` Timer & Timestamp-Aware Chart Merge (`app.js`, `charts.js`):** Replaced the drifted 2.5s-gated `>= 4800ms` kinematics fetch with a dedicated non-blocked 5,000 ms interval (`_tracker5sTimer` / `_fetchTracker5sSnapshot()`), tightened `ensureDeepHistoryForSymbol()` staleness to `4500ms` with cache-busting `&_ts=`, made `_mergeCxHistorySeries()` resolve collisions by `tick_time_utc` and bar finalization status, and displayed `Live Tick ... HH:MM:SS` + live cyan marker in `#cxHoverHud`.

## `v0.1.148` — 2026-12-08

- **Contract Details `Inspect Actions` Bar & `Parms` Snapshot Modal (`multiStreamRSI.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/trade_modals.js`, `lib/multistream/templates/static/analytics_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **`Inspect Actions` Segmented Bar (`trade_modals.js`, `dashboard.html`):** Updated the **Open & Closed Contracts Quick Ledger** (`#wsContractLedgerBody`) column header from `Inspect` to **`Inspect Actions`** and replaced the separate buttons with a compact segmented Cyan action bar (`Chart` | `Parms` | `Visualize Trades`), where **`Visualize Trades`** launches `#dynamicExitRulesModal` directly focused on that contract (`open:<contract>` / `closed:<trade_id>`).
  - **Contract `parms.ini` Snapshot Inspector (`#contractParmsModal`, `trade_modals.js`, `analytics_modals.js`):** Wired **`Parms`** in the bar to `openContractParmsModal()`, displaying the recorded At-Trade vs. Active live `lib/parms.ini` parameter diffs (backed by `/api/parms-snapshot`), structured `[option_seller]`/`[option_buyer]` tables, a full redacted `parms.ini` viewer with **`Copy .ini`**, `Escape`-key dismissal, and a **`Visualize Trades →`** button (`← Back to Parms`). Zero changes to live trading/risk logic or `lib/parms.ini`.

## `v0.1.147` — 2026-12-08

- **Add `Today` Trading-Day Summary Row to Option Seller & Option Buyer Cards (`multiStreamRSI.py`, `lib/multistream/trackers/history_tracker.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/app.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **US/Eastern Trading-Day Totals (`history_tracker.py`):** Refactored `_compute_overall_order_counts()` to delegate to `_compute_order_counts(target_date_et=None)` and added current US/Eastern trading-day fields (`today_market_date`, `today_closed_count`, `today_sell_orders`, `today_win_count`, `today_loss_count`, `today_cost_basis`, `today_proceeds`, `today_pnl_dollars`, `today_pnl_pct` in `get_seller_summary()`, plus `today_open_count`, `today_buy_orders`, `today_open_cost_basis`, `today_open_market_value`, `today_open_pnl_dollars`, `today_open_pnl_pct` in `get_buyer_summary()`).
  - **Dashboard Summary Row (`dashboard.html`, `app.js`):** Added **`Today`** directly above **`This Run`** on both the **Option Seller (1m Sync)** and **Option Buyer** cards across the Hub rail (`#hubOptionSellerTodayCounts`, `#hubOptionBuyerTodayCounts`), Contract Details workspace (`#wsContractOptionSellerTodayCounts`, `#wsContractOptionBuyerTodayCounts`), and Orders drawer (`#optionSellerTodayCounts`, `#optionBuyerTodayCounts`), rendering closed/open contract counts, live order totals, color-coded realized/open P/L, and full Win/Loss & percentage tooltips. Zero changes to live `OptionBuyer`/`OptionSeller` trading/risk logic or `lib/parms.ini`.

## `v0.1.146` — 2026-12-08

- **Add `5s` | `1m` Live Update Cadence Toggle to Symbol Multi-Stream Inspector (`multiStreamRSI.py`, `lib/multistream/indicators.py`, `lib/multistream/analytics/kinematics_snapshot.py`, `lib/multistream/web/admin_server.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/app.js`, `lib/multistream/templates/static/charts.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Non-Mutating Intra-Minute Live Preview (`indicators.py`, `kinematics_snapshot.py`, `admin_server.py`):** Added `SessionRSI.preview_rsi(close)` (computes read-only Wilder RSI estimates without advancing bar counters or averages) and optional `?include_live_ticks=1` support on `/api/kinematics` & `/api/kinematics/history` (`build_kinematics_snapshot_data`, `build_symbol_kinematics_history`), exposing developing `tick` prices, smoothed `HMA`/`EMA` curves, `v`/`a`, `Next-Step Projection`, `30D RSI`, and `Crossover` signals while preserving finalized `1m` defaults.
  - **Inspector `5s` | `1m` Toggle (`dashboard.html`, `app.js`, `charts.js`):** Added `#trackerCadenceToggle` (`5s` | `1m`, persisted in `localStorage` as `jboa_tracker_cadence`, defaulting to `1m`) next to `Inspect Symbol:`. Selecting `5s` refreshes live intra-minute telemetry and the 3-Panel Crossover Chart on a 5-second cadence (`LIVE · 5s` / `· 5s Live`), while switching back to `1m` clears provisional ticks and restores finalized 1-minute bar updates. Zero changes to live `OptionBuyer`/`OptionSeller` execution, risk filters, or `lib/parms.ini`.

## `v0.1.145` — 2026-12-08

- **Tastytrade `ReadTimeout` Resilience & `OPTION_BUY_CHAIN_FAILED` Log Deduplication (`multiStreamRSI.py`, `lib/multistream/http_pool.py`, `lib/multistream/brokers/tastytrade.py`, `lib/multistream/analytics/option_logs.py`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Thread-Local HTTP Sessions (`http_pool.py`):** Replaced the process-global shared `requests.Session` with thread-local keep-alive sessions (`threading.local()`) so concurrent `OptionBuyer` Phase 2 chain prefetches and broker pollers never contend on or corrupt a shared session, and added `reset_http_session()` (called automatically on request errors) so wedged keep-alive sockets are discarded cleanly.
  - **Transient `GET` Retry & Nested-Chain Fallback (`tastytrade.py`):** Updated `TastytradeClient._request_json()` so idempotent `GET` requests fail fast at `15.0s` on attempt 1 (dropping dead keep-alive sockets) and automatically perform 1 clean-socket retry (`25.0s` timeout) on `TimeoutError` / `OSError` / `URLError` / `HTTPException` (strictly preserving zero retry on `POST`/`DELETE`/`PUT` order calls), and added same-day stale `_nested_chain_cache` fallback in `get_option_chain_nested()` if an intraday TTL refresh still fails transiently.
  - **Decision Log Deduplication & Full Detail Parsing (`option_logs.py`):** Added `OPTION_BUY_CHAIN_FAILED` / `OPTION_SELL_CHAIN_FAILED` to the 2.5s paired-row deduplication against structured `OPTION_*_ANALYSIS` `REJECTED` rows (eliminating duplicate `-- / --` rows), and skipped parenthesized `key=value` splits in fallback log parsing so exception details containing `(host='api.tastyworks.com', port=443)` or `(read timeout=20.0)` are no longer truncated. Zero changes to risk filters, broker auth, order routing, or `lib/parms.ini`.

## `v0.1.144` — 2026-12-07

- **Honor Single-Character Ticker Symbols in Decision Logs & Tracker Search (`multiStreamRSI.py`, `lib/multistream/analytics/option_logs.py`, `lib/multistream/templates/static/trade_modals.js`, `lib/multistream/templates/static/app.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Decision & Execution Logs Search (`option_logs.py`, `trade_modals.js`):** Fixed single-letter alphabetic queries in `#optLogSearchInput` / `/api/option-logs` (e.g., `V`, `F`, `C`, `T`) so they match strictly against exact `symbol` / OCC contract root (`V261231C00440000`) instead of substring-matching letters inside `reason` (`rsi_above_buy_threshold`, `rsi_unavailable`), `event`, `provider`, or unrelated tickers (`CRWV`, `NVDA`). Multi-character queries (`>= 2` chars) preserve full symbol, contract, and reason filtering, and `_matches_exact_symbol` now also normalizes spaces and `"--"` empty symbols.
  - **Main Kinematics Table Search (`app.js`):** Updated `applyFilters()` (`#symbolSearch`) so single-letter alphabetic queries prioritize exact symbol matches (e.g., `V` → `V` only instead of `CRWV`/`NVDA`), falling back to `startsWith` then `includes` only when no exact single-character symbol matches. Zero changes to live trading/risk logic or `lib/parms.ini`.

---

## `v0.1.143` — 2026-12-07

- **Add Dedicated Illustrated UI Style Guide (`docs/UI_STYLE_GUIDE.md`, `lib/multistream/web/admin_server.py`, `README.md`, `docs/FRONTEND_DASHBOARD.md`):**
  - Created standalone **`docs/UI_STYLE_GUIDE.md`** (`JBOA-RSI-DOC-06`) documenting every UI style across the Port `5001` Live Operational Dashboard and Port `3000` Pine Script Companion Studio with interactive dark-theme Mermaid visual specimens, ASCII layout diagrams, verbatim Tailwind/CSS token tables, Cyan Interactive Invariant rules, 6-theme owner hash branding, Hub Cards vs. Display Panels, `TZ: PST` data chips, Push Buttons / Toggles / Urgency controls, `Actions ▾` menus, Runtime Status Pills vs. Dashed Startup Config Tags, 4-Quadrant & Log Decision badges, Modal z-index stacking, and SVG chart palettes.
  - Registered `docs/UI_STYLE_GUIDE.md` in `_DOCS_PREFERRED_ORDER` inside `lib/multistream/web/admin_server.py` so it renders directly in the `#docsModal` **Docs** viewer, and linked it from `README.md`, `docs/FRONTEND_DASHBOARD.md`, and `docs/CHANGELOG.md`. Zero changes to live trading/risk logic or `lib/parms.ini`.

---

## `v0.1.142` — 2026-12-07

- **Update Analytics Picker Heading (`multiStreamRSI.py`, `lib/multistream/templates/static/analytics_modals.js`):**
  - Changed the `#analyzeDayModal` landing heading (`renderTradeAnalyzerLanding()`) from **`Choose an Analysis Action`** to **`Choose an Analyzer`**. Zero changes to live trading/risk logic or `lib/parms.ini`.

---

## `v0.1.141` — 2026-12-07

- **Rename `Trade Analyzer` to `Analytics` Across Dashboard UI (`multiStreamRSI.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/analytics_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - Updated the Main Hub top-row card (`#hubTradeAnalyzerCard`), Contract Actions dropdown menu item (`#wsContractBtnAnalyzeDay`), `#analyzeDayModal` header/title/loading state/tooltips, `analytics_modals.js` landing title, and **`← Back to Analytics`** navigation button labels across `#analyzeDayModal` and `#dynamicExitRulesModal` (`Visualize Trades`). Zero changes to live trading/risk logic or `lib/parms.ini`.

---

## `v0.1.140` — 2026-12-07

- **Eliminate Startup Warmup/Seeding Delays & Prevent Prolonged RTH Missing-Bar Outages (`multiStreamRSI.py`, `lib/multistream/engine/providers.py`, `lib/multistream/trackers/market_trackers.py`, `docs/TRADING_ALGORITHMS_AND_RISK.md`):**
  - **Batched 30-Day Daily RSI Seeding (`market_trackers.py`):** Added `_fetch_daily_bars_batch_sync()` and `_store_seed_baseline()` so `DailyRsi30Tracker.seed_all()` fetches completed daily closes across all configured symbols in 50-symbol Alpaca `StockBarsRequest` chunks (falling back to IEX and per-symbol `yfinance` only for symbols with fewer than `31` prior closes), replacing 28 sequential startup HTTP calls (~4s) with a single batch request while keeping identical Wilder(30) state and logging.
  - **Single-Pass Concurrent Warmup & Same-Day Recovery Clamp (`providers.py`):** Replaced `_run()`'s `t.average_gain is None` check with `_initial_warmup_done` so thinly-traded symbols with `<15` warmup bars (e.g., `SURE` returning 1 bar) no longer trigger a second full 28-symbol DXLink warmup (~7.3s) immediately before live streaming; pre-fetched `_tastytrade_get_quote_token()` once and ran 10-symbol `TASTYTRADE` warmup chunks concurrently via `asyncio.gather()`; yielded between `seed_history()` calls; and unified `_recover_bounds()` to clamp `start` to `last_timestamp + 1m` in both `regular` and `extended` modes plus drained `TASTYTRADE` recovery requests in `consume()` via `_recover_tastytrade_batch()` (14-symbol concurrent DXLink chunks instead of 28 sequential sockets).
  - **DXLink Handshake/Idle/RTH-Stall Watchdogs & Disconnected RTH Catch-Up (`providers.py`):** Bounded `_dxlink_fetch_candles_batch()` with a `12s` `CHANNEL_OPENED` handshake timeout and `UNAUTHORIZED` double-rejection cache invalidation, and replaced `run_tastytrade()`'s unbounded `async for message in ws:` loop with a `15s` poll enforcing a `15s` pre-`CHANNEL_OPENED` timeout, `70s` frame read/keepalive timeout, `90s` RTH `FEED_DATA` stall detection (`TASTYTRADE_RTH_FEED_STALL`), `19h` proactive token rotation even while idle overnight, and `_tt_quote_cache` clearing on premature close/handshake failures—mirroring critical disconnect/auth/recovery warnings to root `logging` (`today.log`). Added `_tastytrade_rth_catchup_loop()` to batch-fetch missed closed RTH minutes via historical DXLink WS #1 (`REST_BACKFILL`) whenever `TASTYTRADE` WS #2 remains disconnected during RTH. Zero changes to live trading/risk filters or `lib/parms.ini`.

---

## `v0.1.139` — 2026-12-07

- **Recover Older Multi-Day & Expired Contracts via Paginated Orders & Alpaca `FILL` / `OPEXP` Activities (`multiStreamRSI.py`, `lib/multistream/trackers/history_backfill.py`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Paginated Broker Orders (`history_backfill.py`):** Updated `startup_backfill()` to paginate Alpaca `GetOrdersRequest` (`until` cursor across up to 10 pages / 5,000 orders) instead of stopping after a single 500-order page where older buy fills (such as multi-week contracts that expired worthless via `OPEXP`) could be truncated by newer canceled/filled orders.
  - **Alpaca `/account/activities/FILL` Backfill & Hardened `OPEXP` Recovery (`history_backfill.py`):** Added `_alpaca_activities_get()` (supporting list/dict payloads and `/account/activities?activity_types=*` fallback with `WARNING`-level API error logging) and `_fetch_broker_fill_activities()` to pull permanent Alpaca `FILL` ledger records (with partial-fill aggregation by `order_id` and timestamp/qty deduplication) into `filled_orders` before FIFO/OPEXP matching. Updated `per_symbol_lookup_syms` to check `seen_filled_buy_syms` (actual filled buy orders rather than any order status, so canceled orders no longer mask missing buy fills) using `QueryOrderStatus.ALL`, and added OCC regex extraction from `OPEXP` descriptions plus `OPTION_HISTORY_OPEXP_UNMATCHED` warnings and `orders` / `opexp_activities` / `fill_activities` / `expired_closed` counts in `OPTION_HISTORY_BACKFILL` startup logs. Zero changes to live trading/risk logic or `lib/parms.ini`.

---

## `v0.1.138` — 2026-12-07

- **Compact `Decision` Column & Remove Blank Space Before `Reason / Details` (`multiStreamRSI.py`, `lib/multistream/templates/static/trade_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - Updated both **Buy / Sell Decision & Execution Logs** (`#optionLogsModal`) and **Trade-Scoped Buy / Sell Log Details** (`#optionLogDetailsModal`) tables so the numeric/metadata columns and `Decision` use shrink-fit `w-px` sizing, `Decision` badges are bounded to `max-w-[130px]` with clean line wrapping (`<wbr>` at `(` plus `break-words`) so long `ORDER_SUBMITTED(...)` / `DRY_RUN_ORDER(...)` tags never stretch short `REJECTED` rows horizontally, and `Reason / Details` expands cleanly (`w-full min-w-[260px]`) directly adjacent to `Decision`. Zero changes to live trading/risk logic or `lib/parms.ini`.

---

## `v0.1.137` — 2026-12-07

- **Count Worthless Option Expirations (`OPEXP`) in Closed Trades & Realized P/L (`multiStreamRSI.py`, `lib/multistream/trackers/history_backfill.py`, `lib/multistream/trackers/history_tracker.py`, `lib/multistream/analytics/ratchet_analysis.py`, `lib/multistream/analytics/day_analysis.py`, `lib/multistream/analytics/buy_analysis.py`, `lib/multistream/analytics/strike_analysis.py`, `lib/multistream/templates/static/trade_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Broker `OPEXP` & OCC Expiry Backfill (`history_backfill.py`):** Added `_fetch_broker_opexp_activities()` (querying Alpaca `/account/activities/OPEXP` and Tastytrade Expiration transactions) and `_resolve_option_expiry_close_dt()` in `startup_backfill()`. Unmatched long option lots with a matching `OPEXP` activity—or whose OCC expiration date has passed while absent from open broker positions—are now recorded into `closed_contracts` at `$0.00` exit proceeds (`reason="option_expired_worthless"`, `is_expired=True`, deterministic `OPEXP:*` trade ID), capturing the full `-100%` lost cost basis in `Closed Trades`, `Realized P/L`, `Loss` count, and Trade Analyzer metrics without inflating sell-order counts.
  - **Live Missing-Open Expiry Reconciliation & `$0.00` Exit-Price Guards (`history_tracker.py`, `ratchet_analysis.py`, `day_analysis.py`, `buy_analysis.py`, `strike_analysis.py`):** Updated `_reconcile_missing_open_contract()` to close expired open contracts on broker `OPEXP` or passed OCC expiry, and fixed `$0.00` falsy fallbacks in `record_sell()`, `_fill_minute_gaps()`, `_enrich_closed_trade_worker()`, and the analyzer modules so `$0.00` exit prices are never replaced by `entry_price` (`$0` P/L) or dropped from historical trajectories.
  - **Contract Details & Drilldown Display (`trade_modals.js`):** Added `c.reason` closing-reason fallback in the Contract Details quick ledger and `Expired:` / **`EXPIRED WORTHLESS`** labels in Option Seller Drilldown. Zero changes to live trading/risk logic or `lib/parms.ini`.

---

## `v0.1.136` — 2026-12-07

- **`Today` Default, Log `mtime` Skip & Browser Timezone Formatting (`multiStreamRSI.py`, `lib/multistream/analytics/option_logs.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/app.js`, `lib/multistream/templates/static/trade_modals.js`, `lib/multistream/templates/static/analytics_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **File `mtime` Skip & Larger Cache (`option_logs.py`):** Added `_list_provider_option_log_files_with_mtime()` so `read_option_analysis_logs()` skips opening/parsing any `.log` file whose `st_mtime < start_epoch - 60s`, and raised `_OPTION_LOG_FILE_CACHE_MAX_ENTRIES` from `128` to `512` to eliminate LRU cache thrashing across multi-week buyer/seller log archives.
  - **`Today` Default + `Today` / `All` Toggles (`dashboard.html`, `app.js`, `trade_modals.js`):** Defaulted both the **Buy / Sell Decision & Execution Logs** modal (`START = today 00:00`) and the Symbol Inspector **`Recent Buy/Sell Log`** mini-log (`start_ms` = local midnight) to **Today**, adding one-click **`Today`** | **`All`** buttons to expand to full historical logs on demand.
  - **Browser Timezone Display & Reason Window Translation (`dashboard.html`, `app.js`, `trade_modals.js`, `analytics_modals.js`):** Updated `_formatDetailMiniLogTime()` and `#detailBuySellMiniTimeTh` to render in the browser's local timezone (e.g., `Time (PST)`), added `_etClockToBrowserClock()` / `_formatReasonInBrowserTz()` to convert ET entry-window reason text (`outside_entry_window_et(et=...,window=...)`, `before_window(...)`, `after_window(...)`) into the browser's timezone across logs, ledger cells, and **Analyze – Buy Side** entry times/reasons (preserving original ET text in tooltips). Zero changes to live trading/risk logic or `lib/parms.ini`.

---

## `v0.1.135` — 2026-12-07

- **Fix `Analyze – Buy Side` Multi-Week Timeout (`multiStreamRSI.py`, `lib/multistream/analytics/buy_analysis.py`, `lib/multistream/templates/static/analytics_modals.js`):**
  - **Eliminate Cold Double Disk Read & Vectorize Gate Search (`buy_analysis.py`):** Removed the duplicate full-disk `minute-summary-*.jsonl` parse (`raw_bar_lookup` / `_load_minute_summary_kinematics_index`), cached `(minute_start_utc -> ET date/epoch)` timestamp parsing across lines, switched signal deduplication and trade lookup to `ts_epoch` integer arithmetic and binary search (`_find_exact_minute_bar`), added `_BUY_FORWARD_CACHE` keyed by `(file_signature, empirical_beta)` so multi-week causal forward horizons (`+5m/+10m/+15m/+30m`, `MFE/MAE`) persist across date-range queries, pre-screened bars to candidate oversold ceilings with split `lb==0` core tuples (`fast_bars_core`), and restricted final baseline/optimal deduplication to `screened_bars` instead of rescanning all regular-session bars.
  - **90s Client Abort Headroom (`analytics_modals.js`):** Updated `runAnalyzeBuy()` to use `_ANALYZE_BUY_TIMEOUT_MS = 90000` (with matching timeout notice) so initial cold scans over multi-month JSONL archives do not abort prematurely. Zero changes to live trading/risk logic or `lib/parms.ini`.

---

## `v0.1.134` — 2026-12-06

- **Add `Analyze – Buy Side` Workspace Using `logs/minute-summary-*.jsonl` (`multiStreamRSI.py`, `lib/multistream/analytics/__init__.py`, `lib/multistream/analytics/buy_analysis.py`, `lib/multistream/web/admin_server.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/analytics_modals.js`, `docs/FRONTEND_DASHBOARD.md`, `docs/CONFIGURATION_AND_API_REFERENCE.md`):**
  - **Backend Analyzer & Endpoint (`buy_analysis.py`, `admin_server.py`):** Added `analyze_buy_side()` and `GET /api/analyze-buy?from=YYYY-MM-DD&to=YYYY-MM-DD` (gated by `[dashboard] analyze_day=true`), reading regular-session `logs/minute-summary-*.jsonl` snapshots to compute causal same-day forward returns (`+5m/+10m/+15m/+30m`, `MFE/MAE`, `Win-First` vs. `Immediate-Red`), audit closed trades at entry (`KEPT` vs. `FILTER`), attribute performance across `Regime`, `Forecast/Crossover`, `Time of Day (ET)`, `NASDAQ (QQQ)`, `30D RSI Band`, and `Symbol`, and evaluate candidate `[general]`/`[option_buyer]` gate configurations.
  - **Trade Analyzer Buy-Side Panels (`dashboard.html`, `analytics_modals.js`):** Added **`Analyze – buy side`** (`#hubTradeAnalyzerCard` updated to `5 Tools`) featuring 5 summary KPI cards, a switchable **`Signal Map (RSI vs Velocity v)`** & **`Time-of-Day Edge (ET)`** interactive SVG chart (`#analyzeBuyChartSvg`) with executed-trade overlays and hover crosshairs, optimal `[general]`/`[option_buyer]` `lib/parms.ini` diff & Top 6 candidate table, 6-tab attribution tables, and an executed-trade/signal entry gate audit table. Zero changes to live trading/risk logic or `lib/parms.ini`.

---

## `v0.1.133` — 2026-12-06

- **Exit Reason Totals Summary Strip on `Analyze – Ratchet` Scatter Legend (`multiStreamRSI.py`, `lib/multistream/templates/static/analytics_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Dynamic Per-Reason Counts & Net P/L (`analytics_modals.js`):** Added `#ratchetExitReasonTotalsSlot` (`_buildRatchetExitReasonTotalsHtml()`) right-aligned on the **Ratchet Boundary & Data Scatter** legend bar, breaking down the currently selected/checked trades by exit reason (**`Ratchet`**, **`BE`**, **`Safe`**, **`Target`**, **`Stop/Loss`**) with live trade counts, net P/L (`$`), average `%` hover tooltips, and instant synchronization whenever per-row checkboxes, source filters, or `What-If (Optimal)` / `In-Place (Baseline)` parms change. Zero changes to trading logic or `lib/parms.ini`.

---

## `v0.1.132` — 2026-12-06

- **3-Way Toggle for `Analyze – Ratchet` Drawdown & P/L Visualization (`multiStreamRSI.py`, `lib/multistream/templates/static/analytics_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **`Drop Floor (Peak vs -DD%)` Default View (`analytics_modals.js`):** Replaced the sideways `DD Boundary` axes with **`Drop Floor (Peak vs -DD%)`** (default), placing **`Peak Profit MFE (%)`** horizontally (`→`) and signed **`Drawdown From Peak (-DD%)`** vertically downward from `0%`, so **Safe Hold (`>= Floor`)** stays cleanly above the stepped `-eff_dd_pct` ceiling and **Ratchet Exit Trigger Zone (`< Floor`)** sits below, complete with `-1.5%` `Min Floor`, vertical `BE +X%` arming line, right-aligned stacked tier callouts, comparison boundary, minute cloud, and foreground `★ Actual Exit` stars.
  - **`Trade Bars (Peak vs Kept)` & `P/L Envelope (Peak vs P/L%)` (`analytics_modals.js`):** Added **`Trade Bars (Peak vs Kept)`** (trades sorted by Peak MFE % with Peak MFE ghost bars, rose drawdown giveback gap, zone-colored solid Kept P/L bars, per-bar minute cloud dots, foreground `★ Actual Exit` stars, weighted bar hover/right-click picking, and bar-column trace animation) alongside **`P/L Envelope (Peak vs P/L%)`**, preserving pan/zoom, Scale presets, and Trace/Exit Details workflows across all 3 views. Zero changes to trading logic or `lib/parms.ini`.

---

## `v0.1.131` — 2026-12-06

- **Render `★ Actual Exit` Stars Above Overlapping Circles (`multiStreamRSI.py`, `lib/multistream/templates/static/analytics_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Layered Scatter Rendering (`analytics_modals.js`):** Separated `buildRatchetScatterSvg()` output into `linkEls` (dashed comparison lines below markers), `markerEls` (circles, diamonds, squares, profit targets), and `actualStarEls` (`★ Actual Exit` grey stars drawn in a foreground pass above markers), ensuring every unclipped `★ Actual Exit` star remains clearly visible when overlapping a Stop/Loss or Held Safe circle (including identical `In-Place (Baseline)` exits). Zero changes to trading logic or `lib/parms.ini`.

---

## `v0.1.130` — 2026-12-06

- **Refine `Trade Analyzer` Landing Header & Badge Colors (`multiStreamRSI.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/analytics_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Replaced `Actions ▾` Header Dropdown with `← Back to Main Panel` (`dashboard.html`):** Removed `#analyzeDayActionsWrap` / `#btnAnalyzeDayActions` from the `#analyzeDayModal` header and placed **`← Back to Main Panel`** (`#btnTradeAnalyzerMainPanel`) in its position to close the modal and return cleanly to `#mainHubPanel`.
  - **Non-Cyan Informational Tags & Updated Copy (`dashboard.html`, `analytics_modals.js`):** Updated `#tradeAnalyzerActionBadge` (`Select an Action`) to neutral slate (`bg-slate-800/90 text-slate-300 border-slate-600/80`) and the **`Overall analysis`** card `all parms` badge to violet (`bg-violet-500/15 text-violet-300 border-violet-500/35`), reserving cyan strictly for selectable buttons/controls, and removed the `from Actions ▾` / `or from Actions ▾` phrasing from `#analyzeDaySubtitle` and the landing helper text. Zero changes to trading logic or `lib/parms.ini`.

---

## `v0.1.129` — 2026-12-06

- **Simplify `Trade Analyzer` Card Footer (`multiStreamRSI.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/app.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Removed `Ratchet Mode` Footer Item (`dashboard.html`, `app.js`):** Removed the `Ratchet Mode` label and `#hubAnalyzerDynMode` value from `#hubTradeAnalyzerCard` and laid out the remaining 3 footer metrics (**`Actions`**, **`Closed Trades`**, **`Realized P/L`**) cleanly across 3 columns. Zero changes to trading logic or `lib/parms.ini`.

---

## `v0.1.128` — 2026-12-06

- **Promote `Trade Analyzer` to Top-Row Workspace Card on Main Panel (`multiStreamRSI.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/app.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **First-Class Main Panel Card (`dashboard.html`, `app.js`):** Added `#hubTradeAnalyzerCard` (`#hubTradeAnalyzerWrap`) to `#hubWorkspaceCardsGrid` alongside **`Symbol/Option Price Tracker`** and **`Contract Details`** (scaling the top cards row cleanly across 3 equal columns when `[dashboard] analyze_day = true`, with live `Closed Trades`, `Realized P/L`, and `Ratchet Mode` telemetry, or 2 columns when disabled) and removed **`Trade Analyzer`** (`#btnAnalyzeDay`) from the Main Header **`Actions ▾`** drop-down list (`#headerActionsMenu`). Zero changes to trading logic or `lib/parms.ini`.

---

## `v0.1.127` — 2026-12-06

- **Ensure Consistent Actual-Trade Matching in Ratchet `Exit Details` (`multiStreamRSI.py`, `lib/multistream/templates/static/analytics_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Lazy `/api/option-history` Hydration (`analytics_modals.js`):** Updated `openExitDetailsFromRatchet()` to fetch `/api/option-history` on demand when `latestOptionHistory` has not yet been populated (e.g., when opening **Trade Analyzer** directly from the main panel before opening **Contract Details** or **Visualize Trades**). Executed and open trades now consistently display their recorded **`CLOSED TRADE`** / **`OPEN POSITION`** broker exit audit (with Order IDs, At-Trade `parms.ini` snapshot, and execution log) while the **`Analyze – Ratchet Replay`** banner reflects the active scope's simulated **`What-If (Optimal)`** (or **`In-Place (Baseline)`**) exit. Zero changes to trading logic or `lib/parms.ini`.

---

## `v0.1.126` — 2026-12-06

- **Highlight Corresponding `★ Actual Exit` Star on Focus or Selection (`multiStreamRSI.py`, `lib/multistream/templates/static/analytics_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Layered Star Focus Overlay (`analytics_modals.js`):** Added `#ratchetActualStarFocusLayer` above the scatter markers so whenever an executed trade's circle, diamond, square, or star is hovered on the chart, hovered in the **Per-Trajectory Ratchet Replay** table, selected via the right-click context menu (including per-item hover in overlapping-marker popups), or traced on the chart, its corresponding `★ Actual Exit` star and connecting dashed line immediately illuminate in high-contrast gold (`#fde047` star + halo + `★ Actual` label) — making even same-coordinate overlapped stars and edge-clipped stars clearly visible. Zero changes to trading logic or `lib/parms.ini`.

---

## `v0.1.125` — 2026-12-06

- **More Prominent Dashed Actual-Exit Links on Ratchet Chart (`multiStreamRSI.py`, `lib/multistream/templates/static/analytics_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Visual Clarity (`analytics_modals.js`):** Increased contrast, stroke width (`1.6px`), opacity (`0.8`), and dash spacing (`4,3`) on the dashed line connecting each grey `★ Actual Exit` star to its colored simulated Ratchet marker so the actual-vs-simulated exit shift is easier to read against the chart background. Zero changes to trading logic or `lib/parms.ini`.

---

## `v0.1.124` — 2026-12-06

- **Add `Exit Details` Action to `Analyze – Ratchet` Context Menu (`multiStreamRSI.py`, `lib/multistream/templates/static/analytics_modals.js`, `lib/multistream/templates/static/trade_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Ratchet Context Menu & Exit Audit (`analytics_modals.js`, `trade_modals.js`):** Added **`Exit Details →`** (plus inline **`Exit`** action buttons inside overlapping-marker menus) to `#ratchetScatterContextMenu` for both chart markers and Per-Trajectory Ratchet Replay table rows. Clicking **`Exit Details`** opens `#closingRulePopupModal` (`openExitDetailsFromRatchet()`) with an injected **Analyze – Ratchet Replay (`What-If (Optimal)` / `In-Place (Baseline)`)** summary banner comparing simulated P/L, peak MFE, exit drawdown, volatility/spread multiplier, and `Δ vs Actual`, supporting matched executed/open trades as well as simulated `Min-Summary` (`window_close` / simulated Tier 1–4 triggers) and option-chain trajectories without extraneous `/api/option-logs` lookups. Zero changes to trading logic or `lib/parms.ini`.

---

## `v0.1.123` — 2026-12-06

- **Restore `Analyze – Ratchet Scope` Pop-Up (`multiStreamRSI.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/analytics_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Ratchet-Exclusive Scope Pop-Up (`dashboard.html`, `analytics_modals.js`):** Restored `#analyzeRatchetScopeModal` (**`Analyze – Ratchet Scope`**, allowing selection between **`Trades Only`** and **`All Contract Data`** strictly within the staged `From–Through` dates), triggered whenever clicking **`Run Ratchet Analysis →`** inside **Analyze – Ratchet** (staging card or parameter bar), clicking the compact **`Scope:`** trigger (`#btnOpenRatchetScopeModal`), or launching **`Ratchet →`** from `Analyze Daily P/L`. Other Trade Analyzer actions (`Overall analysis`, `Analyze Daily P/L`, `Visualize Trades`) remain unaffected. Zero changes to trading logic or `lib/parms.ini`.

---

## `v0.1.122` — 2026-12-06

- **Clarify `Analyze Daily P/L` & Trade Analyzer Action Navigation (`multiStreamRSI.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/analytics_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Per-Action Title & Back Navigation (`dashboard.html`, `analytics_modals.js`):** Added **`← Back to Trade Analyzer`** (`#btnTradeAnalyzerBack`) in the `#analyzeDayModal` header whenever an analysis action is active, changed the modal title (`#analyzeDayModalTitle`) to **`Analyze Daily P/L`** (and **`Analyze – Ratchet`** / **`Overall Analysis`**) while hiding the duplicate action badge, and removed the redundant top-bar **`Show Daily P/L Chart →`** CTA from `#tradeAnalyzerParamsBar`.
  - **Streamlined Staging Card (`analytics_modals.js`):** Removed **`Step 2`** labels and the duplicate center **`Analyze – daily P/L`** heading, changed read-only `Window:` / `Metric:` status pills away from cyan (keeping cyan reserved for selectable buttons), and updated helper wording to `Pick a Window and Metric, or select Ranges / Single Days / From–Through and Metric above, then click below to plot.` Zero changes to trading logic or `lib/parms.ini`.

---

## `v0.1.121` — 2026-12-06

- **Redesign Analysis Workflow into `Trade Analyzer` (`multiStreamRSI.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/analytics_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Main Header & Actions Bar (`dashboard.html`):** Removed **`Visualize Trades`** from the Main Header **`Actions ▾`** dropdown (`#headerActionsMenu`) and renamed **`Analyze Trades`** (`#btnAnalyzeDay`, plus `#wsContractBtnAnalyzeDay` in Contract Actions) to **`Trade Analyzer`**.
  - **Action-First Parameter Workflow (`dashboard.html`, `analytics_modals.js`):** Renamed `#analyzeDayModal` to **`Trade Analyzer`**, added **`Visualize Trades`** to its **`Actions ▾`** bar (`#analyzeDayActionsMenu`) with **no parameters** (opening `#dynamicExitRulesModal` with **`← Back to Trade Analyzer`**), and redesigned the modal body and contextual `#tradeAnalyzerParamsBar` so operators first select an action (**`Overall analysis`**, **`Analyze - ratchet`**, **`Analyze – daily P/L`**, or **`Visualize Trades`**) and only then see the applicable parameters (`Ranges` / `Single Days` / `From–Through` shared across `Overall analysis`, `Analyze - ratchet`, and `Analyze – daily P/L`, plus inline `Scope` for `Analyze - ratchet` and `Window`/`Metric` for `Analyze – daily P/L`). Zero changes to trading logic or `lib/parms.ini`.

---

## `v0.1.120` — 2026-12-06

- **Hide `Legacy Main Panel` Option via `[general] hide_legacy_main_pnl` (`multiStreamRSI.py`, `lib/parms.ini`, `lib/multistream/config.py`, `lib/multistream/web/admin_server.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/app.js`, `docs/CONFIGURATION_AND_API_REFERENCE.md`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Configuration Flag (`lib/parms.ini`, `config.py`, `admin_server.py`):** Added `[general] hide_legacy_main_pnl = true` (env fallback `HIDE_LEGACY_MAIN_PNL`, strict `true` default), exposed in `FEATURE_CONFIG` startup logs, `/cli/status`, and `window.__DASHBOARD_CONFIG__.hideLegacyMainPnl`.
  - **Main Hub UI Gating (`dashboard.html`, `app.js`):** Marked `#hubLegacyCard` hidden by default and controlled its visibility plus `#legacy` workspace routing from `HIDE_LEGACY_MAIN_PNL` so the **`Legacy Main Panel`** option does not display on the Main Hub unless `hide_legacy_main_pnl = false`. Zero changes to trading or risk filter logic.

---

## `v0.1.119` — 2026-12-06

- **Strict Timeframe Scoping for `All Contract Data` in `Analyze - Ratchet` (`multiStreamRSI.py`, `lib/multistream/analytics/ratchet_analysis.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/analytics_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **End-of-Range Clamping (`ratchet_analysis.py`):** Clamped `all_contract_data` open-position mark evaluation (`eval_end_utc = min(now_utc, end_utc_bound)`) and option-chain remote bar collection strictly to `[from_date, to_date]` (`US/Eastern`), and kept `overall_date_bounds` aligned with closed-trade bounds so historical runs never pull marks from later dates.
  - **Scope Dialog & Banner Clarity (`dashboard.html`, `analytics_modals.js`):** Updated `#analyzeRatchetScopeModal` to normalize inverted date inputs and display the active `From`–`To` dates directly inside the **All Contract Data** card (`Selected Timeframe · Trades + Chains + Minute-Summary`), and included the active date span inside the results scope banner. Zero changes to live trading/risk filter logic or `lib/parms.ini`.

---

## `v0.1.118` — 2026-12-06

- **Add `Reset Chart` Button to `Analyze - Ratchet` Plot (`multiStreamRSI.py`, `lib/multistream/templates/static/analytics_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - Added a pinned **`↺ Reset Chart`** button (`#btnRatchetResetChart` inside `#ratchetResetChartSlot`) in the top-right corner of the **Analyze - Ratchet** scatter chart canvas (with extra top headroom on stacked tier callout badges so it never collides with `RATCHET T3`), invoking `resetRatchetChart()` to restore default `Focus` pan/zoom, clear any active `Trace trade` line, close open marker context menus, and reset the hover readout. Zero changes to live trading/risk filter logic or `lib/parms.ini`.

---

## `v0.1.117` — 2026-12-06

- **Stop `Trace trade` Line Cleanly at Trade Exit (`multiStreamRSI.py`, `lib/multistream/templates/static/analytics_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - Updated `_buildRatchetTraceSequence()` to stop adding chronological bars past the active trade exit timestamp (`sell_utc` for `What-If (Optimal)` or `base_sell_utc` for `In-Place (Baseline)`) and terminate directly at the plotted exit coordinate, and updated `setRatchetParmsView()` to re-sync active trace endpoints when flipping between `What-If` and `In-Place` modes. Zero changes to live trading/risk filter logic or `lib/parms.ini`.

---

## `v0.1.116` — 2026-12-06

- **Add `Trace trade` Action & Sequential Trajectory Animation in `Analyze - Ratchet` (`multiStreamRSI.py`, `lib/multistream/analytics/ratchet_analysis.py`, `lib/multistream/templates/static/analytics_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Context Menu `Trace trade` Option (`analytics_modals.js`):** Added **`Trace trade ↳`** inside `#ratchetScatterContextMenu` (for both single markers/table rows and overlapping marker menus), invoking `traceTradeOnRatchetChart()` to sequentially connect chronological trade points dot-to-dot inside `#ratchetTraceLayer` with a short pause between steps (`_stepRatchetTradeTrace()`), highlighting the active leading edge and `START` / `END` anchors while remaining synchronized with pan/zoom and `DD Boundary` &harr; `P/L Envelope` view switches, plus **`↺ Replay`** and **`× Clear`** controls in `#ratchetTraceStatusSlot`.
  - **Full Causal Timeline History (`ratchet_analysis.py`):** Pre-populated `rows[].history` across the entire trade lifetime (uniformly capped at 240 points preserving entry & exit) with exact causal `peak_pnl_pct` and `_compound_drawdown_pct` (`dd_pct`) values for accurate sequential trace plotting. Zero changes to live trading/risk filter logic or `lib/parms.ini`.

---

## `v0.1.115` — 2026-12-06

- **Per-Row & Title-Bar Chart Visibility Checkboxes in `Analyze - Ratchet` (`multiStreamRSI.py`, `lib/multistream/analytics/ratchet_analysis.py`, `lib/multistream/templates/static/analytics_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Selective Chart Plotting (`analytics_modals.js`, `ratchet_analysis.py`):** Added `_ratchetHiddenIndices` state (defaulting empty so all rows are checked and displayed together), per-row checkboxes in the **Per-Trajectory Ratchet Replay** table (`toggleRatchetRowVisible()`), and a synced **enable-all / disable-all checkbox in the table title bar** (`#ratchetSelectAllTitleCheckbox` with `X/Y on Chart` readout) plus column-header checkbox (`#ratchetSelectAllColCheckbox`, supporting indeterminate mixed states via `_syncRatchetCheckboxesUi()`).
  - **Exact Point & Minute-Cloud Filtering:** Tagged backend cloud samples with `traj_id` (`ratchet_analysis.py`) and updated `_computeRatchetScatterViewMeta()` so unchecking rows immediately hides their scatter markers, `★ Actual Exit` links, and minute cloud samples via `_rerenderRatchetScatterOnly()` without resetting modal or table scroll position. Zero changes to live trading/risk filter logic or `lib/parms.ini`.

---

## `v0.1.114` — 2026-12-06

- **Add Interactive Pan & Zoom to `Analyze - Ratchet` Charts (`multiStreamRSI.py`, `lib/multistream/templates/static/analytics_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Data-Space Cursor-Anchored Wheel Zoom & Click-Drag Panning (`analytics_modals.js`):** Added `_ratchetCustomViewport`, `_ratchetDragState`, `_clampRatchetCustomViewport()`, `onRatchetScatterWheel()`, `onRatchetScatterMouseDown()`, `onRatchetScatterDblClick()`, `zoomRatchetScatter()`, `resetRatchetScatterPanZoom()`, and partial re-render `_rerenderRatchetScatterOnly()` across both **DD Boundary (`DD% vs Peak`)** and **P/L Envelope (`Peak vs P/L%`)** views and both **`What-If (Optimal)`** and **`In-Place (Baseline)`** `Parms:` modes. Operators can scroll to zoom at the cursor, drag inside the plot box to pan horizontally/vertically, or use toolbar **`−`** / **`Reset (Z%)`** / **`+`** buttons and double-click to reset without disturbing table scroll, hover crosshairs, or the right-click **Visualize Trade** context menu.
  - **Adaptive Grid & Clipped Geometry:** Switched shaded Safe Hold / Trigger Zone / P/L Envelope polygons, stepped boundary walls, comparison walls, and diagonal `100% Peak` reference lines inside `#ratchetPlotClip` to unclamped raw projections (`xRaw()`/`yRaw()`) with adaptive decimal/integer gridline spacing (`_pickRatchetGridStep()`, `_formatRatchetTick()`) and fixed right-side tier callouts with view-clamped connector anchors. Zero changes to live trading/risk filter logic or `lib/parms.ini`.

---

## `v0.1.113` — 2026-12-05

- **Add `Analyze – daily P/L` Mode & Line Chart (`multiStreamRSI.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/analytics_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **`Actions ▾` Menu Item (`dashboard.html`):** Added **`Analyze – daily P/L`** inside `#analyzeDayActionsMenu` alongside **Overall analysis** and **Analyze - ratchet**.
  - **Daily Closed-Trade P/L Line Chart (`analytics_modals.js`):** Added `runAnalyzeDailyPnl()`, `renderAnalyzeDailyPnlModal()`, `renderDailyPnlChartSvg()`, and interactive hover crosshairs (`onDailyPnlChartHover()` / `onDailyPnlChartLeave()`) using the same Single Days dataset (`GET /api/analyze-day?list_dates=1` &rarr; `available_dates`). Plots **P/L Amount ($)** on the left Y-axis against chronological **Trading Day (US/Eastern)** on the bottom X-axis with zero-split emerald/rose shading, **Daily P/L ($)** vs **Cumulative P/L ($)** metric toggle, **`All` | `Last 10` | `From–To`** day window filters, 4 summary KPI cards (Total P/L, Average Daily P/L, Best Day, Worst Day), and a per-day breakdown table with quick **Overall &rarr;** and **Ratchet &rarr;** drilldowns. Zero changes to live trading/risk filter logic or `lib/parms.ini`.

---

## `v0.1.112` — 2026-12-05

- **`Analyze - Ratchet` Visual `What-If (Optimal)` vs `In-Place (Baseline)` Parms Toggle (`multiStreamRSI.py`, `lib/multistream/analytics/ratchet_analysis.py`, `lib/multistream/templates/static/analytics_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Full Baseline Simulation Payload (`ratchet_analysis.py`):** Extended `analyze_ratchet_range()` to collect baseline minute clouds (`scatter.base_sample_cloud`), baseline breakeven threshold (`scatter.boundaries.baseline_breakeven_activation_pct`), per-trajectory baseline plot coordinates (`base_peak_pnl_pct`, `base_dd_at_exit_pct`, `base_zone`, `base_triggered_tier_label`, `base_vol_sigma_pct`, `base_adapt_mult`), and baseline summary win/loss totals so toggling modes requires zero backend re-computation.
  - **`Parms: What-If (Optimal) | In-Place (Baseline)` Switcher (`analytics_modals.js`):** Added `setRatchetParmsView()` and `_getRatchetPointOutcome()` inside **Analyze - Ratchet** (`#analyzeDayModal`), dynamically flipping the 4 summary KPI cards, active shaded `Unarmed` / `Safe Hold` / `Trigger Zone` / `P/L Envelope` boundaries, horizontal `T1..TN` & `BE` thresholds, right-side badge stack, dashed comparison curve (`BASELINE parms.ini` vs `WHAT-IF (Optimal)`), minute cloud, scatter marker placements, hover crosshair readout, and Per-Trajectory Ratchet Replay table while keeping grey `★ Actual Exit` markers visible in both modes. Zero changes to live trading/risk filter logic or `lib/parms.ini`.

---

## `v0.1.111` — 2026-12-05

- **Increase Prominence of Shaded Chart Regions Across Dashboard SVGs (`multiStreamRSI.py`, `lib/multistream/templates/static/analytics_modals.js`, `lib/multistream/templates/static/trade_modals.js`, `lib/multistream/templates/static/charts.js`, `lib/multistream/templates/static/dashboard.css`):**
  - **Ratchet Boundary & Data Scatter (`analytics_modals.js`):** Boosted fill opacities and zone caption contrast for the **Unarmed (`< T1`)** band (`0.07` &rarr; `0.24`), **Safe Hold** polygon (`0.09` &rarr; `0.24`), **Ratchet Exit Trigger Zone** (`0.055` &rarr; `0.16`), and **P/L Envelope** retained-gain band (`0.10` &rarr; `0.24`).
  - **Visualize Trade Dynamic Exit Map (`trade_modals.js`, `dashboard.css`):** Raised base fill opacities for **Profit Target Wall** (`0.065` &rarr; `0.17`), **Min-Hold Grace** (`0.13` &rarr; `0.22`), **Soft Stop-Loss** (`0.08` &rarr; `0.17`), **Hard Stop-Loss** (`0.17` &rarr; `0.28`), and **Stagnant Exit** (`0.11` &rarr; `0.21`), plus highlighted zone fill opacity (`0.28` &rarr; `0.40`).
  - **Kinematics Inspector & Option History Charts (`charts.js`):** Strengthened RSI `>=70`/`<=30` shaded bands (`0.08` &rarr; `0.20`), Option Price gradient fill (`0.22` &rarr; `0.36`), and P/L area shading (`0.08` &rarr; `0.22`). Zero changes to live trading/risk filter logic or `lib/parms.ini`.

---

## `v0.1.110` — 2026-12-05

- **Ratchet Scatter Right-Click `Visualize Trade` Context Action & `Back` Navigation (`multiStreamRSI.py`, `lib/multistream/analytics/ratchet_analysis.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/trade_modals.js`, `lib/multistream/templates/static/analytics_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Right-Click Context Menu (`dashboard.html`, `analytics_modals.js`):** Added `#ratchetScatterContextMenu` triggered on right-click over `#ratchetScatterSvg` markers (snapping the crosshair and supporting overlapping marker disambiguation within `10px`) or Per-Trajectory Ratchet Replay rows, offering **`Visualize Trade →`** (and **`Find Best →`** for executed trades when enabled) with outside-click, scroll, resize, and `Escape` dismissal.
  - **`Visualize Trade` Trajectory Preview & `← Back to Ratchet Chart` (`ratchet_analysis.py`, `trade_modals.js`, `dashboard.html`):** Added `parms_snapshot_id` + capped `history` trajectory series to `/api/analyze-ratchet` `rows`, added `setDynamicExitRatchetPreviewTarget()` and `_dynExitMapReturnState` (`#btnDynExitBackToOrigin`) to `dynamicExitRulesModal` so selected trades open directly on their matching `/api/option-history` record or `[RATCHET]` preview curve and return cleanly to `#analyzeDayModal`, and fixed global `Escape` modal layering so top modals close before `#analyzeDayModal`. Zero changes to live trading/risk filter logic or `lib/parms.ini`.

---

## `v0.1.109` — 2026-12-05

- **Swap `DD Boundary` Scatter Axes to Match `Visualize Trades` (`multiStreamRSI.py`, `lib/multistream/templates/static/analytics_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Swapped Orientation (`DD Boundary (DD% vs Peak)`):** Updated `_computeRatchetScatterViewMeta()` and `renderAnalyzeRatchetScatterSvg()` in `analytics_modals.js` so the default **`DD Boundary (DD% vs Peak)`** view plots **Drawdown % From Peak MFE** along the X-axis (`0%` left &rarr; `max DD%` right) and **Peak Profit MFE (%)** along the Y-axis (`-5%` bottom &rarr; positive peaks upward), aligning horizontal `T1..TN` and `BE` threshold lines 1-to-1 with stacked right-side badge callouts without crossed connectors or top-right header collisions, separating **Safe Hold** (left) from **Ratchet Exit Trigger Zone** (right) via a stepped vertical DD wall, and keeping **`P/L Envelope (Peak vs P/L%)`** + **`Scale`** zoom presets (**`Focus`**, **`-5%..+25%`**, **`-5%..+50%`**, **`Full`**) working across both views. Zero changes to live trading/risk filter logic or `lib/parms.ini`.

---

## `v0.1.108` — 2026-12-05

- **Require `Actions ▾` Selection Before Starting Analysis (`multiStreamRSI.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/analytics_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - Updated `selectAnalyzeDayRange()`, `selectAnalyzeDayDate()`, and manual `From`/`To` input handlers (`syncAnalyzeDayQuickDatesFromInputs()`, `dashboard.html` form submit) so clicking **`Today`**, **`Last 7d`**, **`Last 30d`**, **`All Trades`**, or single-day chips only populates the `From`/`To` dates, updates the active highlight and header badge (`select Actions`), and waits for the user to choose **`Overall analysis`** or **`Analyze - ratchet`** from **`Actions ▾`** before starting analysis. Zero changes to live trading/risk filter logic or `lib/parms.ini`.

---

## `v0.1.107` — 2026-12-05

- **Zoomable Smaller `+/-` Axis Scale & Clearer Data Spacing on Ratchet Boundary Scatter (`multiStreamRSI.py`, `lib/multistream/analytics/ratchet_analysis.py`, `lib/multistream/templates/static/analytics_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Cluster-Focused Default Zoom & Scale Toggle Group (`analytics_modals.js`, `ratchet_analysis.py`):** Added **`Scale:` `Focus` | `-5%..+25%` | `-5%..+50%` | `Full`** presets to the **Ratchet Boundary & Data Scatter** header. **`Focus`** (default) uses 85th-percentile data clustering with a `-5%` left margin (preserving negative signed `peak_pnl_pct` values when losing trades never turn positive) so core trades, `0%` vertical reference, and tiered ratchet boundaries (`T1`, `BE`, `T2`) spread clearly instead of being crushed to the left axis by single extreme `+200%+` outliers.
  - **Clean Clipping, Tier Label Staggering & Edge-Pinned Outliers (`analytics_modals.js`):** Clipped curves/polygons/clouds cleanly to the plot frame (`#ratchetPlotClip`), staggered horizontal `T1`/`BE`/`T2` labels across lanes to prevent text collisions, pinned beyond-window outliers to the plot border with dashed amber indicator rings (`N outliers > window · Full` button), and kept exact values in the hover readout. Zero changes to live trading/risk filter logic or `lib/parms.ini`.

---

## `v0.1.106` — 2026-12-05

- **Fix `Analyze - Ratchet` Multi-Day / Multi-Trade Hang & Stale Preset Highlight (`multiStreamRSI.py`, `lib/multistream/analytics/ratchet_analysis.py`, `lib/multistream/templates/static/analytics_modals.js`):**
  - **Single-Pass Chain Indexing & O(1) Grid Scoring (`ratchet_analysis.py`):** Replaced repeated per-trade `analyze_findbest_contract()` calls (which re-scanned and JSON-parsed every file in `logs/optionchains/` per trade) with filename-pre-filtered `_index_optionchains_once()` + `_build_trade_points_fast()`, replaced `O(B^2)` inner volatility-adaptation variance loops with Welford running variance (`_compute_vol_adapt_state_sequence()`) and flat tuple precompilation (`_precompute_traj_grid_contexts()` / `_fast_score_compiled()`), and added a bounded 6s remote option-bar fetch guard (`all_contract_data`) while preserving exact causal `dynamic_rules.py` simulation parity.
  - **Immediate Chip State Sync & 45s Request Timeout (`analytics_modals.js`):** Updated `runAnalyzeDay()` and `runAnalyzeRatchet()` to refresh `#analyzeDayQuickDates` highlights immediately on range selection (preventing stale preset highlights during loading) and enforce a 45s `AbortController` timeout with clean `Actions` button state recovery. Zero changes to live trading/risk filter logic or `lib/parms.ini`.

---

## `v0.1.105` — 2026-12-05

- **Convert Analyze Day Button Into Canonical `Actions ▾` Drop-Down & Add `Analyze - ratchet` Optimizer + Boundary Scatter Plot (`multiStreamRSI.py`, `lib/multistream/analytics/__init__.py`, `lib/multistream/analytics/ratchet_analysis.py`, `lib/multistream/web/admin_server.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/analytics_modals.js`, `docs/FRONTEND_DASHBOARD.md`, `docs/CONFIGURATION_AND_API_REFERENCE.md`):**
  - **Analyze Day `Actions ▾` Menu & Scope Prompt (`dashboard.html`, `analytics_modals.js`):** Replaced the `#analyzeDayModal` single `Analyze` button with a canonical Section 5.3 floating **`Actions ▾`** dropdown (`#btnAnalyzeDayActions` / `#analyzeDayActionsMenu`) housing **`Overall analysis`** (existing `runAnalyzeDay()`) and **`Analyze - ratchet`**, which opens `#analyzeRatchetScopeModal` to select **`Trades Only`** or **`All Contract Data`** across the selected `From`–`To` date range (`US/Eastern`).
  - **Dynamic Ratchet Optimization & `Visualize Trades`-Patterned Scatter (`ratchet_analysis.py`, `admin_server.py`, `analytics_modals.js`):** Added `analyze_day_ratchet()` + `GET /api/analyze-ratchet` using causal `dynamic_rules.py` math to optimize `dynamic_ratchet_tiers`, `dynamic_breakeven_activation_pct`, `dynamic_vol_adapt_enabled`, `dynamic_min_samples`, and `trailing_require_negative_velocity` across either executed trades or full contract/option-chain/`minute-summary` trajectories, complete with copyable `[option_seller]` `lib/parms.ini` diff, top 6 candidates, replay table, and an interactive **`DD Boundary (Peak vs DD%)` / `P/L Envelope (Peak vs P/L%)`** scatter SVG with minute-cloud overlay, stacked right-side tier callouts, and hover crosshairs. Zero changes to live trading/risk filter logic or `lib/parms.ini`.

---

## `v0.1.104` — 2026-12-05

- **Convert Kinematics Table Row Buttons Into Canonical `Actions ▾` Drop-Down Lists (`multiStreamRSI.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/app.js`, `lib/multistream/templates/static/trade_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Row Action Drop-Down (`dashboard.html`, `app.js`):** Replaced the stacked `Inspect` / `+` / `Buy/Sell Log` buttons in both Consolidated Symbols and All Provider Feeds rows with the canonical Section 5.3 **`Actions ▾`** trigger button (`px-3.5 py-1.5 rounded-lg bg-slate-800 hover:bg-slate-700 ... text-cyan-400` 3-line menu icon + cyan caret) and renamed the column header from `Inspect / Test` to **`Actions`**, housing **`Inspect`**, **`Inject Bar`**, and **`Buy/Sell Log`**.
  - **Unclipped Viewport Positioning (`trade_modals.js`, `app.js`):** Added fixed viewport anchoring (`_positionFloatingActionMenu`) with automatic upward flip and scroll/resize handling inside `toggleActionMenu()` / `closeAllActionMenus()` plus re-render preservation in `_setTbodyHtmlPreservingScroll()` so open row menus are never clipped by the table's `overflow-y-auto` scroll container. Zero changes to trading/risk filter logic or `lib/parms.ini`.

---

## `v0.1.103` — 2026-12-05

- **Reserve Cyan Exclusively for Actionable Controls & Toggle Groups Across All Panels & Modals (`multiStreamRSI.py`, `lib/multistream/web/admin_server.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/login.html`, `lib/multistream/templates/static/app.js`, `lib/multistream/templates/static/charts.js`, `lib/multistream/templates/static/trade_modals.js`, `lib/multistream/templates/static/analytics_modals.js`, `README.md`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Actionable-Only Cyan Enforcement:** Moved all non-actionable static/display labels, values, borders, badges, timestamps, projected-price/regime readouts, countdown chips, chart HUD readouts, Peak-Ratchet active tier strip, Strike Analyzer metrics/pills, and Markdown Docs headings/code/blockquotes/Mermaid labels off `cyan-*` onto neutral or semantic non-cyan colors (`slate`, `indigo`, `blue`, `emerald`, `amber`).
  - **Preserved Action Controls & Single-Select Toggle Groups:** Left `cyan-*` intact on all interactive push buttons, `Actions ▾` dropdown triggers and menu items, clickable contract/tracker cards, `<select>`/`<input>`/range scrub controls, clickable links/sort arrows, and all single-select toggle button groups (`Consolidated`/`Streams`, regime filters, `Open`/`Closed` tabs, `Option Buyer`/`Seller`, `1m | 5s`, `Full | 15m | 5m`, `Parms` source toggles, `LIMIT`/`MARKET`, `CALL`/`PUT`, Analyze Day presets, Find Best source/filter tabs, and chart window zoom buttons), and updated **`README.md` Section 5** & **`docs/FRONTEND_DASHBOARD.md`**. Zero changes to trading/risk filter logic or `lib/parms.ini`.

---

## `v0.1.102` — 2026-12-05
- **Extend Runtime-Dynamic Pills & Startup-Config Tags to Drilldown, Exit Map, Legacy KPI/Account & Chart Badges (`multiStreamRSI.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/app.js`, `lib/multistream/templates/static/charts.js`, `lib/multistream/templates/static/trade_modals.js`, `README.md`):**
  - **Runtime-Dynamic Status Pills (`dashboard.html`, `app.js`, `charts.js`, `trade_modals.js`):** Converted Drilldown `#optBackfillBadge` (with pulsing dot while `running`), Dynamic Exit per-contract & open-contract live status badges (`_fmtDynamicStatusBadge`: `RATCHET ARMED`, `BE FLOOR ARMED`, `Dynamic SL GRACE`, etc.), live `#dynExitMapSyncBadge` states (`5s live (...)`, `1m + 5s fast P/L live`, `live overlay`, `closed replay`), Legacy Tracked Symbols `#activeProvidersCount`, and Inspector/Drilldown chart `#cxModeBadge` / `#optModeBadge` (`LIVE` / `HISTORY -Nm`) onto the canonical rounded-full pill + leading status dot style.
  - **Startup Config Tags (`dashboard.html`, `trade_modals.js`, `README.md`):** Standardized startup-loaded broker/env tags across Hub/Contract Details/Legacy/Drilldown (`#hubAcctProviderBadge`, `#wsContractAcctProviderBadge`, `#acctProviderBadge`, `#optProviderBadge`), `#dynExitMapModeBadge` and Open-Contract Dynamic Exit card `VIEW & ACT` tags (`text-[10px] mono font-semibold uppercase tracking-wide`), and static `#dynExitMapSyncBadge` snapshot states (`at-trade parms`, `live parms.ini`) onto the canonical dashed-border slate tag, and updated **`README.md` Section 5.4**. Zero changes to trading/risk filter logic or `lib/parms.ini`.

---

## `v0.1.101` — 2026-12-05
- **Separate Runtime-Dynamic Status Pills from Static Startup-Config Tags & Wire Live `ACTIVE`/`OFFLINE` Heartbeat (`multiStreamRSI.py`, `lib/multistream/web/admin_server.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/app.js`, `lib/multistream/templates/static/trade_modals.js`, `README.md`):**
  - **Runtime-Dynamic Status Pills (`dashboard.html`, `app.js`):** Standardized live runtime indicators (`ACTIVE`/`OFFLINE` `#engineActiveBadge`, `QQQ` `#nasdaqHeaderBadge` / `.nasdaq-panel-chip`, `Connected Feeds` provider chips, and active `GATE PASS`/`GATE BLOCK`/`GATE WAIT` badges when `nasdaq_must_be_positive = true`) onto rounded-full semantic status pills with a leading status dot (`rounded-full border` emerald/rose/slate). Wired `_renderEngineActiveBadge()` in `app.js` to toggle `#engineActiveBadge` between `ACTIVE` (emerald) and `OFFLINE` (rose) after `>= 2` consecutive `/cli/status` poll failures.
  - **Startup Config Tags (`admin_server.py`, `dashboard.html`, `app.js`, `trade_modals.js`, `README.md`):** Standardized settings loaded strictly from `lib/parms.ini` at startup (`jboa-new - alpaca` `panel_tag_html`, `#rsi30HeaderBadge` `30D RSI GATE > 30.0`, `#hubTelemetryRsi30Status`/`#telemetryRsi30Status` `GATE ON (> 30.0)` with seeded count moved into tooltip, `#hubOptionSellerDynamicRulesBadge`/`#optionSellerDynamicRulesBadge` `VIEW & ACT`, and static `MONITOR` when `nasdaq_must_be_positive = false`) onto a neutral squared dashed-border slate config tag (`rounded bg-slate-900/90 text-slate-300 border-dashed border-slate-500/75 cursor-default select-none`), and documented both badge classes in **`README.md` Section 5.4**. Zero changes to trading/risk filter logic or `lib/parms.ini`.

---

## `v0.1.100` — 2026-12-05
- **Match Main Hub `Open →` Card Buttons to Canonical Push Button Style (`multiStreamRSI.py`, `lib/multistream/templates/dashboard.html`):**
  - Updated the **`Open →`** buttons on the **Symbol/Option Price Tracker** (`#hubTrackerCard`), **Contract Details** (`#hubContractsCard`), and **Legacy Main Panel** (`#hubLegacyCard`) Main Hub cards to use the canonical push button styling (`px-2 py-0.5 rounded bg-cyan-500/15 hover:bg-cyan-500/30 group-hover:bg-cyan-500/30 text-cyan-300 border border-cyan-500/35 text-[10px] font-semibold mono transition whitespace-nowrap cursor-pointer inline-flex items-center gap-1 shrink-0`), matching **`← Back to Main Panel`** (`#hubBackNavBtn`) and **`Visualize Trades`**. Zero changes to trading/risk filter logic or `lib/parms.ini`.

---

## `v0.1.99` — 2026-12-05
- **Dashboard UI Style Conventions, Label Updates & Duplicate Back-Button Removal (`multiStreamRSI.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/app.js`, `lib/multistream/templates/static/charts.js`, `lib/multistream/templates/static/trade_modals.js`, `lib/multistream/templates/static/analytics_modals.js`, `README.md`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Display-Type Fields (`dashboard.html`, `app.js`, `trade_modals.js`, `README.md`):** Standardized single-line label/value display rows (`#hubAccountDetailsPanel` balance/P/L rows, `#hubEngineDetailsPanel` stacked telemetry rows, `#bottomInspectorSection` Next-Step Projection rows, Legacy `#tradingAccountCard` / diagnostic rows, confirmation modal summary rows, and Exit Details audit footer rows) to match the Main Header **`TZ: PST`** chip (`px-2.5 py-1 bg-slate-800/70 border border-slate-700/60 rounded-lg text-xs`, `text-slate-400` labels, `mono font-semibold text-cyan-300` values with semantic P/L/status overrides), while preserving side-by-side shared strips, stand-alone badges (`#appVersionBadge`), and frequently-updated live fields (`ACTIVE`, `QQQ`, countdowns).
  - **Push Buttons & `Actions ▾` Dropdowns (`dashboard.html`, `app.js`, `charts.js`, `trade_modals.js`, `analytics_modals.js`, `README.md`):** Standardized non-urgent push buttons to match the **`Visualize Trades`** button (`px-2 py-0.5 rounded bg-cyan-500/15 hover:bg-cyan-500/30 text-cyan-300 border border-cyan-500/35 text-[10px] font-semibold mono transition whitespace-nowrap cursor-pointer`) and aligned all contextual **`Actions ▾`** dropdowns (`#optHeaderActionsWrap`, `#contractPanelActionsWrap`, `#optDynCardActionsMenu`) with the Main Header **`Actions ▾`** style; documented all three UI conventions and exceptions in **`README.md` Section 5**.
  - **Label & Navigation Cleanup (`dashboard.html`, `trade_modals.js`, `docs/FRONTEND_DASHBOARD.md`):** Removed the duplicate 2nd **`Back to Main Panel`** button next to **`Contract Actions`** in the **Contract Details** panel (keeping header `#hubBackNavBtn`), renamed **`Closing Rule`** to **`Exit Details`** on the **Dynamic Exit Rules & Active parms.ini Map** panel (`#btnDynExitClosingRule`) and layered popup title (`#closingRulePopupTitle`), and renamed **`Visualize Parms`** to **`Visualize Trades`** across all panels and active manuals. Zero changes to trading/risk filter logic or `lib/parms.ini`.

---

## `v0.1.98` — 2026-12-04
- **Skip Partial Entry-Minute Bar in Tier 4b Streak + Clarify Closing Rule Popup & Add `contract_selection_mode` Selector to `Buy Now!` (`multiStreamRSI.py`, `lib/multistream/config.py`, `lib/multistream/execution/seller.py`, `lib/multistream/execution/dynamic_rules.py`, `lib/multistream/execution/buyer.py`, `lib/multistream/web/admin_server.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/app.js`, `lib/multistream/templates/static/trade_modals.js`, `docs/FRONTEND_DASHBOARD.md`, `docs/OPTION_SELLER_AND_STOP_LOSS_GUIDE.md`):**
  - **Tier 4b Partial Entry-Bar Exclusion & Re-Entry Reset (`seller.py`, `dynamic_rules.py`):** Kept consecutive soft stop-loss streak counting active across the `min_hold_minutes` grace window (so Tier 4b can still exit immediately when grace expires), while skipping any partial entry-minute bar (`hold_minutes < 1.0` or `target_min_dt < entry_dt`) and binding `stop_loss_state_by_symbol` to `entry_at` so a mid-minute fill never inflates the streak count by an extra partial candle. Matched `_replay_dynamic_exit_rules_timeline()` to skip `minutes_after_buy < 1.0` in replay.
  - **Accurate Tier 4b Closing Rule Copy (`trade_modals.js`):** Updated `_parseClosingRuleAnalysis()` so Tier 4b headlines, explanations, and `Consecutive 1m Streak` checks clearly report the consecutive post-entry 1m bars counted (including bars during `min_hold_minutes` grace / kinematic holds) and minimum required bar threshold instead of misstating `"following the N m grace period"` or displaying overshot streaks as a broken fraction.
  - **`Buy Now!` Contract Selection Mode Prompt (`config.py`, `buyer.py`, `admin_server.py`, `dashboard.html`, `app.js`):** Added `#buyNowSelectionModeSelect` inside `#buyNowConfirmModal` populated from the canonical list of all 9 valid `contract_selection_mode` values (`plus2_otm`, `atm`, `itm1`, `itm2`, `otm1`, `atm_itm_low_spread`, `delta_mid`, `delta_itm_low_spread`, `composite_score`) and defaulting to the value configured in `lib/parms.ini`; changing the mode re-runs live quote preview and passes `contract_selection_mode` through `GET /api/option-orders/buy-now/preview` and `POST /api/option-orders/buy-now`. Zero changes to `lib/parms.ini`.

---

## `v0.1.97` — 2026-12-04
- **Support `LIMIT` & `MARKET` Orders + Live Bid/Ask Quote Preview in `Buy Now!` Modal (`multiStreamRSI.py`, `lib/multistream/execution/buyer.py`, `lib/multistream/web/admin_server.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/app.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Live Contract & Quote Preview Endpoint (`buyer.py`, `admin_server.py`):** Added `OptionBuyer.preview_manual_buy_contract()` and `GET /api/option-orders/buy-now/preview` (plus exposed `order_type`, `limit_aggression`, `limit_order_cancel_seconds`, and `max_spread_pct` in `/cli/status → option_buyer`) returning the selected contract (`[option_buyer]` chain rules), live `bid`/`ask`/`mid`/`spread_pct`, `[option_buyer]` `limit_aggression`-suggested limit price (`bid + (ask - bid) * limit_aggression`), estimated order totals, and active limit checks.
  - **`LIMIT` / `MARKET` Execution & Cancel Timer Enforcement (`buyer.py`, `admin_server.py`):** Extended `POST /api/option-orders/buy-now` and `OptionBuyer.manual_buy_contract()` to accept `order_type` (`limit` or `market`, defaulting to `[option_buyer] order_type`), custom `limit_price`, and the previewed `contract` symbol (validated against the current chain so fills never misprice across ticks), enforce `max_open_contracts`, `max_single_trade_dollars`, and `invest_buffer_withhold_pct` against the limit/market order cost, respect `[option_buyer] dry_run`, and arm `_schedule_limit_cancel_monitor()` when `limit_order_cancel_seconds > 0` on live/paper `LIMIT` orders.
  - **Interactive Limit Price & Live Quote UI (`dashboard.html`, `app.js`):** Expanded `#buyNowConfirmModal` with a **Selected Contract & Live Quote** panel (**Bid**, **Ask**, **Mid**, **Spread %**, and **`↻ Quote`** refresh), an **Order Type (`LIMIT` / `MARKET`)** selector initialized from `parms.ini`, a **Limit Price ($)** input with **`-$0.01` / `+$0.01`** steppers and **`Bid` / `Parms` / `Mid` / `Ask`** quick-fill buttons, and dynamic **`Est. Limit/Market Total (100x)`** cap checking. Zero changes to automated entry/exit risk filters or `lib/parms.ini`.

---

## `v0.1.96` — 2026-12-04
- **Hide `Oh Shit!` Panic Button Unless Open Contract Selected & Add Inspector `Buy Now!` Market-Buy Control (`multiStreamRSI.py`, `lib/multistream/execution/buyer.py`, `lib/multistream/web/admin_server.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/dashboard.css`, `lib/multistream/templates/static/app.js`, `lib/multistream/templates/static/trade_modals.js`, `lib/multistream/templates/static/analytics_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Open-Contract-Only `Oh Shit!` Visibility (`dashboard.html`, `trade_modals.js`):** Updated `#btnDynExitOhShit` and `renderDynamicExitRulesModal()` so the panic-sell button is completely hidden (`hidden`) whenever a closed trade or `No Contract (Thresholds Only)` is selected, and appears only when an open contract is active.
  - **Urgent `Buy Now!` Button & Market Buy Confirmation Popup (`dashboard.html`, `dashboard.css`, `app.js`, `analytics_modals.js`):** Added `#btnInspectorBuyNow` with urgent pulsing emerald glow and surging lightning-bolt icon inside the **Symbol/Option Price Tracker → Inspect** subpanel (`#bottomInspectorSection`), opening `#buyNowConfirmModal` with a **CALL / PUT** selector (defaulting to **CALL**), integer **Qty** input (`-` / `+` steppers and `1/2/5/10` quick buttons), live `[option_buyer]` `dry_run` vs live/paper mode badge, trade limit summary, `Escape`/backdrop dismissal, and inline result banner (`#inspectorBuyNowBanner`).
  - **Manual Market Buy Backend (`buyer.py`, `admin_server.py`):** Added authenticated same-origin `POST /api/option-orders/buy-now` and `OptionBuyer.manual_buy_contract()` (plus `dry_run`, `qty`, and `max_open_contracts` fields in `/cli/status`), selecting the option contract via configured `[option_buyer]` chain selection rules, placing a `MARKET` order for the confirmed quantity while respecting `[option_buyer] dry_run`, and enforcing `max_open_contracts`, `max_single_trade_dollars`, and `invest_buffer_withhold_pct`. Zero changes to automated buy/sell risk filters or `lib/parms.ini`.

---

## `v0.1.95` — 2026-12-04
- **Emergency `Oh Shit!` Panic Market-Sell Control on Dynamic Exit Rules Map (`multiStreamRSI.py`, `lib/multistream/execution/seller.py`, `lib/multistream/web/admin_server.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/dashboard.css`, `lib/multistream/templates/static/trade_modals.js`, `lib/multistream/templates/static/analytics_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Stop-Sign Panic Button & Quick Confirmation Modal (`dashboard.html`, `dashboard.css`, `trade_modals.js`, `analytics_modals.js`):** Added the **`Oh Shit!`** button (`#btnDynExitOhShit`) to the **Dynamic Exit Rules & Active parms.ini Map** header styled with a trembling octagonal red stop-sign icon and shockwave arcs, paired with `#ohShitConfirmModal` (displaying live vs `[option_seller] dry_run` execution mode, contract qty/mark/P&L, and `Escape` dismissal) and inline result/error feedback.
  - **Backend Market Panic-Sell Route (`seller.py`, `admin_server.py`):** Added authenticated same-origin `POST /api/option-orders/panic-sell` invoking `OptionSeller.panic_sell_contract()`, which respects `[option_seller] dry_run`, cancels any resting open sell orders locking `qty_available` before verifying the position is still open, and submits a full-position `MARKET` sell order. Zero changes to automated risk filters or `lib/parms.ini`.

---

## `v0.1.94` — 2026-12-04
- **Fix Carried-Over Option `lastday_price` Distortion on `Today's P/L` & Hover Tooltips (`multiStreamRSI.py`, `lib/multistream/execution/position_monitor.py`, `lib/multistream/templates/static/app.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Audited Carried-Over `lastday_price` & Persistent Daily Baselines (`position_monitor.py`):** Persisted per-day opening equity and pre-market option marks in `logs/account_day_baseline_<scope>.json` (automatically bootstrapping from local `logs/positions/{PROVIDER}-POSITIONS-*.log` pre-09:30 ET / prior-day snapshots across restarts), audited carried option `unrealized_intraday_pl` against prior-day/pre-market closing marks in `option_history` whenever Alpaca keeps a stale `lastday_price`, and prioritized verified `open_baseline` deltas when `last_equity` is stale—eliminating phantom `Today's P/L` on carried or inactive option contracts (`42210000: contract is not active`).
  - **Stable Row-Level P/L Tooltips (`app.js`):** Applied `open_baseline` source descriptions and stabilized `.title` tooltips across both the **Account Details** value and row containers (`cursor-help`, updating only when text changes so 2.5s polls never dismiss hover tooltips). Zero changes to live trading logic or `lib/parms.ini`.

---

## `v0.1.93` — 2026-12-04
- **Fix `15s Poll: --s` Stuck Countdown on Startup / Slow Poll / Disabled State (`multiStreamRSI.py`, `lib/multistream/execution/position_monitor.py`, `lib/multistream/web/admin_server.py`, `lib/multistream/templates/static/app.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Pre-Populated `next_poll_utc` (`position_monitor.py`, `admin_server.py`):** Initialized `PositionMonitor.next_poll_utc` cleanly on startup when a trading client is configured (and refreshed it before `self.poll()` begins each loop), exposed `enabled` in `/cli/status → position_monitor`, and added an aligned `_next_poll_target_utc` (`:02/:17/:32/:47`) fallback in `/cli/status` so `next_poll_utc` is never `null` during an initial or in-flight broker poll.
  - **Aligned Client Countdown & Disabled Clarity (`app.js`):** Updated `updateCountdown()` and `renderStatusMetrics()` so active monitors compute an aligned cadence countdown immediately even if `next_poll_utc` has not yet resolved (eliminating stuck `15s Poll: --s` displays), while disabled/unconfigured Position Monitors display `Poll: off` with a diagnostic tooltip. Zero changes to live trading logic or `lib/parms.ini`.

---

## `v0.1.92` — 2026-12-04
- **Upgraded `Symbol/Option Price Tracker` & Redesigned `Contract Details` Workspaces (`multiStreamRSI.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/app.js`, `lib/multistream/templates/static/trade_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Dynamic Main Title & `← Back to Main Panel` Header:** Updated `#mainHeaderTitle` and `#mainHeaderSubtitle` to adapt dynamically when opening `Symbol/Option Price Tracker`, `Contract Details`, or `Legacy Main Panel`, and renamed the top-header navigation button (`#hubBackNavBtn`) from `Main Panel` to `Back to Main Panel`.
  - **`Symbol/Option Price Tracker` Live Kinematics & Header Informational Line (`dashboard.html`, `app.js`):** Removed the `"Phase 2 Workspace"` shell, redundant internal `Back to Main Panel` button, and `"View Legacy Kinematics Table"` button; moved the informational summary line (`Tracked Symbols`, `Provider Streams`, `Regimes`, `Peak RSI Velocity`, `Peak Price Velocity`, `Max Accel`, `Queue / Late`) directly below the `Run:` line (`#trackerHeaderInfoBar`); and mounted the live Kinematics workspace (`#kinematicsSharedHost`: 4-Quadrant Phase Matrix, Instruments Table, and Symbol Multi-Stream Inspector) directly inside `#trackerWorkspacePanel`.
  - **Redesigned `Contract Details` Panel, Action Bar & Live Ledger (`dashboard.html`, `app.js`, `trade_modals.js`):** Removed the `"Phase 3 Workspace"` shell and the 4 loose buttons; moved `Open Contracts · Open P/L · Closed Trades · Realized P/L` directly below the `Run:` line (`#contractHeaderInfoBar`); and built a unified Execution & Position Monitor panel with an integrated **`Contract Actions ▾`** bar and **`← Back to Main Panel`** button, **Position Monitor / Last Telemetry Poll / Active Equity & Option Positions** strip, side-by-side interactive **Option Buyer** (`Overall`, `This Run`, `Last Order`) and **Option Seller** (`Overall`, `This Run`, `Last Sell`) cards, **Stop Loss Watches & Peak Profit Guard** rails, plus a live tabbed **Open & Closed Contracts Ledger**. Zero changes to live trading logic or `lib/parms.ini`.

---

## `v0.1.91` — 2026-12-04
- **Fix `fmtShortLocal` `ReferenceError` Blocking Connected Feeds & Downstream Telemetry (`multiStreamRSI.py`, `lib/multistream/templates/static/app.js`):**
  - **Missing `fmtShortLocal` Helper (`app.js`):** Implemented `fmtShortLocal(raw)` in `app.js` using `fmtTzDateShort`, `fmtTzClock`, and `displayTzAbbr`. Previously, whenever `Option Buyer` or `Option Seller` had a `last_order_utc` / `last_sell_utc` timestamp, calling the undefined `fmtShortLocal()` in `renderStatusMetrics()` threw a `ReferenceError`, aborting updates to **Chart Capture**, **NASDAQ (QQQ)**, **30-Day RSI Filter**, **Connected Feeds**, **Legacy Main Panel (`Providers`)**, and **`renderKinematics()`**.
  - **Render Fault Isolation (`fetchAllData`):** Wrapped `renderStatusMetrics()` and `renderKinematics()` in independent `try/catch` guards inside `fetchAllData()` so a telemetry rendering error cannot halt kinematics/symbol tracker rendering. Zero changes to live trading logic or `lib/parms.ini`.

---

## `v0.1.90` — 2026-12-04
- **Fix Phantom Overnight Option `Today's P/L` Pre-Market & During RTH (`multiStreamRSI.py`, `lib/multistream/execution/position_monitor.py`, `lib/multistream/templates/static/app.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Pre-09:30 ET Options Session Guard (`pre_market_options`):** Added `pre_market_options` handling in `extract_account_snapshot()` on weekdays prior to `09:30 ET` when holding no equity positions (`equity_pos_count == 0`) with zero option trades today (`today_fill_count == 0` and `closed_today_pl == 0.0`), displaying neutral `$0.00 (0.00%)` in **Account Details → Today's P/L** instead of reading pre-open broker equity anomalies.
  - **Stale Overnight `last_equity` & Zero-`lastday_price` Guard (`position_monitor.py`, `app.js`):** Audited Alpaca `account.last_equity` against positions' `unrealized_intraday_pl` + `closed_today_pl` so Alpaca Paper overnight rollovers that omit carried-over option `market_value` from `last_equity` (causing `equity - last_equity` to falsely equal `+Balance Invested` all day) are detected, bypassed via `positions_intraday` / latched `session_baseline` (`day_baseline_map`), and never inflate `Today's P/L`. Zero changes to live trading logic or `lib/parms.ini`.

---

## `v0.1.89` — 2026-12-03
- **Startup Backfill & Count Accuracy, `fast_history` 5-Second Tick Preservation, Live `5s` Countdown & Capped `Next Minute` (`multiStreamRSI.py`, `lib/multistream/trackers/history_backfill.py`, `lib/multistream/trackers/history_tracker.py`, `lib/multistream/execution/position_monitor.py`, `lib/multistream/web/admin_server.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/app.js`, `lib/multistream/templates/static/trade_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Immediate Phase-0 Closed Trade & Order Count Accuracy (`history_backfill.py`, `history_tracker.py`, `admin_server.py`, `app.js`):** Guarded broker `get_orders()` failures (`orders_fetch_ok`) so transient API errors never wipe persisted `filled_orders_history` or `closed_contracts`, merged pagination results at the 500-order cap instead of dropping older trades, published matched closed trades in Phase 0 immediately before slow multi-day option/stock bar fetches complete (eliminating transient `0 closed · 0 sells` on restarts), and added persisted `OptionContractHistoryTracker.get_buyer_summary()` `last_buy_contract/utc/reason` fallback so **Option Buyer `Last Order`** populates immediately across restarts.
  - **5-Second Live Tick Preservation & UI Enhancements (`history_backfill.py`, `history_tracker.py`, `position_monitor.py`, `dashboard.html`, `app.js`, `trade_modals.js`):** Fixed `_publish_open_contracts()` and `_publish_closed_contracts()` in `history_backfill.py` so broker backfill/refresh preserves existing `fast_history` 5s ticks instead of overwriting them, ensured `record_positions_snapshot()` records 5s ticks cleanly, exposed `active_poll_interval_seconds`, `fast_poll_active`, and `next_poll_utc` from `PositionMonitor` into `/cli/status`, added **`5s Live:` / `Poll:`** countdown pills (`#fastPollCountdown`, `#optDrilldownPollCountdown`, `#dynExitMapPollCountdown`) with automatic refresh triggers when 5s ticks fire in open modals, added **`Full` | `15m` | `5m`** window zoom controls and `Mm SSs` / live tick-count readouts in `#dynamicExitRulesModal`, and updated the **Option Buyer** sync tag (`5s Live` vs `1m Sync`).
  - **Capped `Next Minute` Bar Countdown (`admin_server.py`, `app.js`):** Exposed `next_bar_close_utc` and updated `updateCountdown()` so `Next Minute` strictly counts down `1s`–`60s` to the next 1-minute bar boundary during active sessions (never exceeding `60s` because of the 45s finalization delay, which remains visible in hover tooltips), while still displaying multi-hour countdowns to the next session open off-hours. Zero changes to live trading logic or `lib/parms.ini`.

---

## `v0.1.88` — 2026-12-03
- **Right-Aligned Modal Close (`×`) Buttons Across All Panels (`multiStreamRSI.py`, `lib/multistream/templates/dashboard.html`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Pinned Top-Right `×` Close Controls (`dashboard.html`):** Updated `#analyzeDayModal` and audited/updated all remaining modal headers (`#injectModal`, `#optionDrilldownModal`, `#dynamicExitRulesModal`, `#closingRulePopupModal`, `#optionLogDetailsModal`, `#optionLogsModal`, `#strikeAnalysisModal`, `#findBestModal`, `#docsModal`) so the header controls wrap inside a `flex-1 min-w-0` container while the `×` close button sits as an independent `ml-auto shrink-0` right-aligned sibling—ensuring `×` never wraps onto the left side of a second row. Zero changes to live trading logic or `lib/parms.ini`.

---

## `v0.1.87` — 2026-12-03
- **Closing Rule Explanation Pop-up, Main `Actions ▾` Visualize Parms Link & Persistent `Last Sell` Fix (`multiStreamRSI.py`, `lib/multistream/trackers/history_tracker.py`, `lib/multistream/web/admin_server.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/app.js`, `lib/multistream/templates/static/analytics_modals.js`, `lib/multistream/templates/static/trade_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **`Closing rule` Button & Detailed Explanation Pop-up (`dashboard.html`, `trade_modals.js`, `analytics_modals.js`):** Added a **`Closing rule`** button (`#btnDynExitClosingRule`) directly next to the **`1m`** and **`5s`** granularity toggle buttons inside `#dynamicExitRulesModal`, opening a layered explanation pop-up (`#closingRulePopupModal`) detailing the exact Tier `0`–`5` exit rule(s), execution loop (`5s fast P/L` vs `1m bar`), parsed threshold/kinematic conditions, live trajectory summary, and matched `/api/option-logs` decision records (or live armed guards for open positions).
  - **`Visualize Parms` in Main Header `Actions ▾` Menu (`dashboard.html`):** Added **`Visualize Parms`** (`#btnHeaderVisualizeParms`) inside `#headerActionsMenu` so operators can launch `#dynamicExitRulesModal` directly from the top navigation menu.
  - **Fixed `Last Sell` Showing `--` (`history_tracker.py`, `admin_server.py`, `app.js`):** Updated `OptionContractHistoryTracker.get_seller_summary()` to return `last_sell_contract`, `last_sell_utc`, `last_sell_reason`, `last_sell_pnl_pct`, and `last_sell_pnl_dollars` from persisted closed contracts / filled sell orders, updated `/cli/status` (`option_seller`) to fall back cleanly to the latest chronological closed trade across restarts and broker reconciliations, and updated `renderTelemetry()` in `app.js` to display it with a rule/time tooltip. Zero changes to live trading logic or `lib/parms.ini`.

---

## `v0.1.86` — 2026-12-03
- **Command Hub Card Ordering, Eyebrow Cleanup & Display-Only Dynamic Exit Badge (`multiStreamRSI.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/trade_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Removed Phase Prefixes (`dashboard.html`):** Removed `Phase 2 · ` and `Phase 3 · ` eyebrow labels from **Symbol / Option Price Tracker** and **Contract Details** cards on the Command Hub.
  - **Reordered Command Hub Layout (`dashboard.html`):** Top-aligned **Symbol / Option Price Tracker** (top-left) with **Contract Details** (top-right), moved **Legacy Main Panel** (`#hubLegacyCard`) down below **Account Details** (and below **Symbol / Option Price Tracker**), and kept **Account Details** and **jboa Engine Details** top-aligned side-by-side.
  - **Display-Only `VIEW & ACT` Mode Badge (`dashboard.html`, `trade_modals.js`):** Removed clickable button attributes/handlers from `#hubOptionSellerDynamicRulesBadge` inside **jboa Engine Details** so the Dynamic Exit Rules mode badge renders strictly as a bordered display-only status tag alongside the **`Visualize Parms`** button. Zero changes to live trading logic or `lib/parms.ini`.

---

## `v0.1.85` — 2026-12-03
- **UI Terminology Standardization (`DYN` &rarr; `Dynamic`, `pnl` &rarr; `P/L`) (`multiStreamRSI.py`, `lib/multistream/templates/static/trade_modals.js`, `lib/multistream/templates/static/analytics_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - Replaced remaining UI abbreviations (`DYN SL READY`, `DYN SL WATCH`, `DYN SL GRACE`, `Dyn Trailing Stop`, `Dyn SL`, `blocks +X% dyn!`, `DYN EXIT`, `dyn=`) with `Dynamic`, and replaced display `fast_pnl` badges (`5s fast_pnl`, `5-SECOND [fast_pnl] LOOP`) with `5s fast P/L` and `5-SECOND [fast P/L] LOOP` while keeping underlying `parms.ini` parameter keys and internal API fields intact. Zero changes to live trading logic or `lib/parms.ini`.

---

## `v0.1.84` — 2026-12-03
- **5-Second Live Tick Storage, `1m` / `5s` Toggle & Open-Contract Circle Markers on Dynamic Exit Rules Chart (`multiStreamRSI.py`, `lib/multistream/trackers/history_tracker.py`, `lib/multistream/templates/static/trade_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **5s Tick Series Storage (`history_tracker.py`):** Added `fast_history` (`MAX_FAST_HISTORY_POINTS = 4800`, 1-second deduplication via `_upsert_fast_tick()`) alongside 1m `history` so every `PositionMonitor` 5s poll and `order_fill` event is preserved without overwriting 1-minute buckets, persisted to disk across restarts, carried forward from open positions into `closed_contracts`, and exposed in `/api/option-history`.
  - **`1m` | `5s` Chart Toggle & Second-Precision Hover (`trade_modals.js`):** Added a segmented **`1m` | `5s`** toggle button to the Dynamic Exit Rules chart header (`setDynamicExitMapResolution()`), plotting recorded `fast_history` ticks (with any pre-restart `1m` prefix and clean fallback to `1m` bars for historical trades without `5s` ticks) and showing `HH:MM:SS` timestamps + `Mm SSs` hold durations on crosshair hover.
  - **Circle vs. Star Marker Convention (`trade_modals.js`):** Reserved 5-point star markers strictly for known BUY entry and closed SELL exit points; open-contract live endpoints, awaiting-bar placeholders, and hover crosshairs now render as circles (`<circle>`), with legend indicators updated to show `★ Buy` + `● Live` for open contracts vs. `★ Buy` + `★ Exit` for closed trades. Zero changes to live trading logic or `lib/parms.ini`.

---

## `v0.1.83` — 2026-12-03
- **Dynamic Exit Rules Label Clarity (`multiStreamRSI.py`, `lib/multistream/templates/static/trade_modals.js`):**
  - **Expanded `TS` to `Trailing Stop` (`trade_modals.js`):** Updated the per-contract Dynamic Exit Rules card line (e.g. `Base · Trailing Stop -3.5% · SL -5.0%`) and tooltip, plus the Tier 3 evaluation card title (**`Dynamic Ratchet Trailing Stop & Break-Even`**) in the Dynamic Exit Rules modal. Zero changes to live trading logic or `lib/parms.ini`.

---

## `v0.1.82` — 2026-12-03
- **Command Hub Data-Panel Alignment, Highlighted Outlines & Fridays-Only EOD Flatten (`multiStreamRSI.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/execution/seller.py`, `lib/multistream/templates/static/trade_modals.js`, `docs/FRONTEND_DASHBOARD.md`, `docs/OPTION_SELLER_AND_STOP_LOSS_GUIDE.md`, `docs/CONFIGURATION_AND_API_REFERENCE.md`):**
  - **Aligned & Permanently Highlighted Data Panels (`dashboard.html`):** Split `#mainHubPanel` into a Top Cards band (`Legacy Main Panel` + `Symbol / Option Price Tracker` on the left, `Contract Details` on the right) and a Bottom Data-Panels band so **`jboa Engine Details`** (`#hubEngineDetailsPanel`) moves down to align its top edge horizontally with **`Account Details`** (`#hubAccountDetailsPanel`). Added permanent cyan highlighted outlines (`border-2 border-cyan-500/75 ring-1 ring-cyan-400/25`) around both display-only data panels.
  - **Hard-Coded Fridays-Only EOD Flatten (`seller.py`, `trade_modals.js`):** Updated `OptionSeller._evaluate_eod_flatten()` so Tier 0 EOD flatten applies **strictly on Fridays** (`et_dt.weekday() == 4` in US/Eastern) across both `evaluate_fast_pnl_exits()` and 1-minute `evaluate_and_sell()`, and updated the Dynamic Exit Rules modal (`FRI EOD HH:MM ET` badge and Tier 0 card) and docs to reflect Fridays-only execution. No changes to `lib/parms.ini`.

---

## `v0.1.81` — 2026-12-03
- **Main Hub Layout Polish: Header `Actions ▾` Dropdown, Deduplicated Telemetry Badges & Top-Left Legacy Card (`multiStreamRSI.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/app.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Consolidated Header `Actions ▾` Drop-Down (`dashboard.html`, `app.js`):** Replaced the 6 standalone Row-2 action buttons (`Flush Minute`, `Inject Bar`, `Docs`, `Analyze Trades`, `Refresh`, `Lock`) with a single compact **`Actions ▾`** dropdown menu (`#headerActionsWrap` / `#headerActionsMenu`) powered by the existing `toggleActionMenu()` / `closeAllActionMenus()` controller, updating `forceFinalize()` to preserve menu item labels.
  - **Eliminated Duplicate Header Badges (`dashboard.html`):** Removed `vX.Y.Z`, `ACTIVE`, `QQQ ... GATE`, `30D RSI GATE`, and the duplicate instance-owner badge from the global `<header>` and consolidated them into `#hubEngineDetailsPanel`'s header (replacing the redundant `.nasdaq-panel-chip`).
  - **Promoted `Legacy Main Panel` Card (`dashboard.html`):** Moved the **Legacy Main Panel** card to the top of the left Command Hub column above **Symbol / Option Price Tracker** and **Account Details**. Zero changes to live trading logic or `lib/parms.ini`.

---

## `v0.1.80` — 2026-12-03
- **Phase 1 UI Redesign: Command Hub Main Panel, Dedicated Action Bar & Preserved Legacy View (`multiStreamRSI.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/app.js`, `lib/multistream/templates/static/trade_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **2-Row Header & Action Bar (`dashboard.html`):** Split the top bar into a brand/status row (with **`← Main Panel`** sub-view return navigation) and a dedicated Action Bar housing `Run`, `TZ`, `Next Minute`, `Flush Minute`, `Inject Bar`, `Docs`, `Analyze Trades`, `Refresh`, and `Lock`. Left `login.html` untouched.
  - **New Main Hub Landing Panel (`#mainHubPanel`, `dashboard.html`, `app.js`, `trade_modals.js`):** Replaced the initial landing canvas with a two-column Command Hub featuring clickable workspace cards for **`Symbol / Option Price Tracker`** (Phase 2 workspace shell), **`Contract Details`** (Phase 3 workspace shell), and **`Legacy Main Panel`**, paired with live display-only panels for **`Account Details`** and **`jboa Engine Details`** (including live Dynamic Exit Rules cards, Position Monitor, Option Buyer/Seller status, Chart Capture, NASDAQ/30D RSI telemetry, and Connected Feeds).
  - **Unchanged Legacy View Preserved (`#legacyMainPanel`):** Kept every existing panel, table, chart, and modal intact inside `#legacyMainPanel`, accessible via the **`Legacy Main Panel`** card (`#legacy`). Zero changes to live trading logic or `lib/parms.ini`.

---

## `v0.1.79` — 2026-12-03
- **Fixed `0m` Hold Collapse & Missing Minute Bars on Dynamic Exit Rules Chart (`multiStreamRSI.py`, `lib/multistream/trackers/history_tracker.py`, `lib/multistream/templates/static/trade_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Broker Buy-Fill Reconciliation & Earliest Buy Timestamp Preservation (`history_tracker.py`):** Fixed `_reconcile_missing_open_contract()` so external/manual broker sells match the preceding filled `buy` order from the same broker query instead of stopping on the `sell` order; updated `record_positions_snapshot()` to look up known local/broker buy timestamps before defaulting to detection time; and updated `record_sell()` to preserve the earliest true `purchased_at` timestamp (preventing post-restart detection timestamps from collapsing multi-minute holds into `0m` / 2 bars).
  - **Automatic Post-Sell 1m Bar Enrichment (`history_tracker.py`):** `record_sell()` now immediately hydrates local live marks and schedules non-blocking background broker order + 1m option/stock bar enrichment whenever a closed trade has sparse or carry-forward bars, populating the full minute-by-minute curve without requiring a manual `Sync Broker History` click.
  - **Defensive Frontend Hold-Span Plotting (`trade_modals.js`):** `_buildDynamicExitRulesChartSvg()` and `renderDynamicExitRulesModal()` now compute the effective buy timestamp from the earliest available trade/bar timestamp and reconcile closed hold duration against `(sold_at_utc - purchased_at_utc)` and history span so trajectories never clamp into a vertical line at `0m`. Zero changes to live trading logic or `lib/parms.ini`.

---

## `v0.1.78` — 2026-12-02
- **Bidirectional Hover & Click-to-Pin Cross-Highlighting on Dynamic Exit Rules Map (`multiStreamRSI.py`, `lib/multistream/templates/static/dashboard.css`, `lib/multistream/templates/static/trade_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Right → Left Emphasis & Contextual Popup (`trade_modals.js`, `dashboard.css`):** Hovering any **Evaluation Priority Order** card (`TIER 0` through `TIER 5`) or **Execution Loop** card (`5s` / `1m`) illuminates and thickens every matching threshold line, badge, curved Break-Even arc, shaded zone, and `EOD HH:MM ET` marker on the left SVG chart while dimming unrelated elements and showing a contextual relationship popup (`#dynExitMapLinkPopup`).
  - **Left → Right Emphasis & Sub-Parameter Highlighting (`trade_modals.js`, `dashboard.css`):** Hovering any left-side SVG threshold badge, horizontal line, Break-Even arc, `0-Nm GRACE` box, `Stagnant Zone` pill, `EOD` marker, or top mini-legend chip pops forward the matching Tier card(s) on the right with an inline match pill (e.g. `← RATCHET Tier2 +8%`) and highlights the exact matching sub-parameter (`dynamic_ratchet_tiers`, `Break-Even`, `Static TS`, or `min_hold_minutes`). Clicking any item pins/unpins the focus across 2.5s live polls. Zero changes to live trading logic or `lib/parms.ini`.

---

## `v0.1.77` — 2026-12-02
- **Consolidated Dropdown Action Menus on Option Buyer/Seller Drilldown Modal (`multiStreamRSI.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/trade_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Option Drilldown Header `Actions ▾` Menu (`dashboard.html`, `trade_modals.js`):** Consolidated `Sync Broker History`, `Buy/Sell Log Details`, `Find Best`, and `Visualize Parms` into a single compact dropdown menu (`#optHeaderActionsMenu`) so the modal header stays single-line while preserving dynamic broker labels, `FINDBEST_ENABLED` gating, and disabled states.
  - **Dynamic Exit Rules Card `Actions ▾` Menu (`trade_modals.js`):** Consolidated `Visualize Parms` and `Inspect in Find Best` on the open-contract Dynamic Exit Rules card into a dedicated dropdown menu (`#optDynCardActionsMenu`) powered by a shared `toggleActionMenu()` / `closeAllActionMenus()` controller with outside-click, `Escape`-key dismissal, and open-state preservation across 2.5s live polls. Zero changes to live trading logic or `lib/parms.ini`.

---

## `v0.1.76` — 2026-12-02
- **Keep Contract 1m P/L% Line Plotted When Switching to Active `parms.ini` (`multiStreamRSI.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/trade_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Fix Initial-Open Race Condition (`trade_modals.js`):** Stopped `renderDynamicExitRulesModal()` from locking `_dynExitMapSelectedTarget` to `__rules_only__` before `/api/option-history` finishes loading, so opening **Visualize Parms** from the main dashboard immediately auto-selects the first open/closed contract and renders its Contract 1m P/L% line.
  - **Separate `Contract:` vs. `Parms: At-Trade | Active parms.ini` Controls (`dashboard.html`, `trade_modals.js`):** Renamed the `CONTRACT:` fallback entry from `Active parms.ini Rules Only` to `No Contract (Thresholds Only)`, explicitly labeled the header parms switch **`Parms: [At-Trade | Active parms.ini]`**, and auto-restored the last selected contract whenever switching `Parms` source so viewing a contract against the active `parms.ini` always plots the Contract 1m P/L% line. Zero changes to live trading logic or `lib/parms.ini`.

---

## `v0.1.75` — 2026-12-02
- **Preserve At-Trade `parms.ini` Snapshots Across Restarts/Backfill & Recover Missing Historical Snapshots (`multiStreamRSI.py`, `lib/multistream/parms_snapshots.py`, `lib/multistream/config.py`, `lib/multistream/trackers/history_backfill.py`, `lib/multistream/trackers/history_tracker.py`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Fix `startup_backfill()` Wiping `parms_snapshot` (`history_backfill.py`):** Preserved `parms_snapshot_id`, `parms_snapshot`, `parms_snapshot_buy_id`, and `parms_snapshot_buy` when rebuilding open and closed contracts during startup backfill / `Sync Broker History` so restarting after editing `lib/parms.ini` never strips historical snapshots from past trades.
  - **Chronological Snapshot Timeline & Automatic Timestamp Recovery (`parms_snapshots.py`, `config.py`, `history_tracker.py`, `history_backfill.py`):** Added an append-only `logs/parms_snapshots/snapshot_history.jsonl` activation log and `_resolve_parms_snapshot_for_timestamp(target_ts)` helper that automatically recovers the exact historical `parms_<id>.json` active at a contract's buy/sell timestamp (never attaching snapshots created after the trade), restoring At-Trade `parms.ini` snapshots for trades previously wiped by backfill. Zero changes to live trading logic or `lib/parms.ini`.

---

## `v0.1.74` — 2026-12-02
- **At-Trade vs. Current Live `parms.ini` Snapshot Support in Dynamic Exit Rules Map (`multiStreamRSI.py`, `lib/multistream/web/admin_server.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/trade_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Automatic At-Trade Snapshot Loading (`trade_modals.js`, `admin_server.py`):** Closed contracts now automatically plot the exact `[option_seller]` `parms.ini` snapshot recorded at trade time (`parms_snapshot` / `parms_snapshot_buy` on the contract, lazily hydrated with full INI keys via `/api/parms-snapshot?id=<id>`), while open contracts default to Current Live `parms.ini`. Exposed active `parms_snapshot_id` inside `/cli/status` (`exit_rules_config`).
  - **`At-Trade` / `Current Live` Toggle & Parameter Diff Summary (`dashboard.html`, `trade_modals.js`):** Added a header toggle and contract-banner source badge so operators can switch in one click between the contract's historical At-Trade snapshot and a Current Live what-if overlay, plus an automatic parameter diff summary listing every `key: tradeVal → liveVal` change since the trade. Legacy contracts without a recorded snapshot fall back gracefully to Current Live with a clear badge. Zero changes to live trading logic or `lib/parms.ini`.

---

## `v0.1.73` — 2026-12-02
- **Dynamic Exit Rules & Active `parms.ini` Map Panel Labels & Star Markers (`multiStreamRSI.py`, `lib/multistream/templates/static/trade_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Expanded Descriptive Labels (`trade_modals.js`):** Renamed chart and priority-card labels to `HARD Stop-Loss`, `SOFT Stop-Loss`, `Break-Even`, `Break-Even Floor`, `WALL Profit-Target`, `RSI Take-Profit MIN`, `RATCHET Tier1`/`Tier2`/… (replacing `T1`/`T2`/…), and `EOD Flatten [Exit all Open contracts]`, and widened the right-hand SVG badge boxes so labels and `key=<value>` parameters render cleanly without overlap.
  - **5-Point Star Markers (`trade_modals.js`):** Replaced circular point markers on the Dynamic Exit Rules SVG chart (entry Buy, closed Exit / live point, awaiting-1m point, and hover crosshair marker) with 5-point SVG stars (`_dynExitStarPoints` / `svgStarPoints`) matching the Buy/Sell star style on the other dashboard charts, and added `★ Buy` / `★ Exit` legend entries. Zero changes to live trading logic or `lib/parms.ini`.

---

## `v0.1.72` — 2026-12-02
- **Dynamic Exit Rules Modal Polish: Persistent Hover Readout, `Visualize Parms` Rename & `key=<value>` Parameter Tags (`multiStreamRSI.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/trade_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Persistent Hover Readout & Crosshair (`trade_modals.js`):** Tracked active hover index (`_dynExitMapActiveHoverIdx`), skipped no-op `body.innerHTML` replacements when modal markup is unchanged across 2.5s background polls, preserved scroll position when new bars arrive, and re-applied `_applyDynExitMapHoverByIndex()` immediately so the hover readout bar and SVG crosshair stay visible continuously instead of vanishing after ~2 seconds.
  - **Renamed `Exit Map` Buttons to `Visualize Parms` (`dashboard.html`, `trade_modals.js`):** Updated all three launch buttons (sidebar Dynamic Exit Rules card, Option Buyer/Seller drilldown header, and open-contract Dynamic Exit Rules banner) to **`Visualize Parms`**.
  - **Inline `=<current value>` on All Parameter Tags (`trade_modals.js`):** Updated `pTag(name, val)` and all SVG threshold callout/zone labels to render `(<parameter>=<current value>)` across Tiers 0–5, Execution Loops, and the live threshold ladder. Zero changes to live trading logic or `lib/parms.ini`.

---

## `v0.1.71` — 2026-12-02
- **Live Dynamic Exit Rules & Active `parms.ini` Positioning Map Modal (`multiStreamRSI.py`, `lib/multistream/web/admin_server.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/trade_modals.js`, `lib/multistream/templates/static/app.js`, `lib/multistream/templates/static/analytics_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Live `[option_seller]` Telemetry Config (`admin_server.py`):** Exposed read-only `exit_rules_config` inside `/cli/status` (`option_seller`) containing all active `[option_seller]` `parms.ini` exit thresholds (`profit_target_*`, `rsi_high`, `take_profit_*`, `trailing_*`, `dynamic_*`, `stop_loss_*`, `min_hold_minutes`, `stagnant_exit_*`, `eod_flatten_*`, and `fast_pnl_exit_enabled`).
  - **Interactive Exit Rules Ladder & Minute-by-Minute Contract Chart (`dashboard.html`, `trade_modals.js`, `app.js`, `analytics_modals.js`):** Added **`Exit Map`** triggers on the sidebar **Dynamic Exit Rules** card, the Option Buyer/Seller drilldown header, and the open-contract Dynamic Exit Rules panel opening `#dynamicExitRulesModal`. Plots every active `[option_seller]` threshold with its exact `parms.ini` parameter name, overlays the selected open or closed contract's live minute-by-minute P/L% curve with interactive hover crosshair & armed trailing-stop floor, auto-refreshes live on every `/cli/status` + `/api/option-history` poll, and renders Tier 0–5 evaluation priority cards (every item annotated with its exact `parms.ini` key names) plus live config interaction diagnostics. Zero changes to live trading logic or `lib/parms.ini`.

---

## `v0.1.70` — 2026-12-02
- **Rename Header `Analyze Day` Button to `Analyze Trades` (`multiStreamRSI.py`, `lib/multistream/templates/dashboard.html`, `docs/FRONTEND_DASHBOARD.md`):**
  - Renamed the `#btnAnalyzeDay` top-header button label from **`Analyze Day`** to **`Analyze Trades`** (and updated its tooltip to reflect date-range analysis) while preserving `[dashboard] analyze_day`, `/api/analyze-day`, and all modal/backend behavior intact. Zero changes to live trading logic or `lib/parms.ini`.

---

## `v0.1.69` — 2026-12-02
- **Minute-by-Minute Ledger Log Alignment, Priority Ordering & Clean Sub-Row Formatting (`multiStreamRSI.py`, `lib/multistream/templates/static/trade_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Exact Bar-Minute Alignment (`trade_modals.js`):** Updated `_groupLedgerLogsByMinute()` to key `OPTION_BUY_ANALYSIS` and `OPTION_SELL_ANALYSIS` entries (plus companion `STOP_LOSS_WATCH` / `HOLD_GRACE` / `TRAILING_HOLD` lines logged within ±3s) by their evaluated bar `minute` rather than wall-clock finalization write time, eliminating the +1-minute offset so each bar's P/L% matches its exact evaluation row.
  - **Decision Priority Ordering & Noise Filtering (`trade_modals.js`):** Filtered internal `*_CHAIN_CAPTURED` snapshot lines out of the merged Buy/Sell log ledger and ranked same-minute events by decision priority (`ORDER_SUBMITTED` → `QUALIFIED_SUBMITTED` → `LIMIT_CANCELED`/`FAILED` → `ANALYSIS` → `WATCH`/`HOLD`) so `ORDER_SUBMITTED` aligns directly inline with the `fill` bar.
  - **Clean Sub-Row Timestamps:** Removed the stray `&lfloor;` (`⌊`) bracket prefix from same-minute continuation rows, showing a clean right-aligned `HH:MM:SS` timestamp instead. Zero changes to live trading logic or `lib/parms.ini`.

---

## `v0.1.68` — 2026-12-02
- **Option Buyer/Seller (1m Sync) Panel Layout & Merged Minute-by-Minute Buy/Sell Logs (`multiStreamRSI.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/trade_modals.js`, `docs/FRONTEND_DASHBOARD.md`):**
  - **Right-Aligned Close Button & Expanded Panel Width (`dashboard.html`):** Pinned the `×` close button flush to the far-right edge of the Option Buyer/Seller drilldown modal header (`flex-1` action toolbar + `ml-auto shrink-0`), widened the modal container to `max-w-[96vw] xl:max-w-[1440px]`, and tightened the left contract list sidebar (`lg:w-64 xl:w-72`) to give the chart and history ledger more horizontal breathing room.
  - **Tightened Minute-by-Minute Table with Merged Buy/Sell Log Columns (`trade_modals.js`):** Compacted the 8 valuation columns (`Min`, `Opt`, `Stk`, `Opt Δ`, `Val`, `P/L $`, `P/L %`, `Src` with abbreviated tags and full hover tooltips) and merged in per-minute Buy/Sell log columns (`Side`, `Provider`, `Decision`, `Reason / Details`) on the right via `/api/option-logs`, complete with client-side caching, same-minute continuation sub-rows (`⌊ HH:MM:SS`) for multi-event minutes, and ±60s boundary snapping so entry/exit triggers never drop across minute boundaries. Zero changes to live trading logic or `lib/parms.ini`.

---

## `v0.1.67` — 2026-12-02
- **Canceled Order Chart Star Markers & Full-Stack Closed-Position Cleanup (`multiStreamRSI.py`, `lib/multistream/engine/coordinator.py`, `lib/multistream/trackers/history_tracker.py`, `lib/multistream/trackers/history_backfill.py`, `lib/multistream/execution/buyer.py`, `lib/multistream/execution/seller.py`, `lib/multistream/analytics/kinematics_snapshot.py`, `lib/findthewinners/loaders.py`, `lib/multistream/chart_renderer.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/charts.js`, `lib/multistream/templates/static/app.js`):**
  - **Canceled Order Stars on Live SVG & 1m PNG Charts (`dashboard.html`, `charts.js`, `app.js`, `chart_renderer.py`, `kinematics_snapshot.py`):** Added a silver/slate **`★ Canceled`** star marker (with dashed vertical guide, hover tooltip, HUD `★ CANCELED` summary, legend key, and 3-way same-minute collision offset alongside Buy/Sell stars) plotted whenever an option buy or sell order is canceled, expired, or rejected—sourced uniformly across live runtime cancels, broker startup backfill, and on-disk option buyer/seller logs.
  - **Ensure All Code Treats Unfilled Canceled Orders as Closed / Non-Open (`coordinator.py`, `history_tracker.py`, `history_backfill.py`, `buyer.py`, `seller.py`, `kinematics_snapshot.py`, `findthewinners/loaders.py`):** Added `MinuteCoordinator.record_option_cancel_event()` and `OptionContractHistoryTracker.record_order_canceled()`, wired into `OptionBuyer` and `OptionSeller` TTL/orphan/external cancel handlers, `schedule_order_fill_refresh()`, `_reconcile_missing_open_contract()`, and `startup_backfill()`. Unfilled canceled buy orders are immediately popped from `open_contracts` (persisted to disk), removed from `option_buy_events` and `buy_events`, excluded from `overall_buy_orders` and `findthewinners` open-trade matching, and trigger shared-position cache invalidation; unfilled canceled sell orders similarly revert premature `closed_contracts` entries and restore the still-held open contract. Partial fills prior to cancellation retain only their actual `filled_qty`. Zero changes to ex-ante risk filters, position sizing, or `lib/parms.ini`.

---

## `v0.1.66` — 2026-12-01
- **Live Execution-Broker Quote Refresh for `LIMIT` Buys & Unfilled-Cancel Cache Invalidation (`multiStreamRSI.py`, `lib/multistream/execution/buyer.py`, `lib/multistream/engine/coordinator.py`):**
  - **Fresh Live Broker Quote Before `LIMIT` Buy Pricing (`buyer.py`):** Updated `OptionBuyer.evaluate_and_buy()` so `order_type = limit` always fetches a fresh live quote directly from the configured execution broker (`_fetch_option_quote()`, e.g., Alpaca) right before spread validation and `limit_price` computation (gracefully falling back to the chain snapshot if the live quote fails or is incomplete), preventing stale cross-provider snapshots (e.g., cached Tastytrade chains routed to Alpaca) from pricing limit buys below the live broker ask. `order_type = market` hot path is unchanged.
  - **Invalidate Cached Chain Snapshot on Unfilled `LIMIT` Cancel (`coordinator.py`, `buyer.py`):** Added `MinuteCoordinator.invalidate_option_contract(symbol)` and invoked it in both `_monitor_and_cancel_limit_order()` and `_cancel_stale_open_buy_limits()` whenever a `LIMIT` buy cancels completely unfilled (`filled_qty == 0`), guaranteeing subsequent retries fetch a fresh option chain instead of reusing the same stale snapshot and limit price. Zero changes to ex-ante risk filters, position sizing, or `lib/parms.ini`.

---

## `v0.1.65` — 2026-12-01
- **Recent Buy/Sell Log Subpanel Polish — Remove Redundant `Full Log` Button & Replace `P/L` Column with `Proj Δ` (`multiStreamRSI.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/app.js`):**
  - Removed the redundant `Full Log →` button from `#detailBuySellMiniCard` (keeping the existing `Buy/Sell Log · <SYM>` button and click-any-row shortcut to open the full log modal).
  - Replaced the `P/L` column (which was always `--` on `BUY` evaluations) with color-coded **`Proj Δ`** (`projected_delta`, i.e., next-step kinematic projection $v + \frac{1}{2}a$), while automatically displaying P/L% inline next to the contract/reason on `SELL` rows when available. Zero changes to live trading logic or `lib/parms.ini`.

---

## `v0.1.64` — 2026-12-01
- **Deduplicate Paired `SKIPPED` Log Rows & Report Tightest Rejected Spread (`multiStreamRSI.py`, `lib/multistream/analytics/option_logs.py`, `lib/multistream/execution/contract_selector.py`):**
  - **Buy/Sell Log Parser Deduplication (`option_logs.py`):** Suppressed redundant `OPTION_BUY_SKIPPED` / `OPTION_SELL_SKIPPED` rows (which lack RSI/30D/v/a metrics and displayed `-- / --`) whenever a structured `OPTION_BUY_ANALYSIS` / `OPTION_SELL_ANALYSIS` row for the same symbol was logged within 2.5 seconds, while preserving standalone skip lines and keeping raw `.log` files unchanged on disk. Works retroactively on existing log files for both the Recent Buy/Sell Log subpanel and full Buy/Sell Log modal.
  - **Spread Rejection Diagnostics (`contract_selector.py`):** Appended `min_spr=X.XX%>Y.YY%` (the tightest bid-ask spread observed across rejected candidates vs `[option_buyer] max_spread_pct`) to `no_candidate_matched(...)` reasons whenever `wide_spr > 0`. Zero changes to ex-ante risk filters, selection logic, or `lib/parms.ini`.

---

## `v0.1.63` — 2026-12-01
- **Full-Width Recent Buy/Sell Log Subpanel Below Crossover Chart (`multiStreamRSI.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/app.js`):**
  - Relocated `#detailBuySellMiniCard` out of the narrow left Next-Step Projection column into a **full-width horizontal table card** directly below the Projection + 3-Panel Kinematic Crossover Chart row and above the Provider Comparison table.
  - Reformatted the latest 5 symbol-scoped entries into an aligned 8-column live table (`Time`, `Side`, `Decision`, `RSI`, `30D`, `v / a`, `P/L`, and full untruncated `Reason` with optional OCC contract tag) plus header `1m Synced`, `Refresh`, and `Full Log →` controls, eliminating reason truncation and vertical clipping while preserving minute-by-minute chart synchronization. Zero changes to live trading logic or `lib/parms.ini`.

---

## `v0.1.62` — 2026-12-01
- **Live Inline Buy/Sell Log Subpanel in Symbol Inspector (`multiStreamRSI.py`, `lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/app.js`, `lib/multistream/analytics/option_logs.py`, `lib/multistream/web/admin_server.py`):**
  - **Symbol Inspector Mini Log Card (`dashboard.html`, `app.js`):** Added a compact live **Recent Buy/Sell Log** subpanel (`#detailBuySellMiniCard`) directly above the `Buy/Sell Log · <SYM>` button inside the Next-Step Projection card beside the 3-panel kinematic crossover chart, showing the **latest 5** `BUY`/`SELL` log entries for the inspected symbol with display-timezone timestamps, `BUY`/`SELL` and decision badges, RSI or P/L%, truncated reason text (full unwrapped tooltip on hover), and click-to-open full modal.
  - **Chart-Synchronized Minute-by-Minute Updates (`app.js`):** Automatically refreshes immediately on symbol switch, on each newly rendered 1-minute chart bar (with a 2.5s post-bar follow-up to capture log lines written right after minute finalization), on manual refresh / **Flush Minute**, and on a lightweight 5-second background poll so log updates stay continuously synchronized alongside chart updates with zero DOM flicker.
  - **Exact-Symbol Log Filtering (`option_logs.py`, `admin_server.py`):** Added optional `exact_symbol` query filtering (matching exact underlying symbol or OCC contract root so short tickers like `V` never pull `NVDA`/`VRTX` rows) and lowered `/api/option-logs` `limit` floor from `20` to `1` while reusing the `mtime`/`size`-cached 50k-line log index. Zero changes to live trading logic or `lib/parms.ini`.

---

## `v0.1.61` — 2026-11-30
- **HTTP Pool Hotfix & Execution Concurrency / Pipeline Optimizations (`multiStreamRSI.py`, `lib/multistream/http_pool.py`, `lib/multistream/config.py`, `lib/multistream/parms_snapshots.py`, `lib/multistream/web/admin_server.py`, `lib/multistream/engine/coordinator.py`, `lib/multistream/brokers/tastytrade.py`, `lib/getOptionsContracts.py`, `lib/multistream/execution/position_monitor.py`, `lib/multistream/execution/buyer.py`, `lib/multistream/execution/seller.py`, `lib/multistream/execution/chain_collector.py`, `lib/parms.ini`):**
  - **Hotfix (`http_pool.py`):** Aligned `http_request_bytes()` return tuple to `(status_code, response_body_bytes, response_headers_dict)`, accepted both `data=` and `body=` keyword arguments, and added `HttpStatusError.body_text(max_chars=500)` alongside `.read()`, fixing the ABI mismatch across `tastytrade.py`, `position_monitor.py`, `getOptionsContracts.py`, and `seller.py`.
  - **Primary-Provider Early Finalization & Notify-Before-Emit (`coordinator.py`, `config.py`, `parms.ini`):** Added `[kinematics] early_finalize_primary_only = true` so multi-provider deployments finalize immediately when the highest-priority connected provider hits `early_finalize_quorum_pct` instead of blocking on the slowest feed; updated `MinuteCoordinator.finalize_due()` to call `notify_minute_finalized()` *before* flushing JSONL summary writes asynchronously in a worker thread.
  - **Concurrent Buy Prefetch & Parallel Multi-Position Exits (`buyer.py`, `seller.py`):** Added a pure in-memory Phase 1 pre-filter and Phase 2 `asyncio.gather()` prefetch in `OptionBuyer.evaluate_and_buy()` to fetch positions, stale account snapshots, and missing option chains concurrently (while keeping all risk gates, slot/budget accounting, and rejection logs identical); updated `OptionSeller.evaluate_fast_pnl_exits()` and `_evaluate_and_sell_locked()` to dispatch simultaneous multi-position exits concurrently via `asyncio.gather()`.
  - **Zero-Stall OAuth, Decoupled Fast Polling & Zero-Copy Chain Dicts (`tastytrade.py`, `position_monitor.py`, `getOptionsContracts.py`, `chain_collector.py`):** Added proactive background Tastytrade OAuth token renewal at ~80% TTL outside `self._lock` (eliminating 15-minute inline refresh stalls); decoupled `PositionMonitor` 5s open-position ticks from slow `get_account()` / `get_clock()` / 8s-timeout `portfolio/history` (moved `portfolio/history` to a background daemon thread and precompiled OCC regexes); added `return_dict=True` on Alpaca & Tastytrade pruned option-chain fetchers to skip redundant `json.dumps`/`json.loads` round-trips on the live hot path. Zero changes to ex-ante risk filters, position sizing, or order-routing rules.

---

## `v0.1.60` — 2026-11-30
- **End-to-End Trade Timing & Execution Latency Optimizations (#1–#4) (`multiStreamRSI.py`, `lib/multistream/http_pool.py`, `lib/multistream/config.py`, `lib/multistream/parms_snapshots.py`, `lib/multistream/engine/providers.py`, `lib/multistream/engine/coordinator.py`, `lib/multistream/brokers/tastytrade.py`, `lib/getOptionsContracts.py`, `lib/multistream/execution/chain_collector.py`, `lib/multistream/execution/buyer.py`, `lib/multistream/execution/seller.py`, `lib/multistream/execution/position_monitor.py`, `lib/multistream/web/admin_server.py`, `lib/parms.ini`):**
  - **#1 Faster 1-Minute Bar Finalization:** Added `[kinematics] early_finalize_quorum_pct = 80.0` (clamped `1.0`–`100.0`; `100` preserves strict all-symbols wait) so quiet/illiquid tickers no longer hold back the entire watchlist until `summary_delay_seconds`; switched `MinuteCoordinator.run()` to event-driven wake (`_finalize_wake_event`) with exact boundary sleep instead of fixed 250ms polling; set Tastytrade DXLink `acceptAggregationPeriod = 0.0` to eliminate up to 1.0s of server-side candle batching lag.
  - **#2 Inter-Minute Fast P/L Exits:** Added `[option_trading] open_position_poll_seconds = 5` (steps up `PositionMonitor` cadence during RTH whenever holding ≥1 open position and wakes early on trade activity) and `[option_seller] fast_pnl_exit_enabled = true` (`OptionSeller.evaluate_fast_pnl_exits()`) to update high-water mark `peak_pnl` in real time and immediately execute **Tier 0 EOD Flatten**, **Tier 1 Fixed Profit Target**, **Tier 3 Trailing Stop / Dynamic Breakeven**, and **Tier 4a Hard Emergency Stop-Loss** (strictly honoring `min_hold_minutes`, `cooldown_minutes`, and `self._eval_lock` to prevent double-sells; RSI `take_profit`, `stop_loss_consecutive_minutes` streak, and `stagnant_exit` remain strictly on finalized 1m bars).
  - **#3 Execution Hot-Path Cleanup:** `OptionSeller` skips blocking `_fetch_live_quote` on MARKET sells (including `stop_loss_force_market` / `eod_flatten_force_market`), reuses live `bid_price`/`ask_price` attached to `TastytradeClient.get_all_positions()`, and defers `option_history.record_positions_snapshot()` disk writes until after exit evaluation; `OptionBuyer` refreshes `nasdaq_tracker` in the background when `nasdaq_must_be_positive = false`, moves orphan limit-buy scans off the front of the buy cycle (startup + post-cycle non-blocking), defers `_write_fallback_option_chain` disk writes asynchronously after memory publish, and shares a coalesced positions cache (`MinuteCoordinator.get_shared_positions()`) with `PositionMonitor` and `OptionSeller`.
  - **#4 Coalesced Chain Fetches, Narrow Strike Window & HTTP Keep-Alive:** Added `lib/multistream/http_pool.py` (persistent HTTP keep-alive connection pooling across `TastytradeClient`, `getOptionsContracts.py`, `PositionMonitor`, and `OptionSeller`); added `[option_trading] chain_max_strikes = 24` (`10`–`80`), server-side ±15% `strike_price_gte`/`strike_price_lte` bounds with automatic unbounded fallback on Alpaca snapshots, `prefer_spot_hint=True` / `spot_hint` reuse on both `RsiOptionChainCollector` and `OptionBuyer`, memory-first publishing in `RsiOptionChainCollector`, and `MinuteCoordinator.coalesce_option_chain_fetch()` to eliminate duplicate concurrent chain fetches. Zero changes to ex-ante risk filters, position sizing, or order-routing rules.

---

## `v0.1.59` — 2026-11-30
- **Show Actual File Paths in `compare_parms.py` Table Column Headers (`compare_parms.py`):**
  - Updated `render_table()` in `compare_parms.py` to display the two compared file paths (`path_a` and `path_b`) directly in the side-by-side table column headers instead of generic `FILE A` and `FILE B` labels, with automatic column-width wrapping when paths are wider than the terminal column. Zero changes to live trading logic or `lib/parms.ini`.

---

## `v0.1.58` — 2026-11-30
- **Configurable Pure Auto-Cancel Timer for Buy & Sell Limit Orders (`lib/multistream/config.py`, `lib/multistream/execution/buyer.py`, `lib/multistream/execution/seller.py`, `lib/multistream/parms_snapshots.py`, `lib/multistream/analytics/option_logs.py`, `lib/parms.ini`):**
  - Added `[option_buyer] limit_order_cancel_seconds = 0` (`OPTION_BUY_LIMIT_ORDER_CANCEL_SECONDS`) and `[option_seller] limit_order_cancel_seconds = 0` (`OPTION_SELL_LIMIT_ORDER_CANCEL_SECONDS`), disabled by default (`0`).
  - When `> 0`, unfilled `LIMIT` buy or sell orders are automatically canceled after `N` seconds with **pure cancel semantics** (no repricing, no chasing, and no market fallback), post-cancel fill re-verification, and automatic cooldown clearing when canceled completely unfilled.
  - Added orphan stale limit-order cleanup for both `OptionBuyer` (scans open BUY limits before each minute cycle) and `OptionSeller` (clears open SELL limits locking `qty_available`), plus clean background timer cancellation on shutdown and log event mapping in the Buy/Sell Decision & Execution Logs viewer.
  - Removed the previous complex `[option_seller]` cancel-and-replace settings (`stale_limit_cancel_replace_enabled`, `stale_limit_ttl_seconds`, `stale_limit_max_replaces`, `stale_limit_fallback_market`) and repricing/market-fallback monitor code.

---

## `v0.1.57` — 2026-11-30
- **Buy / Sell Decision Logs JSON Export (`lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/trade_modals.js`):**
  - Added an **`Export JSON`** button (`#btnExportOptionLogsJson`) immediately to the left of **`Refresh Logs`** in the **Buy / Sell Decision & Execution Logs** modal header.
  - Clicking **`Export JSON`** downloads a pretty-printed JSON file containing all currently displayed rows (`entries` with browser-local timestamps and full parsed metrics), active filter state, counts, and source log filenames, using an OS-safe local-timestamped filename (`jboa-buy-sell-logs[-<FILTERS>]-YYYYMMDD-HHMMSS.json`). Zero changes to trading logic or `lib/parms.ini`.

---

## `v0.1.56` — 2026-11-30
- **Fixed Buy / Sell Logs Modal Hang / Browser "Page Unresponsive" Freeze (`lib/multistream/analytics/option_logs.py`, `lib/multistream/web/admin_server.py`, `lib/multistream/templates/static/trade_modals.js`, `lib/multistream/templates/static/app.js`):**
  - **Root Cause Eliminated:** Previously `/api/option-logs` defaulted to `limit=40000` *per stream* (up to 80,000 rows per 2.5s poll), and `renderOptionLogsPanel()` synchronously invoked `new Intl.DateTimeFormat(...)` twice per row inside `_formatLogTimeInBrowserTz()` while injecting up to 80,000 `<tr>` rows and duplicating multi-megabyte HTML strings into `dataset.lastHtml` — blocking Chrome's main thread until **"Page Unresponsive"** triggered.
  - **Frontend Fixes (`trade_modals.js`, `app.js`):** Cached `_getBrowserTzInfo()` once per session, paginated requests to **500** newest rows initially with an inline **`Load +500 Older Rows`** button (up to 5,000 rows), replaced megabyte `dataset.lastHtml` comparisons with a lightweight `renderSig` signature, added a 25s fetch timeout, and guarded live 2.5s polling with `_optionLogsInFlight` so background polls never race or cancel an active fetch.
  - **Backend Fixes (`option_logs.py`, `admin_server.py`):** Added a thread-safe `mtime`/`size`/`DISPLAY_TZ`-invalidated LRU file cache (`_load_cached_option_log_file`) shared by `read_option_analysis_logs()` and `read_option_trade_log_details()`, bounded `/api/option-logs` to `limit=500` default (`20`–`5000`) with `offset` pagination while preserving exact full-history counts on every filter pill, and stripped redundant `raw_message` payloads. Zero changes to trading logic or `lib/parms.ini`.

---

## `v0.1.55` — 2026-11-29
- **Standalone Historical Option Chain Collector (`collect_historical_optionchains.py`):**
  - Added `collect_historical_optionchains.py` reusing `multiStreamRSI.py`'s exact configuration (`lib.multistream.config.load_settings`), display-timezone logging (`TzFormatter`, dedicated run logs under `logs/historical_optionchains/`), NYSE session calendar (`session_bounds` / `extended_bounds`), cross-session Wilder RSI (`SessionRSI`), OCC/expiration helpers (`_three_fridays_away`), and strict zero-fallback `[option_trading]` provider routing (`optionchainprovider = alpaca | tastytrade`, `chain_pacing_seconds`, `chain_429_backoff_seconds`, `chain_include_greeks`, `chain_cooldown_seconds`).
  - Supports `--symbols` (or defaults to `[symbols] target_symbols`), `--start`/`--end` or `--date`, `--mode` (`hybrid`, `interval`, or `rsi`), `--interval-minutes`, `--right` (`call`, `put`, `both`), `--max-strikes`, `--dte-fridays`, `--expiration`, `--ini`, `--output-dir`, `--overwrite`, and `--dry-run`.
  - Discovers active and expired contracts (Alpaca `/v2/options/contracts` + `/v1beta1/options/bars` or Tastytrade nested chain / expired instruments / DXLink `Candle{=1m}`), computes analytical Black-Scholes IV & Greeks (`delta`, `gamma`, `theta`, `vega`, `iv`) when `chain_include_greeks = true`, and writes snapshots directly into `logs/optionchains/` using the exact `optionchain-*.json` schema and regex-compatible filenames consumed by `multiStreamRSI.py`, Strike Analyzer, Find Best, and `findthewinners.py`. Zero changes to live trading logic or `lib/parms.ini`.

---

## `v0.1.54` — 2026-11-29
- **Targeted Modular Splits Across `lib/multistream/` (100% Backward-Compatible Re-Exports, Zero Trading-Logic Changes):**
  - **Config & Snapshots (`lib/multistream/config.py` → `ini_parser.py`, `parms_snapshots.py`):** Extracted tolerant INI parsing, orphan/banner sanitization, and chart-capture INI updates into `lib/multistream/ini_parser.py`, and redacted parameter snapshot persistence/listing into `lib/multistream/parms_snapshots.py`, re-exported from `config.py`.
  - **Option History Backfill (`lib/multistream/trackers/history_tracker.py` → `history_backfill.py`):** Separated broker historical bar fetching, pre-entry history assembly, and `startup_backfill()` into `OptionHistoryBackfillMixin` (`lib/multistream/trackers/history_backfill.py`), keeping the in-memory ledger and disk cache in `history_tracker.py`.
  - **TradingView Webhook (`lib/multistream/engine/providers.py` → `tradingview_webhook.py`):** Extracted `TradingviewProvider` and webhook payload validators (`validate_tradingview_payload`, `_validate_tradingview_item`, `_parse_tv_bar_start`, `_normalize_tv_timeframe`) into `lib/multistream/engine/tradingview_webhook.py`, re-exported from `providers.py`.
  - **Web TLS/Auth & CLI (`lib/multistream/web/admin_server.py` → `tls_auth.py`, `cli.py`):** Extracted `AdminTlsAuthMixin` (adaptive HTTP/HTTPS peeking, self-signed SAN certs, HMAC sessions, rate limiting) and `get_lan_ip()` into `lib/multistream/web/tls_auth.py`, and `handle_cli_command()`, `_call_running_chart_capture_cli()`, and `start_tty_cli_thread()` into `lib/multistream/web/cli.py`.
  - **Execution Helpers (`lib/multistream/execution/{position_monitor,buyer}.py` → `dynamic_rules.py`, `contract_selector.py`, `chain_collector.py`):** Extracted dynamic exit rule evaluation & timeline replay into `dynamic_rules.py`, budget-scaled qty / OTM ranking / ex-ante contract selection into `contract_selector.py`, and `RsiOptionChainCollector` into `chain_collector.py`. All existing imports remain intact with zero changes to trading rules, risk filters, or `lib/parms.ini`.

---

## `v0.1.53` — 2026-11-29
- **Three Opt-In `OptionSeller` Upgrades — All Disabled (`false`) by Default (`lib/multistream/execution/seller.py`, `lib/multistream/config.py`, `lib/multistream/brokers/tastytrade.py`, `lib/parms.ini`):**
  - **End-of-Day Flatten (`eod_flatten_enabled = false`):** Added Tier 0 NYSE-session & early-close-aware EOD flatten (`eod_flatten_time_et = 15:45`, `eod_flatten_force_market = true`, `eod_flatten_min_profit_hold_pct = 0.0`) bypassing `min_hold_minutes` and `cooldown_minutes` so open positions can optionally close before the bell (or hold strong winners overnight).
  - **Stale Unfilled Limit Sell Cancel-and-Replace (`stale_limit_cancel_replace_enabled = false`):** Added background order monitor (`stale_limit_ttl_seconds = 30`, `stale_limit_max_replaces = 2`, `stale_limit_fallback_market = true`) plus `TastytradeClient.cancel_order_by_id()` and orphan stale-limit cleanup when `qty_available <= 0`, with post-cancel fill re-verification to prevent double-selling.
  - **Stagnant / Theta "Dead Money" Time-Stop (`stagnant_exit_enabled = false`):** Added Tier 5 time-stop (`stagnant_exit_minutes = 60`, `stagnant_exit_min_pnl_pct = -3.0`, `stagnant_exit_max_pnl_pct = 3.0`, `stagnant_exit_require_nonpositive_velocity = true`) to exit flat contracts bleeding theta when underlying momentum is non-positive ($v \le 0$).
  - **Docs & Manifest Sync (`docs/OPTION_SELLER_AND_STOP_LOSS_GUIDE.md`, `docs/CONFIGURATION_AND_API_REFERENCE.md`, `docs/CHANGELOG.md`, `release_files.txt`):** Documented all 13 new `[option_seller]` parameters and env vars; zero impact on existing live behavior while all 3 master flags remain `false`.

---

## `v0.1.52` — 2026-11-29
- **Tolerant INI Preamble & Divider Banner Sanitization (`lib/multistream/config.py`):** Added `_sanitize_ini_orphan_lines()` in both `_parse_ini_text_tolerant()` and `_sanitize_parms_for_json_ini()` so accidentally uncommented lines before the first `[section]` header (such as `==========================================================` on line 1) or uncommented decorative divider lines inside sections are logged as warnings (`CONFIG_INI_ORPHAN_PREAMBLE_IGNORED` / `CONFIG_INI_DECORATIVE_BANNER_IGNORED`) and treated as comments instead of crashing startup with `configparser.MissingSectionHeaderError` or `ParsingError`. Files with zero `[section]` headers still raise `MissingSectionHeaderError`. Zero changes to trading logic or `lib/parms.ini`.

---

## `v0.1.51` — 2026-11-29
- **Analyze Day Optimizer Live-Risk & Spread-Noise Guardrails (`lib/multistream/analytics/day_analysis.py`):** Added `_is_safe_day_parms_candidate()` and `_min_realistic_trailing_dd_pct()` across all synthesis stages (seeding, coordinate ascent, and parsimony pruning) to eliminate backtest/simulator bias:
  - **Stop-Loss Preservation & Coupled Widening:** Prevents Analyze Day from recommending `stop_loss_enabled = false` when enabled in the baseline (which previously exploited `actual_close` simulator fallback with zero tail risk), adds realistic wider `(stop_loss_pct, stop_loss_hard_pct)` seeds and coupled Stage-2 search, and enforces `stop_loss_hard_pct >= stop_loss_pct`.
  - **Spread-Aware Trailing Drawdown Floor & Upside Guard:** Removed sub-spread `0.5%–2.0%` drawdown grid points, enforces `trailing_drawdown_pct >= max(2.5%, min(max_spread_pct, 4.0%))` and `trailing_drawdown_pct < trailing_activation_pct` on changed recommendations, and prohibits disabling both `profit_target_enabled` and `trailing_stop_enabled` simultaneously.
  - **Guardrail Telemetry & Docs Sync (`docs/FRONTEND_DASHBOARD.md`, `docs/CHANGELOG.md`, `release_files.txt`):** Added read-only `optimizer_guardrails` metadata to `GET /api/analyze-day` responses with zero changes to live order execution, risk filters, or `lib/parms.ini`.

---

## `v0.1.50` — 2026-11-29
- **`findthewinners.py` Modularization & Shared Analytics Utilities (`findthewinners.py`, `lib/findthewinners/`, `lib/multistream/chain_utils.py`, `lib/multistream/time_utils.py`, `lib/multistream/analytics/strike_analysis.py`):** Split the 4,171-line `findthewinners.py` monolith into a thin ~150-line backward-compatible CLI facade backed by `lib/findthewinners/` (`common.py`, `config.py`, `loaders.py`, `bars.py`, `analyzer.py`, `strategy.py`, `reporting.py`, `cli.py`). Extracted shared option-chain metadata parsing, strike-rank labels, and spot-inference helpers into `lib/multistream/chain_utils.py` (reused by both live `strike_analysis.py` and `lib/findthewinners/`), reused `lib/multistream/occ_utils.py` (OCC & DXLink conversion) and `lib/multistream/time_utils.py` (with optional `pandas_market_calendars` weekday fallback so standalone CLI execution works with or without `.venv`).
- **INI Comparison & Redaction Utilities (`compare_parms.py`, `redact_parms.py`):** Added standalone CLI scripts to diff two `parms.ini` files side by side while ignoring comments and secrets (`compare_parms.py`) and to generate a secret-redacted `<filename>.redacted` copy (`redact_parms.py`).
- **Release Manifest Persistence & Deployment Scripts (`sh/update_and_deploy.sh`, `sh/download_release.sh`, `release_files.txt`, `README.md`, `docs/DEPLOYMENT_AND_OPERATIONS.md`):** Updated `update_and_deploy.sh` and `download_release.sh` to persist the freshly downloaded `release_files.txt` directly into `/home/billt/jboa-1/src/release_files.txt` (and `/home/billt/Downloads/release_files.txt`) with `--manifest FILE` and `--local-manifest` overrides; zero changes to trading/risk logic or `lib/parms.ini`.

---

## `v0.1.49` — 2026-11-29
- **Dashboard Static Asset Modularization (`lib/multistream/templates/dashboard.html`, `lib/multistream/templates/static/`):** Extracted all inline CSS and ~7,830 lines of inline JavaScript from `dashboard.html` (reducing `dashboard.html` from 8,935 lines to **1,108 lines**) into five dedicated static files served via Flask under `/static/<filename>` with `?v=__APP_VERSION__` cache busting and a lightweight inline `window.__DASHBOARD_CONFIG__` bootstrap object:
  - `static/dashboard.css`: Custom typography, scrollbar, and Mermaid pan/zoom/expand styles.
  - `static/app.js`: Core config bootstrap, dashboard auth/inactivity monitor, shared state, formatting helpers, KPI/table rendering, polling loop, deep-dive panel, and `initDashboardApp()`.
  - `static/charts.js`: Kinematics crossover chart and option contract history sparkline + P/L SVG chart renderers with pan/zoom/hover interactions.
  - `static/trade_modals.js`: Option Buyer/Seller contract drill-down modal, dynamic exit rules card, Option Log Details / Decision Audit modal, and Option Logs panel.
  - `static/analytics_modals.js`: FindBest analyzer modal, Analyze Day optimizer modal, Strike Analyzer modal, Documentation & Mermaid viewer modal, and global keyboard shortcuts.
- **Flask Static Serving & Security Hardening (`lib/multistream/templates/__init__.py`, `lib/multistream/web/admin_server.py`):** Added `ALLOWED_STATIC_ASSETS`, `get_static_dir()`, and `load_static_asset()` with strict filename allowlisting and `Path.resolve().is_relative_to(...)` directory-containment guards; disabled Flask's default `static_folder`, gated `/static/*` behind `@app.before_request` dashboard authentication (returning HTTP 401 when unauthenticated), and served assets with explicit MIME types and `X-Content-Type-Options: nosniff`.
- **Nuitka Bundling, Dual-Instance Deployment & Docs Sync (`sh/build_and_package.sh`, `sh/download_release.sh`, `sh/run_dual_instances.sh`, `vite.config.ts`, `release_files.txt`, `README.md`, `docs/DEPLOYMENT_AND_OPERATIONS.md`):** Added `--include-data-dir="${SRC_DIR}/lib/multistream/templates/static=lib/multistream/templates/static"` plus pre-flight/import verification to `sh/build_and_package.sh`, extended `sh/download_release.sh`, `sh/run_dual_instances.sh`, and `vite.config.ts` to sync/serve `lib/**/*.{css,js}`, with zero trading-logic, UI layout, or `lib/parms.ini` changes.

---

## `v0.1.48` — 2026-11-28
- **Refactor Step 9 — Analytics & Web Server (`multiStreamRSI.py`, `lib/multistream/analytics/`, `lib/multistream/web/`):** Completed the 9-step modular refactoring of `multiStreamRSI.py`, shrinking the top-level entrypoint from 8,202 lines (originally 38,797 lines at `v0.1.39`) down to **462 lines** — strictly under the 500-line target:
  - `analytics/option_logs.py`: Option buyer/seller decision & trade log parsers (`read_option_analysis_logs`, `read_option_trade_log_details`, `_parse_option_log_line`, `_normalize_option_log_record_tz`).
  - `analytics/kinematics_snapshot.py`: Live kinematics snapshot/history builders (`build_kinematics_snapshot_data`, `build_symbol_kinematics_history`), trade-event overlay readers, and `ChartCaptureManager`.
  - `analytics/strike_analysis.py`: Option chain strike analyzer (`analyze_option_chain_strikes`) and FindBest contract evaluator (`analyze_findbest_contract`, `_compute_findbest_view_metrics`, `_fetch_strike_option_bars_cached`).
  - `analytics/day_analysis.py`: Whole-day trade diagnostics & optimal parameter synthesizer (`analyze_day_trades`, `_synthesize_optimal_day_parms`, `_simulate_trade_with_parms`).
  - `web/admin_server.py`: `AdminCliProvider` (port-5001/6001 Flask operational dashboard, adaptive HTTPS/TLS, session auth, `/api/*` & `/cli/*` endpoints), instance-owner theming, docs catalog resolver, `handle_cli_command()`, `_call_running_chart_capture_cli()`, and `start_tty_cli_thread()`, wired via `set_analytics_runtime()` and `set_web_runtime()`.
- **Build & Docs Sync (`sh/build_and_package.sh`, `README.md`, `docs/DEPLOYMENT_AND_OPERATIONS.md`, `release_files.txt`):** Added `lib.multistream.analytics` and `lib.multistream.web` import/callable verification checks to `sh/build_and_package.sh` and finalized inventory/directory documentation with zero trading-logic or `lib/parms.ini` changes.

---

## `v0.1.47` — 2026-11-28
- **Refactor Step 8 — Execution Layer (`multiStreamRSI.py`, `lib/multistream/execution/`):** Extracted order evaluation, ex-ante contract selection, position monitoring, and trade execution classes into a new `lib/multistream/execution/` subpackage (reducing `multiStreamRSI.py` from 14,585 to 8,202 lines):
  - `execution/position_monitor.py`: `PositionMonitor` (plus `AlpacaPositionMonitor` alias), dynamic exit/stop-loss evaluators (`_evaluate_dynamic_contract_rules`, `_replay_dynamic_exit_rules_timeline`), kinematics entry selectors (`_select_best_kinematics_entry`, `_format_rsi_unavailable_reason`), account snapshot & budget sizing (`extract_account_snapshot`, `_calculate_budget_scaled_qty`, `_compute_max_single_contract_budget`), and ex-ante option contract selection (`_assign_chain_otm_ranks`, `_select_ex_ante_option_contract`).
  - `execution/buyer.py`: `OptionBuyer` (plus `AlpacaOptionBuyer` alias), `RsiOptionChainCollector`, and order/metrics formatting helpers (`_fmt_log_price`, `_compute_order_total`, `_fmt_log_total`, `_is_no_quote_market_rejection`, `_extract_analysis_metrics`, `_extract_rsi_30d_metric`), wired to `make_logger` and `PROVIDER_REGISTRY` via `set_execution_runtime()`.
  - `execution/seller.py`: `OptionSeller` (plus `AlpacaOptionSeller` alias) implementing the unchanged 4-tier exit waterfall (Profit Target, Overbought RSI + Kinematics, Trailing Stop, and Hard/Consecutive Stop Loss), reading all mutable settings dynamically from `lib.multistream.config`.
- **Build & Docs Sync (`sh/build_and_package.sh`, `README.md`, `docs/DEPLOYMENT_AND_OPERATIONS.md`, `release_files.txt`):** Added `lib.multistream.execution` (`position_monitor`, `buyer`, `seller`) import and class checks to `sh/build_and_package.sh` and updated inventory/runtime directory trees with zero trading-logic or `lib/parms.ini` changes.

---

## `v0.1.46` — 2026-11-28
- **Refactor Step 7 — Streaming Engine (`multiStreamRSI.py`, `lib/multistream/engine/`):** Extracted the asynchronous market-data ingestion and minute-coordination layer into a new `lib/multistream/engine/` subpackage (reducing `multiStreamRSI.py` from 18,085 to 14,585 lines):
  - `engine/coordinator.py`: `MinuteCoordinator` (single event-loop bar aggregation, Wilder RSI/kinematics calculation, early-finalize & summary emission), reading live settings dynamically from `lib.multistream.config`, `time_utils`, and `indicators`.
  - `engine/providers.py`: `ProviderRouter` (Alpaca, Tastytrade DXLink #1/#2, Tradier, TwelveData, Yahoo Finance warmup/stream/recovery), `TradingviewProvider` (port-5000 Flask webhook receiver & option-chain collector trigger), `FatalProviderError`, `request_json()`, `sanitize_provider_event()`, and TradingView payload validators (`_normalize_tv_timeframe`, `_parse_tv_bar_start`, `_validate_tradingview_item`, `validate_tradingview_payload`), wired via `set_engine_runtime()`.
- **Build & Docs Sync (`sh/build_and_package.sh`, `README.md`, `docs/DEPLOYMENT_AND_OPERATIONS.md`, `release_files.txt`):** Added `lib.multistream.engine` (`coordinator` & `providers`) import and class checks to `sh/build_and_package.sh` and updated inventory/runtime directory trees with zero trading-logic or `lib/parms.ini` changes.

---

## `v0.1.45` — 2026-11-28
- **Refactor Step 6 — State Trackers (`multiStreamRSI.py`, `lib/multistream/trackers/`):** Extracted the state-tracking classes into a new `lib/multistream/trackers/` subpackage (reducing `multiStreamRSI.py` from 22,378 to 18,085 lines):
  - `trackers/history_tracker.py`: `OptionContractHistoryTracker` (open/closed option ledger, disk cache persistence, and startup Alpaca/Tastytrade backfill engine) and `_hist_minute_utc()`, reading live runtime settings dynamically from `lib.multistream.config` and `lib.multistream.time_utils`.
  - `trackers/market_trackers.py`: `DailyRsi30Tracker` (30-day daily RSI gate tracker) and `NasdaqMarketTracker` (QQQ previous-close direction gate tracker), wired to `make_logger` via `set_market_tracker_logger_factory()`.
- **Build & Docs Sync (`sh/build_and_package.sh`, `README.md`, `docs/DEPLOYMENT_AND_OPERATIONS.md`, `release_files.txt`):** Added `lib.multistream.trackers` (`history_tracker` & `market_trackers`) import and class checks to `sh/build_and_package.sh` and updated inventory/runtime directory trees with zero trading-logic or `lib/parms.ini` changes.

---

## `v0.1.44` — 2026-11-28
- **Refactor Step 5 — Broker Clients (`multiStreamRSI.py`, `lib/multistream/brokers/`):** Extracted broker client implementations and zero-fallback routing factories into a new `lib/multistream/brokers/` subpackage (reducing `multiStreamRSI.py` from 24,534 to 22,378 lines):
  - `brokers/tastytrade.py`: `TastytradeClient` (synchronous REST/DXLink client with strict Prod market-data / Sandbox-or-Prod transaction routing) and `get_pruned_option_chain_tastytrade()`.
  - `brokers/alpaca_factory.py`: `_build_tastytrade_quote_client()`, `diagnose_trading_client_config()`, `build_trading_client()`, `build_option_chain_client()`, `_extract_option_chain_error_message()`, `_looks_like_single_option_contract()`, `_maybe_parse_json_str()`, and `_unpack_pruned_option_chain_result()` (reading live routing/account/paper config dynamically via `lib.multistream.config` attributes).
- **Build & Docs Sync (`sh/build_and_package.sh`, `README.md`, `docs/DEPLOYMENT_AND_OPERATIONS.md`, `release_files.txt`):** Added `lib.multistream.brokers` (`tastytrade` & `alpaca_factory`) import and callable checks to `sh/build_and_package.sh` and updated inventory/runtime directory trees with zero trading-logic or `lib/parms.ini` changes.

---

## `v0.1.43` — 2026-11-28
- **Refactor Step 4 — Centralized Configuration (`multiStreamRSI.py`, `lib/multistream/config.py`):** Consolidated all ~140 environment/INI runtime defaults, path/binary resolution (`_is_compiled_binary`, `_get_app_base_dir`, `_resolve_log_root`, `resolve_parms_ini_path`), INI sanitization & tolerant parsers (`_sanitize_parms_for_json_ini`, `_parse_ini_text_tolerant`, `_ini_*`, `load_tradier_token`, `parse_provider_enabled`, provider priority helpers), `update_chart_capture_ini()`, dashboard INI readers, redacted parameter snapshots (`_build_redacted_ini_snapshot_payload`, `_persist_full_parms_snapshot`, `_load_parms_snapshot_by_id`, `_list_parms_snapshots`, `_capture_active_trade_parms_snapshot`), `_apply_ini_feature_settings()`, and `load_settings()` into `lib/multistream/config.py` (~3,320 lines, reducing `multiStreamRSI.py` from 27,367 to 24,533 lines). Added `register_config_mirror()` / `sync_config_mirrors()` so live settings mutations stay atomically synced across `multiStreamRSI` globals.
- **Build & Docs Sync (`sh/build_and_package.sh`, `README.md`, `docs/DEPLOYMENT_AND_OPERATIONS.md`, `release_files.txt`):** Added `lib.multistream.config` import and `load_settings` / `_apply_ini_feature_settings` assertions to `sh/build_and_package.sh` and updated inventory/runtime directory maps with zero trading-logic or `lib/parms.ini` changes.

---

## `v0.1.42` — 2026-11-28
- **Refactor Step 3 — Standalone Chart Renderer (`multiStreamRSI.py`, `lib/multistream/chart_renderer.py`):** Extracted the pure-Python anti-aliased PNG chart engine (`_FONT_5X7`, `_sanitize_ascii_text()`, `_PngCanvas`, `_fmt_price_val()`, `_fmt_signed()`, `_wrap_text_lines()`, `_safe_num()`, `_parse_bar_label_utc()`, and `render_kinematics_chart_png()`) into `lib/multistream/chart_renderer.py` (~1,620 lines, reducing `multiStreamRSI.py` from 28,927 to 27,367 lines) with dynamic attribute lookups on `lib.multistream.indicators` so live INI smoothing/RSI threshold reloads propagate automatically when `smooth_config` is omitted.
- **Build & Docs Sync (`sh/build_and_package.sh`, `README.md`, `docs/DEPLOYMENT_AND_OPERATIONS.md`, `release_files.txt`):** Added `lib.multistream.chart_renderer` import and `render_kinematics_chart_png` verification to `sh/build_and_package.sh` and updated inventory/runtime directory maps with zero trading-logic or `lib/parms.ini` changes.

---

## `v0.1.41` — 2026-11-28
- **Refactor Step 2 — Pure Leaf Utilities (`multiStreamRSI.py`, `lib/multistream/time_utils.py`, `lib/multistream/occ_utils.py`, `lib/multistream/indicators.py`):** Extracted zero-dependency leaf helpers out of `multiStreamRSI.py` into three standalone modules under `lib/multistream/`:
  - `time_utils.py`: `MARKET_TZ`, `UTC`, NYSE `MARKET_CALENDAR`, `session_bounds()`, `regular_session()`, `extended_bounds()`, `extended_session()`, `session_allowed()`, `next_session_minute()`, display timezone resolution/formatters (`TzFormatter`, `as_display_tz()`, `set_display_timezone()`), `_opt_parse_utc()`, and ET entry-window helpers (`_parse_et_clock_minutes()`, `_is_within_entry_window_et()`).
  - `occ_utils.py`: `OPTION_CONTRACT_SYMBOL_RE`, `_OCC_CONTRACT_RE`, `positive_price()`, `_opt_safe_float()`, `_parse_occ_contract()`, `_is_option_contract_symbol()`, `_is_valid_occ_symbol()`, `_to_tastytrade_occ()`, `_from_tastytrade_occ()`, `_to_dxlink_option_symbol()`, and `_three_fridays_away()`.
  - `indicators.py`: `Bar`, `MinuteCandidate`, `compute_wma()`, `compute_ema()`, `compute_hma()`, `compute_smoothed_series()`, `classify_rsi_zone()`, `rsi_signal()`, `compute_kinematic_forecast()`, `classify_kinematic_regime()`, and `SessionRSI` (with `set_default_logger_factory()` and `configure_indicator_defaults()` synced by `_apply_ini_feature_settings()`).
- **Build & Docs Sync (`sh/build_and_package.sh`, `README.md`, `docs/DEPLOYMENT_AND_OPERATIONS.md`, `release_files.txt`):** Added Step 2 module verification imports to `sh/build_and_package.sh` and updated inventory/runtime directory trees with zero trading-logic or `lib/parms.ini` changes.

---

## `v0.1.40` — 2026-11-28
- **Refactor Step 1 — Externalized Dashboard HTML Templates (`multiStreamRSI.py`, `lib/multistream/templates/`):** Moved the inline `LOGIN_HTML_TEMPLATE` (163 lines) and `DASHBOARD_HTML_TEMPLATE` (8,936 lines) strings out of `multiStreamRSI.py` into standalone files `lib/multistream/templates/login.html` and `lib/multistream/templates/dashboard.html`, loaded via `lib.multistream.templates.load_template()` with Nuitka/CWD path fallback and zero logic or UI changes (reducing `multiStreamRSI.py` from 38,797 to 29,700 lines).
- **Release Pipeline & Dual-Instance Sync (`vite.config.ts`, `sh/download_release.sh`, `sh/run_dual_instances.sh`):** Updated `vite.config.ts` to recursively serve `lib/**/*.py`, `lib/**/*.html`, and `sh/run_dual_instances.sh`; upgraded `sh/download_release.sh` to deploy nested `lib/**/*.py`, `lib/**/*.html`, and `sh/*.sh` with recursive `jboa:jboa` directory ownership and collision-free nested Downloads paths; updated `sh/run_dual_instances.sh` (`setup_instance2`) to recursively sync `lib/` Python modules and HTML templates into `/home/jboa/lib/`.

---

## `v0.1.39` — 2026-11-27
- **NASDAQ Daily `%` & Buy Gate vs. Previous Trading Day's Close (`multiStreamRSI.py`):** Updated `NasdaqMarketTracker` (`diff`, `diff_pct`, `is_positive`, and `evaluate_buy_gate()`) to compare live `nasdaq_symbol` (default `QQQ`) price against the **previous trading day's official close** (`prev_close`, matching brokers, Yahoo Finance, and TradingView) instead of today's 09:30 ET open. Added NYSE-calendar-aware `_get_prev_trading_day()` and multi-source `_fetch_prev_close_sync()` (consolidated `yfinance` daily close first on Alpaca IEX free tier to avoid thin IEX open/close skew; Alpaca `previous_daily_bar` / daily bars first on SIP, with Tastytrade fallback) and automatic retry if `prev_close` is temporarily unavailable.
- **Dashboard & Log Labels:** Updated header badge tooltips, `.nasdaq-panel-chip` titles, telemetry readout (`Prev Close $XXX.XX · Now $YYY.YY`), and `OPTION_BUY_SKIPPED` / `NASDAQ_PREV_CLOSE` logs to reflect `prev_close` and `prev_close_date`.

---

## `v0.1.38` — 2026-11-26
- **Dynamic Exit Rules Bar-by-Bar Replay in Find Best (`multiStreamRSI.py`, `GET /api/findbest`):** Added `_replay_dynamic_exit_rules_timeline()` to causally replay Peak-Ratcheting Trailing Stop, Breakeven Profit Lock, and Vol/Spread-Adaptive Soft Stop-Loss minute-by-minute across a contract's captured Find Best timeline and attach `dynamic_rules.replay` to `/api/findbest`.
- **Simulated Sell Price & Delta Readout (`Find Best` Modal):** Upgraded the Dynamic Exit Rules panel to display the exact **First Trigger Timestamp** (`+Xm after buy`, bar `N/M`), **Simulated Sell Price (`$X.XX`)**, **Simulated P/L (`%` and `$`)**, and **Dollar / Percentage-Point Delta vs. Actual Exit** (or Current Mark for open trades), and tagged the matching trigger bar with an amber **`DYN EXIT`** badge in the Captured Data Points table.

---

## `v0.1.37` — 2026-11-26
- **Expanded Analyze Day Optimizer to `[general]` & `[kinematics]` (`multiStreamRSI.py`):** Extended `_ANALYZE_DAY_PARM_META`, `_simulate_trade_with_parms()`, `_synthesize_optimal_day_parms()`, and trade snapshot capture/hydration to evaluate **`[general] nasdaq_must_be_positive`**, **`[general] rsi_30d_enabled` / `rsi_30d_min`**, and **`[kinematics] smooth_method` (`hma`/`ema`/`none`) / `smooth_period` (`5`–`21`)** alongside `[option_buyer]` and `[option_seller]` settings (21 tunable parameters across 4 INI sections).
- **Logged Entry Telemetry & Causal Kinematics Velocity Replay:** Extracted entry-time `nasdaq_market.is_positive` and `rsi_30d` from `logs/minute-summary-*.jsonl` (and trade records), precomputed strictly causal `compute_smoothed_series()` underlying velocity profiles per trade for `[kinematics]` smoothing sweeps, normalized inactive sub-parameters during parsimony pruning, and added `SKIPPED (NASDAQ)` / `SKIPPED (30D RSI)` badges plus `telemetry_coverage` counts in the Analyze Day UI.

---

## `v0.1.36` — 2026-11-26
- **Analyze Day Date Range Support (`multiStreamRSI.py`, `GET /api/analyze-day`):** Enhanced **Analyze Day** to accept a **`From` / `To` date range** (defaulting both dates to **today** when opened, without overriding today's default), plus one-click range presets (**`Today`**, **`Last 7d`**, **`Last 30d`**, **`All Trades`**) alongside single-day chips.
- **Range-Wide Trade Summary & Optimal `lib/parms.ini` Synthesis:** `analyze_day_trades()` and `GET /api/analyze-day?from=YYYY-MM-DD&to=YYYY-MM-DD` (backward-compatible with `?date=YYYY-MM-DD`) now evaluate all fully executed closed trades opened and closed within the chosen US/Eastern range (including multi-day/overnight holds), render a per-day P/L summary (`daily_breakdown`) when spanning multiple days, and synthesize the single changed-only `lib/parms.ini` update set that maximizes overall combined profit for the entire date range.

---

## `v0.1.35` — 2026-11-26
- **Fixed Startup `NameError` (`multiStreamRSI.py`):** Added missing `from typing import Any, Dict, List, Optional, Tuple` import at top level to resolve `NameError: name 'Optional' is not defined` (and `Dict`) on module load.

---

## `v0.1.34` — 2026-11-26
- **Redacted Full-`lib/parms.ini` Snapshot Store (`logs/parms_snapshots/`):** Added content-addressed, secret-redacted full configuration snapshotting (`_is_secret_ini_key`, `_persist_full_parms_snapshot`, `_load_parms_snapshot_by_id`, `_list_parms_snapshots`). On startup/reload and trade execution, the engine atomically writes deduplicated `logs/parms_snapshots/parms_<hash12>.json` and human-readable `logs/parms_snapshots/parms_<hash12>.ini` files with all API keys, secrets, tokens, passwords, and credential fields replaced by `<REDACTED>`.
- **Per-Trade Snapshot Attribution & API:** Attached `parms_snapshot_id` (and `parms_snapshot_buy_id`) to open/closed contract records and buy/sell events, hydrated snapshots in **Find Best** and **Analyze Day** (displaying `#<hash8>` provenance badges in both modals), and mounted authenticated read-only `GET /api/parms-snapshot` (list or fetch by `?id=<hash12>`).

---

## `v0.1.33` — 2026-11-26
- **Recorded Per-Trade `lib/parms.ini` Snapshots (`multiStreamRSI.py`):** Added `_capture_active_trade_parms_snapshot()` and persisted active trading settings onto every option buy/sell record (`parms_snapshot` / `parms_snapshot_buy` in `OptionContractHistoryTracker` state and buy/sell events) so future **Find Best** and **Analyze Day** analyses compare against the exact settings active at execution time instead of guessing from current `lib/parms.ini`.
- **Transparent Historical Parms Provenance Badges (`Find Best` & `Analyze Day`):** Both modals now explicitly distinguish trades with recorded execution-time snapshots (`Parms: Recorded @ Trade`) from legacy pre-`v0.1.33` trades where historical settings were not recorded (`Parms: Current parms.ini (legacy trade)`).
- **Fixed Analyze Day `+$0.00` False-Change Bug & Expanded Optimizer Search:** Enforced a strict improvement floor (`synthesized_pnl > max(actual_combined_pnl, baseline_replay_pnl)`) so **Analyze Day** never suggests `lib/parms.ini` changes unless they strictly beat Actual Combined P/L, and expanded the search grid (finer trailing-stop activation/drawdown steps, observed peak anchors, pure-trailing seeds with profit-target off, and `rsi_high` up to `95`) to surface real profit-maximizing rule combinations.

---

## `v0.1.32` — 2026-11-26
- **Added Top-Level `Analyze Day` Portfolio Optimizer (`multiStreamRSI.py`, `lib/parms.ini`):** Added `[dashboard] analyze_day = false` (alias `analyze_day_enabled`, env `ANALYZE_DAY_ENABLED`) gating a new **`Analyze Day`** button next to `Docs` in the dashboard header and `GET /api/analyze-day?date=YYYY-MM-DD`.
- **Same-Day Round-Trip Synthesis Using Find Best Logic:** Prompts for a trading date (no time), analyzes all trades both opened and closed on that US/Eastern date via `analyze_findbest_contract()`, runs multi-start portfolio optimization + parsimony pruning across `OptionSeller` 4-tier exits & entry spread filters, displays **only changed `lib/parms.ini` settings** with a copyable INI diff, and compares **Actual Combined P/L vs. Synthesized P/L** per day and per contract.

---

## `v0.1.31` — 2026-11-26
- **Fixed Off-Hours Flat-Line & History Eviction Defect in `OptionContractHistoryTracker` (`multiStreamRSI.py`):** Restricted 1-minute option contract chart history points strictly to US Regular Trading Hours (`09:30–16:00 ET` on NYSE trading days via `regular_session()`) across `record_positions_snapshot()`, `_fill_minute_gaps()`, `_build_pre_entry_history()`, `_load_persisted_state()`, and persisted/log price replay. Prevents 24/7 overnight, weekend, and holiday polls from generating flat bars and evicting real post-entry intraday bars (while keeping live position KPIs continuously updated).
- **Consolidated `history_max_bars = 2400` Under `[general]` (`multiStreamRSI.py`, `lib/parms.ini`):** Unified `[kinematics] history_max_bars` and `[option_trading] history_max_bars` into a single `[general] history_max_bars` key (with backwards-compatible fallback and `CONFIG_COMPAT` logging for legacy locations), exposed `history_max_bars` at the top level of `/cli/status`, and synced documentation.

---

## `v0.1.30` — 2026-11-26
- **Folded `[option_history]` into `[option_trading]` (`multiStreamRSI.py`, `lib/parms.ini`):** Moved `history_max_bars = 2400`, `pre_entry_lookback_minutes = 390`, and `position_poll_seconds = 15` under `[option_trading]` and removed the standalone `[option_history]` section from `lib/parms.ini`.
- **Backwards-Compatible Loader & Status Visibility:** `_apply_ini_feature_settings()` reads the three keys from `[option_trading]` first and falls back to legacy `[option_history]` (logging a `CONFIG_COMPAT` warning) if an older local INI still defines them. Exposed `history_max_bars`, `pre_entry_lookback_minutes`, and `position_poll_seconds` under `option_trading` in `/cli/status` and synced documentation.

---

## `v0.1.29` — 2026-11-26
- **Consolidated `options_only` & `peak_profit_calls_only` Under `[general] options_only = true` (`multiStreamRSI.py`, `lib/parms.ini`):** Removed `[option_seller] options_only` and `[option_seller] peak_profit_calls_only`, introducing a single global `[general] options_only` setting (default `true`, env `OPTIONS_ONLY`, with backwards-compatible fallback for legacy `[option_seller] options_only`).
- **Major Gate Across Buying & Selling:** Enforced `OPTIONS_ONLY` as a major gate in `OptionBuyer.evaluate_and_buy()` (rejecting non-OCC candidates with `options_only_non_option_contract`) and `OptionSeller.evaluate_and_sell()` (skipping non-option holdings with `options_only_equity_ignored` and switching Tier 1 profit target / Tier 3 trailing stop `peak_eligible` from `peak_profit_calls_only` to `(not OPTIONS_ONLY) or is_option`). Exposed `"options_only"` in `/cli/status` and synced all documentation.

---

## `v0.1.28` — 2026-11-26
- **Restrict Option Seller to Option Contracts Only (`lib/parms.ini`):** Updated `[option_seller] options_only` from `false` to `true` in `lib/parms.ini` (and synced the sample configuration in `docs/CONFIGURATION_AND_API_REFERENCE.md`) so `OptionSeller` ignores equity/stock holdings and evaluates only OCC option contracts.

---

## `v0.1.27` — 2026-11-26
- **Fixed Startup `TypeError` in `_apply_ini_feature_settings()` (`multiStreamRSI.py`):** Added optional `minimum=None` support to `_ini_float()` (matching `_ini_int()`) and removed the redundant `minimum=0.0` keyword argument on `[option_seller] dynamic_breakeven_activation_pct` so `load_settings()` initializes cleanly at startup without crashing.

---

## `v0.1.26` — 2026-11-26
- **Automated `parms.ini` Backup & Merge in `sh/getLatest.sh`:** Enhanced `sh/getLatest.sh` to check for `parms.ini` on Windows Downloads, stage files in a timestamped `/tmp/jboa_deploy.<YYYYMMDD_HHMMSS>` directory (`0700`, auto-removed on exit), back up each instance's `parms.ini` to `parms.ini.<timestamp>` (`/home/billt/jboa-1/src/lib` and `/home/jboa/lib`), merge master comments/new keys with existing local values/custom keys into `parms.ini.combined`, and overlay each instance's `parms.ini` while preserving permissions and `jboa:jboa` ownership.
- **Configuration Update (`lib/parms.ini`):** Updated `[kinematics] rsi_session` from `extended` to `regular` in `lib/parms.ini` (and synced the sample config in `docs/CONFIGURATION_AND_API_REFERENCE.md` and script catalog in `docs/DEPLOYMENT_AND_OPERATIONS.md`).

---

## `v0.1.25` — 2026-11-25
- **Open-Contract `Find Best` Support (`[dashboard] findbest = true`):** Enabled the **`Find Best`** button on the **Option Buyer (Open Contracts)** drilldown tab (in addition to closed contracts), strictly gated by `[dashboard] findbest = true`. `GET /api/findbest?is_open=1` now evaluates open contracts from `purchased_at_utc` through live `now_utc` using `logs/optionchains/*.json` snapshots + 1-minute tracked contract history, displaying `OPEN POSITION (LIVE)`, `Current Mark` comparisons, and live `parms.ini` replay metrics.
- **Peak-Ratcheting Trailing Stops & Volatility/Spread-Adaptive Dynamic Exit Rules (`[option_seller] dynamic_rules_mode`):** Added 5 new `[option_seller]` configuration parameters (`dynamic_rules_mode = off | view_only | view_and_act`, `dynamic_ratchet_tiers = 5:4.0,10:3.0,20:2.0`, `dynamic_breakeven_activation_pct = 8.0`, `dynamic_vol_adapt_enabled = true`, `dynamic_min_samples = 3`) powered by `_evaluate_dynamic_contract_rules()`. In **`view_only`** (shadow) mode, live sell execution remains 100% unchanged while `OptionSeller` computes dynamic thresholds every minute, logs `OPTION_SELL_DYNAMIC_SHADOW`, and exposes full telemetry via `/cli/status` and `/api/findbest`. In **`view_and_act`** mode, per-contract dynamic thresholds actively override Tier 3 trailing stop, dynamic `+0.5%` breakeven lock, and Tier 4b soft stop-loss (while still honoring `min_hold_minutes`, `stop_loss_hard_pct`, velocity/kinematics gates, cooldown, and `dry_run`).
- **Full Dashboard UI Visibility for Dynamic Exit Rules:** Added a live **Dynamic Exit Rules** telemetry block (`OFF` / `VIEW-ONLY` / `VIEW & ACT` badge + clickable per-contract status cards) to the Option Seller dashboard panel, an inline **Dynamic Exit Rules** strip on open contracts in `optionDrilldownModal`, and a dedicated **Dynamic Exit Rules — Peak-Ratcheting & Vol/Spread-Adaptive** panel with visual Peak-Ratchet Tier Ladder and shadow/active verdict inside `findBestModal`. Also added `docs/OPTION_BUYER_GUIDE.md` and `docs/OPTION_SELLER_AND_STOP_LOSS_GUIDE.md` to the in-app **Docs** modal catalog order.

---

## `v0.1.24` — 2026-11-25
- **Fixed Engine Freeze (`Next Minute: 0s` / Data Collection Halted) Caused by `NasdaqMarketTracker` Lock Deadlock (`multiStreamRSI.py`):** Resolved a deterministic self-deadlock in `NasdaqMarketTracker.refresh_sync()` where a same-minute cache hit called `self.get_status()` while already holding non-reentrant `self._lock`, permanently wedging `self._lock` and freezing `MinuteCoordinator.finalize_due()` (as well as `/cli/status` and `/api/kinematics`) on the very next minute. Replaced the nested call with `self._build_status_locked()`, upgraded `NasdaqMarketTracker._lock` and `DailyRsi30Tracker._lock` to `threading.RLock()`, and bounded `refresh_for_minute()` with a 25s `asyncio.wait_for` timeout plus 15s `yfinance` timeouts.
- **Event-Loop & Coordinator Resilience:** Offloaded `OptionSeller.evaluate_and_sell()`'s `option_history.record_positions_snapshot()` call (which performs disk cache writes and closed-order reconciliation HTTP calls) onto `asyncio.to_thread()` with a 20s timeout, wrapped `MinuteCoordinator.run()`'s `finalize_due()` loop in defensive `try/except` logging, and fixed `NasdaqMarketTracker._fetch_minute_price_sync()` to read `TastytradeClient.get_quote()` `SimpleNamespace` fields (`last_price`/`mark_price`/`mid_price`/`ask_price`/`bid_price`).

---

## `v0.1.23` — 2026-11-25
- **Fixed Constantly Spinning Dashboard Refresh Icon (`multiStreamRSI.py`):** Restricted `#refreshIcon` `animate-spin` solely to manual clicks on **Refresh Now** (`fetchAllData(true)`) instead of spinning on every 2.5s background poll, and added `_fetchWithTimeout()` (`AbortController` timeouts of 12s–20s) to `fetchAllData()` and `fetchMinuteSummaries()` so a stalled request can never leave `_fetchAllInFlight` or the spinner wedged indefinitely.

---

## `v0.1.22` — 2026-11-25
- **Fixed `browserTzName is not defined` in `Buy / Sell Log Details` Modal (`multiStreamRSI.py`):** Added `const { tzName: browserTzName, tzAbbr: browserTzAbbr } = _getBrowserTzInfo();` inside `renderOptionLogDetailsPanel()` so the trade-scoped BUY/SELL `±3` log details table renders cleanly in the browser's local timezone.

---

## `v0.1.21` — 2026-11-25
- **Dashboard Auth Session Stability & Multi-Tab `401` Fix (`multiStreamRSI.py`):** Removed `resp.delete_cookie(...)` from `401` `/api/*` and `/cli/*` responses (and `302` `/login` redirects) in `_enforce_dashboard_auth()` so stale background tabs or concurrent in-flight polls after a restart can no longer wipe a freshly issued valid session cookie. Explicit `/auth/logout` continues to revoke sessions server-side and clear the cookie.
- **Frontend Telemetry Polling Guards & Clean Redirects:** Added `_stopPollingTimers()`, explicit `credentials: 'same-origin'` default in the `window.fetch` wrapper, in-flight serialization guards (`_fetchAllInFlight`, `_fetchSummariesInFlight`), and strict `r.ok` / `status === 'ok'` checks in `fetchAllData()` and `fetchMinuteSummaries()` so unauthenticated `401` responses stop polling immediately instead of flooding the server or leaving the UI stuck on `"Connecting to engine telemetry stream..."`.
- **Benign Client-Disconnect TLS/Socket Log Suppression:** Added `_is_benign_disconnect_error()` filtering in `AdaptiveSSLThreadedWSGIServer` and `BoundedRequestHandler` (plus raised per-connection timeout from `2.0s` to `5.0s`) to cleanly ignore harmless browser navigation disconnects (`BrokenPipeError`, `ConnectionResetError`, `ssl.SSLError: UNEXPECTED_EOF_WHILE_READING`).
- **`NasdaqMarketTracker` (`QQQ`) & `DailyRsi30Tracker` Resilience:** Added `None`-safe `session_bounds(day)` guards across `NasdaqMarketTracker` (preventing holiday/weekend `TypeError`), added Alpaca `SIP -> IEX` feed fallback, `StockSnapshotRequest` fallback, wider 15-minute bar lookback, `api_key`/`secret_key`/env credential fallbacks, `samples_today`/`status`/`log_file` status fields (fixing `0m` counter display), root `jboa.log` startup/open logging, and concurrent startup execution of `daily_rsi30_tracker.seed_all()` alongside RSI warmup.

---

## `v0.1.20` — 2026-11-25
- **30-Day RSI Always Collected, Logged & Displayed (`multiStreamRSI.py`):** Matched the `NASDAQ` monitor pattern so `DailyRsi30Tracker` always seeds daily 30-period Wilder RSI baselines at startup, calculates live `rsi_30d` on every 1-minute bar, persists `rsi_30d` across provider/minute/buyer/seller logs, and always displays `30D RSI` in all dashboard panels and modals. `[general] rsi_30d_enabled = true` now strictly controls whether the `OptionBuyer` buy gate (`rsi_30d > rsi_30d_min`) is enforced (badge switches between `30D RSI MONITOR` and `30D RSI GATE > <min>`).
- **Live `QQQ` Price & Intraday `%` Chips on All Panel Headers:** Added live `.nasdaq-panel-chip` badges showing the latest collected `nasdaq_symbol` (default `QQQ`) price and up/down `%` vs. the 09:30 ET open (`QQQ $XXX.XX ▲ +X.XX%` / `▼ -X.XX%`) to the headers of all dashboard panels and modals alongside the top navbar readout.
- **Option Buyer / Option Seller `Buy/Sell Log Details` Button & Trade-Scoped Modal (`GET /api/option-log-details`, `#optionLogDetailsModal`):** Renamed `#btnOptDrilldownBuySellLog` to **`Buy/Sell Log Details`** (always visible, not `parms.ini`-controlled). Clicking it opens `#optionLogDetailsModal` in the same table format as `optionLogsModal`, showing the triggering **BUY** log entry plus **3 entries prior and 3 entries after** (`-3..+3`) and the triggering **SELL** log entry plus **3 entries prior and 3 entries after** (or an open-position note if not yet closed). Included a **`Buy/Sell Log`** button in the modal header (`openOptionLogsFromDetailsModal()`) that preserves the previous jump-to-buy-time full log behavior.
- **Config & Docs Updated:** Updated `lib/parms.ini`, `docs/CONFIGURATION_AND_API_REFERENCE.md`, and `docs/FRONTEND_DASHBOARD.md`.

---

## `v0.1.19` — 2026-11-25
- **Strict `false` Defaults for `[dashboard] strike_analyzer_enabled` and `findbest` (`multiStreamRSI.py`):** Hardened `_ini_bool()` and `FINDBEST_ENABLED` resolution so blank or omitted INI entries and blank/unset environment variables strictly default to `false` without raising parse errors.
- **NASDAQ Must Be Positive Tracker & Buy Gate (`[general] nasdaq_must_be_positive`, `nasdaq_symbol`):** Added `NasdaqMarketTracker` (`logs/nasdaq/<SYMBOL>-<RUN_ID>.log`, default `nasdaq_symbol = QQQ`, `nasdaq_must_be_positive = false`, env fallbacks `NASDAQ_MUST_BE_POSITIVE` / `NASDAQ_SYMBOL`). Always collects the 09:30 ET RTH open and every 1-minute price during RTH regardless of the gate toggle, persists snapshots into `minute-summary-*.jsonl`, and displays live `QQQ` open/current/diff status in the dashboard header & telemetry card. When `nasdaq_must_be_positive = true`, `OptionBuyer.evaluate_and_buy()` requires `(current_price - open_price) > 0` before buying and explicitly logs rejections (`OPTION_BUY_ANALYSIS decision=REJECTED reason=nasdaq_down(...)` and `OPTION_BUY_SKIPPED reason=nasdaq_down`).
- **30-Day Daily RSI Calculation, Persistence, UI Display & Buy Gate (`[general] rsi_30d_enabled`, `rsi_30d_min`):** Added `DailyRsi30Tracker` (`rsi_30d_enabled = false`, `rsi_30d_min = 30.0`, env fallbacks `RSI_30D_ENABLED` / `RSI_30D_MIN`). When enabled, seeds 30-day daily Wilder RSI baselines (Alpaca daily bars with `yfinance` fallback), updates live provisional `rsi_30d` alongside every 1-minute RSI calculation, persists `rsi_30d` in provider symbol logs, `minute-summary-*.jsonl`, and `option_buyer`/`option_seller` analysis logs, renders `30D RSI` across all dashboard panels (header, watchlist table, quadrant matrix, symbol deep-dive, crossover chart HUD, provider comparison, minute summaries, Buy/Sell Logs modal, Find Best modal, Strike Analyzer modal), and gates buys on strictly `rsi_30d > rsi_30d_min` with explicit rejection logging (`rsi_30d_below_min` / `rsi_30d_unavailable`).
- **Config & Docs Updated:** Added all 4 `[general]` parameters to `lib/parms.ini` and updated `docs/CONFIGURATION_AND_API_REFERENCE.md` and `docs/FRONTEND_DASHBOARD.md`.

---

## `v0.1.18` — 2026-11-24
- **Per-Minute Open-Position Option Capture Mode (`[option_seller] open_position_capture_mode`, `multiStreamRSI.py`):** Added a single opt-in configuration setting (`open_position_capture_mode = none | contract_quote | full_chain`, env fallback `OPTION_SELL_OPEN_POSITION_CAPTURE_MODE`, default `none` preserving existing behavior).
  - **`contract_quote` (Approach 1):** Runs one batched live quote + Greeks snapshot per finalized minute for all open OCC contracts (Alpaca `v1beta1/options/snapshots?symbols=...` or Tastytrade `get_quotes_batch` + optional `get_option_greeks_batch`), enriching each contract's 1-minute `OptionContractHistoryTracker` bar with `bid`, `ask`, `mid`, `spread_pct`, `delta`, `gamma`, `theta`, `vega`, `iv`, `volume`, and `open_interest` (preserved across subsequent `live_poll` upserts).
  - **`full_chain` (Approach 2):** Captures and persists a full pruned `logs/optionchains/optionchain-OPTION_SELLER-<PROV>-<UND>-HOLD_1M-*.json` snapshot every finalized minute for each unique `(underlying, right, expiry)` held in an open option position (serialized with `OPTION_CHAIN_PACING_SECONDS` pacing so order evaluation is never blocked and Strike Analyzer BUY counts remain unaffected).
- **Find Best Executable-Bid & Hold-Chain Integration:** Updated `_parse_optionchain_file_meta()` to recognize `HOLD_1M` snapshots (`signal="HOLD"`, `trigger="hold_1m"`) and updated `analyze_findbest_contract()` so 1m history bars enriched by `contract_quote` automatically price exits using executable `bid` (falling back to `mid` then `price`) while surfacing spread and Greeks metrics.
- **Reference `lib/parms.ini` & Docs Updated:** Added `open_position_capture_mode = none` to `lib/parms.ini` and `docs/CONFIGURATION_AND_API_REFERENCE.md`.

---

## `v0.1.17` — 2026-11-24
- **New `findbest` Option Seller Analyzer (`[dashboard] findbest = true`, `multiStreamRSI.py`):** Added `[dashboard] findbest` (alias `findbest_enabled`, env `FINDBEST_ENABLED`, default `false`) to reveal a **`Find Best`** button (`#btnOptDrilldownFindBest`) on the **Option Seller (Closed Contracts)** panel header and enable `GET /api/findbest`.
- **Buy→Sell Option Chain & `parms.ini` Tuning Analytics (`analyze_findbest_contract()`, `#findBestModal`):** Scans all captured `logs/optionchains/*.json` snapshots and 1-minute contract valuation points between the selected contract's buy and sell timestamps (`Combined`, `Option Chains Only`, and `1m Contract History` views; browser-local timestamps). Summarizes total data points, the exact most-profitable (peak/MFE) timestamp and P/L, profitable point count & overall average (`%`/`$`), losing point count & overall average (`%`/`$`) + worst MAE, exit capture efficiency & profit left on table, a Fixed Profit Target ladder (`profit_target_pct`), a Trailing Stop replay grid (`trailing_activation_pct` / `trailing_drawdown_pct` with & without `v < 0`), Tier 2 RSI / Tier 4 stop-loss & `min_hold_minutes` grace diagnostics, option-chain spread/Greeks liquidity stats, and deterministic `lib/parms.ini` tuning takeaways.
- **Docs Updated:** Documented `[dashboard] findbest`, `GET /api/findbest`, and `findBestModal` in `docs/CONFIGURATION_AND_API_REFERENCE.md` and `docs/FRONTEND_DASHBOARD.md`.

---

## `v0.1.16` — 2026-11-24
- **Option Buyer & Option Seller `Buy/Sell Log` Jump to Buy Time (`multiStreamRSI.py`):** Clicking **`Buy/Sell Log`** (`#btnOptDrilldownBuySellLog` / `openOptionLogsFromDrilldown()`) on either the Option Buyer or Option Seller panel now jumps straight to the selected contract's buy time (`purchased_at_utc`), auto-populating the Start/Stop filters to a `±5 min` window in the browser's local timezone, resetting stream/decision pills to `All`, highlighting the closest buy-time log row (`BUY TIME`), and scrolling it into the center of the log table. Opening `Buy/Sell Log` from the main dashboard clears drilldown-set time bounds automatically so live logs display cleanly.
- **Docs Updated:** Updated `docs/FRONTEND_DASHBOARD.md` (Section 4.2).

---

## `v0.1.15` — 2026-11-24
- **Buy/Sell Decision Logs Start & Stop Date/Time Filters (`multiStreamRSI.py`):** Added browser-timezone-aware **Start** (`#optLogStartInput`) and **Stop** (`#optLogStopInput`) `datetime-local` inputs, browser timezone badge (`#optLogsTzBadge`), and `Clear` button to the Buy / Sell Decision & Execution Logs toolbar; supports entering Start only, Stop only, or both, keeps pickers mounted across 2.5s polls, and formats the `Time` column in the browser's local timezone.
- **Server-Side Time-Window Filtering (`/api/option-logs`):** Exposed `timestamp_epoch_ms` on parsed log records and added `start_ms` / `stop_ms` (plus `start` / `stop` ISO fallback) filtering inside `read_option_analysis_logs()` before applying per-stream caps so full historical windows and pill counts remain accurate across any browser vs. server timezone difference.
- **Docs Updated:** Updated `docs/FRONTEND_DASHBOARD.md` (Section 4.3) and `docs/CONFIGURATION_AND_API_REFERENCE.md` (`/api/option-logs`).

---

## `v0.1.14` — 2026-11-24
- **Option Buyer & Option Seller `Buy/Sell Log` Button (`multiStreamRSI.py`):** Added `#btnOptDrilldownBuySellLog` (`Buy/Sell Log`) directly beside `Sync Broker History` in the shared Option Buyer / Option Seller drilldown modal header (`openOptionLogsFromDrilldown()`), opening `#optionLogsModal` layered on top (`z-[60]`, with clean single-modal `Escape` close) and pre-filtered to the currently selected contract's underlying symbol.
- **Docs Updated:** Documented the new Option Buyer / Option Seller `Buy/Sell Log` button in `docs/FRONTEND_DASHBOARD.md` (Sections 4.2 and 4.3).

---

## `v0.1.13` — 2026-11-24
- **Option Seller `kind=take_profit` Profit Guard (`multiStreamRSI.py`):** Added `[option_seller] take_profit_require_profit` (default `true`, env `OPTION_SELL_TAKE_PROFIT_REQUIRE_PROFIT`) and `take_profit_min_pnl_pct` (default `0.0`, env `OPTION_SELL_TAKE_PROFIT_MIN_PNL_PCT`) to Tier 2 (`kind=take_profit`, Overbought RSI + Bearish Kinematics) in `OptionSeller.evaluate_and_sell()`. Tier 2 now refuses to sell at a loss or breakeven (failing closed if `pnl_pct` is unavailable, logging `take_profit_no_profit` / `take_profit_pnl_unavailable`) and falls through cleanly to Tier 3 (Trailing Stop) and Tier 4 (Stop Loss).
- **Preserve Horizontal & Vertical Scroll Across Live Dashboard Polling:** Refactored `renderOptionLogsPanel()` so `#optLogsScrollContainer` and `#optLogSearchInput` remain mounted in-place across 2.5s polls (updating `#optLogsTableBody` only on diff and preserving both `scrollLeft` and `scrollTop`), and added horizontal + vertical scroll preservation with DOM diff-skipping to the Instruments Table, Provider Comparison Table, Minute Summaries feed, and `optionDrilldownModal`.
- **Docs Updated:** Updated `docs/CONFIGURATION_AND_API_REFERENCE.md`, `docs/TRADING_ALGORITHMS_AND_RISK.md`, and `docs/FRONTEND_DASHBOARD.md`.

---

## `v0.1.12` — 2026-11-22
- **Defensive INI Parsing (`_parse_ini_text_tolerant()`):** Hardened `multiStreamRSI.py` (`load_settings()` and INI helper readers) and `findthewinners.py` so duplicate keys/sections in `lib/parms.ini` (such as a repeated `[kinematics] summary_delay_seconds`) log a `CONFIG_INI_DUPLICATE_IGNORED` warning and use the last definition (`strict=False`) instead of crashing startup with `configparser.DuplicateOptionError`.
- **Docs Updated:** Added `CONFIG_INI_DUPLICATE_IGNORED` troubleshooting guidance to `docs/CONFIGURATION_AND_API_REFERENCE.md`.

---

## `v0.1.11` — 2026-11-22
- **Configurable Finalization Delay (`[kinematics] summary_delay_seconds`):** Exposed `SUMMARY_DELAY_SECONDS` (default `45.0`s, range `0`–`3600`s) in `lib/parms.ini` under `[kinematics]` (with `[general]` and env fallbacks) and fixed `MinuteCoordinator.__init__()` to read the runtime INI-loaded value rather than the import-time default.
- **Optional Early Finalization (`early_finalize_on_complete`):** Added `[kinematics] early_finalize_on_complete` (default `false`) and `early_finalize_min_delay_seconds` (default `2.0`s) in `MinuteCoordinator._can_finalize_early()`, allowing streaming feeds (Alpaca / Tastytrade DXLink) to finalize in ~2–3 seconds once every connected provider reports every configured symbol while preserving `summary_delay_seconds` as a safety deadline.
- **Telemetry & Docs Updated:** Added `finalized_early` to `MINUTE_SUMMARY` JSONL records, exposed early-finalization metrics (`summary_delay_seconds`, `early_finalize_on_complete`, `early_finalized_count`, `last_finalize_latency_seconds`) in `/cli/status`, and updated `README.md`, `docs/CONFIGURATION_AND_API_REFERENCE.md`, and `docs/TRADING_ALGORITHMS_AND_RISK.md`.

---

## `v0.1.10` — 2026-11-22
- **Broker-Agnostic Task & Class Rename (`multiStreamRSI.py`):** Renamed `AlpacaPositionMonitor` → `PositionMonitor`, `AlpacaOptionBuyer` → `OptionBuyer`, and `AlpacaOptionSeller` → `OptionSeller` (plus asyncio task names `POSITION_MONITOR`, `OPTION_BUYER`, `OPTION_SELLER`) to accurately reflect shared Alpaca and Tastytrade execution via `build_trading_client()`.
- **Backwards-Compatible Aliases:** Retained module-level aliases (`AlpacaPositionMonitor`, `AlpacaOptionBuyer`, `AlpacaOptionSeller`) so any external script importing the legacy names continues to work without changes.
- **Docs & Architecture Diagram Updated:** Updated `README.md` (including the Mermaid architecture diagram) and `docs/TRADING_ALGORITHMS_AND_RISK.md`, `docs/DEPLOYMENT_AND_OPERATIONS.md`, and `docs/CONFIGURATION_AND_API_REFERENCE.md`.

---

## `v0.1.9` — 2026-11-22
- **Interactive Mermaid Diagram Pan & Zoom (`docsModal`):** Added `_attachMermaidPanZoom()` in `multiStreamRSI.py` with click-and-drag panning, cursor-centered mouse-wheel zoom (`12%`–`800%`), double-click zoom-in/reset, and two-finger touch pinch-to-zoom over crisp natural-scale Mermaid SVGs (`useMaxWidth: false`).
- **Per-Diagram Zoom Toolbar & Fullscreen Expand:** Added **`-`**, live **`%`** zoom indicator, **`+`**, **`1:1`** (100% readable font size), **`Fit`**, and **`Expand` / `Collapse`** fullscreen overlay controls (with `+`/`-`/`0`/`1`/`Esc` shortcuts while expanded) alongside the existing **`Source` / `Diagram`** toggle.
- **Docs Updated:** Documented Mermaid pan, zoom, and fullscreen controls in `docs/FRONTEND_DASHBOARD.md` (Section 4.5).

---

## `v0.1.8` — 2026-11-22
- **Standardized Changelog Location (`docs/CHANGELOG.md`):** Moved `permanentchangelog.md` into `docs/CHANGELOG.md` to match the uppercase `docs/*.md` documentation suite convention.
- **UI & Catalog Alignment (`multiStreamRSI.py`):** Pointed `#appVersionBadge` (`openDocsModal('docs/CHANGELOG.md')`) and `_DOCS_PREFERRED_ORDER` to `docs/CHANGELOG.md`, removed the root-level special case from `_resolve_docs_catalog()`, and simplified `sh/run_dual_instances.sh` so `docs/*.md` sync covers it automatically.
- **Documentation & Guardrails Updated:** Updated `AGENTS.md` Rule 8, `README.md`, and all `docs/*.md` navigation links to reference `docs/CHANGELOG.md`.

---

## `v0.1.7` — 2026-11-22
- **Permanent Changelog & UI Docs Integration:** Created `permanentchangelog.md` at the repository root and allowlisted it in `multiStreamRSI.py :: _resolve_docs_catalog()` and `_DOCS_PREFERRED_ORDER` so it appears directly in the Port `5001`/`6001` dashboard **Docs** modal (`GET /api/docs`).
- **Clickable Header Version Badge:** Wired the dashboard header version badge (`#appVersionBadge`, `v__APP_VERSION__`) to open `permanentchangelog.md` inside `docsModal` on click (`openDocsModal('permanentchangelog.md')`).
- **Cross-Doc & Dual-Instance Sync:** Linked `permanentchangelog.md` across `README.md` and all `docs/*.md` navigation headers, and updated `sh/run_dual_instances.sh` (`setup_instance2`) to sync `README.md`, `permanentchangelog.md`, and `docs/*.md` into Instance 2 (`/home/jboa`).

---

## `v0.1.6` — 2026-11-22
- **Built-In Dark-Theme Mermaid SVG Rendering (`docsModal`):** Updated `renderSafeMarkdown()` and added lazy-loaded `mermaid.js` v11 (`_ensureMermaidLoaded()`, `renderDocsMermaidDiagrams()`) with `securityLevel: 'strict'` and dark-slate/cyan theme variables so fenced ```` ```mermaid ```` blocks render automatically as responsive inline SVGs inside the dashboard Docs viewer.
- **Offline & Error Fallback + Source Toggle:** Added a 6-second CDN timeout across jsDelivr and unpkg so offline browsers or malformed diagrams automatically keep the escaped raw Mermaid code block visible (`offline — raw source` / `render fallback — raw source`), and added a per-diagram **`Source` / `Diagram`** toggle button.
- **Docs Updated:** Documented Mermaid rendering and offline fallback behavior in `docs/FRONTEND_DASHBOARD.md` (Section 4.5).

---

## `v0.1.5` — 2026-11-22
- **Configurable Zero-Hindsight Ex-Ante Contract Selection:** Added `_assign_chain_otm_ranks()`, `_compute_max_single_contract_budget()`, and `_select_ex_ante_option_contract()` over the already-cached pruned `chain_snapshot` (zero extra API calls), controlled by `[option_buyer] contract_selection_mode` (`plus2_otm` default, `atm`, `itm1`, `itm2`, `otm1`, `atm_itm_low_spread`, `delta_mid`, `delta_itm_low_spread`, `composite_score`), delta bounds/target (`contract_target_delta`, `contract_delta_min`, `contract_delta_max`), liquidity floors (`contract_min_open_interest`, `contract_min_volume`), and automatic outward `contract_budget_stepdown`.
- **Forecast-Independent Entry Mode & ET Clock Window:** Added `[option_buyer] entry_mode` (`kinematics_forecast` default, or `rsi_ex_ante` which qualifies on oversold RSI / bounce lookback without requiring 1-minute Taylor `forecast_direction` or `projected_delta > 0`, while still blocking falling knives and accelerating drops) plus optional US/Eastern time bounds (`entry_window_start_et`, `entry_window_end_et`).
- **Telemetry & Zero-Regression Defaults:** Exposed all new `[option_buyer]` settings in `FEATURE_CONFIG`, `OPTION_BUYER_START`, and `/cli/status` (`option_buyer_report`); defaults remain 100% identical to prior `+2 OTM` and `kinematics_forecast` behavior. Updated `docs/CONFIGURATION_AND_API_REFERENCE.md`, `docs/TRADING_ALGORITHMS_AND_RISK.md`, and `README.md`.

---

## `v0.1.4` — 2026-11-21
- **Tastytrade OAuth Hardening & Safe Diagnostics:** Added `TastytradeClient._clean_credential()` to strip stray quotes/whitespace/comments and `_diagnose_token_exchange_error()` to emit safe, non-secret JWT structure hints on `HTTP 400 invalid_grant` token exchange failures.
- **Provider + Environment-Scoped Option History:** Scoped `OptionContractHistoryTracker` disk state to `option_history_state_<provider>_<env>.json` with provider-filtered log replay, closed-contract pruning on startup backfill, and surfaced broker error diagnostics directly in the dashboard telemetry card.

---

## `v0.1.3` — 2026-11-20
- **Tastytrade Client Startup Fix:** Resolved `AttributeError: 'TastytradeClient' object has no attribute 'env'` during `AlpacaOptionBuyer.__init__()` and `AlpacaOptionSeller.__init__()` when `[option_trading] transactionprovider = tastytrade`.
- **Strict Broker Routing Isolation:** Eliminated cross-broker history mixing between Alpaca and Tastytrade execution environments.

---

## `v0.1.2` — 2026-11-20
- **Buy Capital Scaling Guardrails:** Added `_calculate_budget_scaled_qty()` enforcing `[option_buyer] max_single_trade_dollars` and `invest_buffer_withhold_pct` with automatic whole-contract `qty` scaling down before rejection.
- **Dashboard Docs Viewer & Version Badge:** Added authenticated, path-confined `GET /api/docs` endpoint, two-pane `docsModal` Markdown viewer (`renderSafeMarkdown`), and `#appVersionBadge` header readout synced via `/cli/status`.

---

## `v0.1.1` — 2026-11-19
- **Built-In Strike Analyzer & Multi-Instance Identity:** Added `GET /api/strike-analysis` (gated by `[dashboard] strike_analyzer_enabled`), `[general] owner` color stripe/tab branding for dual-instance operation, adaptive HTTP/HTTPS TLS (`ssl_mode = auto`), and cross-tab inactivity session locking.

---

## `v0.1.0` — 2026-11-18
- **Initial Versioned Baseline (`APP_VERSION`):** Established semantic versioning (`major.minor.build`) in `multiStreamRSI.py` with multi-provider 1-minute RSI & HMA/EMA kinematics aggregation (`ALPACA`, `TASTYTRADE`, `TRADINGVIEW`, `TRADIER`, `TWELVEDATA`, `YAHOOFINANCE`), `AlpacaOptionBuyer` ex-ante guardrails, `AlpacaOptionSeller` 4-tier exit waterfall, `ChartCaptureManager` 1-minute PNG renderer, and Port `5000`/`5001` Flask interfaces.
