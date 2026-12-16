<div align="center">

# JBOA-RSI FRONTEND & DASHBOARD MANUAL

### Live Port-5001 Operational Dashboard & React/TypeScript Pine Script Alert Studio

**Document ID:** `JBOA-RSI-DOC-02`  
**Scope:** Embedded Operational Web UI (`multiStreamRSI.py`), SVG Kinematics Charts, Option P/L Modals, & React/Vite Companion Studio (`/src/`)  
**Ports:** Live Operational Dashboard `5001` (HTTP/HTTPS Adaptive TLS) · React/Vite Companion Studio `3000`  
**Audience:** Traders, Desk Operators, Quantitative Analysts, & Frontend Engineers

</div>

**Navigation:** [Overview (`README.md`)](../README.md) · [Changelog (`CHANGELOG.md`)](./CHANGELOG.md) · [Trading Algorithms & Risk](./TRADING_ALGORITHMS_AND_RISK.md) · [Option Buyer Guide](./OPTION_BUYER_GUIDE.md) · [Option Seller & Stop-Loss Guide](./OPTION_SELLER_AND_STOP_LOSS_GUIDE.md) · **Frontend Dashboard** · [UI Style Guide](./UI_STYLE_GUIDE.md) · [Deployment & Operations](./DEPLOYMENT_AND_OPERATIONS.md) · [Configuration & API Reference](./CONFIGURATION_AND_API_REFERENCE.md)

---

## Table of Contents

1. [Dual-Frontend Architecture Overview](#1-dual-frontend-architecture-overview)
2. [Live Operational Dashboard (Port 5001): Authentication, Identity and Session Lifecycle](#2-live-operational-dashboard-port-5001-authentication-identity-and-session-lifecycle)
   - [2.1 Login Gate (`LOGIN_HTML_TEMPLATE`)](#21-login-gate-login_html_template)
   - [2.2 Multi-Instance Owner Visual Branding](#22-multi-instance-owner-visual-branding)
   - [2.3 Cross-Tab Inactivity Timeout and `401` Recovery](#23-cross-tab-inactivity-timeout-and-401-recovery)
3. [Live Operational Dashboard: Panel-by-Panel, Field-by-Field and Button Reference](#3-live-operational-dashboard-panel-by-panel-field-by-field-and-button-reference)
   - [3.0 Phase 1 Main Hub Panel (`mainHubPanel`) and Workspace Views](#30-phase-1-main-hub-panel-mainhubpanel-and-workspace-views)
   - [3.1 Top Header Bar and Action Controls](#31-top-header-bar-and-action-controls)
   - [3.2 Four Top-Line KPI Metric Cards](#32-four-top-line-kpi-metric-cards)
   - [3.3 Kinematics 4-Quadrant Phase Matrix](#33-kinematics-4-quadrant-phase-matrix)
   - [3.4 Instruments Table Toolbar and Sortable Kinematics Grid](#34-instruments-table-toolbar-and-sortable-kinematics-grid)
   - [3.5 Bottom Multi-Stream Kinematics Inspector (`bottomInspectorSection`)](#35-bottom-multi-stream-kinematics-inspector-bottominspectorsection)
   - [3.6 How to Read and Operate the 3-Panel Synchronized Kinematic Crossover Chart](#36-how-to-read-and-operate-the-3-panel-synchronized-kinematic-crossover-chart)
   - [3.7 Provider Comparison Table, TradingView Diagnostic Banner and Diagnosis Bar](#37-provider-comparison-table-tradingview-diagnostic-banner-and-diagnosis-bar)
   - [3.8 Section 2: Emitted Minute Summaries Feed and Engine Diagnostic Telemetry](#38-section-2-emitted-minute-summaries-feed-and-engine-diagnostic-telemetry)
4. [Interactive Modals and Deep-Dive Workflows](#4-interactive-modals-and-deep-dive-workflows)
   - [4.1 Manual Bar Injection Modal (`injectModal`)](#41-manual-bar-injection-modal-injectmodal)
   - [4.2 Option Buyer and Seller Drilldown Modal (`optionDrilldownModal`)](#42-option-buyer-and-seller-drilldown-modal-optiondrilldownmodal)
   - [4.3 Live Option Buy and Sell Decision Log Modal (`optionLogsModal`)](#43-live-option-buy-and-sell-decision-log-modal-optionlogsmodal)
   - [4.4 Option Chain Strike Analyzer Modal (`strikeAnalysisModal`)](#44-option-chain-strike-analyzer-modal-strikeanalysismodal)
   - [4.5 Documentation Viewer Modal (`docsModal`)](#45-documentation-viewer-modal-docsmodal)
5. [Profit and Loss Calculation and Position Tracking Formulas](#5-profit-and-loss-calculation-and-position-tracking-formulas)
6. [Client Polling Cadence, API Synchronization and Error States](#6-client-polling-cadence-api-synchronization-and-error-states)
7. [React and TypeScript Companion Application (`src/`, Vite Port 3000)](#7-react-and-typescript-companion-application-src-vite-port-3000)
   - [7.1 Component Hierarchy and Data Flow](#71-component-hierarchy-and-data-flow)
   - [7.2 Tab-by-Tab and Component Reference](#72-tab-by-tab-and-component-reference)
   - [7.3 Vite Static Bridge (`serveRootPythonPlugin`)](#73-vite-static-bridge-serverootpythonplugin)

---

## 1. Dual-Frontend Architecture Overview

This repository contains **two distinct web interfaces** serving complementary operational roles:

| Interface | Runtime Host & Port | Source Location | Tech Stack | Intended Purpose |
| :--- | :--- | :--- | :--- | :--- |
| **Live Operational Dashboard** | `AdminCliProvider` (`0.0.0.0:5001` default; Adaptive HTTP/HTTPS) | `lib/multistream/templates/login.html` (`LOGIN_HTML_TEMPLATE`) & `lib/multistream/templates/dashboard.html` (`DASHBOARD_HTML_TEMPLATE`), loaded via `lib/multistream/templates/__init__.py` | Flask WSGI, Tailwind CDN, JetBrains Mono & Plus Jakarta Sans, Vanilla ES6 JS, Inline SVG Charts | **Live trading desk telemetry**: real-time multi-provider kinematics, 4-quadrant phase monitoring, 3-panel synchronized crossover charts, live option P/L drilldown, Buy/Sell decision log auditing, strike analysis, and manual CLI controls. |
| **Pine Script Alert Studio (Companion Web App)** | Vite Dev Server (`0.0.0.0:3000`) | `/src/App.tsx`, `/src/components/*`, `/src/data/pineScripts.ts`, `/vite.config.ts` | React 19, TypeScript, Vite 6, Tailwind CSS 4, `lucide-react` | **TradingView alert & Pine Script engineering workstation**: generate 21-symbol merged/batched/watchlist Pine scripts, simulate TradingView webhook rate limits, inspect webhook JSON schemas, and browse `multiStreamRSI.py` kinematics architecture. |

```mermaid
flowchart LR
    subgraph Engine["Python Trading Engine (multiStreamRSI.py)"]
        MC["MinuteCoordinator\n(kinematics_history,\noption_history)"]
        Logs["Disk Logs\nminute-summary-*.jsonl\noption_buyer/*.log\noption_seller/*.log"]
        Flask["AdminCliProvider\nFlask Adaptive TLS (:5001)"]
        MC --> Flask
        Logs --> Flask
    end

    subgraph LiveUI["Live Operational Dashboard (:5001 Browser)"]
        Auth["Login Gate & Idle Watch\n(5s check / 20s heartbeat)"]
        Poll1["fetchAllData()\nEvery 2.5s"]
        Poll2["fetchMinuteSummaries()\nEvery 6.0s"]
        Clock["updateCountdown()\nEvery 1.0s"]
        Panels["KPI Cards · 4-Quad Matrix\nInstruments Table · 3-Panel SVG\nTelemetry · 4 Modals"]
        Auth --> Poll1 & Poll2 & Clock --> Panels
    end

    subgraph Companion["React/TypeScript Companion Studio (:3000 Vite)"]
        VitePlugin["vite.config.ts\nserveRootPythonPlugin()"]
        App["src/App.tsx\n(8 Hash-Synced Tabs)"]
        Comps["10 React Components +\nsrc/data/pineScripts.ts"]
        VitePlugin -->|Serves /multiStreamRSI.py| App --> Comps
    end

    Flask <-->|GET /api/* · POST /cli/*| Poll1
    Flask <-->|GET /api/minute-summaries| Poll2
```

---

## 2. Live Operational Dashboard (Port 5001): Authentication, Identity and Session Lifecycle

### 2.1 Login Gate (`LOGIN_HTML_TEMPLATE`)

When `[dashboard] auth_enabled = true` and a non-empty `[dashboard] password` is configured (`AdminTlsAuthMixin._is_auth_active()`), every route on port `5001` except `/login`, `/auth/login`, `/auth/logout`, and `/favicon.ico` is gated by `@app.before_request` (`_enforce_dashboard_auth`). Beginning in **`v0.1.198`**, `/login`, `/auth/login`, and `POST /api/parms/ini` immediately reload `[dashboard] auth_enabled` and `password` from `parms.ini` on disk (and authenticated routes re-sync via a `2.0s`/stat cache with fail-closed error handling) — so password changes take effect without restarting containers, clear prior per-IP failed-attempt lockouts when the password actually rotates, and automatically invalidate all previously issued session cookies.

| UI Element / Field | Location / ID | Behavior & Intended Use |
| :--- | :--- | :--- |
| **Instance Owner Header Badge** | `__INSTANCE_OWNER_HEADER_BADGE_HTML__` | Displays the configured `[general] owner` and active `transactionprovider` (e.g., `billt - alpaca`, `jboa - tastytrade`) so operators confirm which trading instance they are unlocking before entering credentials. |
| **Notice Banner (Amber)** | Rendered when `?reason=idle` or `?reason=password_changed` | Appears when redirected after exceeding `inactivity_timeout_minutes` (`"Session closed after N minutes of inactivity. Enter your password to continue."`) or when `[dashboard] password` changed on disk (`"Dashboard password changed in parms.ini. Enter the new password to continue."`). |
| **Error Banner (Rose)** | Rendered on `401` / `429` | Displays `"Invalid password. Check [dashboard] password in parms.ini."` or `"Too many failed attempts. Try again in Xs."` (rate-limited per client IP). |
| **Password Input** | `<input type="password" name="password" autofocus>` | Accepts the dashboard password. Submitted via `POST /auth/login`. |
| **Unlock Dashboard Button** | Submit button (`POST /auth/login`) | Issues an `HttpOnly`, `SameSite=Lax` session cookie (`secure=True` when over HTTPS) with TTL `max(3600, DASHBOARD_SESSION_TTL_HOURS * 3600)` seconds, then redirects to `safe_next` (default `/`). |
| **App Version Label** | `v__APP_VERSION__` | Displays the running `multiStreamRSI.py` semantic build version (`major.minor.build`, e.g., `v0.1.4`). |

### 2.2 Multi-Instance Owner Visual Branding

Function `_build_instance_owner_template_vars(owner, tx_provider)` (`multiStreamRSI.py`, L18293) deterministically hashes the `[general] owner` string into a distinct visual color palette to prevent operator confusion when running dual instances side by side (e.g., `:5001` Alpaca vs. `:6001` Tastytrade):
- **Browser Tab Prefix:** `[<owner> - <tx_provider>]` prepended to `<title>`.
- **Top 3px Gradient Accent Bar:** Fixed full-width top stripe across the viewport.
- **Header & Panel Chips:** Injected into the top navigation bar, the 4-Quadrant Phase Matrix header, and the Bottom Inspector header.

### 2.3 Cross-Tab Inactivity Timeout and `401` Recovery

Implemented in `lib/multistream/templates/dashboard.html` (`DASHBOARD_HTML_TEMPLATE`):
- **Activity Events:** `pointerdown`, `keydown`, `wheel`, `touchstart`, and `click` update `localStorage["msi_dashboard_last_activity"]` so interacting with any browser tab keeps sibling tabs alive.
- **Server Heartbeat:** Sends `POST /auth/heartbeat` at most once every **20 seconds** while user activity occurs, refreshing the server-side sliding idle timestamp.
- **Client Idle Watchdog:** `_idleWatchTimer = setInterval(_checkInactivityTimeout, 5000)` checks idle elapsed time against `DASHBOARD_INACTIVITY_TIMEOUT_MINUTES` (default `15`; `0` disables). Upon expiry, it calls `signOutDashboard('idle')` which calls `POST /auth/logout` and redirects to `/login?reason=idle`.
- **Global `fetch()` Interceptor & Heartbeat:** Wraps `window.fetch` so any HTTP `401` with `auth_required: true` from `/api/*`, `/cli/*`, or `/auth/heartbeat` immediately clears local polling and redirects to `/login` (with `?reason=idle` when `reason === "inactivity_timeout"` or `?reason=password_changed` when `[dashboard] password` changed on disk).

---

## 3. Live Operational Dashboard: Panel-by-Panel, Field-by-Field and Button Reference

### 3.0 Phase 1 Main Hub Panel (`mainHubPanel`) and Workspace Views

Beginning in `v0.1.80`–`v0.1.86` (Phase 1 of the dashboard redesign), logging in or loading `/` opens the **Command Hub (`#mainHubPanel`)** rather than jumping directly into the legacy all-in-one scroll page. `#mainHubPanel` is split into a **Top Cards Row** (`#hubWorkspaceCardsGrid`) featuring **`Symbol / Option Price Tracker`** (`#hubTrackerCard`), **`Contract Details`** (`#hubContractsCard`), and (as of `v0.1.128`, when `[dashboard] analyze_day = true`) **`Analytics`** (`#hubTradeAnalyzerCard`, renamed from `Trade Analyzer` in `v0.1.141`) horizontally top-aligned in equal columns (`3` columns when Analytics is enabled, `2` columns when disabled), followed by a **Bottom Data Panels Row** where **`Account Details`** (`#hubAccountDetailsPanel`, stacked optionally above **`Legacy Main Panel`** `#hubLegacyCard` on the left when `[general] hide_legacy_main_pnl = false`) and **`jboa Engine Details`** (`#hubEngineDetailsPanel` on the right) share exact horizontal top alignment and indigo display outlines (cyan is reserved strictly for actionable buttons, `Actions ▾` dropdowns, inputs, and single-select toggle groups). Beginning in `v0.1.120`, `[general] hide_legacy_main_pnl` defaults to **`true`**, hiding **`Legacy Main Panel`** (`#hubLegacyCard`) and blocking `#legacy` view navigation unless explicitly set to `false`.

| Component / Panel | Element ID | Interaction | Live Content Displayed |
| :--- | :--- | :--- | :--- |
| **Symbol/Option Price Tracker Card** | `#hubTrackerCard` (`#hubTrackerWrap`, Top Row Left) | Clickable &rarr; `openWorkspaceView('tracker')` (`#trackerWorkspacePanel`) | Live summary of tracked unique symbols (`#hubTrackerUniqueCount`), active provider streams (`#hubTrackerStreamsCount`), active RSI buy candidates (`#hubTrackerCandidatesCount`, count of unique symbols with `RSI <= rsi_low`, refreshed after each `5s` live-tick or `1m` finalized RSI evaluation matching `#trackerCadenceToggle`, and automatically showing separate amber/rose **`QQQ Blocked`**, **`QQQ < Open`**, or **`QQQ < Close & Open`** indicators + explanatory tooltips whenever `nasdaq_must_be_positive = true` and `QQQ <= prev_close` or `nasdaq_must_be_above_open = true` and `QQQ <= 09:30 open`, plus `SQQQ Active` status context when `[sqqq_buyer] enabled = true` and `QQQ < 0`), Bull/Bear/Neutral regime split (`#hubTrackerRegimeSplit`), and peak 1m `&Delta;RSI` (`#hubTrackerPeakRsi`). |
| **Contract Details Card** | `#hubContractsCard` (`#hubContractsWrap`, Top Row Center/Right) | Clickable &rarr; `openWorkspaceView('contracts')` (`#contractWorkspacePanel`) | Live summary of combined open option contracts (`#hubCardOpenCount` — Option Buyer + SQQQ Buyer), open unrealized P/L (`#hubCardOpenDelta`), closed round-trip trades (`#hubCardClosedCount`), and realized P/L (`#hubCardClosedDelta`). |
| **Analytics Card** | `#hubTradeAnalyzerCard` (`#hubTradeAnalyzerWrap`, Top Row Right when `[dashboard] analyze_day = true`) | Clickable &rarr; `openAnalyzeDayModal()` (`#analyzeDayModal`) | Direct top-level launch surface for the **Analytics** workflow (Overall Analysis, Analyze – Buy Side, Analyze - Ratchet, Analyze - Daily P/L, Visualize Trades), displaying live summary footer metrics: Actions (`5 Tools`), Closed Trades (`#hubAnalyzerClosedCount`), and Realized P/L (`#hubAnalyzerClosedDelta`). |
| **Account Details Panel** | `#hubAccountDetailsPanel` (Bottom-Left Top, Aligned With Engine Details, Highlighted Border) | **Display only** (non-navigating) | Permanently highlighted display panel showing live broker provider/account badge (`#hubAcctProviderBadge`, `#hubAcctNumberVal`), Available to Invest (`#hubAcctAvailableVal`), Balance Invested (`#hubAcctInvestedVal`), Today's P/L (`#hubAcctTodayPlVal`), Overall P/L (`#hubAcctOverallPlVal`), and Trade Cap / Buffer footer (`#hubAcctTradeCapFoot`, `#hubAcctBufferFoot`). |
| **Legacy Main Panel Card** | `#hubLegacyCard` (Bottom-Left Below `Account Details` & `Symbol/Option Price Tracker`; hidden by default via `[general] hide_legacy_main_pnl = true`) | Clickable when `hide_legacy_main_pnl = false` &rarr; `openWorkspaceView('legacy')` (`#legacyMainPanel`) | Live online provider count (`#hubLegacyProvidersSummary`) and ingestion queue/late counts (`#hubLegacyQueueSummary`). Opens the unchanged existing dashboard panels (Sections 3.2–3.8) when enabled. |
| **jboa Engine Details Panel** | `#hubEngineDetailsPanel` (Bottom-Right, Aligned Top With `Account Details`, Highlighted Border) | **Display only** summary surface with existing telemetry drilldown triggers (`App Version`, `Option Buyer`, `SQQQ Buyer`, `Option Seller`, `Visualize Trades`, `Chart Capture Start/Stop`, `Strike Analyzer`; `#hubOptionSellerDynamicRulesBadge` mode tag is display-only with border) | Permanently highlighted display panel aligned horizontally with **`Account Details`**, housing consolidated engine badges (`v__APP_VERSION__` `#appVersionBadge`, `ACTIVE`, `__INSTANCE_OWNER_PANEL_TAG_HTML__`, NASDAQ vs-prev-close pill `#nasdaqHeaderBadge`, NASDAQ vs-09:30-open pill `#nasdaqOpenHeaderBadge`, 30D RSI badge `#rsi30HeaderBadge`) plus full live Engine Diagnostic Telemetry: Position Monitor (`#hubPosMonitor*`), Option Buyer (`#hubOptionBuyer*`), **SQQQ Buyer** (`#hubSqqqBuyer*` + inverse `QQQ < 0` gate badge `#hubSqqqBuyerTrackingBadge`), Option Seller 1m sync (`#hubOptionSeller*`), Stop-Loss & Peak Profit watches, Dynamic Exit Rules (`#hubOptionSellerDynamicRules*`), Chart Capture (`#hubChartCaptureStatus`), NASDAQ prev-close gate (`#hubTelemetryNasdaq*`), separate NASDAQ Intraday Open / Gap-Fade gate (`#hubTelemetryNasdaqOpen*`), 30-Day RSI filter (`#hubTelemetryRsi30Status`), Strike Analyzer, and Connected Feeds (`#hubConnectedFeedsList`). |
| **Symbol/Option Price Tracker View** | `#trackerWorkspacePanel`, `#trackerHeaderInfoBar`, `#trackerKinematicsMount` | Top header dynamically sets title to **`Symbol/Option Price Tracker`**, displays **`← Back to Main Panel`** (`#hubBackNavBtn`), and shows the informational line (`Tracked Symbols`, `Provider Streams`, `Active Candidates`, `Regimes`, `Peak RSI Velocity`, `Peak Price Velocity`, `Max Accel`, `Queue / Late`) directly below the `Run:` line | Mounts and renders the full live Kinematics workspace (`#kinematicsSharedHost`: 4-Quadrant Phase Matrix, Toolbar, Sortable Instruments Table, and Symbol Multi-Stream Inspector) directly inside `#trackerWorkspacePanel`. |
| **Contract Details View** | `#contractWorkspacePanel`, `#contractHeaderInfoBar`, `#wsContractLedgerSection` | Top header dynamically sets title to **`Contract Details`**, displays **`← Back to Main Panel`** (`#hubBackNavBtn`), shows the informational line (`Open Contracts`, `Open P/L`, `Closed Trades`, `Realized P/L`) directly below the `Run:` line, plus an in-panel **Contract Actions** dropdown (`#contractPanelActionsMenu`, including **`Inspect SQQQ Contracts`**) | Displays **Position Monitor**, **Last Telemetry Poll**, **Active Equity/Option Positions**, interactive **Option Buyer** (`Overall`, `Today`, `This Run`, `Last Order`), **SQQQ Buyer** (`wsContractSqqqBuyer*`, showing `[sqqq_buyer]`, inverse `QQQ < 0` badge, open/today/run counts, P/L, and Last Order), & **Option Seller** (`Overall`, `Today`, `This Run`, `Last Sell`) execution summaries, **Stop Loss Watches**, **Peak Profit Guard**, and a tabbed **Open & Closed Contracts Quick Ledger** featuring an **`Inspect Actions ▾`** dropdown menu (`Chart` &middot; `Parms` &rarr; `#contractParmsModal` &middot; `Visualize Trades` &rarr; `#dynamicExitRulesModal`) on every contract row. |

---

### 3.1 Top Header Bar and Action Controls

Located at the top of `lib/multistream/templates/dashboard.html` (`DASHBOARD_HTML_TEMPLATE`). Organized into two uncluttered rows (plus a context-aware Row 3 informational strip in Tracker & Contract Details views): **Row 1** holds brand identity (`#mainHeaderTitle`, `#mainHeaderSubtitle` updating to the active workspace title) and the **`← Back to Main Panel`** return button (`#workspaceHeaderBreadcrumb` / `#hubBackNavBtn`), **Row 2** holds runtime context (`Run`, `TZ`, `Next Minute`, `Poll`) paired with the consolidated **`Actions ▾`** drop-down menu (`#headerActionsWrap`), and **Row 3** (`#trackerHeaderInfoBar` / `#contractHeaderInfoBar`) displays live summary metrics directly beneath the `Run:` line.

| Control / Field | Element ID | Type | Detailed Description & Action |
| :--- | :--- | :--- | :--- |
| **Brand Logo (`K`) & Title** | `#mainHeaderTitle`, `#workspaceHeaderBreadcrumb`, `#hubBackNavBtn` | Navigation / Header | `#mainHeaderTitle` adapts to `RSI & Price Kinematics Engine` (Hub), `Symbol/Option Price Tracker` (Tracker), `Contract Details` (Contracts), or `Legacy Main Panel`. Clicking **`K`** or **`← Back to Main Panel`** calls `openWorkspaceView('hub')`. |
| **Run ID Badge** | `runIdBadge` | Readout (Header Row 2) | Displays the unique `RUN_ID` (`YYYYMMDD-HHMMSS-<pid>-<hex>`) identifying the current process's log files (`minute-summary-<RUN_ID>.jsonl`, etc.). |
| **Display Timezone Badge** | `displayTzBadge` | Readout (Header Row 2) | Active display timezone abbreviation configured via `[general] timezone` (default `PST`/`PDT`, mapped via `DISPLAY_TZ_IANA`). All chart axes, timestamps, and log times render in this zone. |
| **Next Minute Countdown** | `minuteCountdown` | Live Timer (Header Row 2) | Counts down (1s tick via `updateCountdown()`) to the next 1-minute bar close (`1s`–`60s` during active sessions, or longer countdown to next session open when off-hours), showing finalization delay ETA in its hover tooltip. |
| **`Pos 5s Live:` / `Pos 15s Poll:` Countdown** | `fastPollCountdownChip`, `fastPollCountdown` | Live Timer (Header Row 2 & Drilldown/Exit Modals) | Counts down (`Pos 5s Live:` when holding open option contracts in regular trading hours; `Pos 15s Poll:` when idle with 0 open options) to `position_monitor.next_poll_utc` (pre-initialized and aligned to `:02/:17/:32/:47` even before the first `poll()` completes, or showing `Pos Poll: off` when Position Monitor is disabled). Independent from the underlying market-data Tracker `5s` / `1m` stream toggle; triggers a modal refresh when a 5-second broker poll completes while `optionDrilldownModal` or `dynamicExitRulesModal` is open. |
| **Config Watcher Indicator (`Parms: In Sync` / `Changed · Restart`)** | `parmsStatusHeaderBtn`, `parmsStatusHeaderText` | Interactive Status Pill (Header Row 2) | Reflects live `PARMS_WATCHER` status (`GET /cli/status` &rarr; `parms_watcher`). Disabled slate readout (`Parms: In Sync`) when on-disk `parms.ini` matches startup baseline; flips to an interactive amber **`Parms: Changed · Restart`** button whenever `parms.ini` is edited on disk or saved via the editor, opening **`#gracefulRestartModal`** on click (`handleHeaderParmsRestartClick()`). Automatically returns to `In Sync` if the file is reverted to its startup contents. |
| **`Actions ▾` Drop-Down Trigger** | `btnHeaderActions`, `headerActionsMenu` | Drop-Down Menu (`toggleActionMenu('headerActionsMenu', event)`) | Consolidates top-bar utility commands into one menu: **`Flush Minute`** (`#btnFlush` -> `forceFinalize()`), **`Inject Bar`** (`#btnToggleInject` -> `toggleInjectModal()`), **`Edit parms.ini`** (`#btnEditParmsIni` -> `openParmsEditorModal()`), **`Docs`** (`#btnOpenDocs` -> `openDocsModal()`), **`Refresh`** (`#btnRefresh` -> `fetchAllData(true)`), and **`Lock`** (`#btnLogout` -> `signOutDashboard()`, gated on `DASHBOARD_AUTH_ENABLED`). See [`README.md` Section 5](../README.md#5-live-dashboard-ui-style-conventions) for canonical styling across display rows, push buttons, and `Actions ▾` dropdowns. |
| **`Edit parms.ini` & Graceful Restart Modals** | `parmsEditorModal`, `gracefulRestartModal` | Pop-Up Config Editor & Confirmation Modal | **`#parmsEditorModal`** (`z-[68]`) loads `GET /api/parms/ini` with secret/API-key/token/password values redacted as `<REDACTED>`, supports section jump navigation, reloading, and `Ctrl/Cmd+S` or button saving via `POST /api/parms/ini` (preserving existing secret values unless explicitly overwritten). Failed saves blocked by the backend dry-run validator display a clickable per-error list (`#parmsEditorErrorBanner` / `#parmsEditorErrorList` with `Line`, `[section] key`, offending `value`, and exact `reason`), inline rose highlighting across offending lines and exact value spans inside `#parmsEditorHighlightBackdrop`, and auto-jump/selection on the active offending value. **`Cancel`** / **`Esc`** / **`×`** exits cleanly without writing disk changes; whenever `parms.ini` has pending on-disk changes, the modal offers **`Graceful Restart`** (`#gracefulRestartModal`, `z-[88]`) via `POST /cli/restart`, which triggers clean `os.execv` engine restart and polls `/cli/status` until the new `run_id` is online (or redirects to `/login` when session signing keys rotate). |
| **Engine Header Telemetry Badges** (in `#hubEngineDetailsPanel` & Legacy Header) | `appVersionBadge`, `nasdaqHeaderBadge`, `rsi30HeaderBadge`, `__INSTANCE_OWNER_PANEL_TAG_HTML__` | Readouts / Triggers | Moved out of the global `<header>` into `#hubEngineDetailsPanel` header to eliminate duplicate QQQ/owner pills while keeping one-click Changelog access (`#appVersionBadge`) and live NASDAQ / 30D RSI status visible inside Engine Details. |

---

### 3.2 Four Top-Line KPI Metric Cards

Four horizontal summary cards (L18640–18715) providing an at-a-glance health and market-extremes scan across the entire tracked universe.

| Card | Fields & IDs | Meaning & Calculation | Intended Operational Use |
| :--- | :--- | :--- | :--- |
| **1. Tracked Symbols** | `activeProvidersCount` (`N Providers Online`), `uniqueSymbolsCount`, `streamFeedsCount` (`N streams`), `bullCount` (emerald) / `bearCount` (rose) / `neutralCount` (slate) | Total unique symbols in `target_symbols`, total active `(provider, symbol)` feed histories, and live breadth breakdown across Bullish, Bearish, and Neutral kinematic regimes. | Verify market breadth at a glance (e.g., `26 Bull · 2 Bear`) and confirm expected providers are online. |
| **2. Peak RSI Velocity ($\Delta\text{RSI}$)** | `peakRsiVel` (`±X.XX /min`), `peakRsiVelSymbol`, `peakRsiVelRegime` | Symbol with the largest absolute 1-minute RSI velocity (`|rsi_velocity|`) across all consolidated symbols. | Spot the fastest momentum impulse currently occurring in the watchlist. |
| **3. Peak Price Velocity ($\Delta P/P\%$)** | `peakPriceVel` (`±X.XX %/min`), `peakPriceVelSymbol`, `peakPriceVelRegime` | Symbol with the largest absolute percentage 1-minute price velocity (`|price_velocity_pct|`). | Identify sharp price breakouts or breakdowns (e.g., leveraged ETFs like `SQQQ` or high-beta leaders). |
| **4. Max Acceleration ($a$)** | `peakRsiAccel` (`±X.XX /min²`), `pendingQueueSize` (`Queue: N`), `lateRecordsCount` (`Late: N`) | Largest absolute RSI acceleration (`|rsi_acceleration|`) plus `MinuteCoordinator` queue health (`pending` map size and late-arriving bar count). | Confirm momentum convexity and monitor ingestion health (`Late > 0` indicates delayed upstream bars arriving past the 45s grace window). |

---

### 3.3 Kinematics 4-Quadrant Phase Matrix

A 2×2 interactive phase-space grid (`multiStreamRSI.py`, L18720–18765) grouping every tracked symbol by its consolidated velocity ($v$) and acceleration ($a$) signs:

| Quadrant | Container ID | Condition | Subtitle & Trading Interpretation |
| :--- | :--- | :--- | :--- |
| **Top-Left: Decelerating Bullish** | `quadDecBullish` | $v > 0,\; a \le 0$ | *Bullish exhaustion · upward velocity slowing · Overbought ($\ge 70$) = Bearish Reversal watch.* Price/RSI still rising, but thrust is fading. |
| **Top-Right: Accelerating Bullish** | `quadAccBullish` | $v > 0,\; a > 0$ | *Aggressive momentum expansion · Neutral RSI (40–60) = Strong Bullish Continuation.* Primary green zone for long Call qualification when emerging from oversold/neutral. |
| **Bottom-Left: Accelerating Bearish** | `quadAccBearish` | $v < 0,\; a < 0$ | *Aggressive selling impulse · Neutral RSI (40–60) = Strong Bearish Continuation.* High downside momentum; triggers bearish exits and blocks Call entries. |
| **Bottom-Right: Decelerating Bearish** | `quadDecBearish` | $v < 0,\; a \ge 0$ | *Downside absorption · Oversold ($\le 30$) = Bullish Reversal watch.* Selling pressure is losing downward acceleration—prime pre-bounce watch zone. |

- **Interactive Symbol Pills:** Each pill displays `<SYMBOL> <±rsi_vel/m>`. **Clicking any pill** immediately selects that symbol in the **Bottom Multi-Stream Kinematics Inspector** and scrolls/updates its 3-panel chart and provider comparison table.

---

### 3.4 Instruments Table Toolbar and Sortable Kinematics Grid

#### Toolbar Controls (L18770–18805)

| Control | Element ID / Handler | Action & Intended Use |
| :--- | :--- | :--- |
| **Symbol Filter Input** | `symbolSearch` | Case-insensitive ticker filter across the table; single-letter alphabetic inputs (e.g., `V`) prioritize exact single-character symbol matches before prefix/substring matches (e.g., `NVDA`, `AA`). |
| **Clear Search (`×`)** | `btnClearSearch` | Clears `symbolSearch` and restores the full table. |
| **`Consolidated Symbols (N)` Button** | `btnViewConsolidated` (`setViewMode('consolidated')`) | Displays **one consensus row per symbol**, synthesized across all reporting providers according to `[market_signal_providers] priority`. Default operational view. |
| **`All Provider Feeds (N)` Button** | `btnViewStreams` (`setViewMode('streams')`) | Expands the grid into **one row per `(provider, symbol)` stream**, useful for comparing raw Alpaca vs. Tastytrade vs. TradingView values side-by-side. |
| **`Candidate` Toggle Button** | `btnCandidateToggle` (`toggleCandidateBuyRows()`) | **Enabled by default** on fresh browser sessions (`localStorage` `jboa_tracker_candidate_rows` persists manual opt-out `'0'`), displays live qualifying symbol count (`RSI <= [option_buyer] rsi_low`), an inline **`QQQ Blocked`**, **`QQQ < Open`**, or **`QQQ < Close & Open`** warning pill (`#candidateToggleBlockedTag`, shifting button styling from emerald to amber/rose while preserving the underlying candidate count and BUY LOG inspection whenever `nasdaq_must_be_positive = true` and `QQQ <= prev_close` or `nasdaq_must_be_above_open = true` and `QQQ <= 09:30 open`), and active `eval cadence` tooltip (`15s_log_only` by default); when enabled, highlights each qualifying row (`border-l-cyan-400/65` + alternating row shading), dynamically expands `#kinematicsTableScrollWrap` vertically via `_syncKinematicsTableWindowHeight()` so **all** visible RSI candidates and their expanded `BUY LOG` rows appear without vertical clipping (minimum `380px`, resetting cleanly back to `max-h-[380px]` when toggled off or `0` candidates match), and renders a recessed, color-tinted **`BUY LOG`** sub-row box separated by a bottom divider directly beneath each candidate showing the latest `option_buyer` decision, timestamp, optional cyan **`15s`** badge (`cadence=15s`), cyan **`PREVIEW_PASS`** / **`PREVIEW_CONFIRM`** preview states, contract, metrics, and rejection/fill reason (backed by `OptionBuyer.latest_buy_decisions` + `option_buyer` log tail via `include_candidate_logs=1` / `GET /api/option-logs/latest-buy`, monotonic timestamp merge, server-synced `today_start_ms`, and `~2.9s` flash/glow on signature updates). Clicking the sub-row opens the symbol's full Buy/Sell Log modal. |
| **Regime Filter Pills** | `All`, `Acc Bull`, `Dec Bull`, `Acc Bear`, `Dec Bear`, `Neutral` (`setRegimeFilter()`) | Filters the table to symbols currently in the chosen kinematic quadrant. |

#### Table Columns & Row Actions (L18810–18865)

Every numeric header supports ascending/descending sorting via `toggleTableSort(columnKey)`. **Defaults to `RSI (14)` ascending (`▲`)** so lowest-RSI BUY candidates (`RSI <= [option_buyer] rsi_low`) appear at the top of the table automatically.

| Column | Content & Formatting | Meaning & Use |
| :--- | :--- | :--- |
| **Symbol / Feeds** | Ticker + expandable `N/M feeds ▾` badge (in Consolidated mode) or Provider badge (in Streams mode). | Shows how many configured providers have reported data for this symbol. Clicking the `N/M feeds` button expands inline sub-rows comparing each provider's close, RSI, and kinematics. |
| **Close ($)** | Latest smoothed/raw 1m close price (`$XXX.XX`). | Reference underlying price $P_t$. |
| **Projected $\hat{P}_{t+1}$** | Forecasted next-minute price + expected `%` delta (`+0.07%` green / `-0.05%` red). | One-step Taylor kinematic projection $\hat{P}_{t+1} = P_t + v_t + \frac{1}{2}a_t$. Directly checked by buyer/seller `require_projection_alignment` filters. |
| **Price Velocity ($v$)** | Dollar velocity (`±X.XX`) and percentage velocity (`(±X.XX%)`). | Smoothed 1st derivative of price ($v_t = S_t - S_{t-1}$). |
| **Price Accel ($a$)** | Signed 2nd derivative (`±X.XX`). | Convexity of smoothed price ($a_t = v_t - v_{t-1}$). |
| **RSI (14)** | Numeric RSI + horizontal mini progress bar (rose $\ge 70$, emerald $\le 30$, indigo neutral). | Wilder 14-period session-seeded RSI. Primary trigger gate for option chain collection, buyer entry, and seller exit. |
| **30D RSI** | Always-visible sortable numeric column color-coded emerald (`> rsi_30d_min`) or rose (`<= rsi_30d_min`). | Daily 30-period Wilder RSI always computed alongside every 1m RSI update (regardless of `rsi_30d_enabled`, which only gates buys); also displayed in expanded provider sub-rows, Quadrant Matrix pills, Symbol Inspector subtitle/projection/crossover HUD/provider table, Minute Summaries, Buy/Sell Log Details, Buy/Sell Logs, Find Best, and Strike Analyzer modals. |
| **RSI Vel / Acc** | Primary line `±X.XX/m` ($\Delta\text{RSI}$), secondary line `±X.XX/m²` ($\Delta^2\text{RSI}$). | Rate of change and curvature of RSI. |
| **Forecast Matrix Signal** | Color-coded badge (e.g., `Bullish Continuation`, `Bullish Reversal`, `Bearish Decel`) + sub-label showing quadrant (`↑ Accelerating Bullish`). | Combined RSI-zone + velocity/acceleration forecast signal evaluated against `allowed_forecasts` in `[option_buyer]` and `[option_seller]`. |
| **Actions** | Canonical Section 5.3 **`Actions ▾`** drop-down button per row (`Inspect`, `Visualize Buy`, `Inject Bar`, `Buy/Sell Log`). | Direct jump via a `document.body`-portaled floating drop-down menu (escaping table scroll/overflow clipping, auto-flipping upward near the viewport bottom, and persisting across live poll refreshes) to deep chart inspection (`Inspect`), live buy-gate proximity (`Visualize Buy`), synthetic bar testing (`Inject Bar`), or symbol-scoped trade-decision audit logs (`Buy/Sell Log`). |

---

### 3.5 Bottom Multi-Stream Kinematics Inspector (`bottomInspectorSection`)

The primary deep-analysis workspace for a single selected symbol (L18890–19070).

#### Header Strip
- **`detailSymbolBadge` / `detailSymbolTitle`:** Selected ticker badge and `<SYMBOL> Multi-Stream Kinematics Analysis` heading.
- **`detailRegimeBadge`:** Current quadrant pill (e.g., `↑ Accelerating Bullish`).
- **Instance Owner Chip:** Confirms active instance (`owner - tx_provider`).
- **`detailSymbolSubtitle`:** Consensus summary: `"Synthesized consensus across N/M reporting feeds (<PROVIDERS>) · Close $XXX.XX · RSI XX.X"`.
- **`5s` | `1m` Update Cadence Toggle (`trackerCadenceToggle` — `#btnTrackerCadence5s` / `#btnTrackerCadence1m`):** Persisted in `localStorage` (`jboa_tracker_cadence`, defaulting to **`1m`**). Independent of the header **`Pos Poll:`** broker position countdown, switching to **`5s`** activates a dedicated non-blocked 5,000 ms poll (`_tracker5sTimer` -> `/api/kinematics?include_live_ticks=1` & `/api/kinematics/history`) backed by DXLink channel-3 live **`Trade`** and tight-spread **`Quote`** streams alongside 1m `Candle` ticks, advancing `Live Tick HH:MM:SS` and kinematics without mutating 1-minute bars or trading/risk logic. Switching back to **`1m`** restores finalized 1-minute bar updates.
- **`Inspect Symbol` Dropdown (`bottomSymbolSelect`):** Allows switching to any tracked symbol without scrolling back up to the table.

#### Left Card — Next-Step Projection Panel
| Field / Button | Element ID | Meaning & Intended Use |
| :--- | :--- | :--- |
| **Smoothing Tag** | `detailSmoothTag` | Displays active smoother from `[kinematics]`, e.g., `HMA(14) Synced` (in `1m` mode) or `HMA(14) · 5s Live` (when the `5s` cadence toggle is active). |
| **Projected Price ($\hat{P}_{t+1}$)** | `detailProjectedPrice` | Large indigo readout of $\hat{P}_{t+1} = P_t + v_t + \frac{1}{2}a_t$. |
| **Expected $\Delta$** | `detailProjectedDelta` | Signed dollar and percent step change (`+0.32 (+0.09%)`). |
| **RSI Boundary Zone** | `detailRsiZone` | Current zone: `overbought (≥70)`, `oversold (≤30)`, or `neutral band`. |
| **Crossover Event** | `detailCrossoverSignal` | Latest detected velocity/acceleration zero-line crossover (`bullish_vel_cross`, `bearish_vel_cross`, `accel_turn_positive`, `accel_turn_negative`, or `none`). |
| **Forecast Action** | `detailTradingAction` | Prescriptive label from the Forecast Matrix (e.g., `Hold Long / Trend Follow`, `Accumulate Calls`, `Trim / Watch Reversal`). |
| **`Buy/Sell Log` Button** | `btnDetailBuySellLog` | Calls `openOptionLogsPanel(selectedSymbol)` to inspect every `BUY`, `SELL`, `QUALIFIED_*`, and `REJECTED` evaluation recorded for this ticker. |
| **`Strike Analyzer` Button** | `btnDetailStrikeAnalyzer` | Hidden unless `[dashboard] strike_analyzer_enabled = true`. Calls `openStrikeAnalysisPanel(selectedSymbol)` to evaluate `-2 ITM` to `+4 OTM` strike performance on historical entries. |
| **`Buy Now!` Button & Modal** | `btnInspectorBuyNow` / `buyNowConfirmModal` | Urgent pulsing emerald button with surge bolt icon opening `#buyNowConfirmModal` for the inspected symbol (displaying `[sqqq_buyer]` routing when the symbol matches `[sqqq_buyer] purchase_symbol`). Prompts for a **Contract Selection Mode** (`#buyNowSelectionModeSelect`, listing all 9 valid `[option_buyer] contract_selection_mode` options and defaulting to `lib/parms.ini`), **Option Side** (`CALL`/`PUT`, defaulting to `CALL`), **Order Type** (`LIMIT`/`MARKET`, defaulting to `[option_buyer] order_type`), and **Qty**. Fetches `GET /api/option-orders/buy-now/preview` on open, `CALL`/`PUT`/selection-mode change, and `↻ Quote` refresh to show the selected option contract (`contract`, OTM rank, Δ) and live **Bid / Ask / Mid / Spread %**; when `LIMIT` is active, prompts for a **Limit Price** (pre-filled via `bid + (ask - bid) * limit_aggression`, with `±$0.01` steppers and `Bid` / `Parms` / `Mid` / `Ask` presets plus estimated 100x total). Submits `POST /api/option-orders/buy-now` (`OptionBuyer.manual_buy_contract` / `SqqqBuyer.manual_buy_contract`), arming `limit_order_cancel_seconds` when applicable, respecting `dry_run`, and enforcing `max_open_contracts`, `max_single_trade_dollars`, and `invest_buffer_withhold_pct`. |

#### Full-Width Subpanel — Recent Buy/Sell Log (`detailBuySellMiniCard`)
Positioned full-width directly beneath the **Next-Step Projection** + **3-Panel Crossover Chart** row and directly above the **Provider Comparison** table. Displays the **latest 5** `BUY`/`SELL` log entries scoped strictly to the inspected symbol (`GET /api/option-logs?exact_symbol=<SYM>&limit=5`) in an aligned 8-column compact table (**Time (\<TZ\>)**, **Side**, **Decision**, **RSI**, **30D**, **v / a**, **Proj Δ**, and full untruncated **Reason**, with inline P/L% automatically shown on `SELL` rows when present). Defaults to **Today** (`Today` | `All` toggle via `#btnDetailMiniLogToday` / `#btnDetailMiniLogAll`), passing local midnight `start_ms` so the backend can skip older `.log` files by `mtime`, and renders timestamps plus ET gate-window details in the browser's local timezone (with original ET strings preserved on hover tooltips). Paired raw `OPTION_BUY_SKIPPED` / `OPTION_SELL_SKIPPED` / `OPTION_BUY_CHAIN_FAILED` / `OPTION_SELL_CHAIN_FAILED` lines that immediately duplicate a structured `OPTION_*_ANALYSIS` `REJECTED` row (within 2.5s for the same symbol) are automatically deduplicated in the log parser so each minute renders once with full RSI/30D/kinematics metrics, and parenthesized `key=val` fragments inside exception `detail=` strings (such as `(host='api.tastyworks.com', port=443)` or `(read timeout=20.0)`) no longer truncate standalone failure rows. Automatically refreshes on symbol switch, each newly rendered 1-minute chart bar (plus a 2.5s post-bar follow-up), manual refresh / **Flush Minute**, and a lightweight 5-second background poll; clicking any row (or the **`Buy/Sell Log · <SYM>`** button above) opens the full **Buy/Sell Log** modal pre-filtered to that symbol using the active Today/All scope.

---

### 3.6 How to Read and Operate the 3-Panel Synchronized Kinematic Crossover Chart

Rendered as a high-DPI inline SVG inside `detailCrossoverChart` (L18960–19030) backed by `GET /api/kinematics/history?symbol=<SYM>&limit=<MAX_BARS>`.

#### Visual Anatomy (3 Vertically Aligned Shared-Time Panels)

| Panel (Top to Bottom) | Visual Series & Markers | How to Interpret |
| :--- | :--- | :--- |
| **Panel 1 — Price & Projection** | **Solid White Line:** 1-minute Close price $P_t$.<br>**Dashed Indigo Line:** Smoothed curve $S_t$ (`HMA(14)` or `EMA(14)`).<br>**Dashed Cyan Extension + Cyan Dot (`+1m`):** Next-step kinematic forecast $\hat{P}_{t+1}$.<br>**Red Star (`★`):** Executed Option **Buy** bar (sourced from `option_history` / buyer orders).<br>**Amber Star (`★`):** Executed Option **Sell** bar.<br>**Silver/Slate Star (`★`):** **Canceled** (`canceled` / `expired` / `rejected`) order bar — unfilled canceled orders are automatically stripped from executed buy/sell markers and removed from open positions across `option_history`, coordinator events, broker backfill, and `findthewinners` log analytics. | Compare price position relative to the HMA/EMA curve and verify whether the `+1m` cyan projection points in the direction of your intended trade. Star markers let you audit exact entry, exit, and canceled-order timing against price inflections. |
| **Panel 2 — Velocity ($v$) & Acceleration ($a$)** | **Cyan Line:** Price/kinematic velocity $v_t$.<br>**Orange Line:** Acceleration $a_t$.<br>**Horizontal Dashed Zero Line:** $0$ boundary.<br>**Cyan / Orange Dots on Zero Crossings:** Exact bars where $v$ or $a$ crossed zero. | **Golden inflection pattern for Long Calls:** Orange ($a$) turns positive first (bottoming out while $v$ is still negative — *Decelerating Bearish*), followed by Cyan ($v$) crossing above zero (*Accelerating Bullish*). Conversely, Orange dropping below zero warns of momentum exhaustion before price rolls over. |
| **Panel 3 — RSI (14)** | **Purple Line:** Wilder 14-period RSI.<br>**Red Shaded Band & Dashed Line:** Overbought threshold (`[kinematics] rsi_overbought`, default `70`).<br>**Green Shaded Band & Dashed Line:** Oversold threshold (`[kinematics] rsi_oversold`, default `30`). | Confirm whether RSI dipped into or near the green oversold band within the `oversold_lookback_minutes` window (default `3m`) and is rebounding below `bounce_rsi_max` (`45.0`), or approaching the red overbought band (`65–70`) for exit evaluation. |

#### Chart Interactive Controls & Navigation
- **`LIVE` / `HISTORY` Badge (`cxModeBadge`):** Green `LIVE` when anchored to the rightmost current bar; switches to amber `HISTORY` when panned backward into historical bars.
- **Window Zoom Buttons (`20m`, `1h`, `2h`, `4h`, `6.5h`):** Changes the number of 1-minute bars visible in the viewport (20, 60, 120, 240, or 390 bars — a full regular US equity session).
- **Hover Crosshair & Readout Bar:** Moving the mouse across any panel snaps a synchronized vertical crosshair across all 3 panels and updates the readout bar with exact timestamp (`DISPLAY_TZ`), `P`, `HMA`, `v`, `a`, and `RSI` at that minute.
- **Click-and-Drag Panning:** Grab anywhere on the SVG and drag left/right to scrub smoothly through up to `KINEMATICS_HISTORY_MAX_BARS` (default `2400` minutes ≈ 6+ trading days).
- **Bottom Timeline Scrub Bar:**
  - `|<` — Jump to oldest loaded bar in history.
  - `<` — Step backward by one viewport window.
  - `cxActiveDateBadge` — Displays active trading date range of the current viewport.
  - `cxPanRange` — Range slider scrubbing linearly across loaded history.
  - `>` — Step forward by one viewport window.
  - `Live` — Snap immediately back to the live trailing edge and resume live updates.

---

### 3.7 Provider Comparison Table, TradingView Diagnostic Banner and Diagnosis Bar

Below the 3-panel chart inside `bottomInspectorSection`:
- **Provider Comparison Table (`detailProvidersTableBody`):** Lists every enabled provider reporting on the selected symbol with individual `Provider`, `Status`, `Close`, `v`, `a`, `RSI`, `Regime`, and `Last Update` timestamp. Essential for diagnosing cross-provider discrepancies (e.g., Alpaca IEX vs. Tastytrade DXLink).
- **TradingView Webhook Diagnostic Banner (`detailTvDiagnosticBanner`):** Automatically shown when `TRADINGVIEW` is enabled in `[market_signal_providers]` but no webhook bar has arrived yet for the currently inspected symbol; shows webhook counters and provides one-click jump buttons to symbols that *do* have live TradingView data.
- **Kinematic Diagnosis Banner (`detailPhaseExplanation`):** Plain-English summary of the selected symbol's current quadrant, RSI zone, and alignment state, paired with a **`Test Inject This Symbol`** button that opens `injectModal` pre-populated with `selectedSymbol`.

---

### 3.8 Section 2: Emitted Minute Summaries Feed and Engine Diagnostic Telemetry

Split into a 2-column left log feed and a 1-column right telemetry stack (L19075–19250).

#### Left (2 cols) — Emitted Minute Summaries Log Feed
- Polls `GET /api/minute-summaries` every **6 seconds**, displaying the latest **30** finalized records from `logs/minute-summary-<RUN_ID>.jsonl`.
- **`Refresh Logs` Button:** Forces an immediate fetch of `fetchMinuteSummaries()`.
- **Per-Record `Copy JSON` Button:** Copies the full serialized minute-summary JSON object to the clipboard for debugging or audit sharing.

#### Right (1 col) — Engine Diagnostic Telemetry
| Telemetry Row / Card | Source Field (`/cli/status`) | Interactive Behavior & Meaning |
| :--- | :--- | :--- |
| **Position Monitor** | `position_monitor.status`, `provider`, `last_error_detail` | Shows active broker (`ALPACA` or `TASTYTRADE`) and polling health (`ok`, `error`, `disabled`). |
| **Active Equity Positions** | `position_monitor.active_equity_positions` | Live count of open stock/ETF positions on the broker account. |
| **Active Option Positions** | `position_monitor.active_option_positions` | Live count of open option contracts on the broker account. |
| **Last Telemetry Poll** | `position_monitor.last_poll_utc`, `poll_count`, `active_poll_interval_seconds`, `fast_poll_active`, `next_poll_utc`, `last_poll_duration_ms` | Displays date, time, poll sequence number (`#N`), active cadence (`5s` during RTH open-contract fast polling, otherwise `15s`), and broker round-trip latency (`ms`) of the latest snapshot. |
| **Trading Account Card** | `position_monitor.account` | Displays active `transactionprovider` / environment badge, Account ID/Number, **Available to Invest (Available - Reserve %)** (buffer-adjusted `remaining_investable_budget` across all providers, with raw broker balance/cash/source in tooltip; on Tastytrade, falls through zero `derivative-buying-power` to the first positive balance field), **Balance Invested**, **Today's P/L** (`$ / %`; displays `$0.00 (0.00%)` in neutral slate on weekends, NYSE holidays via Alpaca `get_clock()`, pre-04:00 ET pre-reset, and pre-09:30 ET when holding no equities with zero fills today (`pre_market_options`), audits carried-over option `lastday_price` / `unrealized_intraday_pl` against persisted pre-market/prior-day marks, and falls back to persisted `open_baseline` when broker `last_equity` is stale; row-level `title` tooltips update only on change so hover popups stay visible), **Overall P/L** (`$ / %`; computed from Alpaca `GET /v2/account/portfolio/history` `base_value` on Alpaca or open+closed ledger fallback on Tastytrade), and a footer showing `Trade Cap $...` and `Buf N%`. |
| **Option Buyer (`1m Sync` / `5s Live`) Card** *(Clickable)* | `option_buyer` + `history_summary` (`#optionBuyerSyncTag`) | Displays buyer mode (`LIVE` / `DRY_RUN` / `DISABLED`), active sync cadence tag (`5s Live` vs `1m Sync`), open contract count (excluding `SQQQ Buyer` contracts when `[sqqq_buyer] enabled = true`), aggregate unrealized dollar/percent change, and **Overall**, **Today** (US/Eastern trading-day open count, live buy orders, & unrealized P/L via `today_*`), and **This Run** order counts. **Clicking this card opens `optionDrilldownModal` on the `Open Contracts` tab.** |
| **Last Option Order** | `option_buyer.last_order_contract`, `last_order_utc`, `last_order_reason` (with `history_summary.last_buy_*` fallback) | Most recently submitted (or dry-run simulated) entry contract and trigger reason for `OptionBuyer`, restored chronologically across restarts via `OptionContractHistoryTracker.get_buyer_summary()`. |
| **SQQQ Buyer (`[sqqq_buyer]`) Card** *(Clickable)* | `sqqq_buyer` + `sqqq_tracking_market` (`#hubSqqqBuyer*`, `#wsContractSqqqBuyer*`, `#sqqqBuyer*`) | Dedicated inverse-index card displaying `LIVE` / `DRY_RUN` / `DISABLED`, `tracking_symbol < 0` gate badge (`QQQ < 0 PASS` vs `QQQ >= 0 WAIT`), open contracts & unrealized P/L for `purchase_symbol` (`SQQQ`), **Overall**, **Today**, and **This Run** order counts, plus **Last Order**. **Clicking opens `optionDrilldownModal` focused on open `SQQQ` contracts.** |
| **Option Seller (1m Sync) Card** *(Clickable)* | `option_seller` + `history_summary` | Displays seller mode, closed contract count, aggregate realized dollar/percent P/L, Win/Loss tally, and **Overall**, **Today** (US/Eastern trading-day closed contracts, live sell orders, & color-coded realized P/L via `today_*`), and **This Run** exit counts. **Clicking this card opens `optionDrilldownModal` on the `Closed Contracts` tab.** |
| **Last Sell Order** | `option_seller.last_order_contract`, `last_order_utc`, `last_order_reason` (with `history_summary.last_sell_*` fallback) | Most recently closed (or dry-run simulated) exit contract and exit tier (`profit_target`, `trailing_stop`, `stop_loss`, `rsi_kinematic`), persisted chronologically across restarts and broker reconciliations via `OptionContractHistoryTracker.get_seller_summary()`. |
| **Stop Loss Watches** | `option_seller.stop_loss_watches` | Lists any open contracts currently accumulating a consecutive-minute stop-loss streak (`streak / N`, `pnl_pct`). |
| **Peak Profit Guard** | `option_seller.peak_profit_watches` | Lists open contracts tracked for trailing peak-profit drawdown (`peak_pnl_pct`, `last_pnl_pct`, `drawdown_pct`). |
| **Chart Capture (1m PNG)** | `chart_capture` + **`Start` / `Stop` Toggle (`btnChartCaptureToggle`)** | Shows PNG capture thread state, total captured PNG count, and output directory (`logs/charts`). Clicking the toggle sends `POST /cli/chart-capture` (`{"action": "toggle"}`), immediately starting/stopping the background thread **and** persisting `[chart_capture] enabled` in `lib/parms.ini`. |
| **NASDAQ Market Telemetry Row** | `nasdaq_market` (`telemetryNasdaqRow` / `hubTelemetryNasdaqRow`) | Always visible; shows tracked symbol (`QQQ`), previous trading day's close (`Prev Close`), latest 1m price, signed daily delta (`$ / %`), and prev-close buy-gate state (`GATE PASS` / `GATE BLOCK` / `GATE WAIT` vs. `MONITOR`). Paired with `.nasdaq-panel-chip` across workspace cards and modals. |
| **NASDAQ Intraday Open / Gap-Fade Row** | `nasdaq_market` (`telemetryNasdaqOpenRow` / `hubTelemetryNasdaqOpenRow`) | Always visible alongside `telemetryNasdaqRow`; shows `09:30 Open`, latest 1m price, signed intraday delta from open (`$ / %`), capture source (`open_source`), and `nasdaq_must_be_above_open` gate state (`GATE PASS` / `GATE BLOCK` / `GATE WAIT` vs. `MONITOR`). Paired with `#nasdaqOpenHeaderBadge`, `.nasdaq-open-panel-chip` across every panel/modal, and **`GATE 7` (`nasdaq_open`)** in `Visualize Buy` (`#vizBuyNasdaqOpenChip`; automatically displays **`INVERSE (< 0)`** on `#vizBuyNasdaqChip` and **`IGNORED (SQQQ)`** on `#vizBuyNasdaqOpenChip` when inspecting `[sqqq_buyer] purchase_symbol`). |
| **30-Day RSI Row** | `rsi_30d` (`telemetryRsi30Row`) | Always visible; shows seeded daily 30-day Wilder baseline count and whether the `OptionBuyer` buy gate is `GATE ON (> rsi_30d_min)` or `MONITOR (gate off)`. |
| **Option Chain Strike Analyzer Row** | `telemetryStrikeAnalyzerRow` | Visible only when `[dashboard] strike_analyzer_enabled = true`. Opens `strikeAnalysisModal`. |
| **Connected Feeds** | `connected_providers` & `loaded_providers` | Displays status pills for each configured market-data provider (`ALPACA`, `TASTYTRADE`, `TRADINGVIEW`, `TRADIER`, `TWELVEDATA`, `YAHOOFINANCE`) with live connected/offline coloring and reconnect trigger (`POST /cli/reconnect`). |

---

## 4. Interactive Modals and Deep-Dive Workflows

> **Consistent Close-Button Alignment:** Every interactive modal header (`#injectModal`, `#optionDrilldownModal`, `#dynamicExitRulesModal`, `#closingRulePopupModal`, `#ohShitConfirmModal`, `#optionLogDetailsModal`, `#optionLogsModal`, `#strikeAnalysisModal`, `#findBestModal`, `#analyzeDayModal`, and `#docsModal`) pins its `×` close button (`ml-auto shrink-0`) as a right-aligned flex sibling so wrapping controls never displace `×` onto the left side.

### 4.1 Manual Bar Injection Modal (`injectModal`)

Opened via `+ Inject Bar` (header), `+` (table row), or `Test Inject This Symbol` (inspector).

| Field / Button | Purpose |
| :--- | :--- |
| **Provider Dropdown** | Select target provider (`ALPACA`, `TASTYTRADE`, `TRADINGVIEW`, `TRADIER`, `TWELVEDATA`, `YAHOOFINANCE`). |
| **Symbol Input** | Ticker symbol (auto-uppercased). |
| **Close Price Input** | Numeric synthetic close price. |
| **Submit / Inject Button** | Sends `POST /cli/inject` with `{provider, symbol, price, timestamp: now_utc}`. Enters `MinuteCoordinator.submit(..., source="CLI_MANUAL_INJECT", kind="bar")`, updating live kinematics immediately. |
| **Cancel / Close (`×`)** | Dismisses the modal without submitting. |

### 4.2 Option Buyer and Seller Drilldown Modal (`optionDrilldownModal`)

Opened by clicking either the **Option Buyer (1m Sync)** or **Option Seller (1m Sync)** card in Engine Diagnostic Telemetry (`renderOptionDrilldown`, L23162). Backed by `GET /api/option-history`.

| Control / Section | Description & Intended Use |
| :--- | :--- |
| **`Open Contracts` / `Closed Contracts` Tabs** | Switches between currently held positions (`buyer` view) and completed round-trip trades (`seller` view), including expired option contracts settled at `$0.00` proceeds (`EXPIRED WORTHLESS` badge / `Expired` timestamp) recovered via paginated broker orders, Alpaca `FILL` & `OPEXP` activity ledgers (or Tastytrade Expiration transactions), and past-due OCC expiration dates so lost cost basis is counted in Closed Trades & Realized P/L. |
| **Next Minute Countdown & Status Badges** | Mirrors `optDrilldownMinuteCountdown`, displays active broker (`ALPACA` / `TASTYTRADE`) and broker backfill health badge. |
| **Header `Actions ▾` Dropdown (`#optHeaderActionsMenu`)** | Consolidates **`Sync Broker History`** (`POST /api/option-history/refresh`), **`Buy/Sell Log Details`** (triggering BUY/SELL entries ±3 rows), **`Find Best`** (gated by `[dashboard] findbest = true`), and **`Visualize Trades`** (`openDynamicExitRulesFromDrilldown()`) into a single compact header menu with outside-click and `Escape` dismissal so the modal header stays single-line. |
| **`Visualize Trades` & Live Dynamic Exit Rules Modal (`dynamicExitRulesModal`)** | Accessible from the main header **`Actions ▾`** menu (`#btnHeaderVisualizeParms`), the **jboa Engine Details** panel's **Dynamic Exit Rules** **`Visualize Trades`** button (`openDynamicExitRulesModal()`), the drilldown header's **`Actions ▾`** menu (`#btnOptDrilldownExitMap`), the **Contract Actions** dropdown (`#contractPanelActionsMenu`), the open-contract Dynamic Exit Rules card's **`Actions ▾`** menu (`#optDynCardActionsMenu`), and **right-clicking any scatter marker or replay row inside `Analyze - ratchet`** (`visualizeTradeFromRatchet()`). When opened from the Ratchet chart, displays a **`← Back to Ratchet Chart`** button (`#btnDynExitBackToOrigin`) in the header to return directly to `#analyzeDayModal`. Backed by `exit_rules_config` in `/cli/status`, per-contract `parms_snapshot` records and `1m` `history` + `5s` `fast_history` series in `/api/option-history` (preserved across restarts/`Sync Broker History` and automatically recovered by trade timestamp from `logs/parms_snapshots/` if missing, with a `[RATCHET]` synthetic trajectory fallback built from `/api/analyze-ratchet` when a historical or simulated trajectory is outside recent option-history cache), and full redacted INI snapshots from `/api/parms-snapshot?id=<id>`. Includes clearly separated **`Contract:`** (open/closed contracts plus `No Contract (Thresholds Only)`) and **`Parms:`** (**`At-Trade`** / **`Active parms.ini`**) controls plus **`5s Live:` / `Poll:`** countdown in the header, an emergency **`Oh Shit!`** panic-sell button (`#btnDynExitOhShit`, styled with a trembling octagonal red stop-sign icon and shockwave arcs; completely hidden unless an open contract is selected, opening `#ohShitConfirmModal` before calling `POST /api/option-orders/panic-sell` to cancel any resting open sell orders for that contract and submit a full-position `MARKET` sell while respecting `[option_seller] dry_run`), a **`1m` \| `5s (N)`** resolution toggle (`setDynamicExitMapResolution`), **`Full` \| `15m` \| `5m`** window zoom controls (`setDynamicExitMapWindow`) in `5s` mode so sub-minute ticks expand cleanly across the chart (with `Mm SSs` hold duration and live tick count in the contract banner), and **`Exit Details`** button (`#btnDynExitClosingRule` &rarr; `openClosingRulePopup()`, opening `#closingRulePopupModal` layered above the map with a detailed Tier `0`–`5` rule breakdown, loop attribution, trajectory summary, and matched `/api/option-logs` decision records—or live armed guards for open positions) plus, for **closed contracts**, an inline **`#dynExitQuickExitBadge`** exit-reason summary button immediately to the right of `Exit Details` (`_buildDynExitQuickBadgeHtml()` / `_ensureDynExitQuickSellLogLoaded()` reusing `_parseClosingRuleAnalysis()` and cached `/api/option-logs?stream=SELL` lookups so the triggering tier and rule label are visible without opening the popup) in the chart header. For **closed contracts**, also renders interactive **Closed-Contract Replay** controls (`#dynExitReplayBar`) directly above the chart with **`▶ Replay` / `❚❚ Pause` / `▶ Resume`** (`toggleDynExitReplayPlay()`, auto-selecting **`5s TICKS`** when `fast_history` ticks are available and falling back seamlessly to **`1m FALLBACK`** `1m` bars otherwise), single-step **`◀` / `▶`** buttons (`stepDynExitReplay()`), speed selector (**`1x` \| `2x` \| `5x` \| `10x`** via `setDynExitReplaySpeed()`), timeline scrubber (`#dynExitReplayScrubber`), **`Full`** reset button (`resetDynExitReplay()`), adaptive smooth-FPS striding (`_computeDynExitReplayPace()`, `_nextDynExitReplayIndex()`) that keeps multi-hour/multi-day `2400`-bar & `4800+`-tick replays continuously updating at `40–75ms` frame cadence while always stopping on Break-Even/Ratchet arming, tier triggers, or sharp `≥1.5%` P/L moves, timestamp-preserving `1m` ↔ `5s` scrubbing continuity, a sweeping vertical **playhead line** (`#dynExitReplayPlayhead`) + active halo ring (`#dynExitReplayEndHalo`) + moving dashed **Ratchet / Break-Even stop-floor line** (`#dynExitReplayFloorGroup`) over a ghost full-trade curve (`#dynExitReplayGhostLine`), `O(1)` compact SVG polyline token slicing (`compactTokens` / `compactEndAtIdx`) with background-poll rebuild skipping during active playback, synchronized live updates in the contract banner (Hold, P/L, Peak, DD, Armed/Triggered pill), and per-tick causal **Evaluation Priority Order (Tier 0–5)** badges/notes (`UNARMED`, `RATCHET +X%`, `BE ARMED`, `GRACE`, `STREAK k/N`, `TRIGGERED`) plus gold active-winner ring highlights computed by `_computeDynExitReplayStates()`. Automatically selects the first available open/closed contract as soon as `/api/option-history` arrives and keeps the Contract P/L% curve plotted whenever toggling between a contract's At-Trade snapshot and `Active parms.ini` (auto-restoring the last selected contract if toggled from thresholds-only mode), with an automatic parameter diff summary whenever settings have changed. Renders an interactive SVG P/L% threshold ladder with full descriptive names (`HARD Stop-Loss`, `SOFT Stop-Loss`, `Break-Even`, `Break-Even Floor`, `WALL Profit-Target`, `RSI Take-Profit MIN`, `RATCHET Tier1..N`, `FRI EOD HH:MM ET`, `0-Nm GRACE`, and `Stagnant Zone`), inline `key=<current value>` tags, 5-point star markers strictly for known BUY entry and closed SELL exit points, circle markers (`<circle>`) for open-contract live endpoints, awaiting-bar indicators, and hover crosshairs (`★ Buy` + `● Live` legend for open positions; `★ Buy` + `★ Exit` for closed trades), persistent hover crosshair & readout across polls, Tier `0`–`5` evaluation priority cards (with **Tier 3a** *Dynamic Ratchet Trailing Stop* and **Tier 3b** *Break-Even* broken out into distinct cards & independent cross-highlight groups matching the green Ratchet and cyan Break-Even chart brackets, from `EOD Flatten [Fridays Only · Exit Open Contracts]` through Stagnant Time-Stop), execution loop summary, and config interaction diagnostics. Supports **calm unhighlighted resting state + armed-tier auto-highlight + bidirectional cross-highlighting**: when nothing is armed, selected, or hovered (`!#dynExitMapBody.dyn-has-highlight`), all Tier cards, Execution Loop cards, legend chips, SVG threshold badges/lines, and zone overlays render in a neutral muted slate blueprint so nothing appears artificially highlighted and the contract P/L% trajectory stands out clearly; whenever an inspected contract (or active replay frame) has an armed/active rule (`Dynamic SL GRACE`, `SL_WATCH`, `SL_READY`, `BE_ARMED`, `BE_HOLD_VEL`, `RATCHET_ARMED`, `RATCHET_HOLD_VEL`, `WOULD_EXIT`, or `TRIGGERED`), `_resolveAutoArmedDynHighlight()` automatically illuminates the armed Tier card(s), sub-parameter chip (`grace`, `ratchet`, `breakeven`), and matching left chart zones/lines (`0-Nm GRACE`, Ratchet Tiers, Break-Even, Stop-Loss) in full category color and glow, replaces the upper-left floating rollover overlay (`#dynExitMapLinkPopup`) with a clean status readout in `#dynExitMapHoverReadout` (`ARMED: ... · Click any Tier card or badge to highlight`), disables rollover hover switching (`onDynExitLinkEnter`/`Leave`), and switches to **click-to-highlight** (`SELECTED` + **`Restore Armed`** reset). When no tier is armed, hovering or clicking any Tier card, Execution Loop, chart badge, line, zone, or mini-legend chip illuminates the matching card(s) and chart items in full color with the contextual `#dynExitMapLinkPopup` summary (click to pin), preserving pinned/armed states across live 2.5s polls. Closed and externally-sold trades automatically reconcile both matching broker `buy` and `sell` fills, preserve the earliest true purchase timestamp across restarts, hydrate 1m option/stock bars in the background, and plot accurate hold durations across the X-axis (never collapsing multi-minute holds into a `0m` vertical line). |
| **Dynamic Exit Rules Banner (Open Tab)** | Displayed automatically below the 4 KPI cards on the **Open Contracts** tab whenever `[option_seller] dynamic_rules_mode` is `view_only` or `view_and_act`. Shows mode pill (`VIEW-ONLY (SHADOW)` vs `VIEW & ACT`), live status badge (`UNARMED`, `RATCHET ARMED`, `WOULD EXIT [SHADOW]`, `TRIGGERED`, `BE FLOOR ARMED`, `Dynamic SL WATCH`), static vs dynamic Trailing Stop & Soft Stop-Loss, Breakeven Lock, Vol/Spread multiplier (`xN.NN`, `σ`, `Spr%`), and a compact **`Actions ▾`** dropdown menu (`#optDynCardActionsMenu`, persisting cleanly across 2.5s polls) housing **`Visualize Trades`** and **`Inspect in Find Best`**. Live per-contract chips also appear directly inside the main dashboard's **Option Seller** telemetry panel under **Dynamic Exit Rules**. |
| **Aggregate Summary Banner** | Displays portfolio-level totals across the active tab: **Contracts**, **Total Cost Basis ($)**, **Current Value / Proceeds ($)**, and **Total Value Change ($ & %)** (plus Wins/Losses on Closed tab). |
| **Left Contract List** | Scrollable list of OCC option contracts (e.g., `AAPL261120C00345000`) showing underlying, right (`CALL`/`PUT`), quantity, entry price, latest/exit price, and color-coded P/L badge (`Sold:` or `Expired:` timestamp on Closed tab). Clicking any contract loads its timeline on the right. |
| **Right Per-Contract Interactive SVG Chart** | Plots minute-by-minute option contract price (including `pre_entry_lookback_minutes` pre-entry history, default `390m`) with horizontal Entry Price reference line, Entry/Exit markers, and P/L tooltip on hover. Includes window zoom buttons (`20m`, `1h`, `2h`, `4h`, `6.5h`, `All`) and pan controls (`|<`, `<`, `>`, `Live`). |
| **Minute-by-Minute History + Merged Buy/Sell Log Table** | Compact 12-column ledger pairing tightened valuation columns (`Min`, `Opt`, `Stk`, `Opt Δ`, `Val`, `P/L $`, `P/L %`, `Src`) on the left with per-minute Buy/Sell log columns (`Side`, `Provider`, `Decision`, `Reason / Details`) merged on the right via `GET /api/option-logs`. Analysis and companion watch/hold events align to their evaluated bar `minute` (preventing +1m finalization skew), internal `*_CHAIN_CAPTURED` telemetry is filtered out, execution rows (`ORDER_SUBMITTED`) take priority on fill bars, additional same-minute events render as aligned sub-rows (`HH:MM:SS`), and the modal header pins the `×` close button flush to the right edge. |

### 4.2b Trade-Scoped Buy / Sell Log Details Modal (`optionLogDetailsModal`)

Opened via the always-visible **`Buy/Sell Log Details`** button (`#btnOptDrilldownBuySellLog`) on the Option Buyer or Option Seller panel header (`openOptionLogDetailsFromDrilldown()`). Backed by `GET /api/option-log-details`.

- **Trade Summary Strip:** Displays ticker, OCC contract, entry price, current/exit price, realized/unrealized P/L (`%` & `$`), and row counts for both windows.
- **Same 12-Column Audit Table Format (`Time`, `Side`, `Symbol / Contract`, `Provider`, `RSI`, `30D RSI`, `v`, `a`, `ΔP̂`, `P/L %`, `Decision`, `Reason / Details`):**
  - **BUY TRANSACTION WINDOW:** Highlights the triggering BUY entry (`BUY TRIGGER`, emerald) surrounded by the 3 immediately prior (`-3`, `-2`, `-1`) and 3 immediately subsequent (`+1`, `+2`, `+3`) `option_buyer` log entries for that symbol.
  - **SELL TRANSACTION WINDOW:** Highlights the triggering SELL entry (`SELL TRIGGER`, amber) surrounded by the 3 prior (`-3..-1`) and 3 subsequent (`+1..+3`) `option_seller` log entries for that contract (or notes an open contract when no sell transaction has occurred yet).
- **`Buy/Sell Log` Button (`#btnOptDetailsOpenFullLog`):** Positioned in the modal header (`openOptionLogsFromDetailsModal()`). Opens the full `optionLogsModal` (`z-[70]`) layered cleanly on top, pre-filtered to the trade's underlying symbol and automatically jumped to its buy time (`±5 min` browser-local window, `BUY TIME` row highlight).

### 4.3 Live Option Buy and Sell Decision Log Modal (`optionLogsModal`)

Opened via row **`Buy/Sell Log`** button, Inspector **`Buy/Sell Log`** button, or the **`Buy/Sell Log`** button inside the `Buy/Sell Log Details` modal (`renderOptionLogsPanel`). Backed by `GET /api/option-logs`, which parses the on-disk buyer and seller log files (`logs/option_buyer/*.log`, `logs/option_seller/*.log`).

| Control / Column | Description & Intended Use |
| :--- | :--- |
| **Stream Filter Pills** | `All` · `Buy` · `SQQQ Buyer` · `Sell` — scopes log lines to regular `OptionBuyer`, dedicated `SqqqBuyer` (`buyer_source=SQQQ_BUYER`), `OptionSeller` exits, or all streams (`stream=SQQQ` on `GET /api/option-logs`). Violet `SQQQ` row badges tag `SQQQ_BUYER` rows in both the main table and **Buy/Sell Log Details**. |
| **Decision Filter Pills** | `All Decisions` · `Qualified / Orders` (`BUY`, `SELL`, `QUALIFIED_*`) · `Rejected / Hold` (`REJECTED`, `SKIPPED`, `HOLD`). |
| **Start / Stop Date-Time Filters + Browser TZ Badge + `Today` / `All`** | `#optLogStartInput` and `#optLogStopInput` (`type="datetime-local"`) default to **Today `00:00`** in the **browser's local timezone** (displayed in `#optLogsTzBadge`) with one-click **`Today`** (`setOptionLogTodayFilter()`) and **`All`** (`clearOptionLogTimeFilters()`) controls. Converts local selections to UTC epoch milliseconds (`start_ms` / `stop_ms`) so the backend skips opening older `.log` files (`st_mtime < start_epoch - 60s`), while still supporting open-ended full-history scans when `All` is selected. |
| **Search Input + `Show All` Button** | Filters by ticker, OCC contract, or rejection reason string (e.g., `kinematics_unfavorable`, `spread_too_wide`). Single-letter alphabetic queries (e.g., `V`, `F`, `C`, `T`) match strictly against the record's exact underlying `symbol` / OCC contract root rather than substrings inside `reason` text or multi-letter tickers. `Show All` clears the filter. |
| **`Export JSON` Button** | Exports all currently displayed rows (matching active stream, decision, search, and Start/Stop filters) plus filter metadata, counts, and source log filenames to a pretty-printed, timestamped `.json` file (`jboa-buy-sell-logs[-<FILTERS>]-YYYYMMDD-HHMMSS.json`). |
| **`Refresh Logs` Button** | Re-fetches `/api/option-logs` immediately. |
| **Pagination (`Load +500 Older Rows`)** | Loads the newest **500** matching rows initially (while still displaying exact full-history counts across matching files on every filter pill) and appends an inline **`Load +500 Older Rows`** button (up to **5,000** rows) so opening or polling the modal stays responsive even with tens of thousands of log lines on disk. |
| **Decision Audit Table Columns** | `Time (<BrowserTZ>)` (formatted in browser local time using cached `Intl.DateTimeFormat` timezone info with full local + UTC hover tooltip), `Side` (`BUY`/`SELL` + cyan `15s` badge when `cadence=15s`), `Symbol / Contract`, `Provider`, `RSI`, `30D RSI` (always displayed), `v` (velocity), `a` (acceleration), `ΔP̂` (projected delta), `P/L %` (for exits), `Decision` (compact color-coded badge bounded to `max-w-[130px]` with cyan styling for `PREVIEW_PASS` / `PREVIEW_CONFIRM`, green for `QUALIFIED_*` / orders, rose for `REJECTED`, and amber for `SKIPPED`/`HOLD`, wrapping cleanly at `(` so long tags never stretch rows horizontally), and `Reason / Details` (`w-full` column sitting directly adjacent to `Decision` displaying the exact guardrail code & numeric metrics, with ET entry-window timestamps translated to the browser's timezone on display and raw backend text preserved on hover). `#optLogsScrollContainer` and all filter inputs stay mounted in-place across live 2.5s polls (with an in-flight guard so background polls never cancel an active manual fetch) and preserve both horizontal (`scrollLeft`) and vertical (`scrollTop`) scroll positions. |

### 4.4 Option Chain Strike Analyzer Modal (`strikeAnalysisModal`)

Feature-gated by `[dashboard] strike_analyzer_enabled = true` (`renderStrikeAnalysisModal`, L23639). Backed by `GET /api/strike-analysis?symbol=<SYM>&limit=<N>&force=<bool>`.

- **Controls:** Symbol filter input, Lookback limit selector (`15`, `25`, `50`, `100` recent option-chain captures), and **`Re-analyze`** button (`force=true` bypasses cache).
- **Output:** For each historical entry capture in `logs/optionchains/`, compares surrounding strikes from **`-2 ITM` through `+4 OTM`** across forward holding horizons (**`+5m`**, **`+10m`**, **`+15m`**, **`+30m`**, **`+60m`**, **Actual Exit**, and **Peak**) so quants can verify whether the 2nd-OTM selection rule (`get_pruned_option_chain_*`) is capturing optimal risk-adjusted delta/gamma return.

### 4.4b Find Best — Contract Exit & Parameter Tuning Modal (`findBestModal`)

Feature-gated by `[dashboard] findbest = true` (alias `findbest_enabled = true`, env `FINDBEST_ENABLED`). Opened from the **`Find Best`** button (`#btnOptDrilldownFindBest`) on **both** the **Option Buyer (Open Contracts)** and **Option Seller (Closed Contracts)** panel headers and backed by `GET /api/findbest` (passing `is_open=1` for live open positions).

- **Data Source Switcher & Position Badge:** Clearly distinguishes `OPEN POSITION (LIVE)` (`Buy → Now`, comparing against `Current Mark`) vs `CLOSED TRADE` (`Buy → Sell`, comparing against `Actual Exit`). Analyzes all matching `logs/optionchains/*.json` captures (`bid` → `mid` → `last` → `ask`) and 1-minute tracked contract valuation points (`±60s` boundary tolerance), allowing instant switching between **Combined** (deduplicated per minute, preferring chain snapshots), **Option Chains Only**, and **1m Contract History**. All timestamps render in the **browser's local timezone**.
- **Summary KPI Cards:** Displays **Total Data Points Collected** (chain vs 1m breakdown & breakeven count), **Most Profitable Instance (Peak / MFE)** (exact timestamp, `+Xm` after buy, `%` of hold elapsed, price, P/L `$` & `%`), **Profitable Data Points** (count, `%` of timeframe, overall avg `%` & `$`, median), **Losing Data Points** (count, `%` of timeframe, overall avg `%` & `$`, Worst / MAE timestamp & `%`), and **Exit Efficiency & Peak Kinematics** (capture `%`, profit left on table, post-peak drawdown `%`, peak RSI/`v`/`a`).
- **Dynamic Exit Rules Snapshot & Bar-by-Bar First-Trigger Replay (Peak-Ratcheting + Vol/Spread-Adaptive):** Displays the configured `[option_seller] dynamic_rules_mode` badge (`OFF`, `VIEW-ONLY (SHADOW)`, or `VIEW & ACT`), contract status badge, 4 side-by-side cards comparing Static vs Dynamic Trailing Stop, Adaptive Soft Stop-Loss, Breakeven Profit Lock (`+0.5%`), and Realized 1m Volatility (`σ`) & Spread `%` scaling multiplier (`xN.NN`), an interactive visual **Peak-Ratchet Ladder** highlighting reached/active tiers, and a **causal bar-by-bar replay banner** showing the exact **First Trigger Timestamp**, **Simulated Sell Price (`$X.XX`)**, **Simulated P/L (`%` and `$`)**, and **Dollar / Percentage-Point Delta vs. Actual Exit** (or Current Mark for open trades). The matching trigger row is also highlighted with an amber **`Dynamic EXIT`** badge in the Captured Data Points table.
- **`lib/parms.ini` Tuning Analytics:** Includes deterministic tuning takeaways comparing the trade to live `[option_seller]` / `[option_buyer]` settings, a **Fixed Profit Target Ladder** (`profit_target_pct`), a **Trailing Stop Replay Grid** (`trailing_activation_pct` / `trailing_drawdown_pct` with & without `trailing_require_negative_velocity`), Tier 2 RSI/kinematics & Tier 4 stop-loss/`min_hold_minutes` grace diagnostics, option chain spread/Greeks liquidity averages, and a filterable/sortable per-point timeline table.

### 4.4c Analytics (`#analyzeDayModal`) — Action-First Analysis Workflow

Feature-gated by `[dashboard] analyze_day = true` (alias `analyze_day_enabled = true`, env `ANALYZE_DAY_ENABLED`, strictly `false` by default). Reveals the top-row **`Analytics`** workspace card (`#hubTradeAnalyzerCard` alongside **`Symbol/Option Price Tracker`** and **`Contract Details`** on `#mainHubPanel`, plus `#wsContractBtnAnalyzeDay` inside **Contract Actions**; removed from the Main Header **`Actions ▾`** drop-down list). Opens on an **action-first workflow** (`renderTradeAnalyzerLanding()`, keeping `#tradeAnalyzerParamsBar` hidden until an action requiring parameters is chosen) where the operator selects one of five action cards in the modal body and uses **`← Back to Main Panel`** (`#btnTradeAnalyzerMainPanel`) in the top-right header to return to the Main Hub. Choosing **`Overall analysis`**, **`Analyze – buy side`**, **`Analyze - ratchet`**, or **`Analyze – daily P/L`** updates the modal title to that action (**`Overall Analysis`**, **`Analyze – Buy Side`**, **`Analyze – Ratchet`**, or **`Analyze Daily P/L`**) and reveals **`← Back to Analytics`** (`#btnTradeAnalyzerBack`) in the header to return to the action picker:

- **`Overall analysis`**, **`Analyze – buy side`**, **`Analyze - ratchet`**, and **`Analyze – daily P/L`** reveal `#tradeAnalyzerParamsBar` with their **shared timeframe controls** (`From:` / `Through:` inputs defaulting to today, one-click `Ranges:` presets **`Today`**, **`Last 7d`**, **`Last 30d`**, **`All Trades`**, and `Single Days:` quick chips) plus any **action-specific parameters**:
  - **`Overall analysis`** *(backed by `GET /api/analyze-day?from=YYYY-MM-DD&to=YYYY-MM-DD&parms=...&min_kept_pct=40&objective=total_pnl` with a **`90s`** client timeout and fast shared tuple/LRU simulation cache across solo-group & leave-one-out evaluations, backward-compatible `?date=YYYY-MM-DD`):* Summarizes all closed contracts fully opened and closed within the selected `US/Eastern` date range (including overnight/multi-day holds when spanning multiple days) via Find Best logic. Places a dedicated **`Parms (6/6 · ≥40%) ▾`** trigger (`#btnOpenAnalyzeDayParmsPopup`) immediately after `All Trades (...)` before `| SINGLE DAYS:` in `#analyzeDayQuickDates`, opening **`#analyzeDayParmsSelectModal`** (with all **6 parameter groups / 34 `lib/parms.ini` settings enabled by default**): **`Static Profit & Trailing Exits`**, **`Dynamic Ratchet, Breakeven & Stagnant`**, **`Downside Stop-Loss Geometry`**, **`Macro & Liquidity Entry Gates`**, **`Trading Time Window & EOD Flatten`**, and **`Kinematics Smoothing`**. The popup provides one-click presets (`All On (Default)`, `Exits & Ratchet Only`, `Entries & Timing Only`, `Clear All`), per-group **`Solo`** actions, individual parameter checkboxes with live baseline values and telemetry readiness, a **Min Kept Trades Guardrail** (`40%` default to avoid trivial 0-trade `$0.00` skips), an **Optimization Objective** selector (`total_pnl`, `expectancy`, `risk_adjusted`, `profit_factor`), and a live selection summary bar. Synthesizes a minimal diff of **only changed `lib/parms.ini` settings** among enabled parameters that strictly beat Actual Combined P/L (enforcing safety/realism guardrails: never disabling `stop_loss_enabled` when active, never disabling both `profit_target_enabled` and `trailing_stop_enabled`, and flooring `trailing_drawdown_pct >= max(2.5%, min(max_spread_pct, 4.0%))`), and displays rich attribution feedback: **Parameter Selection & Attribution Feedback** banner with group chips, **MFE Green-Peak Giveback vs. Never-Green** split, **`Exits-Only (0 Skips)`** benchmark, **Parameter Group Impact Breakdown** table (solo-group simulated P/L, $\Delta$ vs Actual, and change counts), per-parameter **Impacted** trade counts & leave-one-out **`Marginal Δ`** attribution, telemetry coverage counts (`NASDAQ`, `30D RSI`, `Spread`, `Smooth`), per-day rollup, and distinct replay trigger badges (`dynamic_ratchet`, `dynamic_breakeven`, `stagnant_exit`, `eod_flatten`, `SKIPPED (NASDAQ|30D RSI|SPREAD|WINDOW)`).
  - **`Analyze – buy side`** *(title **`Analyze – Buy Side`**, backed by `GET /api/analyze-buy?from=YYYY-MM-DD&to=YYYY-MM-DD`):* Scans persisted `logs/minute-summary-*.jsonl` regular-session bars within `[from, to]` (preferring highest-priority providers per `(minute, symbol)`), computes causal same-day forward option-equivalent outcomes (**`+5m`**, **`+10m`**, **`+15m`**, **`+30m`**, **`MFE/MAE`**, **`Win-First`** reaching `>=+3.5%` before `-5.0%`, and **`Immediate-Red`** dropping `<=-3.0%` within 15m without reaching `+3.0%` MFE, scaled by empirical account option beta), and replays candidate `[general]` / `[option_buyer]` gate combinations (`entry_mode`, `rsi_low`, `require_positive_velocity`, `require_projection_alignment`, `oversold_lookback_minutes`, `bounce_rsi_max`, `nasdaq_must_be_positive`, `rsi_30d_enabled`/`rsi_30d_min`, `entry_window_start_et`/`entry_window_end_et`). Renders **5 KPI cards** (`Minute-Summary Bars`, `Baseline Entry Signals`, `Optimal Entry Gate`, `Immediate-Red Risk`, `Executed Trade Audit`), a switchable **`Signal Map (RSI vs Velocity v)`** & **`Time-of-Day Edge (ET)`** SVG chart (`#analyzeBuyChartSvg`) with executed trade star overlays and hover crosshairs, **Optimal Buy Gate Diff** + copyable `[general]`/`[option_buyer]` `lib/parms.ini` snippet + **Top 6 Candidate Schedules**, a **6-tab Minute-Summary Attribution** table (`Regime`, `Forecast / Cross`, `Time of Day (ET)`, `NASDAQ (QQQ)`, `30D RSI Band`, `Symbol`), and an **Entry Gate Audit & Minute-Summary Signals** table auditing executed trades (`KEPT` vs `FILTER (reason)`).
  - **`Analyze - ratchet`** *(title **`Analyze – Ratchet`**, backed by `GET /api/analyze-ratchet?from=YYYY-MM-DD&to=YYYY-MM-DD&scope=trades_only|all_contract_data`):* Shows a compact **`Scope:`** trigger (`#btnOpenRatchetScopeModal`) in `#tradeAnalyzerParamsBar` and opens the dedicated **`Analyze – Ratchet Scope`** pop-up modal (`#analyzeRatchetScopeModal`, exclusive to **`Analyze – Ratchet`**) whenever clicking **`Run Ratchet Analysis →`** (in the staging card, `#tradeAnalyzerParamsBar`, or **`Ratchet →`** in `Analyze Daily P/L`) or clicking the **`Scope:`** button. The pop-up lets the operator pick between **`Trades Only`** (`EXECUTED ROUND-TRIPS` in `[from, to]`) and **`All Contract Data`** (`TRADES + CHAINS + MINUTE-SUMMARY` — all executed trades, open positions, persisted `option_history_prices*.json` caches, captured `logs/optionchains/*.json` trajectories, and `logs/minute-summary-*.jsonl` intraday price windows strictly within the selected `[from, to]` timeframe scaled by empirical account option beta). Evaluates causal `dynamic_rules.py` math across candidate `dynamic_ratchet_tiers` ladders, `dynamic_breakeven_activation_pct`, `dynamic_vol_adapt_enabled`, `dynamic_min_samples`, and `trailing_require_negative_velocity` parameters, displaying KPI cards, copyable `[option_seller]` `lib/parms.ini` diff, top 6 candidate comparison, a filterable **Per-Trajectory Ratchet Replay** table equipped with **per-row chart visibility checkboxes** (defaulting to all rows enabled) plus a **title-bar & column-header enable-all/disable-all checkbox** (`#ratchetSelectAllTitleCheckbox` / `#ratchetSelectAllColCheckbox`) so only checked rows' scatter markers, actual exit links, and intraday minute cloud dots are plotted on the chart, and an interactive **`Visualize Trades`-patterned Ratchet Boundary & Data Scatter SVG plot** featuring a **`Parms:` `What-If (Optimal)` | `In-Place (Baseline)`** toggle (`setRatchetParmsView`, defaulting to **`What-If (Optimal)`** and switching the entire view—KPI cards, active shaded zones, tier boundaries & stacked badges, dashed comparison boundary wall, minute sample cloud, scatter marker/bar positions & outcomes, hover readout, and Per-Trajectory Ratchet Replay table—to the recorded `parms.ini` settings that were in place or active `lib/parms.ini` fallback, while actual recorded broker exits remain plotted as grey `★ Actual Exit` stars rendered in a foreground layer above any overlapping circles/markers and joined to their simulated markers by a higher-contrast dashed comparison link), a **3-way visualization toggle** (**`Drop Floor (Peak vs -DD%)`** default, placing `Peak Profit MFE (%)` left-to-right on X and signed `-DD%` downward from `0%` on Y so **Safe Hold (`>= Floor`)** sits cleanly above the stepped `-eff_dd_pct` ceiling and **Ratchet Exit Trigger Zone (`< Floor`)** sits below, with unarmed `< T1` gray band, horizontal `-1.5%` Min Floor, vertical `BE +X%` arming line, right-side stacked tier callouts, and dashed comparison wall; **`P/L Envelope (Peak vs P/L%)`**, plotting `Peak Profit MFE %` on X vs Exit / Retained P/L % on Y with compound floor curves, dashed comparison floor, and `100% Peak` reference; and **`Trade Bars (Peak vs Kept)`**, sorting trades left-to-right by Peak MFE % with Peak MFE ghost bars, rose drawdown giveback gap, zone-colored solid Kept P/L bars, per-bar minute clouds, outcome markers, foreground `★ Actual Exit` stars, and 4 right-side guide cards), toggleable **`Scale`** presets (**`Focus`**, **`-5%..+25%`**, **`-5%..+50%`**, and **`Full`** with edge-pinned dashed outlier indicators), interactive **data-space pan & zoom** (**mouse-wheel cursor-anchored zoom**, **click-and-drag panning** across X/Y axes, toolbar **`−`** / **`Reset (Z%)`** / **`+`** controls, double-click reset, a pinned top-right **`↺ Reset Chart`** button `#btnRatchetResetChart` inside `#ratchetResetChartSlot` that restores default `Focus` zoom/pan, clears any active trace line, closes marker context menus, and resets the hover readout, adaptive fine decimal/integer gridlines, and clipped boundary geometry so tier callouts remain crisp and pinned on the right), toggleable intraday minute cloud overlay, a live **Exit Totals (`What-If Totals` / `In-Place Totals`) summary strip** (`#ratchetExitReasonTotalsSlot`) aligned to the right of the chart legend row showing per-reason trade counts and net P/L (`Ratchet`, `BE`, `Safe`, `Target`, `Stop/Loss`) dynamically synced to the currently checked rows and active parms mode, hover crosshairs that automatically **highlight the corresponding `★ Actual Exit` star** (rendering an enlarged bright yellow `#fde047` star & halo above overlapping markers, brightening the dashed connecting link, labeling the actual exit `%`, and snapping even off-screen clipped stars to the chart edge) whenever a scatter marker or table row comes into focus, is right-click selected (including hovering items inside overlapping-marker menus), or is actively traced, and a **right-click context popup** (`#ratchetScatterContextMenu`, available on scatter markers/bars—listing overlapping markers when stacked—and on Per-Trajectory Ratchet Replay table rows) with **`Visualize Trade →`** (opening `#dynamicExitRulesModal` focused on the selected trade with **`← Back to Ratchet Chart`**), **`Exit Details →`** (and inline **`Exit`** in overlapping-marker popups, opening `#closingRulePopupModal` via `openExitDetailsFromRatchet()`, which lazily fetches `/api/option-history` when missing so executed trades consistently show their actual `CLOSED TRADE` broker audit alongside the `What-If (Optimal)` / `In-Place (Baseline)` Replay comparison banner, while simulated option-chain / `MinSum` trajectories show the simulated rule evaluation), **`Trace trade ↳`** (sequentially drawing animated dot-to-dot segments in chronological order from entry up to and stopping cleanly on the active simulated/baseline trade exit marker with a brief pause per step, `START`/`END` markers, live step/ET timestamp readout, **`↺ Replay`**, and **`× Clear`** controls across all 3 views), and **`Find Best →`** (when enabled).
  - **`Analyze – daily P/L`** *(title **`Analyze Daily P/L`**, backed by `GET /api/analyze-day?list_dates=1`):* Adds inline **Window** (**`All Days`**, **`Last 10`**, **`From–Through`**) and **Metric** (**`Daily P/L ($)`**, **`Cumulative ($)`**) parameter toggles inside `#tradeAnalyzerParamsBar` (automatically selecting **`From–Through`** whenever a range preset, Single Day chip, or custom date input is adjusted) with a single **`Show Daily P/L Chart →`** CTA button in the staging card (`#btnRunTradeAnalyzerAction` stays hidden in `#tradeAnalyzerParamsBar` since parameter adjustments live-update the chart once plotted). Renders an interactive **Daily Closed-Trade P/L Line Chart** (`#dailyPnlChartSvg`) built directly from the **Single Days** dataset (`available_dates` — closed same-day `US/Eastern` trades per trading day), plotting **P/L Amount ($)** on the left Y-axis against **Trading Day** along the bottom X-axis with zero-split emerald/rose area shading, hover crosshairs, 4 summary KPI cards (Total P/L, Average Daily P/L, Best Day, Worst Day), and a per-day breakdown table with direct **`Overall →`** and **`Ratchet →`** drilldowns.
- **`Visualize Trades`** *(parameter-free, inside the Analytics action picker):* Requires no parameters and immediately opens `#dynamicExitRulesModal` (Section 4.3a) with a **`← Back to Analytics`** return button.

From `v0.1.34` onward, startup/reload and every executed buy/sell automatically persist a content-addressed, secret-redacted full `lib/parms.ini` snapshot in **`logs/parms_snapshots/parms_<hash12>.{json,ini}`** (accessible via `GET /api/parms-snapshot`), and Find Best, Analyze Day, and Analyze - Ratchet display `#<hash8>` provenance badges distinguishing recorded execution-time snapshots from legacy fallback comparisons.

### 4.5 Documentation Viewer Modal (`docsModal`)

Opened via the **`Docs`** button in the top navigation bar (`openDocsModal()`). Backed by the authenticated, path-confined `GET /api/docs` endpoint.

- **Document Discovery (`_resolve_docs_catalog()`):** Scans `DOCS_DIR` (if set via env), `APP_ROOT`, `APP_ROOT/docs`, and parent directory fallbacks (`APP_ROOT/..` and `APP_ROOT/../docs`) for allowlisted `.md` files (`README.md` and `docs/*.md`, including `docs/CHANGELOG.md`), preventing path traversal outside allowed roots. Clicking the header **`vX.Y.Z`** version badge opens `docs/CHANGELOG.md` directly.
- **Two-Pane Interface:** Left sidebar lists discovered Markdown files; right pane renders the selected document safely via an escape-first Markdown renderer (`renderSafeMarkdown`) supporting headings, tables, fenced code blocks, lists, blockquotes, and links.
- **Built-In Mermaid Diagram Rendering with Pan & Zoom (`renderDocsMermaidDiagrams()`, `_attachMermaidPanZoom()`):** Fenced ```` ```mermaid ```` blocks lazily load `mermaid.js` (v11 via jsDelivr with unpkg fallback, `securityLevel: 'strict'`, dark-slate theme) and render crisp vector SVGs inside an interactive pan-and-zoom canvas:
  - **Mouse & Touch Controls:** Click-and-drag to pan, scroll wheel to zoom smoothly around the cursor (`12%`–`800%`), double-click to zoom in (or reset to Fit when deeply zoomed), and two-finger touch pinch-to-zoom.
  - **Header Toolbar:** Per-diagram **`-`**, live **`%`** readout, **`+`**, **`1:1`** (actual 100% readable font size), **`Fit`** (center and fit full diagram), **`Expand` / `Collapse`** (near-fullscreen overlay with `+`/`-`/`0`/`1`/`Esc` keyboard shortcuts), and **`Source` / `Diagram`** toggle button.
  - **Offline & Error Fallback:** When the browser is offline or a diagram fails to parse, the viewer automatically falls back to displaying the raw escaped Mermaid code block cleanly.

---

## 5. Profit and Loss Calculation and Position Tracking Formulas

All open and closed P/L figures displayed in the dashboard header telemetry cards and `optionDrilldownModal` are computed server-side in `multiStreamRSI.py :: OptionContractHistoryTracker` so UI and logs remain 100% consistent:

### Per-Contract Point Calculation (`_build_point`, L3084–3087)
Let $P_{\text{entry}}$ be the fill/entry price, $P_t$ be the current/exit mark price, $Q$ be contract/share quantity, and $M$ be the contract multiplier ($M = 100.0$ for options, $M = 1.0$ for equities):

$$\text{cost\_basis} = \text{round}\!\left(P_{\text{entry}} \times Q \times M,\; 2\right)$$

$$\text{market\_value} = \text{round}\!\left(P_t \times Q \times M,\; 2\right)$$

$$\text{pnl\_dollars} = \text{round}\!\left(\text{market\_value} - \text{cost\_basis},\; 2\right)$$

$$\text{pnl\_pct} = \begin{cases} \text{round}\!\left(\dfrac{P_t - P_{\text{entry}}}{P_{\text{entry}}} \times 100.0,\; 2\right) & \text{if } P_{\text{entry}} > 0 \\ 0.0 & \text{otherwise} \end{cases}$$

### Open Portfolio Aggregate (`get_buyer_summary`, L5764)
$$\text{total\_cost} = \sum_{i \in \text{open}} \text{cost\_basis}_i, \qquad \text{total\_val} = \sum_{i \in \text{open}} \text{market\_value}_i$$

$$\text{total\_pnl} = \sum_{i \in \text{open}} \text{pnl\_dollars}_i, \qquad \text{total\_pct} = \text{round}\!\left(\frac{\text{total\_pnl}}{\text{total\_cost}} \times 100.0,\; 2\right) \quad (\text{when } \text{total\_cost} > 0)$$

### Closed Realized Aggregate (`get_seller_summary`, L5813)
$$\text{total\_cost} = \sum_{j \in \text{closed}} \text{cost\_basis}_j, \qquad \text{total\_proc} = \sum_{j \in \text{closed}} \text{proceeds}_j$$

$$\text{total\_pnl} = \sum_{j \in \text{closed}} \text{total\_pnl\_dollars}_j, \qquad \text{total\_pct} = \text{round}\!\left(\frac{\text{total\_pnl}}{\text{total\_cost}} \times 100.0,\; 2\right)$$

$$\text{wins} = \left|\{j : \text{pnl}_j > 0\}\right|, \qquad \text{losses} = \left|\{j : \text{pnl}_j < 0\}\right|$$

### Trading Account Card Formulas (`extract_account_snapshot`)
- **Buffer-Adjusted Available to Invest (`Available to Invest (Available - Reserve %)` on UI for all providers):** Let $A_{\text{raw}}$ be the broker's raw available balance (on Tastytrade, the first strictly positive field in `derivative-buying-power` → `equity-buying-power` → `cash-available-to-withdraw` → `cash-balance` → `buying_power`), $I$ be `balance_invested`, and $w$ be `[option_buyer] invest_buffer_withhold_pct`:
  $$\text{max\_investable} = (A_{\text{raw}} + I)\cdot\left(1 - \frac{w}{100}\right), \qquad \text{Available to Invest (UI)} = \max\!\left(0,\; \min\!\left(A_{\text{raw}},\; \text{max\_investable} - I\right)\right)$$
- **Today's P/L:** Uses broker `equity - last_equity` during active US/Eastern trading sessions. On weekends (`Sat`/`Sun`), NYSE holidays (via Alpaca `get_clock()`, cached 60s), weekdays prior to `04:00 ET` (`pre_session_reset`), and weekdays prior to `09:30 ET` when zero equities are held and zero fills/closes occurred today (`pre_market_options`), displays `$0.00 (0.00%)` in neutral slate. Persists pre-market/prior-day closing equity & option marks (`open_baseline` / `open_opt_marks` in `logs/account_day_baseline_<scope>.json`, bootstrapped from `logs/positions/*-POSITIONS-*.log` and `option_history` / Alpaca `portfolio/history` on restart) and audits both broker `last_equity` and carried-over option `lastday_price` / `unrealized_intraday_pl` against those marks—preventing both Alpaca Paper overnight rollover omissions (`raw_sess_pl == balance_invested`) and stale broker `lastday_price` quotes on inactive/carried options from skewing `Today's P/L` once RTH opens. Row-level hover tooltips (`_applyTip`) only update `.title` on the value span and its parent row when text changes so 2.5s telemetry refreshes never dismiss native browser tooltips.
- **Overall P/L:** On Alpaca, fetches `GET /v2/account/portfolio/history?period=all&timeframe=1D` (cached 300s) and computes `equity - base_value` and `((equity - base_value) / base_value) * 100`. On Tastytrade (or if portfolio history is unavailable), falls back to `open_unrealized_pl + closed_realized_pl`.

---

## 6. Client Polling Cadence, API Synchronization and Error States

| Timer / Loop | Interval | Endpoint(s) Called | Behavior & Graceful Degradation |
| :--- | :--- | :--- | :--- |
| **`fetchAllData()`** | **2,500 ms** (`2.5s`) | `GET /cli/status`<br>`GET /api/kinematics` *(in `1m` mode or initial/manual load)*<br>`GET /api/option-history` *(when contracts/exit view open)*<br>`GET /api/option-logs` *(when logs modal open)* | Updates KPI cards, 4-Quadrant Matrix, Instruments Table, Telemetry cards, Bottom Inspector, and open modals while diff-skipping unchanged tables and preserving scroll positions. Transient network errors are caught silently without clearing the last snapshot. |
| **`_fetchTracker5sSnapshot()` (`_tracker5sTimer`)** | **5,000 ms** (`5.0s`, active when `5s` toggle selected) | `GET /api/kinematics?include_live_ticks=1&_ts=<ms>`<br>`GET /api/kinematics/history?...&include_live_ticks=1&_ts=<ms>` *(stale >= 4.5s)* | Runs on its own non-blocked 5-second interval independent of slow option-history/log polls and merges DXLink `Trade`/`Quote` live ticks (`tick_time_utc`) with timestamp-aware precedence over finalized bars and cached history. |
| **`fetchMinuteSummaries()`** | **6,000 ms** (`6.0s`) | `GET /api/minute-summaries` | Refreshes the 30-record minute-summary JSONL feed. |
| **`updateCountdown()`** (L19880, L23910) | **1,000 ms** (`1.0s`) | Local clock + `serverClockOffsetMs` | Keeps `Next Minute` countdown accurate even if browser and RHEL host clocks differ. |
| **`_checkInactivityTimeout()`** (L19548) | **5,000 ms** (`5.0s`) | Local `localStorage` check → `POST /auth/logout` on timeout | Automatically locks the session across all open browser tabs when idle beyond `DASHBOARD_INACTIVITY_TIMEOUT_MINUTES`. |
| **Activity Heartbeat** | **20,000 ms** throttled | `POST /auth/heartbeat` | Extends server-side session activity window on active pointer/keyboard interaction. |
| **HTTP `401` / `403` / `503` Handling** | Event-driven | All `/api/*` & `/cli/*` fetches | `401` triggers immediate redirect to `/login`; `403` on `/api/strike-analysis` displays the feature-toggle disabled notice; `503` on option history shows `"Option history tracker unavailable"`. |

---

## 7. React and TypeScript Companion Application (`src/`, Vite Port 3000)

The React/TypeScript single-page application in `/src/` (title **"Pine Script Alert Studio"** in `src/App.tsx`) runs on Vite (`port: 3000`, `host: 0.0.0.0`) as an interactive Pine Script generator, TradingView webhook architect, and `multiStreamRSI.py` reference workbench.

### 7.1 Component Hierarchy and Data Flow

```mermaid
flowchart TD
    Main["src/main.tsx"] --> App["src/App.tsx\nState: activeTab (8 tabs, hash-synced)"]

    App -->|tab: multistream_rsi| MSR["MultiStreamRSIViewer.tsx\nFetches /multiStreamRSI.py via Vite plugin"]
    App -->|tab: merged_21| M21["Merged21ScriptViewer.tsx"]
    App -->|tab: watchlist_script| WSG["WatchlistScriptGenerator.tsx"]
    App -->|tab: overview| RLS["RateLimitSimulator.tsx"]
    App -->|tab: overview| CT["ComparisonTable.tsx"]
    App -->|tab: setup_guide| SG["SetupGuide.tsx"]
    App -->|tab: batched_script| BSG["BatchedScriptGenerator.tsx"]
    App -->|tab: python_backend| PR["PythonReceiver.tsx"]
    App -->|tab: payload_test| PI["PayloadInspector.tsx"]

    M21 --> PS["src/data/pineScripts.ts"]
    WSG --> PS
    BSG --> PS

    M21 & WSG & BSG & PR & MSR --> CV["CodeViewer.tsx\n(Copy / Download / Syntax Display)"]
```

### 7.2 Tab-by-Tab and Component Reference

Root state in `src/App.tsx` (398 lines) maintains `activeTab: TabId` synchronized with `window.location.hash` (defaulting to `'multistream_rsi'`).

| Tab ID (`App.tsx`) | Component File | Key Props & State | Interactive Features & Intended Use |
| :--- | :--- | :--- | :--- |
| `multistream_rsi` | `src/components/MultiStreamRSIViewer.tsx` (1,620 lines) | Fetches `/multiStreamRSI.py` via `fetch()` on mount; local tab/filter/copy state. | Interactive visual explorer and source-code browser for `multiStreamRSI.py`, featuring downloadable script export, kinematics architecture breakdown, and live code viewer. |
| `merged_21` | `src/components/Merged21ScriptViewer.tsx` (112 lines) | Uses `generateMerged21SymbolScript()` from `src/data/pineScripts.ts`; renders `CodeViewer`. | Generates a single consolidated TradingView Pine Script v5 indicator monitoring 21 target equities simultaneously in one alert payload. |
| `watchlist_script` | `src/components/WatchlistScriptGenerator.tsx` (163 lines) | Symbol-list editor state; calls `generateWatchlistScript()`; renders `CodeViewer`. | Generates customizable multi-symbol watchlist Pine scripts tailored to the user's `[symbols] target_symbols` list. |
| `overview` | `src/components/RateLimitSimulator.tsx` (296 lines) + `src/components/ComparisonTable.tsx` (108 lines) | Interactive symbol count, timeframe, and alert-batching sliders. | Simulates TradingView's alert rate limits (alerts/3m) vs. batching strategies and compares single-symbol, watchlist, and merged-21 alert architectures. |
| `setup_guide` | `src/components/SetupGuide.tsx` (266 lines) | Step-by-step interactive checklist state. | Guides operators through configuring TradingView alerts, webhook URLs, `X-Webhook-Token` payloads, and connecting to port `5000`. |
| `batched_script` | `src/components/BatchedScriptGenerator.tsx` (136 lines) | Batch size & symbol group selectors; calls `generateBatchedScript()`; renders `CodeViewer`. | Splits larger symbol universes into rate-limit-safe Pine Script batches. |
| `python_backend` | `src/components/PythonReceiver.tsx` (219 lines) | Renders `CodeViewer` with reference Flask webhook receiver code. | Documents the minimal Flask `/webhook` JSON ingestion contract expected by `TradingviewProvider`. |
| `payload_test` | `src/components/PayloadInspector.tsx` (226 lines) | Editable JSON payload editor + validation result state. | Validates sample TradingView webhook payloads against the required `symbol`, `close`, `timestamp`, and optional `rsi` fields before going live. |
| *(Shared)* | `src/components/CodeViewer.tsx` | `CodeViewerProps`: `{ code: string; language?: string; filename: string; title?: string; badge?: string }` | Standardized syntax display box with one-click **Copy to Clipboard** and **Download File** buttons. |

### 7.3 Vite Static Bridge (`serveRootPythonPlugin`)

Defined in `/vite.config.ts`, the custom Vite plugin `serveRootPythonPlugin()`:
1. **Dev Server Middleware:** Intercepts HTTP `GET /multiStreamRSI.py` and streams the root `/multiStreamRSI.py` file directly with `Content-Type: text/plain; charset=utf-8` and `Cache-Control: no-store`.
2. **Production Build Hook (`closeBundle`):** Copies `/multiStreamRSI.py` into `/dist/multiStreamRSI.py` so the React companion app can serve and download the latest Python engine file identically in production builds.
