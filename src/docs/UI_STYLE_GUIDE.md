<div align="center">

# JBOA-RSI UI STYLE GUIDE & VISUAL COMPONENT CATALOG

### Design Tokens, Color Semantics, Component Patterns & Visual Examples Across Port 5001 & Port 3000

**Document ID:** `JBOA-RSI-DOC-06`  
**Scope:** Live Operational Dashboard (`lib/multistream/templates/*`, Port `5001`), Multi-Instance Owner Branding (`admin_server.py`), SVG Charts, Modals, & Pine Script Companion Studio (`/src/`, Port `3000`)  
**Source Anchors:** `dashboard.html`, `dashboard.css`, `login.html`, `app.js`, `charts.js`, `trade_modals.js`, `analytics_modals.js`, `admin_server.py`, `src/index.css`, `src/App.tsx`  
**Audience:** UI Contributors, Quantitative Developers, & Operators Inspecting Status/Action Semantics

</div>

**Navigation:** [Overview (`README.md`)](../README.md) · [Changelog (`CHANGELOG.md`)](./CHANGELOG.md) · [Trading Algorithms & Risk](./TRADING_ALGORITHMS_AND_RISK.md) · [Option Buyer Guide](./OPTION_BUYER_GUIDE.md) · [Option Seller & Stop-Loss Guide](./OPTION_SELLER_AND_STOP_LOSS_GUIDE.md) · [Frontend Dashboard](./FRONTEND_DASHBOARD.md) · **UI Style Guide** · [Deployment & Operations](./DEPLOYMENT_AND_OPERATIONS.md) · [Configuration & API Reference](./CONFIGURATION_AND_API_REFERENCE.md)

---

## Table of Contents

1. [Core Canvas, Elevation & Color Semantics](#1-core-canvas-elevation--color-semantics)
2. [Typography, Monospace Rules & Custom Scrollbars](#2-typography-monospace-rules--custom-scrollbars)
3. [Multi-Instance Owner Branding (`owner - provider`)](#3-multi-instance-owner-branding-owner---provider)
4. [Main Hub Navigation Cards vs. Display Panels](#4-main-hub-navigation-cards-vs-display-panels)
5. [Display-Type Data Fields (`TZ: PST`) & Telemetry Strips](#5-display-type-data-fields-tz-pst--telemetry-strips)
6. [Push Buttons, Toggle Groups & Urgency Controls](#6-push-buttons-toggle-groups--urgency-controls)
7. [Contextual `Actions ▾` Drop-Down Menus](#7-contextual-actions--drop-down-menus)
8. [Runtime-Dynamic Status Pills vs. Startup Config Tags](#8-runtime-dynamic-status-pills-vs-startup-config-tags)
9. [4-Quadrant Phase Cards, Tables & Decision Badges](#9-4-quadrant-phase-cards-tables--decision-badges)
10. [Modal Z-Index Stack, Cross-Highlights & Pickers](#10-modal-z-index-stack-cross-highlights--pickers)
11. [Chart, SVG & Mermaid Canvas Color Palettes](#11-chart-svg--mermaid-canvas-color-palettes)
12. [React/TypeScript Companion Studio (`src/`, Port 3000)](#12-reacttypescript-companion-studio-src-port-3000)

---

> **How to Read Visual Examples in This Guide:** Every style section below includes a **Visual Specimen Diagram** rendered with JBOA-RSI's exact dark-slate Tailwind/CSS hex colors (`#080d19`, `#020617`, `#0f172a`, `#1e293b`, `#22d3ee`, `#6366f1`, `#10b981`, `#f59e0b`, `#f43f5e`, `#38bdf8`, `#c084fc`), dashed vs. solid borders, and corner radii directly inside the dashboard's **Docs** viewer (`#docsModal`) — click **Expand** on any diagram to inspect full size — alongside compact ASCII wireframes and verbatim CSS/Tailwind definitions.

---

## 1. Core Canvas, Elevation & Color Semantics

### Global Color Law: The Cyan Interactive Invariant

All templates under `lib/multistream/templates/` obey one non-negotiable visual invariant:

* **Cyan (`cyan-300` / `cyan-400` / `cyan-500`) is reserved strictly for interactive controls:** push buttons, hover highlights on `Actions ▾` triggers, form/date focus rings, active mutual-exclusion toggle buttons, and actionable links.
* **Non-interactive telemetry uses neutral or semantic colors (`slate`, `indigo`, `emerald`, `amber`, `rose`, `blue`, `sky`, `purple`):** operators can scan any dense dashboard view and know instantly what is clickable (cyan) versus read-only status/profit/warning telemetry (semantic non-cyan).

### Visual Specimen: Surface Elevation & Color Palette

```mermaid
flowchart TB
    classDef canvas fill:#080d19,stroke:#1e293b,stroke-width:2px,color:#f1f5f9
    classDef deep fill:#020617,stroke:#334155,stroke-width:1px,color:#e2e8f0
    classDef card fill:#0f172a,stroke:#334155,stroke-width:1px,color:#f8fafc
    classDef chip fill:#1e293b,stroke:#475569,stroke-width:1px,color:#f1f5f9

    classDef cyanAct fill:#083344,stroke:#06b6d4,stroke-width:1.5px,color:#67e8f9
    classDef indigoSem fill:#1e1b4b,stroke:#6366f1,stroke-width:1.5px,color:#a5b4fc
    classDef emeraldSem fill:#022c22,stroke:#10b981,stroke-width:1.5px,color:#6ee7b7
    classDef amberSem fill:#451a03,stroke:#f59e0b,stroke-width:1.5px,color:#fcd34d
    classDef roseSem fill:#4c0519,stroke:#f43f5e,stroke-width:1.5px,color:#fda4af
    classDef blueSem fill:#172554,stroke:#3b82f6,stroke-width:1.5px,color:#93c5fd
    classDef purpleSem fill:#2e1065,stroke:#a855f7,stroke-width:1.5px,color:#d8b4fe

    subgraph SURFACES["Surface Elevation Stack (Back → Front)"]
        direction LR
        S0["Body Canvas<br/>#080d19<br/>bg-[#080d19]"]:::canvas --> S1["Deep Surface / Modals<br/>#020617<br/>bg-slate-950"]:::deep --> S2["Panels & Hub Cards<br/>#0f172a<br/>bg-slate-900/65"]:::card --> S3["Data Chips & Inputs<br/>#1e293b<br/>bg-slate-800/70"]:::chip
    end

    subgraph SEMANTICS["Semantic Color Roles"]
        direction LR
        C_ACT["CYAN #06b6d4 / #67e8f9<br/>Interactive Controls ONLY<br/>Buttons, Toggles, Menus"]:::cyanAct
        C_IND["INDIGO #6366f1 / #a5b4fc<br/>Structure, Run IDs,<br/>Active Counts, Smooth MA"]:::indigoSem
        C_EM["EMERALD #10b981 / #6ee7b7<br/>Bullish, Profit, LIVE,<br/>Ratchet Safe, Buy Now"]:::emeraldSem
        C_AM["AMBER #f59e0b / #fcd34d<br/>Closed Trades, Decel Bear,<br/>Ratchet Exit, Shadow/Warn"]:::amberSem
        C_RO["ROSE #f43f5e / #fda4af<br/>Bearish, Loss, Overbought,<br/>SL Watch, Panic Sell"]:::roseSem
        C_BL["BLUE #3b82f6 / #93c5fd<br/>BUY Tag, Decel Bull,<br/>Ratchet Armed, BE Lock"]:::blueSem
        C_PR["PURPLE #a855f7 / #d8b4fe<br/>RSI(14) Series Line,<br/>30D RSI Filter Value"]:::purpleSem
    end
```

### Canonical Surface & Text Tokens

| Surface / Role | Tailwind Classes / Hex | Opacity & Border Token | Where Used |
| :--- | :--- | :--- | :--- |
| **Page Canvas** | `bg-[#080d19]` `text-slate-100` | `selection:bg-indigo-500 selection:text-white` | `dashboard.html`, `login.html` (`<body>`) |
| **Sticky Top Header** | `bg-slate-900/80 backdrop-blur` | `border-b border-slate-800/80` (dark-boosted `rgba(100,116,139,0.70)` via `dashboard.css`) | `<header>` on Port `5001` (`z-40`) |
| **Navigable Hub Cards** | `bg-slate-900/60 hover:bg-slate-900/90` | `border border-slate-500/75 hover:border-*-300 rounded-2xl p-5` + outer glow halo | `#hubTrackerCard`, `#hubContractsCard`, `#hubTradeAnalyzerCard`, `#hubLegacyCard` |
| **Static Display Panels** | `bg-slate-900/65` | `border border-slate-500/75 rounded-2xl p-5` | `#hubAccountDetailsPanel`, `#hubEngineDetailsPanel` |
| **Nested Dark Sub-Cards** | `bg-slate-950/60` or `bg-slate-950/70` | `border border-slate-800/80 rounded-xl` (dark-boosted `rgba(100,116,139,0.70)` via `dashboard.css`) | Engine Buyer/Seller cards, Next-Step Projection, 3-Panel Chart box |
| **Data Field Rows / Chips** | `bg-slate-800/70` | `border border-slate-700/60 rounded-lg` | `TZ: PST`, Account balance rows, Stop-Loss / Peak Guard / 30D RSI rows |
| **Modal Backdrop Overlay** | `bg-black/75` or `bg-black/80` | `backdrop-blur-sm` | All modal overlays (`z-[50]` through `z-[85]`) |

---

## 2. Typography, Monospace Rules & Custom Scrollbars

### Visual Specimen: Type Scale & Alignment

```mermaid
flowchart LR
    classDef typBox fill:#0f172a,stroke:#334155,stroke-width:1px,color:#e2e8f0
    classDef labelBox fill:#020617,stroke:#475569,stroke-width:1px,color:#94a3b8

    T1["H1 Brand Header · Plus Jakarta Sans<br/>16px · font-bold · text-white · tracking-tight"]:::typBox
    T2["H2 Hub Card Title · Plus Jakarta Sans<br/>18px · font-bold · text-white"]:::typBox
    T3["KPI Hero Numeric · JetBrains Mono<br/>24-30px · font-extrabold · tabular-nums"]:::typBox
    T4["Data Field / Row · Sans Label + Mono Val<br/>12px Label text-slate-400 · Val font-semibold"]:::typBox
    T5["Pills / Buttons / Micro Tags · Mono<br/>9.5-10px · uppercase/semibold · whitespace-nowrap"]:::labelBox

    T1 --- T2 --- T3 --- T4 --- T5
```

### Canonical Font & Scrollbar Definitions (`dashboard.css`)

```css
body { font-family: 'Plus Jakarta Sans', sans-serif; }
code, pre, .mono { font-family: 'JetBrains Mono', monospace; }
::-webkit-scrollbar { width: 6px; height: 6px; }
::-webkit-scrollbar-track { background: rgba(15, 23, 42, 0.6); }
::-webkit-scrollbar-thumb { background: rgba(51, 65, 85, 0.8); }
::-webkit-scrollbar-thumb:hover { background: rgba(99, 102, 241, 0.8); }
```

| Typographic Tier | Utility Classes | Usage Rule |
| :--- | :--- | :--- |
| **Header App Title** | `text-sm sm:text-base font-bold tracking-tight text-white` | Main app title (`RSI & Price Kinematics Engine`) |
| **Subtitles & Descriptions** | `text-[11px] text-slate-400` or `text-xs text-slate-400` | Panel descriptions, card copy |
| **KPI Hero Numbers** | `text-2xl sm:text-3xl font-extrabold mono` (+ `tabular-nums`) | Online providers, Peak `ΔRSI`, Peak `ΔP`, Max Accel, P/L totals |
| **Field Labels** | `text-slate-400` (`text-xs` or `text-[11px]`) | Left side of `Label: Value` strips and telemetry rows |
| **Numeric & Time Readouts** | `mono font-semibold tabular-nums` | Prices, RSI, velocities, timestamps, countdowns (`Prevents layout jitter`) |
| **Buttons, Badges & Tags** | `text-[10px] mono font-semibold whitespace-nowrap` | Standard push buttons, runtime status pills, dashed config tags |
| **Section Overlines** | `text-[11px] font-bold uppercase tracking-wider text-slate-400` | `NEXT-STEP PROJECTION`, `3-PANEL SYNCHRONIZED KINEMATIC CROSSOVER` |

---

## 3. Multi-Instance Owner Branding (`owner - provider`)

When multiple instances run concurrently (e.g., `billt - alpaca` on `:5001` vs. `jboa-new - alpaca` on `:6001`), `_build_instance_owner_template_vars(owner, transaction_provider)` (`lib/multistream/web/admin_server.py`) deterministically hashes `owner - provider` via SHA-256 into one of **6 distinct owner color accents** applied simultaneously to the top viewport stripe, header identity badge, login card badge, and `<title>` prefix (`[<owner> - <provider>]`).

### Visual Specimen: Dual-Instance Branding Contrast

```mermaid
flowchart TB
    classDef stripeBlue fill:#3b82f6,stroke:#60a5fa,stroke-width:1px,color:#ffffff
    classDef stripeAmber fill:#f59e0b,stroke:#fbbf24,stroke-width:1px,color:#020617
    classDef badgeBlue fill:#172554,stroke:#60a5fa,stroke-width:1.5px,color:#bfdbfe
    classDef badgeAmber fill:#451a03,stroke:#fbbf24,stroke-width:1.5px,color:#fde68a
    classDef dashTag fill:#0f172a,stroke:#64748b,stroke-width:1.2px,stroke-dasharray:4 3,color:#cbd5e1

    subgraph INST1["Instance 1 — :5001 (Example Theme: Blue/Sky/Indigo)"]
        ST1["━━━━ 4px Top Gradient Stripe (from-blue-500 via-sky-400 to-indigo-500) ━━━━"]:::stripeBlue
        HB1["● billt - alpaca (Header Badge: rounded-md bg-blue-500/15)"]:::badgeBlue
        PT1["billt - alpaca (Sub-Panel Tag: border-dashed border-slate-500/75)"]:::dashTag
    end

    subgraph INST2["Instance 2 — :6001 (Example Theme: Amber/Yellow/Orange)"]
        ST2["━━━━ 4px Top Gradient Stripe (from-amber-500 via-yellow-400 to-orange-500) ━━━━"]:::stripeAmber
        HB2["● jboa-new - alpaca (Header Badge: rounded-md bg-amber-500/15)"]:::badgeAmber
        PT2["jboa-new - alpaca (Sub-Panel Tag: border-dashed border-slate-500/75)"]:::dashTag
    end
```

### Canonical `_INSTANCE_OWNER_THEMES` Rotation (`admin_server.py`)

| Index (`digest[0] % 6`) | Top Stripe Gradient (`h-1 w-full bg-gradient-to-r`) | Header Badge (`rounded-md px-2.5 py-0.5 text-[11px]`) | Leading Dot |
| :---: | :--- | :--- | :--- |
| `0` | `from-blue-500 via-sky-400 to-indigo-500` | `bg-blue-500/15 text-blue-200 border-blue-400/40` | `bg-blue-400` |
| `1` | `from-amber-500 via-yellow-400 to-orange-500` | `bg-amber-500/15 text-amber-200 border-amber-400/40` | `bg-amber-400` |
| `2` | `from-emerald-500 via-teal-400 to-emerald-600` | `bg-emerald-500/15 text-emerald-200 border-emerald-400/40` | `bg-emerald-400` |
| `3` | `from-fuchsia-500 via-purple-400 to-indigo-500` | `bg-fuchsia-500/15 text-fuchsia-200 border-fuchsia-400/40` | `bg-fuchsia-400` |
| `4` | `from-violet-500 via-indigo-400 to-blue-500` | `bg-violet-500/15 text-violet-200 border-violet-400/40` | `bg-violet-400` |
| `5` | `from-sky-500 via-blue-400 to-indigo-500` | `bg-sky-500/15 text-sky-200 border-sky-400/40` | `bg-sky-400` |

> **Design Distinction:** The **Header Identity Badge** (`__INSTANCE_OWNER_HEADER_BADGE_HTML__`) uses the instance's hashed theme color + glowing dot to separate browser windows at a glance, whereas **in-panel owner tags** (`__INSTANCE_OWNER_PANEL_TAG_HTML__` inside Engine Details, 4-Quadrant Matrix, Inspector, and Analytics modal) intentionally render as a neutral **dashed Startup Config Tag** (`border-dashed border-slate-500/75`) so they never compete with live status pills or P/L deltas.

---

## 4. Main Hub Navigation Cards vs. Display Panels

The Main Hub (`#mainHubPanel`) separates **clickable workspace cards** (top 12-column row) from **static display panels** (bottom 12-column row).

### Visual Specimen: Actionable Card vs. Display Panel

```mermaid
flowchart LR
    classDef hubCard fill:#0f172a,stroke:#06b6d4,stroke-width:1.8px,color:#f8fafc
    classDef cyanBtn fill:#083344,stroke:#06b6d4,stroke-width:1px,color:#67e8f9
    classDef dispPanel fill:#0f172a,stroke:#475569,stroke-width:1.5px,color:#f8fafc
    classDef subBtn fill:#020617,stroke:#06b6d4,stroke-width:1px,color:#cbd5e1

    subgraph CARD["Actionable Hub Card (button.rounded-2xl · p-5)"]
        direction TB
        C_HEAD["Workspace Eyebrow (indigo/amber/emerald)<br/>Card Title + Description"]:::hubCard
        C_OPEN["Open → (Cyan Push Badge)"]:::cyanBtn
        C_FOOT["4-Metric Summary Strip<br/>(border-t border-slate-800/80)"]:::hubCard
        C_HEAD --> C_OPEN --> C_FOOT
    end

    subgraph PANEL["Static Display Panel (section.rounded-2xl · p-5)"]
        direction TB
        P_HEAD["Panel Title + Startup Tags / Runtime Pills<br/>(Border stays slate-700/90 on hover)"]:::dispPanel
        P_ROWS["Read-Only Key/Value Rows<br/>(bg-slate-800/70 rounded-lg)"]:::dispPanel
        P_SUB["Nested Interactive Sub-Cards / Visualize Trades<br/>(Focused Cyan Hover on Child Only)"]:::subBtn
        P_HEAD --> P_ROWS --> P_SUB
    end
```

### Canonical Card & Panel Matrix

| Component | Element & ID | Resting Border | Hover Accent | Header Eyebrow | Focus Ring |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Symbol/Option Tracker** | `<button id="hubTrackerCard">` | `border-slate-500/75` | `hover:border-cyan-300` + cyan glow halo | `text-indigo-300` | `focus-visible:ring-cyan-300` |
| **Contract Details** | `<button id="hubContractsCard">` | `border-slate-500/75` | `hover:border-amber-300` + amber glow halo | `text-amber-400` | `focus-visible:ring-amber-300` |
| **Analytics** | `<button id="hubTradeAnalyzerCard">` | `border-slate-500/75` | `hover:border-emerald-300` + emerald glow halo | `text-emerald-400` | `focus-visible:ring-emerald-300` |
| **Legacy Main Panel** | `<button id="hubLegacyCard">` | `border-slate-500/75` | `hover:border-indigo-300` + indigo glow halo | `text-indigo-400` | `focus-visible:ring-indigo-300` |
| **Account Details** | `<section id="hubAccountDetailsPanel">` | `border-slate-500/75` | *None (read-only)* | *N/A* | *N/A* |
| **jboa Engine Details** | `<section id="hubEngineDetailsPanel">` | `border-slate-500/75` | *None on outer frame* | *N/A* | *Child drilldowns focusable* |

```text
+-------------------------------------------------------+  <- Outer Card: bg-slate-900/60, rounded-2xl, p-5
| Stream & Kinematics Workspace            [ Open -> ]  |  <- Eyebrow (semantic) + Cyan Push Badge
| Symbol/Option Price Tracker                           |  <- text-lg font-bold text-white
| Cross-provider price kinematics & projections...      |  <- text-xs text-slate-400
|-------------------------------------------------------|  <- border-t border-slate-800/80
| Tracked     Active      Regime Split     Peak dRSI    |  <- text-xs text-slate-400 labels
| 28          28          19B / 8S / 1N    +6.44 (AMD)  |  <- text-sm mono font-bold tabular-nums
+-------------------------------------------------------+
```

---

## 5. Display-Type Data Fields (`TZ: PST`) & Telemetry Strips

Read-only single `Label: Value` pairs follow the **`TZ: PST`** chip standard on the main header (`#displayTzBadge` wrapper in `dashboard.html`).

### Visual Specimen: Inline Chip vs. Stacked Row vs. Telemetry Strip

```mermaid
flowchart TB
    classDef chipBox fill:#1e293b,stroke:#475569,stroke-width:1px,color:#f1f5f9
    classDef rowBox fill:#1e293b,stroke:#475569,stroke-width:1px,color:#cbd5e1
    classDef darkBox fill:#020617,stroke:#334155,stroke-width:1px,color:#e2e8f0

    subgraph INLINE["Inline Header Context Chips (TZ: PST Standard)"]
        direction LR
        I1["Run: 20261207-074807...<br/>(text-indigo-300)"]:::chipBox
        I2["TZ: PST<br/>(text-slate-100)"]:::chipBox
        I3["Next Minute: 18s<br/>(text-amber-300)"]:::chipBox
        I4["Poll: 5s<br/>(text-slate-200)"]:::chipBox
    end

    subgraph STACKED["Full-Width Key/Value Rows (Account Details & Engine Rows)"]
        direction LR
        R1["Available to Invest ........... $89,395.20"]:::rowBox
        R2["Today's P/L ............... +$145.00 (+1.2%)"]:::rowBox
        R3["Stop Loss Watches ............... 0 active"]:::rowBox
        R4["30-Day RSI Filter ............. GATE > 30.0"]:::rowBox
    end

    subgraph GRID2X2["2x2 Position Monitor Grid Exception (bg-slate-950/60)"]
        direction LR
        G1["Position Monitor: healthy"]:::darkBox
        G2["Last Telemetry Poll: Dec 07 ..."]:::darkBox
    end
```

### Canonical Classes & Semantic Value Colors

* **Container:**
  * Inline single chip: `inline-flex items-center gap-1.5 px-2.5 py-1 bg-slate-800/70 border border-slate-700/60 rounded-lg text-xs whitespace-nowrap`
  * Full-width stacked row: `flex items-center justify-between gap-3 px-2.5 py-1 bg-slate-800/70 border border-slate-700/60 rounded-lg text-xs`
* **Label:** `text-slate-400`
* **Value (`mono font-semibold`):**
  * Neutral value (`TZ`, `Balance Invested`, `Available`): `text-slate-100` or `text-slate-200`
  * Identifier / stream counter (`Run:`, `Active Streams`): `text-indigo-300`
  * Positive / Profit P/L: `text-emerald-400` (or `text-emerald-300`)
  * Countdown / Closed count: `text-amber-300`
  * Negative P/L / Loss: `text-rose-400`
  * 30-Day Daily RSI metric (`#detailRsi30Val`): `text-purple-300`

> **Preserved Multi-Column Exceptions:** Paired side-by-side info bars (`#trackerHeaderInfoBar`, `#contractHeaderInfoBar`, Hub 2x2 Position Monitor tiles in `bg-slate-950/60 border-slate-800/80`, Option Buyer vs. Seller drilldown cards, Contract Details Zone 1 `divide-x` strips, and footer caps like `Trade Cap` / `Buf`) keep their compact horizontal strip layout and semantic value colors rather than converting to standalone bordered rows.

---

## 6. Push Buttons, Toggle Groups & Urgency Controls

### Visual Specimen: Button Hierarchy & Interactive States

```mermaid
flowchart LR
    classDef btnStd fill:#083344,stroke:#06b6d4,stroke-width:1.2px,color:#67e8f9
    classDef btnPri fill:#0e7490,stroke:#22d3ee,stroke-width:1.5px,color:#cffafe
    classDef btnDis fill:#083344,stroke:#334155,stroke-width:1px,color:#64748b
    classDef togAct fill:#0e7490,stroke:#22d3ee,stroke-width:1.5px,color:#ffffff
    classDef togIna fill:#0f172a,stroke:#334155,stroke-width:1px,color:#a5f3fc
    classDef panicBtn fill:#9f1239,stroke:#fb7185,stroke-width:2px,color:#ffffff
    classDef buyBtn fill:#047857,stroke:#6ee7b7,stroke-width:2px,color:#ffffff

    B1["Visualize Trades<br/>(Standard Push · Cyan 15%)"]:::btnStd
    B2["Run Analysis →<br/>(Primary Submit · Cyan 20%)"]:::btnPri
    B3["← Older (Disabled)<br/>(opacity-35 · cursor-not-allowed)"]:::btnDis

    subgraph TOG["Mutual-Exclusion Toggle Group"]
        direction LR
        T_ON(["All Days (Active)"]):::togAct
        T_OFF1(["Last 10"]):::togIna
        T_OFF2(["From–Through"]):::togIna
    end

    U1["⛔ Oh Shit! Market Sell<br/>(oh-shit-panic-btn · Rose Pulse)"]:::panicBtn
    U2["⚡ Buy Now!<br/>(buy-now-urgent-btn · Emerald Surge)"]:::buyBtn

    B1 --- B2 --- B3
```

### Canonical Classes by Button Class

1. **Standard Push Button (`Visualize Trades` Anchor):**
   ```html
   <button type="button" class="px-2 py-0.5 rounded bg-cyan-500/15 hover:bg-cyan-500/30 text-cyan-300 border border-cyan-500/35 text-[10px] font-semibold mono transition whitespace-nowrap cursor-pointer">
     Visualize Trades
   </button>
   ```
   Used on panel action links (`Visualize Trades`, `← Back to Analytics`, `Buy/Sell Log`, `Strike Analyzer`, `Copy INI`, Docs Mermaid toolbar `− / + / 1:1 / Fit / Expand / Source`).

2. **Medium Action / Modal Back Button:**
   ```html
   class="px-3 py-1.5 rounded-lg bg-cyan-500/15 hover:bg-cyan-500/30 text-cyan-300 border border-cyan-500/35 text-xs font-semibold mono transition whitespace-nowrap cursor-pointer inline-flex items-center gap-1.5"
   ```
   (`Back to Main Panel` on `#analyzeDayModal`, `#btnRunTradeAnalyzerAction` with `bg-cyan-500/20 border-cyan-400/60 text-cyan-200 font-bold`).

3. **Mutual-Exclusion Segmented Toggle Button Groups:**
   * **Active Option:** `px-2 py-0.5 rounded border border-cyan-400 bg-cyan-600/30 text-white font-semibold transition cursor-pointer`
   * **Inactive Option:** `px-2 py-0.5 rounded border border-slate-700/80 bg-slate-900 text-cyan-200 hover:border-cyan-400/60 hover:text-white transition cursor-pointer`
   * *Legacy Toolbar Exception:* `#btnViewConsolidated` / `#btnViewStreams` and `.filter-btn` in the Kinematics table toolbar retain `bg-indigo-600 text-white` active pills inside a `bg-slate-900 p-0.5 border border-slate-800 rounded-lg` container.
   * *Chart Anchored `LIVE` Edge Exception:* `#btnCxLive` / `#btnOptLive` display a non-clickable muted emerald state (`bg-emerald-500/15 text-emerald-300 border-emerald-500/40 cursor-default`) while pinned to live bar `0`, switching to clickable cyan when panned into history.

4. **Urgency Execution Buttons (`dashboard.css` Keyframe Animations):**
   * **Emergency Market Liquidation (`.oh-shit-panic-btn`):** Gradient `bg-gradient-to-r from-red-700 via-rose-600 to-red-700 text-white border border-rose-400/80 font-extrabold` + animated `ohShitPanicGlow` (`1.8s` crimson aura) + `.oh-shit-stop-icon` tremor (`2.2s` idle / `0.42s` hover). Disables cleanly to `opacity-35` when no contract is selected.
   * **Instant Option Entry (`.buy-now-urgent-btn`):** Gradient `bg-gradient-to-r from-emerald-600 via-green-500 to-emerald-600 text-white border border-emerald-300/90 font-extrabold` + animated `buyNowUrgentGlow` (`1.55s` emerald surge) + `.buy-now-bolt-icon` lightning pulse. Displays nested `DRY` amber pill (`bg-amber-950/75 text-amber-200 border-amber-300/70`) when `[option_buyer] dry_run = true`.

5. **Icon-Only Close (`×`) Button:**
   ```html
   class="w-7 h-7 rounded-lg bg-slate-800 hover:bg-slate-700 text-slate-300 hover:text-white flex items-center justify-center text-base transition cursor-pointer"
   ```

---

## 7. Contextual `Actions ▾` Drop-Down Menus

Every workspace/modal dropdown (`#headerActionsWrap`, `#contractPanelActionsWrap`, `#optHeaderActionsWrap`) shares identical positioning, trigger button anatomy, `z-[90]` floating surface, and right-aligned monospace hint columns.

### Visual Specimen: Trigger Button & Open Menu Surface

```mermaid
flowchart TB
    classDef trig fill:#1e293b,stroke:#06b6d4,stroke-width:1.5px,color:#f1f5f9
    classDef menuBg fill:#020617,stroke:#334155,stroke-width:1.5px,color:#e2e8f0
    classDef rowInd fill:#1e1b4b,stroke:#334155,stroke-width:1px,color:#a5b4fc
    classDef rowCyn fill:#083344,stroke:#334155,stroke-width:1px,color:#67e8f9
    classDef rowRos fill:#4c0519,stroke:#881337,stroke-width:1px,color:#fda4af

    TRG["≡  Actions  ▾<br/>(bg-slate-800 hover:border-cyan-500/50 · text-xs font-semibold)"]:::trig

    subgraph MENU["Floating Dropdown Panel (absolute right-0 mt-1.5 w-60 · rounded-xl · z-[90])"]
        direction TB
        M1["⚡ Flush Minute ...................... finalize"]:::menuBg
        M2["＋ Inject Bar ......................... manual"]:::rowInd
        M3["📖 Docs ............................... .md"]:::rowCyn
        M4["↻ Refresh ............................ sync"]:::menuBg
        M5["────────────────────────────────────────────"]:::menuBg
        M6["↪ Lock (border-t mt-1) ............... sign out"]:::rowRos
    end

    TRG --> MENU
```

### Canonical Structure

* **Wrapper:** `<div class="relative shrink-0" data-action-menu-wrap="<menuId>">`
* **Trigger Button:** `px-3.5 py-1.5 rounded-lg bg-slate-800 hover:bg-slate-700 text-slate-100 border border-slate-700 hover:border-cyan-500/50 text-xs font-semibold transition inline-flex items-center gap-2 whitespace-nowrap shadow-sm`
  * Icon (`w-3.5 h-3.5 text-cyan-400`) + Label + `<span class="text-[10px] text-cyan-300">&#9662;</span>`
* **Menu Panel:** `data-action-menu role="menu" class="hidden absolute right-0 mt-1.5 w-60 rounded-xl bg-slate-950 border border-slate-700/90 shadow-2xl shadow-black/80 py-1.5 z-[90] text-xs"` (`w-64` on `#contractPanelActionsMenu`)
* **Menu Row:** `w-full text-left px-3.5 py-2 flex items-center justify-between gap-2 transition` with semantic left label color (`text-slate-200`, `text-cyan-300`, `text-indigo-300`, `text-amber-300`, `text-emerald-300`, `text-rose-300`) paired with a right-side `text-[10px] mono text-slate-500 shrink-0` keyword (`finalize`, `manual`, `.md`, `sync`, `parms.ini`, `audit`, `analyze`, `backfill`, `sign out`).

---

## 8. Runtime-Dynamic Status Pills vs. Startup Config Tags

Operators can distinguish **live runtime telemetry** from **static startup configuration** (`lib/parms.ini` values fixed until service restart) purely by border geometry and indicator dots:

* **Runtime-Dynamic Status Pill = Rounded Pill (`rounded-full`) + Colored Status Dot (`w-1.5 h-1.5 rounded-full`) + Solid Semantic Border**
* **Startup Config Tag = Compact Tag (`rounded`) + Dashed Neutral Border (`border-dashed border-slate-500/75`) + No Dot (`cursor-default select-none`)**

### Visual Specimen: Solid Status Pills vs. Dashed Startup Config Tags

```mermaid
flowchart LR
    classDef pillEm fill:#022c22,stroke:#10b981,stroke-width:1.5px,color:#6ee7b7,rx:20,ry:20
    classDef pillBl fill:#172554,stroke:#3b82f6,stroke-width:1.5px,color:#93c5fd,rx:20,ry:20
    classDef pillIn fill:#1e1b4b,stroke:#6366f1,stroke-width:1.5px,color:#a5b4fc,rx:20,ry:20
    classDef pillAm fill:#451a03,stroke:#f59e0b,stroke-width:1.5px,color:#fcd34d,rx:20,ry:20
    classDef pillRo fill:#4c0519,stroke:#f43f5e,stroke-width:1.5px,color:#fda4af,rx:20,ry:20
    classDef pillSl fill:#1e293b,stroke:#64748b,stroke-width:1.5px,color:#e2e8f0,rx:20,ry:20
    classDef cfgTag fill:#0f172a,stroke:#64748b,stroke-width:1.3px,stroke-dasharray:4 3,color:#cbd5e1,rx:4,ry:4

    subgraph PILLS["Runtime-Dynamic Status Pills (rounded-full · ● Leading Dot · Solid Border)"]
        direction LR
        P1(["● ACTIVE / LIVE / BE FLOOR ARMED<br/>(emerald-500/15 · ping dot)"]):::pillEm
        P2(["● RATCHET ARMED<br/>(blue-500/15)"]):::pillBl
        P3(["● RATCHET · WAIT v&lt;0 / Backfill<br/>(indigo-500/15)"]):::pillIn
        P4(["● HISTORY -12m / WOULD EXIT / SL GRACE<br/>(amber-500/15)"]):::pillAm
        P5(["● OFFLINE / QQQ ▼ -1.48% / Dynamic SL<br/>(rose-500/15)"]):::pillRo
        P6(["● UNARMED / Neutral<br/>(slate-800/85)"]):::pillSl
    end

    subgraph TAGS["Startup Config Tags (rounded · Dashed Border · No Dot · Immutable Until Restart)"]
        direction LR
        C1["billt - alpaca<br/>(Owner / Broker Panel Tag)"]:::cfgTag
        C2["ALPACA • PAPER<br/>(transactionprovider)"]:::cfgTag
        C3["VIEW & ACT / VIEW-ONLY / OFF<br/>(dynamic_rules_mode)"]:::cfgTag
        C4["MONITOR / GATE ON &gt; 30.0<br/>(nasdaq &amp; 30D RSI gates)"]:::cfgTag
        C5["at-trade parms / live parms.ini<br/>(Dynamic Map Rule Mode)"]:::cfgTag
    end
```

### Complete State Color Mapping

| Family | Classes (Background / Text / Border) | Leading Dot | Assigned States |
| :--- | :--- | :--- | :--- |
| **Emerald Pill** | `bg-emerald-500/15 text-emerald-300 border-emerald-500/40` | `bg-emerald-400` (+ `animate-ping` on `ACTIVE`) | `ACTIVE`, `LIVE`, `QQQ ▲ +X%`, `GATE PASS`, `BE FLOOR ARMED`, `TRIGGERED`, `Online` feeds |
| **Blue Pill** | `bg-blue-500/15 text-blue-300 border-blue-500/40` | `bg-blue-400` | `RATCHET ARMED` |
| **Indigo Pill** | `bg-indigo-500/15 text-indigo-300 border-indigo-500/40` | `bg-indigo-400` | `RATCHET · WAIT v<0`, `BE · WAIT v<0`, `alpaca backfill`, `#appVersionBadge` (clickable Changelog pill) |
| **Amber Pill** | `bg-amber-500/15 text-amber-300 border-amber-500/40` | `bg-amber-400` | `HISTORY -Nm`, `WOULD EXIT [SHADOW]`, `Dynamic SL GRACE`, `GATE WAIT` |
| **Rose Pill** | `bg-rose-500/15 text-rose-300 border-rose-500/45` | `bg-rose-400` | `OFFLINE`, `QQQ ▼ -X%`, `GATE BLOCK`, `Dynamic SL READY`, `Dynamic SL WATCH`, disconnected feed |
| **Slate Pill** | `bg-slate-800/85 text-slate-200 border-slate-600/75` | `bg-slate-400` | `UNARMED`, `Neutral` / `--` market wait |
| **Startup Tag** | `inline-flex items-center px-2 py-0.5 rounded bg-slate-900/90 text-slate-300 border border-dashed border-slate-500/75 text-[10px] mono font-semibold tracking-wide cursor-default select-none whitespace-nowrap` | *None* | `<owner> - <provider>`, Broker/Env tag, `VIEW & ACT`, `VIEW-ONLY`, `OFF`, `30D RSI GATE`, `MONITOR`, `EXECUTED ROUND-TRIPS` |

---

## 9. 4-Quadrant Phase Cards, Tables & Decision Badges

### Visual Specimen: 4-Quadrant Matrix & Decision Log Row Badges

```mermaid
flowchart TB
    classDef qDecBull fill:#172554,stroke:#1e40af,stroke-width:1.2px,color:#93c5fd
    classDef qAccBull fill:#022c22,stroke:#065f46,stroke-width:1.2px,color:#6ee7b7
    classDef qAccBear fill:#4c0519,stroke:#9f1239,stroke-width:1.2px,color:#fda4af
    classDef qDecBear fill:#451a03,stroke:#92400e,stroke-width:1.2px,color:#fcd34d
    classDef bBuy fill:#172554,stroke:#3b82f6,stroke-width:1px,color:#93c5fd,rx:4,ry:4
    classDef bSell fill:#451a03,stroke:#f59e0b,stroke-width:1px,color:#fcd34d,rx:4,ry:4
    classDef bSub fill:#022c22,stroke:#10b981,stroke-width:1px,color:#6ee7b7,rx:4,ry:4
    classDef bRej fill:#4c0519,stroke:#f43f5e,stroke-width:1px,color:#fda4af,rx:4,ry:4

    subgraph QMATRIX["Kinematics 4-Quadrant Phase Matrix Grid (2x2 on md+)"]
        direction TB
        subgraph QTOP["Upper Regimes (v > 0)"]
            direction LR
            Q2["Q2: ↗ Decelerating Bullish<br/>v &gt; 0, a &le; 0 (blue-950/20)"]:::qDecBull
            Q1["Q1: ↑ Accelerating Bullish<br/>v &gt; 0, a &gt; 0 (emerald-950/20)"]:::qAccBull
        end
        subgraph QBOT["Lower Regimes (v < 0)"]
            direction LR
            Q3["Q3: ↓ Accelerating Bearish<br/>v &lt; 0, a &lt; 0 (rose-950/20)"]:::qAccBear
            Q4["Q4: ↘ Decelerating Bearish<br/>v &lt; 0, a &ge; 0 (amber-950/20)"]:::qDecBear
        end
    end

    subgraph LOGBADGES["Decision Log Stream & Verdict Badges (app.js / trade_modals.js)"]
        direction LR
        LB1["BUY<br/>(blue-500/15)"]:::bBuy
        LB2["SELL<br/>(amber-500/15)"]:::bSell
        LB3["QUALIFIED / SUBMITTED / DRY_RUN<br/>(emerald-500/15)"]:::bSub
        LB4["HOLD / WATCH / CANCELED<br/>(amber-500/15)"]:::bSell
        LB5["REJECTED / FAILED<br/>(rose-500/15)"]:::bRej
    end
```

### Canonical Table & Decision Log Conventions

* **Scrollable Table Frame:** Outer `bg-slate-900/50 border border-slate-800/80 rounded-2xl overflow-hidden shadow-xl` with sticky header `sticky top-0 z-20 bg-slate-950/90 backdrop-blur border-b border-slate-800 text-slate-400 font-semibold`.
* **Row Dividers & Hover:** `divide-y divide-slate-800/60`, hover row `hover:bg-slate-900/40` (or `bg-emerald-950/20` on rank-1 optimal highlights).
* **Compact Decision Badge Column:** Side & Decision cells use `w-px whitespace-nowrap` (`BUY`/`SELL` pills) and `max-w-[130px]` wrapped compact verdict pills (`px-1.5 py-0.5 rounded border text-[10px] mono font-bold`) so verbose strings like `QUALIFIED_SUBMITTED` wrap neatly inside the pill instead of pushing the `REASON / DETAILS` column off-screen.
* **Browser-TZ Column Headers:** Time headers dynamically display the browser's detected timezone abbreviation (`TIME (PST)` / `TIME (EDT)`), formatted identically in row cells and parsed log-reason tooltips.

---

## 10. Modal Z-Index Stack, Cross-Highlights & Pickers

### Visual Specimen: Overlay Z-Index Hierarchy & Modal Borders

```mermaid
flowchart BT
    classDef zLow fill:#0f172a,stroke:#334155,stroke-width:1px,color:#94a3b8
    classDef zAna fill:#0f172a,stroke:#f59e0b,stroke-width:1.5px,color:#fde68a
    classDef zDyn fill:#0f172a,stroke:#6366f1,stroke-width:1.5px,color:#c7d2fe
    classDef zUrg fill:#450a0a,stroke:#fb7185,stroke-width:2px,color:#fecdd3
    classDef zTop fill:#020617,stroke:#22d3ee,stroke-width:1.8px,color:#a5f3fc

    Z0["Main Viewport & Sticky Header (z-40)"]:::zLow --> Z1["Inject / Analyze Day / Primary Modals (z-[50] - z-[60])<br/>Analytics (#analyzeDayModal: border-amber-500/35)"]:::zAna --> Z2["Visualize Trades Map & Ratchet Scope (#dynamicExitRulesModal, #analyzeRatchetScopeModal: z-[65])<br/>+ Option Logs & Expanded Mermaid Diagrams (z-[70])"]:::zDyn --> Z3["Closing Rule Detail Popup (#closingRulePopupModal: z-[75])"]:::zDyn --> Z4["Live Order Gates (#ohShitConfirmModal, #buyNowConfirmModal: z-[85])"]:::zUrg --> Z5["Actions Dropdowns (z-[90]) & Scatter Context Menu (z-[130])"]:::zTop
```

### Key Modal & Interactive Sub-Systems

* **Modal Frame Accent Borders:** Primary modals communicate workflow domain via subtle 1px accent borders on `bg-slate-900 rounded-2xl shadow-2xl`:
  * Analytics (`#analyzeDayModal`): `border-amber-400/60`
  * Analyze – Ratchet Scope (`#analyzeRatchetScopeModal`): `border-emerald-400/60` (header dot `bg-emerald-400`, selectable radio cards with `border-emerald-400/70 bg-emerald-950/20` / cyan inactive hover)
  * Docs Viewer (`#docsModal`): split left catalog sidebar (`bg-cyan-500/15 border-cyan-500/40` active document) + safe Markdown/Mermaid article pane (`max-w-4xl mx-auto`)
* **Action-First Analytics Landing (`Choose an Analyzer`):** `#analyzeDayModal` opens on a 5-card picker grid (`Overall Analysis`, `Analyze – Buy Side`, `Analyze – Ratchet`, `Analyze – Daily P/L`, `Visualize Trades`) with `#tradeAnalyzerParamsBar` (`From` / `Through` / inline `Scope` / `Window` / `Metric` / `Run Analysis →`) hidden until an action is selected.
* **Bidirectional SVG ↔ Card Cross-Highlighting (`dashboard.css`):** Inside **Visualize Trades** (`#dynamicExitRulesModal`), hovering/focusing any chart threshold or tier card adds `.dyn-has-highlight` to `#dynExitMapBody`, dimming unrelated items (`opacity: 0.16` on `.dyn-svg-item`, `opacity: 0.36` on `.dyn-tier-card`) while elevating `.is-dyn-highlighted` / `.is-dyn-primary` with CSS `--dyn-glow` drop-shadows and `-4px` left slide (`scale(1.014)`).

---

## 11. Chart, SVG & Mermaid Canvas Color Palettes

### Visual Specimen: Multi-Panel Chart Series & Ratchet Scatter Markers

```mermaid
flowchart TB
    classDef lnPrice fill:#1e293b,stroke:#e2e8f0,stroke-width:2px,color:#f8fafc
    classDef lnSmooth fill:#1e1b4b,stroke:#818cf8,stroke-width:2px,stroke-dasharray:4 2,color:#c7d2fe
    classDef lnProj fill:#083344,stroke:#22d3ee,stroke-width:2px,stroke-dasharray:3 2,color:#67e8f9
    classDef lnVel fill:#0c4a6e,stroke:#38bdf8,stroke-width:2px,color:#bae6fd
    classDef lnAcc fill:#431407,stroke:#fb923c,stroke-width:2px,color:#fed7aa
    classDef lnRsi fill:#3b0764,stroke:#c084fc,stroke-width:2px,color:#e9d5ff

    classDef mBuy fill:#450a0a,stroke:#ef4444,stroke-width:1.5px,color:#fca5a5
    classDef mSell fill:#451a03,stroke:#f59e0b,stroke-width:1.5px,color:#fde68a
    classDef mRat fill:#022c22,stroke:#10b981,stroke-width:1.5px,color:#6ee7b7
    classDef mBe fill:#082f49,stroke:#38bdf8,stroke-width:1.5px,color:#bae6fd
    classDef mAct fill:#1e293b,stroke:#fde047,stroke-width:1.8px,color:#fef08a

    subgraph CX["3-Panel Kinematic Crossover Chart (charts.js)"]
        direction LR
        P_SER["Price Close<br/>#e2e8f0 solid"]:::lnPrice
        P_MA["Smoothed MA<br/>#818cf8 dash 4,2"]:::lnSmooth
        P_NX["+1m Projected<br/>#22d3ee dash 3,2"]:::lnProj
        V_SER["Velocity (v)<br/>#38bdf8 solid"]:::lnVel
        A_SER["Accel (a)<br/>#fb923c solid"]:::lnAcc
        R_SER["RSI(14)<br/>#c084fc · OB #f43f5e / OS #10b981"]:::lnRsi
    end

    subgraph RATCHET["Analyze - Ratchet & Trade Marker Legend (analytics_modals.js)"]
        direction LR
        K1["★ BUY Marker<br/>#ef4444"]:::mBuy
        K2["★ SELL / Target<br/>#f59e0b"]:::mSell
        K3["◆ Ratchet Trigger<br/>#10b981 · Safe Zone #10b981"]:::mRat
        K4["■ Break-Even Lock<br/>#38bdf8 dashed line"]:::mBe
        K5["★ Actual Exit Foreground<br/>#94a3b8 / #fde047 Focus"]:::mAct
    end
```

### Grounded Chart Hex Specification

| Visualization | Series / Zone | Hex / Stroke / Fill |
| :--- | :--- | :--- |
| **3-Panel Crossover (`charts.js`)** | Close / Smoothed / `+1m` Projected | `#e2e8f0` (1.6px) · `#818cf8` (1.4px `4,2`) · `#22d3ee` (1.5px `3,2` + circle) |
| **3-Panel Crossover (`charts.js`)** | Velocity (`v`) / Acceleration (`a`) | `#38bdf8` (1.5px sky) · `#fb923c` (1.5px orange) |
| **3-Panel Crossover (`charts.js`)** | RSI(14) & Overbought / Oversold Bands | `#c084fc` (1.6px) · OB `>=70` `#f43f5e` `0.20` · OS `<=30` `#10b981` `0.20` |
| **Crossover Trade Markers (`charts.js`)** | `BUY` / `SELL` / `CANCELED` | `#ef4444` / `#f59e0b` / `#94a3b8` dashed `2,2` vertical line + polygon star |
| **Ratchet Scatter (`analytics_modals.js`)** | Safe Hold / Trigger Zone / Unarmed Band | Safe `#10b981` (`0.22` fill, `#34d399` floor line) · Trigger `#f59e0b` (`0.16`) · Unarmed `#475569` (`0.22`) |
| **Ratchet Scatter (`analytics_modals.js`)** | Break-Even Floor & Baseline Comparison | `#38bdf8` (`4,3` / `5,3`) · Comparison curve `#94a3b8` (`5,4`) · Actual exit link `#cbd5e1` + `#fde047` hover highlight |
| **Mermaid Diagrams (`.doc-mermaid-viewport`)** | Interactive Dotted Dark Canvas | `#080d19` background + `radial-gradient` `rgba(148,163,184,0.13) 1px` on `20px` grid; zoomable `100%` / `Fit` / `Expand` (`z-70`) |

---

## 12. React/TypeScript Companion Studio (`src/`, Port 3000)

The React 19 / Vite 6 / Tailwind CSS 4 companion studio (`/src/App.tsx`, `/src/index.css`) provides Pine Script generation, TradingView rate-limit simulation, and source inspection while sharing the same dark-slate + monospace typographic DNA.

### Visual Specimen: Port 5001 Live Engine vs. Port 3000 Companion Studio

```mermaid
flowchart LR
    classDef liveShell fill:#080d19,stroke:#06b6d4,stroke-width:1.5px,color:#f8fafc
    classDef viteShell fill:#020617,stroke:#6366f1,stroke-width:1.5px,color:#e2e8f0

    subgraph P5001["Port 5001 — Live Operational Dashboard (Flask + Tailwind CDN + Vanilla JS)"]
        direction TB
        L1["4px Instance Owner Stripe + Circle 'K' Gradient Icon"]:::liveShell
        L2["Action Controls strictly CYAN · Live Telemetry PILLS · Config DASHED TAGS"]:::liveShell
        L3["Hub Cards -> Workspace Views & Deep-Dive Modals"]:::liveShell
        L1 --> L2 --> L3
    end

    subgraph P3000["Port 3000 — Pine Script Alert Studio (Vite + React + Tailwind v4)"]
        direction TB
        R1["Sticky bg-slate-950/90 Header · Square Indigo Wordmark (w-2.5 h-2.5)"]:::viteShell
        R2["3-Zone Desktop Tab Strip (gap-8) · <md Mobile <select> Fallback"]:::viteShell
        R3["8 Hash-Synced Engineering Tabs (#multistream_rsi, #merged_21, ...)"]:::viteShell
        R1 --> R2 --> R3
    end
```

### Canonical Companion Studio Tokens (`src/index.css` & `src/App.tsx`)

| Token / Pattern | Class / Rule | Source Location |
| :--- | :--- | :--- |
| **Root Viewport Shell** | `min-h-screen bg-slate-950 text-slate-100 flex flex-col font-sans selection:bg-indigo-500/30 selection:text-indigo-200` | `src/App.tsx:60` |
| **3-Zone Sticky Header** | `sticky top-0 z-50 bg-slate-950/90 backdrop-blur-md border-b border-slate-800/80` with `gap-4 md:gap-8` | `src/App.tsx:63-64` |
| **Brand Wordmark** | `w-2.5 h-2.5 rounded-sm bg-indigo-500` + `Pine Script Alert Studio` | `src/App.tsx:68-70` |
| **Fonts & Code Scrollbars** | `@import "tailwindcss";` · `Plus Jakarta Sans` body · `JetBrains Mono` `.font-mono` · `6px` `pre` scrollbar | `src/index.css:1-27` |
| **Mobile Navigation** | Hidden on `md+`; `<select>` dropdown (`bg-slate-900 border-slate-700 text-xs rounded-lg`) on smaller viewports | `src/App.tsx:75-89` |
