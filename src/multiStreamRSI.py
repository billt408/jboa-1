"""Multi-provider RSI, Price Kinematics & Automated Options Trading Engine.

Python 3.12 recommended.
Dependencies: aiohttp, alpaca-py, Flask, yfinance, pandas, pandas-market-calendars,
tzdata, and the existing project-local lib.utils.JsonIniParser.
Uses NYSE calendar holidays and early closes. Summary minute keys use UTC.
One JSON summary per regular-session minute per provider in a dedicated JSONL log.

Modular package layout under ``lib/multistream/``:
- ``templates/``       — Port-5001/6001 dashboard & login HTML templates
- ``time_utils.py``    — NYSE calendar, display timezone & ET entry windows
- ``occ_utils.py``     — OCC symbol, dxLink & expiration helpers
- ``chain_utils.py``   — Shared option-chain metadata, rank labels & spot inference
- ``indicators.py``    — WMA/EMA/HMA smoothing, kinematic forecast & SessionRSI
- ``chart_renderer.py``— Standalone pure-Python PNG kinematics chart renderer
- ``config.py`` + ``ini_parser.py`` + ``parms_snapshots.py`` — Centralized INI/env settings, tolerant sanitization & redacted snapshots
- ``brokers/``         — TastytradeClient & zero-fallback broker factories
- ``trackers/``        — OptionContractHistoryTracker (+ ``history_backfill.py``), DailyRsi30Tracker, NasdaqMarketTracker
- ``engine/``          — MinuteCoordinator, ProviderRouter & TradingviewProvider (``tradingview_webhook.py``)
- ``execution/``       — PositionMonitor, dynamic_rules, contract_selector, OptionBuyer, RsiOptionChainCollector (``chain_collector.py``) & OptionSeller
- ``analytics/``       — Option log parsers, kinematics snapshots, strike/day analyzers & ChartCaptureManager
- ``web/``             — AdminCliProvider (:5001), adaptive TLS/auth (``tls_auth.py``) & chart-capture CLI control (``cli.py``)
"""

import asyncio
import logging
import os
import sys
import threading
from datetime import datetime
from pathlib import Path
from uuid import uuid4

from lib.multistream import config as _cfg
from lib.multistream.analytics import (
    ChartCaptureManager,
    analyze_day_trades,
    analyze_findbest_contract,
    analyze_option_chain_strikes,
    build_kinematics_snapshot_data,
    build_symbol_kinematics_history,
    read_option_analysis_logs,
    read_option_trade_log_details,
    set_analytics_runtime,
)
from lib.multistream.brokers import (
    TastytradeClient,
    build_option_chain_client,
    build_trading_client,
    diagnose_trading_client_config,
    get_pruned_option_chain_tastytrade,
)
from lib.multistream.chart_renderer import render_kinematics_chart_png
from lib.multistream.config import (
    _is_compiled_binary,
    load_settings,
    register_config_mirror,
    set_app_root,
    set_app_version,
    sync_config_mirrors,
)
from lib.multistream.engine import (
    FatalProviderError,
    MinuteCoordinator,
    ProviderRouter,
    TradingviewProvider,
    set_engine_runtime,
)
from lib.multistream.execution import (
    AlpacaOptionBuyer,
    AlpacaOptionSeller,
    AlpacaPositionMonitor,
    OptionBuyer,
    OptionSeller,
    PositionMonitor,
    RsiOptionChainCollector,
    SqqqBuyer,
    set_execution_runtime,
)
from lib.multistream.http_pool import get_http_transport_name
from lib.multistream.indicators import (
    SessionRSI,
    set_default_logger_factory,
)
from lib.multistream.time_utils import (
    TzFormatter,
    _reconfigure_logging_timezone,
)
from lib.multistream.trackers import (
    DailyRsi30Tracker,
    NasdaqMarketTracker,
    OptionContractHistoryTracker,
    set_market_tracker_logger_factory,
)
from lib.multistream.parms_watcher import ParmsWatcher
from lib.multistream.web import (
    AdminCliProvider,
    _call_running_chart_capture_cli,
    handle_cli_command,
    set_web_runtime,
    start_tty_cli_thread,
)

# Semantic version: major.minor.build — increment build on every multiStreamRSI.py edit;
# change major/minor only when explicitly requested.
APP_VERSION = "0.1.211"
RUN_ID = datetime.now().strftime("%Y%m%d-%H%M%S-%f") + "-" + uuid4().hex[:8]
set_app_version(APP_VERSION)
if not _is_compiled_binary():
    set_app_root(Path(__file__).resolve().parent)
register_config_mirror(globals())

_STARTUP_CWD = os.getcwd()
_STARTUP_SCRIPT = Path(__file__).resolve() if "__file__" in globals() else None
_RESTART_EXIT_CODE = 75
_RESTART_LOCK = threading.Lock()
_RESTART_REQUESTED = False
_RESTART_REASON = ""
_RESTART_LOOP = None
_RESTART_EVENT = None

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
_reconfigure_logging_timezone()

# Active provider instances and tasks across the engine
PROVIDER_REGISTRY = {}


def make_logger(provider, symbol):
    logger = logging.getLogger(f"rsi.{RUN_ID}.{provider}.{symbol}")
    logger.setLevel(logging.INFO)
    logger.propagate = False
    if logger.handlers:
        return logger
    safe = "".join(c if c.isalnum() or c in "-_." else "_" for c in symbol)
    directory = _cfg.LOG_ROOT / provider.lower()
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / f"{safe}-{provider}-{RUN_ID}.log"
    handler = logging.FileHandler(path, encoding="utf-8")
    handler.setFormatter(TzFormatter("%(asctime)s %(levelname)s %(message)s"))
    logger.addHandler(handler)
    logging.info("%s %s log: %s", provider, symbol, path)
    return logger


def make_summary_logger():
    logger = logging.getLogger(f"rsi.{RUN_ID}.minute_summary")
    logger.setLevel(logging.INFO)
    logger.propagate = False
    if not logger.handlers:
        _cfg.LOG_ROOT.mkdir(parents=True, exist_ok=True)
        path = _cfg.LOG_ROOT / f"minute-summary-{RUN_ID}.jsonl"
        handler = logging.FileHandler(path, encoding="utf-8")
        handler.setFormatter(logging.Formatter("%(message)s"))
        logger.addHandler(handler)
        if _cfg.SUMMARY_TO_CONSOLE:
            console = logging.StreamHandler()
            console.setFormatter(logging.Formatter("%(message)s"))
            logger.addHandler(console)
        logging.info("MINUTE_SUMMARY_FILE %s", path)
    return logger


async def run_provider_isolated(router, coordinator):
    """Keep other providers running after a fatal provider rejection."""
    try:
        await router.run()
    except asyncio.CancelledError:
        logging.info(
            "Provider task run loop canceled for allocation update: %s", router.provider
        )
        raise
    except FatalProviderError as exc:
        coordinator.set_connected(router.provider, False)
        logging.error(
            "PROVIDER_DISABLED provider=%s reason=%s "
            "other_providers_continue=true "
            "restart or CLI reconnect required to retry",
            router.provider,
            exc,
        )
        # Keep task alive but sleeping so execution structure is healthy until a restart/reconnect request
        await asyncio.Event().wait()
    except Exception as exc:
        coordinator.set_connected(router.provider, False)
        logging.error(
            "PROVIDER_CRASHED provider=%s error=%s", router.provider, type(exc).__name__
        )
        await asyncio.Event().wait()


# Wire runtime callbacks across all lib.multistream subpackages
set_default_logger_factory(make_logger)
set_market_tracker_logger_factory(make_logger)
set_engine_runtime(
    run_id=RUN_ID,
    logger_factory=make_logger,
    summary_logger_factory=make_summary_logger,
    contract_details_extractor=OptionBuyer._extract_contract_details,
)
set_execution_runtime(
    logger_factory=make_logger,
    provider_registry=PROVIDER_REGISTRY,
)
set_analytics_runtime(provider_registry=PROVIDER_REGISTRY)
def request_graceful_restart(reason: str = "dashboard_request") -> bool:
    """Signal the running asyncio engine to stop tasks cleanly and re-exec the process."""
    global _RESTART_REQUESTED, _RESTART_REASON
    clean_reason = str(reason or "dashboard_request").strip()[:120] or "dashboard_request"
    with _RESTART_LOCK:
        if _RESTART_REQUESTED:
            return False
        _RESTART_REQUESTED = True
        _RESTART_REASON = clean_reason
        loop = _RESTART_LOOP
        ev = _RESTART_EVENT

    pw_entry = PROVIDER_REGISTRY.get("PARMS_WATCHER") or {}
    pw = pw_entry.get("router")
    if pw is not None and hasattr(pw, "mark_restarting"):
        pw.mark_restarting(True)

    logging.warning("GRACEFUL_RESTART_REQUESTED reason=%s run_id=%s", clean_reason, RUN_ID)
    if loop is not None and ev is not None and not loop.is_closed():
        try:
            loop.call_soon_threadsafe(loop.call_later, 0.25, ev.set)
        except Exception:
            pass
    return True


set_web_runtime(
    run_id=RUN_ID,
    provider_registry=PROVIDER_REGISTRY,
    run_provider_isolated_fn=run_provider_isolated,
    request_restart_fn=request_graceful_restart,
)


async def main():
    global _RESTART_REQUESTED, _RESTART_REASON, _RESTART_LOOP, _RESTART_EVENT
    with _RESTART_LOCK:
        _RESTART_REQUESTED = False
        _RESTART_REASON = ""
        _RESTART_LOOP = asyncio.get_running_loop()
        _RESTART_EVENT = asyncio.Event()
    shutdown_event = _RESTART_EVENT
    # 1. Load system settings
    symbols, keys = load_settings()
    if not _cfg.selected:
        return 0

    coordinator = MinuteCoordinator(_cfg.selected, symbols)
    if getattr(coordinator, "daily_rsi30_tracker", None) is not None:
        coordinator.daily_rsi30_tracker.set_credentials(keys)
    if getattr(coordinator, "nasdaq_tracker", None) is not None:
        coordinator.nasdaq_tracker.symbol = (
            str(_cfg.NASDAQ_SYMBOL or "QQQ").strip().upper() or "QQQ"
        )
        coordinator.nasdaq_tracker.set_credentials(keys)

    sqqq_nq_tracker = None
    sqqq_tracking_sym = (
        str(getattr(_cfg, "SQQQ_BUY_TRACKING_SYMBOL", "QQQ") or "QQQ").strip().upper()
        or "QQQ"
    )
    main_nq_sym = str(_cfg.NASDAQ_SYMBOL or "QQQ").strip().upper() or "QQQ"
    if (
        getattr(_cfg, "SQQQ_BUY_ENABLED", False)
        and sqqq_tracking_sym != main_nq_sym
    ):
        sqqq_nq_tracker = NasdaqMarketTracker(
            keys, coordinator=coordinator, symbol=sqqq_tracking_sym
        )
        coordinator.sqqq_tracker = sqqq_nq_tracker
    else:
        coordinator.sqqq_tracker = getattr(coordinator, "nasdaq_tracker", None)

    # 2. START THE ADMIN CLI SERVER FIRST
    # Binds to 0.0.0.0:5001 by default (override with DASHBOARD_HOST / DASHBOARD_PORT)
    # allowing access from both localhost and other machines on the same subnet
    cli_admin = AdminCliProvider(
        coordinator, host=_cfg.DASHBOARD_HOST, port=_cfg.DASHBOARD_PORT
    )

    logging.info(
        "STARTUP providers=%s symbols=%s first_minute=%s delay_seconds=%s early_finalize=%s early_min_delay_s=%s early_quorum_pct=%.1f%% early_primary_only=%s http_transport=%s",
        _cfg.selected,
        symbols,
        coordinator.report_start.isoformat(),
        _cfg.SUMMARY_DELAY_SECONDS,
        _cfg.EARLY_FINALIZE_ON_COMPLETE,
        _cfg.EARLY_FINALIZE_MIN_DELAY_SECONDS,
        _cfg.EARLY_FINALIZE_QUORUM_PCT,
        _cfg.EARLY_FINALIZE_PRIMARY_ONLY,
        get_http_transport_name(),
    )

    # 3. Initialize background providers (share one option-chain client so nested-chain & OAuth caches are reused)
    shared_option_chain_client = build_option_chain_client(keys)
    for provider in _cfg.selected:
        if provider == "TRADINGVIEW":
            router_instance = TradingviewProvider(
                symbols,
                coordinator,
                host=_cfg.WEBHOOK_HOST,
                port=_cfg.WEBHOOK_PORT,
                credentials=keys,
                option_client=shared_option_chain_client,
            )
        else:
            router_instance = ProviderRouter(provider, symbols, keys, coordinator)

        PROVIDER_REGISTRY[provider] = {"router": router_instance, "task": None}

    # 4a. Pre-seed all local RSI providers BEFORE coordinator finalizes any minute
    # so local_session_rsi is converged prior to 09:30 ET open (no startup race).
    warmup_routers = [
        entry["router"]
        for entry in PROVIDER_REGISTRY.values()
        if hasattr(entry.get("router"), "warmup")
    ]
    startup_coros = []
    startup_labels = []
    if warmup_routers and _cfg.RSI_WARMUP_SESSIONS > 0:
        logging.info(
            "RSI_PRE_WARMUP_START providers=%s mode=%s sessions=%d",
            [r.provider for r in warmup_routers],
            _cfg.RSI_SESSION_MODE,
            _cfg.RSI_WARMUP_SESSIONS,
        )
        for r in warmup_routers:
            startup_coros.append(r.warmup())
            startup_labels.append(f"RSI_PRE_WARMUP({r.provider})")

    if getattr(coordinator, "daily_rsi30_tracker", None) is not None:
        startup_coros.append(coordinator.daily_rsi30_tracker.seed_all(symbols))
        startup_labels.append("RSI_30D_STARTUP_SEED")

    if startup_coros:
        startup_results = await asyncio.gather(*startup_coros, return_exceptions=True)
        for lbl, res in zip(startup_labels, startup_results):
            if isinstance(res, Exception):
                logging.warning(
                    "STARTUP_PRELOAD_ERROR stage=%s error_type=%s detail=%s",
                    lbl,
                    type(res).__name__,
                    res,
                )

    # 4b. Gather up all execution tasks securely
    tasks = [
        asyncio.create_task(coordinator.run(), name="MINUTE_COORDINATOR"),
        asyncio.create_task(
            cli_admin.run(), name="CLI_ADMIN_PANEL"
        ),  # Mount server task
    ]

    # Broker position monitor: independent of the RSI providers, polls the
    # configured transactionprovider account (Alpaca or Tastytrade) and prints
    # current option positions to its own log. Starts whenever broker
    # credentials are available; otherwise logs a disabled warning and exits.
    position_monitor = PositionMonitor(keys, coordinator=coordinator)
    pm_task = asyncio.create_task(
        run_provider_isolated(position_monitor, coordinator),
        name="POSITION_MONITOR",
    )
    tasks.append(pm_task)

    option_buyer = OptionBuyer(
        keys,
        coordinator,
        option_chain_client=shared_option_chain_client,
    )
    ob_task = asyncio.create_task(
        run_provider_isolated(option_buyer, coordinator),
        name="OPTION_BUYER",
    )
    tasks.append(ob_task)

    sqqq_buyer = SqqqBuyer(
        keys,
        coordinator,
        option_chain_client=shared_option_chain_client,
    )
    sb_task = asyncio.create_task(
        run_provider_isolated(sqqq_buyer, coordinator),
        name="SQQQ_BUYER",
    )
    tasks.append(sb_task)

    option_seller = OptionSeller(keys, coordinator)
    if shared_option_chain_client is not None:
        option_seller._exit_chain_client = shared_option_chain_client
    position_monitor.on_positions_callback = option_seller.schedule_fast_pnl_exits
    os_task = asyncio.create_task(
        run_provider_isolated(option_seller, coordinator),
        name="OPTION_SELLER",
    )
    tasks.append(os_task)

    option_chain_collector = RsiOptionChainCollector(
        keys,
        coordinator,
        option_client=shared_option_chain_client,
    )
    occ_task = asyncio.create_task(
        run_provider_isolated(option_chain_collector, coordinator),
        name="OPTION_CHAIN_COLLECTOR",
    )
    tasks.append(occ_task)

    startup_t_client = (
        position_monitor.client
        or option_buyer.client
        or sqqq_buyer.client
        or option_seller.client
    )
    coordinator.option_history.attach_clients(
        credentials=keys,
        trading_client=startup_t_client,
        option_data_client=option_buyer.option_data_client
        or option_seller.option_data_client,
        stock_data_client=option_seller.stock_data_client,
    )
    if startup_t_client is not None:
        tasks.append(
            asyncio.create_task(
                asyncio.to_thread(
                    coordinator.option_history.startup_backfill,
                    startup_t_client,
                    option_buyer.option_data_client or option_seller.option_data_client,
                    option_seller.stock_data_client,
                ),
                name="OPTION_HISTORY_BACKFILL",
            )
        )
    else:
        coordinator.option_history.mark_client_disabled(
            diagnose_trading_client_config(keys) or "missing_trading_client"
        )

    chart_capture = ChartCaptureManager(coordinator)
    cc_task = asyncio.create_task(
        run_provider_isolated(chart_capture, coordinator),
        name="CHART_CAPTURE",
    )
    tasks.append(cc_task)

    nq_task = None
    if getattr(coordinator, "nasdaq_tracker", None) is not None:
        nq_task = asyncio.create_task(
            run_provider_isolated(coordinator.nasdaq_tracker, coordinator),
            name="NASDAQ_TRACKER",
        )
        tasks.append(nq_task)

    sqqq_nq_task = None
    if sqqq_nq_tracker is not None:
        sqqq_nq_task = asyncio.create_task(
            run_provider_isolated(sqqq_nq_tracker, coordinator),
            name="SQQQ_NASDAQ_TRACKER",
        )
        tasks.append(sqqq_nq_task)

    parms_watcher = ParmsWatcher(coordinator=coordinator, poll_interval_seconds=2.0)
    pw_task = asyncio.create_task(
        run_provider_isolated(parms_watcher, coordinator),
        name="PARMS_WATCHER",
    )
    tasks.append(pw_task)

    for provider, entry in PROVIDER_REGISTRY.items():
        task = asyncio.create_task(
            run_provider_isolated(entry["router"], coordinator), name=provider
        )
        entry["task"] = task
        tasks.append(task)

    PROVIDER_REGISTRY["POSITIONS_MONITOR"] = {
        "router": position_monitor,
        "task": pm_task,
    }
    PROVIDER_REGISTRY["OPTION_BUYER"] = {
        "router": option_buyer,
        "task": ob_task,
    }
    PROVIDER_REGISTRY["SQQQ_BUYER"] = {
        "router": sqqq_buyer,
        "task": sb_task,
    }
    PROVIDER_REGISTRY["OPTION_SELLER"] = {
        "router": option_seller,
        "task": os_task,
    }
    PROVIDER_REGISTRY["CHART_CAPTURE"] = {
        "router": chart_capture,
        "task": cc_task,
    }
    PROVIDER_REGISTRY["OPTION_CHAIN_COLLECTOR"] = {
        "router": option_chain_collector,
        "task": occ_task,
    }
    PROVIDER_REGISTRY["PARMS_WATCHER"] = {
        "router": parms_watcher,
        "task": pw_task,
    }
    if nq_task is not None:
        PROVIDER_REGISTRY["NASDAQ_TRACKER"] = {
            "router": coordinator.nasdaq_tracker,
            "task": nq_task,
        }
    if sqqq_nq_task is not None:
        PROVIDER_REGISTRY["SQQQ_NASDAQ_TRACKER"] = {
            "router": sqqq_nq_tracker,
            "task": sqqq_nq_task,
        }

    # 4c. Interactive TTY stdin CLI (strictly guarded by isatty so systemd/daemons never read EOF)
    start_tty_cli_thread(coordinator, chart_capture, PROVIDER_REGISTRY)

    # 5. Execute engine orchestration
    gather_task = asyncio.gather(*tasks)
    shutdown_wait_task = asyncio.create_task(
        shutdown_event.wait(), name="RESTART_SIGNAL_WAIT"
    )
    try:
        done, _pending = await asyncio.wait(
            {gather_task, shutdown_wait_task},
            return_when=asyncio.FIRST_COMPLETED,
        )
        if shutdown_wait_task in done and not gather_task.done():
            logging.info("GRACEFUL_SHUTDOWN_STOPPING_TASKS reason=%s", _RESTART_REASON)
            gather_task.cancel()
            await asyncio.gather(gather_task, return_exceptions=True)
        elif gather_task in done:
            await gather_task
    except asyncio.CancelledError:
        pass
    finally:
        if not shutdown_wait_task.done():
            shutdown_wait_task.cancel()
            await asyncio.gather(shutdown_wait_task, return_exceptions=True)
        if (
            hasattr(coordinator, "option_history")
            and coordinator.option_history is not None
        ):
            try:
                coordinator.option_history._persist_option_prices_cache(force=True)
            except Exception:
                pass
        for task in tasks:
            if not task.done():
                task.cancel()
        for entry in PROVIDER_REGISTRY.values():
            if entry["task"] and not entry["task"].done():
                entry["task"].cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        with _RESTART_LOCK:
            should_restart = bool(_RESTART_REQUESTED)
            _RESTART_LOOP = None
            _RESTART_EVENT = None
    return _RESTART_EXIT_CODE if should_restart else 0


logging.info(
    f"Reached entry point: "
    f"file={globals().get('__file__', '<interactive>')} "
    f"name={__name__!r}"
)

if __name__ == "__main__":
    cli_exit = handle_cli_command()
    if cli_exit is not None:
        logging.shutdown()
        sys.exit(cli_exit)

    exit_code = 1

    try:
        logging.info("Starting asyncio.run(main())")
        exit_code = asyncio.run(main())
    except KeyboardInterrupt:
        logging.info("Interrupted")
        exit_code = 0
    except Exception:
        logging.exception("Application startup or runtime failure")
        exit_code = 1
    finally:
        if exit_code == _RESTART_EXIT_CODE:
            logging.info(
                "GRACEFUL_RESTART_EXEC reason=%s pid=%d", _RESTART_REASON, os.getpid()
            )
            logging.shutdown()
            try:
                sys.stdout.flush()
                sys.stderr.flush()
            except Exception:
                pass
            try:
                os.chdir(_STARTUP_CWD)
            except OSError:
                pass
            if _is_compiled_binary() or _STARTUP_SCRIPT is None:
                exec_argv = [sys.executable, *sys.argv[1:]]
            else:
                exec_argv = [sys.executable, "-u", str(_STARTUP_SCRIPT), *sys.argv[1:]]
            os.execv(sys.executable, exec_argv)
        logging.shutdown()

    sys.exit(exit_code)
