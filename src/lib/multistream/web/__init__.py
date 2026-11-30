"""Operational web dashboard and CLI control package (Step 9)."""

from lib.multistream.web.admin_server import (
    AdminCliProvider,
    AdminTlsAuthMixin,
    DASHBOARD_HTML_TEMPLATE,
    LOGIN_HTML_TEMPLATE,
    _DOCS_MAX_FILE_BYTES,
    _DOCS_PREFERRED_ORDER,
    _INSTANCE_OWNER_THEMES,
    _build_instance_owner_template_vars,
    _call_running_chart_capture_cli,
    _resolve_docs_catalog,
    get_lan_ip,
    handle_cli_command,
    set_web_runtime,
    start_tty_cli_thread,
)

__all__ = [
    "AdminCliProvider",
    "AdminTlsAuthMixin",
    "DASHBOARD_HTML_TEMPLATE",
    "LOGIN_HTML_TEMPLATE",
    "_DOCS_MAX_FILE_BYTES",
    "_DOCS_PREFERRED_ORDER",
    "_INSTANCE_OWNER_THEMES",
    "_build_instance_owner_template_vars",
    "_call_running_chart_capture_cli",
    "_resolve_docs_catalog",
    "get_lan_ip",
    "handle_cli_command",
    "set_web_runtime",
    "start_tty_cli_thread",
]
