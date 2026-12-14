"""Externalized HTML template and static asset loader for the JBOA-RSI dashboard."""

from pathlib import Path
from typing import Optional
import logging

_TEMPLATE_CACHE: dict[str, str] = {}
_STATIC_CACHE: dict[str, str] = {}

ALLOWED_STATIC_ASSETS: dict[str, str] = {
    "dashboard.css": "text/css; charset=utf-8",
    "app.js": "application/javascript; charset=utf-8",
    "charts.js": "application/javascript; charset=utf-8",
    "trade_modals.js": "application/javascript; charset=utf-8",
    "analytics_modals.js": "application/javascript; charset=utf-8",
    "visualize_buy.js": "application/javascript; charset=utf-8",
}


def _candidate_template_dirs(base_dir: Optional[Path] = None) -> list[Path]:
    search_dirs: list[Path] = [Path(__file__).resolve().parent]
    if base_dir is not None:
        try:
            bdir = Path(base_dir).resolve() / "lib" / "multistream" / "templates"
            if bdir not in search_dirs:
                search_dirs.append(bdir)
        except Exception:
            pass
    try:
        cwd_dir = Path.cwd() / "lib" / "multistream" / "templates"
        if cwd_dir not in search_dirs:
            search_dirs.append(cwd_dir)
    except Exception:
        pass
    return search_dirs


def get_templates_dir(base_dir: Optional[Path] = None) -> Path:
    """Resolve the directory holding externalized dashboard HTML templates.

    Checks the package directory first (standard uncompiled layout) and falls
    back to ``<base_dir>/lib/multistream/templates`` for Nuitka/PyInstaller
    compiled deployments.
    """
    candidates = _candidate_template_dirs(base_dir=base_dir)
    for candidate in candidates:
        try:
            if candidate.is_dir():
                return candidate
        except OSError:
            continue
    return candidates[0]


def get_static_dir(base_dir: Optional[Path] = None) -> Path:
    """Resolve the directory holding externalized dashboard CSS/JS assets."""
    candidates = [d / "static" for d in _candidate_template_dirs(base_dir=base_dir)]
    for candidate in candidates:
        try:
            if candidate.is_dir():
                return candidate
        except OSError:
            continue
    return candidates[0]


def load_template(
    filename: str,
    *,
    base_dir: Optional[Path] = None,
    use_cache: bool = True,
) -> str:
    """Load an HTML template file as UTF-8 text.

    Raises ``FileNotFoundError`` with an actionable log message if the template
    file is missing so startup fails fast instead of serving an empty page.
    """
    if not isinstance(filename, str):
        raise ValueError(f"Invalid template filename: {filename!r}")
    safe_name = Path(filename).name
    if safe_name != filename or not safe_name:
        raise ValueError(f"Invalid template filename: {filename!r}")

    if use_cache and safe_name in _TEMPLATE_CACHE:
        return _TEMPLATE_CACHE[safe_name]

    search_dirs = _candidate_template_dirs(base_dir=base_dir)
    for directory in search_dirs:
        try:
            resolved_dir = directory.resolve()
            candidate = (resolved_dir / safe_name).resolve()
            if not candidate.is_relative_to(resolved_dir):
                raise ValueError(f"Template path escapes template directory: {filename!r}")
            if candidate.is_file():
                content = candidate.read_text(encoding="utf-8")
                if use_cache:
                    _TEMPLATE_CACHE[safe_name] = content
                return content
        except ValueError:
            raise
        except OSError as exc:
            logging.error(
                "TEMPLATE_LOAD_ERROR file=%s path=%s err=%s",
                safe_name,
                directory / safe_name,
                exc,
            )
            raise

    searched = ", ".join(str(d / safe_name) for d in search_dirs)
    logging.error(
        "TEMPLATE_NOT_FOUND file=%s searched=[%s]", safe_name, searched
    )
    raise FileNotFoundError(
        f"Dashboard HTML template {safe_name!r} not found (searched: {searched})"
    )


def load_static_asset(
    filename: str,
    *,
    base_dir: Optional[Path] = None,
    use_cache: bool = True,
) -> tuple[str, str]:
    """Load an allowlisted dashboard static asset (CSS/JS) as ``(text, content_type)``.

    Enforces a strict filename allowlist and directory-containment check so
    path traversal or arbitrary file reads are rejected.
    """
    if not isinstance(filename, str):
        raise ValueError(f"Invalid static asset filename: {filename!r}")
    safe_name = Path(filename).name
    if (
        not safe_name
        or safe_name != filename
        or "/" in filename
        or "\\" in filename
        or safe_name not in ALLOWED_STATIC_ASSETS
    ):
        raise ValueError(f"Disallowed static asset filename: {filename!r}")

    content_type = ALLOWED_STATIC_ASSETS[safe_name]
    if use_cache and safe_name in _STATIC_CACHE:
        return _STATIC_CACHE[safe_name], content_type

    search_dirs = [d / "static" for d in _candidate_template_dirs(base_dir=base_dir)]
    for directory in search_dirs:
        try:
            if not directory.is_dir():
                continue
            resolved_dir = directory.resolve()
            candidate = (resolved_dir / safe_name).resolve()
            if not candidate.is_relative_to(resolved_dir):
                raise ValueError(f"Static asset path escapes static directory: {filename!r}")
            if candidate.is_file():
                content = candidate.read_text(encoding="utf-8")
                if use_cache:
                    _STATIC_CACHE[safe_name] = content
                return content, content_type
        except ValueError:
            raise
        except OSError as exc:
            logging.error(
                "STATIC_ASSET_LOAD_ERROR file=%s path=%s err=%s",
                safe_name,
                directory / safe_name,
                exc,
            )
            raise

    searched = ", ".join(str(d / safe_name) for d in search_dirs)
    logging.error(
        "STATIC_ASSET_NOT_FOUND file=%s searched=[%s]", safe_name, searched
    )
    raise FileNotFoundError(
        f"Dashboard static asset {safe_name!r} not found (searched: {searched})"
    )


def clear_template_cache() -> None:
    """Clear in-memory template and static asset caches (useful for tests or hot reload)."""
    _TEMPLATE_CACHE.clear()
    _STATIC_CACHE.clear()
