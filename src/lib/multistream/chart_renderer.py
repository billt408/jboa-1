"""Pure-Python anti-aliased PNG renderer for 1-minute per-symbol kinematics charts.

Extracted from ``multiStreamRSI.py`` (Refactor Step 3) with zero rendering or
logic changes. Renders a 3-panel price/velocity/acceleration + projection +
provider telemetry PNG using only the Python standard library (``zlib`` /
``struct``) plus ``lib.multistream.time_utils`` and ``lib.multistream.indicators``.
"""

import math
import re
import struct
import zlib

from lib.multistream import indicators as _indicators
from lib.multistream.time_utils import (
    MARKET_TZ,
    UTC,
    as_display_tz,
    as_utc,
    display_tz_abbr,
)

__all__ = [
    "_FONT_5X7",
    "_PngCanvas",
    "_fmt_price_val",
    "_fmt_signed",
    "_parse_bar_label_utc",
    "_safe_num",
    "_sanitize_ascii_text",
    "_wrap_text_lines",
    "render_kinematics_chart_png",
]


# Compact crisp 5x7 pixel font covering printable ASCII (32..126).
_FONT_5X7 = {
    " ": (0, 0, 0, 0, 0, 0, 0),
    "!": (4, 4, 4, 4, 4, 0, 4),
    '"': (10, 10, 10, 0, 0, 0, 0),
    "#": (10, 10, 31, 10, 31, 10, 10),
    "$": (4, 15, 20, 14, 5, 30, 4),
    "%": (24, 25, 2, 4, 8, 19, 3),
    "&": (12, 18, 20, 8, 21, 18, 13),
    "'": (4, 4, 8, 0, 0, 0, 0),
    "(": (2, 4, 8, 8, 8, 4, 2),
    ")": (8, 4, 2, 2, 2, 4, 8),
    "*": (0, 4, 21, 14, 21, 4, 0),
    "+": (0, 4, 4, 31, 4, 4, 0),
    ",": (0, 0, 0, 0, 4, 4, 8),
    "-": (0, 0, 0, 31, 0, 0, 0),
    ".": (0, 0, 0, 0, 0, 12, 12),
    "/": (1, 2, 2, 4, 8, 8, 16),
    "0": (14, 17, 19, 21, 25, 17, 14),
    "1": (4, 12, 4, 4, 4, 4, 14),
    "2": (14, 17, 1, 2, 4, 8, 31),
    "3": (31, 2, 4, 2, 1, 17, 14),
    "4": (2, 6, 10, 18, 31, 2, 2),
    "5": (31, 16, 30, 1, 1, 17, 14),
    "6": (6, 8, 16, 30, 17, 17, 14),
    "7": (31, 1, 2, 4, 8, 8, 8),
    "8": (14, 17, 17, 14, 17, 17, 14),
    "9": (14, 17, 17, 15, 1, 2, 12),
    ":": (0, 12, 12, 0, 12, 12, 0),
    ";": (0, 12, 12, 0, 12, 4, 8),
    "<": (2, 4, 8, 16, 8, 4, 2),
    "=": (0, 0, 31, 0, 31, 0, 0),
    ">": (8, 4, 2, 1, 2, 4, 8),
    "?": (14, 17, 1, 2, 4, 0, 4),
    "@": (14, 17, 23, 21, 23, 16, 14),
    "A": (14, 17, 17, 31, 17, 17, 17),
    "B": (30, 17, 17, 30, 17, 17, 30),
    "C": (14, 17, 16, 16, 16, 17, 14),
    "D": (28, 18, 17, 17, 17, 18, 28),
    "E": (31, 16, 16, 30, 16, 16, 31),
    "F": (31, 16, 16, 30, 16, 16, 16),
    "G": (14, 17, 16, 23, 17, 17, 15),
    "H": (17, 17, 17, 31, 17, 17, 17),
    "I": (14, 4, 4, 4, 4, 4, 14),
    "J": (7, 2, 2, 2, 2, 18, 12),
    "K": (17, 18, 20, 24, 20, 18, 17),
    "L": (16, 16, 16, 16, 16, 16, 31),
    "M": (17, 27, 21, 21, 17, 17, 17),
    "N": (17, 25, 21, 19, 17, 17, 17),
    "O": (14, 17, 17, 17, 17, 17, 14),
    "P": (30, 17, 17, 30, 16, 16, 16),
    "Q": (14, 17, 17, 17, 21, 18, 13),
    "R": (30, 17, 17, 30, 20, 18, 17),
    "S": (15, 16, 16, 14, 1, 1, 30),
    "T": (31, 4, 4, 4, 4, 4, 4),
    "U": (17, 17, 17, 17, 17, 17, 14),
    "V": (17, 17, 17, 17, 17, 10, 4),
    "W": (17, 17, 17, 21, 21, 27, 17),
    "X": (17, 17, 10, 4, 10, 17, 17),
    "Y": (17, 17, 10, 4, 4, 4, 4),
    "Z": (31, 1, 2, 4, 8, 16, 31),
    "[": (14, 8, 8, 8, 8, 8, 14),
    "\\": (16, 8, 8, 4, 2, 2, 1),
    "]": (14, 2, 2, 2, 2, 2, 14),
    "^": (4, 10, 17, 0, 0, 0, 0),
    "_": (0, 0, 0, 0, 0, 0, 31),
    "`": (8, 4, 2, 0, 0, 0, 0),
    "a": (0, 0, 14, 1, 15, 17, 15),
    "b": (16, 16, 22, 25, 17, 17, 30),
    "c": (0, 0, 14, 16, 16, 17, 14),
    "d": (1, 1, 13, 19, 17, 17, 15),
    "e": (0, 0, 14, 17, 31, 16, 14),
    "f": (6, 9, 8, 28, 8, 8, 8),
    "g": (0, 15, 17, 17, 15, 1, 14),
    "h": (16, 16, 22, 25, 17, 17, 17),
    "i": (4, 0, 12, 4, 4, 4, 14),
    "j": (2, 0, 6, 2, 2, 18, 12),
    "k": (16, 16, 18, 20, 24, 20, 18),
    "l": (12, 4, 4, 4, 4, 4, 14),
    "m": (0, 0, 26, 21, 21, 21, 17),
    "n": (0, 0, 22, 25, 17, 17, 17),
    "o": (0, 0, 14, 17, 17, 17, 14),
    "p": (0, 0, 30, 17, 30, 16, 16),
    "q": (0, 0, 13, 19, 15, 1, 1),
    "r": (0, 0, 22, 25, 16, 16, 16),
    "s": (0, 0, 15, 16, 14, 1, 30),
    "t": (8, 8, 28, 8, 8, 9, 6),
    "u": (0, 0, 17, 17, 17, 19, 13),
    "v": (0, 0, 17, 17, 17, 10, 4),
    "w": (0, 0, 17, 17, 21, 21, 10),
    "x": (0, 0, 17, 10, 4, 10, 17),
    "y": (0, 0, 17, 17, 15, 1, 14),
    "z": (0, 0, 31, 2, 4, 8, 31),
    "{": (6, 8, 8, 16, 8, 8, 6),
    "|": (4, 4, 4, 4, 4, 4, 4),
    "}": (12, 2, 2, 1, 2, 2, 12),
    "~": (0, 0, 8, 21, 2, 0, 0),
}


def _sanitize_ascii_text(text):
    if text is None:
        return ""
    s = str(text)
    replacements = {
        "\u2022": "|",
        "\u00b7": "|",
        "\u0394": "Delta",
        "\u00b2": "^2",
        "\u2265": ">=",
        "\u2264": "<=",
        "\u2191": "^",
        "\u2197": "/^",
        "\u2193": "v",
        "\u2198": "\\v",
        "\u2605": "*",
        "\u00bd": "0.5",
        "\u2014": "-",
        "\u2013": "-",
        "\u00a0": " ",
        "P\u0302": "P^",
    }
    for src, dst in replacements.items():
        s = s.replace(src, dst)
    return "".join(ch if 32 <= ord(ch) <= 126 else "?" for ch in s)


class _PngCanvas:
    """Self-contained pure-Python RGBA canvas with anti-aliased drawing and PNG encoder."""

    def __init__(self, width, height, bg_rgb=(8, 13, 25)):
        self.width = int(width)
        self.height = int(height)
        r, g, b = bg_rgb
        self.buf = bytearray(bytes((r, g, b, 255)) * (self.width * self.height))

    def blend_pixel(self, x, y, color, alpha=1.0):
        if x < 0 or y < 0 or x >= self.width or y >= self.height or alpha <= 0.0:
            return
        if len(color) == 4:
            cr, cg, cb, ca = color
            a = (ca / 255.0) * alpha
        else:
            cr, cg, cb = color
            a = alpha
        if a <= 0.0:
            return
        idx = (y * self.width + x) * 4
        if a >= 0.999:
            self.buf[idx] = cr
            self.buf[idx + 1] = cg
            self.buf[idx + 2] = cb
            self.buf[idx + 3] = 255
            return
        inv = 1.0 - a
        buf = self.buf
        buf[idx] = int(cr * a + buf[idx] * inv + 0.5)
        buf[idx + 1] = int(cg * a + buf[idx + 1] * inv + 0.5)
        buf[idx + 2] = int(cb * a + buf[idx + 2] * inv + 0.5)
        buf[idx + 3] = 255

    def fill_rect(self, x0, y0, x1, y1, color, alpha=1.0):
        ix0 = max(0, int(round(min(x0, x1))))
        iy0 = max(0, int(round(min(y0, y1))))
        ix1 = min(self.width, int(round(max(x0, x1))))
        iy1 = min(self.height, int(round(max(y0, y1))))
        if ix0 >= ix1 or iy0 >= iy1 or alpha <= 0.0:
            return
        if len(color) == 4:
            cr, cg, cb, ca = color
            a = (ca / 255.0) * alpha
        else:
            cr, cg, cb = color
            a = alpha
        if a >= 0.999:
            row_bytes = bytes((cr, cg, cb, 255)) * (ix1 - ix0)
            stride = self.width * 4
            buf = self.buf
            start = iy0 * stride + ix0 * 4
            end = start + (ix1 - ix0) * 4
            for _ in range(iy0, iy1):
                buf[start:end] = row_bytes
                start += stride
                end += stride
            return
        inv = 1.0 - a
        buf = self.buf
        stride = self.width * 4
        rc = cr * a
        gc = cg * a
        bc = cb * a
        for y in range(iy0, iy1):
            idx = y * stride + ix0 * 4
            for _ in range(ix0, ix1):
                buf[idx] = int(rc + buf[idx] * inv + 0.5)
                buf[idx + 1] = int(gc + buf[idx + 1] * inv + 0.5)
                buf[idx + 2] = int(bc + buf[idx + 2] * inv + 0.5)
                idx += 4

    def draw_rect_border(self, x0, y0, x1, y1, color, thickness=1, alpha=1.0):
        t = max(1, int(thickness))
        self.fill_rect(x0, y0, x1, y0 + t, color, alpha=alpha)
        self.fill_rect(x0, y1 - t, x1, y1, color, alpha=alpha)
        self.fill_rect(x0, y0, x0 + t, y1, color, alpha=alpha)
        self.fill_rect(x1 - t, y0, x1, y1, color, alpha=alpha)

    def draw_card(self, x0, y0, x1, y1, fill_rgb, border_rgb):
        self.fill_rect(x0, y0, x1, y1, fill_rgb)
        self.draw_rect_border(x0, y0, x1, y1, border_rgb, thickness=1)

    def draw_line(self, x0, y0, x1, y1, color, width=1.6, alpha=1.0):
        x0f, y0f, x1f, y1f = float(x0), float(y0), float(x1), float(y1)
        dx = x1f - x0f
        dy = y1f - y0f
        seg_len_sq = dx * dx + dy * dy
        if seg_len_sq <= 1e-6:
            self.draw_circle(x0f, y0f, max(0.8, width * 0.5), color, alpha=alpha)
            return
        half_w = max(0.5, float(width) * 0.5)
        pad = half_w + 1.2
        min_x = max(0, int(math.floor(min(x0f, x1f) - pad)))
        max_x = min(self.width - 1, int(math.ceil(max(x0f, x1f) + pad)))
        min_y = max(0, int(math.floor(min(y0f, y1f) - pad)))
        max_y = min(self.height - 1, int(math.ceil(max(y0f, y1f) + pad)))
        inv_len_sq = 1.0 / seg_len_sq
        for py in range(min_y, max_y + 1):
            oy = py - y0f
            for px in range(min_x, max_x + 1):
                ox = px - x0f
                t = (ox * dx + oy * dy) * inv_len_sq
                if t < 0.0:
                    t = 0.0
                elif t > 1.0:
                    t = 1.0
                cx = x0f + t * dx
                cy = y0f + t * dy
                dist = math.hypot(px - cx, py - cy)
                cov = half_w + 0.5 - dist
                if cov > 0.0:
                    self.blend_pixel(px, py, color, alpha=alpha * min(1.0, cov))

    def draw_dashed_line(
        self, x0, y0, x1, y1, color, width=1.2, dash=6.0, gap=4.0, alpha=1.0
    ):
        dx = float(x1) - float(x0)
        dy = float(y1) - float(y0)
        total = math.hypot(dx, dy)
        if total <= 1e-6:
            return
        ux = dx / total
        uy = dy / total
        pos = 0.0
        while pos < total:
            end = min(total, pos + dash)
            self.draw_line(
                x0 + ux * pos,
                y0 + uy * pos,
                x0 + ux * end,
                y0 + uy * end,
                color,
                width=width,
                alpha=alpha,
            )
            pos = end + gap

    def draw_polyline(
        self, pts, color, width=1.8, dashed=False, dash=6.0, gap=4.0, alpha=1.0
    ):
        if len(pts) < 2:
            return
        for idx in range(len(pts) - 1):
            x0, y0 = pts[idx]
            x1, y1 = pts[idx + 1]
            if dashed:
                self.draw_dashed_line(
                    x0, y0, x1, y1, color, width=width, dash=dash, gap=gap, alpha=alpha
                )
            else:
                self.draw_line(x0, y0, x1, y1, color, width=width, alpha=alpha)

    def draw_circle(
        self, cx, cy, radius, fill_color, border_color=None, border_width=1.2, alpha=1.0
    ):
        r = float(radius)
        bw = float(border_width) if border_color is not None else 0.0
        outer = r + bw
        min_x = max(0, int(math.floor(cx - outer - 1)))
        max_x = min(self.width - 1, int(math.ceil(cx + outer + 1)))
        min_y = max(0, int(math.floor(cy - outer - 1)))
        max_y = min(self.height - 1, int(math.ceil(cy + outer + 1)))
        for py in range(min_y, max_y + 1):
            dy = py - cy
            for px in range(min_x, max_x + 1):
                dist = math.hypot(px - cx, dy)
                if dist <= r + 0.5:
                    cov = min(1.0, r + 0.5 - dist)
                    self.blend_pixel(px, py, fill_color, alpha=alpha * cov)
                elif border_color is not None and dist <= outer + 0.5:
                    cov = min(1.0, outer + 0.5 - dist)
                    self.blend_pixel(px, py, border_color, alpha=alpha * cov)

    def draw_star(self, cx, cy, outer_r, inner_r, fill_color, border_color=None):
        verts = []
        for i in range(10):
            r = outer_r if i % 2 == 0 else inner_r
            ang = (-math.pi / 2.0) + (i * math.pi / 5.0)
            verts.append((cx + r * math.cos(ang), cy + r * math.sin(ang)))
        min_x = max(0, int(math.floor(cx - outer_r - 2)))
        max_x = min(self.width - 1, int(math.ceil(cx + outer_r + 2)))
        min_y = max(0, int(math.floor(cy - outer_r - 2)))
        max_y = min(self.height - 1, int(math.ceil(cy + outer_r + 2)))
        nv = len(verts)
        for py in range(min_y, max_y + 1):
            for px in range(min_x, max_x + 1):
                inside = False
                j = nv - 1
                for i in range(nv):
                    xi, yi = verts[i]
                    xj, yj = verts[j]
                    if ((yi > py) != (yj > py)) and (
                        px
                        < (xj - xi)
                        * (py - yi)
                        / ((yj - yi) if (yj - yi) != 0 else 1e-9)
                        + xi
                    ):
                        inside = not inside
                    j = i
                if inside:
                    self.blend_pixel(px, py, fill_color, alpha=1.0)
        if border_color is not None:
            for i in range(nv):
                x0, y0 = verts[i]
                x1, y1 = verts[(i + 1) % nv]
                self.draw_line(x0, y0, x1, y1, border_color, width=1.1)

    def measure_text(self, text, scale=2, spacing=2):
        s = _sanitize_ascii_text(text)
        if not s:
            return 0
        return len(s) * (5 * scale + spacing) - spacing

    def draw_text(
        self, x, y, text, color, scale=2, spacing=2, align="left", bold=False, alpha=1.0
    ):
        s = _sanitize_ascii_text(text)
        if not s:
            return
        sc = max(1, int(scale))
        step = 5 * sc + spacing
        total_w = len(s) * step - spacing
        if align == "center":
            cur_x = int(round(x - total_w / 2.0))
        elif align == "right":
            cur_x = int(round(x - total_w))
        else:
            cur_x = int(round(x))
        base_y = int(round(y))
        cr, cg, cb = color[:3]
        for ch in s:
            glyph = _FONT_5X7.get(ch, _FONT_5X7["?"])
            for row_i, row_bits in enumerate(glyph):
                if not row_bits:
                    continue
                py = base_y + row_i * sc
                for col_i in range(5):
                    if row_bits & (1 << (4 - col_i)):
                        px = cur_x + col_i * sc
                        self.fill_rect(
                            px, py, px + sc, py + sc, (cr, cg, cb), alpha=alpha
                        )
                        if bold:
                            self.fill_rect(
                                px + 1,
                                py,
                                px + sc + 1,
                                py + sc,
                                (cr, cg, cb),
                                alpha=alpha,
                            )
            cur_x += step

    def to_png_bytes(self):
        row_len = self.width * 4
        raw = bytearray((row_len + 1) * self.height)
        buf = self.buf
        out_pos = 0
        for y in range(self.height):
            raw[out_pos] = 0
            in_start = y * row_len
            raw[out_pos + 1 : out_pos + 1 + row_len] = buf[
                in_start : in_start + row_len
            ]
            out_pos += 1 + row_len

        compressed = zlib.compress(bytes(raw), level=4)

        def chunk(tag, data):
            head = tag + data
            return (
                struct.pack("!I", len(data))
                + head
                + struct.pack("!I", zlib.crc32(head) & 0xFFFFFFFF)
            )

        ihdr = struct.pack("!IIBBBBB", self.width, self.height, 8, 6, 0, 0, 0)
        return b"".join(
            [
                b"\x89PNG\r\n\x1a\n",
                chunk(b"IHDR", ihdr),
                chunk(b"IDAT", compressed),
                chunk(b"IEND", b""),
            ]
        )


def _fmt_price_val(val):
    if val is None or not math.isfinite(val):
        return "--"
    if abs(val) >= 100.0:
        return f"${val:.2f}"
    if abs(val) >= 10.0:
        return f"${val:.2f}"
    return f"${val:.3f}"


def _fmt_signed(val, dec=2, suffix=""):
    if val is None or not math.isfinite(val):
        return "--"
    sign = "+" if val >= 0 else ""
    return f"{sign}{val:.{dec}f}{suffix}"


def _wrap_text_lines(text, max_chars):
    words = _sanitize_ascii_text(text).split()
    if not words:
        return []
    lines = []
    cur = words[0]
    for w in words[1:]:
        if len(cur) + 1 + len(w) <= max_chars:
            cur = f"{cur} {w}"
        else:
            lines.append(cur)
            cur = w
    lines.append(cur)
    return lines


def _safe_num(val):
    if val is None or isinstance(val, bool):
        return None
    try:
        f = float(val)
        return f if math.isfinite(f) else None
    except (TypeError, ValueError):
        return None


def _parse_bar_label_utc(raw_ts, idx):
    if not raw_ts:
        return f"t{idx}", None
    s = str(raw_ts).strip()
    try:
        dt_disp = as_display_tz(s)
        return dt_disp.strftime("%H:%M"), int(dt_disp.astimezone(UTC).timestamp() // 60)
    except Exception:
        m = re.search(r"(\d{2}:\d{2})", s)
        return (m.group(1) if m else f"t{idx}"), None


def render_kinematics_chart_png(
    symbol_data,
    smooth_config=None,
    finalized_minute=None,
    width=1440,
    height=860,
):
    """Render a complete 3-panel + projection + provider table PNG snapshot for one symbol."""
    W = max(960, int(width))
    H = max(620, int(height))
    canvas = _PngCanvas(W, H, bg_rgb=(8, 13, 25))

    scfg = smooth_config or {}
    smooth_method = str(
        scfg.get("method") or _indicators.KINEMATICS_SMOOTH_METHOD or "hma"
    ).upper()
    smooth_period = int(
        scfg.get("period")
        or _indicators.KINEMATICS_SMOOTH_PERIOD
        or _indicators.RSI_PERIOD
    )
    rsi_ob = float(
        scfg.get("overbought") or _indicators.KINEMATICS_RSI_OVERBOUGHT or 70.0
    )
    rsi_os = float(
        scfg.get("oversold") or _indicators.KINEMATICS_RSI_OVERSOLD or 30.0
    )

    sym = str(symbol_data.get("symbol") or "--").upper()
    providers = symbol_data.get("providers") or []
    regime = str(symbol_data.get("regime") or "neutral").lower()
    points = symbol_data.get("history_window") or []
    buy_events = symbol_data.get("buy_events") or []
    sell_events = symbol_data.get("sell_events") or []
    cancel_events = symbol_data.get("cancel_events") or []
    entries = symbol_data.get("provider_entries") or []

    REGIME_STYLES = {
        "accelerating_bullish": (
            "ACCELERATING BULLISH",
            (52, 211, 153),
            (6, 78, 59),
            "Strong buyer thrust & momentum expansion",
        ),
        "decelerating_bullish": (
            "DECELERATING BULLISH",
            (34, 211, 238),
            (22, 78, 99),
            "Upward momentum waning / consolidation",
        ),
        "accelerating_bearish": (
            "ACCELERATING BEARISH",
            (251, 113, 133),
            (76, 5, 25),
            "Aggressive selling impulse accelerating",
        ),
        "decelerating_bearish": (
            "DECELERATING BEARISH",
            (251, 191, 36),
            (69, 26, 3),
            "Downside absorption / selling deceleration",
        ),
        "neutral": (
            "NEUTRAL",
            (148, 163, 184),
            (30, 41, 59),
            "Equilibrium / no directional acceleration",
        ),
    }
    r_label, r_fg, r_bg, r_desc = REGIME_STYLES.get(regime, REGIME_STYLES["neutral"])

    C_CARD = (12, 19, 36)
    C_PANEL_BG = (9, 14, 28)
    C_BORDER = (30, 41, 59)
    C_TEXT = (226, 232, 240)
    C_MUTED = (148, 163, 184)
    C_DIM = (100, 116, 139)
    C_CYAN = (34, 211, 238)
    C_CYAN_SOFT = (103, 232, 249)
    C_SKY = (56, 189, 248)
    C_ORANGE = (251, 146, 60)
    C_AMBER = (251, 191, 36)
    C_PURPLE = (192, 132, 252)
    C_INDIGO = (129, 140, 248)
    C_EMERALD = (52, 211, 153)
    C_ROSE = (251, 113, 133)
    C_RED = (239, 68, 68)

    margin = 22
    # ------------------------------------------------------------------
    # HEADER BAR
    # ------------------------------------------------------------------
    badge_w = max(72, canvas.measure_text(sym, scale=2, spacing=1) + 22)
    canvas.draw_card(margin, 12, margin + badge_w, 56, (30, 41, 82), (99, 102, 241))
    canvas.draw_text(
        margin + badge_w // 2,
        27,
        sym,
        (199, 210, 254),
        scale=2,
        spacing=1,
        align="center",
        bold=True,
    )

    title_x = margin + badge_w + 14
    title_str = f"{sym} MULTI-STREAM KINEMATICS ANALYSIS"
    canvas.draw_text(
        title_x, 14, title_str, (248, 250, 252), scale=2, spacing=1, bold=True
    )

    title_end_x = title_x + canvas.measure_text(title_str, scale=2, spacing=1) + 14
    pill_w = canvas.measure_text(r_label, scale=1, spacing=1) + 18
    canvas.draw_card(title_end_x, 13, title_end_x + pill_w, 31, r_bg, r_fg)
    canvas.draw_text(
        title_end_x + pill_w // 2,
        18,
        r_label,
        r_fg,
        scale=1,
        spacing=1,
        align="center",
        bold=True,
    )

    c_close = _safe_num(symbol_data.get("close"))
    c_rsi = _safe_num(symbol_data.get("rsi"))
    ts_str = "--"
    if finalized_minute is not None:
        dt_disp = as_display_tz(finalized_minute)
        dt_et = as_utc(finalized_minute).astimezone(MARKET_TZ)
        tz_lbl = display_tz_abbr(dt_disp)
        ts_str = f"{dt_disp.strftime('%Y-%m-%d %H:%M')} {tz_lbl} ({dt_et.strftime('%H:%M')} ET)"
    elif symbol_data.get("latest_bar_timestamp"):
        try:
            dt_disp = as_display_tz(symbol_data.get("latest_bar_timestamp"))
            ts_str = f"{dt_disp.strftime('%Y-%m-%d %H:%M')} {display_tz_abbr(dt_disp)}"
        except Exception:
            ts_str = str(symbol_data.get("latest_bar_timestamp"))[:19]

    feeds_desc = ",".join(providers) if providers else "NONE"
    sub_str = (
        f"Bar: {ts_str}  |  Close: {_fmt_price_val(c_close)}  |  "
        f"RSI(14): {f'{c_rsi:.1f}' if c_rsi is not None else '--'}  |  Feeds({len(providers)}): {feeds_desc}"
    )
    max_sub_chars = max(40, (W - margin - title_x) // 11)
    if len(sub_str) > max_sub_chars:
        sub_str = sub_str[: max_sub_chars - 3] + "..."
    canvas.draw_text(title_x, 40, sub_str, C_MUTED, scale=2, spacing=1)

    # ------------------------------------------------------------------
    # MAIN ROW: LEFT PROJECTION CARD & RIGHT 3-PANEL CHART CARD
    # ------------------------------------------------------------------
    top_y = 66
    main_h = 468
    bot_y = top_y + main_h
    left_w = min(440, max(380, int((W - 2 * margin - 16) * 0.31)))
    left_x0 = margin
    left_x1 = left_x0 + left_w
    right_x0 = left_x1 + 16
    right_x1 = W - margin

    # Left Card: NEXT-STEP PROJECTION
    canvas.draw_card(left_x0, top_y, left_x1, bot_y, C_CARD, C_BORDER)
    lx = left_x0 + 16
    rx = left_x1 - 16
    canvas.draw_text(
        lx, top_y + 14, "NEXT-STEP PROJECTION", C_MUTED, scale=2, spacing=1, bold=True
    )
    canvas.draw_text(
        rx,
        top_y + 16,
        f"{smooth_method}({smooth_period}) SYNCED",
        C_INDIGO,
        scale=1,
        spacing=2,
        align="right",
        bold=True,
    )

    canvas.draw_text(
        lx, top_y + 42, "P(t+1) = P(t) + v(t) + 0.5*a(t)", C_DIM, scale=1, spacing=2
    )
    proj_price = _safe_num(symbol_data.get("projected_price_next"))
    proj_delta = _safe_num(symbol_data.get("projected_delta"))
    proj_delta_pct = _safe_num(symbol_data.get("projected_delta_pct"))

    canvas.draw_text(
        lx,
        top_y + 62,
        _fmt_price_val(proj_price),
        C_CYAN_SOFT,
        scale=4,
        spacing=2,
        bold=True,
    )
    canvas.draw_text(
        rx, top_y + 56, "Expected Delta", C_MUTED, scale=1, spacing=2, align="right"
    )
    if proj_delta is not None and proj_delta_pct is not None:
        d_col = C_EMERALD if proj_delta > 0 else (C_ROSE if proj_delta < 0 else C_TEXT)
        d_str = f"{_fmt_signed(proj_delta, 2)} ({_fmt_signed(proj_delta_pct, 2, '%')})"
    else:
        d_col = C_MUTED
        d_str = "--"
    canvas.draw_text(
        rx, top_y + 74, d_str, d_col, scale=2, spacing=1, align="right", bold=True
    )

    canvas.fill_rect(lx, top_y + 104, rx, top_y + 105, C_BORDER)

    c_smooth = _safe_num(symbol_data.get("smoothed_close"))
    if c_smooth is None and points:
        c_smooth = _safe_num(points[-1].get("smoothed_close"))
    c_pv = _safe_num(symbol_data.get("smoothed_velocity"))
    if c_pv is None:
        c_pv = _safe_num(symbol_data.get("price_velocity"))
    c_pa = _safe_num(symbol_data.get("smoothed_acceleration"))
    if c_pa is None:
        c_pa = _safe_num(symbol_data.get("price_acceleration"))
    c_rv = _safe_num(symbol_data.get("rsi_velocity"))
    c_ra = _safe_num(symbol_data.get("rsi_acceleration"))
    rsi_zone_str = str(symbol_data.get("rsi_zone") or "unknown").replace("_", " ")
    cross_str = str(symbol_data.get("crossover_signal") or "none").replace("_", " ")
    action_str = str(symbol_data.get("trading_action") or "Hold / Monitor")

    kv_rows = [
        ("Current Close:", _fmt_price_val(c_close), C_TEXT),
        ("Smoothed Close:", _fmt_price_val(c_smooth), C_INDIGO),
        (
            "Price Vel (v):",
            _fmt_signed(c_pv, 2, "/m"),
            C_EMERALD if (c_pv or 0) > 0 else (C_ROSE if (c_pv or 0) < 0 else C_TEXT),
        ),
        ("Price Acc (a):", _fmt_signed(c_pa, 2, "/m2"), C_ORANGE),
        (
            "RSI (14):",
            f"{c_rsi:.2f}" if c_rsi is not None else "--",
            (
                C_ROSE
                if (c_rsi is not None and c_rsi >= rsi_ob)
                else (
                    C_EMERALD if (c_rsi is not None and c_rsi <= rsi_os) else C_PURPLE
                )
            ),
        ),
        (
            "RSI Vel / Acc:",
            f"{_fmt_signed(c_rv, 2)} / {_fmt_signed(c_ra, 2)}",
            C_TEXT,
        ),
        ("RSI Boundary:", rsi_zone_str, C_TEXT),
        ("Crossover:", cross_str, C_CYAN if cross_str != "none" else C_MUTED),
        ("Action:", action_str[:22], C_AMBER),
    ]
    cur_ky = top_y + 116
    for k_lbl, k_val, k_col in kv_rows:
        canvas.draw_text(lx, cur_ky, k_lbl, C_MUTED, scale=2, spacing=1)
        canvas.draw_text(
            rx, cur_ky, k_val, k_col, scale=2, spacing=1, align="right", bold=True
        )
        cur_ky += 26

    canvas.fill_rect(lx, top_y + 356, rx, top_y + 357, C_BORDER)
    canvas.draw_text(
        lx,
        top_y + 365,
        "CHART KEY (ALL 3 PANELS)",
        C_DIM,
        scale=1,
        spacing=2,
        bold=True,
    )
    legend_items = [
        (lx, top_y + 378, (226, 232, 240), "line", "Close Price"),
        (lx + 200, top_y + 378, C_INDIGO, "dash", f"{smooth_method} Smooth"),
        (lx, top_y + 396, C_CYAN, "dot", "Proj +1m"),
        (lx + 200, top_y + 396, C_RED, "star", "Executed Buy"),
        (lx, top_y + 414, C_SKY, "line", "Velocity (v)"),
        (lx + 200, top_y + 414, C_ORANGE, "line", "Accel (a)"),
        (lx, top_y + 432, C_PURPLE, "line", f"RSI ({int(rsi_os)}/{int(rsi_ob)})"),
        (lx + 200, top_y + 432, C_AMBER, "star", "Executed Sell"),
        (lx, top_y + 450, C_MUTED, "star", "Canceled"),
    ]
    for item_x, item_y, col, shape, lbl in legend_items:
        mid_y = item_y + 6
        if shape == "line":
            canvas.draw_line(item_x, mid_y, item_x + 18, mid_y, col, width=2.2)
        elif shape == "dash":
            canvas.draw_dashed_line(
                item_x, mid_y, item_x + 18, mid_y, col, width=2.0, dash=4, gap=3
            )
        elif shape == "dot":
            canvas.draw_circle(item_x + 9, mid_y, 4.0, col)
        elif shape == "star":
            canvas.draw_star(item_x + 9, mid_y, 6.0, 2.6, col)
        canvas.draw_text(item_x + 24, item_y, lbl, C_MUTED, scale=2, spacing=1)

    # ------------------------------------------------------------------
    # RIGHT CARD: 3-PANEL SYNCHRONIZED KINEMATIC CROSSOVER
    # ------------------------------------------------------------------
    canvas.draw_card(right_x0, top_y, right_x1, bot_y, C_CARD, C_BORDER)
    rcx0 = right_x0 + 16
    rcx1 = right_x1 - 16
    canvas.draw_text(
        rcx0,
        top_y + 14,
        "3-PANEL KINEMATIC CROSSOVER",
        C_TEXT,
        scale=2,
        spacing=1,
        bold=True,
    )
    canvas.draw_circle(rcx1 - 366, top_y + 20, 4.0, C_ORANGE)
    canvas.draw_text(rcx1 - 357, top_y + 16, "a=0 Lead", C_MUTED, scale=1, spacing=2)
    canvas.draw_circle(rcx1 - 274, top_y + 20, 4.0, C_SKY)
    canvas.draw_text(rcx1 - 265, top_y + 16, "v=0 Conf", C_MUTED, scale=1, spacing=2)
    canvas.draw_star(rcx1 - 180, top_y + 20, 5.5, 2.4, C_RED)
    canvas.draw_text(rcx1 - 170, top_y + 16, "Buy", C_ROSE, scale=1, spacing=2)
    canvas.draw_star(rcx1 - 120, top_y + 20, 5.5, 2.4, C_AMBER)
    canvas.draw_text(rcx1 - 110, top_y + 16, "Sell", C_AMBER, scale=1, spacing=2)
    canvas.draw_star(rcx1 - 56, top_y + 20, 5.5, 2.4, C_MUTED)
    canvas.draw_text(rcx1 - 46, top_y + 16, "Cxl", C_MUTED, scale=1, spacing=2)

    # Panel plot geometry inside right card (left gutter holds Panel Name + Y-ticks with zero overlap)
    plot_x0 = right_x0 + 140
    plot_x1 = right_x1 - 22
    plot_w = plot_x1 - plot_x0

    p1_top, p1_bot = top_y + 52, top_y + 168
    p2_top, p2_bot = top_y + 190, top_y + 298
    p3_top, p3_bot = top_y + 320, top_y + 428
    axis_y = top_y + 440

    # Panel backgrounds
    canvas.draw_card(plot_x0, p1_top, plot_x1, p1_bot, C_PANEL_BG, (24, 34, 54))
    canvas.draw_card(plot_x0, p2_top, plot_x1, p2_bot, C_PANEL_BG, (24, 34, 54))
    canvas.draw_card(plot_x0, p3_top, plot_x1, p3_bot, C_PANEL_BG, (24, 34, 54))

    if not points:
        canvas.draw_text(
            (plot_x0 + plot_x1) // 2,
            (p2_top + p2_bot) // 2 - 7,
            "Waiting for closed minute bars...",
            C_MUTED,
            scale=2,
            spacing=1,
            align="center",
        )
    else:
        n = len(points)
        usable_w = max(60.0, plot_w - 76.0)
        if n == 1:
            x_at = lambda i: plot_x0 + 28.0 + i * min(48.0, usable_w * 0.5)
            next_x = plot_x1 - 30.0
        else:
            x_at = (
                lambda i: plot_x0
                + 16.0
                + (i / float(max(1, n - 1))) * (usable_w - 28.0)
            )
            next_x = plot_x1 - 30.0

        # Compute Y ranges for all 3 panels
        closes = [_safe_num(p.get("close")) for p in points]
        smooths = [_safe_num(p.get("smoothed_close")) for p in points]
        all_p = [v for v in closes + smooths if v is not None]
        if proj_price is not None:
            all_p.append(proj_price)
        if not all_p:
            all_p = [c_close or 100.0]
        min_p = min(all_p)
        max_p = max(all_p)
        pad_p = max(0.02, (max_p - min_p) * 0.10)
        lo_p = min_p - pad_p
        hi_p = max_p + pad_p
        span_p = max(0.02, hi_p - lo_p)
        mid_p = (lo_p + hi_p) * 0.5

        def y_price(val):
            return p1_top + 8 + (1.0 - (val - lo_p) / span_p) * (p1_bot - p1_top - 16)

        vels = [
            (
                _safe_num(p.get("smoothed_velocity"))
                if _safe_num(p.get("smoothed_velocity")) is not None
                else (_safe_num(p.get("price_velocity")) or 0.0)
            )
            for p in points
        ]
        accs = [
            (
                _safe_num(p.get("smoothed_acceleration"))
                if _safe_num(p.get("smoothed_acceleration")) is not None
                else (_safe_num(p.get("price_acceleration")) or 0.0)
            )
            for p in points
        ]
        max_va = max([0.05] + [abs(v) for v in vels] + [abs(a) for a in accs]) * 1.15
        mid_va_y = (p2_top + p2_bot) * 0.5
        half_va_h = (p2_bot - p2_top - 16) * 0.5

        def y_va(val):
            return mid_va_y - (val / max_va) * half_va_h

        def y_rsi(val):
            clamped = min(100.0, max(0.0, val))
            return p3_top + 6 + (1.0 - clamped / 100.0) * (p3_bot - p3_top - 12)

        # Synchronized vertical minute grid lines (behind series across all 3 panels)
        tick_labels = []
        bar_min_indices = []
        last_lbl_x = -999.0
        latest_bar_x = x_at(n - 1)
        lbl_step = 1 if n <= 8 else (3 if n <= 15 else 4)
        for i, pt in enumerate(points):
            bx = x_at(i)
            lbl, min_idx = _parse_bar_label_utc(
                pt.get("timestamp") or pt.get("minute"), i
            )
            bar_min_indices.append(min_idx)
            min_num = None
            if ":" in lbl:
                try:
                    min_num = int(lbl.split(":")[1])
                except ValueError:
                    min_num = None
            is_5m = min_num is not None and (min_num % 5 == 0)
            is_last = i == n - 1
            grid_col = (71, 85, 105) if is_5m else (38, 49, 70)
            for py0, py1 in ((p1_top, p1_bot), (p2_top, p2_bot), (p3_top, p3_bot)):
                canvas.draw_dashed_line(
                    bx, py0 + 2, bx, py1 - 2, grid_col, width=1.0, dash=3, gap=3
                )

            fits_prev = bx - last_lbl_x >= 72.0
            fits_latest = is_last or (latest_bar_x - bx >= 72.0)
            fits_next = (next_x - bx >= 60.0) or (proj_price is None)
            if (
                (i == 0 or is_5m or (i % lbl_step == 0) or is_last)
                and fits_prev
                and fits_latest
                and fits_next
            ):
                tick_labels.append((bx, lbl, C_TEXT if is_last else C_MUTED))
                last_lbl_x = bx

        if proj_price is not None:
            for py0, py1 in ((p1_top, p1_bot), (p2_top, p2_bot), (p3_top, p3_bot)):
                canvas.draw_dashed_line(
                    next_x,
                    py0 + 2,
                    next_x,
                    py1 - 2,
                    C_CYAN,
                    width=1.0,
                    dash=3,
                    gap=3,
                    alpha=0.55,
                )
            tick_labels.append((next_x, "+1m", C_CYAN))

        for tx, tlbl, tcol in tick_labels:
            canvas.draw_text(tx, axis_y, tlbl, tcol, scale=2, spacing=1, align="center")

        # --------------------------------------------------------------
        # PANEL 1: PRICE HEADER, LEFT Y-TICKS, GRID, CURVES, +1M, BUY/SELL
        # --------------------------------------------------------------
        canvas.draw_text(
            plot_x0,
            p1_top - 15,
            "PANEL 1: PRICE ($)",
            C_TEXT,
            scale=1,
            spacing=2,
            bold=True,
        )
        p1_readout = (
            f"Close:{_fmt_price_val(closes[-1])}  Smooth:{_fmt_price_val(smooths[-1])}  "
            f"Proj+1m:{_fmt_price_val(proj_price)}"
        )
        canvas.draw_text(
            plot_x1,
            p1_top - 15,
            p1_readout,
            C_CYAN_SOFT,
            scale=1,
            spacing=2,
            align="right",
        )

        canvas.draw_text(
            right_x0 + 12,
            (p1_top + p1_bot) // 2 - 7,
            "Price",
            C_INDIGO,
            scale=2,
            spacing=1,
            bold=True,
        )
        canvas.draw_text(
            plot_x0 - 8,
            p1_top + 4,
            _fmt_price_val(hi_p),
            C_MUTED,
            scale=1,
            spacing=2,
            align="right",
        )
        canvas.draw_text(
            plot_x0 - 8,
            (p1_top + p1_bot) // 2 - 3,
            _fmt_price_val(mid_p),
            C_DIM,
            scale=1,
            spacing=2,
            align="right",
        )
        canvas.draw_text(
            plot_x0 - 8,
            p1_bot - 11,
            _fmt_price_val(lo_p),
            C_MUTED,
            scale=1,
            spacing=2,
            align="right",
        )
        canvas.draw_dashed_line(
            plot_x0 + 2,
            (p1_top + p1_bot) * 0.5,
            plot_x1 - 2,
            (p1_top + p1_bot) * 0.5,
            (30, 41, 59),
            width=1.0,
            dash=4,
            gap=4,
        )

        close_pts = [
            (x_at(i), y_price(v)) for i, v in enumerate(closes) if v is not None
        ]
        smooth_pts = [
            (x_at(i), y_price(v)) for i, v in enumerate(smooths) if v is not None
        ]
        if smooth_pts:
            canvas.draw_polyline(
                smooth_pts, C_INDIGO, width=1.8, dashed=True, dash=5, gap=3
            )
        if close_pts:
            canvas.draw_polyline(close_pts, (241, 245, 249), width=2.1)
            lx_pt, ly_pt = close_pts[-1]
            canvas.draw_circle(lx_pt, ly_pt, 3.5, (241, 245, 249), border_color=C_CARD)
            if proj_price is not None:
                ny_pt = y_price(proj_price)
                canvas.draw_dashed_line(
                    lx_pt, ly_pt, next_x, ny_pt, C_CYAN, width=1.8, dash=4, gap=3
                )
                canvas.draw_circle(
                    next_x, ny_pt, 4.5, C_CYAN, border_color=C_CARD, border_width=1.4
                )

        # Executed option buy/sell markers pinned accurately to bar minutes
        first_bar_min_idx = next((m for m in bar_min_indices if m is not None), None)
        last_bar_min_idx = bar_min_indices[-1] if bar_min_indices else None

        def _resolve_event_bar(ev):
            _, ev_min = _parse_bar_label_utc(
                ev.get("canceled_at_utc") or ev.get("minute_utc") or ev.get("executed_at_utc"), 0
            )
            _, trig_min = _parse_bar_label_utc(ev.get("trigger_minute_utc"), 0)
            for cand in (ev_min, trig_min):
                if cand is not None and cand in bar_min_indices:
                    return bar_min_indices.index(cand), False
            if (
                proj_price is not None
                and last_bar_min_idx is not None
                and (ev_min == last_bar_min_idx + 1 or trig_min == last_bar_min_idx + 1)
            ):
                return len(points), True
            if first_bar_min_idx is not None and last_bar_min_idx is not None:
                for cand in (ev_min, trig_min):
                    if cand is None or cand < first_bar_min_idx or cand > last_bar_min_idx:
                        continue
                    best_i = None
                    best_d = 999
                    for idx, bm in enumerate(bar_min_indices):
                        if bm is None:
                            continue
                        d = abs(bm - cand)
                        if d <= 2 and d < best_d:
                            best_d = d
                            best_i = idx
                    if best_i is not None:
                        return best_i, False
            return None, False

        buy_placed_cols = set()
        for ev in buy_events:
            if isinstance(ev, dict) and not ev.get("dry_run"):
                ci, _ = _resolve_event_bar(ev)
                if ci is not None:
                    buy_placed_cols.add(ci)

        sell_placed_cols = set()
        for ev in sell_events:
            if isinstance(ev, dict) and not ev.get("dry_run"):
                ci, _ = _resolve_event_bar(ev)
                if ci is not None:
                    sell_placed_cols.add(ci)

        cancel_placed_cols = set()
        for ev in cancel_events:
            if isinstance(ev, dict) and not ev.get("dry_run"):
                ci, _ = _resolve_event_bar(ev)
                if ci is not None:
                    cancel_placed_cols.add(ci)

        def _draw_trade_events(events, star_color, label_prefix, slot_kind="buy"):
            for ev in events:
                if not isinstance(ev, dict) or ev.get("dry_run"):
                    continue
                b_idx, is_proj_col = _resolve_event_bar(ev)
                if b_idx is None:
                    continue
                if is_proj_col:
                    bx = next_x
                    by = y_price(proj_price)
                else:
                    bx = x_at(b_idx)
                    bp = closes[b_idx] if closes[b_idx] is not None else c_close
                    by = y_price(bp) if bp is not None else (p1_top + p1_bot) * 0.5

                col_kinds = []
                if b_idx in buy_placed_cols:
                    col_kinds.append("buy")
                if b_idx in sell_placed_cols:
                    col_kinds.append("sell")
                if b_idx in cancel_placed_cols:
                    col_kinds.append("cancel")
                if len(col_kinds) > 1 and slot_kind in col_kinds:
                    step = col_kinds.index(slot_kind) - (len(col_kinds) - 1) / 2.0
                    x_shift = step * 2.5
                    y_shift = step * 6.5
                else:
                    x_shift = 0.0
                    y_shift = 0.0
                draw_bx = bx + x_shift
                draw_by = max(p1_top + 9, min(p1_bot - 9, by + y_shift))

                for py0, py1 in ((p1_top, p1_bot), (p2_top, p2_bot), (p3_top, p3_bot)):
                    canvas.draw_dashed_line(
                        draw_bx,
                        py0 + 2,
                        draw_bx,
                        py1 - 2,
                        star_color,
                        width=1.2,
                        dash=3,
                        gap=3,
                        alpha=0.55,
                    )
                if slot_kind == "cancel":
                    canvas.draw_circle(
                        draw_bx,
                        draw_by,
                        2.7,
                        (2, 6, 23),
                        border_color=star_color,
                        border_width=1.35,
                        alpha=0.92,
                    )
                    d_off = 2.0
                    canvas.draw_line(
                        draw_bx - d_off,
                        draw_by + d_off,
                        draw_bx + d_off,
                        draw_by - d_off,
                        star_color,
                        width=1.35,
                        alpha=1.0,
                    )
                else:
                    canvas.draw_star(
                        draw_bx, draw_by, 7.5, 3.2, star_color, border_color=(2, 6, 23)
                    )
                place_below = len(col_kinds) > 1 and slot_kind in col_kinds and col_kinds.index(slot_kind) > 0
                lbl_y = (
                    min(p1_bot - 10, draw_by + 11)
                    if place_below
                    else max(p1_top + 4, draw_by - 16)
                )
                canvas.draw_text(
                    draw_bx,
                    lbl_y,
                    label_prefix,
                    star_color,
                    scale=1,
                    spacing=1,
                    align="center",
                    bold=True,
                )

        _draw_trade_events(cancel_events, (255, 59, 48), "CXL", slot_kind="cancel")
        _draw_trade_events(buy_events, C_RED, "BUY", slot_kind="buy")
        _draw_trade_events(sell_events, C_AMBER, "SELL", slot_kind="sell")

        # --------------------------------------------------------------
        # PANEL 2: VELOCITY (v) / ACCELERATION (a)
        # --------------------------------------------------------------
        canvas.draw_text(
            plot_x0,
            p2_top - 15,
            "PANEL 2: SMOOTHED VELOCITY (v) / ACCEL (a)",
            C_TEXT,
            scale=1,
            spacing=2,
            bold=True,
        )
        p2_readout = (
            f"v:{_fmt_signed(vels[-1], 2, '/m')}   a:{_fmt_signed(accs[-1], 2, '/m2')}"
        )
        canvas.draw_text(
            plot_x1, p2_top - 15, p2_readout, C_SKY, scale=1, spacing=2, align="right"
        )

        canvas.draw_text(
            right_x0 + 12,
            (p2_top + p2_bot) // 2 - 7,
            "v / a",
            C_SKY,
            scale=2,
            spacing=1,
            bold=True,
        )
        canvas.draw_text(
            plot_x0 - 8,
            p2_top + 4,
            f"+{max_va:.2f}",
            C_MUTED,
            scale=1,
            spacing=2,
            align="right",
        )
        canvas.draw_text(
            plot_x0 - 8,
            int(mid_va_y) - 3,
            "0.00",
            C_TEXT,
            scale=1,
            spacing=2,
            align="right",
        )
        canvas.draw_text(
            plot_x0 - 8,
            p2_bot - 11,
            f"-{max_va:.2f}",
            C_MUTED,
            scale=1,
            spacing=2,
            align="right",
        )

        canvas.draw_dashed_line(
            plot_x0 + 2,
            mid_va_y,
            plot_x1 - 2,
            mid_va_y,
            (71, 85, 105),
            width=1.2,
            dash=5,
            gap=4,
        )
        vel_pts = [(x_at(i), y_va(v)) for i, v in enumerate(vels)]
        acc_pts = [(x_at(i), y_va(a)) for i, a in enumerate(accs)]
        canvas.draw_polyline(vel_pts, C_SKY, width=2.0)
        canvas.draw_polyline(acc_pts, C_ORANGE, width=2.0)

        for i, pt in enumerate(points):
            cs = str(pt.get("crossover_signal") or "none")
            if cs in {"leading_bearish", "leading_bullish"}:
                canvas.draw_circle(
                    x_at(i),
                    y_va(accs[i]),
                    4.5,
                    C_ORANGE,
                    border_color=(15, 23, 42),
                    border_width=1.3,
                )
            elif cs in {"confirmed_bearish", "confirmed_bullish"}:
                canvas.draw_circle(
                    x_at(i),
                    y_va(vels[i]),
                    4.5,
                    C_SKY,
                    border_color=(15, 23, 42),
                    border_width=1.3,
                )

        # --------------------------------------------------------------
        # PANEL 3: RSI(14) WITH OB/OS BANDS & COMPLETE THRESHOLDS
        # --------------------------------------------------------------
        canvas.draw_text(
            plot_x0,
            p3_top - 15,
            f"PANEL 3: RSI (14)  [OB>={rsi_ob:.0f} | OS<={rsi_os:.0f}]",
            C_TEXT,
            scale=1,
            spacing=2,
            bold=True,
        )
        last_r = _safe_num(points[-1].get("rsi")) or c_rsi
        p3_readout = (
            f"RSI:{last_r:.2f} ({rsi_zone_str})" if last_r is not None else "RSI:--"
        )
        canvas.draw_text(
            plot_x1,
            p3_top - 15,
            p3_readout,
            C_PURPLE,
            scale=1,
            spacing=2,
            align="right",
        )

        canvas.draw_text(
            right_x0 + 12,
            (p3_top + p3_bot) // 2 - 7,
            "RSI",
            C_PURPLE,
            scale=2,
            spacing=1,
            bold=True,
        )
        canvas.draw_text(
            plot_x0 - 8, p3_top + 4, "100", C_DIM, scale=1, spacing=2, align="right"
        )
        canvas.draw_text(
            plot_x0 - 8,
            int(y_rsi(rsi_ob)) - 3,
            f"OB {int(rsi_ob)}",
            C_ROSE,
            scale=1,
            spacing=2,
            align="right",
        )
        canvas.draw_text(
            plot_x0 - 8,
            int(y_rsi(50.0)) - 3,
            "50",
            C_DIM,
            scale=1,
            spacing=2,
            align="right",
        )
        canvas.draw_text(
            plot_x0 - 8,
            int(y_rsi(rsi_os)) - 3,
            f"OS {int(rsi_os)}",
            C_EMERALD,
            scale=1,
            spacing=2,
            align="right",
        )
        canvas.draw_text(
            plot_x0 - 8, p3_bot - 11, "0", C_DIM, scale=1, spacing=2, align="right"
        )

        # Overbought / Oversold shaded zones
        canvas.fill_rect(
            plot_x0 + 1,
            y_rsi(100.0),
            plot_x1 - 1,
            y_rsi(rsi_ob),
            (244, 63, 94),
            alpha=0.11,
        )
        canvas.fill_rect(
            plot_x0 + 1,
            y_rsi(rsi_os),
            plot_x1 - 1,
            y_rsi(0.0),
            (16, 185, 129),
            alpha=0.11,
        )
        canvas.draw_dashed_line(
            plot_x0 + 2,
            y_rsi(rsi_ob),
            plot_x1 - 2,
            y_rsi(rsi_ob),
            (244, 63, 94),
            width=1.1,
            dash=4,
            gap=3,
            alpha=0.75,
        )
        canvas.draw_dashed_line(
            plot_x0 + 2,
            y_rsi(50.0),
            plot_x1 - 2,
            y_rsi(50.0),
            (51, 65, 85),
            width=1.0,
            dash=3,
            gap=4,
            alpha=0.65,
        )
        canvas.draw_dashed_line(
            plot_x0 + 2,
            y_rsi(rsi_os),
            plot_x1 - 2,
            y_rsi(rsi_os),
            (16, 185, 129),
            width=1.1,
            dash=4,
            gap=3,
            alpha=0.75,
        )

        rsi_pts = [
            (x_at(i), y_rsi(_safe_num(pt.get("rsi"))))
            for i, pt in enumerate(points)
            if _safe_num(pt.get("rsi")) is not None
        ]
        if rsi_pts:
            canvas.draw_polyline(rsi_pts, C_PURPLE, width=2.1)
            canvas.draw_circle(
                rsi_pts[-1][0], rsi_pts[-1][1], 4.0, C_PURPLE, border_color=C_CARD
            )

    # ------------------------------------------------------------------
    # PROVIDER FEEDS TABLE (MIDDLE-BOTTOM ROW)
    # ------------------------------------------------------------------
    tbl_top = bot_y + 14
    tbl_bot = H - 82
    canvas.draw_card(margin, tbl_top, W - margin, tbl_bot, (10, 15, 29), C_BORDER)
    canvas.fill_rect(margin + 1, tbl_top + 1, W - margin - 1, tbl_top + 32, (8, 12, 24))
    canvas.fill_rect(margin + 1, tbl_top + 32, W - margin - 1, tbl_top + 33, C_BORDER)

    col_pcts = [0.015, 0.215, 0.305, 0.405, 0.505, 0.595, 0.725, 0.855, 0.960]
    tw = W - 2 * margin
    cols = [margin + int(tw * p) for p in col_pcts]
    headers = [
        ("Provider Feed", "left"),
        ("Close ($)", "right"),
        ("P(t+1) ($)", "right"),
        ("Price Vel", "right"),
        ("Price Acc", "right"),
        ("RSI (14)", "right"),
        ("RSI Vel / Acc", "right"),
        ("Forecast Action", "center"),
        ("Status", "center"),
    ]
    for idx_h, (htxt, halign) in enumerate(headers):
        canvas.draw_text(
            cols[idx_h],
            tbl_top + 10,
            htxt,
            C_MUTED,
            scale=2,
            spacing=1,
            align=halign,
            bold=True,
        )

    FORECAST_LABELS = {
        "bearish_reversal": ("Bearish Reversal", C_ROSE, (76, 5, 25)),
        "bullish_reversal": ("Bullish Reversal", C_EMERALD, (6, 78, 59)),
        "bullish_continuation": ("Bullish Cont", C_CYAN, (19, 78, 74)),
        "bearish_continuation": ("Bearish Cont", C_ORANGE, (67, 20, 7)),
        "bullish_momentum": ("Bullish Mom", C_EMERALD, (6, 78, 59)),
        "bearish_momentum": ("Bearish Mom", C_ROSE, (76, 5, 25)),
        "bullish_decelerating": ("Bullish Decel", C_CYAN_SOFT, (22, 78, 99)),
        "bearish_decelerating": ("Bearish Decel", C_AMBER, (69, 26, 3)),
        "neutral": ("Neutral / Hold", C_MUTED, (30, 41, 59)),
    }

    max_rows = max(1, (tbl_bot - tbl_top - 42) // 32)
    visible_entries = entries[:max_rows]
    if not visible_entries:
        canvas.draw_text(
            W // 2,
            (tbl_top + 34 + tbl_bot) // 2 - 7,
            f"No provider feed rows reported for {sym}",
            C_DIM,
            scale=2,
            spacing=1,
            align="center",
        )
    else:
        for r_idx, e in enumerate(visible_entries):
            ry = tbl_top + 40 + r_idx * 32
            if r_idx > 0:
                canvas.fill_rect(
                    margin + 12, ry - 4, W - margin - 12, ry - 3, (22, 32, 50)
                )
            prov_name = str(e.get("provider") or "--")[:14]
            ec = _safe_num(e.get("close"))
            ep = _safe_num(e.get("projected_price_next"))
            ev = _safe_num(e.get("smoothed_velocity"))
            if ev is None:
                ev = _safe_num(e.get("price_velocity"))
            ea = _safe_num(e.get("smoothed_acceleration"))
            if ea is None:
                ea = _safe_num(e.get("price_acceleration"))
            er = _safe_num(e.get("rsi"))
            erv = _safe_num(e.get("rsi_velocity"))
            era = _safe_num(e.get("rsi_acceleration"))
            fdir = str(e.get("forecast_direction") or "neutral").lower()
            flbl, ffg, fbg = FORECAST_LABELS.get(fdir, FORECAST_LABELS["neutral"])

            canvas.draw_text(
                cols[0],
                ry + 4,
                prov_name,
                (248, 250, 252),
                scale=2,
                spacing=1,
                bold=True,
            )
            canvas.draw_text(
                cols[1],
                ry + 4,
                _fmt_price_val(ec),
                C_TEXT,
                scale=2,
                spacing=1,
                align="right",
            )
            canvas.draw_text(
                cols[2],
                ry + 4,
                _fmt_price_val(ep),
                C_CYAN_SOFT,
                scale=2,
                spacing=1,
                align="right",
            )
            canvas.draw_text(
                cols[3],
                ry + 4,
                _fmt_signed(ev, 2),
                C_EMERALD if (ev or 0) > 0 else (C_ROSE if (ev or 0) < 0 else C_MUTED),
                scale=2,
                spacing=1,
                align="right",
            )
            canvas.draw_text(
                cols[4],
                ry + 4,
                _fmt_signed(ea, 2),
                C_TEXT,
                scale=2,
                spacing=1,
                align="right",
            )
            canvas.draw_text(
                cols[5],
                ry + 4,
                f"{er:.1f}" if er is not None else "--",
                C_TEXT,
                scale=2,
                spacing=1,
                align="right",
            )
            canvas.draw_text(
                cols[6],
                ry + 4,
                f"{_fmt_signed(erv, 2)} / {_fmt_signed(era, 2)}",
                C_MUTED,
                scale=2,
                spacing=1,
                align="right",
            )

            bw = min(195, canvas.measure_text(flbl, scale=2, spacing=1) + 18)
            bx0 = cols[7] - bw // 2
            canvas.draw_card(bx0, ry, bx0 + bw, ry + 22, fbg, ffg)
            canvas.draw_text(
                cols[7], ry + 5, flbl, ffg, scale=2, spacing=1, align="center"
            )
            fstatus = str(e.get("feed_status") or "LIVE").upper()
            st_map = {
                "LIVE": ("LIVE", C_EMERALD),
                "PENDING": ("PENDING", C_CYAN),
                "LATE": ("LATE", C_AMBER),
                "AWAITING_WEBHOOK": ("WAIT TV", C_AMBER),
                "NO_DATA": ("NO DATA", C_MUTED),
                "OFFLINE": ("OFFLINE", C_ROSE),
            }
            st_lbl, st_col = st_map.get(fstatus, (fstatus[:8], C_MUTED))
            canvas.draw_text(
                cols[8],
                ry + 4,
                st_lbl,
                st_col,
                scale=2,
                spacing=1,
                align="center",
                bold=True,
            )

    # ------------------------------------------------------------------
    # BOTTOM KINEMATIC DIAGNOSIS BANNER
    # ------------------------------------------------------------------
    diag_top = H - 70
    diag_bot = H - 14
    canvas.draw_card(margin, diag_top, W - margin, diag_bot, C_CARD, C_BORDER)

    diag_parts = [f"{r_desc}."]
    if proj_price is not None:
        diag_parts.append(
            f"Projected next close P(t+1) = {_fmt_price_val(proj_price)}."
        )
    if c_rv is not None:
        diag_parts.append(f"RSI velocity is {_fmt_signed(c_rv, 2, '/m')}.")
    if c_ra is not None:
        diag_parts.append(
            f"Acceleration is {_fmt_signed(c_ra, 2, '/m2')} "
            f"({'accelerating upward' if c_ra > 0 else 'decelerating / slowing'})."
        )
    diag_full = " ".join(diag_parts)
    diag_title = "Kinematic Diagnosis:"
    canvas.draw_text(
        margin + 14, diag_top + 11, diag_title, C_INDIGO, scale=2, spacing=1, bold=True
    )
    tag_txt = "1m Auto-Capture"
    tag_w = canvas.measure_text(tag_txt, scale=2, spacing=1) + 22
    tag_x0 = W - margin - 14 - tag_w
    canvas.draw_card(
        tag_x0,
        diag_top + 12,
        tag_x0 + tag_w,
        diag_bot - 12,
        (37, 45, 96),
        (99, 102, 241),
    )
    canvas.draw_text(
        tag_x0 + tag_w // 2,
        diag_top + 21,
        tag_txt,
        (199, 210, 254),
        scale=2,
        spacing=1,
        align="center",
        bold=True,
    )

    diag_text_x = margin + 14 + canvas.measure_text(diag_title, scale=2, spacing=1) + 12
    avail_diag_px = max(240, tag_x0 - diag_text_x - 16)
    max_diag_chars = max(40, avail_diag_px // 11)
    diag_lines = _wrap_text_lines(diag_full, max_diag_chars)[:2]
    for li, dline in enumerate(diag_lines):
        canvas.draw_text(
            diag_text_x, diag_top + 11 + li * 19, dline, C_TEXT, scale=2, spacing=1
        )

    return canvas.to_png_bytes()

