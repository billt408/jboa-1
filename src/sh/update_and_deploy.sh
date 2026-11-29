#!/usr/bin/env bash
set -euo pipefail

# ============================================================================
# JBOA-RSI Self-Updating Release Launcher
#
# 1. Refreshes the AI Studio cookie file from Windows into src/lib/ (if reachable)
# 2. Downloads the latest sh/download_release.sh from AI Studio using cookies
# 3. Verifies the downloaded script (guards against expired-cookie HTML pages)
#    and installs it to <ROOT_1>/sh/download_release.sh (chmod 0755)
# 4. Downloads the latest release_files.txt into <ROOT_1>/release_files.txt
#    and verifies it contains a valid [vX.Y.Z] header
# 5. Executes download_release.sh with --manifest <ROOT_1>/release_files.txt,
#    forwarding all CLI arguments
#
# Usage:
#   ./update_and_deploy.sh                     # fetch latest script + manifest & deploy latest
#   ./update_and_deploy.sh v0.1.40             # fetch latest script + manifest & deploy v0.1.40..latest
#   ./update_and_deploy.sh --download-only     # pass any download_release.sh flags through
# ============================================================================

BASE_URL="${JBOA_APP_URL:-https://ais-dev-p5br74pl7ojegyom2tfaeo-385810160664.us-east1.run.app}"
ROOT_1="${JBOA_ROOT_1:-/home/billt/jboa-1/src}"
LIB_DIR="${ROOT_1}/lib"
SH_DIR="${ROOT_1}/sh"

COOKIE_HOST="${BASE_URL#http://}"
COOKIE_HOST="${COOKIE_HOST#https://}"
COOKIE_HOST="${COOKIE_HOST%%/*}"
COOKIE_NAME="${JBOA_COOKIE_FILENAME:-${COOKIE_HOST}_cookies.txt}"
COOKIE_FILE="${JBOA_COOKIE_FILE:-${LIB_DIR}/${COOKIE_NAME}}"

TARGET_SCRIPT="${SH_DIR}/download_release.sh"
TARGET_MANIFEST="${ROOT_1}/release_files.txt"
SCRIPT_URL="${BASE_URL%/}/sh/download_release.sh"
MANIFEST_URL="${BASE_URL%/}/release_files.txt"

WIN_USER="${JBOA_WIN_USER:-billt}"
WIN_HOST="${JBOA_WIN_HOST:-192.168.0.224}"
WIN_DIR="${JBOA_WIN_DIR:-C:/Users/billt/Downloads}"

mkdir -p "${ROOT_1}" "${LIB_DIR}" "${SH_DIR}"

# Refresh cookie file from Windows if reachable (non-fatal if local copy already exists)
if [[ -z "${JBOA_COOKIE_FILE:-}" ]]; then
    echo "==> Checking Windows host for fresh cookie file (${COOKIE_NAME})..."
    TMP_COOKIE="$(mktemp "${LIB_DIR}/.${COOKIE_NAME}.tmp.XXXXXX")"
    if scp -q -o ConnectTimeout=5 -o BatchMode=yes "${WIN_USER}@${WIN_HOST}:${WIN_DIR}/${COOKIE_NAME}" "${TMP_COOKIE}" 2>/dev/null; then
        chmod 0600 "${TMP_COOKIE}"
        mv -f "${TMP_COOKIE}" "${COOKIE_FILE}"
        echo "    Updated cookie file: ${COOKIE_FILE}"
    else
        rm -f "${TMP_COOKIE}"
        if [[ -f "${COOKIE_FILE}" ]]; then
            echo "    Windows scp skipped/unavailable; using existing local cookie: ${COOKIE_FILE}"
        else
            echo "ERROR: Cookie file not found on Windows or locally at ${COOKIE_FILE}" >&2
            exit 1
        fi
    fi
fi

if [[ ! -f "${COOKIE_FILE}" ]]; then
    echo "ERROR: Cookie file not found at ${COOKIE_FILE}" >&2
    exit 1
fi

TMP_SCRIPT="$(mktemp "/tmp/download_release.sh.XXXXXX")"
TMP_MANIFEST="$(mktemp "/tmp/release_files.txt.XXXXXX")"
trap 'rm -f "${TMP_SCRIPT}" "${TMP_MANIFEST}"' EXIT

BROWSER_UA="Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
CACHE_BUST="$(date +%s)_$$"

# 1. Download & validate latest sh/download_release.sh
echo "==> Downloading latest download_release.sh from ${SCRIPT_URL}..."
curl -fsSL -A "${BROWSER_UA}" -b "${COOKIE_FILE}" "${SCRIPT_URL}?_=${CACHE_BUST}" -o "${TMP_SCRIPT}"

# Guard against HTML login/error pages when cookies are expired
if ! head -n 1 "${TMP_SCRIPT}" | grep -q '^#!'; then
    echo "ERROR: Downloaded download_release.sh does not look like a shell script (cookies may be expired)." >&2
    echo "       Refresh ${COOKIE_NAME} from your browser and retry." >&2
    exit 1
fi

if ! bash -n "${TMP_SCRIPT}"; then
    echo "ERROR: Downloaded download_release.sh failed bash syntax check; aborting." >&2
    exit 1
fi

install -m 0755 "${TMP_SCRIPT}" "${TARGET_SCRIPT}"
echo "==> Installed latest ${TARGET_SCRIPT} (0755)."

# 2. Download & validate latest release_files.txt into <ROOT_1>/release_files.txt
echo "==> Downloading latest release_files.txt from ${MANIFEST_URL}..."
curl -fsSL -A "${BROWSER_UA}" -b "${COOKIE_FILE}" "${MANIFEST_URL}?_=${CACHE_BUST}" -o "${TMP_MANIFEST}"

if ! grep -Eq '^\[v[0-9]' "${TMP_MANIFEST}"; then
    echo "ERROR: Downloaded release_files.txt did not contain a valid [vX.Y.Z] header (cookies may be expired)." >&2
    echo "       Open ${MANIFEST_URL} in Chrome, export fresh ${COOKIE_NAME}, and retry." >&2
    exit 1
fi

install -m 0644 "${TMP_MANIFEST}" "${TARGET_MANIFEST}"
echo "==> Installed latest ${TARGET_MANIFEST} (0644)."

echo "==> Executing ${TARGET_SCRIPT} --manifest ${TARGET_MANIFEST} $*..."
exec "${TARGET_SCRIPT}" --manifest "${TARGET_MANIFEST}" "$@"
