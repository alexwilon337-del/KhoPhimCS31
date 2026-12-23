#!/usr/bin/env bash
set -euo pipefail

# Idempotent environment setup for Antigravity (no MCP servers).
# Installs missing CLI tools from the developer toolkit:
#   - npm globals: vitest, repomix, @usebruno/cli (bru)
#   - binaries in ~/.local/bin: gitleaks, bd (beads)

BIN_DIR="$HOME/.local/bin"
mkdir -p "$BIN_DIR"

# Persist ~/.local/bin in ~/.bashrc for non-interactive shells
if [ -f "$HOME/.bashrc" ]; then
  sed -i '/case \$- in/,/esac/d' "$HOME/.bashrc" 2>/dev/null || true
  grep -qxF 'export PATH="$HOME/.local/bin:$PATH"' "$HOME/.bashrc" || \
    echo 'export PATH="$HOME/.local/bin:$PATH"' >> "$HOME/.bashrc"
else
  echo 'export PATH="$HOME/.local/bin:$PATH"' > "$HOME/.bashrc"
fi
export PATH="$BIN_DIR:$PATH"

ARCH="$(uname -m)"
case "$ARCH" in
  x86_64|amd64)
    GITLEAKS_ARCH="x64"
    BEADS_ARCH="amd64"
    ;;
  aarch64|arm64)
    GITLEAKS_ARCH="arm64"
    BEADS_ARCH="arm64"
    ;;
  *)
    echo "Unsupported architecture: $ARCH" >&2
    exit 1
    ;;
esac

# 1. Global npm CLI tools
NPM_PKGS=()
command -v vitest >/dev/null 2>&1 || NPM_PKGS+=("vitest")
command -v repomix >/dev/null 2>&1 || NPM_PKGS+=("repomix")
command -v bru >/dev/null 2>&1 || NPM_PKGS+=("@usebruno/cli")

if [ "${#NPM_PKGS[@]}" -gt 0 ]; then
  echo "Installing npm global packages: ${NPM_PKGS[*]}"
  npm install -g "${NPM_PKGS[@]}"
else
  echo "npm CLI tools already installed (vitest, repomix, bru)"
fi

# 2. Gitleaks (secret scanner)
GITLEAKS_VERSION="8.30.1"
if ! command -v gitleaks >/dev/null 2>&1; then
  echo "Installing gitleaks v${GITLEAKS_VERSION}..."
  TMPDIR="$(mktemp -d)"
  trap 'rm -rf "$TMPDIR"' EXIT
  TARBALL="gitleaks_${GITLEAKS_VERSION}_linux_${GITLEAKS_ARCH}.tar.gz"
  BASE_URL="https://github.com/gitleaks/gitleaks/releases/download/v${GITLEAKS_VERSION}"
  curl -fsSL "${BASE_URL}/${TARBALL}" -o "${TMPDIR}/${TARBALL}"
  curl -fsSL "${BASE_URL}/gitleaks_${GITLEAKS_VERSION}_checksums.txt" -o "${TMPDIR}/checksums.txt"
  EXPECTED="$(awk -v f="${TARBALL}" '$2 == f {print $1}' "${TMPDIR}/checksums.txt")"
  ACTUAL="$(sha256sum "${TMPDIR}/${TARBALL}" | awk '{print $1}')"
  if [ -z "$EXPECTED" ] || [ "$EXPECTED" != "$ACTUAL" ]; then
    echo "gitleaks checksum mismatch (expected: ${EXPECTED:-none}, actual: $ACTUAL)" >&2
    exit 1
  fi
  tar -xzf "${TMPDIR}/${TARBALL}" -C "$TMPDIR" gitleaks
  install -m 0755 "${TMPDIR}/gitleaks" "${BIN_DIR}/gitleaks"
  rm -rf "$TMPDIR"
  trap - EXIT
else
  echo "gitleaks already installed ($(gitleaks version))"
fi

# 3. Beads (bd - git-backed task/issue tracker for coding agents)
BEADS_VERSION="1.4.2"
if ! command -v bd >/dev/null 2>&1; then
  echo "Installing beads (bd) v${BEADS_VERSION}..."
  TMPDIR="$(mktemp -d)"
  trap 'rm -rf "$TMPDIR"' EXIT
  TARBALL="beads_${BEADS_VERSION}_linux_${BEADS_ARCH}.tar.gz"
  BASE_URL="https://github.com/gastownhall/beads/releases/download/v${BEADS_VERSION}"
  curl -fsSL "${BASE_URL}/${TARBALL}" -o "${TMPDIR}/${TARBALL}"
  curl -fsSL "${BASE_URL}/checksums.txt" -o "${TMPDIR}/checksums.txt"
  EXPECTED="$(awk -v f="${TARBALL}" '$2 == f {print $1}' "${TMPDIR}/checksums.txt")"
  ACTUAL="$(sha256sum "${TMPDIR}/${TARBALL}" | awk '{print $1}')"
  if [ -z "$EXPECTED" ] || [ "$EXPECTED" != "$ACTUAL" ]; then
    echo "beads checksum mismatch (expected: ${EXPECTED:-none}, actual: $ACTUAL)" >&2
    exit 1
  fi
  tar -xzf "${TMPDIR}/${TARBALL}" -C "$TMPDIR" bd
  install -m 0755 "${TMPDIR}/bd" "${BIN_DIR}/bd"
  rm -rf "$TMPDIR"
  trap - EXIT
else
  echo "bd already installed ($(bd version))"
fi

echo "Setup complete (MCP servers intentionally excluded)."
