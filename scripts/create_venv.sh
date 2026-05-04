#!/usr/bin/env bash
# create_venv.sh
# Creates .venv in the repo root, upgrades pip, and installs the project
# in editable mode with dev + worker + UI extras.
#
# Run from the repo root:
#   bash scripts/create_venv.sh
#
# Or with custom extras:
#   EXTRAS="dev" bash scripts/create_venv.sh

set -euo pipefail

EXTRAS="${EXTRAS:-workers,ui,dataset,dev}"
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
VENV_DIR="$REPO_ROOT/.venv"

# Colours
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
CYAN='\033[0;36m'
RESET='\033[0m'

# ---------------------------------------------------------------------------
# 1. Locate python3.11+
# ---------------------------------------------------------------------------
echo ""
echo -e "${CYAN}Checking Python version...${RESET}"

PYTHON=""
for candidate in python3.13 python3.12 python3.11 python3 python; do
    if command -v "$candidate" &>/dev/null; then
        VERSION=$("$candidate" -c "import sys; print(f'{sys.version_info.major}.{sys.version_info.minor}')")
        MAJOR="${VERSION%%.*}"
        MINOR="${VERSION##*.}"
        if [ "$MAJOR" -gt 3 ] || { [ "$MAJOR" -eq 3 ] && [ "$MINOR" -ge 11 ]; }; then
            PYTHON="$candidate"
            break
        fi
    fi
done

if [ -z "$PYTHON" ]; then
    echo -e "${RED}Error: Python 3.11+ not found on PATH. Install it and try again.${RESET}" >&2
    exit 1
fi

echo -e "  Found $($PYTHON --version) at $(command -v "$PYTHON")" | sed "s/Python/${GREEN}Python${RESET}/"

# ---------------------------------------------------------------------------
# 2. Create virtual environment
# ---------------------------------------------------------------------------
echo ""
if [ -d "$VENV_DIR" ]; then
    echo -e "${YELLOW}.venv already exists at $VENV_DIR${RESET}"
    read -r -p "Recreate it? [y/N] " CONFIRM
    if [[ "$CONFIRM" =~ ^[Yy]$ ]]; then
        echo -e "${CYAN}Removing existing .venv...${RESET}"
        rm -rf "$VENV_DIR"
        echo -e "${CYAN}Creating fresh .venv...${RESET}"
        "$PYTHON" -m venv "$VENV_DIR"
    else
        echo -e "${YELLOW}Skipping venv creation.${RESET}"
    fi
else
    echo -e "${CYAN}Creating .venv at $VENV_DIR...${RESET}"
    "$PYTHON" -m venv "$VENV_DIR"
fi

VENV_PIP="$VENV_DIR/bin/pip"
VENV_PYTHON="$VENV_DIR/bin/python"

# ---------------------------------------------------------------------------
# 3. Upgrade pip
# ---------------------------------------------------------------------------
echo ""
echo -e "${CYAN}Upgrading pip...${RESET}"
"$VENV_PYTHON" -m pip install --upgrade pip

# ---------------------------------------------------------------------------
# 4. Install project in editable mode with requested extras
# ---------------------------------------------------------------------------
echo ""
echo -e "${CYAN}Installing multimodal-video-search[$EXTRAS] (editable)...${RESET}"
"$VENV_PIP" install -e "$REPO_ROOT[$EXTRAS]"

# ---------------------------------------------------------------------------
# 5. Print PyTorch install reminder
# ---------------------------------------------------------------------------
echo ""
echo -e "${CYAN}---------------------------------------------------------------${RESET}"
echo -e "${YELLOW} PyTorch is NOT installed yet.${RESET}"
echo -e "${YELLOW} For RTX 5090 (CUDA 12.8) run:${RESET}"
echo ""
echo -e "   .venv/bin/pip install torch torchvision \\"
echo -e "       --index-url https://download.pytorch.org/whl/cu128"
echo ""
echo -e "${YELLOW} Then validate GPU access:${RESET}"
echo ""
echo -e "   .venv/bin/python -c \"import torch; print(torch.cuda.get_device_name(0))\""
echo -e "${CYAN}---------------------------------------------------------------${RESET}"
echo ""
echo -e "${GREEN}Done. Activate the venv with:${RESET}"
echo -e "  source .venv/bin/activate"
echo ""
