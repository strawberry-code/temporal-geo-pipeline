#!/bin/bash
# run-tlc.sh - Script per eseguire TLC Model Checker
# ==================================================

# Colori per output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

TLA2TOOLS_URL="https://github.com/tlaplus/tlaplus/releases/download/v1.8.0/tla2tools.jar"
TLA2TOOLS_JAR="tla2tools.jar"

# Scarica tla2tools.jar se non esiste
if [ ! -f "$TLA2TOOLS_JAR" ]; then
    echo -e "${YELLOW}Downloading TLA+ tools...${NC}"
    curl -L -o "$TLA2TOOLS_JAR" "$TLA2TOOLS_URL"
fi

echo ""
echo "========================================"
echo "  TLA+ Model Checker for Pipeline"
echo "========================================"
echo ""

case "$1" in
    "full")
        echo -e "${GREEN}Running FULL model check (4 stages, 2 retries)...${NC}"
        echo "This may take a while..."
        java -XX:+UseParallelGC -Xmx4g -jar "$TLA2TOOLS_JAR" -workers auto -config Pipeline.cfg Pipeline.tla
        ;;
    "small")
        echo -e "${GREEN}Running SMALL model check (3 stages, 1 retry)...${NC}"
        java -XX:+UseParallelGC -Xmx2g -jar "$TLA2TOOLS_JAR" -workers auto -config Pipeline_Small.cfg Pipeline.tla
        ;;
    "buggy")
        echo -e "${RED}Running BUGGY model to find intentional bugs...${NC}"
        echo "TLC SHOULD find invariant violations!"
        java -XX:+UseParallelGC -Xmx2g -jar "$TLA2TOOLS_JAR" -workers auto -config PipelineBuggy.cfg PipelineBuggy.tla
        ;;
    "simulate")
        echo -e "${YELLOW}Running simulation (random exploration)...${NC}"
        java -jar "$TLA2TOOLS_JAR" -simulate -depth 100 -config Pipeline_Small.cfg Pipeline.tla
        ;;
    *)
        echo "Usage: $0 {full|small|buggy|simulate}"
        echo ""
        echo "  full     - Complete model check with 4 stages"
        echo "  small    - Quick check with 3 stages"
        echo "  buggy    - Run buggy model to demonstrate TLC finding errors"
        echo "  simulate - Random simulation (faster but not exhaustive)"
        echo ""
        exit 1
        ;;
esac

echo ""
echo "========================================"
echo "  Model checking complete"
echo "========================================"
