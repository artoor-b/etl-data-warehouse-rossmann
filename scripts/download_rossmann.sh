#!/usr/bin/env bash
# =====================================================================
# download_rossmann.sh
# Pobiera zbiór danych Rossmann Store Sales z Kaggle.
#
# Wymagania:
#   - Konto Kaggle (https://www.kaggle.com)
#   - Plik kaggle.json w ~/.kaggle/ z kluczem API (ze strony Account)
#   - brew install kaggle  (lub pip install kaggle)
#
# Po wykonaniu w data/raw/rossmann/ znajdą się:
#   train.csv  (~38 MB, ~1M wierszy)
#   store.csv  (~50 KB, 1115 sklepów)
#   test.csv   (nieużywane w projekcie - tylko historyczne)
# =====================================================================
set -euo pipefail

DEST="${1:-./data/raw/rossmann}"
mkdir -p "$DEST"

if ! command -v kaggle >/dev/null 2>&1; then
    echo "ERROR: brak komendy 'kaggle'. Zainstaluj: brew install kaggle  (lub pip install kaggle)"
    exit 1
fi

if [ ! -f ~/.kaggle/kaggle.json ]; then
    echo "ERROR: brak ~/.kaggle/kaggle.json"
    echo "  1. Zaloguj się na kaggle.com i wejdź w Account → Create New API Token"
    echo "  2. Pobierz kaggle.json i wgraj do ~/.kaggle/"
    echo "  3. chmod 600 ~/.kaggle/kaggle.json"
    exit 1
fi

echo "[download] Akceptacja regulaminu konkursu (jeśli pierwsze pobranie)..."
kaggle competitions download -c rossmann-store-sales -p "$DEST" --force

echo "[download] Rozpakowanie..."
cd "$DEST"
if [ -f rossmann-store-sales.zip ]; then
    unzip -o rossmann-store-sales.zip
    rm rossmann-store-sales.zip
fi

echo "[download] Sprawdzenie plików:"
for f in train.csv store.csv; do
    if [ -f "$f" ]; then
        wc -l "$f" | awk '{ printf "  %-12s %s wierszy\n", $2, $1 }'
    else
        echo "  BRAK: $f"
    fi
done

echo "[download] Gotowe. Dane w: $DEST"
