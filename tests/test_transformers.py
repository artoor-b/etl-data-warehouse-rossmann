"""
test_transformers.py
--------------------
Testy jednostkowe transformerów. Uruchamiane lokalnie:

    pip install -r requirements.txt
    pytest tests/

Testy DB-zależne (extractory, loadery) wymagają Postgresa - nie są
częścią unit-testów; weryfikujemy je przez uruchomienie DAG-a.
"""
import sys
from pathlib import Path

# Doklejamy plugins do sys.path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "airflow" / "plugins"))

import pytest

from transformers.weather_categorizer import (
    categorize_temperature,
    categorize_precipitation,
    categorize_wind,
    categorize_weather_class,
    categorize_weather,
)


# =====================================================================
# Temperatura
# =====================================================================
@pytest.mark.parametrize("temp,expected", [
    (None,    "unknown"),
    (-10,     "freezing"),
    (-0.1,    "freezing"),
    (0,       "cold"),
    (4.9,     "cold"),
    (5,       "cool"),
    (11.99,   "cool"),
    (12,      "mild"),
    (19.99,   "mild"),
    (20,      "warm"),
    (26.99,   "warm"),
    (27,      "hot"),
    (40,      "hot"),
])
def test_categorize_temperature(temp, expected):
    assert categorize_temperature(temp) == expected


# =====================================================================
# Opady
# =====================================================================
@pytest.mark.parametrize("mm,expected", [
    (None, "unknown"),
    (0,    "none"),
    (0.1,  "light"),
    (2.4,  "light"),
    (2.5,  "moderate"),
    (9.9,  "moderate"),
    (10,   "heavy"),
    (50,   "heavy"),
])
def test_categorize_precipitation(mm, expected):
    assert categorize_precipitation(mm) == expected


# =====================================================================
# Wiatr
# =====================================================================
@pytest.mark.parametrize("kmh,expected", [
    (None, "unknown"),
    (0,    "calm"),
    (11.9, "calm"),
    (12,   "breezy"),
    (24.9, "breezy"),
    (25,   "windy"),
    (49.9, "windy"),
    (50,   "stormy"),
    (100,  "stormy"),
])
def test_categorize_wind(kmh, expected):
    assert categorize_wind(kmh) == expected


# =====================================================================
# Klasa pogody (WMO weather code)
# =====================================================================
@pytest.mark.parametrize("code,expected", [
    (None, "unknown"),
    (0,    "clear"),
    (1,    "cloudy"),  (2, "cloudy"), (3, "cloudy"),
    (45,   "foggy"),   (48, "foggy"),
    (51,   "rainy"),   (60, "rainy"), (67, "rainy"),
    (71,   "snowy"),   (75, "snowy"), (77, "snowy"),
    (80,   "mixed"),   (95, "mixed"), (99, "mixed"),
    (100,  "unknown"),  # poza zakresem WMO
    (4,    "unknown"),  # luka w spec
])
def test_categorize_weather_class(code, expected):
    assert categorize_weather_class(code) == expected


# =====================================================================
# End-to-end - typowe przypadki
# =====================================================================
def test_perfect_summer_day():
    """22°C, 0 opadów, lekki wiatr, czyste niebo - typowy miły dzień."""
    result = categorize_weather(
        avg_temp_c=22.5, total_precipitation_mm=0,
        max_wind_kmh=10, weather_code=0,
    )
    assert result == ("warm", "none", "calm", "clear")


def test_winter_storm():
    """-3°C, 15mm opadu (śnieg), 60 km/h, snowy."""
    result = categorize_weather(
        avg_temp_c=-3, total_precipitation_mm=15,
        max_wind_kmh=60, weather_code=75,
    )
    assert result == ("freezing", "heavy", "stormy", "snowy")


def test_mostly_unknown():
    """Brak danych - wszystkie 'unknown'."""
    result = categorize_weather(None, None, None, None)
    assert result == ("unknown", "unknown", "unknown", "unknown")


def test_typical_german_autumn():
    """13°C, 1.5mm mżawki, 18 km/h, deszcz."""
    result = categorize_weather(
        avg_temp_c=13, total_precipitation_mm=1.5,
        max_wind_kmh=18, weather_code=51,
    )
    assert result == ("mild", "light", "breezy", "rainy")
