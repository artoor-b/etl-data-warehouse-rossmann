"""
transformers/weather_categorizer.py
-----------------------------------
Mapuje numeryczne wartości pogody na kategoryczne (temp/precip/wind/class).

Reguły bucketingu:
- temperatura (avg dzienna w °C):
    < 0 freezing | 0-5 cold | 5-12 cool | 12-20 mild | 20-27 warm | >27 hot
- opady (suma mm):
    0 none | <2.5 light | <10 moderate | >=10 heavy
- wiatr (max km/h):
    <12 calm | <25 breezy | <50 windy | >=50 stormy
- klasa pogody (z WMO weather_code):
    0       clear
    1-3     cloudy
    45-48   foggy
    51-67   rainy
    71-77   snowy
    80-99   mixed
"""
from __future__ import annotations

from typing import Optional


def categorize_temperature(temp_c: Optional[float]) -> str:
    if temp_c is None:
        return "unknown"
    if temp_c < 0:    return "freezing"
    if temp_c < 5:    return "cold"
    if temp_c < 12:   return "cool"
    if temp_c < 20:   return "mild"
    if temp_c < 27:   return "warm"
    return "hot"


def categorize_precipitation(precip_mm: Optional[float]) -> str:
    if precip_mm is None:
        return "unknown"
    if precip_mm == 0:    return "none"
    if precip_mm < 2.5:   return "light"
    if precip_mm < 10:    return "moderate"
    return "heavy"


def categorize_wind(wind_kmh: Optional[float]) -> str:
    if wind_kmh is None:
        return "unknown"
    if wind_kmh < 12:   return "calm"
    if wind_kmh < 25:   return "breezy"
    if wind_kmh < 50:   return "windy"
    return "stormy"


def categorize_weather_class(weather_code: Optional[int]) -> str:
    """WMO weather code → klasa pogody."""
    if weather_code is None:
        return "unknown"
    if weather_code == 0:                  return "clear"
    if 1 <= weather_code <= 3:             return "cloudy"
    if 45 <= weather_code <= 48:           return "foggy"
    if 51 <= weather_code <= 67:           return "rainy"
    if 71 <= weather_code <= 77:           return "snowy"
    if 80 <= weather_code <= 99:           return "mixed"
    return "unknown"


def categorize_weather(
    avg_temp_c: Optional[float],
    total_precipitation_mm: Optional[float],
    max_wind_kmh: Optional[float],
    weather_code: Optional[int],
) -> tuple[str, str, str, str]:
    """Zwraca krotkę (temp_range, precip_cat, wind_cat, weather_class)."""
    return (
        categorize_temperature(avg_temp_c),
        categorize_precipitation(total_precipitation_mm),
        categorize_wind(max_wind_kmh),
        categorize_weather_class(weather_code),
    )
