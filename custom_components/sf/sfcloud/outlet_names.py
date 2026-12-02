"""Outlet-name protocol facts confirmed by an SF-GGS-PS5 app capture."""

from __future__ import annotations

from typing import Any


def outlet_device_type(product_type: str) -> int | None:
    """Only PS5's numeric type has been verified; do not guess other models."""
    return 5 if product_type == "SF-GGS-PS5" else None


def parse_outlet_names(data: Any, count: int = 5) -> dict[str, str]:
    """Keep named outlets, ignoring cloud metadata and unused null chap fields."""
    if not isinstance(data, dict):
        return {}
    return {
        f"O{index}": value
        for index in range(1, count + 1)
        if isinstance(value := data.get(f"chap{index}"), str) and value.strip()
    }
