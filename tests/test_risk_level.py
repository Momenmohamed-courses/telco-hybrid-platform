"""Risk levels follow the assignment's thresholds: Low < 0.30 <= Medium < 0.70 <= High."""

import pytest

from ml.model_service import risk_level


@pytest.mark.parametrize(
    ("probability", "expected"),
    [
        (0.00, "Low"),
        (0.29, "Low"),
        (0.30, "Medium"),
        (0.69, "Medium"),
        (0.70, "High"),
        (1.00, "High"),
    ],
)
def test_risk_level_thresholds(probability, expected):
    assert risk_level(probability) == expected
