"""The source validator accepts good data and catches bad data."""

import pandas as pd

from scripts.validate_dataset import (
    ACTIVITY_COLUMNS,
    PROFILE_COLUMNS,
    check_activity_file,
    check_columns,
    check_profiles,
)

FILE_NAME = "activity_2026-11-09.csv"


def make_profiles(customer_ids: list[int]) -> pd.DataFrame:
    """A tiny profiles table: the right columns, zeros everywhere except customer_id."""
    profiles = pd.DataFrame({column: [0] * len(customer_ids) for column in PROFILE_COLUMNS})
    profiles["customer_id"] = customer_ids
    return profiles


def make_activity(customer_ids: list[int], dates: list[str]) -> pd.DataFrame:
    """A tiny activity table, one row per customer_id."""
    count = len(customer_ids)
    return pd.DataFrame(
        {
            "event_id": [f"e{number}" for number in range(count)],
            "customer_id": customer_ids,
            "activity_date": dates,
            "usage_minutes": [10.0] * count,
            "data_gb": [1.0] * count,
            "support_call": [0] * count,
            "late_payment": [0] * count,
        }
    )


def test_good_files_have_no_problems():
    activity = make_activity([1, 2], ["2026-11-09", "2026-11-09"])
    assert check_columns(FILE_NAME, activity, ACTIVITY_COLUMNS) == []
    assert check_profiles(make_profiles([1, 2])) == []
    assert check_activity_file(FILE_NAME, activity, known_customers={1, 2}) == []


def test_missing_column_is_caught():
    activity = make_activity([1], ["2026-11-09"]).drop(columns=["data_gb"])
    assert len(check_columns(FILE_NAME, activity, ACTIVITY_COLUMNS)) == 1


def test_duplicate_customer_is_caught():
    problems = check_profiles(make_profiles([1, 1]))
    assert any("duplicate" in problem for problem in problems)


def test_wrong_date_and_unknown_customer_are_caught():
    activity = make_activity([1, 999], ["2026-11-09", "2026-11-10"])
    problems = check_activity_file(FILE_NAME, activity, known_customers={1})
    assert any("not dated" in problem for problem in problems)
    assert any("unknown customer_id" in problem for problem in problems)
