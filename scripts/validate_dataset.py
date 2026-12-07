"""Validate data source CSV files before the pipeline uses them.

Run from the project root:
    uv run python -m scripts.validate_dataset
"""

import sys

import pandas as pd

from app.config import SOURCE_DIR

PROFILES_FILE = "customer_profiles.csv"

PROFILE_COLUMNS = [
    "customer_id",
    "age",
    "region",
    "plan_type",
    "contract_type",
    "tenure_months",
    "monthly_fee",
    "autopay",
    "churned",
]

ACTIVITY_COLUMNS = [
    "event_id",
    "customer_id",
    "activity_date",
    "usage_minutes",
    "data_gb",
    "support_call",
    "late_payment",
]


def check_columns(file_name: str, table: pd.DataFrame, expected: list[str]) -> list[str]:
    """Return a problem if the table's columns are not exactly the expected ones."""
    actual = list(table.columns)
    if actual != expected:
        return [f"{file_name}: expected columns {expected}, got {actual}"]
    return []


def check_profiles(profiles: pd.DataFrame) -> list[str]:
    """Return problems found in the customer profiles table."""
    problems = []
    if profiles.empty:
        problems.append(f"{PROFILES_FILE}: file has no rows")
    duplicate_count = profiles["customer_id"].duplicated().sum()
    if duplicate_count > 0:
        problems.append(f"{PROFILES_FILE}: {duplicate_count} duplicate customer_id values")
    return problems


def check_activity_file(
    file_name: str, activity: pd.DataFrame, known_customers: set[int]
) -> list[str]:
    """Return problems found in one daily activity file."""
    problems = []
    if activity.empty:
        problems.append(f"{file_name}: file has no rows")

    expected_date = file_name.removeprefix("activity_").removesuffix(".csv")
    wrong_date_count = (activity["activity_date"] != expected_date).sum()
    if wrong_date_count > 0:
        problems.append(f"{file_name}: {wrong_date_count} rows not dated {expected_date}")

    unknown_count = (~activity["customer_id"].isin(known_customers)).sum()
    if unknown_count > 0:
        problems.append(f"{file_name}: {unknown_count} rows with unknown customer_id")
    return problems


def run_all_checks() -> list[str]:
    """Read every source file, run all checks, and return the problems found."""
    profiles = pd.read_csv(SOURCE_DIR / PROFILES_FILE)
    print(f"{PROFILES_FILE}: {len(profiles):,} rows")
    problems = check_columns(PROFILES_FILE, profiles, PROFILE_COLUMNS)
    if problems:
        return problems
    problems += check_profiles(profiles)
    known_customers = set(profiles["customer_id"])

    activity_files = sorted(SOURCE_DIR.glob("activity_*.csv"))
    if not activity_files:
        problems.append(f"no activity_*.csv files found in {SOURCE_DIR}")

    all_event_ids = []
    for path in activity_files:
        activity = pd.read_csv(path)
        print(f"{path.name}: {len(activity):,} rows")
        column_problems = check_columns(path.name, activity, ACTIVITY_COLUMNS)
        if column_problems:
            problems += column_problems
            continue
        problems += check_activity_file(path.name, activity, known_customers)
        all_event_ids.append(activity["event_id"])

    if all_event_ids:
        duplicate_count = pd.concat(all_event_ids).duplicated().sum()
        if duplicate_count > 0:
            problems.append(f"{duplicate_count} duplicate event_id values across activity files")
    return problems


def main() -> int:
    """Print the result of all checks. Return 0 if everything passed, 1 if not."""
    problems = run_all_checks()
    if problems:
        print(f"\nFAILED: {len(problems)} problem(s) found")
        for problem in problems:
            print(f"  - {problem}")
        return 1
    print("\n all checks passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
