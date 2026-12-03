"""Check that Gold is ready for training. Exit code 1 if not."""

import sys

import pandas as pd

from app.config import FEATURES
from ml.data import LABEL, load_gold


def find_gold_problems(gold: pd.DataFrame) -> list[str]:
    """Return a list of reasons Gold can't be used for training (empty = OK)."""
    if gold.empty:
        return ["Gold table is empty"]
    missing_columns = [name for name in FEATURES + [LABEL] if name not in gold.columns]
    if missing_columns:
        return [f"missing columns: {missing_columns}"]

    problems = []
    if gold["customer_id"].duplicated().any():
        problems.append("customer_id is not unique")
    empty_count = gold[FEATURES].isna().sum().sum()
    if empty_count > 0:
        problems.append(f"{empty_count} empty feature values")
    if not gold[LABEL].isin([0, 1]).all():
        problems.append("churned has values other than 0 and 1")
    if gold[LABEL].nunique() < 2:
        problems.append("churned has only one class, the model can't learn from that")
    return problems



def main() -> int:
    """Load Gold, check it, print the result. Return 0 if ready, 1 if not."""
    gold = load_gold()
    print(f"Gold: {len(gold):,} rows, churn rate {gold[LABEL].mean():.1%}")
    problems = find_gold_problems(gold)
    if problems:
        print(f"\nFAILED: {len(problems)} problem(s) found")
        for problem in problems:
            print(f"  - {problem}")
        return 1
    print("\nGold is ready for training")
    return 0


if __name__ == "__main__":
    sys.exit(main())