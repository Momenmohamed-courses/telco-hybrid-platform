"""The pre-training check accepts good Gold and catches problems."""

import pandas as pd

from app.config import FEATURES
from ml.check_gold import find_gold_problems


def make_gold(churned: list[int]) -> pd.DataFrame:
    """A tiny Gold table: every feature = 1, one customer per churned value."""
    count = len(churned)
    gold = pd.DataFrame({feature: [1] * count for feature in FEATURES})
    gold["customer_id"] = list(range(1, count + 1))
    gold["churned"] = churned
    return gold


def test_good_gold_has_no_problems():
    assert find_gold_problems(make_gold([0, 1, 0])) == []


def test_empty_gold_is_caught():
    assert find_gold_problems(make_gold([])) == ["Gold table is empty"]


def test_one_class_and_empty_value_are_caught():
    gold = make_gold([0, 0, 0])
    gold.loc[0, "age"] = None
    problems = find_gold_problems(gold)
    assert any("only one class" in problem for problem in problems)
    assert any("empty feature values" in problem for problem in problems)
