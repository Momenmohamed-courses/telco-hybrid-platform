"""The vote counts how many selection methods picked each numeric feature."""

from app.config import NUMERIC
from ml.feature_selection import count_votes


def test_votes_count_each_method_once():
    selected_by = {
        "filter": ["autopay", "tenure_months"],
        "wrapper": ["autopay", "monthly_fee"],
        "embedded": ["autopay"],
    }
    votes = count_votes(selected_by)
    assert votes["autopay"] == 3
    assert votes["tenure_months"] == 1
    assert votes["monthly_fee"] == 1
    assert votes["age"] == 0


def test_every_numeric_feature_gets_a_vote_count():
    votes = count_votes({"filter": [], "wrapper": [], "embedded": []})
    assert set(votes) == set(NUMERIC)
    assert all(count == 0 for count in votes.values())
