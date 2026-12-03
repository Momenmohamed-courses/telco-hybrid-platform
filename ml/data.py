"""Load the Gold table from PostgreSQL into pandas."""

import pandas as pd

from app.config import FEATURES, connect_db

GOLD_TABLE = "analytics.customer_churn_features"
LABEL = "churned"


def load_gold() -> pd.DataFrame:
    """Read the whole Gold table into a pandas DataFrame."""
    connection = connect_db()
    try:
        with connection.cursor() as cursor:
            cursor.execute(f"SELECT * FROM {GOLD_TABLE}")
            column_names = [column.name for column in cursor.description]
            rows = cursor.fetchall()
    finally:
        connection.close()
    return pd.DataFrame(rows, columns=column_names)


def split_features_and_label(gold: pd.DataFrame) -> tuple[pd.DataFrame, pd.Series]:
    """Return (features, label): the 12 model inputs and the churned column."""
    return gold[FEATURES], gold[LABEL]