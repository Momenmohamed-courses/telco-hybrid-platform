"""Bronze layer: copy the source files for one date, unchanged."""

import shutil
from pathlib import Path

from app.config import BRONZE_DIR, SOURCE_DIR


def copy_file(source_file: Path, target_folder: Path) -> Path:
    """Copy one file into target_folder, replacing an older copy. Return the new path."""
    target_folder.mkdir(parents=True, exist_ok=True)
    target_file = target_folder / source_file.name
    shutil.copy2(source_file, target_file)
    return target_file


def copy_to_bronze(run_date: str) -> list[Path]:
    """Copy the profiles file and the activity file for run_date into Bronze."""
    activity_file = SOURCE_DIR / f"activity_{run_date}.csv"
    if not activity_file.exists():
        raise FileNotFoundError(f"No activity file for {run_date}: {activity_file}")
    profiles_file = SOURCE_DIR / "customer_profiles.csv"

    return [
        copy_file(profiles_file, BRONZE_DIR / "customer_profiles" / f"date={run_date}"),
        copy_file(activity_file, BRONZE_DIR / "activity" / f"date={run_date}"),
    ]


if __name__ == "__main__":
    import sys

    for copied in copy_to_bronze(sys.argv[1]):
        print(f"copied: {copied}")
