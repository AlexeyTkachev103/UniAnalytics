"""Helpers for the optional, private UniAnalytics ETL."""

import os
from pathlib import Path


def data_dir():
    return Path(os.getenv("UNI_DATA_DIR") or Path.home() / ".unianalytics" / "data")
