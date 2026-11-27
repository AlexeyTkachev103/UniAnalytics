"""Retention for intentionally created ETL exports only."""


def clean_old_files(directory, pattern, keep_count):
    if keep_count < 0:
        raise ValueError("CLEAN_FILES_COUNT must be a non-negative integer")
    files = sorted(
        (path for path in directory.glob(pattern) if path.is_file()),
        key=lambda path: (path.stat().st_mtime_ns, path.name),
    )
    for path in files[:max(0, len(files) - keep_count)]:
        path.unlink(missing_ok=True)
