"""Plain rules that decide whether a fresh load can be trusted. Kept free of Dagster so they are easy to test."""

MAX_SHRINK = 0.02       # NHTSA files only grow; a file that lost >2% of its rows is a broken publish
STALE_AFTER_DAYS = 5    # the files are republished daily; a week-old file means the feed stalled


def volume_verdict(rows, previous_rows, max_shrink=MAX_SHRINK):
    """(passed, explanation) for a row count compared with the previous load."""
    if not rows:
        return False, 'the file landed with no rows'
    if not previous_rows:
        return True, f'first load: {rows:,} rows'
    change = (rows - previous_rows) / previous_rows
    if change < -max_shrink:
        return False, f'rows fell {abs(change):.1%} ({previous_rows:,} -> {rows:,}); this file should only grow'
    return True, f'{rows:,} rows ({change:+.2%} vs previous load)'


def freshness_verdict(age_days, stale_after=STALE_AFTER_DAYS):
    """(passed, explanation) for the age of NHTSA's file."""
    if age_days is None:
        return False, 'NHTSA did not say when the file was published'
    if age_days > stale_after:
        return False, f'NHTSA file is {age_days:.1f} days old (expected a daily publish)'
    return True, f'NHTSA file is {age_days:.1f} days old'
