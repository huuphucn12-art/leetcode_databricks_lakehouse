from datetime import datetime, timezone

YEARS = [datetime.today().year, datetime.today().year - 1]
DAY_SECOND = 86400
WEEK_SECOND = 604800


def is_valid_weekend():
    now = datetime.now(timezone.utc)
    return now.isoweekday() == 7


def is_valid_second_timestamp(timestamp, mode):
    past = datetime.fromtimestamp(timestamp)
    now = datetime.now()
    gap = (now - past).total_seconds()
    if mode == "DAY":
        return gap <= DAY_SECOND
    elif mode == "WEEK":
        return gap <= WEEK_SECOND
