"""A small five field cron expression parser.

Supports star, lists, ranges and steps in every field, for example
``*/15 9-17 * * 1-5``. Day of month and day of week follow the classic
cron rule: when both are restricted, a match in either one counts.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone


class CronError(ValueError):
    """Raised when a cron expression cannot be understood."""


_BOUNDS = [(0, 59), (0, 23), (1, 31), (1, 12), (0, 7)]


def _parse_field(text: str, low: int, high: int) -> set[int]:
    values: set[int] = set()
    for part in text.split(","):
        part = part.strip()
        if not part:
            raise CronError(f"empty cron field part in {text!r}")
        step = 1
        if "/" in part:
            part, _, step_text = part.partition("/")
            try:
                step = int(step_text)
            except ValueError as exc:
                raise CronError(f"bad cron step in {text!r}") from exc
            if step <= 0:
                raise CronError("cron step must be positive")
        if part == "*":
            start, end = low, high
        elif "-" in part:
            start_text, _, end_text = part.partition("-")
            try:
                start, end = int(start_text), int(end_text)
            except ValueError as exc:
                raise CronError(f"bad cron range in {text!r}") from exc
        else:
            try:
                start = end = int(part)
            except ValueError as exc:
                raise CronError(f"bad cron value in {text!r}") from exc
        if start < low or end > high or start > end:
            raise CronError(f"cron value {part!r} outside {low} to {high}")
        values.update(range(start, end + 1, step))
    return values


class CronExpression:
    """Parsed cron expression with a next run calculator."""

    def __init__(self, expression: str):
        fields = expression.strip().split()
        if len(fields) != 5:
            raise CronError("cron expression needs exactly five fields")
        self.expression = " ".join(fields)
        parsed = [
            _parse_field(field, low, high)
            for field, (low, high) in zip(fields, _BOUNDS)
        ]
        self.minutes, self.hours, self.month_days, self.months, self.week_days = parsed
        if 7 in self.week_days:
            self.week_days.discard(7)
            self.week_days.add(0)
        self._month_day_restricted = fields[2] != "*"
        self._week_day_restricted = fields[4] != "*"

    def matches(self, moment: datetime) -> bool:
        if moment.minute not in self.minutes:
            return False
        if moment.hour not in self.hours:
            return False
        if moment.month not in self.months:
            return False
        month_day_ok = moment.day in self.month_days
        # Python counts Monday as 0; cron counts Sunday as 0.
        cron_week_day = (moment.weekday() + 1) % 7
        week_day_ok = cron_week_day in self.week_days
        if self._month_day_restricted and self._week_day_restricted:
            return month_day_ok or week_day_ok
        return month_day_ok and week_day_ok

    def next_after(self, moment: datetime) -> datetime:
        """Return the first matching minute strictly after ``moment``."""
        if moment.tzinfo is None:
            moment = moment.replace(tzinfo=timezone.utc)
        candidate = moment.replace(second=0, microsecond=0) + timedelta(minutes=1)
        limit = candidate + timedelta(days=366)
        while candidate <= limit:
            if self.matches(candidate):
                return candidate
            candidate += timedelta(minutes=1)
        raise CronError("no matching minute within one year")
