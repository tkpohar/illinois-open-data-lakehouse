"""US federal holidays by rule (no external calendar needed).

Holidays are generated on their **actual** date. When an actual date falls on a weekend
the federal **observed** day moves to the Friday before (Saturday) or the Monday after
(Sunday). Rules follow 5 U.S.C. 6103: MLK Day from 1986, Juneteenth from 2021.
"""

from __future__ import annotations

from datetime import date, timedelta


def nth_weekday(year: int, month: int, weekday: int, n: int) -> date:
    """The n-th ``weekday`` (Mon=0) of the month; ``n=-1`` for the last one."""
    if n > 0:
        first = date(year, month, 1)
        return first + timedelta(days=(weekday - first.weekday()) % 7 + 7 * (n - 1))
    nxt = date(year + (month == 12), month % 12 + 1, 1)
    last = nxt - timedelta(days=1)
    return last - timedelta(days=(last.weekday() - weekday) % 7)


def federal_holidays(year: int) -> dict[date, str]:
    days = {
        date(year, 1, 1): "New Year's Day",
        nth_weekday(year, 2, 0, 3): "Washington's Birthday",
        nth_weekday(year, 5, 0, -1): "Memorial Day",
        date(year, 7, 4): "Independence Day",
        nth_weekday(year, 9, 0, 1): "Labor Day",
        nth_weekday(year, 10, 0, 2): "Columbus Day",
        date(year, 11, 11): "Veterans Day",
        nth_weekday(year, 11, 3, 4): "Thanksgiving Day",
        date(year, 12, 25): "Christmas Day",
    }
    if year >= 1986:
        days[nth_weekday(year, 1, 0, 3)] = "Martin Luther King Jr. Day"
    if year >= 2021:
        days[date(year, 6, 19)] = "Juneteenth National Independence Day"
    return dict(sorted(days.items()))


def observed(day: date) -> date:
    if day.weekday() == 5:
        return day - timedelta(days=1)
    if day.weekday() == 6:
        return day + timedelta(days=1)
    return day
