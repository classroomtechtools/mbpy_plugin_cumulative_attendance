from enum import Enum
import datetime
from datetime import timedelta


class WorkWeekEnum(Enum):
    MON_FRI = "mon-fri"
    SUN_THURS = "sun-thurs"


class WorkWeek:
    def __init__(self, type: str):
        self.type = WorkWeekEnum(type)

    def first_day_of_week(self, day: datetime.date) -> datetime.date:
        """Get the date for the first day that is not a weekend"""
        if self.type == WorkWeekEnum.MON_FRI:
            days = day.weekday()
        elif self.type == WorkWeekEnum.SUN_THURS:
            days = (day.weekday() + 1) % 7

        return day - timedelta(days=days)

    def first_day_of_month(self, day: datetime.date) -> datetime.date:
        """get the time for the first day of the month that is not a weekend"""
        ret = datetime.datetime(day.year, day.month, 1)
        if self.type == WorkWeekEnum.MON_FRI and ret.weekday() >= 5:  # sat or sun
            how_many_days = 7 - ret.weekday()
            ret += timedelta(days=how_many_days)
        elif self.type == WorkWeekEnum.SUN_THURS and ret.weekday() in [
            4,
            5,
        ]:  # fri or sat
            how_many_days = 6 - ret.weekday()
            ret += timedelta(days=how_many_days)
        return ret

    def first_day_from_scope(self, scope: str, end_date: datetime.date) -> datetime.date:
        """get first day of the week, month, or if daily the same day"""
        if scope in ["weekly", "monthly"]:
            if scope == "weekly":
                start_date = self.first_day_of_week(end_date)
            elif scope == "monthly":
                start_date = self.first_day_of_month(end_date)
        elif scope == "daily":
            start_date = end_date
        else:
            raise Exception(f"No known scope for workday {scope}")
        return start_date

    @property
    def weekends(self):
        return {WorkWeekEnum.MON_FRI: (5, 6), WorkWeekEnum.SUN_THURS: (4, 5)}.get(
            self.type
        )


if __name__ == "__main__":
    ww = WorkWeek("sun-thurs")
    end_date = datetime.date(2022, 1, 15)
    first = ww.first_day_of_month(end_date)

    print(first)


    first = ww.first_day_from_scope('weekly', end_date)
    print(first)