import click
from .utils import (
    start_date_option,
    end_date_option,
    work_week_option,
    scope_option,
    absent_category_name_option,
    present_category_name_option,
    late_category_name_option
)
from .workweek import WorkWeek
from .attendance_records import (
    get_dates_subquery,
    get_classes_attendance_records,
    get_homeroom_attendance_records,
    combine_attendance_records,
)
from mbpy.cli.contexts import pass_settings_context, DataFrameContext
from mbpy.cli.utils import pretty_output


# cannot be command, must start with extract
@start_date_option
@end_date_option
@work_week_option
@scope_option
@pass_settings_context
@click.pass_context
def extract_from_class_attendance_records(
    ctx, settings_obj, start_date, end_date, work_week, scope="weekly"
):
    """Class attendance records including students, memberships, classes for a period of time"""
    if not hasattr(settings_obj, "Session"):
        return

    ww = WorkWeek(work_week)
    if start_date is None:
        start_date = ww.first_day_from_scope(scope, end_date)

    subquery = get_dates_subquery(ww, start_date, end_date)

    with settings_obj.Session() as session:
        df = get_classes_attendance_records(session, start_date, end_date, subquery)

    if df.empty:
        pretty_output(
            title="Empty?",
            text="Did you import all classes, students and memberships?",
            style="warning",
        )

    ctx.obj = DataFrameContext(df)

    return ctx.obj


# cannot be command, must start with extract
@start_date_option
@end_date_option
@work_week_option
@scope_option
@pass_settings_context
@click.pass_context
def extract_from_hr_attendance_records(
    ctx, settings_obj, start_date, end_date, work_week, scope="weekly"
):
    """Homeroom attendance records including students, memberships, homeroom advisors for a period of time"""
    if not hasattr(settings_obj, "Session"):
        return

    ww = WorkWeek(work_week)
    if start_date is None:
        start_date = ww.first_day_from_scope(scope, end_date)

    subquery = get_dates_subquery(ww, start_date, end_date)

    with settings_obj.Session() as session:
        df = get_homeroom_attendance_records(session, start_date, end_date, subquery)

    if df.empty:
        pretty_output(
            title="Empty?",
            text="Did you import all classes, students and memberships?",
            style="warning",
        )

    ctx.obj = DataFrameContext(df)

    return ctx.obj

@start_date_option
@end_date_option
@work_week_option
@present_category_name_option
@late_category_name_option
@absent_category_name_option
@scope_option
@pass_settings_context
@click.pass_context
def extract_from_combo_attendance_records(
    ctx,
    settings_obj,
    start_date,
    end_date,
    work_week,
    present_category_name,
    late_category_name,
    absent_category_name,
    scope="weekly",
):
    if not hasattr(settings_obj, "Session"):
        return

    ww = WorkWeek(work_week)
    if start_date is None:
        start_date = ww.first_day_from_scope(scope, end_date)

    subquery = get_dates_subquery(ww, start_date, end_date)

    with settings_obj.Session() as session:
        homeroom_df = get_homeroom_attendance_records(
            session, start_date, end_date, subquery
        )
        classes_df = get_classes_attendance_records(
            session, start_date, end_date, subquery
        )

    df = combine_attendance_records(
        homeroom_df,
        classes_df,
        present=present_category_name,
        late=late_category_name,
        absent=absent_category_name,
    )

    ctx.obj = DataFrameContext(df)
    ctx.obj.attrs['dfs'] = {'classes': classes_df, 'homeroom': homeroom_df, 'start_date': start_date}

    return ctx.obj
