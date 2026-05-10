from mbpy.cli.formatted_click import click
from mbpy.cli.formatted_click import RichClickCommand
from .workweek import WorkWeek
from .attendance_records import get_dates_subquery, get_classes_attendance_records
from mbpy.cli.contexts import ImportContext, pass_settings_context
from mbpy.cli.bulk import bulk_import_all
from mbpy.cli.importers import import_class_attendance_bydates
import numpy as np
from .utils import multi_index_readable
from .chains.status_breakdown import chain_status_breakdown
from .chains.status_counts import chain_status_counts
from .chains.status_is_active import chain_status_is_active
from .utils import smtp_shared_options, command_shared_options
from mbpy.exchanges.smtp_exchange import message_exchange, smtp_exchange
from mbpy.cli.utils import pretty_output
import pathlib


@click.command("cumulative-class-attendance", cls=RichClickCommand)
@command_shared_options
@smtp_shared_options
@pass_settings_context
@click.pass_context
def cli(
    ctx,
    settings_obj,
    scope,
    date,
    work_week,
    import_,
    from_,
    to_,
    host,
    port,
    subject,
    body,
    password,
    tls,
    template,
    manual_statuses,
    absent_category_name,
    reports = True
):
    """Output for class attendance"""
    end_date = date
    ww = WorkWeek(work_week)
    start_date = ww.first_day_from_scope(scope, end_date)

    if import_:
        ctx.obj = ImportContext(incrementally=True, include_archived=True)
        ctx.invoke(bulk_import_all)
        ctx.invoke(
            import_class_attendance_bydates,
            start_date=start_date,
            end_date=end_date,
            weekends=ww.weekends,
        )

    subquery = get_dates_subquery(ww, start_date, end_date)

    with settings_obj.Session() as session:
        raw_df = get_classes_attendance_records(session, start_date, end_date, subquery)

    if raw_df.empty:
        pretty_output(style="warning", title='No records?', text='Did you import records instudent students, classes, and memberships?')
        return raw_df

    if not reports:
        return raw_df

    cumulative = ctx.invoke(chain_status_is_active, absent_column_name=absent_category_name)(raw_df)

    for manual_status in manual_statuses:
        if manual_status not in cumulative.columns:
            cumulative[manual_status] = 0

    status_counts = ctx.invoke(chain_status_counts)(raw_df)
    status_counts = multi_index_readable(status_counts, sort_by=2)

    status_breakdown = ctx.invoke(chain_status_breakdown)(raw_df)
    status_breakdown = multi_index_readable(status_breakdown, sort_by=2)

    ## Make summary column incorporating status and note
    raw_df["Summary"] = raw_df["Status"] + ' "' + raw_df["Note"] + '"'


    ## Build tabular table that shows student absences, and leaves a dash for that does
    #  not apply
    absent_days = raw_df.loc[raw_df["Status"] == "Absent"].pivot(
        index=[
            "Student Id",
            "Student Name",
            "Class",
            "Grade",
            "Grade #"
        ],
        columns=["Day", "Date"],
        values=["Summary"],
    )
    absent_days = (
        # NaNs will be for classes that didn't meet on days available,
        # because another student did have an absent on the day
        absent_days.replace({col: np.nan for col in absent_days.columns}, "-")

        # fill any blanks with the quoted word "Absent" in replace of a note
        .replace({col: "" for col in absent_days.columns}, f'"{absent_category_name}"')
        .sort_values(by=["Grade #", "Student Name"])
    )
    absent_days = multi_index_readable(absent_days, has_margins=False)

    student_non_present_summary = raw_df.loc[raw_df["Status"] != "Present"].pivot(
        index=[
            "Student Id",
            "Student Name",
            "Class",
            "Grade",
            "Grade #",
            "Day",
            "Period",
        ],
        columns=["Date"],
        values=["Summary"],
    )

    ## Records with 
    student_non_present_summary = student_non_present_summary.replace(
        {col: np.nan for col in student_non_present_summary.columns}, "Present"
    ).sort_values(by=["Grade #", "Student Name"])

    student_non_present_summary = multi_index_readable(
        student_non_present_summary, has_margins=False
    )

    message = message_exchange(
        from_,
        to_,
        subject,
        body or "",
        attachments=[
            ("cumulative_absences", "df", cumulative.set_index("Student Id")),
            ("non_presents", None, student_non_present_summary),
            ("status_breakdown", None, status_breakdown),
            ("absent_days", None, absent_days),
            ("raw_data", None, raw_df),
        ],
        template=pathlib.Path(template) if template else None,
        start_date=start_date,
        end_date=end_date,
    )
    smtp_exchange(message, tls, host, port, from_, password)

    return raw_df
