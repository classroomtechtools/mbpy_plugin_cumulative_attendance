import click
import datetime


start_date_option = click.option(
    "--start-date", type=click.DateTime(formats=["%Y-%m-%d"])
)
end_date_option = click.option(
    "--end-date", type=click.DateTime(formats=["%Y-%m-%d"]), required=True
)
work_week_option = click.option(
    "--work-week",
    type=click.Choice(["mon-fri", "sun-thurs"]),
    default="mon-fri",
    show_default=True,
)
absent_category_name_option = click.option(
    "--absent-category-name",
    "absent_category_name",
    default="Absent",
    show_default=True,
)
present_category_name_option = click.option(
    "--present-category-name",
    "present_category_name",
    default="Present",
    show_default=True,
)
late_category_name_option = click.option(
    "--late-category-name", "late_category_name", default="Late", show_default=True
)
scope_option = click.option(
    "--scope",
    "scope",
    default="weekly",
    type=click.Choice(["weekly", "monthly", "daily"]),
    show_default=True,
)
template_option = click.option(
    "--template",
    "template",
    type=click.Path(exists=True),
    help="Path to the template",
)


def sort_with_pattern_matching(
    present_column_name="Present",
    absent_column_name="Absent",
    late_column_name="Late",
):
    """
    Sorts the given list based on patterns using Python's pattern matching:
    - '* Present' comes first,
    - '* Absent' comes next,
    - '* Late' comes after if it exists,
    - The rest of the elements are in alphabetical order.
    """

    def closure(input_list):
        def custom_sort(item):
            # Use match-case for pattern matching
            _, *status_name = item.split()
            status = " ".join(status_name)
            if status == present_column_name:
                return 0, item
            elif status == absent_column_name:
                return 1, item
            elif status == late_column_name:
                return 2, item
            else:
                return 3, item

        # Sort using custom sort function
        return sorted(input_list, key=custom_sort)

    return closure


def multi_index_readable(df, sort_by=1, show_index=1, has_margins=True):
    """
    Sort multi index dataframe, and collapse to one row
    """
    cols = df.columns
    if has_margins:
        cols, margin = cols[:-1], cols[-1:]
    else:
        cols = [c for c in cols]
    new_cols = [
        "/".join([c[i] for i in show_index])
        if isinstance(show_index, tuple)
        else c[show_index]
        for c in sorted(cols, key=lambda i: i[sort_by])
    ] + (["Total"] if has_margins else [])
    df.columns = new_cols
    return df


def attendance_shared_options(fn):
    fn = start_date_option(fn)
    fn = end_date_option(fn)
    fn = work_week_option(fn)
    fn = present_category_name_option(fn)
    fn = absent_category_name_option(fn)
    fn = late_category_name_option(fn)
    fn = absent_category_name_option(fn)
    fn = scope_option(fn)
    return fn


def command_shared_options(fn):
    fn = scope_option(fn)
    fn = click.option(
        "--date",
        "date",
        type=click.DateTime(formats=["%Y-%m-%d"]),
        default=datetime.datetime.today(),
        show_default=True,
    )(fn)
    fn = work_week_option(fn)
    fn = click.option(
        "-i", "--import/--skip-import", "import_", is_flag=True, default=True
    )(fn)
    fn = absent_category_name_option(fn)
    fn = click.option(
        "--manual-status",
        "manual_statuses",
        multiple=True,
        help="Add status manually here to ensure it displays",
    )(fn)
    return fn


def smtp_shared_options(fn):
    fn = click.option("--from", "from_", envvar="MBPY_SMTP_FROM", show_envvar=True)(fn)
    fn = click.option("--to", "to_", multiple=True)(fn)
    fn = click.option("--host", envvar="MBPY_SMTP_HOST", show_envvar=True)(fn)
    fn = click.option("--port", envvar="MBPY_SMTP_PORT", show_envvar=True)(fn)
    fn = click.option("--subject", "subject", envvar="MBPY_SMTP_SUBJECT")(fn)
    fn = click.option("--body", "body")(fn)
    fn = click.option(
        "--password", "password", envvar="MBPY_SMTP_PASSWORD", show_envvar=True
    )(fn)
    fn = click.option(
        "--tls", "tls", envvar="MBPY_SMTP_USE_TLS", is_flag=True, show_envvar=True
    )(fn)
    fn = template_option(fn)
    return fn
