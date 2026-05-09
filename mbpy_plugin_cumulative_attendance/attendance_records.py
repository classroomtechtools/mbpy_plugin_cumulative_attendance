"""
Build attendance dataframes against the post-duckdb generic Entity table.

Pre-duckdb this module joined Student × YearGroup × Teacher ×
HRAttendanceByDate (and Student × Class × Membership ×
ClassAttendanceByDate) via concrete ORM models. After the migration
those classes are gone — every entity lives as a row in `entities` keyed
by `kind`, with the legacy column values inside the `data` JSON blob.

The two query helpers below alias `Entity` once per logical "table", join
them on JSON-projected foreign-key fields, and project the same flat
column shape the rest of the plugin (homerooms.py, classes.py,
combo.py) expects so nothing downstream had to change.

Computed identity fields (`display_name`, `full_name`) aren't stored in
`data` in production — they're derived. We project the source columns
and compute the names in pandas via the canonical helpers from
`mbpy.db.schema.computed`, which guarantees the same string shape the
legacy ORM hybrid properties produced.
"""

import pandas as pd
import sqlalchemy as sa
from sqlalchemy import and_, cast, func
from sqlalchemy.orm import aliased

from mbpy.db.schema import Entity
from mbpy.db.schema.computed import display_name as _display_name_py
from mbpy.db.schema.computed import full_name as _full_name_py

from .utils import sort_with_pattern_matching


# ════════════════════════════════════════════════════════════════════
# Helpers
# ════════════════════════════════════════════════════════════════════


def _js(alias, key: str):
    """Project a JSON field on an aliased Entity row as a string column."""
    return func.json_extract_string(alias.data, f"$.{key}")


def _add_computed_names(df: pd.DataFrame, helper) -> pd.Series:
    """Apply a computed-name helper (display_name / full_name) row-wise.
    Returns a Series the caller can assign to a column."""
    return df.apply(
        lambda row: helper({
            "first_name": row.get("_first_name"),
            "last_name": row.get("_last_name"),
            "nickname": row.get("_nickname"),
            "middle_name": row.get("_middle_name"),
            "other_name": row.get("_other_name"),
        }),
        axis=1,
    )


# ════════════════════════════════════════════════════════════════════
# Combiner — pure pandas, unchanged from pre-duckdb behaviour
# ════════════════════════════════════════════════════════════════════


def combine_attendance_records(homeroom_df, classes_df, present, absent, late):
    sort_closure = sort_with_pattern_matching(
        present_column_name=present, absent_column_name=absent, late_column_name=late
    )

    grouped1 = (
        homeroom_df.groupby(["Student Id", "Student Name", "Grade #", "Status"])
        .size()
        .reset_index(name="HR Count")
    )

    pivot1 = grouped1.pivot(
        index=["Student Id", "Student Name", "Grade #"], columns="Status", values="HR Count"
    )
    pivot1.columns = [f"HR {col}" for col in pivot1.columns]
    pivot1 = pivot1[sort_closure(pivot1.columns)]

    grouped2 = (
        classes_df.groupby(["Student Id", "Student Name", "Grade #", "Status"])
        .size()
        .reset_index(name="Classes Count")
    )
    pivot2 = grouped2.pivot(
        index=["Student Id", "Student Name", "Grade #"], columns="Status", values="Classes Count"
    )
    pivot2.columns = [f"Classes {col}" for col in pivot2.columns]
    pivot2 = pivot2[sort_closure(pivot2.columns)]

    merged_df = (
        pd.merge(
            pivot1,
            pivot2,
            on=["Student Id", "Student Name", "Grade #"],
            how="outer",
            suffixes=["_hr", "_classes"],
        )
        .fillna(0)
        .astype(int)
    )

    ## Now count how many total absent, total lates, etc
    patterns = []
    for column in merged_df.columns:
        _, *rest = column.split()
        pattern = ' '.join(rest)
        patterns.append(pattern)

    for pattern in patterns:
        matching_columns = [col for col in merged_df.columns if pattern in col]
        if len(matching_columns) > 1:
            merged_df[f'Total {pattern}'] = merged_df[matching_columns].sum(axis=1)

    return merged_df


# ════════════════════════════════════════════════════════════════════
# Homeroom attendance — replaces the legacy
#   YearGroup × Student × Teacher × HRAttendanceByDate join
# ════════════════════════════════════════════════════════════════════


def get_homeroom_attendance_records(session, start_date, end_date, subquery):
    """Records keyed by (student, day) for HR attendance in [start_date, end_date]."""
    YG = aliased(Entity, name="yg")
    ST = aliased(Entity, name="st")
    TC = aliased(Entity, name="tc")
    HR = aliased(Entity, name="hr")

    statement = (
        sa.select(
            _js(ST, "student_id").label("Student Id"),
            _js(ST, "first_name").label("_first_name"),
            _js(ST, "last_name").label("_last_name"),
            _js(ST, "nickname").label("_nickname"),
            _js(ST, "middle_name").label("_middle_name"),
            _js(ST, "other_name").label("_other_name"),
            _js(YG, "name").label("Year Group"),
            _js(TC, "first_name").label("_tc_first_name"),
            _js(TC, "last_name").label("_tc_last_name"),
            _js(TC, "nickname").label("_tc_nickname"),
            _js(TC, "middle_name").label("_tc_middle_name"),
            _js(TC, "other_name").label("_tc_other_name"),
            _js(ST, "class_grade").label("Grade"),
            cast(_js(ST, "class_grade_number"), sa.Integer).label("_grade_n"),
            _js(YG, "program").label("Program"),
            subquery.c.date.label("Date"),
            subquery.c.day.label("Day"),
            _js(HR, "status").label("Status"),
            _js(HR, "note").label("Note"),
        )
        .select_from(ST)
        .where(ST.kind == "student")
        .join(
            YG,
            and_(
                YG.kind == "year_group",
                YG.source_id == _js(ST, "year_group_id"),
            ),
        )
        .join(
            TC,
            and_(
                TC.kind == "teacher",
                TC.source_id == _js(ST, "homeroom_advisor_id"),
            ),
        )
        .join(subquery, subquery.c.bool == True)
        .join(
            HR,
            and_(
                HR.kind == "hr_attendance_bydate",
                _js(HR, "student_id") == ST.source_id,
                _js(HR, "year_group_id") == YG.source_id,
                _js(HR, "date") == subquery.c.date,
                _js(HR, "status").isnot(None),
            ),
        )
        .where(_js(HR, "date") >= str(start_date.date()))
        .where(_js(HR, "date") <= str(end_date.date()))
    )

    df = pd.read_sql(statement, session.connection())
    if df.empty:
        return df

    # Compute display/full names — the legacy hybrid properties — in pandas
    # rather than in SQL, so we don't depend on dialect-specific JSON
    # accessor syntax.
    df["Student Name"] = df.apply(
        lambda r: _display_name_py({
            "first_name": r["_first_name"],
            "last_name": r["_last_name"],
            "nickname": r["_nickname"],
            "middle_name": r["_middle_name"],
            "other_name": r["_other_name"],
        }),
        axis=1,
    )
    df["Homeroom Advisor"] = df.apply(
        lambda r: _full_name_py({
            "first_name": r["_tc_first_name"],
            "last_name": r["_tc_last_name"],
            "nickname": r["_tc_nickname"],
            "middle_name": r["_tc_middle_name"],
            "other_name": r["_tc_other_name"],
        }),
        axis=1,
    )
    # Match the legacy `class_grade_number - 1` semantic.
    df["Grade #"] = df["_grade_n"].astype("Int64") - 1

    df = df.drop(columns=[c for c in df.columns if c.startswith("_")])

    # Restore legacy column order so downstream pivots key on the same names.
    return df[[
        "Student Id", "Student Name", "Year Group", "Homeroom Advisor",
        "Grade", "Grade #", "Program", "Date", "Day", "Status", "Note",
    ]]


# ════════════════════════════════════════════════════════════════════
# Class attendance — replaces the legacy
#   Student × Class × Membership × ClassAttendanceByDate join
# ════════════════════════════════════════════════════════════════════


def get_classes_attendance_records(session, start_date, end_date, dates_subquery):
    """Combines Membership, Student, and Class info into one query."""
    ST = aliased(Entity, name="st")
    CL = aliased(Entity, name="cl")
    MB = aliased(Entity, name="mb")
    CA = aliased(Entity, name="ca")

    statement = (
        sa.select(
            _js(ST, "student_id").label("Student Id"),
            _js(ST, "first_name").label("_first_name"),
            _js(ST, "last_name").label("_last_name"),
            _js(ST, "nickname").label("_nickname"),
            _js(ST, "middle_name").label("_middle_name"),
            _js(ST, "other_name").label("_other_name"),
            _js(CL, "name").label("Class"),
            _js(ST, "class_grade").label("Grade"),
            cast(_js(ST, "class_grade_number"), sa.Integer).label("_grade_n"),
            _js(CL, "program_code").label("Program"),
            dates_subquery.c.date.label("Date"),
            dates_subquery.c.day.label("Day"),
            _js(CA, "period").label("Period"),
            _js(CA, "status").label("Status"),
            _js(CA, "note").label("Note"),
        )
        .select_from(ST)
        .where(ST.kind == "student")
        .join(dates_subquery, dates_subquery.c.bool == True)
        .join(
            CA,
            and_(
                CA.kind == "class_attendance_bydate",
                _js(CA, "student_id") == ST.source_id,
                _js(CA, "date") == dates_subquery.c.date,
                _js(CA, "status").isnot(None),
            ),
        )
        .join(
            CL,
            and_(
                CL.kind == "class",
                CL.source_id == _js(CA, "class_id"),
                CL.archived == False,  # noqa: E712 — top-level Entity column
            ),
        )
        .join(
            MB,
            and_(
                MB.kind == "membership",
                _js(MB, "class_id") == _js(CA, "class_id"),
                _js(MB, "user_id") == _js(CA, "student_id"),
                _js(MB, "deleted_at").is_(None),
            ),
        )
        .where(_js(CA, "date") >= str(start_date.date()))
        .where(_js(CA, "date") <= str(end_date.date()))
    )

    df = pd.read_sql(statement, session.connection())
    if df.empty:
        return df

    df["Student Name"] = df.apply(
        lambda r: _display_name_py({
            "first_name": r["_first_name"],
            "last_name": r["_last_name"],
            "nickname": r["_nickname"],
            "middle_name": r["_middle_name"],
            "other_name": r["_other_name"],
        }),
        axis=1,
    )
    df["Grade #"] = df["_grade_n"].astype("Int64") - 1

    df = df.drop(columns=[c for c in df.columns if c.startswith("_")])

    return df[[
        "Student Id", "Student Name", "Class", "Grade", "Grade #",
        "Program", "Date", "Day", "Period", "Status", "Note",
    ]]


# ════════════════════════════════════════════════════════════════════
# Date CTE builder — pure SQLAlchemy, unchanged
# ════════════════════════════════════════════════════════════════════


def get_dates_subquery(ww, start_date, end_date):
    date_df = pd.DataFrame(
        pd.date_range(start=start_date, end=end_date), columns=["date"]
    )

    rows = [
        (dte.date(), dte.day_name(), not dte.dayofweek in ww.weekends)
        for dte in date_df["date"]
    ]

    stmts = [
        sa.select(
            *[
                sa.cast(sa.literal(d), sa.String).label("date"),
                sa.cast(sa.literal(y), sa.String).label("day"),
                sa.cast(sa.literal(b), sa.Boolean).label("bool"),
            ]
        )
        if idx == 0
        else sa.select(*[sa.literal(d), sa.literal(y), sa.literal(b)])
        for idx, (d, y, b) in enumerate(rows)
    ]
    subquery_table = sa.union_all(*stmts)
    return subquery_table.cte(name="date_table")
