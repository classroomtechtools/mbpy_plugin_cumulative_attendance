"""
End-to-end test for the duckdb-migration-compat rewrite of
``attendance_records.py``: seeds an in-memory DuckDB with one student in
one year group with one homeroom advisor, attended on one date in HR
*and* in one class, then asserts both query functions return the legacy
dataframe shape with the expected one row.

This is the contract test for Stage 2 of the cron-backcompat work — if
it passes, ``cumulative-hr-attendance`` and ``cumulative-class-attendance``
will produce dataframes pre-duckdb consumers can pivot unchanged.
"""

from __future__ import annotations

from datetime import datetime

import pandas as pd
import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from mbpy.db.schema.engine import _create_tables_without_fks
from mbpy.db.utils import upsert_entity

from mbpy_plugin_cumulative_attendance.attendance_records import (
    get_classes_attendance_records,
    get_dates_subquery,
    get_homeroom_attendance_records,
)
from mbpy_plugin_cumulative_attendance.workweek import WorkWeek


@pytest.fixture
def seeded_engine_session():
    engine = create_engine("duckdb:///:memory:", echo=False)
    _create_tables_without_fks(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)

    # One student in Grade 9, year_group 50, homeroom advisor 10.
    # Membership in class 1000. Attended HR on 2025-09-15 (Monday), and
    # the class on the same date period 1.
    with Session.begin() as session:
        upsert_entity("year_group", "50", {
            "id": 50, "name": "Grade 9", "program": "IB Middle Years",
        }, session)

        upsert_entity("teacher", "10", {
            "id": 10, "first_name": "Sharon", "last_name": "Arese",
            "nickname": None, "middle_name": None, "other_name": None,
            "email": "sharon@test.school", "role": "Admin",
        }, session)

        upsert_entity("student", "100", {
            "id": 100, "student_id": "STU001",
            "first_name": "Alice", "last_name": "Smith",
            "nickname": None, "middle_name": None, "other_name": None,
            "year_group_id": 50, "homeroom_advisor_id": 10,
            "class_grade": "Grade 9", "class_grade_number": 9,
            "role": "Student",
        }, session)

        upsert_entity("class", "1000", {
            "id": 1000, "name": "Math 101",
            "program_code": "ib-myp", "subject_id": 600,
        }, session, archived=False)

        upsert_entity("membership", "1000:100", {
            "id": "1000:100", "class_id": 1000, "user_id": 100,
            "deleted_at": None,
        }, session)

        upsert_entity("hr_attendance_bydate", "100:50:2025-09-15", {
            "student_id": 100, "year_group_id": 50,
            "date": "2025-09-15", "status": "Present", "note": None,
        }, session)

        upsert_entity("class_attendance_bydate", "100:1000:2025-09-15:1", {
            "student_id": 100, "class_id": 1000,
            "date": "2025-09-15", "period": "1",
            "status": "Late", "note": "5 min late",
        }, session)

    return engine, Session


def test_homeroom_records_legacy_column_shape(seeded_engine_session):
    engine, Session = seeded_engine_session
    ww = WorkWeek("mon-fri")

    start = datetime(2025, 9, 15)
    end = datetime(2025, 9, 15)

    with Session.begin() as session:
        cte = get_dates_subquery(ww, start, end)
        df = get_homeroom_attendance_records(session, start, end, cte)

    expected_columns = [
        "Student Id", "Student Name", "Year Group", "Homeroom Advisor",
        "Grade", "Grade #", "Program", "Date", "Day", "Status", "Note",
    ]
    assert list(df.columns) == expected_columns
    assert len(df) == 1

    row = df.iloc[0]
    assert row["Student Id"] == "STU001"
    assert row["Year Group"] == "Grade 9"
    assert row["Status"] == "Present"
    # display_name is "Last, First" since nickname/middle/other are absent.
    assert row["Student Name"] == "Smith, Alice"
    # full_name is "First Last" for the homeroom advisor.
    assert row["Homeroom Advisor"] == "Sharon Arese"
    # class_grade_number 9 → Grade # = 8 (legacy semantics)
    assert int(row["Grade #"]) == 8


def test_classes_records_legacy_column_shape(seeded_engine_session):
    engine, Session = seeded_engine_session
    ww = WorkWeek("mon-fri")

    start = datetime(2025, 9, 15)
    end = datetime(2025, 9, 15)

    with Session.begin() as session:
        cte = get_dates_subquery(ww, start, end)
        df = get_classes_attendance_records(session, start, end, cte)

    expected_columns = [
        "Student Id", "Student Name", "Class", "Grade", "Grade #",
        "Program", "Date", "Day", "Period", "Status", "Note",
    ]
    assert list(df.columns) == expected_columns
    assert len(df) == 1

    row = df.iloc[0]
    assert row["Student Id"] == "STU001"
    assert row["Class"] == "Math 101"
    assert row["Status"] == "Late"
    assert row["Period"] == "1"
    assert row["Student Name"] == "Smith, Alice"
    assert int(row["Grade #"]) == 8


def test_archived_class_excluded(seeded_engine_session):
    """A second student in an archived class shouldn't appear."""
    engine, Session = seeded_engine_session

    with Session.begin() as session:
        upsert_entity("class", "9999", {
            "id": 9999, "name": "Archived Class",
            "program_code": "ib-myp", "subject_id": 600,
        }, session, archived=True)
        upsert_entity("membership", "9999:100", {
            "id": "9999:100", "class_id": 9999, "user_id": 100,
            "deleted_at": None,
        }, session)
        upsert_entity("class_attendance_bydate", "100:9999:2025-09-15:1", {
            "student_id": 100, "class_id": 9999,
            "date": "2025-09-15", "period": "1",
            "status": "Absent", "note": None,
        }, session)

    ww = WorkWeek("mon-fri")
    start = datetime(2025, 9, 15)
    end = datetime(2025, 9, 15)

    with Session.begin() as session:
        cte = get_dates_subquery(ww, start, end)
        df = get_classes_attendance_records(session, start, end, cte)

    # Only the non-archived class row should come back.
    assert len(df) == 1
    assert df.iloc[0]["Class"] == "Math 101"


def test_membership_deleted_excluded(seeded_engine_session):
    """A student whose membership has deleted_at set should not appear in classes."""
    engine, Session = seeded_engine_session

    with Session.begin() as session:
        # New student & class & deleted membership & attendance row.
        upsert_entity("student", "200", {
            "id": 200, "student_id": "STU002",
            "first_name": "Bob", "last_name": "Jones",
            "nickname": None, "middle_name": None, "other_name": None,
            "year_group_id": 50, "homeroom_advisor_id": 10,
            "class_grade": "Grade 9", "class_grade_number": 9,
            "role": "Student",
        }, session)
        upsert_entity("class", "2000", {
            "id": 2000, "name": "Bio 101", "program_code": "ib-myp",
        }, session, archived=False)
        upsert_entity("membership", "2000:200", {
            "id": "2000:200", "class_id": 2000, "user_id": 200,
            "deleted_at": "2025-08-01",
        }, session)
        upsert_entity("class_attendance_bydate", "200:2000:2025-09-15:1", {
            "student_id": 200, "class_id": 2000,
            "date": "2025-09-15", "period": "1",
            "status": "Absent", "note": None,
        }, session)

    ww = WorkWeek("mon-fri")
    start = datetime(2025, 9, 15)
    end = datetime(2025, 9, 15)

    with Session.begin() as session:
        cte = get_dates_subquery(ww, start, end)
        df = get_classes_attendance_records(session, start, end, cte)

    # Bob's row excluded because his membership has deleted_at set.
    assert len(df) == 1
    assert df.iloc[0]["Student Id"] == "STU001"
