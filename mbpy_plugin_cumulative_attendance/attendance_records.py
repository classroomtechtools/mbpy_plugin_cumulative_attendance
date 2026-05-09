import pandas as pd
from mbpy.db.schema import Student, Class, ClassAttendanceByDate, Membership
from mbpy.db.schema import YearGroup, Student, HRAttendanceByDate, Teacher
import sqlalchemy as sa
from sqlalchemy import and_
from sqlalchemy.orm import aliased
from .utils import sort_with_pattern_matching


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


def get_homeroom_attendance_records(session, start_date, end_date, subquery):
    day_records = []
    ##
    # Get attendance record for every date from within the range found
    TeacherAlias = aliased(Teacher, flat=True)

    attendance_records = (
        session.query(YearGroup, Student, TeacherAlias, subquery, HRAttendanceByDate)
        .join(Student, Student.year_group_id == YearGroup.id)
        .join(TeacherAlias, Student.homeroom_advisor_id == TeacherAlias.id)
        .join(subquery, subquery.c.bool == True)
        .join(
            HRAttendanceByDate,
            and_(
                HRAttendanceByDate.student_id == Student.id,
                HRAttendanceByDate.year_group_id == YearGroup.id,
                HRAttendanceByDate.date == subquery.c.date,
                HRAttendanceByDate.status.is_not(None),
            ),
        )
        .where(HRAttendanceByDate.date >= start_date.date())
        .where(HRAttendanceByDate.date <= end_date.date())
    )
    #

    for (
        year_group,
        student,
        homeroom_teacher,
        date,
        day,
        _,
        hr_attendance,
    ) in attendance_records.all():
        day_record = {
            "Student Id": student.student_id,
            "Student Name": student.display_name,
            "Year Group": year_group.name,
            "Homeroom Advisor": homeroom_teacher.full_name,
            "Grade": student.class_grade,
            "Grade #": student.class_grade_number - 1,
            "Program": year_group.program,
            "Date": date,
            "Day": day,
            "Status": hr_attendance.status,
            "Note": hr_attendance.note,
        }
        day_records.append(day_record)

    return pd.DataFrame.from_records(day_records)


def get_classes_attendance_records(session, start_date, end_date, dates_subquery):
    """Combines Membership, Student, and Class information into one query"""
    day_records = []
    attendance_records = (
        session.query(Student, Class, dates_subquery, ClassAttendanceByDate)
        .select_from(Student)
        .join(dates_subquery, dates_subquery.c.bool == True)
        .join(
            ClassAttendanceByDate,
            and_(
                ClassAttendanceByDate.student_id == Student.id,
                ClassAttendanceByDate.class_id == Class.id,
                ClassAttendanceByDate.date == dates_subquery.c.date,
                ClassAttendanceByDate.status.is_not(None),
            ),
        )
        .join(
            Membership,
            and_(
                Membership.class_id == ClassAttendanceByDate.class_id,
                Membership.user_id == ClassAttendanceByDate.student_id,
            ),
        )
        .where(ClassAttendanceByDate.date >= start_date.date())
        .where(ClassAttendanceByDate.date <= end_date.date())
        .where(Membership.deleted_at.is_(None))
        .where(Class.archived == False)
        .where(dates_subquery.c.bool == True)
    )

    for (
        student,
        class_,
        date,
        day,
        _,
        class_attendance,
    ) in attendance_records.all():
        day_record = {
            "Student Id": student.student_id,
            "Student Name": student.display_name,
            "Class": class_.name,
            "Grade": student.class_grade,
            "Grade #": student.class_grade_number - 1,
            "Program": class_.program_code,
            "Date": date,
            "Day": day,
            "Period": class_attendance.period,
            "Status": class_attendance.status,
            "Note": class_attendance.note,
        }
        day_records.append(day_record)

    return pd.DataFrame.from_records(day_records)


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
