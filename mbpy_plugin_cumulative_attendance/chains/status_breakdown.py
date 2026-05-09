import pandas as pd
import click

from mbpy.cli.utils import rich_command

default_index = ("Date", "Status")
default_pivot_columns = ("Grade", "Grade #")
default_values = ("raw",)
default_aggfunc = ("count", "sum")
default_rename_columns = [("Student Id", "raw")]
default_fill_value = 0.00
default_grade_number_ascending = True
default_kinds_ascending = False


@rich_command()
@click.option("--index", default=default_index, multiple=True, show_default=True)
@click.option(
    "--pivot-columns", default=default_pivot_columns, multiple=True, show_default=True
)
@click.option(
    "--value", "values", multiple=True, default=default_values, show_default=True
)
@click.option("--aggfuncs", default=default_aggfunc, multiple=True, show_default=True)
@click.option(
    "--rename",
    "rename_columns",
    multiple=True,
    type=(str, str),
    default=default_rename_columns,
    show_default=True,
)
@click.option(
    "--fill-value",
    default=default_fill_value,
    show_default=True,
    help="Determine what na is filled with",
)
@click.option(
    "--grade-number-ascending/--grade-number-descending",
    is_flag=True,
    default=default_grade_number_ascending,
    show_default=True,
)
@click.option(
    "--kinds-ascending/--kinds-descending",
    is_flag=True,
    default=default_kinds_ascending,
    show_default=True,
)
def chain_status_breakdown(
    index=default_index,
    pivot_columns=default_pivot_columns,
    values=default_values,
    aggfuncs=default_aggfunc,
    rename_columns=default_rename_columns,
    fill_value=default_fill_value,
    grade_number_ascending=default_grade_number_ascending,
    kinds_ascending=default_kinds_ascending,
):
    def processor(df: pd.DataFrame):
        ## First raw counts
        counts = df.rename(columns=dict(rename_columns)).pivot_table(
            index=index,
            columns=pivot_columns,
            values=values,
            aggfunc=aggfuncs[0],
            fill_value=fill_value,
        )
        counts.columns.names = ["Kind"] + list(default_pivot_columns)
        counts_melted = (
            counts.reset_index()
            .melt(id_vars=list(default_index), value_name="Count")
            .drop(
                columns=["Kind"]
                + [item for item in default_pivot_columns if item != "Grade #"]
            )
        )
        daily_totals = (
            df.groupby(["Date", "Grade", "Grade #"]).size().reset_index(name="Total")
        )
        merged = counts_melted.merge(daily_totals, on=["Date", "Grade #"])

        merged["%"] = merged["Count"].divide(merged["Total"]).round(2)
        merged = merged.drop(columns="Total")

        summary = merged.pivot_table(
            index=["Date", "Status"],
            columns=["Grade #", "Grade"],
            values=["Count", "%"],
            aggfunc="first",
            fill_value=fill_value,
        )

        ## Ugh, go through all the percent columns that are int64 and convert to floats
        for value, grade_num, grade in summary.columns:
            if value == "%" and pd.api.types.is_integer_dtype(
                summary[(value, grade_num, grade)]
            ):
                summary[(value, grade_num, grade)] = (
                    summary[(value, grade_num, grade)].astype(float).round(2)
                )

        ## Format the columns so that count appears before %
        return summary.swaplevel(0, axis=1).sort_index(
            axis=1,
            level=[1, 2, 0],
            ascending=[grade_number_ascending, kinds_ascending, False],
        )

    return processor
