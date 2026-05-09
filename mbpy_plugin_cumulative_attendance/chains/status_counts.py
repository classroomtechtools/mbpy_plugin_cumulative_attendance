import pandas as pd
import click

from mbpy.cli.utils import rich_command


default_status_counts_index = "Status"
default_pivot_columns = ("Grade", "Grade #")
default_values = ("Count",)
default_sort_by = ("Status",)
default_aggfunc = "count"
default_rename_columns = [("Student Id", "Count")]
default_margins = True
default_margin_name = "Total"
default_ascending = True


@click.option("--index", "index", default=default_status_counts_index)
@click.option(
    "--pivot_column", "pivot_columns", multiple=True, default=default_pivot_columns
)
@click.option("--value", "values", default=default_values, multiple=True)
@click.option("--sort-by", multiple=True, default=default_sort_by)
@click.option(
    "--rename",
    "rename_columns",
    multiple=True,
    type=(str, str),
    default=default_rename_columns,
)
@click.option("--margins", default=default_margins, is_flag=True)
@click.option("--margin-name", default=default_margin_name)
@click.option("--ascending", is_flag=True, default=default_ascending)
@rich_command()
def chain_status_counts(
    index=default_status_counts_index,
    pivot_columns=default_pivot_columns,
    values=default_values,
    aggfunc=default_aggfunc,
    sort_by=default_sort_by,
    rename_columns=default_rename_columns,
    margins=default_margins,
    margin_name=default_margin_name,
    ascending=default_ascending,
):
    def processor(df):
        return (
            df.rename(columns=dict(rename_columns))
            .pivot_table(
                index=index,
                columns=pivot_columns,
                values=values,
                aggfunc=aggfunc,
                margins=margins,
                margins_name=margin_name,
            )
            .fillna(0)
            .sort_values(by=list(sort_by), ascending=ascending)
        )

    return processor
