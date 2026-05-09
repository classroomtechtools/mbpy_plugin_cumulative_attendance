import click, pandas as pd
from mbpy.cli.utils import rich_command

default_cum_status_unique_columns = ("Student Id", "Student Name", "Grade", "Grade #")


@rich_command()
@click.option("--absent-column-name", default="Absent")
@click.option(
    "--column",
    "-c",
    "unique_columns",
    help="Columns that make each row unique",
    multiple=True,
    default=default_cum_status_unique_columns,
)
def chain_status_is_active(
    absent_column_name="Absent",
    unique_columns=default_cum_status_unique_columns,
):
    """Count how many"""

    def processor(df: pd.DataFrame):
        if df.empty:
            return df

        indexes = [df[col] for col in unique_columns]

        status_counts = pd.crosstab(index=indexes, columns=df["Status"]).reset_index()
        status_counts = status_counts.sort_values(
            by=[absent_column_name, "Grade #"], ascending=False
        )
        return status_counts

    return processor
