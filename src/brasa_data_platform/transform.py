import polars as pl


def add_acq_datetime(df: pl.DataFrame) -> pl.DataFrame:
    """Junta acq_date y acq_time en un timestamp UTC (acq_datetime)."""
    # FIRMS manda la hora como HHMM sin ceros adelante (321 = 03:21),
    # así que se rellena a 4 dígitos antes de parsear
    return df.with_columns(
        pl.concat_str([pl.col("acq_date"), pl.col("acq_time").str.zfill(4)])
        .str.strptime(pl.Datetime, "%Y-%m-%d%H%M")
        .dt.replace_time_zone("UTC")
        .alias("acq_datetime")
    )
