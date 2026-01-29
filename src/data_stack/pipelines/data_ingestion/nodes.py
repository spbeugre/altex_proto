"""
This is a boilerplate pipeline 'data_ingestion'
generated using Kedro 1.1.1
"""

import pandas as pd
import polars as pl


def ingestion(data: pd.DataFrame):
    data = pl.from_pandas(data)
    return data
