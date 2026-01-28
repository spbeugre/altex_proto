"""
This is a boilerplate pipeline 'data_processing'
generated using Kedro 1.1.1
"""

import polars as pl
from . import utils

def extract_objs_and_props(data:pl.DataFrame):
    result = utils._extract_xml_tags(df = data,id_col="Code")    
    return {"objs":result["obj"],"props":result["prop"]}
    
    
