"""
This is a boilerplate pipeline 'data_ingestion'
generated using Kedro 1.1.1
"""

from kedro.pipeline import Node, Pipeline  # noqa
from .nodes import ingestion

def create_pipeline(**kwargs) -> Pipeline:
    return Pipeline([
        Node(
            func=ingestion,
            inputs="commEW",
            outputs="commandes_raw"
        ),
           Node(
            func=ingestion,
            inputs="projetEW",
            outputs="projets_raw"
        ),
    ])
