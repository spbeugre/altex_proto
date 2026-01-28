"""
This is a boilerplate pipeline 'data_processing'
generated using Kedro 1.1.1
"""

from kedro.pipeline import Node, Pipeline  # noqa
from .nodes import extract_objs_and_props

def create_pipeline(**kwargs) -> Pipeline:
    return Pipeline([
        Node(
            func=extract_objs_and_props,
            inputs="commandes_raw",
            outputs ={"objs":"objs_commandes_intermediate","props":"props_commandes_intermediate"}
        ),
         Node(
            func=extract_objs_and_props,
            inputs="projets_raw",
            outputs ={"objs":"objs_projets_intermediate","props":"props_projets_intermediate"}
        )

    ])
