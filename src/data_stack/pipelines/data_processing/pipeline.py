"""
This is a boilerplate pipeline 'data_processing'
generated using Kedro 1.1.1
"""

from kedro.pipeline import Node, Pipeline  # noqa
from .nodes import extract_objs_and_props, select_processing_objects


def create_pipeline(**kwargs) -> Pipeline:
    return Pipeline(
        [
            Node(
                func=extract_objs_and_props,
                inputs="commandes_raw",
                outputs={
                    "objs": "objs_commandes_intermediate",
                    "props": "props_commandes_intermediate",
                },
            ),
            Node(
                func=extract_objs_and_props,
                inputs="projets_raw",
                outputs={
                    "objs": "objs_projets_intermediate",
                    "props": "props_projets_intermediate",
                },
            ),
            Node(
                func=select_processing_objects,
                inputs=[
                    "objs_commandes_intermediate",
                    "props_commandes_intermediate",
                    "objs_projets_intermediate",
                    "props_projets_intermediate",
                    "params:commandes_fields",
                    "params:stores_fields",
                    "params:stores_cell_fields",
                    "params:etapes_fields",
                    "params:commentaires_fields",
                    "params:projets_fields",
                    "params:adresses_fields",
                ],
                outputs=["commandes_primary", "projets_primary", "produits_primary"],
                name="select_processing_objects",
            ),
        ]
    )
