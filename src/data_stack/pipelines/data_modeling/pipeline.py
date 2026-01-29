"""
This is a boilerplate pipeline 'data_modeling'
generated using Kedro 1.1.1
"""

from kedro.pipeline import Node, Pipeline  # noqa
from .nodes import modeling_data_to_star_schema


def create_pipeline(**kwargs) -> Pipeline:
    return Pipeline(
        [
            Node(
                func=modeling_data_to_star_schema,
                inputs=["commandes_primary", "produits_primary", "projets_primary"],
                outputs=[
                    "faits_commandes_model",
                    "faits_produits_model",
                    "dim_clients_model",
                    "dim_representant_model",
                    "dim_dates_model",
                    "dim_geolocalisation_model",
                    "dim_marche_model",
                    "dim_prix_sur_demande_model",
                    "dim_gammeproduit_model",
                ],
            )
        ]
    )
