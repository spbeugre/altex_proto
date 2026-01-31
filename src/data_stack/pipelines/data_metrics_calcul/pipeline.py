# pipelines/metrics_pipeline.py

from kedro.pipeline import Pipeline, node
from .nodes import (
    calcul_metrics_clients,
    calcul_metrics_produits,
    calcul_contingence_client_produit,
    calcul_metrics_services,
    calcul_metrics_representants
)

def create_pipeline(**kwargs):
    return Pipeline(
        [
            # Node 1 : Metrics Clients
            node(
                func=calcul_metrics_clients,
                inputs=[
                    "faits_commandes_model",
                    "faits_produits_model",
                    "dim_clients_model",
                    "dim_gammeproduit_model",
                    "dim_marche_model",
                    "dim_dates_model",
                    "dim_prix_sur_demande_model",
                    "dim_geolocalisation_model"
                ],
                outputs="metrics_clients_metrics",
                name="calcul_metrics_clients_node"
            ),

            # Node 2 : Metrics Produits
            node(
                func=calcul_metrics_produits,
                inputs=[
                    "faits_commandes_model",
                    "faits_produits_model",
                    "dim_gammeproduit_model",
                    "dim_marche_model",
                    "dim_prix_sur_demande_model"
                ],
                outputs="metrics_produit_metrics",
                name="calcul_metrics_produits_node"
            ),

            # Node 3 : Contingence Client / Produit
            node(
                func=calcul_contingence_client_produit,
                inputs=[
                    "faits_commandes_model",
                    "faits_produits_model",
                    "dim_clients_model",
                    "dim_gammeproduit_model",
                    "dim_marche_model",
                    "dim_geolocalisation_model",
                    "dim_prix_sur_demande_model"
                ],
                outputs="metrics_client_produits_contingence_metrics",
                name="calcul_contingence_client_produit_node"
            ),

            # Node 4 : Metrics Services
            node(
                func=calcul_metrics_services,
                inputs=[
                    "faits_commandes_model",
                    "dim_clients_model",
                    "dim_dates_model",
                    "dim_geolocalisation_model",
                    "dim_prix_sur_demande_model"
                ],
                outputs="metrics_services_metrics",
                name="calcul_metrics_services_node"
            ),

            # Node 5 : Metrics Représentants
            node(
                func=calcul_metrics_representants,
                inputs=[
                    "faits_commandes_model",
                    "dim_dates_model",
                    "dim_geolocalisation_model",
                    "dim_prix_sur_demande_model",
                    "dim_representant_model"
                ],
                outputs="metrics_representants_metrics",
                name="calcul_metrics_representants_node"
            )
        ]
    )
