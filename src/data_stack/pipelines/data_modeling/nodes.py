"""
This is a boilerplate pipeline 'data_modeling'
generated using Kedro 1.1.1
"""

import polars as pl

from . import utils


def modeling_data_to_star_schema(commandes_primary, produits_primary, projets_primary):

    faits_commandes = commandes_primary
    faits_produits = produits_primary
    faits_projets = projets_primary
    faits_commandes = faits_commandes.join(
        faits_projets, left_on="projet", right_on="code", how="inner"
    ).drop("projet")

    dim_clients, faits_commandes = utils.create_dimension_table(
        faits_commandes,
        dim_cols=["nomclient", "typeclient"],
        key_col="nomclient",
        dim_name="client",
        id_format="{prefix}-{year}-{seq:06d}",
        sort_by="nomclient")

    dim_representant, faits_commandes = utils.create_dimension_table(
            faits_commandes,
            dim_cols=["nomrepresentant"],
            key_col="nomrepresentant",
            dim_name="representant",
            id_format="{prefix}-{year}-{seq:06d}",
            sort_by="nomrepresentant",
        )

    dim_geolocalisation, faits_commandes = utils.create_dimension_table(
            faits_commandes,
            dim_cols=["pays", "etatprov", "ville"],
            key_col="ville",
            dim_name="geo",
            id_format="{prefix}-{year}-{seq:06d}",
            sort_by="pays",
        )

    dim_gammeproduit, faits_produits = utils.create_dimension_table(
            faits_produits,
            dim_cols=["gammeproduit"],
            key_col="gammeproduit",
            dim_name="gammeproduit",
            id_format="{prefix}-{year}-{seq:06d}",
            sort_by="gammeproduit",
        )

    dim_statut, faits_commandes = utils.create_dimension_table(
            faits_commandes,
            dim_cols=["statut"],
            key_col="statut",
            dim_name="statut",
            id_format="{prefix}-{year}-{seq:06d}",
            sort_by="statut",
        )

    dim_prix_sur_demande, faits_commandes = utils.create_dimension_table(
            faits_commandes,
            dim_cols=["enpsd"],
            key_col="enpsd",
            dim_name="psd",
            id_format="{prefix}-{year}-{seq:06d}",
            sort_by="enpsd",
        )

    dim_marche, faits_produits = utils.create_dimension_table(
            faits_produits,
            dim_cols=["segmentation"],
            key_col="segmentation",
            dim_name="marche",
            id_format="{prefix}-{year}-{seq:06d}",
            sort_by="segmentation",
        )    

    faits_commandes = utils.transformer_dates_complet(faits_commandes)

    dim_dates_cols = [
            "datecreation",
            "annee",
            "trimestre",
            "mois",
            "jours",
    ]

    dim_dates = (
            faits_commandes.select(pl.col(dim_dates_cols))
            .unique()
            .with_columns(
                pl.concat_str(
                    [
                        pl.col("datecreation").cast(pl.Utf8),  # date → string
                        pl.col("annee").cast(pl.Utf8),
                        pl.col("trimestre").cast(pl.Utf8),
                        pl.col("mois").cast(pl.Utf8),
                        pl.col("jours").cast(pl.Utf8),
                    ],
                    separator="",
                )
                .str.replace_all("-", "")
                .alias("pk_date_id")
            )
    )

    faits_commandes = faits_commandes.with_columns(
            pl.concat_str(
                [
                    pl.col("datecreation").cast(pl.Utf8),  # date → string
                    pl.col("annee").cast(pl.Utf8),
                    pl.col("trimestre").cast(pl.Utf8),
                    pl.col("mois").cast(pl.Utf8),
                    pl.col("jours").cast(pl.Utf8),
                ],
                separator="",
            )
            .str.replace_all("-", "")
            .alias("fk_date_id")
    ).drop(dim_dates_cols)

    faits_commandes = faits_commandes.rename({"code": "pk_commande_id"})
    faits_produits = faits_produits.rename({"code": "fk_commande_id"})
    faits_produits =  faits_produits.join(dim_prix_sur_demande,on="enpsd")
    faits_produits = faits_produits.rename({"pk_id_psd":"fk_id_psd"})
    faits_produits = faits_produits.drop("enpsd") 

    return [
        faits_commandes,
        faits_produits,
        dim_clients,
        dim_representant,
        dim_dates,
        dim_geolocalisation,
        dim_marche,
        dim_prix_sur_demande,
        dim_gammeproduit,
      
    ]
