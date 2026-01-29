"""
This is a boilerplate pipeline 'data_processing'
generated using Kedro 1.1.1
"""

import polars as pl
from . import utils


def extract_objs_and_props(data: pl.DataFrame):
    result = utils._extract_xml_tags(df=data, id_col="Code")
    return {"objs": result["obj"], "props": result["prop"]}


def select_processing_objects(
    objs_commandes_intermediate,
    props_commandes_intermediate,
    objs_projets_intermediate,
    props_projets_intermediate,
    commandes_fields,
    stores_fields,
    stores_cell_fields,
    etapes_fields,
    commentaires_fields,
    projets_fields,
    adresses_fields,
):
    objs_comm = objs_commandes_intermediate
    props_comm = props_commandes_intermediate

    commandes = utils.get_data_props_by_class(
        objs_comm,
        props_comm,
        class_name="Comm",
        id_col="Code",
        selected_cols=commandes_fields,
    )
    stores = utils.get_data_props_by_class(
        objs_comm,
        props_comm,
        class_name="Store",
        id_col="Code",
        selected_cols=stores_fields,
    )
    stores_cell_fields = utils.get_data_props_by_class(
        objs_comm,
        props_comm,
        class_name="StoreCell",
        id_col="Code",
        selected_cols=stores_cell_fields,
    )
    etapes = utils.get_data_props_by_class(
        objs_comm,
        props_comm,
        class_name="Etape",
        id_col="Code",
        selected_cols=etapes_fields,
    )
    commentaires = utils.get_data_props_by_class(
        objs_comm,
        props_comm,
        class_name="Commentaire",
        id_col="Code",
        selected_cols=commentaires_fields,
    )

    produits = pl.concat([stores, stores_cell_fields], how="diagonal").rename(
        {"$code": "gammeproduit"}
    )
    commandes = commandes.join(etapes, on="Code", how="left")
    commandes = commandes.join(commentaires, on="Code", how="left")

    objs_projets = objs_projets_intermediate
    props_projets = props_projets_intermediate
    projets = utils.get_data_props_by_class(
        objs_projets,
        props_projets,
        class_name="Projet",
        id_col="Code",
        selected_cols=projets_fields,
    )
    adresses = utils.get_data_props_by_class(
        objs_projets,
        props_projets,
        class_name="AdrCivique",
        id_col="Code",
        selected_cols=adresses_fields,
    )

    projets = projets.join(adresses, on="Code", how="left")

    commandes = utils.corriger_psd(
        df=commandes, col_enpsd="$enPSD", value="psd", replace_by="0"
    )

    produits = utils.corriger_psd(
        df=produits, col_enpsd="$enPSD", value="psd", replace_by="0"
    )

    commandes = utils.cast_dataframe_auto(commandes, props_comm)
    produits = utils.cast_dataframe_auto(produits, props_comm)
    projets = utils.cast_dataframe_auto(projets, props_projets)

    commandes = utils.clean_colname(commandes)
    produits = utils.clean_colname(produits)
    projets = utils.clean_colname(projets)

    commandes = utils.nettoyer_categories(commandes)
    produits = utils.nettoyer_categories(produits)
    projets = utils.nettoyer_categories(projets)

    commandes = commandes.with_columns(
        pl.col("nomclient")
        .cast(pl.Utf8)
        .str.strip_chars()  # enlève les espaces au début et à la fin
        .str.replace_all(
            r"[^a-zA-Z0-9\s]", ""
        )  # supprime TOUS les caractères spéciaux (garde lettres, chiffres, espaces)
        .str.replace_all(
            r"\s+", "_"
        )  # remplace tous les espaces (un ou plusieurs) par un seul _
        .str.to_lowercase()  # optionnel : minuscule pour uniformiser
        .fill_null("anonyme")
        .alias("nomclient"),
        pl.col("typeclient")
        .str.strip_chars()
        .fill_null(pl.col("typeclient").mode().first()),
        # pl.col("projet").str.strip_chars().fill_null("autre"),
        pl.col("type").str.strip_chars().fill_null(pl.col("type").mode().first()),
        pl.col("typeprocess")
        .str.strip_chars()
        .fill_null(pl.col("typeprocess").mode().first()),
        pl.col("escompte").str.strip_chars().fill_null("aucun"),
        pl.col("typeexped")
        .str.strip_chars()
        .fill_null(pl.col("typeexped").mode().first()),
        pl.col("typetransport").str.strip_chars().fill_null("autre"),
        pl.col("typetransportconsom").str.strip_chars().fill_null("autre"),
        pl.col("transporteur").str.strip_chars().fill_null("anonyme"),
        pl.col("statut").str.strip_chars().fill_null("en_cours"),
        pl.col("commentaire").str.strip_chars().fill_null(""),
        pl.col("typeemetteur").str.strip_chars().fill_null("inconnu"),
        # Booléens → règles métier simples
        pl.col("enerreur").fill_null(False),
        pl.col("enpsd").fill_null(False),
        # Quantités et montants entiers → 0 par défaut
        pl.col("qteitems").fill_null(0),
        pl.col("totaldetail").fill_null(0.0),
        pl.col("totalesc").fill_null(0.0),
        # Montants flottants → arrondi 2 décimales + 0.0
        pl.col("total").round(2).fill_null(0.0),
        pl.col("totalht").round(2).fill_null(0.0),
        pl.col("totaltx1").round(2).fill_null(0.0),
        pl.col("totaltx2").round(2).fill_null(0.0),
        # ────────────────────────────────────────────────────────────────
        # Taxes → fill_null(0) + conversion en pourcentage
        # ────────────────────────────────────────────────────────────────
        # Date de création → date par défaut si absente
        # pl.col("datecreation").fill_null(pl.date(1900, 1, 1)),
    )

    commandes = utils.nettoyer_pattern(
        commandes,
        {"typeexped": "typeexepd_", "typetransport": "transport"},
        case_insensitive=True,
    )

    produits = produits.with_columns(
        pl.col("pourcesc").truediv(100).alias("pourcesc"),
        pl.when(pl.col("tissusens").str.contains("vert"))
        .then(pl.lit("vertical"))
        .when(pl.col("tissusens").str.contains("horiz"))
        .then(pl.lit("horizontal"))
        .otherwise(pl.col("tissusens"))
        .alias("tissusens"),
        # tissusensing
        pl.when(pl.col("tissusensing").str.contains("vert"))
        .then(pl.lit("vertical"))
        .when(pl.col("tissusensing").str.contains("horiz"))
        .then(pl.lit("horizontal"))
        .otherwise(pl.col("tissusensing"))
        .alias("tissusensing"),
    )

    produits = produits.with_columns(
        pl.col(pl.Utf8).fill_null("indisponible"),
        pl.col(pl.Float64).fill_null(0.0),
        pl.col(pl.Int64).fill_null(0),
    )

    produits = utils.nettoyer_pattern(
        produits,
        {
            "produit": "produit_",
            "produitligne": "ligne_",
            "produitcat": "produitcat_",
            "produittype": "produittype_",
            "segmentation": "segmentation_",
            "tissusens": "tissusens_",
            "tissusensing": "tissusens_",
            "levee": "levee_",
            "leveetype": "leveetype_",
            "mecanisme": "mecanisme_",
        },
        case_insensitive=True,
    )

    projets = projets.with_columns(
        pl.col("nomrepresentant").fill_null("aucun"),
        pl.when(pl.col("pays") == "us")
        .then(pl.lit("usa"))
        .when(pl.col("pays").is_null())
        .then(pl.lit("canada"))
        .otherwise(pl.col("pays"))
        .alias("pays"),
    )

    commandes = utils.uppercase_strings(commandes)
    projets = utils.uppercase_strings(projets)
    produits = utils.uppercase_strings(produits)

    return [commandes, projets, produits]
