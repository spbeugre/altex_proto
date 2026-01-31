# nodes/metrics_nodes.py

import ibis
from datetime import date

def calcul_metrics_clients(
    faits_commandes_model,
    faits_produits_model,
    dim_clients_model,
    dim_gammeproduit_model,
    dim_marche_model,
    dim_dates_model,
    dim_prix_sur_demande_model,
    dim_geolocalisation_model
):
    fc = faits_commandes_model
    fp = faits_produits_model
    clients = dim_clients_model
    gammes = dim_gammeproduit_model
    marches = dim_marche_model
    dates = dim_dates_model
    psd = dim_prix_sur_demande_model
    geo = dim_geolocalisation_model

    metrics_client = (
        fc
        .join(clients, fc.fk_id_client == clients.pk_id_client)
        .join(dates, fc.fk_date_id == dates.pk_date_id)
        .left_join(fp, fc.pk_commande_id == fp.fk_commande_id)
        .left_join(gammes, fp.fk_id_gammeproduit == gammes.pk_id_gammeproduit)
        .left_join(marches, fp.fk_id_marche == marches.pk_id_marche)
        .left_join(psd, fc.fk_id_psd == psd.pk_id_psd)
        .left_join(geo, fc.fk_id_geo == geo.pk_id_geo)
        .group_by(
            clients.pk_id_client,
            clients.nomclient,
            clients.typeclient,
            geo.pays,
            geo.etatprov,
            geo.ville,
            psd.enpsd
        )
        .aggregate(
            nb_commandes=fc.pk_commande_id.count(),
            qte_totale=fc.qteitems.sum(),
            chiffre_affaires_ttc=fc.total.sum(),
            chiffre_affaires_ht=fc.totalht.sum(),
            taxes_totales=(fc.totaltx1 + fc.totaltx2).sum(),
            total_escompte=fc.totalesc.sum(),
            dernier_achat=dates.datecreation.max(),
            nb_produits_distincts=fp.produit.nunique(),
            nb_gammes_distinctes=gammes.gammeproduit.nunique(),
            nb_marches_distincts=marches.segmentation.nunique(),
            total_psd=psd.enpsd.cast('float64').sum()
        )
    )

    #today = ibis.literal(date.today())
    """metrics_client = metrics_client.mutate(
       recency_days=(today - metrics_client.dernier_achat).cast('int32')
    )"""

    return metrics_client


def calcul_metrics_produits(
    faits_commandes_model,
    faits_produits_model,
    dim_gammeproduit_model,
    dim_marche_model,
    dim_prix_sur_demande_model
):
    fc = faits_commandes_model
    fp = faits_produits_model
    gammes = dim_gammeproduit_model
    marches = dim_marche_model
    psd = dim_prix_sur_demande_model

    prod_metrics = (
        fp
        .join(fc, fp.fk_commande_id == fc.pk_commande_id)
        .left_join(gammes, fp.fk_id_gammeproduit == gammes.pk_id_gammeproduit)
        .left_join(marches, fp.fk_id_marche == marches.pk_id_marche)
        .left_join(psd, fp.fk_id_psd == psd.pk_id_psd)
        .group_by(
            fp.produit,
            fp.produitligne,
            fp.produittype,
            gammes.gammeproduit,
            marches.segmentation,
            fp.dissimdesign,
            fp.dissim,
            fp.dissimtaille,
            fp.leveetype,
            fp.levee,
            fp.base,
            fp.mecanisme,
            fp.tissu,
            fp.couleurtissu,
            fp.tissusens,
            fp.tissusensing,
            psd.enpsd
        )
        .aggregate(
            qte_totale=fp.qte.sum(),
            chiffre_affaires_ht=(fp.qte * fp.unit).sum(),
            chiffre_affaires_ttc=fc.total.sum(),
            taxes_totales=(fc.totaltx1 + fc.totaltx2).sum(),
            nb_commandes=fc.pk_commande_id.count(),
            nb_clients_distincts=fc.fk_id_client.nunique(),
            tissus_distincts=fp.tissu.nunique(),
            levees_distinctes=fp.levee.nunique(),
            mecanismes_distincts=fp.mecanisme.nunique(),
            designs_distincts=fp.dissimdesign.nunique(),
            tailles_distinctes=fp.dissimtaille.nunique()
        )
    )

    return prod_metrics


def calcul_contingence_client_produit(
    faits_commandes_model,
    faits_produits_model,
    dim_clients_model,
    dim_gammeproduit_model,
    dim_marche_model,
    dim_geolocalisation_model,
    dim_prix_sur_demande_model
):
    fc = faits_commandes_model
    fp = faits_produits_model
    clients = dim_clients_model
    gammes = dim_gammeproduit_model
    marches = dim_marche_model
    geo = dim_geolocalisation_model
    psd = dim_prix_sur_demande_model

    contingence_client = (
        fp
        .join(fc, fp.fk_commande_id == fc.pk_commande_id)
        .join(clients, fc.fk_id_client == clients.pk_id_client)
        .left_join(gammes, fp.fk_id_gammeproduit == gammes.pk_id_gammeproduit)
        .left_join(marches, fp.fk_id_marche == marches.pk_id_marche)
        .left_join(geo, fc.fk_id_geo == geo.pk_id_geo)
        .left_join(psd, fc.fk_id_psd == psd.pk_id_psd)
        .group_by(
            clients.nomclient,
            gammes.gammeproduit,
            marches.segmentation,
            geo.pays,
            geo.etatprov,
            geo.ville,
            fp.produitligne,
            fp.produittype,
            fp.dissimdesign,
            fp.dissim,
            fp.dissimtaille,
            fp.tissu,
            fp.mecanisme,
            fp.levee,
            psd.enpsd
        )
        .aggregate(
            nb_commandes=fc.pk_commande_id.count(),
            chiffre_affaires_ht=(fp.qte * fp.unit).sum(),
            chiffre_affaires_ttc=fc.total.sum(),
            taxes_totales=(fc.totaltx1 + fc.totaltx2).sum()
        )
    )

    return contingence_client


def calcul_metrics_services(
    faits_commandes_model,
    dim_clients_model,
    dim_dates_model,
    dim_geolocalisation_model,
    dim_prix_sur_demande_model
):
    fc = faits_commandes_model
    clients = dim_clients_model
    dates = dim_dates_model
    geo = dim_geolocalisation_model
    psd = dim_prix_sur_demande_model

    metrics_services = (
        fc
        .join(clients, fc.fk_id_client == clients.pk_id_client)
        .join(dates, fc.fk_date_id == dates.pk_date_id)
        .left_join(geo, fc.fk_id_geo == geo.pk_id_geo)
        .left_join(psd, fc.fk_id_psd == psd.pk_id_psd)
        .group_by(
            clients.nomclient,
            fc.typeexped,
            fc.typetransport,
            fc.transporteur,
            geo.pays,
            geo.etatprov,
            geo.ville,
            dates.annee,
            dates.trimestre,
            dates.mois,
            psd.enpsd
        )
        .aggregate(
            nb_commandes=fc.pk_commande_id.count(),
            qte_items_totale=fc.qteitems.sum(),
            total_service_ht=fc.totalht.sum(),
            total_service_ttc=fc.total.sum(),
            taxes_service=(fc.totaltx1 + fc.totaltx2).sum()
        )
    )

    return metrics_services


def calcul_metrics_representants(
    faits_commandes_model,
    dim_dates_model,
    dim_geolocalisation_model,
    dim_prix_sur_demande_model,
    dim_representant_model
):
    fc = faits_commandes_model
    dates = dim_dates_model
    geo = dim_geolocalisation_model
    psd = dim_prix_sur_demande_model
    reps = dim_representant_model

    # join avec dates, geo, psd et representants pour récupérer le nom
    metrics_representants = (
        fc
        .join(dates, fc.fk_date_id == dates.pk_date_id)
        .left_join(geo, fc.fk_id_geo == geo.pk_id_geo)
        .left_join(psd, fc.fk_id_psd == psd.pk_id_psd)
        .join(reps, fc.fk_id_representant == reps.pk_id_representant)
        .group_by(
            reps.nomrepresentant,
            geo.pays,
            geo.etatprov,
            geo.ville,
            dates.annee,
            dates.trimestre,
            dates.mois,
            psd.enpsd
        )
        .aggregate(
            nb_commandes=fc.pk_commande_id.count(),
            qte_items_totale=fc.qteitems.sum(),
            chiffre_affaires_ht=fc.totalht.sum(),
            chiffre_affaires_ttc=fc.total.sum(),
            taxes_total=(fc.totaltx1 + fc.totaltx2).sum(),
            clients_distincts=fc.fk_id_client.nunique(),
            panier_moyen=(fc.total.sum() / fc.pk_commande_id.count())
        )
    )

    return metrics_representants
