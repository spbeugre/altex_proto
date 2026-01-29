import polars as pl
from datetime import datetime


def transformer_dates_complet(df: pl.DataFrame) -> pl.DataFrame:
    """Transformations complètes pour colonnes de dates."""

    date_cols = [
        col
        for col, dtype in zip(df.columns, df.dtypes)
        if dtype in [pl.Date, pl.Datetime]
    ]

    if not date_cols:
        print("Aucune colonne de date trouvée")
        return df

    exprs = []

    # 1. EXTRACTIONS TEMPORELLES pour chaque colonne date
    for col in date_cols:
        # base_name = col.replace("_date", "").replace("date", "").strip("_")

        exprs.extend(
            [
                pl.col(col).dt.year().alias(f"annee"),
                pl.col(col).dt.month().alias(f"mois"),
                pl.col(col).dt.quarter().alias(f"trimestre"),
                pl.col(col).dt.weekday().alias(f"jours"),
            ]
        )

    df = df.with_columns(exprs)
    exprs = []

    # 2. CALCULS DE DELAIS entre dates
    if "_datecreation" in df.columns and "_datereqexped" in df.columns:
        exprs.append(
            (pl.col("_datereqexped") - pl.col("_datecreation"))
            .dt.total_days()
            .alias("delai_requis_jours")
        )

    return df.with_columns(exprs)


def create_dimension_table(
    df: pl.DataFrame,
    dim_cols,
    key_col,
    dim_name: str = "dimension",
    id_format: str = "{prefix}-{year}-{seq:06d}",
    sort_by=None,
):
    """
    Crée une table de dimension avec IDs personnalisés/contextuels
    et ajoute la clé étrangère dans la table source.

    Les colonnes de la dimension (sauf la clé naturelle) sont TOUJOURS supprimées
    de la table source après la jointure.

    Args:
        df: DataFrame source (table de faits)
        dim_cols: Colonnes à conserver dans la dimension
        key_col: Colonne(s) de clé naturelle pour la jointure (business key)
        dim_name: Nom de la dimension (utilisé pour préfixe et noms pk/fk)
        id_format: Format string pour les IDs. Variables disponibles :
                   {prefix}, {year}, {month}, {day}, {seq}, {dim_name}
        sort_by: Colonne(s) pour trier la dimension (défaut = key_col)

    Returns:
        tuple (dimension_table, updated_source_df)
    """
    # Normalisation des arguments
    if isinstance(key_col, str):
        key_col = [key_col]

    if sort_by is None:
        sort_by = key_col

    # Date actuelle
    now = datetime.now()
    prefix = dim_name[:3].upper()
    year = now.year
    month = f"{now.month:02d}"
    day = f"{now.day:02d}"

    # 1. Création de la dimension
    dimension = (
        df.select(dim_cols).unique(subset=key_col, maintain_order=False).sort(sort_by)
    )

    n_rows = len(dimension)

    if n_rows == 0:
        return (pl.DataFrame(schema={c: dimension.schema[c] for c in dim_cols}), df)

    # 2. Génération des IDs (seq commence toujours à 1)
    ids = [
        id_format.format(
            prefix=prefix,
            year=year,
            month=month,
            day=day,
            seq=i,
            dim_name=dim_name.upper(),
        )
        for i in range(1, 1 + n_rows)  # ← seq_start = 1 fixé
    ]

    pk_col = f"pk_id_{dim_name.lower()}"

    dimension = dimension.with_columns(pl.Series(pk_col, ids))

    # PK en première colonne
    cols = [pk_col] + [c for c in dimension.columns if c != pk_col]
    dimension = dimension.select(cols)

    # 3. Ajout de la clé étrangère dans la table source
    fk_col = f"fk_id_{dim_name.lower()}"

    updated_df = df.join(
        dimension.select(*key_col, pk_col), on=key_col, how="left"
    ).rename({pk_col: fk_col})

    # Convention DW : -1 pour les clés étrangères manquantes
    updated_df = updated_df.with_columns(pl.col(fk_col).fill_null(-1))

    # 4. Suppression systématique des colonnes de dimension (sauf key_col)

    updated_df = updated_df.drop(dim_cols)

    return dimension, updated_df
