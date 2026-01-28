import polars as pl
import lxml.etree as etree
from collections import defaultdict
import polars.selectors as cs
import re


def _convert_xml_nodes_to_dict(
    xml_content,
    selected_tags = None,
):
    """
    Convertit un seul XML en dictionnaire.
    Ajoute uniquement les champs fournis via extra_fields.
    Ne génère PLUS de doc_id ici.
    """
    root = etree.fromstring(
        xml_content.encode("utf-8") if isinstance(xml_content, str) else xml_content
    )
    tree = etree.ElementTree(root)

    result = defaultdict(list)

    for node in root.iter():
        tag = node.tag

        if selected_tags is not None and tag in selected_tags:
          
            props = {
                "text": node.text.strip() if node.text and node.text.strip() else None,
                "niveau": tree.getpath(node),
                "parent": (
                    tree.getpath(node.getparent()) if node.getparent() is not None else None
                ),
            }

            # Ajout des attributs XML du nœud
            props.update(node.attrib)

            result[tag].append(props)
        else:
            continue    

    return dict(result)


def _xml_to_tag_dfs_simple(
    xml_series,
    id_values,                    # liste, série ou iterable d'identifiants
    selected_tags=None,
    id_column="doc_id"            # nom de colonne que tu veux
):
    by_tag = defaultdict(list)

    # On s'assure d'avoir une liste d'identifiants de même longueur
    if len(id_values) != len(xml_series):
        raise ValueError("id_values doit avoir la même longueur que xml_series")

    for xml_str, current_id in zip(xml_series, id_values):
        if not xml_str:
            continue

        # On n'envoie PAS id_values ici
        doc = _convert_xml_nodes_to_dict(
            xml_str,
            selected_tags=selected_tags
        )

        for tag, rows in doc.items():
            # On ajoute l'identifiant à CHAQUE ligne de ce document
            for row in rows:
                enriched_row = row.copy()
                enriched_row[id_column] = current_id
                by_tag[tag].append(enriched_row)

    return {tag: pl.DataFrame(rows) for tag, rows in by_tag.items() if rows}


def _extract_xml_tags(
    df: pl.DataFrame,
    id_col: str,
    tags: set = {"obj", "prop"}
) -> dict[str, pl.DataFrame]:

    """
    Extrait les tags demandés de toutes les colonnes dont le nom contient 'xml' (insensible à la casse).
    """
    # On récupère explicitement les noms de colonnes (list[str])
    column_names = df.columns

    # Filtre insensible à la casse
    xml_cols = [
        col_name
        for col_name in column_names
        if "xml" in col_name.lower()
    ]

    if not xml_cols:
        return {}

    by_tag = defaultdict(list)

    for col in xml_cols:
        # On récupère les deux séries une seule fois (plus performant)
        xml_series = df[col]
        id_series  = df[id_col]

        for xml_content, doc_id in zip(xml_series, id_series):
            if xml_content and isinstance(xml_content, str):
                parsed = _convert_xml_nodes_to_dict(xml_content, selected_tags=tags)
                for tag, items in parsed.items():
                    for item in items:
                        by_tag[tag].append({**item, id_col: doc_id})

    return {
        tag: pl.DataFrame(rows)
        for tag, rows in by_tag.items()
        if rows
    }



def get_data_props_by_class(objs, props, class_name, id_col="id",selected_cols=None):
    """
    Joint les objets d'une classe avec leurs propriétés et pivote sur le nom.

    Parameters
    ----------
    objs : pl.DataFrame
        DataFrame contenant les objets avec colonnes: doc_id, clas, niveau
    props : pl.DataFrame
        DataFrame contenant les propriétés avec colonnes: doc_id, parent, nom, text
    class_name : str, default "Comm"
        Nom de la classe à filtrer

    Returns
    -------
    pl.DataFrame
        DataFrame pivoté avec doc_id en index et les noms de props en colonnes
    """
    # Filtrer les objets par classe
    objs = objs.drop("text")
    filtered_objs = objs.filter(pl.col("clas") == class_name).unique()

    # Join avec les props sur doc_id et niveau/parent
    result = filtered_objs.join(
        props,
        left_on=[id_col, "niveau"],
        right_on=[id_col, "parent"],
        how="inner",
        suffix="_prop",
    )

    # Sélectionner les colonnes nécessaires
    result = result.select([id_col, "nom", "text"])

    # Pivoter sur le nom avec text comme valeurs
    result_pivot = result.unique(subset=[id_col, "nom"]).pivot(
        "nom", index=id_col, values="text"
    )

    if selected_cols is not None:
        result = result_pivot.select(selected_cols)
    else:
        result = result_pivot 
    
    return result 



def correct_type_column(
    df: pl.DataFrame, type_col="type", text_col="text"
) -> pl.DataFrame:
    """
    Remplace la colonne 'type' par le type réellement détecté dans 'text'.
    """
    text_stripped = pl.col(text_col).str.strip_chars()

    # Définir les validations (ordre important!)
    is_int = text_stripped.str.contains(r"^-?\d+$")
    is_float = text_stripped.str.contains(r"^-?\d*\.?\d+$")
    is_bool = text_stripped.str.to_lowercase().is_in(
        ["true", "false", "faux", "vrai", "oui", "non", "yes", "no"]
    )
    is_date = text_stripped.str.contains(
        r"^\d{4}[-/]\d{2}[-/]\d{2}$|^\d{2}[-/]\d{2}[-/]\d{4}$"
    )
    is_datetime = text_stripped.str.contains(r"^\d{4}[-/]\d{2}[-/]\d{2}[ T]\d{2}:\d{2}")

    # Détecter le type réel
    detected_type = (
        pl.when(is_datetime)
        .then(pl.lit("datetime"))
        .when(is_date)
        .then(pl.lit("date"))
        .when(is_bool)
        .then(pl.lit("boolean"))
        .when(is_int)
        .then(pl.lit("integer"))
        .when(is_float)
        .then(pl.lit("float"))
        .otherwise(pl.lit("string"))
    )

    return df.with_columns(detected_type.alias(type_col))
def search_type(props: pl.DataFrame, prop: str) -> str | None:
    """
    Retourne le type le plus fréquent (sous forme de str) pour une propriété donnée.
    Retourne None si aucune entrée trouvée.
    """
    filtered = props.filter(pl.col("nom") == prop)

    if filtered.is_empty():
        return None

    result = (
        filtered.group_by("type")
        .agg(pl.len().alias("count"))
        .sort("count", descending=True)
        .select("type")
        .head(1)
    )

    return result.item() if not result.is_empty() else None


def cast_dataframe_auto(df: pl.DataFrame, props: pl.DataFrame) -> pl.DataFrame:
    """
    Cast automatiquement les colonnes de df selon les types détectés dans props.

    Utilise la détection automatique de type basée sur le contenu réel.
    """
    cast_exprs = []
    
    props = correct_type_column(props)

    for col_name in df.columns:
        # Recherche du type le plus fréquent dans props pour cette colonne
        target_type_str = search_type(props, col_name)

        if target_type_str is None:
            # Colonne non décrite dans props → on laisse tel quel
            cast_exprs.append(pl.col(col_name))
            continue

        target_type = target_type_str.lower()
        is_string_col = df[col_name].dtype == pl.String

        # === DATETIME (vérifier AVANT date car plus spécifique) ===
        if target_type in ["datetime", "timestamp"]:
            if is_string_col:
                # Détection: contient "YYYY-MM-DD HH:MM" ou "YYYY-MM-DDTHH:MM"
                cast_exprs.append(
                    pl.col(col_name)
                    .str.to_datetime(strict=False)
                    .dt.cast_time_unit("us")
                    .cast(pl.Datetime, strict=False)
                    .alias(col_name)
                )
            else:
                cast_exprs.append(pl.col(col_name).cast(pl.Datetime, strict=False))

        # === DATE ===
        elif target_type == "date":
            if is_string_col:
                # Détection: "YYYY-MM-DD" ou "DD/MM/YYYY"
                cast_exprs.append(
                    pl.col(col_name).str.to_date(strict=False).alias(col_name)
                )
            else:
                cast_exprs.append(pl.col(col_name).cast(pl.Date, strict=False))

        # === BOOLEAN ===
        elif target_type in ["boolean", "bool"]:
            if is_string_col:
                # Détection: "true", "false", "1", "0", "yes", "no"
                cast_exprs.append(
                    pl.when(pl.col(col_name).is_null())
                    .then(None)
                    .when(
                        pl.col(col_name)
                        .str.to_lowercase()
                        .str.strip_chars()
                        .is_in(["true", "1", "yes"])
                    )
                    .then(True)
                    .when(
                        pl.col(col_name)
                        .str.to_lowercase()
                        .str.strip_chars()
                        .is_in(["false", "0", "no"])
                    )
                    .then(False)
                    .otherwise(None)
                    .cast(pl.Boolean)
                    .alias(col_name)
                )
            else:
                cast_exprs.append(pl.col(col_name).cast(pl.Boolean, strict=False))

        # === INTEGER ===
        elif target_type in ["integer", "int"]:
            if is_string_col:
                # Détection: "^-?\d+$" (uniquement des chiffres, pas de point)
                cast_exprs.append(
                    pl.col(col_name)
                    .str.strip_chars()
                    .cast(pl.Int64, strict=False)
                    .alias(col_name)
                )
            else:
                cast_exprs.append(pl.col(col_name).cast(pl.Int64, strict=False))

        # === FLOAT ===
        elif target_type in ["float", "numeric", "number", "double"]:
            if is_string_col:
                # Détection: "^-?\d*\.?\d+$" (nombres avec ou sans point)
                cast_exprs.append(
                    pl.col(col_name).str.strip_chars().cast(pl.Float64).alias(col_name)
                )
            else:
                cast_exprs.append(pl.col(col_name).cast(pl.Float64))

        # === CATEGORICAL ===
        elif target_type == "categorical":
            cast_exprs.append(pl.col(col_name).cast(pl.Categorical))

        elif target_type in ["string", "text"]:
            cast_exprs.append(pl.col(col_name).cast(pl.String))

        else:
            # Type non géré → on laisse inchangé
            cast_exprs.append(pl.col(col_name))

    return df.with_columns(cast_exprs)

def corriger_psd(
    df: pl.DataFrame, col_enpsd: str, value: str, replace_by: str
) -> pl.DataFrame:
    """
    Remplace les valeurs exactement égales aux valeurs spécifiées par null.
    Insensible à la casse et aux espaces.
    """
    regex = rf"(?i){value}"

    return df.with_columns(
        pl.any_horizontal(cs.string().str.contains(rf"(?i){value}")).alias(col_enpsd)
    ).with_columns(
        [
            # 1. On remplace les nulls de la nouvelle colonne par False
            pl.col(col_enpsd).fill_null(False),
            # 2. On effectue le remplacement textuel exact
            cs.string().str.replace_all(regex, replace_by),
        ]
    )

def nettoyer_categories(df: pl.DataFrame, to_null: bool = True) -> pl.DataFrame:
    """
    Nettoie les colonnes String et Categorical :
    - Supprime tous les espaces
    - Remplace tous les caractères spéciaux (accents, ponctuation, etc.) par _
    - Ne conserve que lettres, chiffres et underscores
    - Optionnel : convertit les chaînes vides ou invalides en null

    Args:
        df: DataFrame Polars
        to_null: Si True, remplace les valeurs vides ou uniquement composées de _ par null

    Returns:
        DataFrame nettoyé
    """
    exprs = []

    for col in df.columns:
        dtype = df[col].dtype

        if dtype in (pl.String, pl.Categorical):
            # Étapes de nettoyage
            cleaned = (
                pl.col(col)
                .cast(
                    pl.String
                )  # Categorical → String si besoin # Supprime espaces début/fin
                .str.replace_all("\|", "")
                .str.replace_all("null", "")
                .str.strip_chars("_")
                .str.strip_chars()
                .str.to_lowercase()  # Caractères spéciaux → _
            )

            exprs.append(cleaned.alias(col))
        else:
            exprs.append(pl.col(col).alias(col))

    return df.with_columns(exprs)

def nettoyer_pattern(df, colonnes_patterns, case_insensitive=True):
    """
    Supprime des patterns spécifiques dans les colonnes.

    Parameters:
    -----------
    df : pl.DataFrame
    colonnes_patterns : dict | str | list[str]
        - dict: {nom_colonne: pattern_a_supprimer}
        - str: nom d'une colonne (supprime "colonne_" comme préfixe)
        - list[str]: liste de colonnes (supprime "colonne_" comme préfixe pour chaque)
    case_insensitive : bool - défaut True (ignore la casse du pattern)

    """
    # Normaliser l'input en dictionnaire
    if isinstance(colonnes_patterns, str):
        colonnes_patterns = {colonnes_patterns: colonnes_patterns + "_"}
    elif isinstance(colonnes_patterns, list):
        colonnes_patterns = {col: col + "_" for col in colonnes_patterns}

    exprs = []
    for col, pattern in colonnes_patterns.items():
        if case_insensitive:
            # Regex insensible à la casse
            regex_pattern = f"(?i){pattern}"
            expr = pl.col(col).str.replace_all(regex_pattern, "").str.strip_chars()
        else:
            # Suppression sensible à la casse
            expr = pl.col(col).str.replace_all(pattern, "").str.strip_chars()

        exprs.append(expr.alias(col))

    return df.with_columns(exprs)

def uppercase_strings(df):
    return df.with_columns(
        pl.col(pl.Utf8).str.to_uppercase()
    )

def clean_colname(df: pl.DataFrame, pattern: str = r"\$") -> pl.DataFrame:
    return df.rename(lambda c: re.sub(pattern, "", c.lower()))