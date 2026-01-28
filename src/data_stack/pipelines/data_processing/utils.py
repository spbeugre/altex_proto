import polars as pl
import lxml.etree as etree
from collections import defaultdict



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