"""
entites.py
==========
Registre des entités (monde, pays, établissements), commun à tous les onglets
et à tous les usages : aperçu HTML (export_dashboard.py) et publication
(publish.py, collection Mongo « entites »).

Sources, jointes sur le ROR :
  - OpenAlex (étape 6, indicateurs/<nomenclature>_entites.parquet) : la liste des
    établissements qui ont des articles, leur taille, leurs tutelles ;
  - le référentiel Paysage ou scanR (étape 0, referentiel.py) : nom d'usage,
    sigle, catégorie, ville, et le périmètre du sélecteur ;
  - le fichier de corrections FACULTATIF (config.DASHBOARD_ETABS_PATH) :
    ror ; nom ; alias ; exclure ; groupe ;
  - les bourses ERC, si erc.compute_erc() a été lancé (<ERC_DIR>/erc_entites.parquet) :
    nombre de candidatures, et les établissements qui ont des candidatures ERC mais
    pas d'entité bibliométrique (ajoutés avec nb_articles = 0, hors sélecteur) ;
  - les projets ANR, si anr.compute_anr() a été lancé (<ANR_DIR>/anr_entites.parquet) :
    nombre de projets lauréats, et les établissements présents seulement à l'ANR (ajoutés
    avec nb_articles = 0, hors sélecteur) ;
  - les prix, si prix.compute_prix() a été lancé (<PRIX_DIR>/prix_entites.parquet) :
    nombre de lauréats des entités déjà présentes (aucune entité ajoutée).
  - les startups, si startups.compute_startups() a été lancé
    (<DATA_DIR>/innovation/startups_entites.parquet) : ROR absents du registre,
    sans modifier le sélecteur commun.
  - les brevets, si brevet.compute_brevets() a été lancé
    (<DATA_DIR>/innovation/brevets/indicateurs/brevets_science.parquet) :
    ROR d'établissements absents du registre, sans modifier le sélecteur commun.

Une ligne par entité (construire_entites) :
  entite_id                ROR court, code ISO du pays, ou MONDE
  entite_type              monde | pays | etablissement
  nom                      nom affiché : fichier de corrections > référentiel > OpenAlex
  nom_openalex             nom dans OpenAlex
  sigle                    sigle du référentiel
  categorie                catégorie du référentiel (Université, Organisme de recherche...)
  groupe_etablissement     groupe de comparaison (config.GROUPES_ETABLISSEMENTS : universites,
                           ecoles-ingenieurs...), établissements français seulement ; lu dans
                           toutes les catégories Paysage, colonne « groupe » du fichier prioritaire
  ville                    ville du référentiel
  referentiel_id           identifiant Paysage (ou scanR)
  pays_code                pays de l'établissement (ou du pays lui-même)
  type_openalex            education, facility, government... (établissements)
  nb_articles              taille (premier périmètre, toute la période)
  nb_candidatures_erc      candidatures ERC, toutes années (null : aucune ou pas de données ERC)
  nb_laureats_anr          projets ANR lauréats, toutes années (null : aucun ou pas de données ANR)
  nb_laureats_anr_avec_composantes  idem, avec les établissements composantes (scanR)
  composantes_scanr        ROR des établissements composantes (super-organisation scanR : PSL -> ENS,
                           EPHE...) ; [] sinon. Hors bibliométrie, les établissements français suivent
                           scanR, jamais la lignée OpenAlex
  nb_laureats_prix         lauréats de prix, toutes années (null : aucun ou pas de données prix)
  pays_compare             pays retenu pour la comparaison internationale (bibliométrie)
  pays_compare_erc         pays retenu pour la comparaison internationale ERC (erc_meta)
  tutelles                 ROR des tutelles (lignée OpenAlex corrigée)
  nb_structures_rattachees structures dont les articles comptent pour l'entité
  alias                    termes de recherche : alias du fichier, sigle et noms du
                           référentiel, sigles et noms alternatifs OpenAlex, sigle
                           calculé (« Centre National de la Recherche Scientifique » -> CNRS)
  recherche                nom + ROR + alias + ville, en minuscules et sans accents
                           (filtre « contient » côté front, sans traitement)
  selecteur                proposé dans le sélecteur principal
  ordre_selecteur          ordre d'affichage quand la recherche est vide (France = -1)

Sélecteur = (périmètre du référentiel) ∩ (établissements français de l'étape 6)
            + lignes du fichier de corrections sans « exclure »
            - lignes du fichier avec exclure = 1
"""

import io
import re
import unicodedata
from pathlib import Path

import duckdb
import pandas as pd

from .common import pays_list_sql
from .config import (NOMENCLATURE_DISCIPLINAIRE, DASHBOARD_ETABS_PATH, DASHBOARD_ORDRE_SELECTEUR, DATA_DIR,
                     ANR_DIR, ERC_DIR, GROUPES_ETABLISSEMENTS, PAYS_FR, PRIX_DIR, REFERENTIEL_DIR,
                     REFERENTIEL_SOURCE)
from .referentiel import charger_referentiel, groupe_etablissement

_MOTS_VIDES = {"de", "du", "des", "la", "le", "les", "l", "d", "et", "en", "pour", "sur", "aux", "au",
               "a", "à", "of", "the", "and", "for", "in", "at", "y", "del", "der", "und", "für"}


def sigle(nom: str):
    """Sigle calculé à partir des initiales des mots significatifs :
    'Centre National de la Recherche Scientifique' -> 'CNRS'. None si < 2 lettres."""
    mots = [m for m in re.split(r"[\s\-'’,()/]+", str(nom or "")) if m]
    init = "".join(m[0] for m in mots if m.lower() not in _MOTS_VIDES and m[0].isalpha())
    return init.upper() if len(init) >= 2 else None


def normaliser(texte: str) -> str:
    """Minuscules, sans accents, apostrophes remplacées par des espaces."""
    t = unicodedata.normalize("NFD", str(texte or ""))
    t = "".join(c for c in t if unicodedata.category(c) != "Mn")
    return re.sub(r"[’'`]", " ", t).lower()


def load_etab_selection(path: str = DASHBOARD_ETABS_PATH) -> pd.DataFrame:
    """Lit le fichier de corrections du sélecteur (colonnes ror, nom, alias, exclure).

    Format : CSV, séparateur « ; » ou « , », lignes commençant par # ignorées.
      ror    obligatoire : ROR court (02feahw73) ou URL (https://ror.org/02feahw73)
      nom    facultatif : nom affiché (sinon le nom OpenAlex)
      alias  facultatif : termes de recherche supplémentaires, séparés par |
      exclure facultatif : 1 (ou oui) = retirer l'établissement du sélecteur
      groupe facultatif : groupe de comparaison imposé (code de config.GROUPES_ETABLISSEMENTS)
    Les autres colonnes sont ignorées. L'ordre des lignes sert si
    DASHBOARD_ORDRE_SELECTEUR = "fichier".
    """
    p = Path(path)
    lignes = [l for l in p.read_text(encoding="utf-8-sig").splitlines()
              if l.strip() and not l.lstrip().startswith("#")]
    if not lignes:
        return pd.DataFrame(columns=["ror", "nom", "alias", "exclure", "groupe"])
    sep = ";" if lignes[0].count(";") >= lignes[0].count(",") else ","
    df = pd.read_csv(io.StringIO("\n".join(lignes)), sep=sep, dtype=str, keep_default_na=False)
    df.columns = [c.strip().lower() for c in df.columns]
    if "ror" not in df.columns:
        raise ValueError(f"{p} : colonne « ror » absente (colonnes lues : {list(df.columns)})")
    for c in ("nom", "alias", "exclure", "groupe"):
        if c not in df.columns:
            df[c] = ""
    df["ror"] = df["ror"].str.strip().str.rstrip("/").str.split("/").str[-1]
    df = df[df["ror"] != ""].drop_duplicates("ror")
    df = df[["ror", "nom", "alias", "exclure", "groupe"]].map(lambda v: str(v).strip())
    inconnus = sorted(set(df["groupe"]) - set(GROUPES_ETABLISSEMENTS) - {""})
    if inconnus:
        raise ValueError(f"{p} : groupe(s) inconnu(s) {inconnus} (attendu : {list(GROUPES_ETABLISSEMENTS)})")
    df["exclure"] = df["exclure"].str.lower().isin(["1", "oui", "true", "vrai", "x"])
    return df


def write_etab_selection(path: str = DASHBOARD_ETABS_PATH, nomenclature: str = NOMENCLATURE_DISCIPLINAIRE,
                         data_dir: str = DATA_DIR, min_articles: int = 0,
                         overwrite: bool = False) -> str:
    """Écrit un fichier de corrections de départ avec TOUS les établissements français
    de l'étape 6 (du plus gros au plus petit), colonne exclure vide. Utile sans
    référentiel, ou pour passer en revue le sélecteur ; les lignes sans modification
    peuvent être supprimées. Colonnes : ror ; nom ; alias ; exclure ;
    nb_articles, type_openalex, nom_openalex (pour information, ignorées à la lecture)."""
    p = Path(path)
    if p.exists() and not overwrite:
        raise FileExistsError(f"{p} existe déjà (overwrite=True pour l'écraser)")
    f_ent = Path(data_dir) / "indicateurs" / f"{nomenclature}_entites.parquet"
    df = duckdb.sql(f"""
        SELECT entite_id AS ror, '' AS nom, '' AS alias, '' AS exclure, nb_articles, type_openalex,
               nom AS nom_openalex
        FROM read_parquet('{f_ent}')
        WHERE entite_type = 'etablissement' AND pays_code IN ({pays_list_sql(PAYS_FR)}) AND nb_articles >= {int(min_articles)}
        ORDER BY nb_articles DESC
    """).df()
    p.parent.mkdir(parents=True, exist_ok=True)
    entete = ("# Corrections du sélecteur du dashboard (une ligne = un établissement).\n"
              "# nom : nom affiché (vide = nom du référentiel, sinon OpenAlex) ;\n"
              "# alias : termes de recherche séparés par | ; exclure : 1 = retirer du sélecteur.\n"
              "# Une ligne sans exclure ajoute l'établissement au sélecteur.\n"
              "# nb_articles, type_openalex, nom_openalex : pour information, ignorés à la lecture.\n")
    p.write_text(entete + df.to_csv(sep=";", index=False), encoding="utf-8")
    print(f"{p} : {len(df):,} établissements")
    return str(p)


def _alias_openalex(data_dir: Path) -> dict:
    """{ror: (sigles, noms alternatifs)} lus dans institutions.parquet (étape 2)."""
    f = data_dir / "institutions.parquet"
    if not f.exists():
        return {}
    con = duckdb.connect()
    cols = {r[0] for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{f}')").fetchall()}
    if "display_name_acronyms" not in cols:
        con.close()
        return {}
    alt = "display_name_alternatives" if "display_name_alternatives" in cols else "[]::VARCHAR[]"
    res = {r[0]: (list(r[1] or []), list(r[2] or [])) for r in con.execute(f"""
        SELECT ror, display_name_acronyms, {alt} FROM read_parquet('{f}')
        WHERE ror IS NOT NULL AND ror <> ''""").fetchall()}
    con.close()
    return res


def construire_entites(nomenclature: str = NOMENCLATURE_DISCIPLINAIRE, data_dir: str = DATA_DIR,
                       etabs_path: str = DASHBOARD_ETABS_PATH,
                       referentiel_source: str = REFERENTIEL_SOURCE,
                       referentiel_dir: str = REFERENTIEL_DIR,
                       ordre: str = DASHBOARD_ORDRE_SELECTEUR, erc_dir: str = ERC_DIR,
                       prix_dir: str = PRIX_DIR, anr_dir: str = ANR_DIR,
                       verbose: bool = True) -> pd.DataFrame:
    """Registre complet des entités (voir l'en-tête du module).
    etabs_path         : fichier de corrections (None ou absent : pas de corrections)
    referentiel_source : "paysage" ou "scanr" (None : pas de référentiel)
    ordre              : "taille" ou "fichier" (ordre du sélecteur quand la recherche est vide)
    erc_dir            : sorties de erc.compute_erc() (None ou absentes : pas de données ERC)
    prix_dir           : sorties de prix.compute_prix() (None ou absentes : pas de données prix)
    anr_dir            : sorties de anr.compute_anr() (None ou absentes : pas de données ANR)"""
    data_dir = Path(data_dir)
    f_ent = data_dir / "indicateurs" / f"{nomenclature}_entites.parquet"
    if not f_ent.exists():
        raise FileNotFoundError(f"{f_ent} absent : lancer compute_indicators()")
    ent = duckdb.sql(f"SELECT * FROM read_parquet('{f_ent}')").df()
    ent["nom_openalex"] = ent["nom"]
    rors_biblio = set(ent["entite_id"])

    # --- Bourses ERC : taille, et établissements sans entité bibliométrique ------------
    f_erc = Path(erc_dir) / "erc_entites.parquet" if erc_dir else None
    ent["nb_candidatures_erc"] = pd.NA
    pays_erc = set()
    if f_erc is not None and f_erc.exists():
        erc = duckdb.sql(f"SELECT * FROM read_parquet('{f_erc}')").df()
        f_meta = Path(erc_dir) / "erc_meta.json"
        if f_meta.exists():
            import json
            pays_erc = set(json.loads(f_meta.read_text(encoding="utf-8")).get("pays_compares") or [])
        taille = dict(zip(erc["entite_id"], erc["nb_candidatures"]))
        ent["nb_candidatures_erc"] = ent["entite_id"].map(taille)
        ajout = erc[~erc["entite_id"].isin(set(ent["entite_id"]))]
        if len(ajout):
            ajout = pd.DataFrame({
                "entite_id": ajout["entite_id"], "entite_type": ajout["entite_type"], "nom": ajout["nom"],
                "pays_code": ajout["pays_code"], "type_openalex": None, "nb_articles": 0,
                "pays_compare": False, "tutelles": [[] for _ in range(len(ajout))],
                "nb_structures_rattachees": 0, "nom_openalex": None,
                "nb_candidatures_erc": ajout["nb_candidatures"]})
            ent = pd.concat([ent, ajout], ignore_index=True)
            if verbose:
                print(f"ERC : {len(ajout):,} entités sans données bibliométriques ajoutées "
                      f"(dont {int(ajout['pays_code'].isin(PAYS_FR).sum())} établissements français)")
    ent["nb_candidatures_erc"] = ent["nb_candidatures_erc"].astype("Int64")
    # entité présente seulement par des lauréats arrivés d'ailleurs : aucune candidature -> null
    ent.loc[ent["nb_candidatures_erc"] == 0, "nb_candidatures_erc"] = pd.NA
    ent["pays_compare_erc"] = (ent["entite_type"] == "pays") & ent["entite_id"].isin(pays_erc)

    # --- Startups : établissements absents des données bibliométriques et ERC --------
    f_startups = data_dir / "innovation" / "startups_entites.parquet"
    f_effectifs_startups = data_dir / "innovation" / "startups.parquet"
    if f_effectifs_startups.exists() and f_startups.exists():
        startups = duckdb.sql(f"SELECT entite_id, nom FROM read_parquet('{f_startups}')").df()
        if startups["entite_id"].isna().any() or startups["entite_id"].duplicated().any():
            raise ValueError(f"{f_startups} : identifiants d'entités absents ou en double")
        ajout = startups[~startups["entite_id"].isin(set(ent["entite_id"]))]
        if len(ajout):
            ajout = pd.DataFrame({
                "entite_id": ajout["entite_id"], "entite_type": "etablissement", "nom": ajout["nom"],
                "pays_code": None, "type_openalex": None, "nb_articles": 0,
                "pays_compare": False, "tutelles": [[] for _ in range(len(ajout))],
                "nb_structures_rattachees": 0, "nom_openalex": None,
                "nb_candidatures_erc": pd.NA, "pays_compare_erc": False,
            })
            ent = pd.concat([ent, ajout], ignore_index=True)
        france = duckdb.sql(f"SELECT 1 FROM read_parquet('{f_effectifs_startups}') "
                            "WHERE entite_type = 'pays' AND entite_id = 'FR' LIMIT 1").fetchone()
        if france and "FR" not in set(ent["entite_id"]):
            ent = pd.concat([ent, pd.DataFrame([{
                "entite_id": "FR", "entite_type": "pays", "nom": "France",
                "pays_code": "FR", "type_openalex": None, "nb_articles": 0,
                "pays_compare": False, "tutelles": [], "nb_structures_rattachees": 0,
                "nom_openalex": None, "nb_candidatures_erc": pd.NA, "pays_compare_erc": False,
            }])], ignore_index=True)
    ent["nb_candidatures_erc"] = ent["nb_candidatures_erc"].astype("Int64")

    # --- Brevets : établissements absents des données bibliométriques et ERC ---------
    f_brevets = data_dir / "innovation" / "brevets" / "indicateurs" / "brevets_science.parquet"
    if f_brevets.exists():
        brevets = duckdb.sql(f"""
            SELECT DISTINCT entite_id,
                   CASE WHEN entite_type = 'etablissement_avec_composantes' THEN 'etablissement'
                        ELSE entite_type END AS entite_type
            FROM read_parquet('{f_brevets}')
            WHERE cpc_code IS NULL
        """).df()
        if brevets["entite_id"].isna().any():
            raise ValueError(f"{f_brevets} : identifiant d'entité absent")
        nouveaux = brevets[~brevets["entite_id"].isin(set(ent["entite_id"]))]
        if len(nouveaux):
            noms_openalex, pays_openalex, types_openalex = {}, {}, {}
            institutions = data_dir / "institutions.parquet"
            if institutions.exists():
                with duckdb.connect() as con:
                    colonnes = {row[0] for row in con.execute(
                        f"DESCRIBE SELECT * FROM read_parquet('{institutions}')").fetchall()}
                    if "ror" in colonnes:
                        nom = "display_name" if "display_name" in colonnes else "NULL::VARCHAR"
                        pays = "country_code" if "country_code" in colonnes else "NULL::VARCHAR"
                        typ = "type" if "type" in colonnes else "NULL::VARCHAR"
                        rows = con.execute(
                            f"SELECT ror, {nom}, {pays}, {typ} FROM read_parquet('{institutions}') "
                            "WHERE ror IS NOT NULL").fetchall()
                        noms_openalex = {row[0]: row[1] for row in rows}
                        pays_openalex = {row[0]: row[2] for row in rows}
                        types_openalex = {row[0]: row[3] for row in rows}
            ajouts = []
            for row in nouveaux.itertuples(index=False):
                if row.entite_type == "pays" and row.entite_id == "FR":
                    ajouts.append({
                        "entite_id": "FR", "entite_type": "pays", "nom": "France",
                        "pays_code": "FR", "type_openalex": None, "nb_articles": 0,
                        "pays_compare": False, "tutelles": [], "nb_structures_rattachees": 0,
                        "nom_openalex": None, "nb_candidatures_erc": pd.NA, "pays_compare_erc": False,
                    })
                elif row.entite_type == "etablissement":
                    ajouts.append({
                        "entite_id": row.entite_id, "entite_type": "etablissement",
                        "nom": noms_openalex.get(row.entite_id) or row.entite_id,
                        "pays_code": pays_openalex.get(row.entite_id),
                        "type_openalex": types_openalex.get(row.entite_id), "nb_articles": 0,
                        "pays_compare": False, "tutelles": [], "nb_structures_rattachees": 0,
                        "nom_openalex": noms_openalex.get(row.entite_id),
                        "nb_candidatures_erc": pd.NA, "pays_compare_erc": False,
                    })
            if ajouts:
                ent = pd.concat([ent, pd.DataFrame(ajouts)], ignore_index=True)
    ent["nb_candidatures_erc"] = ent["nb_candidatures_erc"].astype("Int64")

    # --- Projets ANR : taille, et établissements sans entité bibliométrique -----------
    f_anr = Path(anr_dir) / "anr_entites.parquet" if anr_dir else None
    ent["nb_laureats_anr"] = pd.NA
    if f_anr is not None and f_anr.exists():
        anr = duckdb.sql(f"SELECT * FROM read_parquet('{f_anr}')").df()
        ent["nb_laureats_anr"] = ent["entite_id"].map(dict(zip(anr["entite_id"], anr["nb_laureats"])))
        if "nb_laureats_avec_composantes" in anr.columns:
            ent["nb_laureats_anr_avec_composantes"] = ent["entite_id"].map(
                dict(zip(anr["entite_id"], anr["nb_laureats_avec_composantes"])))
        ajout = anr[~anr["entite_id"].isin(set(ent["entite_id"]))]
        if len(ajout):
            ajout = pd.DataFrame({
                "entite_id": ajout["entite_id"], "entite_type": ajout["entite_type"], "nom": ajout["nom"],
                "pays_code": ajout["pays_code"], "type_openalex": None, "nb_articles": 0,
                "pays_compare": False, "tutelles": [[] for _ in range(len(ajout))],
                "nb_structures_rattachees": 0, "nom_openalex": None,
                "nb_candidatures_erc": pd.NA, "pays_compare_erc": False,
                "nb_laureats_anr": ajout["nb_laureats"]})
            if "nb_laureats_avec_composantes" in anr.columns:
                ajout["nb_laureats_anr_avec_composantes"] = anr.loc[ajout.index, "nb_laureats_avec_composantes"].values
            ent = pd.concat([ent, ajout], ignore_index=True)
            if verbose:
                print(f"ANR : {len(ajout):,} entités sans données bibliométriques ajoutées "
                      f"(dont {int(ajout['pays_code'].isin(PAYS_FR).sum())} établissements français)")
    ent["nb_candidatures_erc"] = ent["nb_candidatures_erc"].astype("Int64")
    ent["nb_laureats_anr"] = ent["nb_laureats_anr"].astype("Int64")
    if "nb_laureats_anr_avec_composantes" not in ent.columns:
        ent["nb_laureats_anr_avec_composantes"] = pd.NA
    ent["nb_laureats_anr_avec_composantes"] = ent["nb_laureats_anr_avec_composantes"].astype("Int64")

    # --- Établissements composantes (super-organisations de scanR, relation Paysage
    # « Établissement-composante ») : vue « avec composantes » des onglets hors bibliométrie
    # (lignes entite_type = etablissement_avec_composantes des tables ANR, ERC, prix, innovation)
    try:
        from .affiliations import composantes_ror
        comp = composantes_ror(referentiel_dir)
        comp = comp[comp["ror"] != comp["entite_id"]].groupby("entite_id")["ror"].agg(lambda v: sorted(set(v)))
    except FileNotFoundError:
        comp = pd.Series(dtype=object)
    ent["composantes_scanr"] = [list(comp.get(i, [])) if e == "etablissement" else []
                                for i, e in zip(ent["entite_id"], ent["entite_type"])]

    # --- Prix : taille (les établissements présents seulement dans les prix, souvent des
    # laboratoires cités comme affiliation, ne sont pas ajoutés au registre) -----------
    f_prix = Path(prix_dir) / "prix_entites.parquet" if prix_dir else None
    ent["nb_laureats_prix"] = pd.NA
    if f_prix is not None and f_prix.exists():
        prix = duckdb.sql(f"SELECT entite_id, nb_laureats FROM read_parquet('{f_prix}')").df()
        ent["nb_laureats_prix"] = ent["entite_id"].map(dict(zip(prix["entite_id"], prix["nb_laureats"])))
    ent["nb_laureats_prix"] = ent["nb_laureats_prix"].astype("Int64")
    etab = ent["entite_type"] == "etablissement"
    # OpenAlex code l'outre-mer à part (RE, GF, GP, MQ, NC, PF...) : ces établissements sont
    # français (périmètre Paysage, sélecteur, comparaisons filtrées sur pays_code = "FR")
    ent.loc[etab & ent["pays_code"].isin(PAYS_FR), "pays_code"] = "FR"
    fr = etab & (ent["pays_code"] == "FR")

    # --- Référentiel (Paysage ou scanR), joint sur le ROR -----------------------------
    ref = charger_referentiel(referentiel_source, referentiel_dir) if referentiel_source else None
    if ref is None and referentiel_source and verbose:
        print(f"Référentiel {referentiel_source} absent de {referentiel_dir} : lancer build_referentiel() "
              f"(noms OpenAlex, pas de périmètre)")
    cols_ref = ["sigle", "categorie", "ville", "referentiel_id", "nom_officiel", "nom_en", "dans_perimetre",
                "categories"]
    if ref is not None:
        if "categories" not in ref.columns:      # référentiel construit avant l'ajout de la colonne
            ref["categories"] = None
        ref = ref.rename(columns={"ror": "entite_id", "nom": "nom_referentiel"})
        ent = ent.merge(ref[["entite_id", "nom_referentiel"] + cols_ref], on="entite_id", how="left")
        # nom affiché : nom d'usage du référentiel pour les établissements qui y sont
        ent["nom"] = ent["nom_referentiel"].where(ent["nom_referentiel"].notna() & etab, ent["nom"])
    else:
        for c in ["nom_referentiel"] + cols_ref:
            ent[c] = None
    ent["dans_perimetre"] = ent["dans_perimetre"].fillna(False).astype(bool)

    # --- Fichier de corrections --------------------------------------------------------
    sel = load_etab_selection(etabs_path) if etabs_path and Path(etabs_path).exists() else None
    if sel is not None:
        noms = {r.ror: r.nom for r in sel.itertuples() if r.nom}
        ent["nom"] = [noms.get(i, n) for i, n in zip(ent["entite_id"], ent["nom"])]

    # --- Groupe de comparaison (établissements français) ------------------------------
    impose = {r.ror: r.groupe for r in sel.itertuples() if r.groupe} if sel is not None else {}
    ent["groupe_etablissement"] = [
        impose.get(i) or groupe_etablissement(c, cs) if f else None
        for i, c, cs, f in zip(ent["entite_id"], ent["categorie"], ent["categories"], fr)]

    # --- Alias de recherche ------------------------------------------------------------
    # Ordre de priorité : alias du fichier, sigle et noms du référentiel, sigles et
    # noms alternatifs OpenAlex, sigle calculé ; sans doublon ni répétition du nom.
    oa = _alias_openalex(data_dir)
    cfg = ({r.ror: [a.strip() for a in r.alias.split("|") if a.strip()] for r in sel.itertuples()}
           if sel is not None else {})
    alias = []
    for r in ent.itertuples():
        if r.entite_type != "etablissement":
            alias.append([r.entite_id] if r.entite_type == "pays" else [])
            continue
        sig, alts = oa.get(r.entite_id, ([], []))
        cands = (cfg.get(r.entite_id, []) + [r.sigle, r.nom_officiel, r.nom_en, r.nom_openalex]
                 + sig + [sigle(r.nom)] + [a for a in alts if len(a) <= 80][:6])
        vus, garde = {str(r.nom).lower()}, []
        for a in cands:
            if isinstance(a, str) and a and a.lower() not in vus:
                vus.add(a.lower())
                garde.append(a)
        alias.append(garde)
    ent["alias"] = alias
    # recherche : nom, ROR, alias et ville, en minuscules sans accents
    ent["recherche"] = [normaliser(" ".join([str(n), str(i), *a, v if isinstance(v, str) else ""]))
                        for n, i, a, v in zip(ent["nom"], ent["entite_id"], ent["alias"], ent["ville"])]

    # --- Sélecteur ---------------------------------------------------------------------
    # Base : périmètre du référentiel s'il existe, sinon le fichier, sinon tous les
    # établissements français. Puis ajouts et exclusions du fichier.
    if ref is not None:
        dedans = fr & ent["dans_perimetre"]
    elif sel is not None:
        dedans = fr & ent["entite_id"].isin(set(sel["ror"]))
    else:
        dedans = fr.copy()
    if sel is not None:
        dedans |= fr & ent["entite_id"].isin(set(sel.loc[~sel["exclure"], "ror"]))
        dedans &= ~ent["entite_id"].isin(set(sel.loc[sel["exclure"], "ror"]))
    dedans &= ent["entite_id"].isin(rors_biblio)  # sélecteur commun inchangé
    if ordre == "fichier" and sel is not None:
        rang = {r: k for k, r in enumerate(sel["ror"])}
        cle = ent["entite_id"].map(rang).fillna(len(rang)) * 1e12 - ent["nb_articles"]
    else:
        cle = -ent["nb_articles"].astype(float)
    ent["ordre_selecteur"] = cle.where(dedans).rank(method="first") - 1
    ent.loc[ent["entite_id"] == "FR", "ordre_selecteur"] = -1        # France en tête
    ent["selecteur"] = ent["ordre_selecteur"].notna()
    ent["ordre_selecteur"] = ent["ordre_selecteur"].astype("Int64")

    if verbose:
        print(f"Entités : {len(ent):,} (dont {int(ent['selecteur'].sum()):,} dans le sélecteur)")
        if ref is not None:
            perim = ref[ref["dans_perimetre"]]
            absents = perim[~perim["entite_id"].isin(set(ent.loc[fr, "entite_id"]))]
            print(f"  périmètre {referentiel_source} : {len(perim):,} établissements, dont {len(absents):,} "
                  f"sans entité OpenAlex retenue (moins de ETAB_MIN_ARTICLES articles, ROR absent "
                  f"d'OpenAlex ou exclu)")
            if len(absents):
                print("  exemples : " + " ; ".join(absents["nom_referentiel"].head(8).astype(str)))
        if sel is not None:
            inconnus = sorted(set(sel["ror"]) - set(ent.loc[fr, "entite_id"]))
            if inconnus:
                print(f"  fichier de corrections : {len(inconnus)} ROR sans entité française retenue : "
                      f"{', '.join(inconnus[:20])}{' ...' if len(inconnus) > 20 else ''}")
        g = ent.loc[ent["selecteur"] & (ent["entite_type"] == "etablissement"), "groupe_etablissement"]
        print("  groupes (sélecteur) : " + " ; ".join(f"{k} {v}" for k, v in g.value_counts().items()))
    return ent.drop(columns=["nom_referentiel", "nom_officiel", "nom_en", "dans_perimetre", "categories"])
