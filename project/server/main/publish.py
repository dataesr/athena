"""
publish.py
==========
Étape 7 : publier les données pour l'application tableaux
(https://github.com/dataesr/tableaux), en fichiers puis, si on le souhaite,
dans sa base MongoDB.

Le contrat (noms et contenu de chaque collection) est décrit dans
CONTRAT_DONNEES.md. Résumé :

  entites                  une ligne par entité (monde, pays, établissement), commune
                           à tous les onglets ; clé entite_id (ROR court, code ISO, MONDE)
  biblio_disciplines       disciplines de la nomenclature et grands domaines
  biblio_effectifs         nombres d'articles par périmètre x entité x année x discipline
                           (l'entité MONDE donne les dénominateurs)
  biblio_copublications    articles cosignés par entité x partenaire x année x discipline
                           (seulement si config.PUBLIER_COPUBLICATIONS = True)
  biblio_revues_tete       revues de tête de chaque discipline
  biblio_seuils_top10      seuil de citations du top 10 % par discipline x année
  biblio_meta              un document : snapshot, paramètres, textes de méthode
  erc_effectifs            candidatures et lauréats ERC par entité x année d'appel x panel
                           x type de bourse (si erc.compute_erc() a été lancé)
  erc_meta                 un document : source, années, pays comparés, textes de méthode
  prix_effectifs           lauréats de prix par entité x année x prix (si prix.compute_prix()
                           a été lancé)
  prix_catalogue           un document par prix : libellés, catégories, porteurs, groupes
  prix_laureats            un document par lauréat : identité, prix, année, établissements
                           (+ discipline si prix_disciplines.compute_prix_disciplines() a été lancé)
  prix_effectifs_disciplines  lauréats par entité x année x prix x discipline (idem)
  prix_meta                un document : source, années, groupes de prix, textes de méthode
  viviers_effectifs        chercheurs actifs par entité x discipline (si viviers.compute_viviers()
                           a été lancé)
  viviers_chercheurs       un document par chercheur actif (si VIVIER_PUBLIER_CHERCHEURS)
  viviers_meta             un document : période, paramètres, contrôles, textes de méthode
  startups                 créations de startups par entité, année et secteurs
  startups_panels          créations de startups par panel ERC candidat (non additives)
  startups_meta            un document : sources, années, méthode et contrôles
  brevets_science          effectifs de familles et RSI par entité, année et CPC
  brevets_science_panels   mêmes mesures ventilées par panel ERC candidat (non additives)
  brevets_portee           familles par offices de protection
  brevets_technologies     spécialisation et dynamique par CPC
  brevets_technologies_panels spécialisation technologique par panel ERC candidat
  brevets_alignement       spécialisation scientifique et technologique par panel ERC
  brevets_publications     publications OpenAlex reliées aux brevets par DOI
  brevets_nouveaute        familles avec combinaison CPC inédite dans l'export
  brevets_inventeurs       pays des inventeurs et déposants par famille
  brevets_meta              un document : sources, méthode et contrôles

1. publish()          écrit <DATA_DIR>/publication/<nomenclature>/<collection>.jsonl.gz
                      (+ .parquet) et manifest.json. Aucune base nécessaire.
2. publish_mongo()    charge ces fichiers dans MongoDB, avec la convention de
                      tableaux : une collection <collection>_<horodatage> par
                      version, et la version ajoutée dans le document du tableau
                      (collection « boards », id = TABLEAUX_BOARD_ID). Les index
                      utiles aux routes du serveur sont créés.

Exemple :
    from project.server.main.publish import publish, publish_mongo
    res = publish()                    # fichiers
    publish_mongo()                    # base : MONGO_URI (variable d'environnement)
    publish_mongo(collections=["entites"])   # une seule collection
"""

import datetime as dt
import gzip
import json
import time
from pathlib import Path

import duckdb
import pandas as pd

from .common import DOMAINES_NOMS
from .config import (NOMENCLATURE_DISCIPLINAIRE, ANR_DIR, DASHBOARD_ETABS_PATH, DATA_DIR, ERC_DIR, MONGO_DB, MONGO_URI, PRIX_DIR,
                     PUBLIER_COPUBLICATIONS, REFERENTIEL_DIR, REFERENTIEL_SOURCE, SJR_PATH,
                     TABLEAUX_BOARD_ID, VIVIER_PUBLIER_CHERCHEURS, VIVIERS_DIR)
from .entites import construire_entites
from .disciplines import disciplines_path
from .startups import COLONNES_LISTES, empreinte_fichier

COLLECTIONS = [
    "entites",
    "biblio_disciplines",
    "biblio_effectifs",
    "biblio_copublications",
    "biblio_revues_tete",
    "biblio_seuils_top10",
    "biblio_meta",
    "erc_effectifs",
    "erc_meta",
    "anr_effectifs",
    "anr_projets",
    "anr_meta",
    "prix_effectifs",
    "prix_catalogue",
    "prix_laureats",
    "prix_meta",
    "prix_effectifs_disciplines",
    "viviers_effectifs",
    "viviers_chercheurs",
    "viviers_meta",
    "startups",
    "startups_panels",
    "startups_meta",
    "brevets_science",
    "brevets_science_panels",
    "brevets_portee",
    "brevets_technologies",
    "brevets_technologies_panels",
    "brevets_alignement",
    "brevets_publications",
    "brevets_nouveaute",
    "brevets_inventeurs",
    "brevets_meta",
]

# Index créés dans Mongo (champs dans l'ordre des filtres des routes)
INDEX = {
    "entites": [[("entite_id", 1)], [("selecteur", 1), ("ordre_selecteur", 1)], [("entite_type", 1)]],
    "biblio_disciplines": [[("nomenclature_disciplinaire", 1), ("discipline_code", 1)]],
    "biblio_effectifs": [
        [("entite_id", 1), ("perimetre", 1), ("nomenclature_disciplinaire", 1), ("annee_publication", 1), ("discipline_code", 1)],
        [("entite_type", 1), ("perimetre", 1), ("annee_publication", 1)],
    ],
    "biblio_copublications": [
        [("entite_id", 1), ("partenaire_type", 1), ("perimetre", 1), ("annee_publication", 1)],
        [("partenaire_id", 1)],
    ],
    "biblio_revues_tete": [[("nomenclature_disciplinaire", 1), ("discipline_code", 1), ("categorie", 1), ("rang", 1)]],
    "biblio_seuils_top10": [[("perimetre", 1), ("nomenclature_disciplinaire", 1), ("discipline_code", 1), ("annee_publication", 1)]],
    "biblio_meta": [],
    "erc_effectifs": [
        [("entite_id", 1), ("annee_appel", 1), ("discipline_code", 1), ("type_bourse", 1)],
        [("entite_type", 1), ("annee_appel", 1)],
    ],
    "erc_meta": [],
    "anr_effectifs": [
        [("entite_id", 1), ("annee_appel", 1), ("discipline_code", 1), ("instrument_code", 1)],
        [("entite_type", 1), ("annee_appel", 1)],
        [("instrument_code", 1), ("entite_type", 1)],
    ],
    "anr_projets": [
        [("entites", 1), ("groupe_instrument", 1), ("annee_appel", 1)],
        [("entites", 1), ("instrument_code", 1), ("annee_appel", 1)],
        [("projet_id", 1)],
    ],
    "anr_meta": [],
    "prix_effectifs": [[("entite_id", 1), ("annee", 1), ("prix_id", 1)], [("prix_id", 1), ("entite_type", 1), ("annee", 1)]],
    "prix_catalogue": [[("prix_id", 1)], [("groupes", 1)]],
    "prix_laureats": [[("entites", 1), ("prix_id", 1), ("annee", 1)], [("prix_id", 1), ("annee", 1)], [("laureat_id", 1)]],
    "prix_meta": [],
    "prix_effectifs_disciplines": [
        [("entite_id", 1), ("annee", 1), ("prix_id", 1), ("discipline_code", 1)],
        [("prix_id", 1), ("entite_type", 1), ("discipline_code", 1)],
    ],
    "viviers_effectifs": [[("entite_id", 1), ("discipline_code", 1)], [("entite_type", 1), ("discipline_code", 1)]],
    "viviers_chercheurs": [[("entites", 1), ("discipline_code", 1)], [("entites_avec_composantes", 1)],
                           [("chercheur_id", 1)], [("orcid", 1)]],
    "viviers_meta": [],
    "startups": [[("entite_id", 1), ("annee", 1)], [("entite_type", 1), ("annee", 1)]],
    "startups_panels": [
        [("entite_id", 1), ("annee", 1), ("discipline_code", 1)],
        [("entite_type", 1), ("annee", 1), ("discipline_code", 1)],
    ],
    "startups_meta": [],
    "brevets_science": [
        [("entite_id", 1), ("annee", 1), ("cpc_code", 1)],
        [("entite_type", 1), ("annee", 1)],
    ],
    "brevets_science_panels": [
        [("entite_id", 1), ("annee", 1), ("discipline_code", 1), ("cpc_code", 1)],
        [("entite_type", 1), ("annee", 1), ("discipline_code", 1)],
    ],
    "brevets_portee": [[("entite_id", 1), ("annee", 1), ("cpc_code", 1)]],
    "brevets_technologies": [[("entite_id", 1), ("annee", 1), ("cpc_code", 1)]],
    "brevets_technologies_panels": [
        [("entite_id", 1), ("annee", 1), ("discipline_code", 1)],
        [("entite_type", 1), ("annee", 1), ("discipline_code", 1)],
    ],
    "brevets_alignement": [
        [("entite_id", 1), ("annee", 1), ("discipline_code", 1)],
        [("entite_type", 1), ("annee", 1), ("discipline_code", 1)],
    ],
    "brevets_publications": [
        [("entite_id", 1), ("annee", 1), ("discipline_code", 1)],
        [("entite_type", 1), ("annee", 1), ("discipline_code", 1)],
    ],
    "brevets_nouveaute": [[("entite_id", 1), ("annee", 1)]],
    "brevets_inventeurs": [
        [("entite_id", 1), ("annee", 1), ("pays_inventeur", 1), ("pays_deposant", 1)],
    ],
    "brevets_meta": [],
}


def _json(p: Path) -> dict:
    return json.loads(p.read_text()) if p.exists() else {}


def methode_textes(p_ind: dict, p_top: dict, p_rt: dict) -> list:
    """Textes de la note méthodologique, tirés des paramètres réellement utilisés."""
    w = p_top.get("citation_window")
    first = (p_top.get("counts_years") or [None])[0]
    types = ", ".join(p_top.get("work_types") or []) or "tous types"
    multi = p_rt.get("revues_multidisciplinaires_retenues") or []
    return [
        f"Périmètre : documents OpenAlex de type « {types} » parus dans une revue, "
        f"publiés de {p_ind.get('annee_min')} à {p_ind.get('annee_max')} ; chaque article est classé "
        f"dans une seule discipline (topic principal OpenAlex -> panel ERC).",
        "Comptage entier : un article compte pour un pays s'il a au moins un auteur de ce pays "
        "(outre-mer compris pour la France), et pour un établissement si l'une de ses affiliations "
        "est cet établissement ou l'une de ses structures rattachées (lignée OpenAlex, ROR).",
        "Périmètre de référence : soit toutes les revues OpenAlex, soit les seules revues indexées "
        "dans SJR (proche du périmètre Scopus). Le choix modifie le poids et l'influence, pas le prestige.",
        (f"Influence : part de l'entité dans les {round(100 * (p_top.get('top_share') or .1))} % "
         f"d'articles les plus cités de chaque discipline et année. Citations reçues l'année de "
         f"publication et les {w} années suivantes"
         + (f" (années antérieures à {first} : citations cumulées)" if first else "")
         + " ; articles jamais cités exclus du top."
         if w is not None else
         "Influence : part dans le top 10 % des articles les plus cités (citations cumulées)."),
        "Top 10 % selon la méthode de Waltman et Schreiber (2013) : il contient exactement 10 % des "
        "articles de chaque discipline et année, compté en équivalent-articles (d'où des décimales) ; "
        "les articles à égalité au seuil de citations se partagent les places restantes au prorata "
        "(3 ex aequo pour 1 place : 1/3 chacun). Réf. : L. Waltman, M. Schreiber, « On the calculation "
        "of percentile-based bibliometric indicators », JASIST 64(2), 2013, p. 372-379.",
        "Années provisoires : la fenêtre de citation n'est pas encore close, l'influence peut évoluer.",
        (f"Prestige : part de l'entité dans les articles d'une discipline parus dans ses "
         f"{p_rt.get('nb_revues_tete', 10)} revues de tête (SJR le plus élevé parmi les revues dont au "
         f"moins {round(100 * (p_rt.get('min_share') or 0))} % des articles relèvent de la discipline, "
         f"hors revues de synthèse)"
         + (f", et, en option, dans les revues multidisciplinaires {', '.join(multi)}" if multi else "")
         + ". Un article ne compte que pour sa propre discipline."),
        "Agrégation : pour une période ou un ensemble de disciplines, les effectifs sont additionnés "
        "avant le calcul des parts (pas de moyenne de pourcentages).",
    ]


def meta_bibliometrie(nomenclature: str = NOMENCLATURE_DISCIPLINAIRE, data_dir: str = DATA_DIR) -> dict:
    """Document biblio_meta : snapshot, paramètres de chaque étape, textes de méthode."""
    data_dir = Path(data_dir)
    p_ind = _json(data_dir / "indicateurs" / f"{nomenclature}_params.json")
    perims = p_ind.get("perimetres") or []
    p_top = _json(data_dir / "top10" / f"{nomenclature}_{perims[0]}_params.json") if perims else {}
    p_rt = _json(data_dir / "revues_tete" / f"{nomenclature}_params.json")
    p_cop = _json(data_dir / "indicateurs" / f"{nomenclature}_copublications_params.json")
    man = _json(data_dir / "works_manifest.json")
    snapshot = {"source": man.get("source", "public"), "date": man.get("date")}
    y0, y1 = p_ind.get("annee_min"), p_ind.get("annee_max")
    W, last = p_top.get("citation_window"), (p_top.get("counts_years") or [None, None])[1]
    prov = [a for a in range(y0, y1 + 1) if W is not None and last and a + W >= last] if y0 else []
    calcul = dt.date.today().isoformat()
    return {
        "nomenclature_disciplinaire": nomenclature,
        "snapshot_openalex": snapshot,
        "date_calcul": calcul,
        "perimetres": perims,
        "annees": list(range(y0, y1 + 1)) if y0 else [],
        "annees_influence_provisoire": prov,
        "nb_revues_tete": p_rt.get("nb_revues_tete"),
        "revues_multidisciplinaires": p_rt.get("revues_multidisciplinaires_retenues") or [],
        "pays_compares": p_ind.get("pays_compares") or [],
        # pays dont biblio_effectifs contient les lignes : pays_compares + comparaison ERC
        "pays_effectifs": p_ind.get("pays_effectifs") or p_ind.get("pays_compares") or [],
        "parametres": {"top10": p_top, "revues_tete": p_rt, "effectifs": p_ind, "copublications": p_cop},
        "methode": methode_textes(p_ind, p_top, p_rt),
        "sources": (f"Sources : OpenAlex (snapshot {snapshot['source']} du {snapshot['date']}), "
                    f"SCImago Journal Rank ({Path(p_rt.get('sjr_path') or SJR_PATH).name}). "
                    f"Indicateurs calculés le {calcul}."),
    }


def _tables(nomenclature: str, data_dir: Path, etabs_path: str, verbose: bool,
            referentiel_source: str = REFERENTIEL_SOURCE, referentiel_dir: str = REFERENTIEL_DIR,
            erc_dir: str = ERC_DIR, prix_dir: str = PRIX_DIR,
            copublications: bool = PUBLIER_COPUBLICATIONS, viviers_dir: str = VIVIERS_DIR,
            chercheurs: bool = VIVIER_PUBLIER_CHERCHEURS, anr_dir: str = ANR_DIR) -> dict:
    """Chaque collection sous forme de DataFrame (ou de dict pour les collections *_meta)."""
    ind, rt, t10 = data_dir / "indicateurs", data_dir / "revues_tete", data_dir / "top10"
    sql = lambda q: duckdb.sql(q).df()
    meta = meta_bibliometrie(nomenclature, data_dir)
    tables = {"entites": construire_entites(nomenclature, data_dir, etabs_path, referentiel_source,
                                            referentiel_dir, erc_dir=erc_dir, prix_dir=prix_dir,
                                            anr_dir=anr_dir, verbose=verbose)}

    disc = sql(f"""SELECT DISTINCT '{nomenclature}' AS nomenclature_disciplinaire, discipline_code, discipline_nom, domaine_code
                   FROM read_parquet('{disciplines_path(nomenclature, data_dir)}')
                   WHERE discipline_code IS NOT NULL""")
    disc["domaine_nom"] = disc["domaine_code"].map(DOMAINES_NOMS).fillna(disc["domaine_code"])
    tables["biblio_disciplines"] = disc.sort_values("discipline_code", key=lambda s: s.map(_cle_code))

    tables["biblio_effectifs"] = sql(f"SELECT * FROM read_parquet('{ind}/{nomenclature}_effectifs.parquet')")
    f_cop = ind / f"{nomenclature}_copublications.parquet"
    if not copublications:
        if verbose:
            print("biblio_copublications non publiée (PUBLIER_COPUBLICATIONS = False)")
    elif f_cop.exists():
        tables["biblio_copublications"] = sql(f"SELECT * FROM read_parquet('{f_cop}')")
    elif verbose:
        print(f"{f_cop} absent : biblio_copublications non publiée (lancer compute_copublications())")
    tables["biblio_revues_tete"] = sql(f"""SELECT '{nomenclature}' AS nomenclature_disciplinaire, *
                                           FROM read_parquet('{rt}/{nomenclature}.parquet')""")
    seuils = []
    for perim in meta["perimetres"]:
        f = t10 / f"{nomenclature}_{perim}_seuils.parquet"
        if f.exists():
            seuils.append(sql(f"SELECT '{perim}' AS perimetre, '{nomenclature}' AS nomenclature_disciplinaire, * "
                              f"FROM read_parquet('{f}')"))
    if seuils:
        tables["biblio_seuils_top10"] = pd.concat(seuils, ignore_index=True)
    tables["biblio_meta"] = meta
    # Bourses ERC (facultatif : erc.compute_erc())
    erc = Path(erc_dir) if erc_dir else None
    if erc is not None and (erc / "erc_effectifs.parquet").exists():
        tables["erc_effectifs"] = sql(f"SELECT * FROM read_parquet('{erc}/erc_effectifs.parquet')")
        tables["erc_meta"] = _json(erc / "erc_meta.json")
        # L'intensité de candidature a besoin des articles de chaque pays comparé (ERC)
        manquants = sorted(set(tables["erc_meta"].get("pays_compares") or [])
                           - set(meta["pays_effectifs"]))
        if manquants:
            print(f"ATTENTION : pays de la comparaison ERC absents de biblio_effectifs : "
                  f"{', '.join(manquants)} -> relancer compute_indicators() après compute_erc()")
    elif verbose:
        print(f"{erc_dir}/erc_effectifs.parquet absent : erc_effectifs non publiée (lancer compute_erc())")
    # Projets ANR (facultatif : anr.compute_anr())
    anr = Path(anr_dir) if anr_dir else None
    if anr is not None and (anr / "anr_effectifs.parquet").exists():
        absents = [f for f in ("anr_projets.parquet", "anr_meta.json") if not (anr / f).exists()]
        if absents:
            raise FileNotFoundError(f"Sorties ANR incomplètes dans {anr} : {', '.join(absents)}")
        tables["anr_effectifs"] = sql(f"SELECT * FROM read_parquet('{anr}/anr_effectifs.parquet')")
        if "instrument_code" not in tables["anr_effectifs"].columns:
            raise ValueError("Anciennes sorties ANR (sans instrument_code) : relancer compute_anr()")
        # grain fin : sans le résumé ni les champs techniques du classement
        tables["anr_projets"] = sql(f"""SELECT projet_id, acronyme, titre, statut, annee_appel, appel_code,
                                             instrument_code, groupe_instrument, comite_code, budget_total,
                                             budget_finance, topic_id, discipline_code, domaine_code,
                                             nb_participations, nb_partenaires_entreprises, entites, partenaires
                                      FROM read_parquet('{anr}/anr_projets.parquet')""")
        tables["anr_meta"] = _json(anr / "anr_meta.json")
        ids = set(tables["anr_effectifs"]["entite_id"])
        manquants = ids - set(tables["entites"]["entite_id"])
        if manquants:
            raise ValueError(f"Entités ANR absentes du registre entites : {sorted(manquants)[:20]}")
    elif verbose:
        print(f"{anr_dir}/anr_effectifs.parquet absent : ANR non publiée (lancer compute_anr())")
    # Prix et distinctions (facultatif : prix.compute_prix())
    prix = Path(prix_dir) if prix_dir else None
    if prix is not None and (prix / "prix_effectifs.parquet").exists():
        for nom in ["prix_effectifs", "prix_catalogue", "prix_laureats"]:
            if (prix / f"{nom}.parquet").exists():
                tables[nom] = sql(f"SELECT * FROM read_parquet('{prix}/{nom}.parquet')")
        tables["prix_meta"] = _json(prix / "prix_meta.json")
        # Disciplines des lauréats (facultatif : prix_disciplines.compute_prix_disciplines())
        f_ld = prix / "prix_laureats_disciplines.parquet"
        if f_ld.exists():
            ld = sql(f"""SELECT laureat_id, discipline_code, domaine_code, disciplines, methode_discipline,
                                  nb_publications_discipline FROM read_parquet('{f_ld}')""")
            if "prix_laureats" in tables:
                avant = len(tables["prix_laureats"])
                tables["prix_laureats"] = tables["prix_laureats"].merge(ld, on="laureat_id", how="left")
                manquants = int(tables["prix_laureats"]["methode_discipline"].isna().sum())
                if manquants:
                    print(f"ATTENTION : {manquants:,} / {avant:,} lauréats sans discipline calculée -> "
                          f"relancer compute_prix_disciplines() après compute_prix()")
            if (prix / "prix_effectifs_disciplines.parquet").exists():
                tables["prix_effectifs_disciplines"] = sql(
                    f"SELECT * FROM read_parquet('{prix}/prix_effectifs_disciplines.parquet')")
            dm = _json(prix / "prix_disciplines_meta.json")
            if dm:
                tables["prix_meta"]["disciplines"] = {k: v for k, v in dm.items() if k != "methode"}
                tables["prix_meta"]["methode"] = list(tables["prix_meta"].get("methode") or []) + dm["methode"]
        elif verbose:
            print(f"{f_ld} absent : prix sans discipline (lancer compute_prix_disciplines())")
    elif verbose:
        print(f"{prix_dir}/prix_effectifs.parquet absent : prix non publiés (lancer compute_prix())")
    # Viviers de chercheurs (facultatif : viviers.compute_viviers())
    viv = Path(viviers_dir) if viviers_dir else None
    if viv is not None and (viv / "viviers_effectifs.parquet").exists():
        tables["viviers_effectifs"] = sql(f"SELECT * FROM read_parquet('{viv}/viviers_effectifs.parquet')")
        if chercheurs and (viv / "viviers_chercheurs.parquet").exists():
            tables["viviers_chercheurs"] = sql(f"SELECT * FROM read_parquet('{viv}/viviers_chercheurs.parquet')")
        tables["viviers_meta"] = _json(viv / "viviers_meta.json")
    elif verbose:
        print(f"{viviers_dir}/viviers_effectifs.parquet absent : viviers non publiés (lancer compute_viviers())")
    innovation = data_dir / "innovation"
    f_innovation = innovation / "startups.parquet"
    if f_innovation.exists():
        attendus = [
            f_innovation,
            innovation / "startups_entites.parquet",
            innovation / "startups_meta.json",
        ]
        absents = [path for path in attendus if not path.exists()]
        if absents:
            raise FileNotFoundError("Sorties startups incomplètes : " + ", ".join(str(path) for path in absents))
        effectifs = sql(f"SELECT * FROM read_parquet('{f_innovation}')")
        startups_meta = _json(innovation / "startups_meta.json")
        if "indicateur_id" in effectifs or "indicateur_id" in startups_meta:
            raise ValueError("Anciennes sorties startups : relancer compute_startups() avant publication")
        if not startups_meta.get("bpi"):
            raise ValueError("Sorties startups sans BPI : relancer compute_startups() avant publication")
        if startups_meta.get("empreinte_effectifs_sha256") != empreinte_fichier(f_innovation):
            raise ValueError("Sorties startups incohérentes : relancer compute_startups() avant publication")
        if not startups_meta["bpi"].get("infos_entreprises") or not set(
            [*COLONNES_LISTES, "statut_infos_bpi"]
        ).issubset(effectifs.columns):
            raise ValueError("Sorties startups sans infos entreprises : relancer compute_startups() avant publication")
        ids = set(effectifs["entite_id"])
        manquants = ids - set(tables["entites"]["entite_id"])
        if manquants:
            raise ValueError(f"Entités startups absentes du registre entites : {sorted(manquants)}")
        tables["startups"] = effectifs
        tables["startups_meta"] = startups_meta
        f_panels = innovation / "startups_panels.parquet"
        if f_panels.exists():
            startups_panels = sql(f"SELECT * FROM read_parquet('{f_panels}')")
            colonnes = {
                "entite_type", "entite_id", "annee", "discipline_code", "nb_startups", "unite", "statut",
            }
            if set(startups_panels.columns) != colonnes:
                raise ValueError(f"Schéma startups_panels inattendu : colonnes absentes "
                                 f"{sorted(colonnes - set(startups_panels.columns))}, supplémentaires "
                                 f"{sorted(set(startups_panels.columns) - colonnes)}")
            if startups_meta.get("empreinte_panels_sha256") != empreinte_fichier(f_panels):
                raise ValueError("Sorties startups_panels incohérentes : relancer compute_startups()")
            ids_panels = set(startups_panels["entite_id"])
            manquants = ids_panels - set(tables["entites"]["entite_id"])
            if manquants:
                raise ValueError(f"Entités startups_panels absentes du registre entites : {sorted(manquants)}")
            tables["startups_panels"] = startups_panels
        elif verbose:
            print(f"{f_panels} absent : ventilation ERC des startups non publiée")
    elif (innovation / "startups_effectifs.parquet").exists():
        raise ValueError("Anciennes sorties startups : relancer compute_startups() avant publication")
    elif verbose:
        print(f"{f_innovation} absent : volet Innovation non publié (lancer startups())")
    # Brevets scanR : seules les tables agrégées entrent dans le manifeste.
    brevets = data_dir / "innovation" / "brevets" / "indicateurs"
    noms_brevets = {
        "brevets_science": [
            "entite_id", "entite_type", "annee", "cpc_code", "panels_erc_candidats", "nb_familles",
            "nb_familles_avec_science", "nb_dois", "perimetre", "taux_science",
            "intensite_npr", "rsi", "nb_familles_reference",
            "nb_familles_avec_science_reference", "statut",
        ],
    }
    noms_brevets_complementaires = {
        "brevets_science_panels": [
            "entite_id", "entite_type", "annee", "cpc_code", "discipline_code", "nb_familles",
            "nb_familles_avec_science", "nb_dois", "perimetre", "taux_science", "intensite_npr",
            "rsi", "nb_familles_reference", "nb_familles_avec_science_reference", "statut",
        ],
        "brevets_portee": [
            "entite_id", "entite_type", "annee", "cpc_code", "panels_erc_candidats",
            "nb_familles", "nb_familles_multi_offices", "part_familles_multi_offices",
        ],
        "brevets_technologies": [
            "entite_id", "entite_type", "annee", "cpc_code", "panels_erc_candidats", "nb_familles",
            "nb_familles_source_cpc", "nb_familles_france_cpc", "nb_familles_source",
            "nb_familles_france", "nb_familles_entite", "part_portefeuille", "part_france",
            "part_source_scanr", "rta_france", "rta_source_scanr", "croissance_source_5ans",
            "croissance_france_5ans",
        ],
        "brevets_technologies_panels": [
            "entite_id", "entite_type", "annee", "discipline_code", "nb_familles_panel",
            "nb_familles_france_panel", "nb_familles_source_panel", "nb_familles_classees",
            "nb_familles_france_classees", "nb_familles_source_classees", "rta_source_scanr",
            "rta_france",
        ],
        "brevets_alignement": [
            "entite_id", "entite_type", "annee", "discipline_code", "nb_publications",
            "nb_publications_entite", "nb_publications_france_panel", "nb_publications_france",
            "nb_familles_brevets", "nb_familles_brevets_entite", "specialisation_technologique",
            "specialisation_scientifique",
        ],
        "brevets_publications": [
            "entite_type", "entite_id", "annee", "discipline_code", "nb_publications",
            "nb_publications_avec_brevet", "nb_familles_avec_lien_bibliographique",
            "part_publications_avec_brevet",
        ],
        "brevets_nouveaute": [
            "entite_id", "entite_type", "annee", "panels_erc_candidats",
            "nb_familles_avec_combinaison_cpc", "nb_familles_combinaison_inedite",
            "part_familles_combinaison_inedite",
        ],
        "brevets_inventeurs": [
            "entite_id", "entite_type", "annee", "pays_inventeur", "pays_deposant",
            "panels_erc_candidats", "nb_familles",
        ],
    }
    if (brevets / "brevets_science.parquet").exists():
        attendus = [brevets / f"{nom}.parquet" for nom in noms_brevets]
        attendus.append(brevets / "brevets_meta.json")
        absents = [path for path in attendus if not path.is_file()]
        if absents:
            raise FileNotFoundError("Sorties brevets incomplètes : " + ", ".join(map(str, absents)))
        for nom, colonnes in noms_brevets.items():
            path = brevets / f"{nom}.parquet"
            schema = {row[0] for row in duckdb.sql(f"DESCRIBE SELECT * FROM read_parquet('{path}')").fetchall()}
            if schema != set(colonnes):
                raise ValueError(f"Schéma {nom} inattendu : colonnes absentes "
                                 f"{sorted(set(colonnes) - schema)}, supplémentaires {sorted(schema - set(colonnes))}")
            tables[nom] = sql(f"SELECT {', '.join(colonnes)} FROM read_parquet('{path}')")
            if tables[nom][["entite_id", "entite_type"]].isna().any().any():
                raise ValueError(f"{nom} contient des identifiants d'entité absents")
        for nom, colonnes in noms_brevets_complementaires.items():
            path = brevets / f"{nom}.parquet"
            if not path.is_file():
                if verbose:
                    print(f"{path} absent : {nom} non publié (relancer compute_brevets())")
                continue
            schema = {row[0] for row in duckdb.sql(f"DESCRIBE SELECT * FROM read_parquet('{path}')").fetchall()}
            if schema != set(colonnes):
                raise ValueError(f"Schéma {nom} inattendu : colonnes absentes "
                                 f"{sorted(set(colonnes) - schema)}, supplémentaires {sorted(schema - set(colonnes))}")
            tables[nom] = sql(f"SELECT {', '.join(colonnes)} FROM read_parquet('{path}')")
            if tables[nom][["entite_id", "entite_type"]].isna().any().any():
                raise ValueError(f"{nom} contient des identifiants d'entité absents")
        meta_brevets = _json(brevets / "brevets_meta.json")
        if set(meta_brevets) != {"source_scanr", "controles", "methode"}:
            raise ValueError("Métadonnées brevets absentes ou de schéma inattendu")
        tables["brevets_meta"] = meta_brevets
        ids = set(tables["brevets_science"]["entite_id"].dropna())
        manquants = ids - set(tables["entites"]["entite_id"])
        if manquants:
            raise ValueError(f"Entités brevets absentes du registre entites : {sorted(manquants)}")
    elif ((brevets / "brevets_meta.json").exists()
          or any((brevets / f"{nom}.parquet").exists() for nom in noms_brevets)):
        raise ValueError("Sorties brevets sans brevets_science.parquet : relancer compute_brevets()")
    elif verbose:
        print(f"{brevets}/brevets_science.parquet absent : brevets non publiés (lancer compute_brevets())")
    return tables


def _cle_code(code: str):
    """Tri naturel des codes : LS1, LS2, ..., LS9, PE1, ..., PE10, PE11, SH1..."""
    import re
    m = re.match(r"([A-Za-z]*)(\d*)(.*)", str(code))
    return (m.group(1), int(m.group(2)) if m.group(2) else 0, m.group(3))


def publish(nomenclature: str = NOMENCLATURE_DISCIPLINAIRE, data_dir: str = DATA_DIR,
            etabs_path: str = DASHBOARD_ETABS_PATH, out_dir: str = None,
            parquet: bool = True, referentiel_source: str = REFERENTIEL_SOURCE,
            referentiel_dir: str = REFERENTIEL_DIR, erc_dir: str = ERC_DIR, prix_dir: str = PRIX_DIR,
            copublications: bool = PUBLIER_COPUBLICATIONS, viviers_dir: str = VIVIERS_DIR,
            verbose: bool = True) -> dict:
    """Écrit chaque collection dans <out_dir> (défaut <data_dir>/publication/<nomenclature>) :
    <collection>.jsonl.gz (un document JSON par ligne, prêt pour Mongo) et, si parquet=True,
    <collection>.parquet ; plus manifest.json (liste, nombre de lignes, colonnes).
    copublications : publier biblio_copublications (défaut : config.PUBLIER_COPUBLICATIONS).
    Renvoie le manifeste."""
    data_dir = Path(data_dir)
    out = Path(out_dir) if out_dir else data_dir / "publication" / nomenclature
    out.mkdir(parents=True, exist_ok=True)
    tables = _tables(nomenclature, data_dir, etabs_path, verbose, referentiel_source, referentiel_dir, erc_dir,
                     prix_dir, copublications, viviers_dir)
    manifeste = {"nomenclature_disciplinaire": nomenclature, "genere_le": dt.datetime.now().isoformat(timespec="seconds"),
                 "snapshot_openalex": tables["biblio_meta"]["snapshot_openalex"], "collections": {}}
    for nom, t in tables.items():
        f = out / f"{nom}.jsonl.gz"
        if isinstance(t, dict):                     # collections *_meta : un seul document
            with gzip.open(f, "wt", encoding="utf-8") as fh:
                fh.write(json.dumps(t, ensure_ascii=False) + "\n")
            manifeste["collections"][nom] = {"nb_documents": 1, "fichier": f.name}
            (out / f"{nom}.json").write_text(json.dumps(t, ensure_ascii=False, indent=1), encoding="utf-8")
            continue
        # entiers à valeurs manquantes (Int64) : écrits en entiers ou null, pas en décimaux
        t = t.copy()
        for c in t.columns:
            if str(t[c].dtype) == "Int64":
                t[c] = t[c].astype(object).where(t[c].notna(), None)
        with gzip.open(f, "wt", encoding="utf-8") as fh:
            t.to_json(fh, orient="records", lines=True, force_ascii=False)
        info = {"nb_documents": len(t), "fichier": f.name,
                "colonnes": {c: str(t[c].dtype) for c in t.columns}}
        if parquet:
            with duckdb.connect() as con:
                con.register("t", t)
                con.execute(f"COPY t TO '{out / (nom + '.parquet')}' (FORMAT parquet, COMPRESSION zstd)")
        manifeste["collections"][nom] = info
    (out / "manifest.json").write_text(json.dumps(manifeste, ensure_ascii=False, indent=1), encoding="utf-8")
    if verbose:
        print(f"\nPublication -> {out}")
        for nom, i in manifeste["collections"].items():
            print(f"  {nom:24} {i['nb_documents']:>12,} documents")
    return manifeste


def _lire_jsonl(f: Path, taille: int):
    lot = []
    with gzip.open(f, "rt", encoding="utf-8") as fh:
        for ligne in fh:
            lot.append(json.loads(ligne))
            if len(lot) >= taille:
                yield lot
                lot = []
    if lot:
        yield lot


def publish_mongo(nomenclature: str = NOMENCLATURE_DISCIPLINAIRE, data_dir: str = DATA_DIR, uri: str = MONGO_URI,
                  db_name: str = MONGO_DB, board_id: str = TABLEAUX_BOARD_ID, collections=None,
                  pub_dir: str = None, enregistrer_version: bool = True, taille_lot: int = 20000,
                  copublications: bool = PUBLIER_COPUBLICATIONS, verbose: bool = True) -> dict:
    """Charge les fichiers de publish() dans MongoDB (convention de tableaux).

    Chaque collection est écrite dans une NOUVELLE collection <nom>_<horodatage> :
    l'ancienne version reste en place tant que le tableau ne pointe pas sur la
    nouvelle. Si enregistrer_version=True, la version est ajoutée dans le document
    du tableau (collection « boards », id = board_id, entrée data.id = <nom>), comme
    le fait la page d'administration de tableaux (/admin/upload-version).
    uri : défaut = variable d'environnement MONGO_URI (jamais en dur dans le code).
    collections : défaut = toutes celles du manifeste, sauf biblio_copublications si
    copublications=False (défaut : config.PUBLIER_COPUBLICATIONS) ; une liste explicite
    est chargée telle quelle.
    Renvoie {collection: nom de la version créée}."""
    try:
        from pymongo import MongoClient
    except ImportError as e:
        raise ImportError("pymongo manquant : ajouter « pymongo » à requirements.txt") from e
    if not uri:
        raise ValueError("MONGO_URI non défini (variable d'environnement)")
    src = Path(pub_dir) if pub_dir else Path(data_dir) / "publication" / nomenclature
    man = _json(src / "manifest.json")
    if not man:
        raise FileNotFoundError(f"{src}/manifest.json absent : lancer publish() d'abord")
    noms = collections or [n for n in man["collections"]
                           if copublications or n != "biblio_copublications"]
    absents = [n for n in noms if n not in man["collections"]]
    if absents:
        raise ValueError(f"{', '.join(absents)} absente(s) de {src}/manifest.json : relancer publish()"
                         + (" avec copublications=True" if "biblio_copublications" in absents else ""))
    client = MongoClient(uri)
    db = client[db_name]
    horodatage = int(time.time() * 1000)            # millisecondes, comme tableaux
    res = {}
    for nom in noms:
        f = src / man["collections"][nom]["fichier"]
        version = f"{nom}_{horodatage}"
        n = 0
        for lot in _lire_jsonl(f, taille_lot):
            db[version].insert_many(lot, ordered=False)
            n += len(lot)
        for cles in INDEX.get(nom, []):
            db[version].create_index(cles)
        res[nom] = version
        if verbose:
            print(f"{nom:24} {n:>12,} documents -> {db_name}.{version}")
        if enregistrer_version:
            entree = {"id": version, "createdAt": horodatage}
            r = db["boards"].update_one({"id": board_id, "data": {"$elemMatch": {"id": nom}}},
                                        {"$push": {"data.$.versions": entree}})
            if not r.matched_count:
                r = db["boards"].update_one({"id": board_id},
                                            {"$push": {"data": {"id": nom, "versions": [entree]}}})
                if not r.matched_count and verbose:
                    print(f"   tableau « {board_id} » absent de {db_name}.boards : version non "
                          f"enregistrée (le créer dans l'application tableaux)")
    client.close()
    return res
