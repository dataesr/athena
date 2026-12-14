"""Diagnostic, normalisation et rattachement interne des brevets scanR."""

import csv
import datetime as dt
import gzip
import hashlib
import json
import re
import shutil
import tempfile
from collections import Counter
from contextlib import ExitStack
from pathlib import Path

import duckdb
import pandas as pd

from .affiliations import (ENTITE_AVEC_COMPOSANTES, RNSR_RE, ROR_RE, composantes_ror, etablissements_ror,
                           rattacher_structures)
from .common import pays_list_sql, telecharger
from .config import (ANNEE_MAX, ANNEE_MIN, BREVETS_CPC_TOPICS_PATH, DATA_DIR, ETAB_EXCLUDE, LINEAGE_CUTS,
                     NOMENCLATURE_DISCIPLINAIRE, PATENTS_DIR, PATENTS_SCANR_URL, PAYS_FR,
                     REFERENTIEL_DIR, TOPICS_PATH)
from .disciplines import load_mapping
from .lineage_check import apply_lineage_cuts
from .referentiel import (
    _VERSION_TUTELLES,
    composantes_paysage_path,
    correspondance_paysage_path,
    siret_paysage_path,
    successeurs_paysage_path,
    tutelles_rnsr_path,
)

_TABLES = {
    "documents": {
        "ligne_source": "BIGINT", "document_id": "VARCHAR", "famille_id": "VARCHAR",
        "annee_source": "VARCHAR", "titre_source": "VARCHAR", "publications_presentes": "BOOLEAN",
    },
    "membres": {
        "ligne_source": "BIGINT", "position": "INTEGER", "famille_id": "VARCHAR",
        "membre_id": "VARCHAR", "office": "VARCHAR", "numero_publication": "VARCHAR",
        "date_depot": "VARCHAR", "date_publication": "VARCHAR", "date_delivrance": "VARCHAR",
        "est_octroye": "BOOLEAN", "is_priority": "BOOLEAN",
    },
    "acteurs": {
        "ligne_source": "BIGINT", "position": "INTEGER", "famille_id": "VARCHAR",
        "role": "VARCHAR", "nom": "VARCHAR", "type_acteur": "VARCHAR",
        "pays_source": "VARCHAR", "identifiants_source": "VARCHAR",
    },
    "cpc": {
        "ligne_source": "BIGINT", "famille_id": "VARCHAR", "ss_classe": "VARCHAR",
    },
    "liens_publications": {
        "ligne_source": "BIGINT", "position": "INTEGER", "famille_id": "VARCHAR",
        "publication_id": "VARCHAR", "doi_source": "VARCHAR", "doi": "VARCHAR",
        "annee_publication_source": "VARCHAR", "source_lien": "VARCHAR",
    },
}
_DOI_PREFIX = re.compile(r"^(?:https?://)?(?:dx\.)?doi\.org/", re.IGNORECASE)
_DOI = re.compile(r"^10\.\d{4,9}/\S+$")
_TYPES = {"ror": "ror", "paysage": "paysage", "id_paysage": "paysage",
          "siren": "siren", "siret": "siret", "uai": "uai", "rnsr": "rnsr"}


def _liste(objet, champ, ligne):
    valeur = objet.get(champ)
    if valeur is None:
        return []
    if not isinstance(valeur, list) or not all(isinstance(item, dict) for item in valeur):
        raise ValueError(f"Ligne {ligne} : {champ} doit être une liste d'objets")
    return valeur


def _date(valeur):
    if not isinstance(valeur, str):
        return None
    try:
        return dt.date.fromisoformat(valeur[:10])
    except ValueError:
        return None


def _empreinte(path):
    digest = hashlib.sha256()
    with path.open("rb") as fichier:
        for bloc in iter(lambda: fichier.read(1024 * 1024), b""):
            digest.update(bloc)
    return digest.hexdigest()


def diagnostiquer_export(path):
    """Qualifie un export complet ; les données individuelles ne sont pas retournées."""
    path = Path(path)
    avant = path.stat()
    compte = Counter()
    types_identifiants = Counter()
    annees = Counter()
    familles = set()
    familles_avec_doi = set()

    with gzip.open(path, "rt", encoding="utf-8") as fichier:
        for numero, ligne in enumerate(fichier, 1):
            if not ligne.strip():
                continue
            try:
                document = json.loads(ligne)
            except json.JSONDecodeError as exc:
                raise ValueError(f"Ligne {numero} : JSON invalide") from exc
            if not isinstance(document, dict):
                raise ValueError(f"Ligne {numero} : objet JSON attendu")
            compte["documents"] += 1
            famille = document.get("inpadocFamily")
            if isinstance(famille, str) and famille.strip():
                famille = famille.strip()
                if famille in familles:
                    compte["documents_famille_deja_vue"] += 1
                familles.add(famille)
            else:
                famille = None
                compte["documents_sans_famille"] += 1

            publications = _liste(document, "publications", numero)
            if "publications" in document:
                compte["documents_champ_publications_present"] += 1
            dois = {p["doi"].strip().lower() for p in publications
                    if isinstance(p.get("doi"), str) and p["doi"].strip()}
            if dois:
                compte["documents_avec_doi"] += 1
                if famille:
                    familles_avec_doi.add(famille)

            brevets = _liste(document, "patents", numero)
            dates = [_date(b.get("applicationDate")) for b in brevets]
            dates = [date for date in dates if date]
            if dates:
                compte["documents_avec_date_depot"] += 1
                annees[str(min(dates).year)] += 1
            else:
                compte["documents_sans_date_depot_valide"] += 1
            if any(b.get("isPriority") is True for b in brevets):
                compte["documents_avec_is_priority"] += 1
            annee = document.get("year")
            if dates and isinstance(annee, int) and not isinstance(annee, bool):
                compte["documents_annee_source_comparable"] += 1
                if annee != min(dates).year:
                    compte["documents_annee_source_differe_depot_min"] += 1

            deposants = _liste(document, "applicants", numero)
            types = set()
            for deposant in deposants:
                for identifiant in _liste(deposant, "ids", numero):
                    type_id = identifiant.get("type")
                    if isinstance(type_id, str) and type_id.strip():
                        types.add(type_id.strip().lower())
            types_identifiants.update(types)
            if not deposants:
                compte["documents_sans_deposant"] += 1

            cpc = document.get("cpc")
            if cpc is not None and not isinstance(cpc, dict):
                raise ValueError(f"Ligne {numero} : cpc doit être un objet")
            sous_classes = _liste(cpc or {}, "ss_classe", numero)
            if any(isinstance(c.get("code"), str) and c["code"].strip() for c in sous_classes):
                compte["documents_avec_sous_classe_cpc"] += 1

    if not compte["documents"]:
        raise ValueError("Export vide : aucun document brevet")
    empreinte = _empreinte(path)
    apres = path.stat()
    if (avant.st_size, avant.st_mtime_ns) != (apres.st_size, apres.st_mtime_ns):
        raise RuntimeError("L'export a changé pendant le diagnostic : recommencer")
    return {
        "source": {"fichier": path.name, "taille_octets": apres.st_size, "sha256": empreinte},
        "controles": {
            cle: compte[cle] for cle in (
                "documents", "documents_sans_famille", "documents_famille_deja_vue",
                "documents_champ_publications_present", "documents_avec_doi",
                "documents_avec_date_depot", "documents_sans_date_depot_valide",
                "documents_avec_is_priority", "documents_annee_source_comparable",
                "documents_annee_source_differe_depot_min", "documents_sans_deposant",
                "documents_avec_sous_classe_cpc",
            )
        },
        "familles_distinctes": len(familles),
        "familles_distinctes_avec_doi": len(familles_avec_doi),
        "documents_par_annee_depot_min": dict(sorted(annees.items())),
        "documents_par_type_identifiant_deposant": dict(sorted(types_identifiants.items())),
        "limites": [
            "Les comptes par année et type d'identifiant portent sur les documents, pas sur les familles.",
            "isPriority ne prouve pas une date de priorité ; l'année de dépôt minimale est exploratoire.",
            "Un DOI lié ne prouve pas une citation ; provenance, couverture et droits restent à vérifier.",
            "La présence d'un DOI ou d'un identifiant n'en garantit ni la validité ni le rattachement.",
        ],
    }


def _texte(valeur, champ, ligne):
    if valeur is None:
        return None
    if not isinstance(valeur, str):
        raise ValueError(f"Ligne {ligne} : {champ} doit être une chaîne")
    return valeur.strip() or None


def _booleen(valeur, champ, ligne):
    if valeur is not None and not isinstance(valeur, bool):
        raise ValueError(f"Ligne {ligne} : {champ} doit être un booléen")
    return valeur


def _doi(valeur):
    if not valeur:
        return None
    doi = _DOI_PREFIX.sub("", valeur.strip()).lower()
    return doi if _DOI.fullmatch(doi) else None


def normaliser_export(export, sortie):
    """Crée les tables internes à partir d'une copie immuable JSONL gzip.

    Chaque ligne source est conservée et sert de clé de provenance. Les
    familles sont dédoublonnées mais les liens, acteurs et membres restent
    au grain de leur document source. La sortie ne doit pas déjà exister.
    """
    export, sortie = Path(export), Path(sortie)
    if sortie.exists():
        raise FileExistsError(f"Le dossier de sortie existe déjà : {sortie}")
    avant = export.stat()
    sortie.parent.mkdir(parents=True, exist_ok=True)

    with tempfile.TemporaryDirectory(prefix="brevets_", dir=sortie.parent) as temporaire:
        temporaire = Path(temporaire)
        resultat = temporaire / "resultat"
        resultat.mkdir()
        with ExitStack() as pile:
            fichiers = {
                nom: pile.enter_context((temporaire / f"{nom}.csv").open(
                    "w", encoding="utf-8", newline=""))
                for nom in _TABLES
            }
            writers = {nom: csv.writer(fichier) for nom, fichier in fichiers.items()}
            for nom, colonnes in _TABLES.items():
                writers[nom].writerow(colonnes)

            documents = 0
            with gzip.open(export, "rt", encoding="utf-8") as source:
                for ligne, texte in enumerate(source, 1):
                    if not texte.strip():
                        continue
                    try:
                        doc = json.loads(texte)
                    except json.JSONDecodeError as exc:
                        raise ValueError(f"Ligne {ligne} : JSON invalide") from exc
                    if not isinstance(doc, dict):
                        raise ValueError(f"Ligne {ligne} : objet JSON attendu")
                    documents += 1
                    famille = _texte(doc.get("inpadocFamily"), "inpadocFamily", ligne)
                    document_id = _texte(doc.get("id"), "id", ligne)
                    titre = json.dumps(doc["title"], ensure_ascii=False) if doc.get("title") is not None else None
                    writers["documents"].writerow([
                        ligne, document_id, famille, doc.get("year"), titre, "publications" in doc,
                    ])
                    for position, membre in enumerate(_liste(doc, "patents", ligne)):
                        writers["membres"].writerow([
                            ligne, position, famille,
                            _texte(membre.get("id"), "patents.id", ligne),
                            _texte(membre.get("office"), "patents.office", ligne),
                            _texte(membre.get("publicationNumber"), "patents.publicationNumber", ligne),
                            _texte(membre.get("applicationDate"), "patents.applicationDate", ligne),
                            _texte(membre.get("publicationDate"), "patents.publicationDate", ligne),
                            _texte(membre.get("grantedDate"), "patents.grantedDate", ligne),
                            _booleen(membre.get("isGranted"), "patents.isGranted", ligne),
                            _booleen(membre.get("isPriority"), "patents.isPriority", ligne),
                        ])
                    for champ, role in (("applicants", "deposant"), ("inventors", "inventeur")):
                        for position, acteur in enumerate(_liste(doc, champ, ligne)):
                            identifiants = _liste(acteur, "ids", ligne)
                            writers["acteurs"].writerow([
                                ligne, position, famille, role,
                                _texte(acteur.get("name"), f"{champ}.name", ligne),
                                _texte(acteur.get("type"), f"{champ}.type", ligne),
                                _texte(acteur.get("country"), f"{champ}.country", ligne),
                                json.dumps(identifiants, ensure_ascii=False),
                            ])
                    cpc = doc.get("cpc")
                    if cpc is not None and not isinstance(cpc, dict):
                        raise ValueError(f"Ligne {ligne} : cpc doit être un objet")
                    for code in _liste(cpc or {}, "ss_classe", ligne):
                        sous_classe = _texte(code.get("code"), "cpc.ss_classe.code", ligne)
                        if sous_classe:
                            writers["cpc"].writerow([ligne, famille, sous_classe])
                    for position, publication in enumerate(_liste(doc, "publications", ligne)):
                        doi_source = _texte(publication.get("doi"), "publications.doi", ligne)
                        writers["liens_publications"].writerow([
                            ligne, position, famille,
                            _texte(publication.get("id"), "publications.id", ligne),
                            doi_source, _doi(doi_source), publication.get("year"),
                            "scanr_publications",
                        ])

        if not documents:
            raise ValueError("Export vide : aucun document brevet")
        empreinte = _empreinte(export)
        apres = export.stat()
        if (avant.st_size, avant.st_mtime_ns) != (apres.st_size, apres.st_mtime_ns):
            raise RuntimeError("L'export a changé pendant la normalisation : recommencer")

        with duckdb.connect() as con:
            for nom, colonnes in _TABLES.items():
                definitions = ", ".join(f"{colonne} {type_sql}" for colonne, type_sql in colonnes.items())
                con.execute(f"CREATE TABLE {nom} ({definitions})")
                con.execute(f"COPY {nom} FROM ? (FORMAT CSV, HEADER TRUE)", [str(temporaire / f"{nom}.csv")])
            con.execute("CREATE TABLE familles AS SELECT DISTINCT famille_id FROM documents WHERE famille_id IS NOT NULL")
            noms = ["familles", *_TABLES]
            comptes = {nom: con.execute(f"SELECT count(*) FROM {nom}").fetchone()[0] for nom in noms}
            controles = {
                "documents_sans_famille": con.execute(
                    "SELECT count(*) FROM documents WHERE famille_id IS NULL").fetchone()[0],
                "liens_sans_doi_normalise": con.execute(
                    "SELECT count(*) FROM liens_publications WHERE doi IS NULL").fetchone()[0],
                "familles_avec_doi": con.execute(
                    "SELECT count(DISTINCT famille_id) FROM liens_publications WHERE doi IS NOT NULL").fetchone()[0],
            }
            for nom in noms:
                con.execute(f"COPY {nom} TO ? (FORMAT PARQUET, COMPRESSION ZSTD)",
                            [str(resultat / f"brevets_{nom}.parquet")])

        meta = {
            "source": {"fichier": export.name, "taille_octets": apres.st_size, "sha256": empreinte},
            "empreintes_tables": {
                nom: _empreinte(resultat / f"brevets_{nom}.parquet") for nom in noms
            },
            "comptes": comptes,
            "controles": controles,
            "methode": [
                "Les familles sont distinctes par identifiant INPADOC ; les documents sans famille restent isolés.",
                "Les acteurs, membres, CPC et liens gardent leur ligne source et peuvent être répétés entre documents.",
                "Les dates et années sont conservées telles que fournies, sans déterminer la priorité.",
                "Un DOI lié par scanR ne prouve pas une citation ; les DOI non normalisés restent dans doi_source.",
                "Aucun rattachement aux établissements ni indicateur n'est calculé.",
            ],
        }
        (resultat / "brevets_normalisation_meta.json").write_text(
            json.dumps(meta, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
        )
        resultat.rename(sortie)
    return meta


def _valider_identifiant(type_source, valeur):
    type_attendu = _TYPES.get(type_source)
    if not type_attendu:
        return None, None
    identifiant = valeur
    if type_attendu == "ror":
        url = re.fullmatch(r"https?://ror\.org/([^/]+)/?", valeur, re.IGNORECASE)
        identifiant = (url.group(1) if url else valeur).lower()
        valide = bool(ROR_RE.fullmatch(identifiant))
    elif type_attendu == "rnsr":
        identifiant = valeur.upper()
        valide = bool(RNSR_RE.fullmatch(identifiant))
    elif type_attendu in ("siren", "siret"):
        valide = bool(re.fullmatch(r"\d{9}" if type_attendu == "siren" else r"\d{14}", valeur))
    elif type_attendu == "uai":
        identifiant = valeur.upper()
        valide = bool(re.fullmatch(r"\d{7}[A-Z]", identifiant))
    else:
        valide = bool(valeur)
    return type_attendu, identifiant if valide else None


# Règle de rattachement des déposants : à incrémenter quand la règle change dans le code (les
# empreintes des entrées ne le voient pas) ; compute_brevets recalcule alors le dossier
# « rattachement » existant.
# 2 : établissements français sans lignée OpenAlex (scanR fait foi), vue avec composantes.
REGLE_RATTACHEMENT = 2


def _references(ref_dir):
    chemins = [correspondance_paysage_path(ref_dir), successeurs_paysage_path(ref_dir),
               siret_paysage_path(ref_dir), composantes_paysage_path(ref_dir), tutelles_rnsr_path(ref_dir)]
    absents = [str(path) for path in chemins if not path.is_file()]
    if absents:
        raise FileNotFoundError("Référentiels manquants : " + ", ".join(absents))
    if chemins[-1].stat().st_mtime < _VERSION_TUTELLES:
        raise ValueError(f"Référentiel de tutelles trop ancien : {chemins[-1]}")
    with duckdb.connect() as con:
        pic = con.execute("SELECT count(*) FROM read_parquet(?) WHERE type = 'pic'",
                          [str(chemins[2])]).fetchone()[0]
    if not pic:
        raise ValueError(f"Référentiel d'identifiants sans PIC : {chemins[2]}")
    return chemins


def rattacher_deposants(normalise, sortie, ref_dir, data_dir):
    """Crée des fichiers internes ; un déposant ambigu n'est pas attribué."""
    normalise, sortie, data_dir = Path(normalise), Path(sortie), Path(data_dir)
    if sortie.exists():
        raise FileExistsError(f"Le dossier de sortie existe déjà : {sortie}")
    acteurs_path = normalise / "brevets_acteurs.parquet"
    meta_path = normalise / "brevets_normalisation_meta.json"
    for chemin in (acteurs_path, meta_path):
        if not chemin.is_file():
            raise FileNotFoundError(f"Entrée de normalisation manquante : {chemin}")
    chemins_refs = _references(ref_dir)
    entrees = [acteurs_path, meta_path, *chemins_refs]
    lignee_fichiers = [data_dir / "institutions.parquet", data_dir / "inst_lineage.parquet"]
    lignee_disponible = all(path.is_file() for path in lignee_fichiers)
    if any(path.is_file() for path in lignee_fichiers) and not lignee_disponible:
        raise FileNotFoundError("Lignée OpenAlex incomplète : institutions et inst_lineage sont requis ensemble")
    if lignee_disponible:
        entrees.extend(lignee_fichiers)
    empreintes = {str(path): _empreinte(path) for path in entrees}
    meta_source = json.loads(meta_path.read_text(encoding="utf-8"))
    if meta_source.get("empreintes_tables", {}).get("acteurs") != empreintes[str(acteurs_path)]:
        raise ValueError("Table des acteurs incohérente avec les métadonnées : relancer la normalisation")
    sortie.parent.mkdir(parents=True, exist_ok=True)

    with tempfile.TemporaryDirectory(prefix="brevets_rattachement_", dir=sortie.parent) as tmp:
        resultat = Path(tmp) / "resultat"
        resultat.mkdir()
        with duckdb.connect() as con:
            con.read_parquet(str(acteurs_path)).create_view("acteurs")
            con.execute("""
                CREATE TEMP TABLE ids AS
                SELECT DISTINCT a.ligne_source, a.position,
                       lower(trim(json_extract_string(j.value, '$.type'))) AS type_source,
                       trim(json_extract_string(j.value, '$.id')) AS valeur_source
                FROM acteurs a, LATERAL json_each(a.identifiants_source) j
                WHERE a.role = 'deposant'
                  AND lower(a.type_acteur) IN ('organisation', 'organization')
                  AND json_type(j.value, '$.type') = 'VARCHAR'
                  AND json_type(j.value, '$.id') = 'VARCHAR'
                  AND trim(json_extract_string(j.value, '$.type')) <> ''
                  AND trim(json_extract_string(j.value, '$.id')) <> ''
            """)
            identifiants = con.execute(
                "SELECT DISTINCT type_source, valeur_source FROM ids ORDER BY 1, 2").df()
            validations = [_valider_identifiant(row.type_source, row.valeur_source)
                           for row in identifiants.itertuples(index=False)]
            identifiants["type_attendu"] = [v[0] for v in validations]
            identifiants["entities_id"] = [v[1] for v in validations]
            identifiants["statut"] = "type_non_gere"
            identifiants.loc[identifiants["type_attendu"].notna(), "statut"] = "identifiant_invalide"
            valides = identifiants[identifiants["entities_id"].notna()].copy()
            valides["rnsr"] = None
            valides["entities_id_source"] = valides["type_attendu"]

            colonnes_liens = ["type_source", "valeur_source", "ror_origine", "origine"]
            liens_ids = pd.DataFrame(columns=colonnes_liens)
            identifiants["ror"] = None
            if not valides.empty:
                structures, liens = rattacher_structures(valides, ref_dir=str(ref_dir))
                structures["type_coherent"] = structures["type_identifiant"] == structures["type_attendu"]
                structures["ror_valide"] = structures["ror"].where(structures["type_coherent"])
                correspondances = structures.set_index(["type_source", "valeur_source"])["ror_valide"]
                index = pd.MultiIndex.from_frame(identifiants[["type_source", "valeur_source"]])
                identifiants["ror"] = correspondances.reindex(index).to_numpy()
                identifiants.loc[identifiants["entities_id"].notna(), "statut"] = "non_resolu"
                identifiants.loc[identifiants["ror"].notna(), "statut"] = "resolu"
                liens_ids = (liens.merge(
                    structures[["ligne", "type_source", "valeur_source", "ror_valide"]],
                    on="ligne", how="inner")
                    .dropna(subset=["ror_valide"])
                    .rename(columns={"ror": "ror_origine"})[colonnes_liens])
            con.register("identifiants_df", identifiants[["type_source", "valeur_source", "ror", "statut"]])
            con.execute("CREATE TEMP TABLE resolution_ids AS SELECT * FROM identifiants_df")
            con.register("liens_df", liens_ids)
            con.execute("CREATE TEMP TABLE liens_ids AS SELECT * FROM liens_df")
            con.execute("""
                CREATE TEMP TABLE deposants AS
                SELECT a.ligne_source, a.position, a.famille_id, a.type_acteur,
                       count(DISTINCT r.ror) AS nb_ror_candidats,
                       CASE WHEN lower(a.type_acteur) NOT IN ('organisation', 'organization')
                                  OR a.type_acteur IS NULL THEN 'type_non_eligible'
                            WHEN count(DISTINCT r.ror) > 1 THEN 'ambigu'
                            WHEN count(DISTINCT r.ror) = 1 THEN 'rattache'
                            ELSE 'non_resolu' END AS statut,
                       CASE WHEN count(DISTINCT r.ror) = 1 THEN min(r.ror) END AS ror
                FROM acteurs a
                LEFT JOIN ids i ON a.ligne_source = i.ligne_source AND a.position = i.position
                LEFT JOIN resolution_ids r ON i.type_source = r.type_source AND i.valeur_source = r.valeur_source
                WHERE a.role = 'deposant'
                GROUP BY a.ligne_source, a.position, a.famille_id, a.type_acteur
            """)
            con.execute("""
                CREATE TEMP TABLE liens_directs AS
                SELECT DISTINCT d.ligne_source, d.position, d.famille_id,
                       l.ror_origine, l.ror_origine AS entite_id, l.origine
                FROM deposants d JOIN ids i USING (ligne_source, position)
                JOIN resolution_ids r USING (type_source, valeur_source)
                JOIN liens_ids l USING (type_source, valeur_source)
                WHERE d.statut = 'rattache' AND r.ror = d.ror
            """)
            if lignee_disponible:
                rors = con.execute("SELECT DISTINCT ror_origine FROM liens_directs").df()["ror_origine"]
                if not rors.empty:
                    # pas de lignée OpenAlex pour les établissements français (scanR fait foi)
                    con.register("lignee_df", etablissements_ror(rors, str(data_dir), str(ref_dir)))
                    con.execute("""
                        CREATE TEMP TABLE liens_lignee AS
                        SELECT DISTINCT d.ligne_source, d.position, d.famille_id,
                               d.ror_origine, l.entite_id, 'tutelle_openalex' AS origine
                        FROM liens_directs d JOIN lignee_df l ON d.ror_origine = l.ror
                        WHERE l.entite_id <> d.ror_origine
                    """)
                else:
                    con.execute("CREATE TEMP TABLE liens_lignee AS SELECT * FROM liens_directs WHERE false")
            else:
                con.execute("CREATE TEMP TABLE liens_lignee AS SELECT * FROM liens_directs WHERE false")
            # vue avec composantes (super-organisations de scanR : PSL et ENS, EPHE...)
            con.register("composantes_df", composantes_ror(str(ref_dir)))
            con.execute(f"""
                CREATE TEMP TABLE liens_entites AS
                WITH etab AS (SELECT *, 'etablissement' AS entite_type FROM liens_directs
                              UNION SELECT *, 'etablissement' AS entite_type FROM liens_lignee)
                SELECT * FROM etab
                UNION
                SELECT e.ligne_source, e.position, e.famille_id, e.ror_origine, c.entite_id,
                       'composante' AS origine, '{ENTITE_AVEC_COMPOSANTES}' AS entite_type
                FROM etab e JOIN composantes_df c ON e.entite_id = c.ror
            """)
            comptes = {
                row[0]: row[1] for row in con.execute(
                    "SELECT statut, count(*) FROM deposants GROUP BY statut").fetchall()
            }
            controles = {
                "deposants_par_statut": comptes,
                "identifiants_distincts_par_statut": {
                    row[0]: row[1] for row in con.execute(
                        "SELECT statut, count(*) FROM resolution_ids GROUP BY statut").fetchall()
                },
                "liens_entites": con.execute("SELECT count(*) FROM liens_entites").fetchone()[0],
                "familles_rattachees": con.execute(
                    "SELECT count(DISTINCT famille_id) FROM liens_entites").fetchone()[0],
            }
            for table, nom in (
                ("resolution_ids", "brevets_identifiants_resolution"),
                ("deposants", "brevets_deposants_resolution"),
                ("liens_entites", "brevets_deposants_entites"),
            ):
                con.execute(f"COPY {table} TO ? (FORMAT PARQUET, COMPRESSION ZSTD)",
                            [str(resultat / f"{nom}.parquet")])

        if any(_empreinte(path) != empreintes[str(path)] for path in entrees):
            raise RuntimeError("Une entrée a changé pendant le rattachement : recommencer")
        meta = {
            "source_normalisation": meta_source["source"],
            "empreintes_entrees": empreintes,
            "acteurs_sha256": empreintes[str(acteurs_path)],
            "empreintes_tables": {
                nom: _empreinte(resultat / f"{nom}.parquet") for nom in (
                    "brevets_identifiants_resolution", "brevets_deposants_resolution", "brevets_deposants_entites"
                )
            },
            "lignee_openalex_disponible": lignee_disponible,
            "regle_rattachement": REGLE_RATTACHEMENT,
            "controles": controles,
            "methode": [
                "Organisations déposantes uniquement ; les personnes ne sont pas rattachées.",
                "Identifiants typés résolus par la règle commune Athena ; RNSR sans ROR direct non attribué.",
                "Un déposant avec plusieurs ROR directs distincts est ambigu et n'est pas attribué.",
                "Les liens de tutelle sont indirects et ne prouvent pas la propriété juridique.",
                "Pas de lignée OpenAlex pour les établissements français (scanR fait foi) ; vue avec composantes "
                "(entite_type etablissement_avec_composantes) : un établissement et ses établissements composantes.",
                "Les liens restent au grain du déposant source ; dédoublonner les familles avant tout comptage.",
            ],
        }
        (resultat / "brevets_rattachement_meta.json").write_text(
            json.dumps(meta, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        resultat.rename(sortie)
    return meta


def _correspondance_cpc():
    cpc = pd.read_csv(BREVETS_CPC_TOPICS_PATH, dtype=str, encoding="utf-8-sig").fillna("")
    colonnes = {"cpc_subclass", "openalex_subfield_id", "openalex_subfield", "openalex_field"}
    manquantes = colonnes - set(cpc.columns)
    if manquantes or cpc.empty:
        raise ValueError(f"Correspondance CPC vide ou colonnes absentes : {sorted(manquantes)}")
    for col in colonnes:
        cpc[col] = cpc[col].str.strip()
    if (cpc[list(colonnes)] == "").any().any():
        raise ValueError("Correspondance CPC : sous-classe ou sous-domaine manquant")

    raw = json.loads(Path(TOPICS_PATH).read_text(encoding="utf-8"))
    topics = pd.DataFrame(raw["topics"] if isinstance(raw, dict) else raw)
    if not {"topic_id", "subfield", "field"} <= set(topics.columns):
        raise ValueError("Nomenclature ERC : topic_id, subfield et field sont requis")
    topics["topic_id"] = topics["topic_id"].astype("string").str.strip().str.extract(r"([^/]+)$")[0].str.upper()
    topics = topics.merge(load_mapping(TOPICS_PATH)[["topic_id", "discipline_code"]], on="topic_id",
                          how="left", validate="many_to_one")
    if topics["discipline_code"].isna().any():
        raise ValueError("Nomenclature ERC : topic sans panel")
    # OpenAlex appelle le sous-domaine 2736 « Pharmacology » dans le JSON ERC.
    cpc.loc[(cpc["openalex_subfield_id"] == "2736") & (cpc["openalex_field"] == "Medicine")
            & (cpc["openalex_subfield"] == "Pharmacology (medical)"), "openalex_subfield"] = "Pharmacology"
    jointure = cpc.merge(topics, left_on=["openalex_subfield", "openalex_field"],
                         right_on=["subfield", "field"], how="left")
    absents = jointure[jointure["discipline_code"].isna()][
        ["openalex_subfield_id", "openalex_subfield", "openalex_field"]
    ].drop_duplicates().sort_values("openalex_subfield_id").to_dict("records")
    panels = jointure.dropna(subset=["discipline_code"])[["cpc_subclass", "discipline_code"]].drop_duplicates()
    if panels.empty:
        raise ValueError("Aucun panel ERC correspondant aux sous-domaines CPC")
    return panels, absents


def _calculer_indicateurs_complementaires(con, resultat, data_dir):
    """Écrit les indicateurs observables depuis les familles, CPC, offices et acteurs."""
    resultat = Path(resultat)
    con.execute("""
        CREATE TEMP TABLE science_panels AS
        WITH b AS (
            SELECT base.*, unnest(panels_erc_candidats) AS discipline_code
            FROM base WHERE len(panels_erc_candidats) > 0
        ),
        e AS (
            SELECT b.entite_id, b.entite_type, b.annee, b.cpc_code, b.discipline_code,
                   count(DISTINCT b.famille_id) AS nb_familles,
                   count(DISTINCT b.famille_id) FILTER (WHERE d.doi IS NOT NULL) AS nb_familles_avec_science,
                   count(DISTINCT d.doi) AS nb_dois
            FROM b LEFT JOIN dois d USING (famille_id)
            GROUP BY ALL
        ),
        f AS (
            SELECT b.annee, b.discipline_code,
                   count(DISTINCT b.famille_id) AS nb_familles,
                   count(DISTINCT b.famille_id) FILTER (WHERE d.doi IS NOT NULL) AS nb_familles_avec_science
            FROM b LEFT JOIN dois d USING (famille_id)
            WHERE b.entite_id = 'FR' AND b.cpc_code IS NULL
            GROUP BY b.annee, b.discipline_code
        )
        SELECT e.*,
               'toutes_cpc' AS perimetre,
               e.nb_familles_avec_science::DOUBLE / nullif(e.nb_familles, 0) AS taux_science,
               e.nb_dois::DOUBLE / nullif(e.nb_familles_avec_science, 0) AS intensite_npr,
               (e.nb_familles_avec_science::DOUBLE / nullif(f.nb_familles_avec_science, 0))
                   / nullif(e.nb_familles::DOUBLE / nullif(f.nb_familles, 0), 0) AS rsi,
               f.nb_familles AS nb_familles_reference,
               f.nb_familles_avec_science AS nb_familles_avec_science_reference,
               'provisoire' AS statut
        FROM e JOIN f ON f.annee = e.annee AND f.discipline_code = e.discipline_code
    """)
    con.execute("""
        CREATE TEMP TABLE offices_famille AS
        SELECT famille_id, count(DISTINCT upper(trim(office))) AS nb_offices
        FROM membres
        WHERE famille_id IS NOT NULL AND office IS NOT NULL AND trim(office) <> ''
        GROUP BY famille_id
    """)
    con.execute("""
        CREATE TEMP TABLE portee AS
        SELECT b.entite_id, b.entite_type, b.annee, b.cpc_code, b.panels_erc_candidats,
               count(DISTINCT b.famille_id) AS nb_familles,
               count(DISTINCT b.famille_id) FILTER (WHERE o.nb_offices > 1)
                   AS nb_familles_multi_offices,
               count(DISTINCT b.famille_id) FILTER (WHERE o.nb_offices > 1)::DOUBLE
                   / nullif(count(DISTINCT b.famille_id), 0) AS part_familles_multi_offices
        FROM base b LEFT JOIN offices_famille o USING (famille_id)
        GROUP BY ALL
    """)

    con.execute("""
        CREATE TEMP TABLE familles_source AS
        SELECT f.famille_id, d.annee
        FROM familles f JOIN dates_familles d USING (famille_id)
        WHERE d.annee IS NOT NULL
    """)
    con.execute("""
        CREATE TEMP TABLE total_source_annee AS
        SELECT annee, count(DISTINCT famille_id) AS nb_familles_source
        FROM familles_source GROUP BY annee
    """)
    con.execute("""
        CREATE TEMP TABLE source_cpc_annee AS
        SELECT f.annee, upper(trim(c.ss_classe)) AS cpc_code,
               count(DISTINCT f.famille_id) AS nb_familles_source_cpc
        FROM familles_source f JOIN cpc c USING (famille_id)
        WHERE trim(c.ss_classe) <> ''
        GROUP BY 1, 2
    """)
    con.execute("""
        CREATE TEMP TABLE france_cpc_annee AS
        SELECT f.annee, upper(trim(c.ss_classe)) AS cpc_code,
               count(DISTINCT f.famille_id) AS nb_familles_france_cpc
        FROM france f JOIN cpc c USING (famille_id)
        WHERE trim(c.ss_classe) <> ''
        GROUP BY 1, 2
    """)
    con.execute("""
        CREATE TEMP TABLE total_france_annee AS
        SELECT annee, count(DISTINCT famille_id) AS nb_familles_france
        FROM france GROUP BY annee
    """)
    con.execute("""
        CREATE TEMP TABLE entite_cpc_annee AS
        SELECT e.entite_id, e.entite_type, e.annee, upper(trim(c.ss_classe)) AS cpc_code,
               count(DISTINCT e.famille_id) AS nb_familles
        FROM familles_entites e JOIN cpc c USING (famille_id)
        WHERE trim(c.ss_classe) <> ''
        GROUP BY 1, 2, 3, 4
    """)
    con.execute("""
        CREATE TEMP TABLE total_entite_annee AS
        SELECT entite_id, entite_type, annee, count(DISTINCT famille_id) AS nb_familles_entite
        FROM familles_entites GROUP BY 1, 2, 3
    """)
    con.execute("""
        CREATE TEMP TABLE cpc_panels AS
        SELECT upper(trim(cpc_subclass)) AS cpc_code,
               list_sort(list(DISTINCT discipline_code)) AS panels_erc_candidats
        FROM panels_cpc GROUP BY 1
    """)
    con.execute("""
        CREATE TEMP TABLE technologies AS
        WITH base AS (
            SELECT e.*, cp.panels_erc_candidats,
                   coalesce(s.nb_familles_source_cpc, 0) AS nb_familles_source_cpc,
                   coalesce(fs.nb_familles_france_cpc, 0) AS nb_familles_france_cpc,
                   coalesce(ts.nb_familles_source, 0) AS nb_familles_source,
                   coalesce(tf.nb_familles_france, 0) AS nb_familles_france,
                   te.nb_familles_entite
            FROM entite_cpc_annee e
            LEFT JOIN cpc_panels cp USING (cpc_code)
            LEFT JOIN source_cpc_annee s ON s.annee = e.annee AND s.cpc_code = e.cpc_code
            LEFT JOIN france_cpc_annee fs ON fs.annee = e.annee AND fs.cpc_code = e.cpc_code
            LEFT JOIN total_source_annee ts ON ts.annee = e.annee
            LEFT JOIN total_france_annee tf ON tf.annee = e.annee
            JOIN total_entite_annee te
              ON te.entite_id = e.entite_id AND te.entite_type = e.entite_type AND te.annee = e.annee
        )
        SELECT b.*,
               b.nb_familles::DOUBLE / nullif(b.nb_familles_entite, 0) AS part_portefeuille,
               b.nb_familles_france_cpc::DOUBLE / nullif(b.nb_familles_france, 0) AS part_france,
               b.nb_familles_source_cpc::DOUBLE / nullif(b.nb_familles_source, 0) AS part_source_scanr,
               (b.nb_familles::DOUBLE / nullif(b.nb_familles_entite, 0))
                   / nullif(b.nb_familles_france_cpc::DOUBLE / nullif(b.nb_familles_france, 0), 0)
                   AS rta_france,
               (b.nb_familles::DOUBLE / nullif(b.nb_familles_entite, 0))
                   / nullif(b.nb_familles_source_cpc::DOUBLE / nullif(b.nb_familles_source, 0), 0)
                   AS rta_source_scanr,
               (b.nb_familles_source_cpc::DOUBLE
                   / nullif((SELECT nb_familles_source_cpc FROM source_cpc_annee p
                             WHERE p.annee = b.annee - 5 AND p.cpc_code = b.cpc_code), 0)) - 1
                   AS croissance_source_5ans,
               (b.nb_familles_france_cpc::DOUBLE
                   / nullif((SELECT nb_familles_france_cpc FROM france_cpc_annee p
                             WHERE p.annee = b.annee - 5 AND p.cpc_code = b.cpc_code), 0)) - 1
                   AS croissance_france_5ans
        FROM base b
    """)
    # Une famille multi-panel est présente une fois dans chacun de ses panels;
    # les effectifs ventilés ne doivent pas être sommés comme des catégories exclusives.
    con.execute("""
        CREATE TEMP TABLE source_panel AS
        SELECT f.annee, panel.discipline_code,
               count(DISTINCT f.famille_id) AS nb_familles_source_panel
        FROM familles_source f JOIN panels_familles p USING (famille_id)
        CROSS JOIN UNNEST(p.panels_erc_candidats) AS panel(discipline_code)
        GROUP BY 1, 2
    """)
    con.execute("""
        CREATE TEMP TABLE total_source_panel AS
        SELECT f.annee, count(DISTINCT f.famille_id) AS nb_familles_source_classees
        FROM familles_source f JOIN panels_familles p USING (famille_id)
        GROUP BY 1
    """)
    con.execute("""
        CREATE TEMP TABLE france_panel AS
        SELECT f.annee, panel.discipline_code,
               count(DISTINCT f.famille_id) AS nb_familles_france_panel
        FROM france f JOIN panels_familles p USING (famille_id)
        CROSS JOIN UNNEST(p.panels_erc_candidats) AS panel(discipline_code)
        GROUP BY 1, 2
    """)
    con.execute("""
        CREATE TEMP TABLE total_france_panel AS
        SELECT f.annee, count(DISTINCT f.famille_id) AS nb_familles_france_classees
        FROM france f JOIN panels_familles p USING (famille_id)
        GROUP BY 1
    """)
    con.execute("""
        CREATE TEMP TABLE entite_panel AS
        SELECT e.entite_id, e.entite_type, e.annee,
               panel.discipline_code,
               count(DISTINCT e.famille_id) AS nb_familles_panel
        FROM familles_entites e JOIN panels_familles p USING (famille_id)
        CROSS JOIN UNNEST(p.panels_erc_candidats) AS panel(discipline_code)
        GROUP BY 1, 2, 3, 4
    """)
    con.execute("""
        CREATE TEMP TABLE total_entite_panel AS
        SELECT e.entite_id, e.entite_type, e.annee,
               count(DISTINCT e.famille_id) AS nb_familles_classees
        FROM familles_entites e JOIN panels_familles p USING (famille_id)
        GROUP BY 1, 2, 3
    """)
    con.execute("""
        CREATE TEMP TABLE technologies_panels AS
        SELECT e.entite_id, e.entite_type, e.annee, e.discipline_code,
               e.nb_familles_panel, tf.nb_familles_france_panel,
               ts.nb_familles_source_panel, te.nb_familles_classees,
               tfr.nb_familles_france_classees, tss.nb_familles_source_classees,
               (e.nb_familles_panel::DOUBLE / nullif(te.nb_familles_classees, 0))
                   / nullif(ts.nb_familles_source_panel::DOUBLE
                            / nullif(tss.nb_familles_source_classees, 0), 0) AS rta_source_scanr,
               (e.nb_familles_panel::DOUBLE / nullif(te.nb_familles_classees, 0))
                   / nullif(tf.nb_familles_france_panel::DOUBLE
                            / nullif(tfr.nb_familles_france_classees, 0), 0) AS rta_france
        FROM entite_panel e
        JOIN total_entite_panel te USING (entite_id, entite_type, annee)
        JOIN source_panel ts ON ts.annee = e.annee AND ts.discipline_code = e.discipline_code
        JOIN total_source_panel tss ON tss.annee = e.annee
        JOIN france_panel tf ON tf.annee = e.annee AND tf.discipline_code = e.discipline_code
        JOIN total_france_panel tfr ON tfr.annee = e.annee
    """)

    con.execute("""
        CREATE TEMP TABLE familles_cpc AS
        SELECT f.famille_id, f.annee,
               list_sort(list(DISTINCT upper(trim(c.ss_classe)))) AS codes
        FROM familles_source f JOIN cpc c USING (famille_id)
        WHERE c.ss_classe IS NOT NULL AND trim(c.ss_classe) <> ''
        GROUP BY f.famille_id, f.annee
    """)
    con.execute("""
        CREATE TEMP TABLE paires_cpc AS
        SELECT DISTINCT a.famille_id, a.annee, x.code AS cpc_a, y.code AS cpc_b
        FROM familles_cpc a, LATERAL unnest(a.codes) x(code), LATERAL unnest(a.codes) y(code)
        WHERE x.code < y.code
    """)
    con.execute("""
        CREATE TEMP TABLE nouveaute_famille AS
        SELECT famille_id, annee,
               bool_or(premiere_annee = annee) AS a_combinaison_inedite
        FROM (
            SELECT p.famille_id, p.annee,
                   min(p.annee) OVER (PARTITION BY p.cpc_a, p.cpc_b) AS premiere_annee
            FROM paires_cpc p
        ) t
        GROUP BY famille_id, annee
    """)
    con.execute("""
        CREATE TEMP TABLE nouveaute AS
        SELECT e.entite_id, e.entite_type, e.annee,
               coalesce(p.panels_erc_candidats, []::VARCHAR[]) AS panels_erc_candidats,
               count(DISTINCT e.famille_id) AS nb_familles_avec_combinaison_cpc,
               count(DISTINCT e.famille_id) FILTER (WHERE n.a_combinaison_inedite)
                   AS nb_familles_combinaison_inedite,
               count(DISTINCT e.famille_id) FILTER (WHERE n.a_combinaison_inedite)::DOUBLE
                   / nullif(count(DISTINCT e.famille_id), 0) AS part_familles_combinaison_inedite
        FROM familles_entites e
        JOIN nouveaute_famille n USING (famille_id, annee)
        LEFT JOIN panels_familles p USING (famille_id)
        GROUP BY ALL
    """)

    pays_fr = pays_list_sql(PAYS_FR)
    con.execute(f"""
        CREATE TEMP TABLE paires_pays_acteurs AS
        SELECT DISTINCT d.famille_id, df.annee,
               CASE WHEN upper(trim(i.pays_source)) IN ({pays_fr}) THEN 'FR'
                    ELSE upper(trim(i.pays_source)) END AS pays_inventeur,
               CASE WHEN upper(trim(a.pays_source)) IN ({pays_fr}) THEN 'FR'
                    ELSE upper(trim(a.pays_source)) END AS pays_deposant
        FROM acteurs i
        JOIN acteurs a USING (famille_id)
        JOIN dates_familles df USING (famille_id)
        JOIN france d USING (famille_id)
        WHERE i.role = 'inventeur' AND a.role = 'deposant'
          AND i.pays_source IS NOT NULL AND trim(i.pays_source) <> ''
          AND a.pays_source IS NOT NULL AND trim(a.pays_source) <> ''
    """)
    con.execute("""
        CREATE TEMP TABLE inventeurs AS
        SELECT e.entite_id, e.entite_type, e.annee, pairs.pays_inventeur, pairs.pays_deposant,
               coalesce(p.panels_erc_candidats, []::VARCHAR[]) AS panels_erc_candidats,
               count(DISTINCT e.famille_id) AS nb_familles
        FROM familles_entites e
        JOIN paires_pays_acteurs pairs USING (famille_id, annee)
        LEFT JOIN panels_familles p USING (famille_id)
        GROUP BY ALL
    """)

    for table, filename in (
        ("science_panels", "brevets_science_panels.parquet"),
        ("portee", "brevets_portee.parquet"),
        ("technologies", "brevets_technologies.parquet"),
        ("technologies_panels", "brevets_technologies_panels.parquet"),
        ("nouveaute", "brevets_nouveaute.parquet"),
        ("inventeurs", "brevets_inventeurs.parquet"),
    ):
        con.execute(f"COPY {table} TO ? (FORMAT PARQUET, COMPRESSION ZSTD)",
                    [str(resultat / filename)])
    return {
        "nb_familles_source_avec_date": con.execute(
            "SELECT count(*) FROM familles_source").fetchone()[0],
        "nb_familles_france_sans_inventeur_ou_deposant_pays": con.execute("""
            SELECT count(DISTINCT f.famille_id) FROM france f
            ANTI JOIN paires_pays_acteurs p USING (famille_id)
        """).fetchone()[0],
        "nb_combinaisons_cpc_inedites": con.execute("""
            SELECT count(*) FROM (SELECT DISTINCT cpc_a, cpc_b, annee FROM paires_cpc p
                                  WHERE NOT EXISTS (
                                      SELECT 1 FROM paires_cpc old
                                      WHERE old.cpc_a = p.cpc_a AND old.cpc_b = p.cpc_b
                                        AND old.annee < p.annee))
        """).fetchone()[0],
        "alignement_science_technologie": _calculer_alignement_science_technologie(
            resultat, data_dir
        ),
    }


def _calculer_alignement_science_technologie(resultat, data_dir):
    """Compare les RTA scientifiques et technologiques quand les effectifs biblio existent."""
    data_dir = Path(data_dir)
    fichier = data_dir / "indicateurs" / f"{NOMENCLATURE_DISCIPLINAIRE}_effectifs.parquet"
    if not fichier.is_file():
        return {"statut": "indisponible", "motif": "Effectifs bibliométriques par panel absents."}
    bibliometrie = fichier.as_posix()
    with duckdb.connect() as con:
        colonnes_fichier = {
            row[0] for row in con.execute(
                "DESCRIBE SELECT * FROM read_parquet(?)", [bibliometrie]
            ).fetchall()
        }
        attendues = {
            "entite_id", "entite_type", "annee_publication", "discipline_code",
            "nb_articles", "perimetre", "nomenclature_disciplinaire",
        }
        if not attendues <= colonnes_fichier:
            return {"statut": "indisponible", "motif": "Schéma bibliométrique incomplet."}
        con.execute(f"""
            CREATE TEMP TABLE biblio AS
            SELECT entite_id, entite_type, annee_publication AS annee, discipline_code,
                   nb_articles
            FROM read_parquet('{bibliometrie}')
            WHERE perimetre = 'toutes_revues_openalex'
              AND nomenclature_disciplinaire = '{NOMENCLATURE_DISCIPLINAIRE}'
              AND discipline_code IS NOT NULL
        """)
        con.execute("""
            CREATE TEMP TABLE science_entite AS
            SELECT entite_id, entite_type, annee, sum(nb_articles) AS nb_publications
            FROM biblio GROUP BY 1, 2, 3
        """)
        con.execute("""
            CREATE TEMP TABLE science_france AS
            SELECT annee, discipline_code, sum(nb_articles) AS nb_publications_france_panel
            FROM biblio WHERE entite_type = 'pays' AND entite_id = 'FR' GROUP BY 1, 2
        """)
        con.execute("""
            CREATE TEMP TABLE science_france_total AS
            SELECT annee, sum(nb_articles) AS nb_publications_france
            FROM biblio WHERE entite_type = 'pays' AND entite_id = 'FR' GROUP BY 1
        """)
        con.execute(f"""
            CREATE TEMP TABLE alignement AS
            SELECT t.entite_id, t.entite_type, t.annee, t.discipline_code,
                   b.nb_articles AS nb_publications,
                   s.nb_publications AS nb_publications_entite,
                   f.nb_publications_france_panel, ft.nb_publications_france,
                   t.nb_familles_panel AS nb_familles_brevets,
                   t.nb_familles_classees AS nb_familles_brevets_entite,
                   t.rta_france AS specialisation_technologique,
                   (b.nb_articles::DOUBLE / nullif(s.nb_publications, 0))
                     / nullif(f.nb_publications_france_panel::DOUBLE
                              / nullif(ft.nb_publications_france, 0), 0)
                     AS specialisation_scientifique
            FROM read_parquet('{(Path(resultat) / "brevets_technologies_panels.parquet").as_posix()}') t
            JOIN biblio b USING (entite_id, entite_type, annee, discipline_code)
            JOIN science_entite s USING (entite_id, entite_type, annee)
            JOIN science_france f USING (annee, discipline_code)
            JOIN science_france_total ft USING (annee)
        """)
        con.execute("COPY alignement TO ? (FORMAT PARQUET, COMPRESSION ZSTD)",
                    [str(Path(resultat) / "brevets_alignement.parquet")])
        lignes = con.execute("SELECT count(*) FROM alignement").fetchone()[0]
    return {"statut": "disponible" if lignes else "indisponible", "nb_lignes": lignes}


def _calculer_impact_publications(resultat, data_dir, normalise):
    """Relie les références bibliographiques aux works OpenAlex par DOI unique."""
    resultat, data_dir, normalise = map(Path, (resultat, data_dir, normalise))
    works_dir = data_dir / "works"
    work_inst_dir = data_dir / "work_inst"
    work_files = sorted(works_dir.glob("*.parquet"))
    if not work_files:
        return {"statut": "indisponible", "motif": "Extraction OpenAlex absente."}

    works_glob = (works_dir / "*.parquet").as_posix()
    work_inst_glob = (work_inst_dir / "*.parquet").as_posix()
    with duckdb.connect() as con:
        colonnes = {
            row[0] for row in con.execute(
                "DESCRIBE SELECT * FROM read_parquet(?)", [works_glob]
            ).fetchall()
        }
        if "doi" not in colonnes:
            return {
                "statut": "indisponible",
                "motif": "DOI absent des fichiers OpenAlex existants; relancer extract_works() pour les mettre à jour.",
            }

        topics = load_mapping(TOPICS_PATH)[["topic_id", "discipline_code"]].dropna()
        con.register("topics_df", topics)
        con.execute("CREATE TEMP TABLE topics AS SELECT * FROM topics_df")
        con.execute(f"""
            CREATE TEMP TABLE works AS
            SELECT DISTINCT work_id, year::INTEGER AS annee, upper(topic_id) AS topic_id,
                   regexp_replace(lower(trim(doi)), '^https?://(dx\\.)?doi\\.org/', '') AS doi,
                   countries
            FROM read_parquet('{works_glob}')
        """)
        con.execute("""
            CREATE TEMP TABLE dois_openalex_uniques AS
            SELECT doi, min(work_id) AS work_id
            FROM works
            WHERE doi IS NOT NULL AND trim(doi) <> ''
            GROUP BY doi
            HAVING count(DISTINCT work_id) = 1
        """)
        liens_path = (normalise / "brevets_liens_publications.parquet").as_posix()
        con.execute(f"""
            CREATE TEMP TABLE work_familles AS
            SELECT DISTINCT w.work_id, l.famille_id
            FROM read_parquet('{liens_path}') l
            JOIN dois_openalex_uniques w ON w.doi = l.doi
            WHERE l.famille_id IS NOT NULL
        """)
        pays_fr = pays_list_sql(PAYS_FR)
        con.execute(f"""
            CREATE TEMP TABLE work_entites AS
            SELECT DISTINCT w.work_id, 'pays' AS entite_type, 'FR' AS entite_id
            FROM works w
            WHERE list_bool_or(list_transform(coalesce(w.countries, []::VARCHAR[]),
                                               c -> upper(c) IN ({pays_fr})))
        """)
        lineage_files = [data_dir / "institutions.parquet", data_dir / "inst_lineage.parquet"]
        if all(path.is_file() for path in lineage_files) and any(work_inst_dir.glob("*.parquet")):
            apply_lineage_cuts(con, data_dir, LINEAGE_CUTS, table="lin_ok")
            exclusions = pays_list_sql([ror.split("/")[-1] for ror in ETAB_EXCLUDE]) or "NULL"
            con.execute(f"""
                CREATE TEMP TABLE cible AS
                SELECT DISTINCT l.inst_id, l.anc_ror AS entite_id
                FROM lin_ok l
                JOIN institutions i ON i.inst_id = l.anc_inst_id
                WHERE l.anc_ror IS NOT NULL AND l.anc_ror <> ''
                  AND i.country_code IN ({pays_fr})
                  AND l.anc_ror NOT IN ({exclusions})
            """)
            con.execute(f"""
                INSERT INTO work_entites
                SELECT DISTINCT wi.work_id, 'etablissement', c.entite_id
                FROM read_parquet('{work_inst_glob}') wi JOIN cible c USING (inst_id)
            """)
        con.execute("""
            CREATE TEMP TABLE impact AS
            SELECT e.entite_type, e.entite_id, w.annee, t.discipline_code,
                   count(DISTINCT w.work_id) AS nb_publications,
                   count(DISTINCT w.work_id) FILTER (WHERE f.work_id IS NOT NULL)
                       AS nb_publications_avec_brevet,
                   count(DISTINCT f.famille_id) AS nb_familles_avec_lien_bibliographique,
                   count(DISTINCT w.work_id) FILTER (WHERE f.work_id IS NOT NULL)::DOUBLE
                       / nullif(count(DISTINCT w.work_id), 0) AS part_publications_avec_brevet
            FROM work_entites e
            JOIN works w USING (work_id)
            JOIN topics t USING (topic_id)
            LEFT JOIN work_familles f USING (work_id)
            GROUP BY 1, 2, 3, 4
        """)
        con.execute("COPY impact TO ? (FORMAT PARQUET, COMPRESSION ZSTD)",
                    [str(resultat / "brevets_publications.parquet")])
        controles = {
            "statut": "disponible",
            "nb_works": con.execute("SELECT count(DISTINCT work_id) FROM works").fetchone()[0],
            "nb_dois_openalex_uniques": con.execute(
                "SELECT count(*) FROM dois_openalex_uniques").fetchone()[0],
            "nb_dois_openalex_ambigus": con.execute("""
                SELECT count(*) FROM (
                    SELECT doi FROM works WHERE doi IS NOT NULL
                    GROUP BY doi HAVING count(DISTINCT work_id) > 1
                )
            """).fetchone()[0],
            "nb_familles_science_appariees": con.execute(
                "SELECT count(DISTINCT famille_id) FROM work_familles").fetchone()[0],
            "etablissements_inclus": "cible" in {
                row[0] for row in con.execute("SHOW TABLES").fetchall()
            },
        }
    return controles


def _calculer_brevets(normalise, rattachement, data_dir=DATA_DIR):
    """Calcule les indicateurs science-brevet à partir des entrées complètes."""
    normalise, rattachement, data_dir = map(Path, (normalise, rattachement, data_dir))
    sortie = data_dir / "innovation" / "brevets" / "indicateurs"
    meta_normalise = json.loads((normalise / "brevets_normalisation_meta.json").read_text(encoding="utf-8"))
    meta_ratt = json.loads((rattachement / "brevets_rattachement_meta.json").read_text(encoding="utf-8"))
    if meta_ratt.get("regle_rattachement") != REGLE_RATTACHEMENT:
        raise ValueError(f"Rattachement calculé avec une autre règle ({meta_ratt.get('regle_rattachement')}, "
                         f"attendu {REGLE_RATTACHEMENT}) : relancer compute_brevets, qui le recalcule")
    if meta_ratt["source_normalisation"] != meta_normalise["source"]:
        raise ValueError("Rattachement et normalisation issus de sources différentes")
    fichiers = {}
    for nom in ("familles", "acteurs", "membres", "cpc", "liens_publications"):
        path = normalise / f"brevets_{nom}.parquet"
        if not path.is_file() or meta_normalise.get("empreintes_tables", {}).get(nom) != _empreinte(path):
            raise ValueError(f"Table normalisée absente ou incohérente : {path}")
        fichiers[nom] = path
    fichier_entites = rattachement / "brevets_deposants_entites.parquet"
    if (not fichier_entites.is_file()
            or meta_ratt.get("empreintes_tables", {}).get("brevets_deposants_entites") != _empreinte(fichier_entites)
            or meta_ratt.get("acteurs_sha256") != _empreinte(fichiers["acteurs"])):
        raise ValueError("Rattachement absent ou incohérent : relancer rattacher_deposants")
    panels_cpc, sous_domaines_absents = _correspondance_cpc()
    sortie.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="brevets_indicateurs_", dir=sortie.parent) as tmp:
        resultat = Path(tmp) / "resultat"
        resultat.mkdir()
        with duckdb.connect() as con:
            for nom, path in fichiers.items():
                con.read_parquet(str(path)).create_view(nom)
            con.read_parquet(str(fichier_entites)).create_view("rattachements")
            con.register("panels_cpc", panels_cpc)
            con.execute("""
                CREATE TEMP TABLE dates_familles AS
                SELECT famille_id, year(min(try_cast(substr(date_depot, 1, 10) AS DATE)))::INTEGER AS annee
                FROM membres WHERE famille_id IS NOT NULL GROUP BY famille_id
            """)
            con.register("pays_fr", pd.DataFrame({"pays": list(PAYS_FR)}))
            con.execute("""
                CREATE TEMP TABLE france AS
                SELECT DISTINCT a.famille_id, d.annee
                FROM acteurs a JOIN dates_familles d USING (famille_id)
                WHERE a.role = 'deposant' AND upper(a.pays_source) IN (SELECT pays FROM pays_fr)
                  AND d.annee IS NOT NULL
            """)
            con.execute("""
                CREATE TEMP TABLE familles_entites AS
                SELECT famille_id, annee, 'FR' AS entite_id, 'pays' AS entite_type FROM france
                UNION
                SELECT DISTINCT f.famille_id, f.annee, r.entite_id, r.entite_type
                FROM france f JOIN rattachements r USING (famille_id) WHERE r.entite_id IS NOT NULL
            """)
            # Les liens scanR sont utilisés tels quels : leur nature exacte (citation ou autre) reste à confirmer.
            con.execute("""
                CREATE TEMP TABLE dois AS
                SELECT DISTINCT famille_id, doi
                FROM liens_publications
                WHERE famille_id IS NOT NULL AND doi IS NOT NULL
            """)
            # Une famille peut être rattachée à plusieurs panels candidats ; toute
            # ventilation par panel qui répète son compte est non additive.
            con.execute("""
                CREATE TEMP TABLE panels_familles AS
                SELECT c.famille_id, list_sort(list(DISTINCT p.discipline_code)) AS panels_erc_candidats
                FROM cpc c JOIN panels_cpc p ON upper(trim(c.ss_classe)) = upper(p.cpc_subclass)
                WHERE c.famille_id IS NOT NULL GROUP BY c.famille_id
            """)
            con.execute("""
                CREATE TEMP TABLE base AS
                SELECT e.*, NULL::VARCHAR AS cpc_code,
                       coalesce(p.panels_erc_candidats, []::VARCHAR[]) AS panels_erc_candidats
                FROM familles_entites e LEFT JOIN panels_familles p USING (famille_id)
                UNION ALL
                SELECT DISTINCT e.*, c.ss_classe AS cpc_code,
                       coalesce(p.panels_erc_candidats, []::VARCHAR[]) AS panels_erc_candidats
                FROM familles_entites e JOIN cpc c USING (famille_id)
                LEFT JOIN panels_familles p USING (famille_id)
            """)
            con.execute("""
                CREATE TEMP TABLE effectifs AS
                SELECT b.entite_id, b.entite_type, b.annee, b.cpc_code, b.panels_erc_candidats,
                       count(DISTINCT b.famille_id) AS nb_familles,
                       count(DISTINCT b.famille_id) FILTER (WHERE d.doi IS NOT NULL) AS nb_familles_avec_science,
                       count(DISTINCT d.doi) AS nb_dois
                FROM base b LEFT JOIN dois d USING (famille_id)
                GROUP BY 1,2,3,4,5
            """)
            con.execute("""
                CREATE TEMP TABLE reference_france AS
                SELECT b.annee, count(DISTINCT b.famille_id) AS nb_familles,
                       count(DISTINCT b.famille_id) FILTER (WHERE d.doi IS NOT NULL) AS nb_familles_avec_science
                FROM base b LEFT JOIN dois d USING (famille_id)
                WHERE b.entite_id = 'FR' AND b.cpc_code IS NULL GROUP BY b.annee
            """)
            con.execute("""
                CREATE TEMP TABLE science_sortie AS
                SELECT e.*,
                       CASE WHEN e.cpc_code IS NULL THEN 'toutes_cpc' ELSE 'sous_classe_cpc' END AS perimetre,
                       e.nb_familles_avec_science::DOUBLE / nullif(e.nb_familles, 0) AS taux_science,
                       e.nb_dois::DOUBLE / nullif(e.nb_familles_avec_science, 0) AS intensite_npr,
                       (e.nb_familles_avec_science::DOUBLE / nullif(f.nb_familles_avec_science, 0))
                           / nullif(e.nb_familles::DOUBLE / nullif(f.nb_familles, 0), 0) AS rsi,
                       f.nb_familles AS nb_familles_reference,
                       f.nb_familles_avec_science AS nb_familles_avec_science_reference,
                       'provisoire' AS statut
                FROM effectifs e JOIN reference_france f ON f.annee = e.annee
            """)
            controles_complementaires = _calculer_indicateurs_complementaires(
                con, resultat, data_dir
            )
            controles_impact_publications = _calculer_impact_publications(
                resultat, data_dir, normalise
            )
            controles = {
                "familles_sans_date": con.execute(
                    "SELECT count(*) FROM familles f LEFT JOIN dates_familles d USING(famille_id) WHERE d.annee IS NULL"
                ).fetchone()[0],
                "familles_france_avec_date": con.execute("SELECT count(*) FROM france").fetchone()[0],
                "familles_france_avec_panels_candidats": con.execute(
                    "SELECT count(*) FROM france f JOIN panels_familles p USING (famille_id)"
                ).fetchone()[0],
                "cpc_france_sans_correspondance": dict(con.execute("""
                    SELECT c.ss_classe, count(DISTINCT c.famille_id)
                    FROM cpc c JOIN france f USING (famille_id)
                    ANTI JOIN panels_cpc p ON upper(trim(c.ss_classe)) = upper(p.cpc_subclass)
                    GROUP BY c.ss_classe ORDER BY c.ss_classe
                """).fetchall()),
                "sous_domaines_sans_topic_erc": sous_domaines_absents,
                "correspondance_cpc": {"fichier": str(BREVETS_CPC_TOPICS_PATH),
                                       "sha256": _empreinte(Path(BREVETS_CPC_TOPICS_PATH))},
                "topics_erc": {"fichier": str(TOPICS_PATH), "sha256": _empreinte(Path(TOPICS_PATH))},
            }
            controles.update(controles_complementaires)
            controles["impact_publications"] = controles_impact_publications
            if not controles["familles_france_avec_date"]:
                raise ValueError("Aucune famille avec déposant français et date de dépôt valide")
            con.execute("COPY science_sortie TO ? (FORMAT PARQUET, COMPRESSION ZSTD)",
                        [str(resultat / "brevets_science.parquet")])
            annees_source = [row[0] for row in con.execute(
                "SELECT DISTINCT annee FROM france ORDER BY annee"
            ).fetchall()]
            for fichier in list(resultat.glob("*.parquet")):
                filtre = fichier.with_suffix(".filtre.parquet")
                con.read_parquet(str(fichier)).filter(
                    f"annee BETWEEN {int(ANNEE_MIN)} AND {int(ANNEE_MAX)}"
                ).write_parquet(str(filtre), compression="zstd")
                filtre.replace(fichier)
        meta = {
            "source_scanr": meta_normalise["source"], "controles": controles,
            "annees_provisoires": [
                annee for annee in annees_source[-2:] if ANNEE_MIN <= annee <= ANNEE_MAX
            ],
            "methode": [
                f"Années publiées : de {ANNEE_MIN} à {ANNEE_MAX} ; historique conservé pour les calculs.",
                "France : familles ayant au moins un déposant de France ou d'outre-mer ; comptage entier.",
                "Année : première date de dépôt disponible dans la famille, pas une date de priorité.",
                "INN-1.1 : une famille est reliée à la littérature si ScanR fournit une référence avec DOI valide.",
                "Les DOI absents ou invalides sont exclus ; les références ne démontrent pas un transfert causal.",
                "INN-1.2 : publications OpenAlex reliées par DOI unique, comptées par établissement, année et panel ERC.",
                "La part de publications reliées à une famille brevet a pour dénominateur les works OpenAlex extraits et classés dans la même cellule.",
                "Un DOI commun ne prouve pas une citation ; les DOI OpenAlex ambigus sont exclus et comptabilisés.",
                "INN-1.3 : les spécialisations technologique CPC et scientifique par panel ERC sont rapportées aux parts France.",
                "RSI : taux de la catégorie divisé par le taux de l'ensemble des familles France de l'année.",
                "Panels ERC candidats : union des panels des topics de tous les sous-domaines OpenAlex "
                "associés aux sous-classes CPC de la famille ; tous rangs et niveaux de confiance confondus.",
                "Les panneaux candidats peuvent être multiples ; les comptes ventilés par panel ne sont pas additifs.",
                "INN-1.3/2.3 : RTA et croissances sur cinq ans sont calculés dans le périmètre observé de l'export ScanR.",
                "INN-2.2 : plusieurs offices distincts sont un proxy de portée, sans assimiler un office régional à un pays.",
                "INN-2.4 : combinaison CPC inédite signifie première observation dans l'historique de l'export.",
                "INN-3.1 : pays des inventeurs et déposants sont comparés au niveau famille; familles multi-pays non additives.",
                "INN-2.1 non calculé : l'entrée normalisée ne contient pas les citations reçues par famille.",
                "INN-3.2 non calculé : le type organisation/personne ne suffit pas à classifier public/privé.",
            ],
        }
        (resultat / "brevets_meta.json").write_text(json.dumps(meta, ensure_ascii=False, indent=2) + "\n",
                                                    encoding="utf-8")
        sortie.mkdir(parents=True, exist_ok=True)
        for fichier in resultat.iterdir():
            fichier.replace(sortie / fichier.name)
        for ancien in ("brevets_oa.parquet", "brevets_oa_detail.parquet", "brevets_reference_oa.parquet"):
            chemin = sortie / ancien
            if chemin.exists():
                chemin.unlink()
    return meta


def compute_brevets(data_dir=DATA_DIR, ref_dir=REFERENTIEL_DIR, verbose=True):
    """Télécharge et calcule les indicateurs science-brevet pour le snapshot."""
    data_dir = Path(data_dir)
    export = Path(PATENTS_DIR) / PATENTS_SCANR_URL.rsplit("/", 1)[-1]
    telecharger(PATENTS_SCANR_URL, export, verbose=verbose)
    dossier = data_dir / "innovation" / "brevets"
    normalise, rattachement = dossier / "normalise", dossier / "rattachement"
    sortie = dossier / "indicateurs"
    if normalise.exists():
        meta = json.loads((normalise / "brevets_normalisation_meta.json").read_text(encoding="utf-8"))
        if meta["source"]["sha256"] != _empreinte(export):
            raise ValueError("Export différent de la normalisation existante : utiliser un autre dossier de données")
        for nom, empreinte in meta["empreintes_tables"].items():
            path = normalise / f"brevets_{nom}.parquet"
            if not path.is_file() or _empreinte(path) != empreinte:
                raise ValueError(f"Normalisation incomplète ou incohérente : {path}")
    else:
        normaliser_export(export, normalise)
    # Rattachement : résultat intermédiaire, réutilisé s'il est à jour ; sinon (autre règle de
    # rattachement, entrées modifiées, dossier incomplet) supprimé et recalculé automatiquement
    if rattachement.exists():
        f_meta = rattachement / "brevets_rattachement_meta.json"
        meta = json.loads(f_meta.read_text(encoding="utf-8")) if f_meta.is_file() else {}
        references = _references(ref_dir)
        lineage = [data_dir / "institutions.parquet", data_dir / "inst_lineage.parquet"]
        if any(p.is_file() for p in lineage) and not all(p.is_file() for p in lineage):
            raise FileNotFoundError("Lignée OpenAlex incomplète : institutions et inst_lineage sont requis ensemble")
        if all(p.is_file() for p in lineage):
            references += lineage
        if meta.get("regle_rattachement") != REGLE_RATTACHEMENT:
            motif = f"règle de rattachement {meta.get('regle_rattachement')} (attendue : {REGLE_RATTACHEMENT})"
        elif (meta.get("acteurs_sha256") != _empreinte(normalise / "brevets_acteurs.parquet")
              or meta.get("lignee_openalex_disponible") != all(p.is_file() for p in lineage)
              or any((meta.get("empreintes_entrees") or {}).get(str(p)) != _empreinte(p) for p in references)):
            motif = "entrées modifiées (déposants, référentiels ou lignée)"
        else:
            motif = None
        if motif:
            if verbose:
                print(f"Brevets : rattachement existant périmé ({motif}) : recalculé -> {rattachement}")
            shutil.rmtree(rattachement)
    if not rattachement.exists():
        rattacher_deposants(normalise, rattachement, ref_dir, data_dir)
    meta = _calculer_brevets(normalise, rattachement, data_dir)
    return {"dossier": str(sortie), "controles": meta["controles"], "source_scanr": meta["source_scanr"]}
