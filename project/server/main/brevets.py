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
from .common import telecharger
from .config import (DATA_DIR, NOMENCLATURE_DISCIPLINAIRE, PATENTS_DIR, PATENTS_SCANR_URL, PAYS_FR,
                     REFERENTIEL_DIR)
from .disciplines import disciplines_path
from .openalex_s3 import extract_file, out_name, readable_url, run_files, short_id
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


def _empreintes_extraction(dossier, noms):
    return {rep: {nom: _empreinte(dossier / rep / nom) for nom in noms}
            for rep in ("reference", "appariements")}


def extraire_publications_oa(normalise, data_dir=DATA_DIR, nomenclature=NOMENCLATURE_DISCIPLINAIRE,
                             workers=8, verbose=True):
    """Relit tous les works du snapshot : référence mondiale et DOI liés aux brevets."""
    if nomenclature != "panel_erc":
        raise ValueError("Le NOAI brevets nécessite la nomenclature panel_erc")
    normalise, data_dir = Path(normalise), Path(data_dir)
    liens = normalise / "brevets_liens_publications.parquet"
    meta_path = normalise / "brevets_normalisation_meta.json"
    manifest_path = data_dir / "works_manifest.json"
    mapping = disciplines_path(nomenclature, data_dir)
    for path in (liens, meta_path, manifest_path, mapping):
        if not path.is_file():
            raise FileNotFoundError(f"Entrée requise absente : {path}")
    meta = json.loads(meta_path.read_text(encoding="utf-8"))
    if meta.get("empreintes_tables", {}).get("liens_publications") != _empreinte(liens):
        raise ValueError("Liens brevets incohérents avec les métadonnées : relancer la normalisation")
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    if not manifest.get("date") or not manifest.get("source") or not manifest.get("files"):
        raise ValueError("Manifest OpenAlex incomplet : date, source et fichiers sont requis")
    urls = [f["url"] for f in manifest["files"]]
    noms = [out_name(url) for url in urls]
    if len(set(noms)) != len(noms):
        raise ValueError("Manifest OpenAlex : noms de fichiers extraits non uniques")
    dossier = data_dir / "innovation" / "brevets_openalex"
    dossier.mkdir(parents=True, exist_ok=True)
    ref_dir, matchs_dir = dossier / "reference", dossier / "appariements"
    ref_dir.mkdir(exist_ok=True)
    matchs_dir.mkdir(exist_ok=True)
    config = {
        "snapshot": manifest["date"], "source": manifest["source"],
        "manifest_sha256": _empreinte(manifest_path), "liens_sha256": _empreinte(liens),
        "mapping_sha256": _empreinte(mapping), "nomenclature": nomenclature,
        "types": ["article", "review"], "version": 1,
    }
    config_path = dossier / "extraction.json"
    if config_path.exists():
        if json.loads(config_path.read_text(encoding="utf-8")) != config:
            raise ValueError("Extraction OpenAlex incompatible avec les entrées : utiliser un nouveau dossier")
    else:
        if any(ref_dir.iterdir()) or any(matchs_dir.iterdir()):
            raise ValueError("Extraction OpenAlex sans métadonnées : utiliser un nouveau dossier")
        config_path.write_text(json.dumps(config, ensure_ascii=False, indent=2), encoding="utf-8")
    for repertoire in (ref_dir, matchs_dir):
        inconnus = {p.name for p in repertoire.glob("*.parquet")} - set(noms)
        if inconnus:
            raise ValueError(f"Fichiers OpenAlex étrangers au manifest dans {repertoire} : {sorted(inconnus)}")
    empreintes_path = dossier / "empreintes.json"
    if empreintes_path.exists():
        attendu = json.loads(empreintes_path.read_text(encoding="utf-8"))
        if (any(not (dossier / rep / nom).is_file() for rep in ("reference", "appariements") for nom in noms)
                or attendu != _empreintes_extraction(dossier, noms)):
            raise ValueError("Extraction OpenAlex incohérente avec ses empreintes")
    with duckdb.connect() as con:
        dois = con.execute("SELECT DISTINCT doi FROM read_parquet(?) WHERE doi IS NOT NULL", [str(liens)]).df()

    def extraire(url):
        nom = out_name(url)
        ref, apparie = ref_dir / nom, matchs_dir / nom
        if ref.exists() and apparie.exists():
            return {}
        fichier = readable_url(url).replace("'", "''")
        sql = f"""
            SELECT {short_id('id')} AS work_id, publication_year::INTEGER AS annee_publication,
                   {short_id('primary_topic.id')} AS topic_id, open_access.is_oa AS est_oa,
                   lower(regexp_replace(trim(doi), '^(?i)(https?://)?(dx[.])?doi[.]org/', '')) AS doi
            FROM read_parquet('{fichier}')
            WHERE type IN ('article', 'review')
              AND NOT coalesce(is_retracted, false) AND NOT coalesce(is_paratext, false)
        """
        sorties = {}
        if not ref.exists():
            sorties[ref] = """SELECT annee_publication, topic_id, count(*) AS nb_total,
                                      count(*) FILTER (WHERE est_oa IS TRUE) AS nb_oa,
                                      count(*) FILTER (WHERE est_oa IS NOT NULL) AS nb_statut_connu
                               FROM t GROUP BY 1, 2"""
        if not apparie.exists():
            sorties[apparie] = "SELECT * FROM t WHERE doi IN (SELECT doi FROM dois)"
        return extract_file(url, sql, sorties, prepare=lambda con: con.register("dois", dois))

    res = run_files(urls, extraire, workers=workers, verbose=verbose)
    if res["erreurs"]:
        raise RuntimeError(f"Extraction OpenAlex incomplète ({len(res['erreurs'])} fichiers) : {res['erreurs']}")
    if any(not (ref_dir / n).exists() or not (matchs_dir / n).exists() for n in noms):
        raise RuntimeError("Extraction OpenAlex incomplète : fichiers manquants")
    for path, attendu in ((liens, config["liens_sha256"]), (mapping, config["mapping_sha256"]),
                          (manifest_path, config["manifest_sha256"])):
        if _empreinte(path) != attendu:
            raise RuntimeError(f"Entrée modifiée pendant l'extraction : {path}")
    if not empreintes_path.exists():
        with tempfile.TemporaryDirectory(prefix="empreintes_", dir=dossier) as tmp:
            temporaire = Path(tmp) / "empreintes.json"
            temporaire.write_text(json.dumps(_empreintes_extraction(dossier, noms), ensure_ascii=False, indent=2),
                                  encoding="utf-8")
            temporaire.rename(empreintes_path)
    return {"dossier": str(dossier), "snapshot": manifest["date"], "fichiers": len(noms)}


def _calculer_brevets(normalise, rattachement, data_dir=DATA_DIR,
                     nomenclature=NOMENCLATURE_DISCIPLINAIRE):
    """Calcule les effectifs et indices science-brevet à partir des entrées complètes."""
    if nomenclature != "panel_erc":
        raise ValueError("Le NOAI brevets nécessite la nomenclature panel_erc")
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
    extraction = data_dir / "innovation" / "brevets_openalex"
    config = json.loads((extraction / "extraction.json").read_text(encoding="utf-8"))
    manifest_path = data_dir / "works_manifest.json"
    mapping = disciplines_path(nomenclature, data_dir)
    if (config["manifest_sha256"] != _empreinte(manifest_path)
            or config["mapping_sha256"] != _empreinte(mapping)
            or config["liens_sha256"] != _empreinte(fichiers["liens_publications"])
            or config["nomenclature"] != nomenclature):
        raise ValueError("Extraction OpenAlex incompatible avec les entrées : relancer l'extraction")
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    noms = [out_name(item["url"]) for item in manifest["files"]]
    for rep in ("reference", "appariements"):
        existants = {p.name for p in (extraction / rep).glob("*.parquet")}
        if existants != set(noms) or not noms:
            raise ValueError(f"Extraction OpenAlex incomplète ou incohérente : {rep}")
    empreintes_path = extraction / "empreintes.json"
    if (not empreintes_path.is_file()
            or json.loads(empreintes_path.read_text(encoding="utf-8")) != _empreintes_extraction(extraction, noms)):
        raise ValueError("Extraction OpenAlex absente ou incohérente avec ses empreintes")
    sortie.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="brevets_indicateurs_", dir=sortie.parent) as tmp:
        resultat = Path(tmp) / "resultat"
        resultat.mkdir()
        with duckdb.connect() as con:
            for nom, path in fichiers.items():
                con.read_parquet(str(path)).create_view(nom)
            con.read_parquet(str(fichier_entites)).create_view("rattachements")
            con.read_parquet(str(mapping)).create_view("mapping")
            con.read_parquet([str(extraction / "reference" / n) for n in noms]).create_view("references_brutes")
            con.read_parquet([str(extraction / "appariements" / n) for n in noms]).create_view("appariements_bruts")
            if con.execute("""SELECT count(*) FROM (
                SELECT topic_id FROM mapping GROUP BY topic_id HAVING count(*) > 1)""").fetchone()[0]:
                raise ValueError("Mapping des disciplines : plusieurs lignes pour un topic")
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
                SELECT DISTINCT famille_id, coalesce(doi, lower(trim(doi_source))) AS doi
                FROM liens_publications WHERE famille_id IS NOT NULL AND doi_source IS NOT NULL
                  AND trim(doi_source) <> ''
            """)
            con.execute("""
                CREATE TEMP TABLE base AS
                SELECT e.*, NULL::VARCHAR AS cpc_code FROM familles_entites e
                UNION ALL
                SELECT DISTINCT e.*, c.ss_classe AS cpc_code
                FROM familles_entites e JOIN cpc c USING (famille_id)
            """)
            con.execute("""
                CREATE TEMP TABLE effectifs AS
                SELECT b.entite_id, b.entite_type, b.annee, b.cpc_code,
                       count(DISTINCT b.famille_id) AS nb_familles,
                       count(DISTINCT b.famille_id) FILTER (WHERE d.doi IS NOT NULL) AS nb_familles_avec_science,
                       count(DISTINCT d.doi) AS nb_dois
                FROM base b LEFT JOIN dois d USING (famille_id)
                GROUP BY 1,2,3,4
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
                FROM effectifs e JOIN effectifs f ON f.entite_id = 'FR' AND f.annee = e.annee
                     AND f.cpc_code IS NULL
            """)
            con.execute("""
                CREATE TEMP TABLE references_oa AS
                SELECT r.annee_publication, m.discipline_code,
                       sum(r.nb_total)::BIGINT AS nb_total,
                       sum(r.nb_statut_connu)::BIGINT AS nb_statut_connu,
                       sum(r.nb_oa)::BIGINT AS nb_oa
                FROM references_brutes r JOIN mapping m USING (topic_id)
                WHERE m.discipline_code IS NOT NULL AND r.annee_publication IS NOT NULL
                GROUP BY 1,2
            """)
            con.execute("""
                CREATE TEMP TABLE travaux_doi AS
                SELECT DISTINCT doi, work_id, annee_publication, topic_id, est_oa
                FROM appariements_bruts WHERE doi IS NOT NULL AND work_id IS NOT NULL
            """)
            con.execute("""
                CREATE TEMP TABLE publications AS
                SELECT doi, min(work_id) AS work_id, min(annee_publication) AS annee_publication,
                       min(topic_id) AS topic_id, bool_or(est_oa) AS est_oa
                FROM travaux_doi GROUP BY doi HAVING count(*) = 1
            """)
            con.execute("""
                CREATE TEMP TABLE citations AS
                SELECT DISTINCT e.entite_id, e.entite_type, e.annee, d.doi,
                       p.work_id, p.annee_publication, m.discipline_code, p.est_oa
                FROM familles_entites e JOIN dois d USING (famille_id)
                LEFT JOIN publications p USING (doi)
                LEFT JOIN mapping m ON p.topic_id = m.topic_id
            """)
            con.execute("""
                CREATE TEMP TABLE oa_detail AS
                SELECT c.entite_id, c.entite_type, c.annee, c.annee_publication, c.discipline_code,
                       count(*) AS nb_dois, count(*) FILTER (WHERE c.est_oa) AS nb_dois_oa,
                       r.nb_statut_connu AS reference_nb_total, r.nb_oa AS reference_nb_oa,
                       (count(*) FILTER (WHERE c.est_oa))::DOUBLE / nullif(count(*), 0)
                           / nullif(r.nb_oa::DOUBLE / nullif(r.nb_statut_connu, 0), 0) AS noai_discipline
                FROM citations c LEFT JOIN references_oa r
                     ON c.annee_publication = r.annee_publication AND c.discipline_code = r.discipline_code
                WHERE c.est_oa IS NOT NULL AND c.annee_publication IS NOT NULL AND c.discipline_code IS NOT NULL
                GROUP BY 1,2,3,4,5,8,9
            """)
            con.execute("""
                CREATE TEMP TABLE oa_agrege AS
                SELECT entite_id, entite_type, annee,
                       sum(nb_dois)::BIGINT AS nb_dois_classes_oa_connu,
                       sum(nb_dois_oa)::BIGINT AS nb_dois_oa,
                       CASE WHEN count(*) FILTER (WHERE reference_nb_total IS NULL OR reference_nb_oa IS NULL
                                                  OR reference_nb_oa = 0 OR reference_nb_total = 0) > 0
                            THEN NULL
                            ELSE sum(nb_dois_oa::DOUBLE * reference_nb_total / reference_nb_oa)
                                 / nullif(sum(nb_dois), 0) END AS noai
                FROM oa_detail GROUP BY 1,2,3
            """)
            con.execute("""
                CREATE TEMP TABLE couverture AS
                SELECT entite_id, entite_type, annee, count(*) AS nb_dois,
                       count(*) FILTER (WHERE work_id IS NOT NULL) AS nb_dois_apparies
                FROM citations GROUP BY 1,2,3
            """)
            con.execute("""
                CREATE TEMP TABLE oa_sortie AS
                SELECT e.entite_id, e.entite_type, e.annee,
                       coalesce(c.nb_dois, 0) AS nb_dois,
                       coalesce(c.nb_dois_apparies, 0) AS nb_dois_apparies,
                       coalesce(o.nb_dois_classes_oa_connu, 0) AS nb_dois_classes_oa_connu,
                       coalesce(o.nb_dois_oa, 0) AS nb_dois_oa, o.noai,
                       CASE WHEN o.noai IS NULL THEN 'indisponible' ELSE 'provisoire' END AS statut
                FROM effectifs e LEFT JOIN couverture c USING (entite_id, entite_type, annee)
                LEFT JOIN oa_agrege o USING (entite_id, entite_type, annee)
                WHERE e.cpc_code IS NULL
            """)
            controles = {
                "familles_sans_date": con.execute(
                    "SELECT count(*) FROM familles f LEFT JOIN dates_familles d USING(famille_id) WHERE d.annee IS NULL"
                ).fetchone()[0],
                "familles_france_avec_date": con.execute("SELECT count(*) FROM france").fetchone()[0],
                "doi_openalex_ambigus": con.execute(
                    "SELECT count(*) FROM (SELECT doi FROM travaux_doi GROUP BY doi HAVING count(*) > 1)"
                ).fetchone()[0],
                "oeuvres_reference": con.execute("SELECT sum(nb_total) FROM references_brutes").fetchone()[0],
            }
            if not controles["oeuvres_reference"]:
                raise ValueError("Le snapshot OpenAlex ne contient aucune publication dans le périmètre")
            if not controles["familles_france_avec_date"]:
                raise ValueError("Aucune famille avec déposant français et date de dépôt valide")
            for table, nom in (("science_sortie", "brevets_science"),
                               ("oa_sortie", "brevets_oa"), ("oa_detail", "brevets_oa_detail"),
                               ("references_oa", "brevets_reference_oa")):
                con.execute(f"COPY {table} TO ? (FORMAT PARQUET, COMPRESSION ZSTD)",
                            [str(resultat / f"{nom}.parquet")])
        meta = {
            "source_scanr": meta_normalise["source"], "openalex": config, "controles": controles,
            "methode": [
                "France : familles ayant au moins un déposant de France ou d'outre-mer ; comptage entier.",
                "Année : première date de dépôt disponible dans la famille, pas une date de priorité.",
                "Liens DOI scanR utilisés tels quels ; leur origine comme citation reste à confirmer.",
                "RSI : taux de la catégorie divisé par le taux de l'ensemble des familles France de l'année.",
                "NOAI : DOI distincts appariés, classés et au statut OA connu ; pondération par année de publication et panel ERC.",
                "Référence OA : articles et revues OpenAlex non rétractés, non paratextes, statut OA connu.",
                "Les DOI ambigus, absents, non classés ou au statut OA inconnu sont exclus du NOAI.",
            ],
        }
        (resultat / "brevets_meta.json").write_text(json.dumps(meta, ensure_ascii=False, indent=2) + "\n",
                                                    encoding="utf-8")
        sortie.mkdir(parents=True, exist_ok=True)
        for fichier in resultat.iterdir():
            fichier.replace(sortie / fichier.name)
    return meta


def compute_brevets(data_dir=DATA_DIR, ref_dir=REFERENTIEL_DIR,
                    nomenclature=NOMENCLATURE_DISCIPLINAIRE, workers=8, verbose=True):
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
    extraire_publications_oa(normalise, data_dir, nomenclature, workers, verbose)
    meta = _calculer_brevets(normalise, rattachement, data_dir, nomenclature)
    return {"dossier": str(sortie), "controles": meta["controles"], "snapshot": meta["openalex"]["snapshot"]}
