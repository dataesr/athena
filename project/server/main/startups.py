"""Indicateurs de créations annuelles de startups liées à l'ESR."""

import csv
import datetime as dt
import hashlib
import json
import re
import uuid
from collections import Counter
from pathlib import Path

import duckdb
import pandas as pd

from .affiliations import ENTITE_AVEC_COMPOSANTES, composantes_ror, etablissements_ror, rattacher_structures
from .config import (
    ANNEE_MAX,
    ANNEE_MIN,
    DATA_DIR,
    ODS_BASE_URL,
    REFERENTIEL_DIR,
    REFERENTIEL_SOURCE,
    STARTUPS_BPI_DATASET,
    STARTUPS_BPI_INFOS_DATASET,
    STARTUPS_BPI_TOPICS_PATH,
    STARTUPS_ESR_DATASET,
    TOPICS_PATH,
)
from .disciplines import load_mapping
from .referentiel import charger_referentiel
from .utils_ods import get_ods_data

ODS_DATASET = STARTUPS_ESR_DATASET
ODS_URL = f"{ODS_BASE_URL}/explore/dataset/{ODS_DATASET}/"
ANNEE_DEBUT = 2012
SIREN_PATTERN = re.compile(r"^\d{9}$")
SIRET_PATTERN = re.compile(r"^\d{14}$")
COLONNES_OBLIGATOIRES = {
    "siren_startup",
    "date_creation_startup",
    "structures_liees_id",
    "observation_etat",
    "incubateur_public_lib",
}
COLONNES_BPI = {"siren", "secteur", "secteur_deeptech", "deeptech", "eventdate"}
COLONNES_INFOS = {
    "technologies": "Technologies (nomenclature entreprises)",
    "activity_sectors": "Secteurs (nomenclature entreprises)",
    "activity_subsectors": "Sous-secteurs (nomenclature entreprises)",
}
COLONNES_LISTES = [*COLONNES_INFOS, "panels_erc_candidats"]
SECTEUR_NON_RENSEIGNE = "Non renseigné"


def _texte(value):
    return value.strip() if isinstance(value, str) and value.strip() else None


def _incubateur_renseigne(value):
    if isinstance(value, (list, tuple, set)):
        return any(_texte(item) for item in value)
    return bool(_texte(value))


def _sirets(value) -> set[str]:
    if isinstance(value, (list, tuple, set)):
        values = value
    elif isinstance(value, str):
        texte = value.strip()
        if texte.startswith("["):
            try:
                values = json.loads(texte)
            except json.JSONDecodeError:
                values = re.split(r"[|;,]", texte)
        else:
            values = re.split(r"[|;,]", texte)
    else:
        return set()
    return {
        texte
        for value in values
        if (texte := _texte(str(value).strip().strip("[]'\"")))
        and SIRET_PATTERN.fullmatch(texte)
    }


def _lignes_startups(frame):
    manquantes = COLONNES_OBLIGATOIRES.difference(frame.columns)
    if manquantes:
        raise ValueError(f"Colonnes startups ESR absentes : {sorted(manquantes)}")

    observation = pd.to_datetime(frame["observation_etat"], dayfirst=True, errors="coerce")
    observations = sorted({value.date().isoformat() for value in observation.dropna()})
    if not observations:
        raise ValueError("Aucune date d'observation valide dans observation_etat")

    sirens_absents = 0
    sirens_invalides = 0
    sirens = []
    for value in frame["siren_startup"]:
        texte = _texte(value) if isinstance(value, str) else None
        if not texte:
            sirens.append(None)
            sirens_absents += 1
        elif not SIREN_PATTERN.fullmatch(texte):
            sirens.append(None)
            sirens_invalides += 1
        else:
            sirens.append(texte)

    dates = pd.to_datetime(frame["date_creation_startup"], errors="coerce")
    annees = dates.dt.year
    dates_absentes = int(dates.isna().sum())
    lignes = pd.DataFrame({
        "siren": sirens,
        "annee": annees,
        "sirets": frame["structures_liees_id"].map(_sirets),
        "incubateur_public": frame["incubateur_public_lib"].map(_incubateur_renseigne),
    })
    lignes = lignes[lignes["siren"].notna()]

    enregistrements = []
    sirens_contradictoires = set()
    sirens_sans_date = set()
    for siren, groupe in lignes.groupby("siren", sort=True):
        annees_valides = sorted({int(value) for value in groupe["annee"].dropna()})
        if len(annees_valides) > 1:
            sirens_contradictoires.add(siren)
            continue
        if not annees_valides:
            sirens_sans_date.add(siren)
            continue
        enregistrements.append({
            "siren": siren,
            "annee": annees_valides[0],
            "sirets": sorted(set().union(*groupe["sirets"].tolist())),
            "incubateur_public": bool(groupe["incubateur_public"].any()),
        })

    controles = {
        "nb_enregistrements_source": len(frame),
        "nb_siren_absents": sirens_absents,
        "nb_siren_invalides": sirens_invalides,
        "nb_dates_creation_absentes": dates_absentes,
        "nb_siren_dates_contradictoires": len(sirens_contradictoires),
        "nb_siren_sans_date": len(sirens_sans_date),
        "nb_siren_avant_2012": sum(row["annee"] < ANNEE_DEBUT for row in enregistrements),
        "nb_siren_dates_apres_observation": sum(
            row["annee"] > dt.date.fromisoformat(observations[-1]).year for row in enregistrements
        ),
    }
    enregistrements = [
        row for row in enregistrements
        if ANNEE_DEBUT <= row["annee"] <= dt.date.fromisoformat(observations[-1]).year
    ]
    return enregistrements, observations, controles


def _ecrire_parquet(frame, path, listes_texte=()):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.connect() as con:
        con.register("frame", frame)
        colonnes = ", ".join(f'CAST("{col}" AS VARCHAR[]) AS "{col}"' for col in listes_texte)
        selection = f"SELECT * REPLACE ({colonnes}) FROM frame" if colonnes else "SELECT * FROM frame"
        con.execute(f"COPY ({selection}) TO '{path}' (FORMAT parquet, COMPRESSION zstd)")
    return path


def _source_hash(frame):
    values = pd.util.hash_pandas_object(frame.astype("string").fillna(""), index=False)
    return hashlib.sha256(values.values.tobytes()).hexdigest()


def empreinte_fichier(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as fichier:
        for bloc in iter(lambda: fichier.read(1024 * 1024), b""):
            digest.update(bloc)
    return digest.hexdigest()


def _secteurs_bpi(frame):
    manquantes = COLONNES_BPI.difference(frame.columns)
    if manquantes:
        raise ValueError(f"Colonnes startups BPI absentes : {sorted(manquantes)}")
    if frame.empty:
        raise ValueError(f"Le jeu ODS {STARTUPS_BPI_DATASET} ne contient aucun enregistrement")

    lignes = {}
    invalides = 0
    for row in frame.itertuples(index=False):
        siren = _texte(row.siren)
        if not siren or not SIREN_PATTERN.fullmatch(siren):
            invalides += 1
            continue
        deeptech = _texte(row.deeptech)
        if deeptech is not None and deeptech.lower() not in ("true", "false"):
            raise ValueError(f"Valeur deeptech BPI invalide pour le SIREN {siren}")
        valeurs = (_texte(row.secteur), _texte(row.secteur_deeptech),
                   None if deeptech is None else deeptech.lower() == "true")
        lignes.setdefault(siren, []).append(valeurs)

    par_siren = {}
    doublons = conflits = 0
    for siren, valeurs in lignes.items():
        if len(valeurs) > 1:
            doublons += 1
        if len(set(valeurs)) > 1:
            conflits += 1
            par_siren[siren] = (None, None, None, "conflit")
        else:
            par_siren[siren] = (*valeurs[0], "rattache")
    dates = pd.to_datetime(frame["eventdate"], errors="coerce")
    return par_siren, {
        "nb_lignes_bpi": len(frame),
        "nb_siren_bpi_invalides": invalides,
        "nb_siren_bpi_valides": len(lignes),
        "nb_siren_bpi_doublons": doublons,
        "nb_siren_bpi_conflits": conflits,
        "nb_dates_observation_invalides": int(dates.isna().sum()),
        "dates_observation": sorted({d.date().isoformat() for d in dates.dropna()}),
    }


def _liste_infos(value, colonne):
    if value is None or pd.isna(value) or not str(value).strip():
        return None
    value = str(value).strip()
    if not value.startswith("[") or not value.endswith("]"):
        raise ValueError(f"Liste BPI invalide dans {colonne} : {value!r}")
    contenu = value[1:-1].strip()
    if not contenu:
        return ()
    try:
        valeurs = next(csv.reader([contenu], skipinitialspace=True, strict=True))
    except csv.Error as exc:
        raise ValueError(f"Liste BPI invalide dans {colonne} : {value!r}") from exc
    valeurs = [v.strip().strip("'\"").strip() for v in valeurs]
    if any(not v for v in valeurs):
        raise ValueError(f"Liste BPI invalide dans {colonne} : {value!r}")
    return tuple(sorted(set(valeurs)))


def _correspondance_infos(path=STARTUPS_BPI_TOPICS_PATH, topics_path=TOPICS_PATH):
    disciplines = load_mapping(topics_path).set_index("topic_id")
    correspondance = {col: {} for col in COLONNES_INFOS}
    nombre_lignes = 0
    with Path(path).open(encoding="utf-8-sig", newline="") as fichier:
        lecteur = csv.DictReader(fichier)
        attendues = {"ID topic", *COLONNES_INFOS.values()}
        manquantes = attendues.difference(lecteur.fieldnames or [])
        if manquantes:
            raise ValueError(f"Colonnes de correspondance BPI absentes : {sorted(manquantes)}")
        for ligne in lecteur:
            nombre_lignes += 1
            topic = (ligne["ID topic"] or "").strip().upper()
            if not topic or topic not in disciplines.index:
                raise ValueError(f"Topic BPI absent de la nomenclature ERC : {topic!r}")
            panel = disciplines.at[topic, "discipline_code"]
            if pd.isna(panel):
                raise ValueError(f"Topic BPI sans panel ERC : {topic}")
            for col, champ in COLONNES_INFOS.items():
                for valeur in (ligne[champ] or "").split(","):
                    valeur = valeur.strip()
                    if valeur:
                        correspondance[col].setdefault(valeur, set()).add(str(panel))
    if not nombre_lignes or not any(correspondance.values()):
        raise ValueError(f"Correspondance BPI vide : {path}")
    return correspondance


def _infos_bpi(frame, correspondance):
    manquantes = {"siren", "eventdate", *COLONNES_INFOS}.difference(frame.columns)
    if manquantes:
        raise ValueError(f"Colonnes infos entreprises BPI absentes : {sorted(manquantes)}")
    if frame.empty:
        raise ValueError(f"Le jeu ODS {STARTUPS_BPI_INFOS_DATASET} ne contient aucun enregistrement")
    lignes = {}
    invalides = 0
    labels_non_reconnus = {col: Counter() for col in COLONNES_INFOS}
    for row in frame.to_dict("records"):
        siren = _texte(row["siren"])
        if not siren or not SIREN_PATTERN.fullmatch(siren):
            invalides += 1
            continue
        valeurs = tuple(_liste_infos(row[col], col) for col in COLONNES_INFOS)
        lignes.setdefault(siren, []).append(valeurs)
    par_siren = {}
    doublons = conflits = 0
    for siren, valeurs in lignes.items():
        doublons += len(valeurs) > 1
        if len(set(valeurs)) > 1:
            conflits += 1
            par_siren[siren] = (None, None, None, (), "conflit")
            continue
        champs = valeurs[0]
        panels = set()
        for col, labels in zip(COLONNES_INFOS, champs):
            for label in labels or ():
                if label not in correspondance[col]:
                    labels_non_reconnus[col][label] += 1
                panels.update(correspondance[col].get(label, ()))
        par_siren[siren] = (*champs, tuple(sorted(panels)), "rattache")
    dates = pd.to_datetime(frame["eventdate"], errors="coerce")
    return par_siren, {
        "nb_lignes": len(frame),
        "nb_siren_invalides": invalides,
        "nb_siren_valides": len(lignes),
        "nb_siren_doublons": doublons,
        "nb_siren_conflits": conflits,
        "labels_non_reconnus": {col: dict(counts) for col, counts in labels_non_reconnus.items()},
        "nb_dates_observation_invalides": int(dates.isna().sum()),
        "dates_observation": sorted({d.date().isoformat() for d in dates.dropna()}),
    }


def _enrichir_secteurs(enregistrements, paires, effectifs_base, frame, classification, date_extraction,
                       infos, classification_infos):
    par_siren, controles = classification
    infos_par_siren, controles_infos = classification_infos
    enrichis = []
    for row in enregistrements:
        secteur, secteur_deeptech, deeptech, statut = par_siren.get(
            row["siren"], (None, None, None, "absent")
        )
        technologies, activity_sectors, activity_subsectors, panels, statut_infos = infos_par_siren.get(
            row["siren"], (None, None, None, (), "absent")
        )
        enrichis.append({
            "siren": row["siren"], "annee": row["annee"],
            "secteur": secteur or SECTEUR_NON_RENSEIGNE,
            "secteur_deeptech": secteur_deeptech or SECTEUR_NON_RENSEIGNE,
            "is_deeptech": deeptech, "statut_bpi": statut,
            "technologies": technologies, "activity_sectors": activity_sectors,
            "activity_subsectors": activity_subsectors, "panels_erc_candidats": panels,
            "statut_infos_bpi": statut_infos,
            "incubateur_public": row["incubateur_public"],
        })
    par_esr = {row["siren"]: row for row in enrichis}
    comptes = Counter()
    comptes_incubateur = Counter()
    for row in enrichis:
        cle = ("pays", "FR", row["annee"], row["secteur"], row["secteur_deeptech"],
               row["is_deeptech"], row["statut_bpi"], row["technologies"], row["activity_sectors"],
               row["activity_subsectors"], row["panels_erc_candidats"], row["statut_infos_bpi"])
        comptes[cle] += 1
        comptes_incubateur[cle] += int(row["incubateur_public"])
    for entite_type, ror, siren, annee in paires:
        row = par_esr[siren]
        cle = (entite_type, ror, annee, row["secteur"], row["secteur_deeptech"],
               row["is_deeptech"], row["statut_bpi"], row["technologies"], row["activity_sectors"],
               row["activity_subsectors"], row["panels_erc_candidats"], row["statut_infos_bpi"])
        comptes[cle] += 1
        comptes_incubateur[cle] += int(row["incubateur_public"])
    for row in effectifs_base.itertuples(index=False):
        if row.nb_startups == 0:
            comptes[(row.entite_type, row.entite_id, row.annee, SECTEUR_NON_RENSEIGNE,
                     SECTEUR_NON_RENSEIGNE, None, "non_applicable", None, None, None, (),
                     "non_applicable")] = 0
    effectifs = pd.DataFrame([
        dict(zip(("entite_type", "entite_id", "annee", "secteur", "secteur_deeptech",
                  "is_deeptech", "statut_bpi", *COLONNES_LISTES, "statut_infos_bpi", "nb_startups"),
                 (*cle, nombre)))
        for cle, nombre in comptes.items()
    ], columns=["entite_type", "entite_id", "annee", "secteur", "secteur_deeptech",
                "is_deeptech", "statut_bpi", *COLONNES_LISTES, "statut_infos_bpi", "nb_startups"])
    effectifs["nb_startups_incubateur_public"] = [
        comptes_incubateur[cle] for cle in comptes
    ]
    effectifs["is_deeptech"] = effectifs["is_deeptech"].astype("boolean")
    effectifs["discipline_code"] = None
    effectifs["unite"] = "nombre"
    statuts = effectifs_base.set_index(["entite_type", "entite_id", "annee"])["statut"]
    effectifs["statut"] = [
        statuts.loc[(row.entite_type, row.entite_id, row.annee)]
        for row in effectifs.itertuples(index=False)
    ]
    effectifs = effectifs.sort_values(
        ["entite_type", "entite_id", "annee", "secteur", "secteur_deeptech", "is_deeptech", "statut_bpi"],
        na_position="last",
    ).reset_index(drop=True)
    for col in COLONNES_LISTES:
        effectifs[col] = effectifs[col].map(lambda value: list(value) if value is not None else None)
    controles.update({
        "nb_siren_esr_eligibles": len(enrichis),
        "nb_siren_esr_rattaches_bpi": sum(row["statut_bpi"] == "rattache" for row in enrichis),
        "nb_siren_esr_absents_bpi": sum(row["statut_bpi"] == "absent" for row in enrichis),
        "nb_siren_esr_conflits_bpi": sum(row["statut_bpi"] == "conflit" for row in enrichis),
        "nb_siren_esr_sans_secteur": sum(
            row["statut_bpi"] == "rattache" and par_siren[row["siren"]][0] is None for row in enrichis
        ),
        "nb_siren_esr_sans_secteur_deeptech": sum(
            row["statut_bpi"] == "rattache" and par_siren[row["siren"]][1] is None for row in enrichis
        ),
    })
    meta = {
        "source": {
            "dataset": STARTUPS_BPI_DATASET,
            "url": None,
            "licence": "à confirmer",
            "date_extraction": date_extraction,
            "empreinte_sha256": _source_hash(frame),
        },
        "controles": controles,
        "methode": [
            "Jointure exacte par SIREN entre les startups ESR et le jeu BPI.",
            "Les secteurs BPI décrivent l'instantané BPI, pas nécessairement l'année de création.",
            "Absences et conflits restent distincts des secteurs renseignés, dont Non sectorisée.",
            "Une startup compte une fois par établissement lié ; les établissements ne sont pas additifs.",
            "Les secteurs économiques ne sont pas des disciplines ERC ; leur correspondance vers les topics fournit seulement des panels candidats.",
        ],
    }
    controles_infos.update({
        "nb_siren_esr_eligibles": len(enrichis),
        "nb_siren_esr_rattaches": sum(row["statut_infos_bpi"] == "rattache" for row in enrichis),
        "nb_siren_esr_absents": sum(row["statut_infos_bpi"] == "absent" for row in enrichis),
        "nb_siren_esr_conflits": sum(row["statut_infos_bpi"] == "conflit" for row in enrichis),
        "nb_siren_esr_avec_panels_candidats": sum(bool(row["panels_erc_candidats"]) for row in enrichis),
    })
    meta["infos_entreprises"] = {
        "source": {
            "dataset": STARTUPS_BPI_INFOS_DATASET, "date_extraction": date_extraction,
            "licence": "à confirmer", "empreinte_sha256": _source_hash(infos),
        },
        "correspondance": {
            "fichier": str(STARTUPS_BPI_TOPICS_PATH),
            "empreinte_sha256": empreinte_fichier(STARTUPS_BPI_TOPICS_PATH),
            "topics_erc": str(TOPICS_PATH),
            "topics_erc_sha256": empreinte_fichier(TOPICS_PATH),
        },
        "controles": controles_infos,
        "methode": [
            "Jointure exacte par SIREN ; conflits et absences ne sont pas classés.",
            "Union des panels des topics associés à toute technologie, secteur ou sous-secteur renseigné.",
            "Panels candidats exploratoires, non une discipline scientifique démontrée ; non additifs.",
        ],
    }
    effectifs_panels = _effectifs_panels(enrichis, paires, effectifs_base)
    controles_infos["nb_siren_esr_avec_panels_candidats"] = int(
        sum(bool(row["panels_erc_candidats"]) for row in enrichis)
    )
    meta["infos_entreprises"]["methode"].append(
        "Les effectifs par panel répètent une startup associée à plusieurs panels candidats ; ils ne sont pas additifs."
    )
    return effectifs, meta, effectifs_panels


def _effectifs_panels(enrichis, paires, effectifs_base):
    """Agrège les créations selon les panels ERC candidats de la classification BPI."""
    par_siren = {row["siren"]: row for row in enrichis}
    rattachements = set()
    for row in enrichis:
        if row["panels_erc_candidats"]:
            rattachements.update(
                ("pays", "FR", row["annee"], panel, row["siren"])
                for panel in row["panels_erc_candidats"]
            )
    for entite_type, entite_id, siren, annee in paires:
        row = par_siren[siren]
        # Un SIREN multi-classé est compté dans chaque panel candidat :
        # les ventilations ERC ne s'additionnent donc pas.
        rattachements.update(
            (entite_type, entite_id, annee, panel, siren)
            for panel in row["panels_erc_candidats"]
        )
    groupes = {}
    for entite_type, entite_id, annee, panel, siren in rattachements:
        groupes.setdefault((entite_type, entite_id, annee, panel), set()).add(siren)
    statuts = effectifs_base.set_index(["entite_type", "entite_id", "annee"])["statut"]
    return pd.DataFrame([
        {
            "entite_type": entite_type,
            "entite_id": entite_id,
            "annee": annee,
            "discipline_code": panel,
            "nb_startups": len(sirens),
            "unite": "nombre",
            "statut": statuts.loc[(entite_type, entite_id, annee)],
        }
        for (entite_type, entite_id, annee, panel), sirens in sorted(groupes.items())
    ], columns=[
        "entite_type", "entite_id", "annee", "discipline_code", "nb_startups", "unite", "statut",
    ])


def _entites(rors, referentiel, ref_dir, data_dir):
    referentiel_par_ror = {}
    if referentiel is not None and not referentiel.empty and "ror" in referentiel.columns:
        referentiel_par_ror = referentiel.drop_duplicates("ror").set_index("ror").to_dict("index")

    noms_par_ror = {}
    if REFERENTIEL_SOURCE != "scanr":
        scanr = charger_referentiel("scanr", ref_dir)
        if scanr is not None and not scanr.empty:
            noms_par_ror = scanr.drop_duplicates("ror").set_index("ror")["nom"].to_dict()
    institutions = Path(data_dir) / "institutions.parquet"
    if institutions.exists():
        with duckdb.connect() as con:
            noms = con.execute(
                "SELECT ror, any_value(display_name) AS nom FROM read_parquet(?) GROUP BY ror",
                [str(institutions)],
            ).df()
        for row in noms.itertuples(index=False):
            if _texte(row.nom) and not _texte(noms_par_ror.get(row.ror)):
                noms_par_ror[row.ror] = row.nom

    lignes = []
    for ror in sorted(rors):
        ref = referentiel_par_ror.get(ror, {})
        nom = _texte(ref.get("nom")) or _texte(noms_par_ror.get(ror)) or ror
        sigle = _texte(ref.get("sigle"))
        ville = _texte(ref.get("ville"))
        recherche = " ".join(str(value) for value in (nom, sigle, ville, ror) if value).lower()
        lignes.append({
            "entite_id": ror,
            "entite_type": "etablissement",
            "nom": nom,
            "sigle": sigle,
            "ville": ville,
            "recherche": recherche,
        })
    return pd.DataFrame(lignes, columns=[
        "entite_id", "entite_type", "nom", "sigle", "ville", "recherche",
    ])


def compute_startups(data_dir: str = DATA_DIR, ref_dir: str = REFERENTIEL_DIR,
                     verbose: bool = True) -> dict:
    """Calcule les effectifs de startups et écrit les agrégats et contrôles locaux."""

    frame = get_ods_data(ODS_DATASET, strict=True, dtype=str)
    if frame.empty:
        raise ValueError(f"Le jeu ODS {ODS_DATASET} ne contient aucun enregistrement")
    bpi = get_ods_data(STARTUPS_BPI_DATASET, strict=True, dtype=str)
    infos = get_ods_data(STARTUPS_BPI_INFOS_DATASET, strict=True, dtype=str)
    classification = _secteurs_bpi(bpi)
    classification_infos = _infos_bpi(infos, _correspondance_infos())
    date_extraction = dt.date.today().isoformat()
    dossier = Path(data_dir) / "innovation"
    dossier.mkdir(parents=True, exist_ok=True)
    enregistrements, observations, controles = _lignes_startups(frame)
    annee_provisoire = max((row["annee"] for row in enregistrements), default=None)
    enregistrements = [
        row for row in enregistrements if ANNEE_MIN <= row["annee"] <= ANNEE_MAX
    ]
    _ecrire_parquet(frame, dossier / "startups_brut.parquet")
    sirets = sorted({siret for row in enregistrements for siret in row["sirets"]})
    lignee_disponible = all(
        (Path(data_dir) / fichier).exists()
        for fichier in ("inst_lineage.parquet", "institutions.parquet")
    )
    par_siret = {}
    sirets_avec_tutelles = set()
    if sirets:
        structures = pd.DataFrame({"entities_id": sirets, "rnsr": None})
        structures, liens = rattacher_structures(structures, ref_dir)
        if not liens.empty:
            # établissements français : pas de lignée OpenAlex (scanR fait foi, affiliations.py)
            lien = etablissements_ror(liens["ror"], data_dir, ref_dir)
            rattachements = liens.merge(structures[["ligne", "entities_id"]], on="ligne").merge(lien, on="ror")
            par_siret = rattachements.groupby("entities_id")["entite_id"].agg(set).to_dict()
            sirets_avec_tutelles = set(
                rattachements.loc[rattachements["ror"] != rattachements["entite_id"], "entities_id"]
            )

    paires = set()
    non_rattaches = []
    for row in enregistrements:
        rors_startup = set()
        if not row["sirets"]:
            non_rattaches.append({
                "siren": row["siren"], "annee": row["annee"], "siret": None,
                "motif": "aucun_siret_valide",
            })
        for siret in row["sirets"]:
            if siret in par_siret:
                rors_startup.update(par_siret[siret])
            else:
                non_rattaches.append({
                    "siren": row["siren"], "annee": row["annee"], "siret": siret,
                    "motif": "absent",
                })
        paires.update(("etablissement", ror, row["siren"], row["annee"]) for ror in rors_startup)

    # vue avec composantes (super-organisations de scanR : PSL et ENS, EPHE...) : une startup liée
    # à l'établissement ou à l'une de ses composantes compte une fois pour l'établissement
    comp = composantes_ror(ref_dir)
    sup_de = comp.groupby("ror")["entite_id"].agg(set).to_dict()
    paires |= {(ENTITE_AVEC_COMPOSANTES, sup, siren, annee)
               for t, ror, siren, annee in list(paires) for sup in sup_de.get(ror, ())}

    debut = max(ANNEE_MIN, ANNEE_DEBUT)
    if annee_provisoire is None or min(ANNEE_MAX, annee_provisoire) < debut:
        raise ValueError(f"Aucune date de création exploitable entre {ANNEE_MIN} et {ANNEE_MAX}")
    annees_completes = list(range(debut, min(ANNEE_MAX, annee_provisoire) + 1))
    compte_france = {
        annee: sum(row["annee"] == annee for row in enregistrements)
        for annee in annees_completes
    }
    entites_paires = sorted({(t, ror) for t, ror, _, _ in paires})
    rors = sorted({ror for _, ror in entites_paires})
    compte_paires = Counter((t, ror, annee) for t, ror, _, annee in paires)

    lignes_effectifs = []
    for entite_type, entite_id, compte in [
        ("pays", "FR", compte_france),
        *[
            (t, ror, {annee: compte_paires[(t, ror, annee)] for annee in annees_completes})
            for t, ror in entites_paires
        ],
    ]:
        for annee in annees_completes:
            lignes_effectifs.append({
                "entite_type": entite_type,
                "entite_id": entite_id,
                "annee": annee,
                "discipline_code": None,
                "nb_startups": int(compte[annee]),
                "unite": "nombre",
                "statut": "provisoire" if annee == annee_provisoire else "disponible",
            })
    effectifs = pd.DataFrame(lignes_effectifs)

    nb_sirets_rattaches = len(par_siret)
    controles.update({
        "nb_siren_comptes": len(enregistrements),
        "nb_siren_sans_siret_valide": sum(not row["sirets"] for row in enregistrements),
        "nb_sirets_distincts": len(sirets),
        "nb_sirets_rattaches": nb_sirets_rattaches,
        "nb_sirets_avec_tutelles_openalex": len(sirets_avec_tutelles),
        "nb_sirets_non_resolus": len(sirets) - nb_sirets_rattaches,
        "nb_siren_sans_ror_resolu": len({
            row["siren"] for row in enregistrements
            if not any(
                siret in par_siret
                for siret in row["sirets"]
            )
        }),
    })
    referentiel = charger_referentiel(REFERENTIEL_SOURCE, ref_dir)
    liste_entites = _entites(rors, referentiel, ref_dir, data_dir)
    nb_noms_absents = int((liste_entites["nom"] == liste_entites["entite_id"]).sum())
    controles["nb_entites_sans_nom"] = nb_noms_absents
    if nb_noms_absents:
        print(f"Startups ESR : {nb_noms_absents} établissements sans nom connu, ROR affiché.")
    meta = {
        "execution_id": uuid.uuid4().hex,
        "annees": annees_completes,
        "annees_provisoires": [annee_provisoire] if annee_provisoire in annees_completes else [],
        "date_calcul": date_extraction,
        "methode": [
            f"Nombre de SIREN distincts par année de création, de {annees_completes[0]} à {annees_completes[-1]}.",
            "France : chaque SIREN valide compte une fois, y compris sans structure liée exploitable.",
            "Établissement : règle commune d'affiliation, SIRET Paysage puis SIREN si nécessaire, avec successeurs Paysage.",
            "Pas de lignée OpenAlex pour les établissements français (scanR fait foi) ; vue avec composantes : "
            "un établissement et ses établissements composantes (super-organisations de scanR, par exemple PSL "
            "avec l'ENS, l'EPHE, l'ESPCI...), entite_type etablissement_avec_composantes.",
            "Les SIRET sans ROR résolu par la règle commune ne sont pas attribués à un établissement.",
            "Une startup liée à plusieurs ROR peut compter une fois dans chacun ; les comptes par établissement ne s'additionnent pas.",
            "Le recensement est incomplet et rétrospectif ; une absence de startup recensée ne prouve pas l'absence de création.",
            "Incubateur public : au moins un libellé renseigné, sans datation de l'accompagnement.",
            f"L'année {annee_provisoire} est provisoire." if annee_provisoire in annees_completes
            else "Aucune année de la période publiée n'est provisoire selon la source.",
        ],
        "source": {
            "dataset": ODS_DATASET,
            "url": ODS_URL,
            "licence": "Licence Ouverte v2.0",
            "date_extraction": date_extraction,
            "date_observation": observations[-1],
            "empreinte_sha256": _source_hash(frame),
        },
        "rattachement": {
            "source": "règle commune d'affiliation : Paysage et tutelles scanR (sans lignée OpenAlex), "
                      "établissements composantes (Paysage)",
            "date_extraction": date_extraction,
            "referentiel_noms": REFERENTIEL_SOURCE,
            "lignee_openalex_disponible": lignee_disponible,
        },
        "controles": controles,
    }

    effectifs, meta_bpi, effectifs_panels = _enrichir_secteurs(
        enregistrements, paires, effectifs, bpi, classification, date_extraction, infos, classification_infos
    )
    meta["bpi"] = meta_bpi
    _ecrire_parquet(liste_entites, dossier / "startups_entites.parquet")
    _ecrire_parquet(pd.DataFrame(non_rattaches, columns=["siren", "annee", "siret", "motif"]),
                    dossier / "startups_non_rattaches.parquet")
    fichier_effectifs = dossier / "startups.parquet"
    _ecrire_parquet(effectifs, fichier_effectifs, listes_texte=COLONNES_LISTES)
    fichier_panels = dossier / "startups_panels.parquet"
    _ecrire_parquet(effectifs_panels, fichier_panels)
    meta["empreinte_effectifs_sha256"] = empreinte_fichier(fichier_effectifs)
    meta["empreinte_panels_sha256"] = empreinte_fichier(fichier_panels)
    (dossier / "startups_meta.json").write_text(
        json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    if verbose:
        print(
            f"Startups ESR : {len(enregistrements):,} SIREN comptés, "
            f"{len(rors):,} ROR liés, {nb_sirets_rattaches:,}/{len(sirets):,} SIRET rattachés "
            f"-> {dossier}"
        )
    return {
        "fichiers": [
            str(fichier_effectifs),
            str(fichier_panels),
            str(dossier / "startups_entites.parquet"),
            str(dossier / "startups_meta.json"),
            str(dossier / "startups_non_rattaches.parquet"),
        ],
        "nb_siren": len(enregistrements),
        "nb_entites": len(rors),
        "nb_sirets_rattaches": nb_sirets_rattaches,
        "annees": annees_completes,
    }
