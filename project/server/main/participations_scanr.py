"""
participations_scanr.py
=======================
Établissements français d'un projet scanR (ANR, PIA, Horizon...) : scanR FAIT FOI, sans lignée
OpenAlex. Même source et mêmes règles que le tableau de bord « Financements par AAP » de
l'application tableaux (dataesr/tableaux, client/src/boards/financements-par-aap : utils.ts
getEsQuery, pages/structures/displayStructure.tsx), pour que les chiffres soient identiques.

Source
------
  participations_denormalized.jsonl.gz de scanR (scanr-backend, projects.get_participations_simple) :
  une ligne par participation x participant : la structure d'accueil
  (participation_structure_accueil = true) et chacune de ses tutelles (« établissement tutelle »,
  remplacée par son successeur Paysage), participant_id = identifiant Paysage.

Règles (celles du tableau de bord)
----------------------------------
  Établissement : lignes participant_isFrench, participant_status = active, participant_type =
    institution, participant_typologie_1 dans SCANR_ETABLISSEMENTS_TYPOLOGIES (universités,
    écoles, organismes). Une ligne par (participant, participation) (participant_key_id).
  Vue de l'établissement : lignes dont participant_id est l'établissement.
  Vue avec composantes (super-organisations, ex. PSL et ENS, EPHE, ESPCI...) : lignes dont
    participant_id est l'établissement OU l'une de ses composantes
    (participant_super_organization_children de scanR, renvoyées par lire_participations_scanr),
    mêmes filtres ; construite par affiliations.vue_composantes. Montants : comme le
    tableau de bord, somme des lignes (participant_ignore_funding exclues) : une participation
    hébergée par une composante dont l'établissement est aussi tutelle compte deux fois.
  Nombre de projets : projets distincts (cardinality de project_id dans le tableau de bord).
  Clé : participant_id (Paysage) -> ROR par la correspondance Paysage (referentiel.py), sans
    successeur ni tutelle supplémentaires (scanR les a déjà appliqués). Un identifiant Paysage
    sans ROR n'est pas publié (liste de contrôle).
"""

import gzip
import json
from pathlib import Path

import pandas as pd

from .config import (PARTICIPATIONS_SCANR_URL, PROJETS_DIR, SCANR_ETABLISSEMENTS_STATUT,
                     SCANR_ETABLISSEMENTS_TYPE, SCANR_ETABLISSEMENTS_TYPOLOGIES)

CHAMPS = ["project_id", "project_type", "project_year", "participation_id", "participant_id",
          "participant_key_id", "participation_structure_accueil", "participation_is_coordinator",
          "participation_funding", "participant_ignore_funding", "participant_type",
          "participant_typologie_1", "participant_isFrench", "participant_status",
          "participant_is_super_organization", "participant_super_organization_id"]


def _label(v):
    if isinstance(v, dict):
        return v.get("fr") or v.get("default") or v.get("en") or next((x for x in v.values() if x), None)
    return v


def lire_participations_scanr(f: Path, types) -> tuple:
    """(lignes, super_organisations) des projets scanR des types demandés.
    lignes : CHAMPS + participant_nom ; super_organisations : {paysage_id: [paysage_id des
    composantes]} (participant_super_organization_children, comme le tableau de bord)."""
    types = set(types)
    lignes, sup = [], {}
    with gzip.open(f, "rt", encoding="utf-8") as fh:
        for line in fh:
            if not line.strip():
                continue
            r = json.loads(line)
            if r.get("project_type") not in types:
                continue
            d = {c: r.get(c) for c in CHAMPS}
            d["participant_nom"] = _label(r.get("participant_label"))
            lignes.append(d)
            if r.get("participant_is_super_organization") and r.get("participant_id") not in sup:
                sup[r["participant_id"]] = [c.get("id") for c in r.get("participant_super_organization_children") or []
                                            if isinstance(c, dict) and c.get("id")]
    df = pd.DataFrame(lignes, columns=CHAMPS + ["participant_nom"])
    for c in ["participation_structure_accueil", "participation_is_coordinator", "participant_ignore_funding",
              "participant_isFrench"]:
        df[c] = df[c].fillna(False).astype(bool)
    df["participation_funding"] = pd.to_numeric(df["participation_funding"], errors="coerce")
    return df, sup


def filtre_etablissements(df: pd.DataFrame, type_=SCANR_ETABLISSEMENTS_TYPE,
                          typologies=SCANR_ETABLISSEMENTS_TYPOLOGIES,
                          statut=SCANR_ETABLISSEMENTS_STATUT) -> pd.Series:
    """Lignes « établissement » du tableau de bord (getEsQuery avec structures)."""
    return (df["participant_isFrench"] & (df["participant_status"] == statut)
            & (df["participant_type"] == type_) & df["participant_typologie_1"].isin(list(typologies)))


def lignes_etablissements(df: pd.DataFrame, p2r: dict) -> dict:
    """Lignes (projet, participation, établissement) pour effectifs_projets, vue de
    l'établissement : entite_id = ROR du participant (la vue avec composantes s'en déduit par
    affiliations.vue_composantes, avec les composantes de lire_participations_scanr) ;
    sans_ror : lignes retenues dont l'identifiant Paysage n'a pas de ROR ; controles.
    Colonnes : projet_id, participation_id, participant_id, coordinateur, montant, entite_id."""
    f = df[filtre_etablissements(df)].drop_duplicates("participant_key_id")
    f = f.assign(montant=f["participation_funding"].where(~f["participant_ignore_funding"]),
                 entite_id=f["participant_id"].map(p2r))
    cols = ["projet_id", "participation_id", "participant_id", "coordinateur", "montant", "entite_id"]
    f = f.rename(columns={"project_id": "projet_id", "participation_is_coordinator": "coordinateur"})
    avec = f[f["entite_id"].notna()]
    # plusieurs identifiants Paysage pour un même ROR : une ligne par (participation, ROR)
    direct = avec[cols].drop_duplicates(["participation_id", "entite_id"])
    multi = avec.groupby("entite_id")["participant_id"].nunique()
    controles = {
        "nb_lignes": int(len(df)), "nb_lignes_etablissements": int(len(f)),
        "nb_lignes_sans_ror": int(f["entite_id"].isna().sum()),
        "nb_identifiants_sans_ror": int(f.loc[f["entite_id"].isna(), "participant_id"].nunique()),
        "ror_plusieurs_paysage": {k: sorted(avec.loc[avec["entite_id"] == k, "participant_id"].unique())
                                  for k in multi[multi > 1].index},
    }
    return {"direct": direct.reset_index(drop=True), "sans_ror": f[f["entite_id"].isna()], "controles": controles}


def telecharger_participations(projets_dir: str = PROJETS_DIR, refresh: bool = False, verbose: bool = True) -> Path:
    from .projets_scanr import download_scanr
    return download_scanr(projets_dir, PARTICIPATIONS_SCANR_URL, refresh=refresh, verbose=verbose)
