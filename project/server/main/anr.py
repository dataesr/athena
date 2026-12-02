"""
anr.py
======
Projets ANR par établissement, pays, année d'appel, panel ERC et instrument, tables anr_*
distinctes des bourses ERC (erc_*) et de la bibliométrie (biblio_*). Mêmes clés (entite_id,
discipline_code) et mêmes noms d'effectifs que l'ERC (nb_laureats...), pour que les candidatures,
quand elles seront disponibles, s'ajoutent au même grain (nb_candidatures,
nb_candidatures_retenues) sans rien renommer.

Source
------
  Base des projets de scanR (projects_denormalized.jsonl.gz, copie locale de projets_scanr.py),
  types ANR_TYPES : projets financés (lauréats). Les candidatures ANR ne sont pas encore
  disponibles ; elles prendront le même chemin (panel par aboutness, mêmes affiliations).
  Les affiliations sont déjà traitées en amont par scanR-backend : participant_id est un RNSR
  (laboratoire), un identifiant Paysage ou un identifiant scanR d'entreprise ; les partenaires
  non identifiés (participant_to_identify, souvent des entreprises) n'ont que leur nom.

Règles (communes avec l'ERC et les prix)
---------------------------------------
  Année : annee_appel = année de l'appel (year de scanR, identique à l'année de l'identifiant
    ANR-AA-…).
  Instrument : instrument_code = instrument de scanR (appel générique depuis 2014 : PRC, JCJC,
    PRCE, PRCI, PRME), sinon l'appel (action de scanR) normalisé par ANR_INSTRUMENTS_ALIAS
    (LabCom, LABCOM -> LABCOM ; JC -> JCJC...), sinon l'appel tel quel ; AAPGAAAA sans
    instrument -> AAPG. appel_code garde l'appel d'origine. groupe_instrument :
    ANR_GROUPES_INSTRUMENTS (generique, partenariat_entreprise, international), sinon autres
    (regroupement public-privé de l'onglet innovation).
  Composante : composante du plan d'action de l'ANR (filtre de l'onglet Financements), par
    composante_anr(instrument_code, annee_appel) : aapg (PRC, JCJC, PRCE, PRCI, PRME depuis 2014),
    eer_international (MRSEI, Tremplin-ERC, appels transnationaux et bilatéraux hors AAPG), ierc
    (LabCom, Chaires industrielles, ASTRID), specifiques (Flash, appels thématiques...),
    avant_aapg (2005-2013). Fonction de l'instrument et de l'année : une colonne de plus dans
    anr_effectifs, sans changer le grain. Voir ANR_COMPOSANTES dans config.py.
  Établissement : participations de scanR, qui FONT FOI (participations_scanr.py), sans lignée
    OpenAlex (réservée à la bibliométrie), avec les règles du tableau de bord « Financements par
    AAP » (dataesr/tableaux) pour avoir les mêmes chiffres : structure d'accueil et ses tutelles
    (« établissement tutelle », successeur Paysage), établissements français actifs (universités,
    écoles, organismes), Paysage -> ROR. Deux vues :
      entite_type = etablissement                    l'établissement seul (participant_id =
                                                     l'établissement)
      entite_type = etablissement_avec_composantes   l'établissement et ses établissements
                                                     composantes (super-organisations de scanR :
                                                     PSL et ENS, EPHE, ESPCI...), pour les seuls
                                                     établissements à composantes
                                                     (affiliations.vue_composantes)
    TOUS les partenaires comptent ; le rôle de coordinateur est gardé (nb_laureats_coordination)
    mais n'est pas le comptage par défaut.
  Pays : pays de la structure (mainAddress.iso3 de scanR), outre-mer sous FR. Un partenaire sans
    pays (non identifié dans scanR) compte pour FR : l'ANR est un financeur national, et FR
    compte ainsi tous les projets.
  Catégorie du partenaire : entreprise (scanR : « Secteur privé »), public (« Structure de
    recherche », « Secteur public »), sinon inconnu ; dans les instruments
    ANR_INSTRUMENTS_PARTENAIRE_ENTREPRISE (LabCom), le partenaire non coordinateur non identifié
    est l'entreprise du laboratoire commun (categorie_source = regle_instrument). siren : vide tant
    que les entreprises n'ont pas d'identifiant (la structure de la table ne changera pas).
  Panel ERC : topic du titre + résumé par aboutness (aboutness.py, avec cache) pour TOUS les
    projets, pour que lauréats et candidatures (à venir) soient classés de la même façon ; topic ->
    panel par la table de l'étape 3 (disciplines.ajouter_disciplines), comme les articles.
    topic_source = aboutness | NULL (non classé : budget du lancement atteint -> relancer, ou texte
    trop court). Les topics de scanR et des awards OpenAlex ne sont pas utilisés.
  Montants : ceux des participations de scanR, qui font foi (participation_funding par
    participation, project_budgetTotal / project_budgetFinanced par projet) ; à défaut (partenaire
    ou projet sans participation identifiée dans scanR), ceux de la base des projets (mêmes valeurs
    quand les deux existent ; alerte sinon). source_montant = scanr_participations | scanr_projets.
    montant_laureats d'une entité n'est PAS additif entre entités : une participation compte
    en entier pour sa structure et chacune de ses tutelles ; avec composantes, les lignes de
    l'établissement et de ses composantes s'additionnent, comme le tableau de bord
    (une participation dont la composante et l'établissement sont tutelles compte deux fois).
  Comptage entier : un projet compte 1 pour chaque entité présente.

Sorties (dans ANR_DIR = <DATA_DIR>/anr/)
---------------------------------------
  anr_effectifs.parquet        (publiée) entite_type (pays | etablissement) x entite_id x
                               annee_appel x discipline_code x instrument_code (+ composante,
                               fonction des deux) : nb_laureats,
                               nb_laureats_coordination, nb_participations_laureates,
                               montant_laureats ; entite_type etablissement_avec_composantes pour la
                               vue avec composantes
  anr_projets.parquet          (publiée) une ligne par projet : projet_id, acronyme, titre,
                               statut (laureat), annee_appel, appel_code, instrument_code,
                               groupe_instrument, composante, comite_code, budget_total, budget_finance,
                               source_montant, topic_id, topic_score, topic_source,
                               discipline_code, domaine_code, doute, nb_participations,
                               nb_participations_rattachees, nb_partenaires_entreprises,
                               entites (ROR et pays pour lesquels le projet compte),
                               partenaires (liste : participation_id, nom, role, coordinateur,
                               participant_id, categorie, categorie_source, siren, pays_code,
                               montant, etablissements (ROR, vue de l'établissement), rattachee)
  anr_participations.parquet   une ligne par participation (mêmes champs que partenaires, plus
                               projet_id, identifie_scanr, source_montant)
  anr_entites.parquet          entités présentes : entite_id, entite_type, nom, pays_code,
                               paysage_ids, nb_laureats, nb_laureats_avec_composantes (sert à
                               compléter la collection « entites »)
  anr_non_rattaches.csv        établissements de scanR retenus mais sans ROR (à corriger dans
                               Paysage), avec le nombre de projets
  anr_meta.json                (publiée) source, années (dont provisoires), instruments, groupes et
                               composantes,
                               couverture (panel, rattachement), contrôles, méthode

Exemple :
    from project.server.main.anr import compute_anr
    res = compute_anr()
"""

import datetime as dt
import json
import re
from pathlib import Path

import duckdb
import pandas as pd

from .affiliations import composantes_ror, vue_composantes
from .common import PAYS_NOMS, pays_entite
from .config import (ANR_ANNEE_AAPG, ANR_ANNEES_PROVISOIRES, ANR_COMPOSANTE_DEFAUT,
                     ANR_COMPOSANTE_INTERNATIONAL_MOTIF, ANR_COMPOSANTES, ANR_COMPOSANTES_INSTRUMENTS,
                     ANR_DIR, ANR_GROUPE_DEFAUT, ANR_GROUPES_INSTRUMENTS, ANR_PLAN_ACTION_URL,
                     ANR_GROUPES_LIBELLES, ANR_INSTRUMENTS_ALIAS, ANR_INSTRUMENTS_LIBELLES,
                     ANR_INSTRUMENTS_PARTENAIRE_ENTREPRISE,
                     ANR_SEUIL_ANNEE_COMPLETE, ANR_TYPES, DATA_DIR, NOMENCLATURE_DISCIPLINAIRE,
                     PROJETS_DIR, REFERENTIEL_DIR)
from .controle_scanr import appliquer_montants_scanr
from .disciplines import ajouter_disciplines
from .horizon import pays_iso2
from .projets_scanr import _iter_scanr, download_scanr
from .participations_scanr import lignes_etablissements, lire_participations_scanr, telecharger_participations
from .programmes import effectifs_projets
from .referentiel import charger_correspondance_paysage

EFFECTIFS = ["nb_laureats", "nb_laureats_coordination", "nb_participations_laureates", "montant_laureats"]
# kind de la structure scanR -> categorie du partenaire
CATEGORIES_SCANR = {"Secteur privé": "entreprise", "Structure de recherche": "public", "Secteur public": "public"}
CHAMPS_PARTENAIRES = ["participation_id", "nom", "role", "coordinateur", "participant_id", "categorie",
                      "categorie_source", "siren", "pays_code", "montant", "etablissements", "rattachee"]


def _json(v):
    if isinstance(v, str):
        try:
            return json.loads(v)
        except ValueError:
            return v
    return v


def _langue(v, ordre=("en", "fr", "default")):
    """Texte d'un champ multilingue scanR ({"fr": ..., "en": ...}), anglais d'abord (comme
    l'essentiel du corpus OpenAlex sur lequel le classifieur est entraîné)."""
    v = _json(v)
    if isinstance(v, dict):
        for k in ordre:
            if v.get(k):
                return str(v[k])
        return next((str(x) for x in v.values() if x), None)
    return str(v) if v else None


def _categorie_scanr(kind) -> str:
    for k in (kind if isinstance(kind, list) else [kind]):
        if k in CATEGORIES_SCANR:
            return CATEGORIES_SCANR[k]
    return None


# --- Instruments --------------------------------------------------------------------------

_ALIAS = {a.upper(): code for code, appels in ANR_INSTRUMENTS_ALIAS.items() for a in appels}
_GROUPES = {i: g for g, instr in ANR_GROUPES_INSTRUMENTS.items() for i in instr}


def instrument_anr(instrument_scanr, appel, alias: dict = None) -> str:
    """instrument_code : instrument de scanR (code avant « - »), sinon appel normalisé
    (ANR_INSTRUMENTS_ALIAS ; AAPGAAAA -> AAPG), sinon l'appel tel quel (INCONNU si vide)."""
    alias = _ALIAS if alias is None else alias
    if isinstance(instrument_scanr, str) and instrument_scanr.strip():
        return instrument_scanr.split(" - ")[0].strip()
    if not isinstance(appel, str) or not appel.strip():
        return "INCONNU"
    a = appel.strip()
    if re.fullmatch(r"AAPG\s*\d{4}", a, re.I):
        return "AAPG"
    return alias.get(a.upper(), a)


def groupe_instrument(code: str, groupes: dict = None) -> str:
    return (_GROUPES if groupes is None else groupes).get(code, "autres")


_COMPOSANTE_INTERNATIONAL = re.compile(ANR_COMPOSANTE_INTERNATIONAL_MOTIF)


def composante_anr(code: str, annee) -> str:
    """Composante du plan d'action de l'ANR (ANR_COMPOSANTES), dans l'ordre : partenariats avec
    les entreprises (ierc), appels d'avant l'AAPG (avant_aapg), appel générique (aapg), Europe et
    international (eer_international : liste, puis nom de l'appel), sinon appels spécifiques."""
    if code in ANR_COMPOSANTES_INSTRUMENTS["ierc"]:
        return "ierc"
    if annee is not None and not pd.isna(annee) and int(annee) < ANR_ANNEE_AAPG:
        return "avant_aapg"
    if code in ANR_COMPOSANTES_INSTRUMENTS["aapg"]:
        return "aapg"
    if code in ANR_COMPOSANTES_INSTRUMENTS["eer_international"] or _COMPOSANTE_INTERNATIONAL.search(code):
        return "eer_international"
    return "specifiques"


def libelle_instrument(code: str, instrument_scanr) -> str:
    if code in ANR_INSTRUMENTS_LIBELLES:
        return ANR_INSTRUMENTS_LIBELLES[code]
    if isinstance(instrument_scanr, str) and instrument_scanr.strip():
        return instrument_scanr.strip()
    return code


# --- Lecture ------------------------------------------------------------------------------

def lire_anr(f_scanr: Path, types=ANR_TYPES) -> tuple:
    """(projets, participations) des projets scanR des types demandés."""
    projets, parts = [], []
    for p in _iter_scanr(f_scanr):
        if p.get("type") not in types:
            continue
        pid = str(p.get("id"))
        action = _json(p.get("action")) or {}
        appel = action.get("id") if isinstance(action, dict) else None
        instr = p.get("instrument") if isinstance(p.get("instrument"), str) else None
        code = instrument_anr(instr, appel)
        projets.append({
            "projet_id": pid, "type": p.get("type"),
            "annee_appel": int(p["year"]) if p.get("year") else None,
            "appel_code": appel, "instrument_scanr": instr, "instrument_code": code,
            "groupe_instrument": groupe_instrument(code),
            "composante": composante_anr(code, int(p["year"]) if p.get("year") else None),
            "comite_code": p.get("code_aap_comites") if isinstance(p.get("code_aap_comites"), str) else None,
            "budget_total": p.get("budgetTotal"), "budget_finance": p.get("budgetFinanced"),
            "acronyme": _langue(p.get("acronym")),
            "titre": _langue(p.get("label")), "resume": _langue(p.get("description")),
        })
        for k, q in enumerate(_json(p.get("participants")) or []):
            st = q.get("structure") or {}
            adr = st.get("mainAddress") or {}
            adr = adr[0] if isinstance(adr, list) and adr else adr
            # nom : structure scanR, sinon libellé de la participation (« Nom__-__ANR-…-01 »)
            nom = _langue(st.get("label"), ("fr", "default", "en")) \
                or str(_langue(q.get("label")) or "").split("__-__")[0] or None
            # identifiant du participant : structure.id, comme scanR (participations), à défaut
            # participant_id (SIRET, UAI... non résolus par scanR)
            ident = st.get("id") or q.get("participant_id")
            coord = q.get("role") == "coordinator"
            cat = _categorie_scanr(st.get("kind"))
            cat_src = "scanr" if cat else None
            if cat is None and not st.get("id") and not coord and code in ANR_INSTRUMENTS_PARTENAIRE_ENTREPRISE:
                cat, cat_src = "entreprise", "regle_instrument"
            parts.append({
                "projet_id": pid, "participation_id": q.get("id") or f"{pid}-{k}",
                "role": q.get("role"), "coordinateur": coord,
                "entities_id": ident, "rnsr": ident, "identifie_scanr": bool(st.get("id")),
                # tutelles de la structure dans scanR (« établissement tutelle » seulement), comme
                # les participations de scanR ; None si structure non identifiée
                "tutelles": ([str(x["structure"]) for x in st.get("institutions") or []
                              if isinstance(x, dict) and x.get("relationType") == "établissement tutelle"
                              and x.get("structure")] if st.get("id") else None),
                "entities_name": nom,
                "pays_code": pays_iso2(adr.get("iso3")) if isinstance(adr, dict) else None,
                "montant": q.get("funding"),
                "categorie": cat or "inconnu", "categorie_source": cat_src,
            })
    return pd.DataFrame(projets), pd.DataFrame(parts)


def panels_projets(projets: pd.DataFrame, nomenclature: str, data_dir: str, verbose: bool) -> tuple:
    """topic_id (aboutness sur titre + résumé, pour TOUS les projets : lauréats et, plus tard,
    candidatures classés de la même façon), topic_source, discipline_code..."""
    from .aboutness import classer_textes
    r = classer_textes(projets[["projet_id", "titre", "resume"]].rename(columns={"projet_id": "cle"}),
                       verbose=verbose)
    out = projets.merge(r.rename(columns={"cle": "projet_id"}), on="projet_id", how="left")
    out["topic_source"] = out["topic_id"].notna().map({True: "aboutness", False: None})
    return ajouter_disciplines(out, nomenclature, data_dir), dict(r.attrs)


# --- Méta ---------------------------------------------------------------------------------

def annees_provisoires(projets: pd.DataFrame, seuil: float = ANR_SEUIL_ANNEE_COMPLETE,
                       imposees=ANR_ANNEES_PROVISOIRES) -> tuple:
    """(années provisoires, motif par année). Liste imposée si `imposees` n'est pas None ; sinon,
    parmi les deux dernières années, celles qui ont moins de `seuil` fois la médiane des projets
    des 5 années précédentes (résultats des appels publiés au fil de l'eau)."""
    if imposees is not None:
        return sorted(int(a) for a in imposees), {int(a): "liste imposée (config)" for a in imposees}
    n = projets.groupby("annee_appel")["projet_id"].nunique().sort_index()
    motifs = {}
    for a in list(n.index)[-2:]:
        avant = n[(n.index < a) & (n.index >= a - 5)]
        if len(avant) and n[a] < seuil * avant.median():
            motifs[int(a)] = (f"{int(n[a])} projets, moins de {seuil:.0%} de la médiane des 5 années "
                              f"précédentes ({int(avant.median())})")
    return sorted(motifs), motifs


def instruments_meta(projets: pd.DataFrame) -> list:
    """[{code, libelle, groupe, nb_laureats, part_classee, annee_min, annee_max, appels}],
    par nombre de projets décroissant."""
    res = []
    for code, g in projets.groupby("instrument_code"):
        res.append({"code": code, "libelle": libelle_instrument(code, g["instrument_scanr"].dropna().mode().iloc[0]
                                                                if g["instrument_scanr"].notna().any() else None),
                    "groupe": groupe_instrument(code), "composantes": sorted(set(g["composante"])),
                    "nb_laureats": int(len(g)),
                    "part_classee": round(float(g["discipline_code"].notna().mean()), 4),
                    "annee_min": int(g["annee_appel"].min()) if g["annee_appel"].notna().any() else None,
                    "annee_max": int(g["annee_appel"].max()) if g["annee_appel"].notna().any() else None,
                    "appels": sorted(str(a) for a in g["appel_code"].dropna().unique())})
    return sorted(res, key=lambda x: (-x["nb_laureats"], x["code"]))


def groupes_meta(projets: pd.DataFrame) -> list:
    n = projets.groupby("groupe_instrument")["projet_id"].nunique()
    instr = projets.groupby("groupe_instrument")["instrument_code"].agg(lambda s: sorted(set(s)))
    ordre = [*ANR_GROUPES_INSTRUMENTS, "autres"]
    # autres : tous les instruments non listés (voir instruments[].groupe), liste non recopiée
    return [{"code": g, "libelle": ANR_GROUPES_LIBELLES.get(g, g),
             "instruments": None if g == "autres" else
             [i for i in ANR_GROUPES_INSTRUMENTS[g] if i in set(instr.get(g, []))],
             "nb_instruments": len(instr.get(g, [])), "nb_laureats": int(n.get(g, 0))} for g in ordre]


def composantes_meta(projets: pd.DataFrame) -> list:
    """Composantes dans l'ordre de ANR_COMPOSANTES : libellé, description, projets, années et
    instruments (par nombre de projets décroissant)."""
    res = []
    for code, c in ANR_COMPOSANTES.items():
        g = projets[projets["composante"] == code]
        instr = g["instrument_code"].value_counts()
        res.append({"code": code, "libelle": c["libelle"], "description": c["description"],
                    "nb_laureats": int(len(g)),
                    "annee_min": int(g["annee_appel"].min()) if g["annee_appel"].notna().any() else None,
                    "annee_max": int(g["annee_appel"].max()) if g["annee_appel"].notna().any() else None,
                    "instruments": [{"code": i, "nb_laureats": int(n)} for i, n in instr.items()]})
    return res


def partenariat_entreprise(projets: pd.DataFrame, parts: pd.DataFrame) -> dict:
    """Par instrument du groupe partenariat_entreprise : projets, projets avec au moins une
    entreprise partenaire, entreprises partenaires (identifiées par scanR, nom seulement)."""
    p = projets[projets["groupe_instrument"] == "partenariat_entreprise"]
    e = parts[parts["categorie"] == "entreprise"].merge(p[["projet_id", "instrument_code"]], on="projet_id")
    res = {}
    for code, g in p.groupby("instrument_code"):
        eg = e[e["instrument_code"] == code]
        res[code] = {"nb_laureats": int(len(g)),
                     "nb_laureats_avec_entreprise": int(eg["projet_id"].nunique()),
                     "nb_partenaires_entreprises": int(len(eg)),
                     "nb_partenaires_entreprises_identifies_scanr": int(eg["identifie_scanr"].sum()),
                     "nb_partenaires_entreprises_avec_siren": int(eg["siren"].notna().sum())}
    return res


# --- Calcul -------------------------------------------------------------------------------

def _tables_projets(projets: pd.DataFrame, parts: pd.DataFrame, lignes: pd.DataFrame,
                    etab: pd.DataFrame) -> pd.DataFrame:
    """anr_projets : projets + entites (pays et établissements, liste triée) + partenaires (liste
    de structures, avec les établissements de chaque participation : vue de l'établissement)."""
    calcules = {"siren": "NULL::VARCHAR", "etablissements": "coalesce(e.etablissements, []::VARCHAR[])",
                "rattachee": "e.etablissements IS NOT NULL"}
    with duckdb.connect() as con:
        con.register("projets", projets)
        con.register("parts", parts[["projet_id", *[c for c in CHAMPS_PARTENAIRES if c not in calcules]]])
        con.register("lignes", lignes[["projet_id", "entite_id"]])
        con.register("etab", etab[["participation_id", "entite_id"]])
        champs = ", ".join(f"{c} := {calcules.get(c, 'parts.' + c)}" for c in CHAMPS_PARTENAIRES)
        return con.execute(f"""
            WITH e AS (
                SELECT participation_id, list_sort(list(DISTINCT entite_id)) AS etablissements
                FROM etab GROUP BY participation_id),
            pa AS (
                SELECT parts.projet_id, list(struct_pack({champs}) ORDER BY parts.participation_id) AS partenaires
                FROM parts LEFT JOIN e USING (participation_id) GROUP BY parts.projet_id),
            en AS (
                SELECT projet_id, list_sort(list(DISTINCT entite_id)) AS entites
                FROM lignes GROUP BY projet_id)
            SELECT p.*, coalesce(en.entites, []::VARCHAR[]) AS entites, pa.partenaires
            FROM projets p LEFT JOIN en USING (projet_id) LEFT JOIN pa USING (projet_id)
            ORDER BY p.annee_appel DESC, p.projet_id
        """).df()


def _effectifs(lignes: pd.DataFrame, projets: pd.DataFrame, dims: list) -> pd.DataFrame:
    """Effectifs des lauréats (programmes.effectifs_projets ; src = "s" tant que les candidatures
    ANR ne sont pas disponibles), aux noms de anr_effectifs."""
    eff = effectifs_projets(lignes.rename(columns={"projet_id": "project_id"}).assign(src="s"),
                            projets.rename(columns={"projet_id": "project_id"}).assign(laureat=True),
                            dims, pi=True, coordination=True, montant=True)
    eff = eff.rename(columns={"nb_pi_laureats": "nb_participations_laureates"})
    return eff[["entite_type", "entite_id", *dims, *EFFECTIFS]]


def compute_anr(anr_dir: str = ANR_DIR, data_dir: str = DATA_DIR, projets_dir: str = PROJETS_DIR,
                ref_dir: str = REFERENTIEL_DIR, nomenclature: str = NOMENCLATURE_DISCIPLINAIRE,
                types=ANR_TYPES, annees_provisoires_imposees=ANR_ANNEES_PROVISOIRES,
                seuil_annee_complete: float = ANR_SEUIL_ANNEE_COMPLETE,
                verbose: bool = True) -> dict:
    """Calcule les tables anr_* (voir l'en-tête). Renvoie un résumé (valeurs simples)."""
    out = Path(anr_dir)
    out.mkdir(parents=True, exist_ok=True)
    f_scanr = download_scanr(projets_dir, verbose=verbose)
    projets, parts = lire_anr(f_scanr, types)
    if verbose:
        print(f"ANR ({', '.join(types)}) : {len(projets):,} projets, {len(parts):,} participations "
              f"({parts['entities_id'].notna().mean():.1%} identifiées dans scanR)")

    # Montants : participations de scanR (font foi), à défaut base des projets (controle_scanr)
    projets, parts, controle_montants = appliquer_montants_scanr(projets, parts, types=types,
                                                                 projets_dir=projets_dir, verbose=verbose)

    # Panel ERC
    projets, info_aboutness = panels_projets(projets, nomenclature, data_dir, verbose)
    aboutness_complet = bool(info_aboutness.get("complet"))

    # Établissements : participations de scanR (font foi), règles du tableau de bord « Financements
    # par AAP » ; Paysage -> ROR, sans lignée OpenAlex
    f_part = telecharger_participations(projets_dir, verbose=verbose)
    rows, sup = lire_participations_scanr(f_part, types)
    corresp = charger_correspondance_paysage(ref_dir)
    p2r = dict(zip(corresp["referentiel_id"], corresp["ror"]))
    noms_ref = corresp.dropna(subset=["ror"]).drop_duplicates("ror").set_index("ror")["nom"].to_dict()
    le = lignes_etablissements(rows, p2r)
    etab = le["direct"]
    # établissements à composantes : ceux du fichier des participations (comme le tableau de bord)
    comp = composantes_ror(ref_dir, composantes=sup)
    comp_paysage = composantes_ror(ref_dir)
    ecart_composantes = sorted(set(map(tuple, comp.values)) ^ set(map(tuple, comp_paysage.values)))
    projets_ids = set(projets["projet_id"])
    hors_projets = sorted(set(rows["project_id"]) - projets_ids)

    # Pays : pays de la structure ; un partenaire sans pays (non identifié) compte pour FR
    # (financeur national, FR compte tous les projets)
    sans_pays = parts["pays_code"].isna()
    cols = ["projet_id", "participation_id", "coordinateur", "montant"]
    pays = (parts.assign(entite_type="pays", entite_id=pays_entite(parts["pays_code"].fillna("FR")))
            [cols + ["entite_type", "entite_id"]].drop_duplicates(["participation_id", "entite_id"]))
    # projets dont tous les partenaires sont à l'étranger : comptés pour FR (sans participation)
    sans_fr = sorted(projets_ids - set(pays.loc[pays["entite_id"] == "FR", "projet_id"]))
    pays = pd.concat([pays, pd.DataFrame({"projet_id": sans_fr, "participation_id": None, "coordinateur": False,
                                          "montant": None, "entite_type": "pays", "entite_id": "FR"})],
                     ignore_index=True)
    etab = etab[etab["projet_id"].isin(projets_ids)].assign(entite_type="etablissement")
    lignes = pd.concat([pays, etab[cols + ["entite_type", "entite_id"]]], ignore_index=True)
    # vue avec composantes : lignes recopiées sous entite_type = etablissement_avec_composantes
    conso = vue_composantes(lignes, comp)

    # Effectifs : pays, établissements, établissements avec leurs composantes
    dims = ["annee_appel", "discipline_code", "instrument_code", "composante"]
    eff = _effectifs(pd.concat([lignes, conso], ignore_index=True), projets, dims)

    # Participations et projets (avec couverture du rattachement)
    parts = parts.rename(columns={"entities_id": "participant_id", "entities_name": "nom"})
    parts["siren"] = None   # identifiant des entreprises : à venir
    parts["rattachee"] = parts["participation_id"].isin(set(etab["participation_id"]))
    projets = projets.merge(parts.groupby("projet_id").agg(
        nb_participations=("participation_id", "nunique"),
        nb_participations_rattachees=("rattachee", "sum"),
        nb_partenaires_entreprises=("categorie", lambda s: int((s == "entreprise").sum()))).reset_index(),
        on="projet_id", how="left")
    for c in ["nb_participations", "nb_participations_rattachees", "nb_partenaires_entreprises"]:
        projets[c] = projets[c].fillna(0).astype(int)
    projets["statut"] = "laureat"
    cols_p = ["projet_id", "acronyme", "titre", "statut", "type", "annee_appel", "appel_code", "instrument_code",
              "groupe_instrument", "composante", "comite_code", "budget_total", "budget_finance", "source_montant", "topic_id",
              "topic_score", "aboutness_note", "topic_source", "discipline_code", "domaine_code", "doute",
              "nb_participations", "nb_participations_rattachees", "nb_partenaires_entreprises"]
    tables = {"anr_projets": _tables_projets(projets[cols_p], parts, lignes, etab), "anr_effectifs": eff}
    tables["anr_participations"] = tables["anr_projets"][["projet_id", "partenaires"]].explode("partenaires") \
        .dropna(subset=["partenaires"])
    tables["anr_participations"] = pd.concat(
        [tables["anr_participations"][["projet_id"]].reset_index(drop=True),
         pd.DataFrame(tables["anr_participations"]["partenaires"].tolist())], axis=1) \
        .merge(parts[["participation_id", "identifie_scanr", "source_montant"]], on="participation_id", how="left")
    tables["anr_participations"]["siren"] = tables["anr_participations"]["siren"].astype("string")

    # Entités présentes : nom (Paysage, sinon libellé scanR), pays FR pour les établissements
    noms_scanr = (rows.assign(ror=rows["participant_id"].map(p2r)).dropna(subset=["ror"])
                  .groupby("ror")["participant_nom"].agg(lambda s: s.mode().iloc[0] if s.notna().any() else None))
    paysage_ids = (rows.assign(ror=rows["participant_id"].map(p2r)).dropna(subset=["ror"])
                   .groupby("ror")["participant_id"].agg(lambda s: sorted(set(s))))
    # établissements à composantes présents seulement par leurs composantes : ajoutés (0 en propre)
    tot = (pd.concat([lignes, conso.assign(entite_type="etablissement")])
           .groupby(["entite_type", "entite_id"])["projet_id"].nunique().rename("n").reset_index())
    n_direct = lignes.groupby("entite_id")["projet_id"].nunique()
    n_conso = conso.groupby("entite_id")["projet_id"].nunique()
    etab_t = tot["entite_type"] == "etablissement"
    tot["nom"] = [(noms_ref.get(i) or noms_scanr.get(i) or i) if e else PAYS_NOMS.get(i, i)
                  for i, e in zip(tot["entite_id"], etab_t)]
    tot["pays_code"] = tot["entite_id"].where(~etab_t, "FR")
    tot["paysage_ids"] = [paysage_ids.get(i, []) if e else [] for i, e in zip(tot["entite_id"], etab_t)]
    tot["nb_laureats"] = tot["entite_id"].map(n_direct).fillna(0).astype(int)
    tot["nb_laureats_avec_composantes"] = tot["entite_id"].map(n_conso).fillna(tot["nb_laureats"]).astype(int)
    tables["anr_entites"] = tot[["entite_id", "entite_type", "nom", "pays_code", "paysage_ids", "nb_laureats",
                                 "nb_laureats_avec_composantes"]] \
        .sort_values(["entite_type", "nb_laureats"], ascending=[False, False])
    with duckdb.connect() as con:
        for nom, df in tables.items():
            con.register("t", df)
            con.execute(f"COPY t TO '{out / (nom + '.parquet')}' (FORMAT parquet, COMPRESSION zstd)")
            con.unregister("t")

    sr = le["sans_ror"]
    (sr.groupby(["participant_id", "participant_typologie_1"])
     .agg(nom=("participant_nom", "first"), nb_projets=("projet_id", "nunique")).reset_index()
     .sort_values("nb_projets", ascending=False)
     .to_csv(out / "anr_non_rattaches.csv", sep=";", index=False, encoding="utf-8"))
    super_organisations = sorted(
        [{"entite_id": p2r[s], "paysage_id": s, "nom": noms_ref.get(p2r[s]) or noms_scanr.get(p2r[s]),
          "composantes": [{"paysage_id": c, "entite_id": p2r.get(c),
                           "nom": noms_ref.get(p2r.get(c)) or noms_scanr.get(p2r.get(c))} for c in enfants],
          "nb_laureats": int(n_direct.get(p2r[s], 0)), "nb_laureats_avec_composantes": int(n_conso.get(p2r[s], 0))}
         for s, enfants in sup.items() if s in p2r], key=lambda x: -x["nb_laureats_avec_composantes"])
    le["controles"]["ecarts_composantes_scanr_paysage"] = [list(x) for x in ecart_composantes]

    # Contrôle : FR compte tous les projets
    nb_fr = int(eff.loc[eff["entite_id"] == "FR", "nb_laureats"].sum())
    prov, motifs_prov = annees_provisoires(projets, seuil_annee_complete, annees_provisoires_imposees)
    src = projets["topic_source"].fillna("non classé").value_counts().to_dict()
    instruments = instruments_meta(projets)
    meta = {
        "source": {"scanr": str(f_scanr), "date_fichier": dt.datetime.fromtimestamp(
            f_scanr.stat().st_mtime).date().isoformat(), "types": list(types)},
        "date_calcul": dt.date.today().isoformat(),
        "nomenclature_disciplinaire": nomenclature,
        "annees": sorted(int(a) for a in projets["annee_appel"].dropna().unique()),
        "annees_provisoires": prov,
        "annees_provisoires_motifs": {str(a): m for a, m in motifs_prov.items()},
        "candidatures_disponibles": False,
        "modes_comptage": {"projets": ["nb_laureats"], "participations": ["nb_participations_laureates"],
                           "coordination": ["nb_laureats_coordination"]},
        "instruments": instruments,
        "groupes": groupes_meta(projets),
        "groupe_defaut": ANR_GROUPE_DEFAUT,
        "composantes": composantes_meta(projets),
        "composante_defaut": ANR_COMPOSANTE_DEFAUT,
        "plan_action_url": ANR_PLAN_ACTION_URL,
        "super_organisations": super_organisations,
        "parametres": {"etablissements": "participations scanR (tableau de bord Financements par AAP), sans "
                                         "lignée OpenAlex", "topics": "aboutness",
                       "tous_partenaires": True, "aboutness_complet": aboutness_complet,
                       "instruments_alias": ANR_INSTRUMENTS_ALIAS, "groupes_instruments": ANR_GROUPES_INSTRUMENTS,
                       "annee_aapg": ANR_ANNEE_AAPG, "composantes_instruments": ANR_COMPOSANTES_INSTRUMENTS,
                       "composante_international_motif": ANR_COMPOSANTE_INTERNATIONAL_MOTIF,
                       "instruments_partenaire_entreprise": list(ANR_INSTRUMENTS_PARTENAIRE_ENTREPRISE),
                       "annees_provisoires_imposees": (None if annees_provisoires_imposees is None
                                                       else list(annees_provisoires_imposees)),
                       "seuil_annee_complete": seuil_annee_complete},
        "controles": {
            "nb_projets": int(len(projets)), "nb_participations": int(len(parts)),
            "nb_projets_fr": nb_fr,
            "nb_participations_sans_pays_comptees_fr": int(sans_pays.sum()),
            "nb_projets_partenaires_etrangers_comptes_fr": len(sans_fr),
            "pct_participations_identifiees": round(100 * parts["participant_id"].notna().mean(), 1),
            "pct_participations_rattachees": round(100 * parts["rattachee"].mean(), 1),
            "pct_projets_avec_etablissement": round(100 * (projets["nb_participations_rattachees"] > 0).mean(), 1),
            "participations_scanr": {**le["controles"], "source": str(f_part),
                                     "nb_projets_absents_base_projets": len(hors_projets),
                                     "exemples_projets_absents": hors_projets[:10]},
            "categories_partenaires": parts["categorie"].value_counts().to_dict(),
            "categories_source": parts["categorie_source"].fillna("aucune").value_counts().to_dict(),
            "partenariat_entreprise": partenariat_entreprise(projets, parts),
            # Instruments classés en appels spécifiques par défaut (aucune règle) : à relire
            "composantes": {"nb_projets": projets["composante"].value_counts().to_dict(),
                            "instruments_specifiques": sorted(set(projets.loc[projets["composante"] == "specifiques",
                                                                              "instrument_code"]))},
            "nb_instruments": len(instruments),
            "topic_source": src,
            "pct_projets_classes": round(100 * projets["discipline_code"].notna().mean(), 1),
            "montants_scanr": controle_montants,
        },
    }
    meta["methode"] = [
        "Source : base des projets de scanR, projets ANR financés (lauréats). Les candidatures ne sont "
        "pas encore disponibles : pas de taux de succès.",
        "Année : année de l'appel à projets (édition)."
        + (f" Années provisoires : {', '.join(map(str, prov))} ; les résultats de ces appels ne sont pas "
           "tous publiés." if prov else ""),
        "Instrument : instrument de l'appel générique (PRC, JCJC, PRCE, PRCI, PRME) depuis 2014, sinon "
        "l'appel (LabCom, ASTRID, programme blanc, programmes thématiques avant 2014...).",
        "Composantes : celles du plan d'action de l'ANR. L'appel à projets générique comprend ses cinq "
        "instruments, dont le PRCE (avec une entreprise) et le PRCI (international bilatéral), comme dans les "
        "bilans publiés par l'ANR ; « Europe et international » réunit MRSEI, Tremplin-ERC, Access-ERC et les "
        "appels transnationaux et bilatéraux hors appel générique ; « Partenariats avec les entreprises » réunit "
        "LabCom, Chaires industrielles et ASTRID ; les autres appels depuis 2014 sont des appels spécifiques "
        "(Flash, appels thématiques, Challenges). Les appels de 2005 à 2013, antérieurs à l'appel générique, "
        "sont regroupés à part.",
        "Tous les partenaires d'un projet comptent ; le nombre de projets coordonnés est donné à part.",
        "Établissements : participations de scanR, comme le tableau de bord « Financements par AAP » : la "
        "structure du partenaire et ses établissements tutelles, établissements français (universités, écoles, "
        "organismes de recherche). Deux vues : l'établissement seul, ou avec ses établissements composantes "
        "(par exemple PSL avec l'ENS, l'EPHE, l'ESPCI...).",
        "France : tous les projets (les partenaires sans pays connu, non identifiés dans scanR, sont comptés "
        "en France).",
        "Panel ERC : topic du titre et du résumé du projet par le classifieur OpenAlex (aboutness), "
        "pour tous les projets (lauréats et candidatures comparables), rattaché au panel par la même "
        "table que les articles.",
        "Montants : financement ANR des participations rattachées à l'entité ; une participation compte en "
        "entier pour sa structure et pour chacune de ses tutelles (les montants ne s'additionnent pas entre "
        "établissements). Avec les composantes, les montants de l'établissement et de ses composantes "
        "s'additionnent, comme dans le tableau de bord.",
        "Entreprises partenaires : structures du secteur privé dans scanR et, pour les LabCom, le partenaire "
        "non coordinateur (l'entreprise du laboratoire commun) ; elles n'ont pas encore d'identifiant SIREN.",
        "Comptage entier : un projet compte pour chaque établissement et chaque pays de ses partenaires.",
    ]
    meta["sources"] = (f"Source : scanR, base des projets ANR (fichier du {meta['source']['date_fichier']}) et "
                       "participations ; correspondance Paysage -> ROR ; classifieur de topics OpenAlex.")
    (out / "anr_meta.json").write_text(json.dumps(meta, indent=1, ensure_ascii=False))
    if verbose:
        c = meta["controles"]
        print(f"ANR : {c['nb_projets']:,} projets (FR {nb_fr:,}) ; participations identifiées "
              f"{c['pct_participations_identifiees']} %, rattachées à un établissement "
              f"{c['pct_participations_rattachees']} % ; projets avec au moins un établissement "
              f"{c['pct_projets_avec_etablissement']} % ; panel : {c['pct_projets_classes']} % (sources {src})")
        print(f"  instruments : {len(instruments)} ; groupes : "
              + " ; ".join(f"{g['code']} {g['nb_laureats']:,}" for g in meta["groupes"]))
        print(f"  partenariat entreprise : {c['partenariat_entreprise']}")
        print(f"  années provisoires : {motifs_prov or 'aucune'}")
        cp = c["participations_scanr"]
        print(f"  participations scanR : {cp['nb_lignes_etablissements']:,} lignes établissement, "
              f"{cp['nb_identifiants_sans_ror']} identifiants Paysage sans ROR ({cp['nb_lignes_sans_ror']:,} lignes) ; "
              f"{len(cp['ror_plusieurs_paysage'])} ROR avec plusieurs Paysage ; "
              f"{cp['nb_projets_absents_base_projets']} projets absents de la base des projets")
        print("  super-organisations : " + " ; ".join(
            f"{x['nom']} {x['nb_laureats']:,} / {x['nb_laureats_avec_composantes']:,}" for x in super_organisations[:8]))
        if nb_fr != c["nb_projets"]:
            print(f"  ATTENTION : FR compte {nb_fr:,} projets sur {c['nb_projets']:,}")
    return {"dossier": str(out), "fichiers": sorted(str(out / f"{n}.parquet") for n in tables),
            "complet": aboutness_complet, **meta["controles"]}
