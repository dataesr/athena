import gzip
import json
from pathlib import Path

import duckdb
import pandas as pd
import pytest

from project.server.main import entites, publish, startups


def write_parquet(path, rows):
    startups._ecrire_parquet(pd.DataFrame(rows), path)


@pytest.fixture
def startup_outputs(tmp_path, monkeypatch):
    frame = pd.DataFrame([
        {"siren_startup": "012345678", "date_creation_startup": "2020-01-01",
         "structures_liees_id": "12345678901234", "observation_etat": "01/01/2022",
         "incubateur_public_lib": ""},
        {"siren_startup": "012345678", "date_creation_startup": "2020-01-01",
         "structures_liees_id": "23456789012345", "observation_etat": "01/01/2022",
         "incubateur_public_lib": "Incubateur public"},
        {"siren_startup": "987654321", "date_creation_startup": "2020-01-01",
         "structures_liees_id": "", "observation_etat": "01/01/2022",
         "incubateur_public_lib": None},
    ])
    bpi = pd.DataFrame([{
        "siren": "012345678", "secteur": "Santé", "secteur_deeptech": "Biotech",
        "deeptech": "True", "eventdate": "2026-10-01",
    }])

    def download(dataset, **kwargs):
        assert kwargs == {"strict": True, "dtype": str}
        return {startups.STARTUPS_ESR_DATASET: frame, startups.STARTUPS_BPI_DATASET: bpi}[dataset]

    monkeypatch.setattr(startups, "get_ods_data", download)

    def rattacher(structures, ref_dir):
        structures = structures.assign(ligne=range(len(structures)))
        return structures, pd.DataFrame([
            {"ligne": 0, "ror": "012345678"}, {"ligne": 1, "ror": "023456789"},
        ])

    monkeypatch.setattr(startups, "rattacher_structures", rattacher)
    monkeypatch.setattr(startups, "tutelles_ror", lambda rors, data_dir: pd.DataFrame([
        {"ror": "012345678", "entite_id": "012345678"},
        {"ror": "012345678", "entite_id": "034567890"},
        {"ror": "023456789", "entite_id": "023456789"},
        {"ror": "023456789", "entite_id": "034567890"},
    ]))
    monkeypatch.setattr(startups, "charger_referentiel", lambda *args: None)
    monkeypatch.setattr(startups, "_entites", lambda rors, *args: pd.DataFrame([
        {"entite_id": ror, "entite_type": "etablissement", "nom": f"Nom {ror}",
         "sigle": None, "ville": None, "recherche": ror} for ror in rors
    ]))
    startups.compute_startups(str(tmp_path), str(tmp_path), verbose=False)
    return tmp_path


def test_startups_counts_and_contract(startup_outputs):
    dossier = startup_outputs / "innovation"
    effectifs = duckdb.read_parquet(str(dossier / "startups.parquet")).df()
    meta = json.loads((dossier / "startups_meta.json").read_text(encoding="utf-8"))
    assert "indicateur_id" not in effectifs
    assert "indicateur_id" not in meta
    annee = effectifs[effectifs["annee"] == 2020]
    assert annee.groupby("entite_id")["nb_startups"].sum().to_dict() == {
        "FR": 2, "012345678": 1, "023456789": 1, "034567890": 1,
    }
    assert annee.groupby("entite_id")["nb_startups_incubateur_public"].sum().to_dict() == {
        "FR": 1, "012345678": 1, "023456789": 1, "034567890": 1,
    }
    assert meta["controles"]["nb_siren_sans_ror_resolu"] == 1
    assert meta["bpi"]["source"]["dataset"] == startups.STARTUPS_BPI_DATASET
    assert set(annee["statut_bpi"]) == {"rattache", "absent"}
    assert annee.loc[annee["statut_bpi"] == "absent", "is_deeptech"].isna().all()
    schema = duckdb.sql(f"DESCRIBE SELECT * FROM read_parquet('{dossier / 'startups.parquet'}')").df()
    assert schema.set_index("column_name").loc["is_deeptech", "column_type"] == "BOOLEAN"
    zero = effectifs[effectifs["annee"] == 2019]
    assert (zero["nb_startups"] == 0).all()
    assert set(zero["statut_bpi"]) == {"non_applicable"}


def make_biblio(data_dir):
    write_parquet(data_dir / "indicateurs" / "panel_erc_entites.parquet", [
        {"entite_id": "FR", "entite_type": "pays", "nom": "France", "pays_code": "FR",
         "type_openalex": None, "nb_articles": 50, "pays_compare": True, "tutelles": [],
         "nb_structures_rattachees": 0},
        {"entite_id": "012345678", "entite_type": "etablissement", "nom": "Établissement",
         "pays_code": "FR", "type_openalex": "education", "nb_articles": 10,
         "pays_compare": False, "tutelles": [], "nb_structures_rattachees": 0},
    ])


def test_shared_entities_preserve_selector(startup_outputs):
    make_biblio(startup_outputs)
    kwargs = dict(nomenclature="panel_erc", data_dir=str(startup_outputs), etabs_path=None,
                  referentiel_source=None, erc_dir=None, prix_dir=None, verbose=False)
    result = entites.construire_entites(**kwargs).set_index("entite_id")
    assert result.index.is_unique
    assert set(result.index) == {"FR", "012345678", "023456789", "034567890"}
    assert bool(result.loc["012345678", "selecteur"])
    assert not bool(result.loc["023456789", "selecteur"])
    assert result.loc["023456789", "nom"] == "Nom 023456789"
    assert result.loc["FR", "selecteur"]


def test_france_added_when_missing_from_bibliometrics(startup_outputs):
    make_biblio(startup_outputs)
    path = startup_outputs / "indicateurs" / "panel_erc_entites.parquet"
    frame = duckdb.read_parquet(str(path)).df()
    startups._ecrire_parquet(frame[frame["entite_id"] != "FR"], path)
    result = entites.construire_entites(
        "panel_erc", str(startup_outputs), etabs_path=None, referentiel_source=None,
        erc_dir=None, prix_dir=None, verbose=False,
    ).set_index("entite_id")
    assert result.loc["FR", "nom"] == "France"
    assert result.loc["FR", "selecteur"]


def test_publish_contract_and_reject_old_outputs(startup_outputs, monkeypatch):
    make_biblio(startup_outputs)
    data = startup_outputs
    disc = data / "disciplines.parquet"
    write_parquet(disc, [{"discipline_code": "PE1", "discipline_nom": "Test", "domaine_code": "PE"}])
    write_parquet(data / "indicateurs" / "panel_erc_effectifs.parquet", [{"annee": 2020}])
    write_parquet(data / "revues_tete" / "panel_erc.parquet", [{"annee": 2020}])
    monkeypatch.setattr(publish, "disciplines_path", lambda *args: disc)
    kwargs = dict(nomenclature="panel_erc", data_dir=data, etabs_path=None, verbose=False,
                  referentiel_source=None, erc_dir=None, prix_dir=None, viviers_dir=None)
    tables = publish._tables(**kwargs)
    assert {"startups", "startups_meta", "entites"} <= tables.keys()
    assert not {"innovation_effectifs", "innovation_entites", "innovation_meta"} & tables.keys()
    assert set(tables["startups"]["entite_id"]) <= set(tables["entites"]["entite_id"])
    assert all("indicateur_id" not in dict(index) for index in publish.INDEX["startups"])
    out = data / "publication_test"
    manifest = publish.publish(nomenclature="panel_erc", data_dir=str(data), etabs_path=None,
                               out_dir=str(out), referentiel_source=None, erc_dir=None,
                               prix_dir=None, viviers_dir=None, copublications=False, verbose=False)
    assert {"startups", "startups_meta", "entites"} <= manifest["collections"].keys()
    assert not {"innovation_effectifs", "innovation_entites", "innovation_meta"} & manifest["collections"].keys()
    with gzip.open(out / "startups.jsonl.gz", "rt", encoding="utf-8") as file:
        assert "indicateur_id" not in json.loads(file.readline())
    fichier = data / "innovation" / "startups_meta.json"
    meta = json.loads(fichier.read_text(encoding="utf-8"))
    fichier.write_text(json.dumps({**meta, "indicateur_id": "INN-STU-01"}), encoding="utf-8")
    with pytest.raises(ValueError, match="relancer compute_startups"):
        publish._tables(**kwargs)
    fichier.write_text(json.dumps({**meta, "empreinte_effectifs_sha256": "incorrect"}), encoding="utf-8")
    with pytest.raises(ValueError, match="Sorties startups incohérentes"):
        publish._tables(**kwargs)
    fichier.write_text(json.dumps({**meta, "bpi": None}), encoding="utf-8")
    with pytest.raises(ValueError, match="Sorties startups sans BPI"):
        publish._tables(**kwargs)


def test_missing_startup_entities_is_an_error(startup_outputs, monkeypatch):
    make_biblio(startup_outputs)
    (startup_outputs / "innovation" / "startups_entites.parquet").unlink()
    disc = startup_outputs / "disciplines.parquet"
    write_parquet(disc, [{"discipline_code": "PE1", "discipline_nom": "Test", "domaine_code": "PE"}])
    write_parquet(startup_outputs / "indicateurs" / "panel_erc_effectifs.parquet", [{"annee": 2020}])
    write_parquet(startup_outputs / "revues_tete" / "panel_erc.parquet", [{"annee": 2020}])
    monkeypatch.setattr(publish, "disciplines_path", lambda *args: disc)
    with pytest.raises(FileNotFoundError, match="Sorties startups incomplètes"):
        publish._tables("panel_erc", startup_outputs, None, False, referentiel_source=None,
                        erc_dir=None, prix_dir=None, viviers_dir=None)


def test_bpi_matching_conflicts_and_missing_values():
    frame = pd.DataFrame([
        {"siren": "012345678", "secteur": "Santé", "secteur_deeptech": "Biotech",
         "deeptech": "True", "eventdate": "2026-10-01"},
        {"siren": "012345678", "secteur": "Santé", "secteur_deeptech": "Biotech",
         "deeptech": "True", "eventdate": "2026-10-01"},
        {"siren": "123456789", "secteur": "Non sectorisée", "secteur_deeptech": "",
         "deeptech": "False", "eventdate": "2026-10-01"},
        {"siren": "234567890", "secteur": "Santé", "secteur_deeptech": "",
         "deeptech": "", "eventdate": "2026-10-01"},
        {"siren": "234567890", "secteur": "Énergie", "secteur_deeptech": "",
         "deeptech": "", "eventdate": "2026-10-01"},
        {"siren": "12345678", "secteur": "Santé", "secteur_deeptech": "",
         "deeptech": "False", "eventdate": "2026-10-01"},
    ])
    esr = [{"siren": siren, "annee": 2020, "incubateur_public": False} for siren in (
        "012345678", "123456789", "234567890", "345678901",
    )]
    classification = startups._secteurs_bpi(frame)
    base = pd.DataFrame([
        {"entite_type": "pays", "entite_id": "FR", "annee": 2020, "nb_startups": 4,
         "statut": "provisoire"},
        {"entite_type": "etablissement", "entite_id": "012345678", "annee": 2020,
         "nb_startups": 1, "statut": "provisoire"},
    ])
    effectifs, meta = startups._enrichir_secteurs(
        esr, {("012345678", "012345678", 2020)}, base, frame, classification, "2026-11-30"
    )
    rows = effectifs[effectifs["entite_id"] == "FR"].set_index("statut_bpi")
    assert "Biotech" in set(rows.loc[["rattache"], "secteur_deeptech"])
    non_sectorisee = rows.loc[["rattache"]].query("secteur == 'Non sectorisée'").iloc[0]
    assert not non_sectorisee["is_deeptech"]
    assert non_sectorisee["secteur_deeptech"] == "Non renseigné"
    assert rows.loc["conflit", "secteur"] == "Non renseigné"
    assert rows.loc["absent", "secteur"] == "Non renseigné"
    assert effectifs.loc[effectifs["entite_id"] == "FR", "nb_startups"].sum() == 4
    assert effectifs.loc[effectifs["entite_type"] == "etablissement", "nb_startups"].sum() == 1
    assert not effectifs.loc[effectifs["secteur"] == "Non sectorisée", "is_deeptech"].iloc[0]
    assert effectifs.loc[effectifs["statut_bpi"] == "absent", "is_deeptech"].isna().all()
    controles = meta["controles"]
    assert (controles["nb_siren_bpi_invalides"], controles["nb_siren_bpi_doublons"],
            controles["nb_siren_bpi_conflits"]) == (1, 2, 1)
    assert (controles["nb_siren_esr_rattaches_bpi"], controles["nb_siren_esr_conflits_bpi"],
            controles["nb_siren_esr_absents_bpi"]) == (2, 1, 1)
    assert controles["dates_observation"] == ["2026-10-01"]


def test_bpi_invalid_schema_and_boolean():
    with pytest.raises(ValueError, match="Colonnes startups BPI absentes"):
        startups._secteurs_bpi(pd.DataFrame([{"siren": "012345678"}]))
    with pytest.raises(ValueError, match="Valeur deeptech BPI invalide"):
        startups._secteurs_bpi(pd.DataFrame([{
            "siren": "012345678", "secteur": "", "secteur_deeptech": "",
            "deeptech": "inconnu", "eventdate": "2026-10-01",
        }]))


def test_incubateur_column_and_values():
    frame = pd.DataFrame([{
        "siren_startup": "012345678", "date_creation_startup": "2020-01-01",
        "structures_liees_id": "", "observation_etat": "01/01/2022",
        "incubateur_public_lib": ["Incubateur"],
    }])
    lignes, _, _ = startups._lignes_startups(frame)
    assert lignes[0]["incubateur_public"]
    with pytest.raises(ValueError, match="incubateur_public_lib"):
        startups._lignes_startups(frame.drop(columns=["incubateur_public_lib"]))


def test_bpi_pipeline_and_publication(startup_outputs, monkeypatch):
    data = startup_outputs
    dossier = data / "innovation"
    avant = duckdb.read_parquet(str(dossier / "startups.parquet")).df()
    esr = duckdb.read_parquet(str(dossier / "startups_brut.parquet")).df()
    bpi = pd.DataFrame([{
        "siren": "012345678", "secteur": "Énergie", "secteur_deeptech": "Biotech",
        "deeptech": "True", "eventdate": "2026-10-01",
    }])
    demandes = []

    def download(dataset, **kwargs):
        assert kwargs == {"strict": True, "dtype": str}
        demandes.append(dataset)
        return {startups.STARTUPS_ESR_DATASET: esr, startups.STARTUPS_BPI_DATASET: bpi}[dataset]

    monkeypatch.setattr(startups, "get_ods_data", download)
    resultat = startups.compute_startups(str(data), str(data), verbose=False)
    assert demandes == [startups.STARTUPS_ESR_DATASET, startups.STARTUPS_BPI_DATASET]
    apres = duckdb.read_parquet(str(dossier / "startups.parquet")).df()
    pd.testing.assert_series_equal(
        avant.groupby(["entite_id", "annee"])["nb_startups"].sum(),
        apres.groupby(["entite_id", "annee"])["nb_startups"].sum(),
    )
    assert set(apres.loc[apres["statut_bpi"] == "rattache", "secteur"]) == {"Énergie"}
    assert set(apres.loc[apres["statut_bpi"] == "absent", "secteur"]) == {"Non renseigné"}
    assert {path.name for path in dossier.glob("startups*.parquet")} == {
        "startups.parquet", "startups_brut.parquet", "startups_entites.parquet", "startups_non_rattaches.parquet",
    }
    assert {Path(path).name for path in resultat["fichiers"]} == {
        "startups.parquet", "startups_entites.parquet", "startups_meta.json", "startups_non_rattaches.parquet",
    }
    make_biblio(data)
    disc = data / "disciplines.parquet"
    write_parquet(disc, [{"discipline_code": "PE1", "discipline_nom": "Test", "domaine_code": "PE"}])
    write_parquet(data / "indicateurs" / "panel_erc_effectifs.parquet", [{"annee": 2020}])
    write_parquet(data / "revues_tete" / "panel_erc.parquet", [{"annee": 2020}])
    monkeypatch.setattr(publish, "disciplines_path", lambda *args: disc)
    kwargs = dict(nomenclature="panel_erc", data_dir=data, etabs_path=None, verbose=False,
                  referentiel_source=None, erc_dir=None, prix_dir=None, viviers_dir=None)
    tables = publish._tables(**kwargs)
    assert "startups" in tables
    assert tables["startups_meta"]["bpi"]["source"]["dataset"] == startups.STARTUPS_BPI_DATASET
    assert "siren" not in tables["startups"]
    out = data / "publication_secteurs_test"
    manifest = publish.publish(nomenclature="panel_erc", data_dir=str(data), etabs_path=None,
                               out_dir=str(out), referentiel_source=None, erc_dir=None,
                               prix_dir=None, viviers_dir=None, copublications=False, verbose=False)
    assert "startups" in manifest["collections"]
    assert {name for name in manifest["collections"] if name.startswith("startups")} == {"startups", "startups_meta"}
    with gzip.open(out / "startups.jsonl.gz", "rt", encoding="utf-8") as file:
        published = [json.loads(line) for line in file]
    assert any(row["secteur_deeptech"] == "Biotech" and row["is_deeptech"] is True for row in published)
    assert any(row["statut_bpi"] == "absent" and row["is_deeptech"] is None for row in published)
    assert all("siren" not in row for row in published)


def test_bpi_download_error_does_not_change_base_outputs(startup_outputs, monkeypatch):
    dossier = startup_outputs / "innovation"
    esr = duckdb.read_parquet(str(dossier / "startups_brut.parquet")).df()
    avant = (dossier / "startups_meta.json").read_bytes()

    def download(dataset, **kwargs):
        if dataset == startups.STARTUPS_BPI_DATASET:
            raise RuntimeError("accès BPI refusé")
        return esr

    monkeypatch.setattr(startups, "get_ods_data", download)
    with pytest.raises(RuntimeError, match="accès BPI refusé"):
        startups.compute_startups(str(startup_outputs), str(startup_outputs), verbose=False)
    assert (dossier / "startups_meta.json").read_bytes() == avant


def test_startups_pipeline_and_compute_entrypoints(startup_outputs):
    from project.server.main import pipeline, tasks

    data = str(startup_outputs)
    assert [step for step in pipeline.STEPS if step.startswith("startups")] == ["startups"]
    assert [step for step in tasks.ETAPES if step.startswith("startups")] == ["startups"]
    assert "startups" not in tasks.PAR_DEFAUT
    result = pipeline.run(steps=["startups"], data_dir=data, archive=False)
    assert result["startups"]["nb_siren"] == 2
    result = tasks._compute({"steps": ["startups"], "params": {
        "startups": {"data_dir": data, "ref_dir": data, "verbose": False},
    }})
    assert result["startups_resultat"]["nb_siren"] == 2
    meta = json.loads((startup_outputs / "innovation" / "startups_meta.json").read_text(encoding="utf-8"))
    assert meta["bpi"]["source"]["dataset"] == startups.STARTUPS_BPI_DATASET
