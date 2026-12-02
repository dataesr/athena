# Spécifications — volet Innovation du tableau de bord Recherche

**Statut : proposition de cadrage, à valider avant développement.** Ce document
ne décrit pas des indicateurs déjà produits. Il s'adresse aussi bien à une personne
qu'à un agent chargé de l'implémentation.

## 1. Objet et périmètre

La demande ministérielle vise une analyse, institut par institut au sein des ONR,
du stock de chercheurs et des recrutements des cinq dernières années. Ce volet
traite uniquement de **résultats et collaborations d'organisations** : brevets,
projets collaboratifs, mentions d'entreprises privées et créations de startups.
Il ne permet ni d'identifier le stock de chercheurs, ni d'attribuer ces résultats
aux seules personnes recrutées sur cinq ans. Une somme glissante de résultats
sur cinq ans n'est **pas** le flux de recrutements demandé.

Trois vues sont visées :

| Vue            | Question                                             | Sélection                                                                                                  |
| -------------- | ---------------------------------------------------- | ---------------------------------------------------------------------------------------------------------- |
| PROFIL         | Quel est le profil d'innovation d'un établissement ? | Établissement, année ou période, panel ERC ou toutes disciplines                                           |
| ÉTABLISSEMENTS | Comment comparer des établissements ?                | Plusieurs établissements, même année ou période, même discipline                                           |
| INTERNATIONAL  | Quelle place occupe la France parmi d'autres pays ?  | Pays participants ou déposants, même période et même discipline, seulement si la couverture est comparable |

La maille de départ est l'établissement, identifié par son ROR, **pas l'institut
d'un ONR**. Un institut n'a pas nécessairement de ROR propre et ne peut pas être
reconstitué en répartissant arbitrairement le ROR de l'organisme. Une future maille
institut nécessitera un identifiant dédié et des liens laboratoire → institut
datés, documentés et validés par les ONR. Le RNSR, Paysage et les référentiels
internes sont des pistes ; leur couverture et leur qualité restent à vérifier.

Principes : sources réutilisables en priorité, lots indépendants, reproductibilité,
publication des limites et aucun résultat manquant présenté comme zéro. La
présence d'une source dans scanR ne garantit ni son exhaustivité, ni le droit de
redistribution de ses données détaillées ou agrégées.

### Lecture pour la décision publique

Le tableau de bord doit aider à répondre à quatre questions distinctes :

1. **Production de connaissances valorisables** : quelles technologies issues de
   la recherche française donnent lieu à des inventions protégées et dans quels
   domaines ?
2. **Passage de la recherche à l'usage** : quelles collaborations public-privé,
   licences, créations d'entreprises issues de la recherche ou autres voies de
   transfert sont observées ?
3. **Capacité à changer d'échelle** : ces résultats attirent-ils des partenaires
   et financements, se maintiennent-ils dans le temps et atteignent-ils des
   marchés ou des usages ?
4. **Positionnement international** : comment évoluent la part et la
   spécialisation de la France, à périmètre et couverture comparables ?

Un nombre de startups, de brevets ou de projets est un volume d'activité, pas à
lui seul une mesure d'impact, de qualité, d'additionnalité des financements
publics ou de retombées économiques. Présenter un tableau de bord équilibré :
résultats, liens avec la recherche, trajectoires et comparaison, avec
définitions, dénominateurs et état de couverture. Les créations de startups ESR
et les participations à Horizon Europe sont des signaux utiles, mais ne
représentent pas à elles seules l'innovation de la recherche française.

## 2. Ce que fait déjà Athena

Les éléments ci-dessous sont les points d'appui réels du dépôt :

- [extract_works.py](../project/server/main/extract_works.py) extrait les works
  OpenAlex en Parquet : identifiant, année, **topic principal**, pays et liens
  work–institution. Les works sans topic principal sont exclus de cette extraction.
  Elle ne conserve pas le DOI : un appariement scanR → OpenAlex par DOI nécessite
  donc une extraction complémentaire ou une modification maîtrisée de l'extraction.
- [disciplines.py](../project/server/main/disciplines.py) charge la table
  [topics OpenAlex → panels ERC](../topics/openalex_topics_erc_panels.json) :
  **un topic → un panel**, avec une alternative pour les cas douteux. La table
  existe déjà ; les publications utilisent leur topic principal, pas une
  affectation multi-panels.
- [indicators.py](../project/server/main/indicators.py) compte en **entier** un
  article une fois par pays et par établissement présent, y compris les tutelles
  via la lignée OpenAlex corrigée. `MONDE` compte chaque article une fois.
  Le fractionnement du top 10 % concerne le traitement des ex aequo, pas
  l'attribution institutionnelle.
- [horizon.py](../project/server/main/horizon.py) lit les participations Horizon
  Europe des jeux ESR, normalise les identifiants et rattache structures et
  tutelles RNSR aux ROR actuels via Paysage. [erc.py](../project/server/main/erc.py)
  compte des projets ERC distincts en entier par entité et utilise l'**année
  d'appel**, le panel natif et la structure au dépôt ou à la signature selon le
  jeu. Le jeu des candidatures est privé ; les lauréats sont le point de départ
  envisagé ici, sous réserve de confirmer accès et droits.
- [extract_awards.py](../project/server/main/extract_awards.py) calcule des
  financements OpenAlex par **pays du financeur**, année de début et topic
  principal. Ce n'est pas un calcul de projets Pilier 2 par établissement
  bénéficiaire. [projects.py](../project/server/main/projects.py) charge des
  projets scanR dans MongoDB ; ce n'est pas le pipeline d'indicateurs décrit ici.
- [publish.py](../project/server/main/publish.py), [pipeline.py](../project/server/main/pipeline.py)
  et [tasks.py](../project/server/main/tasks.py) organisent calculs et publication.
  Le [contrat de données](../CONTRAT_DONNEES.md) prescrit des noms français,
  des effectifs stockés et des ratios calculés à la lecture.

## 3. Conventions proposées

### 3.1 Grain et rattachements

Le triplet souhaité est `entite_id × annee × discipline_code`, complété par
`entite_type`, l'indicateur, son périmètre et sa version. Il n'est pas toujours
observable : les startups, brevets et projets sans discipline fiablement classée
restent disponibles **toutes disciplines**, sans être inventés dans un panel.

`entite_type` : `etablissement` (ROR court), `pays` (ISO2, France `FR`) ou
`monde` (`MONDE`). Il faut relier les établissements à la collection commune
`entites`, y compris ceux présents uniquement dans l'innovation ; vérifier leur
présence dans le sélecteur. Les liens indirects de tutelle sont conservés avec
leur origine. Successeurs Paysage et lignée OpenAlex décrivent une lecture avec
**structures actuelles**, pas nécessairement les tutelles à la date du résultat.
Ne pas assimiler un lien indirect à la propriété juridique d'un brevet ou à un
bénéficiaire effectif de financement.

Par défaut, pour rester comparable aux autres volets : **comptage entier**,
objet distinct une fois par entité, année et panel. Un objet partagé compte
pour chacune de ses entités ; les sommes entre établissements ou pays peuvent
donc dépasser le total France ou monde. Le total France et `MONDE` sont
calculés directement sur les objets distincts, jamais par somme des ROR. Un
mode fractionnaire serait une option ultérieure, distincte, après définition du
périmètre des participants, des tutelles et des identifiants non résolus ; il
ne faut pas le mélanger au mode entier.

La période glissante de cinq années civiles se calcule pour les flux par
somme des effectifs annuels **si chaque objet n'a qu'une année de référence**.
Les stocks et les nombres d'entreprises distinctes sur plusieurs années ne sont
pas additifs : recalculer les distincts sur la période ou ne pas proposer ce
cumul. Les montants ne sont additionnables qu'à devise et définition identiques.

### 3.2 Discipline

Les 28 panels (`PE1`–`PE11`, `LS1`–`LS9`, `SH1`–`SH8`) constituent le
référentiel cible. `discipline_code = null` signifie « non classé » ; la
sélection toutes disciplines inclut les lignes classées **et** non classées.
Ne pas stocker en plus une ligne `ALL` dans la même table, pour éviter de la
compter deux fois. Une sélection par panel exclut les non-classés et indique
le taux de classement ; si aucun classement valide n'existe pour une source,
l'indicateur est marqué **indisponible pour ce panel**, pas zéro.

| Objet           | Approche initiale                                                                   | Statut                                                                                |
| --------------- | ----------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------- |
| Publication     | Topic principal du work OpenAlex apparié, puis table Athena existante               | Disponible après appariement et contrôle du périmètre                                 |
| Brevet          | CPC natif pour la navigation technologique ; correspondance CPC → ERC expérimentale | À construire et valider : CPC est une classification technologique, pas disciplinaire |
| Projet Pilier 2 | Aucun panel ERC présumé ; texte et nomenclature du programme comme pistes           | À construire et valider ; un cluster n'est pas un panel ERC                           |
| Startup         | `secteur` et `secteur_deeptech` BPI pour segmenter l'activité de l'entreprise ; pas d'affectation ERC directe | Non classée par défaut : secteur économique et discipline de recherche ne sont pas équivalents ; une correspondance exploratoire doit être validée et pouvoir s'abstenir |

Pour les brevets et projets, comparer une table explicite plusieurs-à-plusieurs
CPC/discipline ou un classifieur fondé sur titre et résumé, éventuellement
informé par la bibliométrie liée. Aucune méthode n'est imposée avant étude de
faisabilité. Pour préserver l'additivité des panels, retenir au maximum **un
panel principal** par objet en version publiée, avec possibilité d'abstention.
Les autres hypothèses et scores restent en données de contrôle. Versionner
mapping, modèle, seuil, vocabulaire et échantillon de validation ; mesurer
précision, rappel et couverture par panel, année et source, pas seulement la
performance globale. Une éventuelle répartition pondérée multi-panels est un
mode séparé à spécifier ultérieurement.

### 3.3 Parts et états

Une part est un ratio calculé après agrégation des numérateurs et dénominateurs
sur le même périmètre, année, discipline, méthode et version. Si le dénominateur
est nul ou indisponible : ratio `null`, jamais zéro ni infini. La part d'un
établissement dans la France peut être calculée si ses objets sont un sous-ensemble
du périmètre France ; la somme de ces parts peut dépasser 100 % à cause des
tutelles et copropriétés.

Pour chaque indicateur et sélection, distinguer : `disponible` (zéro observable
autorisé), `provisoire` (délai ou couverture incomplète), `indisponible`
(source ou combinaison non couverte), et `non_classe` pour les objets sans
panel. Documenter les années effectivement couvertes, la date d'observation,
les exclusions, les taux de rattachement et la méthode. Aucun seuil d'affichage
automatique n'est retenu sans validation métier.

## 4. Sources et faisabilité

Constats issus de la lecture du dépôt, des deux pièces jointes et d'une exploration
des schémas scanR et du jeu ESR. Il s'agit de constats ponctuels, non d'un audit
statistique ou juridique.

| Source                                                                                                                       | Ce qui est observable                                                                                                                                                          | Conditions et limites                                                                                                                                                                                                                                                                  |
| ---------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `scanr-patents`                                                                                                              | `inpadocFamily`, `applicants.ids`, pays, `cpc`, documents `patents` avec dates de dépôt et de publication                                                                      | Un exemple comporte plusieurs documents pour une famille. Origine, périmètre géographique, droit d'usage et signification de `year` restent à confirmer. Pas de champ explicite de date de priorité identifié dans le schéma consulté.                                                 |
| `scanr-projects` / `scanr-participations`                                                                                    | Identifiant projet, type, `startDate`, participants, `participation_funding` et budget de projet                                                                               | `budgetFinanced` est au niveau projet ; ne pas le traiter comme montant reçu par chaque participant. Pilier 2, types d'entreprise, devises et droits à vérifier.                                                                                                                       |
| [Horizon Europe — entités](https://data.enseignementsup-recherche.gouv.fr/explore/dataset/fr-esr-horizon-projects-entities/) | Source déjà utilisée par `horizon.py`, une ligne de participation ; `pilier_code`, `call_year`, identifiants et pays ; le champ source `fund_eur` est la contribution en euros | Accès API observé sans authentification, mais métadonnée `visibility=domain` : confirmer la pérennité d'accès et les droits de redistribution. `horizon.py` ne garde pas encore `fund_eur` dans ses données normalisées. Horizon Europe uniquement, pas de rétropolation Horizon 2020. |
| `scanr-publications`                                                                                                         | `structured_acknowledgments.private_companies`, noms, mentions, rôles ; identifiants externes dont DOI                                                                         | Un exemple observé contient un rôle `funding`, ce qui ne prouve pas que toutes les mentions sont des financements. Couverture, méthode d'extraction, taux d'erreur, droits et identifiants OpenAlex à vérifier.                                                                        |
| [Startups ESR](https://data.enseignementsup-recherche.gouv.fr/explore/assets/fr-esr-startup-esr-france/)                     | SIREN, date de création, structures liées, actifs, accompagnement, statut et observation                                                                                       | Licence Ouverte v2.0 selon la pièce jointe. Recensement ONR depuis 2012, complété par IRP et SATT ; couverture variable et délai de repérage.                                                                                                                                          |
| [`fr-bpi-data-perimetres-startups`](fr-bpi-data-perimetres-startups.csv)                                                     | Copie locale fournie le 27 novembre 2026 : SIREN, `date_entree`, `secteur`, `secteur_deeptech`, indicateurs deeptech/greentech/industrie et champs de millésime                 | Accès ODS privé via `ODS_API_KEY` confirmé par l'utilisateur ; publication des agrégats autorisée, licence exacte à confirmer. Sans clé, l'API répond 404. La date d'entrée n'est pas une date de création ; le calcul ne dépend pas de la copie locale. |
| Jeux BPI de financement et de levées (`fr-bpi-data-financement-entreprises`, `fr-bpi-data-levees-de-fonds`)                 | SIREN, événement et date, montants, devise et catégorie/type de financement selon le jeu                                                                                      | Copies locales de travail ; couverture, droits, complétude, doublons entre jeux et sens des montants à qualifier. Un événement recensé ne prouve ni le versement, ni son lien avec une recherche ESR. Ne pas additionner des totaux de tours répétés sur plusieurs lignes. |
| Labcom, Carnot, Cifre, CIR                                                                                                   | Besoins recensés par la note DGRI                                                                                                                                              | Sources, champs, rattachements et droits à obtenir ; pas d'indicateur publié par défaut.                                                                                                                                                                                               |

### 4.1 Résultats de la qualification initiale (18 novembre 2026)

Les chiffres ci-dessous proviennent d'une lecture complète de l'API du jeu
startups et d'agrégations de l'API du jeu Horizon à cette date. Ils décrivent
le millésime consulté, pas une garantie de couverture historique ni de droits.

**Startups ESR**

- Le jeu renvoie 4 680 enregistrements. 10 n'ont pas de SIREN ; parmi les
  4 670 SIREN renseignés, aucun doublon n'a été observé.
- 21 dates de création et 22 statuts sont absents. 1 915 lignes (40,9 %) n'ont
  ni `structures_liees_id` ni `structures_liees`; les autres 2 765 ont un lien.
- Les liens comptent 15 245 identifiants et 200 valeurs distinctes, toutes de
  14 chiffres (forme de SIRET). Deux lignes ont un nombre d'identifiants
  différent du nombre de noms dans `structures_liees` : ne pas joindre ces
  deux champs par position.
- Une recherche exacte de 109 SIRET distincts (présents dans les 100 premières
  lignes du jeu) les retrouve tous dans `scanr_organizations`. Elle retourne
  114 documents d'organisation, dont 108 (94,7 %) portent un identifiant ROR.
  Certains SIRET apparaissent sur plusieurs documents : ces pourcentages sont
  des comptes de documents, pas une couverture par SIRET ni une validation de
  correspondance unique. Résoudre les 200 SIRET, mesurer pour chacun le nombre
  de documents et de ROR distincts, et mettre les ambiguïtés en contrôle avant
  de calculer.
- `observation_etat` est renseigné dans toutes les lignes et vaut
  `07-07-2026` dans le millésime consulté. Le champ annoncé
  `incubateur_public_id` est absent ; `incubateur_public_lib` est renseigné
  dans 2 559 lignes. STU-04 ne peut donc pas s'appuyer sur un identifiant
  stable d'incubateur dans ce millésime.
- Les années de création vont de 1974 à 2026 ; les métadonnées jointes
  signalent un repérage plus fiable depuis 2012 et des retards de complétude.
  Exclure les dates manquantes des séries annuelles, afficher leur nombre et
  traiter 2026 comme année incomplète.

**Horizon Europe**

- L'API a répondu sans clé lors du test. Le jeu contient 146 887 participations ;
  `pilier_code=HORIZON.2` en représente 86 942, pour 5 270 `project_id`
  distincts dans l'agrégation testée. Les accès et la réconciliation des
  projets entre millésimes restent à documenter.
- Au Pilier 2, 56 326 participations déclarent une source d'identifiant
  `paysage`, 311 `ror`, 106 `siren`, 1 `siret` et 30 198 n'ont pas de
  `entities_id_source`. Les exemples sans source contiennent des identifiants
  numériques qui semblent être des SIREN, mais ne doivent pas être classés
  ainsi sans contrôle. Le rattachement existant par Paysage couvre donc une
  partie des lignes, pas la totalité.
- `panel_code` est null dans les 86 942 lignes Pilier 2 consultées ; les
  exemples hors Pilier 2 peuvent contenir des codes tels que `ENG` ou `PHY`,
  qui ne sont pas les 28 panels ERC. Aucun de ces codes ne doit être publié
  comme panel ERC sans table de correspondance validée.
- `fund_eur` est décrit comme financement obtenu en euros au niveau de la
  participation. Avant PRJ-02, vérifier son traitement pour les partenaires
  associés et la règle de rattachement aux tutelles ; la fonction
  `horizon.participations()` ne le transporte pas encore.
- Le Pilier 2 comporte 6 projets / 92 participations d'appel 2026, tous au
  statut `UNDER_PREPARATION` dans les données consultées ; 2025 contient aussi
  7 462 participations à ce statut. Le filtre des projets financés doit donc
  traiter `status_code` explicitement et valider avec le producteur quels
  statuts (signés, clos, suspendus, terminés) correspondent à un financement
  effectivement obtenu. Exclure les lignes en préparation du nombre de projets
  financés ; afficher les années récentes comme provisoires.

#### Qualification complémentaire Horizon (20 novembre 2026)

Les résultats suivants proviennent de requêtes d'agrégation de l'[API ODS du
jeu des lauréats](https://data.enseignementsup-recherche.gouv.fr/api/explore/v2.1/catalog/datasets/fr-esr-horizon-projects-entities/records)
avec `pilier_code="HORIZON.2"`. Ils décrivent le jeu consulté, pas une
garantie de couverture ni les règles sémantiques du producteur.

| `status_code`       | Participations | Projets distincts indiqués par l'API |
| ------------------- | -------------: | -----------------------------------: |
| `SIGNED`            |         75 913 |                                4 563 |
| `CLOSED`            |          2 932 |                                  203 |
| `SUSPENDED`         |            285 |                                   21 |
| `TERMINATED`        |            109 |                                    9 |
| `UNDER_PREPARATION` |          7 703 |                                  461 |

Toutes ces lignes ont `stage="successful"` : ce champ ne permet donc pas à lui
seul de distinguer les projets en préparation. La description du champ
`status_code` ne définit pas les codes ; notamment, ne pas déduire d'un statut
terminé, clos ou suspendu que le financement a effectivement été perçu. La
sélection des statuts pour PRJ-01 reste à valider avec le producteur.
Pour le pilote, le périmètre retenu est `SIGNED` uniquement, avec un libellé
« projets à convention signée » et un statut provisoire ; tous les types de
participants sont comptés. Ce choix n'établit pas le versement d'un financement.
La lecture complète de l'export CSV public consulté le 20 novembre ne révèle
aucun projet Pilier 2 avec plusieurs statuts ou plusieurs années d'appel non
vides ; ce contrôle sera répété par le calcul sur chaque nouvelle extraction.

Les lignes `SIGNED` comprennent 65 804 participations `beneficiary`, 6 086
`associated partner` et 4 023 `thirdparty`. Le choix des rôles à attribuer
aux établissements doit être explicite : participer à un projet ne signifie
pas nécessairement en être bénéficiaire financier. Les nombres de projets par
groupe ne doivent pas être additionnés.

Pour les participations françaises (`country_code="FRA"`), tous statuts
confondus, 7 061 lignes indiquent un identifiant Paysage, 105 un SIREN, une un
SIRET et 50 ne précisent pas la source de l'identifiant. Au total Pilier 2,
30 198 lignes n'ont pas de source d'identifiant ; la couverture du rattachement
effectif reste à mesurer avec les référentiels, sans deviner le type de ces
identifiants.
Dans l'export complet consulté, le périmètre provisoire `SIGNED` comprend
6 285 lignes de participation françaises (outre-mer inclus), pour 2 514
projets distincts avec une année d'appel valide ; 29 de ces lignes comportent
un identifiant numérique à neuf chiffres sans source. Ces chiffres précèdent
le rattachement aux établissements et évolueront avec les données.

Les [métadonnées ODS](https://data.enseignementsup-recherche.gouv.fr/api/explore/v2.1/catalog/datasets/fr-esr-horizon-projects-entities)
indiquent la Licence Ouverte v2.0 et `visibility="domain"` ; l'API répondait
sans clé lors de la consultation, sans garantie de pérennité de cet accès.
La date `modified` indiquée est le 19 septembre 2026, mais les métadonnées
précisent qu'elle n'est pas actualisée automatiquement lors des changements
de données ou de métadonnées : ne pas l'utiliser comme date certaine du
millésime des enregistrements.

Pour les startups, la pièce jointe décrit `structures_liees` comme champ
d'analyse, séparateur `|`, et `structures_liees_id` comme identifiants sans
en préciser la nature. Un enregistrement public consulté présente un identifiant
à **14 chiffres** dans ce dernier champ : ne pas supposer qu'il s'agit d'un ROR,
ni que tous les identifiants sont du même type. Valider leur typologie et le
rapprochement, potentiellement via SIRET/SIREN et un référentiel d'organisations ;
les noms seuls servent à proposer une correspondance à relire, jamais à une
attribution silencieuse. Vérifier également l'alignement noms/identifiants : deux
listes ne sont pas forcément positionnellement correspondantes.

La pièce jointe nomme `date_observation_statut` et `incubateur_public_id` ; dans
les métadonnées publiques consultées, le champ d'observation est
`observation_etat` et `incubateur_public_id` n'apparaît pas. `incubateur_public_lib`
est présent. **Inspecter les colonnes du millésime effectivement téléchargé**,
documenter les alias et échouer explicitement si une colonne indispensable manque.

Vérification complémentaire de l'API ODS v2.1 : les noms observés sont
`siren_startup`, `date_creation_startup`, `structures_liees_id` et
`observation_etat`. L'API renvoie les identifiants liés comme une liste ; le
téléchargement CSV peut les représenter en texte. Le pilote accepte les listes
et leurs séparateurs documentés, valide chaque SIRET sur 14 chiffres et échoue
si une colonne indispensable manque. Il ne joint jamais `structures_liees`
par position à `structures_liees_id`.

#### Qualification BPI et faisabilité ERC (27 novembre 2026)

La copie locale [`fr-bpi-data-perimetres-startups.csv`](fr-bpi-data-perimetres-startups.csv)
a été lue comme CSV séparé par `;`. Elle comporte 10 989 lignes et 10 989
SIREN principaux non vides et distincts ; deux valeurs ont huit chiffres et
ne satisfont donc pas le format SIREN attendu ; leur origine (dont une
éventuelle perte de zéro initial) reste à vérifier, sans correction automatique.
`date_entree` manque sur 3 907 lignes.
Toutes les lignes portent `eventdate=2026-10-01` : c'est un millésime de
collecte, pas une série historique. Le champ `secteur` a 14 libellés, dont
« Non sectorisée » ; 3 546 lignes (32,3 %) ont `deeptech=True`, toutes avec
un `secteur_deeptech` renseigné parmi cinq catégories. Les indicateurs
`greentech`, `industrie` et `esr` sont également présents.

Les 4 691 valeurs distinctes renseignées dans `sirenStartup` sont toutes
retrouvées dans le champ principal `siren`, ce qui fournit une piste de
jointure exacte pour le sous-ensemble correspondant. Ce contrôle est
syntaxique et interne à la copie BPI : il ne valide ni une jointure à
l'intégralité du jeu Startups ESR, ni la qualité métier ou l'actualité de
l'identifiant. Conserver les SIREN comme chaînes, rejeter ou mettre en contrôle
les identifiants invalides et mesurer les absences, doublons et conflits avant
toute agrégation.

**Faisabilité : limitée pour affecter une discipline ERC, utile pour segmenter
les startups.** Les panels ERC décrivent le sujet de recherche ; les secteurs
BPI décrivent l'activité économique ou le marché de l'entreprise. La relation
est plusieurs-à-plusieurs, souvent indirecte : une startup santé, énergie,
numérique ou agritech peut relever de plusieurs panels, et un panel peut
contribuer à plusieurs secteurs. `secteur_deeptech` apporte un niveau de
segmentation plus précis, pas une nomenclature disciplinaire. Il ne faut donc
ni publier un panel ERC inféré du seul secteur BPI, ni interpréter une
correspondance sectorielle comme preuve de transfert ou d'impact d'un
établissement.

À titre d'hypothèse pour une revue experte, et seulement au niveau des grands
domaines ERC, santé/biotech pourrait orienter vers LS ou PE ; numérique, IA,
robotique, énergie et industrie vers PE ; agriculture, alimentation et
environnement vers LS ou PE ; mobilité, construction et politiques sectorielles
peuvent aussi relever de SH. Ces candidats se recouvrent : l'application,
l'activité réelle et le contenu de recherche de l'entreprise déterminent le
domaine, pas son seul libellé BPI. « Non sectorisée », « Autre » et « Autres »
doivent rester sans correspondance. Aucun panel individuel ne peut être retenu
de façon fiable avec les champs sectoriels seuls.

Qualification initiale ; l'accès privé et la publication des agrégats ont
depuis été confirmés par l'utilisateur :

1. Documenter la source, le millésime et les droits ; les lignes individuelles
   restent internes et la licence exacte reste à confirmer.
2. Garder la copie et ses traitements dans un lot facultatif séparé. Valider
   le schéma, la date d'observation, l'unicité et le format des SIREN ; joindre
   d'abord par SIREN exact aux startups ESR, avec bilans des non-correspondances
   et sans résolution automatique des conflits.
3. Livrer d'abord des indicateurs de segmentation par secteur/deeptech, toutes
   disciplines. Si une ventilation ERC reste nécessaire, proposer un
   crosswalk manuel versionné, limité aux panels/domaines défendables, avec
   source de preuve, score ou niveau de confiance et abstention ; faire
   annoter un échantillon par des experts et mesurer précision, rappel et
   couverture par catégorie avant publication.
4. Préférer pour la discipline des preuves portant sur la recherche (projets,
   publications, brevets ou texte produit par la startup) plutôt que son
   secteur économique ; conserver les rattachements multiples et leurs effets
   non additifs dans les métadonnées et l'interface.

## 5. Catalogue des indicateurs proposés

Les identifiants sont stables à titre de proposition. « Conditionnel » signifie
qu'une preuve de couverture, de droits et de qualité est indispensable avant
publication. L'année et le périmètre sont propres à chaque indicateur : une
année de dépôt de brevet n'est pas une année d'appel Horizon.

### 5.1 Brevets

| ID         | Indicateur et calcul                                                                                                                                                                                     | Statut                                                                     |
| ---------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------- |
| INN-BRE-01 | Nombre de familles INPADOC distinctes avec au moins un déposant rattaché à l'entité ; année de priorité **si elle est vérifiable**, sinon année de dépôt selon une règle validée et libellée comme telle | Conditionnel                                                               |
| INN-BRE-02 | Part France : BRE-01 établissement / familles distinctes France, même périmètre, année et discipline                                                                                                     | Conditionnel ; ne pas utiliser la somme des établissements                 |
| INN-BRE-03 | Familles avec au moins un déposant public et un déposant entreprise distincts                                                                                                                            | Exploration : qualification juridique et identifiants à valider            |
| INN-BRE-04 | Familles par code CPC : famille distincte par code ; une famille multiclassée compte dans plusieurs codes                                                                                                | Conditionnel ; les catégories CPC ne s'additionnent pas sans dédoublonnage |

Une famille peut avoir plusieurs documents, dates et déposants. Dédoublonner sur
`inpadocFamily`, conserver l'identifiant et la provenance ; si absent, isoler
les cas sans famille au lieu de créer une fausse famille commune ou de les
compter comme familles distinctes sans preuve. Vérifier si plusieurs documents
scanR peuvent représenter la même famille. Une date issue de
`patents.applicationDate` avec `isPriority` n'est pas automatiquement la vraie
date de priorité : valider sa sémantique et les éventuelles priorités multiples.
Le délai de publication, souvent proche de 18 mois, rend les années récentes
incomplètes : afficher un avertissement et un état provisoire, sans promettre
une date universelle de complétude. La publication ne démontre ni délivrance,
ni valeur économique.

#### Diagnostic préalable RSI / NOAI

Choix retenus : comptage entier par déposant, panels ERC pour le NOAI et
périmètre brevets scanR qualifié, avec référence OA mondiale. Le seuil minimal
de publication reste à fixer après examen des effectifs. L'année de référence
visée est la priorité si elle est vérifiable, sinon le dépôt selon une règle
à valider ; aucune date de priorité n'est déduite automatiquement d'`isPriority`.
Ces choix ne rendent pas les résultats directement comparables à ceux de l'article.

Un export officiel existe à
`https://scanr-data.s3.gra.io.cloud.ovh.net/production/patents_denormalized.jsonl.gz`
(dernière modification observée le 10 juin 2026 ; vérifier sa fraîcheur et ses
droits). Après téléchargement complet dans un emplacement de travail :

```python
from project.server.main.brevet import diagnostiquer_export

diagnostic = diagnostiquer_export(chemin_export)
```

Le diagnostic lit le fichier en flux, vérifie son empreinte et rapporte les
familles distinctes, les doublons, les DOI liés, les dates de dépôt, les
identifiants des déposants et les sous-classes CPC. Les répartitions par année
et type d'identifiant comptent les documents source, pas les familles. Le dépôt
minimal est uniquement exploratoire ; l'absence de DOI n'établit pas l'absence
de lien scientifique. Le diagnostic ne produit ni indicateur ni collection
publiée. Il ne valide ni la provenance des liens, ni les droits, ni la couverture.

Sur l'export du 10 juin 2026 (SHA-256
`23dac4511f390d4d337be8c821d481387d909cbb8290b64bd85eccf94b77405a`),
le diagnostic du 1er décembre trouve 248 417 documents pour 239 401 familles
distinctes : 9 016 documents supplémentaires réutilisent donc un identifiant
de famille. L'hypothèse « un document = une famille distincte » ne tient pas
pour cet export. Il contient 34 252 familles distinctes avec au moins un DOI
lié. L'année `year` diffère de l'année minimale de dépôt des documents pour
28 790 enregistrements : ni l'une ni l'autre n'est validée comme priorité.
Ces chiffres ne valent que pour cet export et ne qualifient pas les liens.

#### Normalisation interne de l'export

Avec les dépendances Python d'Athena installées, sur une copie complète :

```python
from project.server.main.brevet import normaliser_export

normaliser_export(chemin_export, dossier_normalise)
```

Le dossier de sortie ne doit pas déjà exister. Il contient les Parquet
`brevets_familles`, `brevets_documents`, `brevets_membres`, `brevets_acteurs`,
`brevets_cpc` et `brevets_liens_publications`, ainsi que
`brevets_normalisation_meta.json`. Les fichiers sont internes et ne sont pas
chargés dans MongoDB. L'écriture n'expose le dossier final qu'une fois le
traitement terminé ; l'empreinte SHA-256 de la copie source est conservée.

Les familles sont distinctes par `inpadocFamily`. Les autres tables conservent
la ligne source, et les enfants peuvent donc être répétés lorsque plusieurs
documents décrivent une famille : dédoublonner au grain de l'indicateur avant
de compter. Les documents sans famille sont conservés avec `famille_id = null`
et ne créent pas de famille artificielle. Les dates, années et identifiants
des acteurs restent ceux de la source : aucun rattachement aux établissements
ni choix d'année de référence n'est encore effectué.

Les DOI sont mis en minuscules, sans préfixe `doi.org`, et contrôlés
syntaxiquement ; un DOI non normalisé reste dans `doi_source`. Pour l'export
du 10 juin, 19 liens ont un DOI non normalisé et 34 246 familles ont au moins
un DOI normalisé. Ces contrôles ne prouvent ni l'existence des publications,
ni la nature des liens ; ils ne constituent pas encore le calcul du RSI ou du
NOAI.

#### Rattachement exploratoire des déposants

Construire au préalable les référentiels Paysage et de tutelles scanR avec les
étapes Athena existantes, puis utiliser les sorties normalisées :

```python
from project.server.main.brevet import rattacher_deposants

rattacher_deposants(dossier_normalise, dossier_sortie, referentiel, snapshot_openalex)
```

Le dossier de sortie ne doit pas déjà exister. Les fichiers internes
`brevets_identifiants_resolution.parquet`, `brevets_deposants_resolution.parquet`,
`brevets_deposants_entites.parquet` et `brevets_rattachement_meta.json`
conservent respectivement les résultats par identifiant, les statuts des
déposants, les liens aux entités et les contrôles. Les entrées sont identifiées
par leur empreinte ; les anciennes sorties de normalisation sans empreinte des
tables doivent être recalculées.

Seules les organisations déposantes sont candidates. Les identifiants typés
ROR, Paysage, SIREN, SIRET, UAI et RNSR sont confrontés à la règle commune
Athena ; les autres restent visibles dans les contrôles, sans attribution.
Lorsqu'un déposant mène à plusieurs ROR directs, il est marqué `ambigu` et
aucun lien ne lui est attribué. Un identifiant RNSR sans ROR direct n'est pas
attribué automatiquement. La résolution d'un seul identifiant ne démontre
pas que tous les autres identifiants du déposant sont corrects. Le contrôle
d'ambiguïté compare les résultats de la règle commune, qui applique déjà ses
propres priorités aux identifiants ayant plusieurs correspondances Paysage.

Les tutelles RNSR et, si disponibles, celles de la lignée OpenAlex sont
distinctes du lien direct. Elles représentent un rattachement analytique,
pas une propriété juridique du brevet. L'absence complète de lignée est
indiquée dans les métadonnées ; une lignée partielle provoque une erreur.
Les liens sont conservés par déposant source : les familles sans identifiant
et les doublons doivent être exclus ou dédoublonnés avant tout comptage.
Ce traitement est exploratoire : il ne publie aucun indicateur.

Contrôle du 1er décembre sur l'export du 10 juin et les référentiels Paysage et
scanR alors disponibles, sans lignée OpenAlex : 96 952 occurrences de
déposants sont rattachées, 31 829 ambiguës et 216 691 non résolues ; 112 164
ont un type non éligible. Ces occurrences ne sont pas des déposants distincts.
Les liens couvrent 75 377 familles distinctes, y compris celles d'entreprises :
ce n'est ni un nombre de brevets de l'ESR ni un indicateur publiable.

#### Calcul local RSI / NOAI

L'étape facultative enchaîne la normalisation, le rattachement commun,
l'extraction complémentaire du snapshot OpenAlex et le calcul :

```python
from project.server.main.brevet import compute_brevets

resultat = compute_brevets(data_dir=snapshot_openalex)
```

L'URL de l'export est configurée par `PATENTS_SCANR_URL` et sa copie locale
est conservée dans `PATENTS_DIR` (téléchargement seulement si elle n'existe pas).
La fonction ne prend ni chemin d'export ni dossier de sortie. Les résultats
sont écrits dans `<DATA_DIR>/innovation/brevets/indicateurs` ; les fichiers
existants de même nom sont remplacés après calcul, comme les sorties startups.
Le snapshot doit contenir `works_manifest.json` et le mapping `panel_erc` ;
les fichiers du manifest doivent être accessibles. L'extraction relit **tous**
les fichiers de works, sans limite d'ancienneté des publications. Les référentiels
de rattachement Athena sont requis. Une extraction par fichier déjà complète
est reprise, seulement si les empreintes des entrées correspondent. Le dossier
La normalisation et le rattachement existants ne sont réutilisés qu'avec des
entrées identiques ; changer l'export ou les référentiels exige de supprimer
ou archiver les intermédiaires brevets du dossier de snapshot avant de relancer.
Les anciennes sorties de rattachement sans empreintes sont à recalculer.
La sortie est locale : elle n'est pas encore publiée dans MongoDB ni consommée
par tableaux.

L'étape est également disponible via le pipeline ou `/compute` :

```python
from project.server.main.pipeline import run
run(steps=["brevets"], data_dir=snapshot_openalex)
```

Les fichiers produits sous `innovation/brevets/indicateurs` sont :

- `brevets_science.parquet` : familles, familles avec DOI et DOI distincts,
  taux science, intensité et RSI par entité, année de dépôt et sous-classe CPC
  ou toutes CPC ;
- `brevets_oa.parquet` : couverture DOI, nombre de DOI OA et NOAI par entité
  et année de dépôt ;
- `brevets_oa_detail.parquet` : effectifs par année de publication et panel ERC,
  avec leur référence mondiale ;
- `brevets_reference_oa.parquet` et `brevets_meta.json` : référence mondiale,
  provenance, méthode et contrôles.

La France comprend les familles ayant au moins un déposant situé en France ou
outre-mer ; seuls les déposants rattachés de ces familles contribuent aux
entités. L'année est celle de la date de dépôt minimale valide des membres,
**pas** une date de priorité. Les familles sans date sont exclues et comptées
dans les contrôles. Chaque famille compte une fois par entité et catégorie ;
les catégories CPC ou entités ne sont pas additives. Les liens scanR sont
utilisés tels quels, y compris les valeurs non reconnues comme DOI valides ;
leur nature exacte comme citations reste à confirmer.

Le taux science est le nombre de familles avec DOI divisé par le nombre de
familles ; l'intensité est le nombre de DOI distincts divisé par le nombre de
familles avec DOI. Le RSI est le taux science de la catégorie divisé par le
taux de l'ensemble France pour la même année. Le NOAI normalise chaque DOI OA
par la proportion mondiale OA des articles et reviews OpenAlex non rétractés
et non paratextes de la même année de publication et du même panel ERC, puis
divise la somme par le nombre de DOI éligibles. Seuls les DOI associés à un
work non ambigu, avec année, panel et statut OA connu sont éligibles ; la
référence utilise les statuts OA connus. Une référence nulle ou absente rend
le NOAI indisponible. Les résultats restent provisoires : aucun seuil minimal
n'est fixé et la couverture ainsi que la nature des liens doivent être validées.
Les ratios sont fournis pour l'examen local, pas pour publication ; ne pas
moyenner les années pour obtenir une période pluriannuelle, car un DOI peut
apparaître dans plusieurs années.

### 5.2 Projets européens et recherche partenariale

| ID               | Indicateur et calcul                                                                                                              | Statut                                                                                                              |
| ---------------- | --------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------- |
| INN-PRJ-01       | Projets Horizon Europe Pilier 2 financés : `project_id` distincts par entité ; année d'appel pour cohérence avec ERC, si présente | Candidat après validation de `status_code`, des identifiants et de la licence                                       |
| INN-PRJ-02       | Contribution UE aux participants effectivement bénéficiaires, somme de `fund_eur` par entité et année d'appel, en euros           | Champ identifié dans la source ; valider traitement des associés, identifiants, droits et rattachement aux tutelles |
| INN-PRJ-03       | Projets Pilier 2 comportant au moins un partenaire entreprise distinct                                                            | Exploration : type et périmètre des partenaires à valider                                                           |
| INN-PRJ-04/05/06 | Labcom, Carnot, Cifre                                                                                                             | À obtenir et définir ; pas de zéro par défaut                                                                       |

Source prioritaire proposée : le jeu Horizon des **lauréats** déjà lu par
`horizon.py`, avec distinction projet/participation. Ne pas filtrer les seuls
PI ERC : on recherche ici les participants aux projets du Pilier 2. Si le
jeu n'a pas le champ requis, étudier scanR comme source complémentaire, avec
appariement sur `project_id` et contrôle des périmètres, pas addition des deux.
Pour PRJ-02, dédoublonner les participations avant somme ; ne pas copier le
budget total du projet sur chaque partenaire. Le montant légalement reçu par un
bénéficiaire et une attribution analytique à ses tutelles sont deux mesures
différentes : publier la première seulement ; la seconde nécessite une règle
approuvée, sans addition trompeuse. Les projets ERC restent dans le volet
reconnaissance, pas dans le Pilier 2 par simple présence dans Horizon.

### 5.3 Copublications et mentions d'entreprises

| ID         | Indicateur et calcul                                                                                                            | Statut                                                                                           |
| ---------- | ------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------ |
| INN-COP-01 | Publications distinctes avec au moins une affiliation d'entreprise dans la liste d'auteurs, par année de publication et entité | Candidat prioritaire pour mesurer la coproduction scientifique public-privé ; affiliations, classification des organisations et couverture restent à qualifier |
| INN-COP-02 | COP-01 / publications de l'entité dans le **même univers observable**, par année et panel                                      | Candidat si la couverture des affiliations d'entreprises est mesurable et comparable             |
| INN-ACK-01 | Publications distinctes avec au moins une entreprise privée détectée dans les remerciements, par année de publication et entité | Exploration ; les remerciements ne prouvent ni co-publication, ni financement, ni transfert       |
| INN-ACK-02 | ACK-01 / publications du **même univers observable**, par entité, année et panel                                                | Exploration ; seulement si l'observabilité est mesurable                                         |
| INN-ACK-03 | Entreprises distinctes mentionnées dans les remerciements sur la sélection                                                      | Ultérieur ; nécessite des identifiants désambiguïsés et un recalcul des distincts sur la période |

La co-signature d'une entreprise est un signal plus direct de coproduction que
sa seule mention dans les remerciements, mais ne prouve pas l'usage d'un résultat
ni une relation contractuelle. Une mention n'est pas nécessairement un
financement, un partenariat direct avec l'établissement, ni une innovation.
Un indicateur de financement distinct exige une règle validée sur `role` et un
échantillon annoté. Ne jamais supposer que l'absence de mention signifie
absence de financement : distinguer texte absent, extraction indisponible,
extraction sans entreprise et résultat positif. Pour COP-01/02, la disponibilité
et l'identification des affiliations d'entreprises doivent d'abord être
démontrées ; ne pas assimiler les remerciements à une co-signature. Une
publication scanR sans correspondance OpenAlex n'est pas un zéro ; la conserver
dans les contrôles.

Pour les indicateurs ACK, l'appariement repose sur un identifiant OpenAlex
explicite s'il est vérifié, sinon DOI
normalisé, unique et non ambigu dans les deux sources ; exclure les collisions
et les reporter. Retenir la même population de publications appariées pour le
numérateur et le dénominateur, avec mêmes filtres de type, année, revue, topic
et affiliation. La simple division par tous les articles OpenAlex biaiserait
la part lorsque scanR n'observe qu'une fraction des remerciements. Si le
traitement des remerciements ne peut être distingué de l'absence de données,
ne pas publier ACK-02 : publier au mieux un nombre détecté, accompagné du taux
de couverture et du biais possible.

### 5.4 Startups

| ID         | Indicateur et calcul                                                                                                            | Statut                                                                                                                                              |
| ---------- | ------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------- |
| INN-STU-01 | SIREN distincts créés dans l'année, liés à une structure ESR ; date de création du SIREN                                          | Disponible dans le pilote. Indicateur de flux de création, pas preuve à lui seul d'une innovation issue de la recherche                             |
| INN-STU-02 | SIREN distincts actifs **à la date d'observation du millésime**                                                                 | Conditionnel ; photographie de stock, pas une série historique ni une mesure de survie                                                              |
| INN-STU-03 | Survie à 3 ou 5 ans d'une cohorte de création                                                                                   | Priorité d'enrichissement ; nécessite historique fiable des fermetures, dates, cohorte complète et censure                                          |
| INN-STU-04 | Startups créées dans l'année et liées à l'établissement, avec au moins un incubateur public renseigné (`incubateur_public_lib`) | Secondaire ; ne prouve pas que l'accompagnement a eu lieu l'année de création ni son effet                                                         |
| INN-STU-05 | Créations de startups par secteur, secteur deeptech, greentech ou industrie BPI                                                  | Segmentation conditionnelle, toutes disciplines ; ne pas assimiler un secteur économique à un domaine ERC                                          |
| INN-STU-06 | Entreprises nouvelles avec preuve documentée d'un lien de valorisation avec la recherche publique (licence, copropriété de brevet ou statut de spin-off vérifié) | Indicateur stratégique prioritaire, mais à construire ; critères, sources et liens juridiques à valider avant de parler de « spin-off de recherche » |
| INN-STU-07 | Montant des aides publiques d'innovation effectivement attribuées aux startups liées à la recherche, par année, dispositif et type d'aide | Conditionnel ; distinguer subvention, avance remboursable, prêt et conversion ; ne pas attribuer une aide à l'établissement sans bénéficiaire vérifié |
| INN-STU-08 | Levées de fonds privés des startups liées à la recherche, par année et stade ; montant et nombre d'événements distincts             | Conditionnel ; devise, doublons, couverture des événements et lien à la recherche à qualifier ; indicateur de financement/traction, pas de valeur créée |
| INN-STU-09 | Croissance de l'emploi et/ou du chiffre d'affaires d'une cohorte de startups liées à la recherche                                 | Ultérieur ; exige des observations datées, comparables et suffisamment complètes ; publier médiane et couverture plutôt qu'une somme seule           |

`structures_liees` décrit un lien ESR, pas forcément une création attribuable
exclusivement à l'établissement. Une startup multi-liée compte une fois pour
chaque ROR résolu. SIREN est une chaîne de neuf chiffres, zéros initiaux inclus ;
signaler les identifiants absents ou invalides et ne pas les dédoublonner
arbitrairement. Dates de création manquantes : conserver en contrôle, hors
séries annuelles ; statut inconnu : hors numérateur **et** dénominateur d'un
éventuel taux de survie, avec nombre d'exclusions. Ne pas déduire qu'une
startup active à la date du millésime l'était à toutes les dates antérieures.
Pour la survie, fixer l'âge, la date d'observation, la gestion des fermetures
partielles et des observations censurées ; une cohorte trop récente n'est pas
éligible. Afficher les biais de repérage, la date du millésime et les années
récentes provisoires.

Le pilote INN-STU-01 compte des entreprises recensées comme liées à l'ESR ; il
ne qualifie pas en soi une spin-off ou un transfert de technologie. Pour
INN-STU-06, exiger une preuve explicite et conserver son type, sa date et sa
source ; ne pas déduire le lien de recherche du seul secteur deeptech, d'un
fondateur chercheur supposé ou d'une proximité géographique. Pour INN-STU-07/08,
dédoublonner sur l'identifiant d'événement et le SIREN, séparer aides et levées
privées, convertir les devises uniquement avec une règle publiée, et préciser
si le montant est annoncé, engagé ou versé. Les copies BPI actuellement
disponibles ne suffisent pas à établir à elles seules une série exhaustive ni
un lien causal avec les financements publics de recherche.

### 5.5 Priorité décisionnelle

| Priorité | Mesures à privilégier | Question de politique publique |
| -------- | --------------------- | ------------------------------ |
| 1 — Résultats reliés à la recherche | Brevets (INN-BRE-01, avec portée géographique et copropriété en contexte), publications coproduites avec des entreprises (INN-COP-01), créations avec preuve de valorisation (INN-STU-06) | La recherche débouche-t-elle sur des connaissances transférées et des collaborations identifiables ? |
| 2 — Transfert et passage à l'échelle | Licences et revenus de licence à définir ; survie et croissance des cohortes (INN-STU-03/09) ; aides et levées (INN-STU-07/08) comme facteurs de contexte | Les résultats sont-ils transférés, maintenus et financés au-delà de leur création ? |
| 3 — Capacité de coopération | Projets Pilier 2 (INN-PRJ-01), contribution UE si validée (INN-PRJ-02), participation d'entreprises (INN-PRJ-03), dispositifs Labcom/Carnot/Cifre quand les données sont définies | Le système sait-il mobiliser des partenaires et des ressources pour la recherche collaborative ? |
| Contexte, pas résultat | Créations ESR (INN-STU-01), stock à date (INN-STU-02), secteurs/deeptech (INN-STU-05), mentions dans les remerciements (INN-ACK-01/03) | Quelle est la taille et la composition des dispositifs observés, sans leur attribuer un impact non démontré ? |

Les licences, revenus de licences et produits de recherche effectivement adoptés
devraient être documentés comme besoins prioritaires de source : ils mesurent
plus directement le transfert que les seules créations d'entreprises, mais ne
sont pas observables dans les jeux actuellement qualifiés. Ne pas remplacer
leur absence par un indicateur de levée de fonds ou de nombre de startups.

## 6. Comparaison internationale

Ne pas activer automatiquement la vue par axe : une source « internationale »
peut n'être qu'un sous-ensemble sélectionné sur la France. Mesurer la couverture
par pays, année, discipline et type d'objet ; vérifier les licences et comparer
avec une référence indépendante avant publication.

| Axe           | Décision proposée                                                                                                                                                                                                                                          |
| ------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Brevets       | À étudier : évaluer la sélection de `scanr-patents`. Si elle est centrée sur la France, explorer une source mondiale telle que PATSTAT, sous réserve de droits, coûts, accès et méthode homogène. Ne pas promettre une comparaison partageable à ce stade. |
| Pilier 2      | Candidat si le jeu des lauréats couvre l'ensemble des participants étrangers et si les pays sont fiables ; pays du participant, pas pays du financeur. Pays et `MONDE` dédoublonnés par projet ; un projet multinational compte dans plusieurs pays.       |
| Remerciements | Non par défaut : il faut une extraction mondiale comparable et un univers observable par pays.                                                                                                                                                             |
| Startups      | Non : jeu ESR centré sur la France, pas de dénominateur international comparable.                                                                                                                                                                          |

Pour les brevets, viser une source mondiale harmonisée permettant de comparer
les familles par pays de déposant et, si disponibles, la protection
internationale, la copropriété public-privé et les citations ultérieures. Une
famille internationale n'est pas automatiquement de meilleure qualité ; la
portée géographique est un signal, à présenter avec prudence. Pour les
publications coproduites, le pays doit être celui des affiliations participantes,
avec une même règle d'identification des entreprises. Une comparaison de
financement ou de productivité exige un dénominateur adapté (dépenses de R&D,
chercheurs ou population de référence) et une source harmonisée ; ne pas
construire de classement international à partir de totaux seuls ou de
dénominateurs d'un autre périmètre.

Un panel non classé ou une année provisoire restent signalés dans chaque pays.
Ne pas interpréter le nombre de projets européens comme l'ensemble de
l'innovation d'un pays, ni comparer directement des indicateurs de sources
ayant des populations différentes.

## 7. Lots et critères de passage

| Lot                 | Livrable                                                                                                                   | Porte de passage                                                                                                                                                                               |
| ------------------- | -------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 0 — qualification   | Schémas et premiers profils des sources startups et Horizon ; points à résoudre documentés en §4.1                         | Compléter les mesures de rattachement startups et statuts/identifiants Horizon ; confirmer droits de redistribution                                                                            |
| 1 — pilote startups | Un graphique d'évolution STU-01 toutes disciplines ; STU-04 hors périmètre                                                 | Appliquer la règle commune d'affiliation, contrôler les SIRET non résolus et afficher les limites de couverture ; les lignes sans lien comptent dans le total France, jamais dans un établissement |
| 2 — pilote Horizon  | PRJ-01 Pilier 2 ; PRJ-02 si `fund_eur` et le traitement des participations sont validés                                    | Définir les statuts financés, qualifier les identifiants (notamment source absente), intégrer `fund_eur` dans la normalisation et ne pas affecter de panels ERC par défaut                     |
| 3 — enrichissements | COP-01/02 si les affiliations d'entreprises sont observables ; ACK-01/02 en mesure secondaire ; classification ERC des brevets/projets si validée ; INTERNATIONAL Pilier 2 si comparable | Validation métier de chaque mesure et de la classification ; couverture internationale démontrée                                                                                               |
| 4 — extensions      | Spin-offs avec preuve de valorisation, survie/croissance, financement startup contextualisé, licences, Labcom/Carnot/Cifre et brevets internationaux | Sources et droits obtenus, définitions et contrôles validés ; ne pas faire des financements ou créations un résultat d'innovation en soi |

Les lots sont indépendants par source : l'échec d'une source optionnelle ne doit
pas empêcher la production des autres, mais doit apparaître dans les métadonnées
et dans l'interface. Une source explicitement demandée et absente fait échouer
son étape ; pas de succès factice. Les seuils de qualité et le niveau de risque
acceptable sont à arrêter avec les utilisateurs après les mesures du lot 0.

## 8. Proposition d'implémentation technique

### 8.1 Chaîne de traitement

```text
sources versionnées → copies brutes → objets et liens normalisés
                    → résolution identifiants / tutelles → classification éventuelle
                    → contrôles et quarantaines → effectifs + métadonnées
                    → publication Athena → API / vues tableaux
```

Réutiliser DuckDB/Parquet, `utils_ods.get_ods_data`, les référentiels de
`referentiel.py`, `horizon.py` et la table `disciplines/erc.parquet`. Préférer
les dumps ou exports officiels documentés pour un traitement reproductible :
le MCP scanR sert ici à l'exploration, pas de contrat d'ingestion de production.
La pagination Elasticsearch, si retenue, doit être complète et stable, avec
snapshot/version, reprise, contrôles de volume et erreurs explicites ; ne pas
prendre les premiers résultats d'une recherche pour le jeu complet.

### 8.2 Fonctions principales à créer

Noms indicatifs, à ajuster aux interfaces du dépôt ; pas d'obligation de créer
tous les modules dès le premier lot.

| Module proposé                | Fonction et responsabilité                                                                                                                  | Entrées / sorties principales                                                                       |
| ----------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------- |
| `startups.py`                 | `lire_startups()` : télécharger ou relire une copie datée, vérifier le schéma et normaliser SIREN/dates/listes                              | Export ESR → Parquet brut normalisé ; alias de colonnes documentés                                  |
| idem                          | Résoudre les structures avec la règle commune et contrôler les non-rattachés                                                               | Startups + référentiels → ROR de rattachement et non-rattachés                                       |
| idem                          | `compute_startups()` : créations annuelles et contrôles ; autres mesures conditionnelles                                                   | Liens dédoublonnés → effectifs et métadonnées                                                       |
| `horizon_pilier2.py`          | `compute_horizon_pilier2()` : exploiter `lire_horizon`, `participations`, `rattacher_structures`, filtrer lauréats Pilier 2 et dédoublonner | Données Horizon + référentiels → projets, liens et PRJ-01 ; éventuel PRJ-02 séparé                  |
| `brevet.py`                   | `compute_brevets()` : téléchargement scanR, normalisation, rattachement, extraction OpenAlex et calcul local RSI/NOAI                       | Export scanR et snapshot OpenAlex → effectifs, indices provisoires et contrôles locaux |
| `copublications_entreprises.py` | `apparier_publications()`, `classifier_organisations()`, `compute_copublications_entreprises()`                                             | Publications + affiliations d'auteurs → copublications entreprise-recherche, appariements et couverture ; mentions en remerciements restent une mesure secondaire séparée |
| À définir par sujet           | `classer_objets()` et `controler_classement()` **uniquement après validation de méthode**                                                   | Objets + mapping/modèle versionné → un panel ou null, score, diagnostics                            |

Les fonctions d'ingestion conservent les identifiants source, dates, version,
champs utiles, statut et origine des liens ; les données BPI restent séparées.
Pour les autres rapprochements à concevoir, conserver une table de correspondance
versionnée avec preuve et statut (`exact`, `valide_manuellement`, `ambigu`, `absent`)
et ne pas transformer une correspondance ambiguë en ROR automatiquement.
Pour les publications, une extraction complémentaire DOI → `work_id` doit
couvrir le même snapshot et les mêmes filtres que les works utilisés ; mesurer
les collisions et les works absents. Prévoir un fichier de contrôle des
non-rattachés pour chaque axe, sans publier de données non partageables.

### 8.3 Contrat de sortie proposé

Le [contrat existant](../CONTRAT_DONNEES.md) définit le pilote startups.
Les autres axes restent à définir séparément : privilégier des noms par sujet,
sans collection générique ni clé `indicateur_id` dans les nouveaux schémas.
Fichiers du pilote dans `<DATA_DIR>/innovation/` :

| Fichier                                              | Grain et contenu                                                                                                                                                                                                                                                            |
| ---------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `startups.parquet` | Créations de SIREN distincts par entité, année et dimensions sectorielles ; `nb_startups` est un nombre de startups, pas de salariés. |
| `startups_meta.json` | Source, millésime, empreinte, méthode, couverture, contrôles et années provisoires. |
| `startups_entites.parquet` | ROR et noms résolus, entrée interne pour enrichir le registre commun `entites`. |
| `startups_non_rattaches.parquet` et brut | Contrôles et données individuelles internes, non publiés. |

Les dénominateurs d'ACK et autres parts sont des effectifs distincts à définir
par axe et calculés à la lecture ; les ratios ne sont pas stockés.
Une mesure de stock à date d'observation n'est pas une série annuelle : sa
date exacte doit être portée dans la clé ou le périmètre et l'interface ne
doit pas additionner ces stocks. Pour les CPC et entreprises distinctes, le
grain doit intégrer la dimension concernée ou utiliser une table séparée ;
ne pas additionner ces ventilations comme si elles étaient exclusives.

`null` en discipline est réservé aux objets non classés, pas à une ligne
pré-agrégée « toutes disciplines ». Les résultats absents et indisponibles
sont exprimés dans les métadonnées, pas par l'absence d'une ligne interprétée
comme zéro. Une ligne à zéro ne peut être générée que si source, période,
entité et panel sont effectivement observables. `MONDE` n'est produit que
si le périmètre mondial est justifié, pas pour un jeu franco-français.

### 8.4 Intégration et affichage

1. Ajouter des paramètres explicites dans `config.py` (sources, dossiers,
   versions, options) ; aucun secret dans les fichiers ou métadonnées publiées.
2. Ajouter les étapes sélectionnables dans `pipeline.py` et `tasks.py`, avec
   dépendances explicites et ordre avant `publish`. Une étape optionnelle ne
   doit pas devenir implicitement obligatoire pour les calculs existants.
3. Étendre `publish.py` : collections d'effectifs et métadonnées propres à
   chaque sujet, avec index, fichiers versionnés et manifeste. Le pilote
   startups réutilise le registre `entites` et filtre son sélecteur par les ROR
   des effectifs, sans élargir les sélecteurs des autres onglets.
4. Adapter le contrat et le consommateur **tableaux** dans son propre dépôt :
   API, filtres et vues. Ne pas supposer que l'aperçu HTML Athena constitue
   le dashboard final. Les lignes individuelles BPI restent internes ; les
   agrégats ont été autorisés par l'utilisateur.
5. Pour chaque carte ou tableau : libellé de mesure, unité, année de référence,
   source/millésime, comptage entier, état, discipline et couverture ; donner
   accès à la méthode. Périodes, panels et pays indisponibles doivent être
   désactivés ou marqués indisponibles, jamais remplis par zéro.

### 8.5 Pilote implémenté : startups ESR

L'onglet Innovation présente l'évolution annuelle de `INN-STU-01` : SIREN distincts
créés depuis 2012, filtrables par année et par établissement ou France. Aucun
panel ERC n'est présenté. Une startup compte une fois par ROR auquel elle est
rattachée, y compris les tutelles OpenAlex disponibles ; les effectifs par
établissement ne sont donc pas additifs. France compte une fois chaque SIREN
valide, y compris les startups sans lien exploitable.

Le pipeline facultatif `startups` télécharge
`fr-esr-startup-esr-france` et le jeu BPI privé via `utils_ods` (`ODS_API_KEY`
requis), joint les SIREN exacts et applique aux SIRET la règle commune
Paysage (repli SIREN et successeurs), puis les tutelles scanR et la lignée
OpenAlex lorsqu'elles sont disponibles. Si les fichiers de lignée manquent,
les tutelles OpenAlex ne sont pas ajoutées et les métadonnées le signalent.
Il garde localement les lignes brutes et les contrôles, puis
produit des agrégats, une liste de ROR résolus et des métadonnées. Les
collections publiables sont `startups` et `startups_meta` ; les
établissements sont dans `entites`. L'API en lecture seule expose
`/suivi-recherche/innovation/startups/meta`, `/entites` et `/evolution` avec
`{ data, provenance }`; le client utilise le même sélecteur d'établissement et
de période que les autres onglets, mais masque le filtre de discipline.

L'étape ne fait pas partie du calcul par défaut. `publish()` écrit les fichiers ;
aucune exécution de `publish_mongo()`, activation de collections, inscription
ou déploiement n'est faite par ce pilote. L'exécution sur le jeu complet et la
validation humaine du tableau restent à faire après génération locale des
agrégats.

La jointure BPI est comprise dans le calcul : les startups sans correspondance
conservent des secteurs non renseignés et `is_deeptech` null. Les agrégats
sont dans `startups` et leurs contrôles dans `startups_meta.bpi`. Le contrat et
les précautions de millésime sont décrits dans [le contrat](../CONTRAT_DONNEES.md).
Le profil présente les répartitions par secteur économique et, pour un secteur
sélectionné, par `secteur_deeptech` parmi les startups avec `is_deeptech=true`
(`INN-STU-05`). Ces vues sont descriptives : la classification provient de
l'instantané BPI, pas nécessairement de l'année de création. Le champ
incubateur public renseigné n'est pas affiché comme indicateur d'innovation :
il ne mesure ni l'innovation ni l'effet d'un accompagnement, et son absence
n'établit pas l'absence d'accompagnement. L'API de profil exige les agrégats
actualisés ; le calcul, la publication et l'activation doivent être exécutés
avant leur utilisation.

### 8.6 Pilote Horizon Pilier 2

L'étape facultative `innovation_horizon` calcule `INN-PRJ-01` sur les projets
Pilier 2 au statut `SIGNED`, année d'appel et tous rôles confondus. La France
est calculée sur les projets ayant au moins une participation française ;
les établissements sont rattachés à partir de ces seules participations, par
la règle commune et, lorsqu'elle est disponible, la lignée OpenAlex. Un projet
ne compte qu'une fois par entité et année. Les identifiants numériques à neuf
chiffres dont la source est absente ne sont pas interprétés comme SIREN ou PIC ;
les éventuels RNSR de ces participations restent exploitables.

Le calcul échoue si un même projet Pilier 2 `SIGNED` a des statuts ou années d'appel
contradictoires. Les projets signés sans année valide sont exclus des séries et
comptés dans les contrôles. Les résultats sont provisoires, sans ventilation
disciplinaire ni montant financier ; seules les combinaisons observées sont
écrites. Les sorties sont `innovation/horizon_effectifs.parquet`,
`horizon_entites.parquet`, `horizon_meta.json` et, localement,
`horizon_non_rattaches.parquet`. La publication Athena crée trois collections
séparées `innovation_horizon_effectifs`, `innovation_horizon_entites` et
`innovation_horizon_meta`, sans modifier les collections du pilote startups.
Leur exposition dans l'API et les vues du dépôt tableaux reste à réaliser ;
aucune publication MongoDB ni activation n'est faite automatiquement.

### 8.7 Tests et recette

Prévoir des jeux synthétiques et quelques contrôles manuels reproductibles :

- Une famille avec deux documents et deux déposants liés à deux ROR : un objet
  par ROR, un seul pour France et `MONDE` si le périmètre le permet ; CPC
  multiple non additif. Famille ou date absente mise en contrôle.
- Un projet avec deux participations d'un même ROR et une tutelle partagée :
  PRJ-01 = 1 par ROR, pas deux ; montants par participation distincte,
  jamais le budget global répété. Appel, pays et pilier vérifiés.
- Une startup multi-liée, SIREN à zéro initial, date manquante ou SIRET non
  résolu : dédoublonnage par ROR et conservation des exclusions ; statut actuel
  non extrapolé aux années précédentes.
- Une publication avec plusieurs mentions d'une même entreprise : ACK-01 = 1 ;
  DOI ambigu, texte non observable et aucune mention traités séparément ; part
  calculée sur le même univers observable, `null` si dénominateur nul.
- Un objet sans panel apparaît toutes disciplines, pas dans un panel ; aucun
  double compte d'une ligne `ALL`. Test des cumulés, unités, disponibilité,
  actualisation et provenance ; résultats identiques à partir des mêmes entrées.
- Avant livraison, contrôler manuellement au moins cinq établissements et des
  cas positifs/négatifs par source ; publier les nombres examinés et les erreurs
  observées, sans considérer cet échantillon comme preuve statistique suffisante
  de précision ou de rappel. Pour le classifieur, constituer un jeu annoté séparé
  et faire valider des seuils métier avant publication.

## 9. Décisions à obtenir

1. Confirmer le comptage entier et le périmètre d'attribution directe/indirecte,
   notamment pour les tutelles et les montants.
2. Confirmer la définition de l'année : appel Horizon, création SIREN et, pour
   les brevets, priorité ou dépôt selon disponibilité réelle.
3. Arrêter les sources, droits et critères de couverture pour chaque axe et
   pour l'international ; préciser le destinataire des éventuelles données BPI.
4. Choisir les seuils de publication et la méthode ERC pour brevets et projets
   après évaluation ; accepter l'abstention et une vue toutes disciplines.
5. Obtenir les référentiels datés laboratoire → institut, et les données RH si
   la demande initiale stock/recrutements doit être couverte.
6. Valider l'articulation avec les indicateurs COMP, les définitions Labcom,
   Carnot et Cifre, et les éventuels usages du CIR.
7. Choisir les résultats de transfert que le ministère souhaite piloter
   (licences, spin-offs vérifiées, copublications, trajectoires d'entreprises)
   et confirmer les sources, dénominateurs et comparateurs internationaux
   avant de fixer des cibles ou de classer les établissements.
