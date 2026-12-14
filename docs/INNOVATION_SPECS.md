# Spécifications — volet Innovation du tableau de bord Recherche

**Statut : volet Innovation du projet Athena.** Les calculs et les vues
Tableaux existent pour les brevets et les startups, avec des disponibilités
conditionnelles détaillées ci-dessous. L'état du code local ne garantit ni la
publication, ni l'activation, ni la validation des données en production.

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
sont un signal utile, mais ne représentent pas à elles seules l'innovation de
la recherche française.

## 2. Ce que fait déjà Athena

Les éléments ci-dessous sont les points d'appui réels du dépôt :

- [extract_works.py](../project/server/main/extract_works.py) extrait les works
  OpenAlex en Parquet : identifiant, année, DOI normalisé, **topic principal**,
  pays et liens work–institution. Les works sans topic principal sont exclus
  de cette extraction. Les fichiers existants sans colonne DOI sont réextraits
  avant d'être réutilisés pour l'appariement scanR → OpenAlex.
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
- [erc.py](../project/server/main/erc.py) compte les candidatures et lauréats
  ERC distincts en entier par entité, avec l'**année d'appel**, le panel natif
  et la structure au dépôt ou à la signature selon le jeu.
- [extract_awards.py](../project/server/main/extract_awards.py) calcule des
  financements OpenAlex par **pays du financeur**, année de début et topic
  principal. [projects.py](../project/server/main/projects.py) charge des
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

`entite_type` : `etablissement` ou `etablissement_avec_composantes` (ROR
court), `pays` (ISO2, France `FR`) ou, si le périmètre le justifie, `monde`
(`MONDE`). Il faut relier les établissements à la collection commune
`entites`, y compris ceux présents uniquement dans l'innovation ; vérifier leur
présence dans le sélecteur. Les liens indirects de tutelle sont conservés avec
leur origine. Pour les établissements français, les rattachements hors
bibliométrie suivent Paysage et les tutelles scanR, sans lignée OpenAlex ; les
structures sont actuelles, pas nécessairement les tutelles à la date du résultat.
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
| Brevet          | CPC natif ; correspondance CPC → topics → panels ERC candidats | Calcul exploratoire disponible, à valider : CPC est une classification technologique, pas disciplinaire |
| Startup         | Qualifications BPI et correspondances vers des panels ERC candidats | Calcul exploratoire disponible sous conditions ; secteur économique et discipline de recherche ne sont pas équivalents |

Les classements candidats actuels des brevets et startups peuvent affecter
plusieurs panels à un objet : ils ne sont pas additifs et ne sont pas des
disciplines validées. Pour une future classification validée, comparer les
méthodes et prévoir l'abstention ; une attribution à un panel principal ou une
répartition pondérée serait une méthode distincte à spécifier. Versionner
correspondances, modèle éventuel, seuils et échantillon ; mesurer précision,
rappel et couverture par panel, année et source.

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
les exclusions, les taux de rattachement et la méthode. Plusieurs vues brevets
signalent les effectifs inférieurs à 20 comme peu fiables ; ce seuil technique
ne vaut pas validation métier ni seuil de publication.

## 4. Sources et faisabilité

Constats issus de la lecture du dépôt, des deux pièces jointes et d'une exploration
des schémas scanR et du jeu ESR. Il s'agit de constats ponctuels, non d'un audit
statistique ou juridique.

| Source                                                                                                                       | Ce qui est observable                                                                                                                                                          | Conditions et limites                                                                                                                                                                                                                                                                  |
| ---------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `scanr-patents`                                                                                                              | `inpadocFamily`, `applicants.ids`, pays, `cpc`, documents `patents` avec dates de dépôt et de publication                                                                      | Un exemple comporte plusieurs documents pour une famille. Origine, périmètre géographique, droit d'usage et signification de `year` restent à confirmer. Pas de champ explicite de date de priorité identifié dans le schéma consulté.                                                 |
| `scanr-publications`                                                                                                         | `structured_acknowledgments.private_companies`, noms, mentions, rôles ; identifiants externes dont DOI                                                                         | Un exemple observé contient un rôle `funding`, ce qui ne prouve pas que toutes les mentions sont des financements. Couverture, méthode d'extraction, taux d'erreur, droits et identifiants OpenAlex à vérifier.                                                                        |
| [Startups ESR](https://data.enseignementsup-recherche.gouv.fr/explore/assets/fr-esr-startup-esr-france/)                     | SIREN, date de création, structures liées, actifs, accompagnement, statut et observation                                                                                       | Licence Ouverte v2.0 selon la pièce jointe. Recensement ONR depuis 2012, complété par IRP et SATT ; couverture variable et délai de repérage.                                                                                                                                          |
| Jeux BPI de perimetre, financement et de levées (`fr-bpi-data-perimetres-startups, fr-bpi-data-financement-entreprises`, `fr-bpi-data-levees-de-fonds`)                 | SIREN, date_entree, secteurs, événement et date, montants, devise et catégorie/type de financement selon le jeu                                                                                      | Accès ODS privé via `ODS_API_KEY` confirmé par l'utilisateur; couverture, droits, complétude, doublons entre jeux et sens des montants à qualifier. Un événement recensé ne prouve ni le versement, ni son lien avec une recherche ESR. Ne pas additionner des totaux de tours répétés sur plusieurs lignes. |
| Labcom, Carnot, Cifre, CIR                                                                                                   | Besoins recensés par la note DGRI                                                                                                                                              | Sources, champs, rattachements et droits à obtenir ; pas d'indicateur publié par défaut.                                                                                                                                                                                               |

### 4.1 Qualification des startups (18 novembre 2026)

Les chiffres ci-dessous proviennent d'une lecture du jeu startups à cette date.
Ils décrivent le millésime consulté, pas une garantie de couverture historique
ni de droits.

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
  dans 2 559 lignes. Une future mesure par incubateur ne peut donc pas s'appuyer sur un identifiant
  stable d'incubateur dans ce millésime.
- Les années de création vont de 1974 à 2026 ; les métadonnées jointes
  signalent un repérage plus fiable depuis 2012 et des retards de complétude.
  Exclure les dates manquantes des séries annuelles, afficher leur nombre et
  traiter 2026 comme année incomplète.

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
téléchargement CSV peut les représenter en texte. La base startups accepte les listes
et leurs séparateurs documentés, valide chaque SIRET sur 14 chiffres et échoue
si une colonne indispensable manque. Il ne joint jamais `structures_liees`
par position à `structures_liees_id`.

#### Qualification BPI et faisabilité ERC (27 novembre 2026)

Perimètre bpi:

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

Qualification initiale : l'accès privé et la publication d'agrégats du jeu
des périmètres ont été confirmés ; les droits des informations entreprises
restent à confirmer :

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

## 5. Catalogue des indicateurs Innovation

Ce catalogue recense les indicateurs **présents dans l'interface locale
Tableaux**, et non toutes les données calculées par Athena. Les exemples sont
fictifs. Les propositions non réalisées figurent séparément en §5.4.

**Statut de mise en place**, apprécié sur le code et non sur la production :
`full` = calcul disponible, avec ou sans affichage ; `partial` = calcul
incomplet ou conditionnel ; `unstarted` = calcul non commencé. Le catalogue
précise séparément l'affichage et les conditions propres à chaque sélection.
Un calcul développé peut être indisponible faute de données publiées, activées
ou suffisantes ; aucun statut ne vaut validation scientifique ou juridique.

**Périmètre commun.** Les brevets proviennent des familles scanR ayant au
moins un déposant situé en France ou outre-mer ; la date retenue est le
premier dépôt valide observé, non la priorité ni la délivrance. Les startups
sont celles recensées comme liées à l'ESR ; France inclut les SIREN valides
sans établissement résolu. Paysage, scanR et ROR servent aux rattachements.
Une famille ou une startup peut compter pour plusieurs établissements : ne pas
additionner leurs résultats. Les années récentes peuvent être incomplètes ; les
panels ERC candidats sont exploratoires et non additifs. L'état manquant n'est
pas un zéro. Plusieurs graphiques signalent les effectifs inférieurs à 20 comme
peu fiables : ce seuil d'affichage n'est pas un seuil scientifique de publication.

Sources principales : [scanR](https://scanr.enseignementsup-recherche.gouv.fr/),
[recensement des startups ESR](https://data.enseignementsup-recherche.gouv.fr/explore/dataset/fr-esr-startup-esr-france/),
[OpenAlex](https://openalex.org/), [Paysage](https://paysage.enseignementsup-recherche.gouv.fr/)
et [ROR](https://ror.org/). Les jeux Bpifrance utilisés sont privés : la
diffusion d'agrégats du jeu des périmètres a été autorisée ; les droits du jeu
des informations entreprises restent à confirmer.

### 5.1 Indicateurs affichés : brevets

#### Familles de brevets — INN-BRE-01

- **Sources :** familles INPADOC et dates de dépôt scanR ; référentiels de rattachement.
- **Mise en place :** `full` ; chiffre clé et évolution annuelle.
- **France :** calcul national et par établissement français.
- **International :** non comparable entre pays : corpus sélectionné sur les déposants français.
- **Lecture :** 100 familles en 2020 correspondent à 100 ensembles d'inventions apparentées, pas à 100 brevets délivrés.
- **Utilisation :** comparer des volumes de dépôts observés à périmètre constant ; le volume ne mesure ni qualité ni valeur économique.

#### Familles avec lien scientifique et taux de lien

- **Sources :** familles et liens bibliographiques DOI scanR ; référentiels de rattachement.
- **Mise en place :** `full` ; chiffre clé, évolution et comparaison entre établissements.
- **France :** effectifs et taux nationaux et par établissement français.
- **International :** non comparable entre pays : sélection française du corpus de brevets.
- **Lecture :** 20 familles sur 100 ont au moins un DOI associé, soit 20 %. Dans le cadran établissements, comparer ce taux en fin de période et son évolution relative depuis la période de départ.
- **Utilisation :** le lien DOI n'est pas nécessairement une citation ni un transfert. L'évolution est indisponible si le taux de départ ne permet pas de la calculer ; lire les effectifs et les établissements exclus.

#### Intensité des liens NPR

- **Sources :** DOI des liens bibliographiques non-brevet et familles scanR.
- **Mise en place :** `partial` ; calcul et chiffre clé développés, mais la mesure est indisponible lorsque les DOI distincts ne peuvent pas être dédoublonnés sur la sélection.
- **France :** calcul national et par établissement lorsque le dédoublonnage est possible.
- **International :** non comparable entre pays : corpus de brevets centré sur la France.
- **Lecture :** 30 DOI distincts pour 20 familles liées donnent 1,5 DOI par famille liée.
- **Utilisation :** les DOI peuvent être communs à plusieurs familles ; les totaux de DOI ne s'additionnent pas librement entre années ou catégories. Ce n'est pas un score de qualité.

#### Sous-classes CPC, taux de lien et RSI — INN-BRE-04

- **Sources :** classifications CPC, familles et DOI scanR.
- **Mise en place :** `full` ; histogramme des principales sous-classes, taux et RSI dans les détails et le tableau.
- **France :** calcul national et par établissement ; le taux France sert de référence au RSI.
- **International :** non comparable entre pays : le corpus est sélectionné sur la France et la référence est française.
- **Lecture :** si 40 % des familles d'une sous-classe ont un lien et que le taux de l'ensemble des familles françaises est 20 %, le RSI vaut 2.
- **Utilisation :** une famille multiclassée figure dans plusieurs CPC ; les barres ne sont pas additives. Vérifier les effectifs et éviter d'interpréter le RSI comme une mesure de transfert.

#### Publications liées à une famille de brevets

- **Sources :** DOI liés aux familles scanR et publications OpenAlex extraites et classées ; référentiels d'affiliation.
- **Mise en place :** `partial` ; calcul conditionné aux fichiers OpenAlex et courbe développée.
- **France :** calcul national ; par établissement si les fichiers d'affiliation nécessaires existent. Vue avec composantes indisponible.
- **International :** non comparable entre pays : les familles sont sélectionnées sur les déposants français.
- **Lecture :** 5 publications sur 100 extraites et classées ont un DOI relié à une famille, soit 5 %.
- **Utilisation :** le dénominateur est limité aux publications extraites et classées ; les DOI ambigus sont exclus. Un DOI commun ne prouve ni citation ni transfert.

#### Alignement des spécialisations scientifiques et technologiques

- **Sources :** brevets et CPC scanR, publications OpenAlex, correspondances CPC → topics → panels ERC candidats.
- **Mise en place :** `partial` ; calcul et nuage de points conditionnés à la disponibilité des agrégats scientifiques et technologiques.
- **France :** la France sert de référence ; graphique par établissement français, pour la dernière année sélectionnée.
- **International :** non comparable entre pays : référence française et corpus de brevets centré sur la France.
- **Lecture :** un panel d'indice scientifique 2 et technologique 1 pèse deux fois plus dans les publications de l'établissement qu'en France, mais autant dans ses brevets.
- **Utilisation :** chaque point est un panel candidat, les deux populations diffèrent et le seuil 1 est français. Le cadran décrit des profils, pas une preuve de transfert ; examiner les faibles effectifs.

#### Pays des inventeurs et déposants

- **Sources :** pays déclarés des inventeurs et déposants dans les familles scanR.
- **Mise en place :** `full` ; carte de chaleur des 20 paires les plus fréquentes.
- **France :** calcul pour la France et les établissements français, sur le corpus de familles sélectionné.
- **International :** pays étrangers présents dans les paires, mais pas de comparaison internationale de portefeuilles : le corpus exige un déposant français.
- **Lecture :** une case France–Allemagne compte les familles associant au moins un inventeur français et un déposant allemand.
- **Utilisation :** une famille peut apparaître dans plusieurs cases ; une case absente n'est pas forcément nulle. Le pays déclaré ne prouve pas une captation économique.

### 5.2 Indicateurs affichés : startups

#### Créations annuelles de startups liées à l'ESR — INN-STU-01

- **Sources :** recensement des startups ESR ; référentiels Paysage, scanR et ROR.
- **Mise en place :** `full` ; histogramme annuel. La comparaison dédiée entre établissements est en préparation.
- **France :** calcul national et par établissement français ; les SIREN sans rattachement résolu comptent seulement dans le total France.
- **International :** non : recensement centré sur l'ESR français, sans dénominateur international comparable.
- **Lecture :** 10 SIREN distincts créés en 2020 sont recensés comme liés à l'établissement.
- **Utilisation :** c'est un flux de créations recensées, pas la preuve que l'établissement a créé 10 spin-offs ; tenir compte des rattachements multiples et du repérage incomplet.

#### Répartition deeptech / non-deeptech

- **Sources :** recensement ESR et périmètres startups Bpifrance.
- **Mise en place :** `full` ; ventilation dans l'histogramme annuel.
- **France :** calcul national et par établissement français, avec statut inconnu séparé.
- **International :** non : recensement ESR et qualification BPI ne constituent pas une couverture internationale comparable.
- **Lecture :** sur 10 créations, 4 peuvent être deeptech, 5 non-deeptech et 1 de statut inconnu.
- **Utilisation :** classification BPI à la date d'observation, pas nécessairement à la création ; deeptech ne prouve pas un transfert ni un impact.

#### Secteurs économiques — INN-STU-05

- **Sources :** recensement ESR et périmètres startups Bpifrance.
- **Mise en place :** `full` ; anneau des secteurs économiques. La ventilation détaillée par secteur deeptech est renvoyée par l'API, sans graphique dédié.
- **France :** calcul national et par établissement français ; absences et conflits BPI distingués.
- **International :** non : sources ESR/BPI centrées sur la France.
- **Lecture :** 3 startups en santé parmi 10 créations affichées représentent 30 % de la sélection.
- **Utilisation :** les secteurs décrivent une activité économique, pas une discipline ERC ; classification observée au millésime BPI. Les droits de diffusion des agrégats doivent être vérifiés.

#### Panels ERC candidats des startups

- **Sources :** recensement ESR, informations entreprises Bpifrance et correspondances OpenAlex → ERC.
- **Mise en place :** `partial` ; calcul et barres développés sous réserve de disponibilité des agrégats et des correspondances.
- **France :** calcul national et par établissement français quand l'enrichissement est disponible.
- **International :** non : recensement ESR et qualification BPI sans couverture internationale comparable.
- **Lecture :** une startup associée aux panels candidats LS1 et PE1 apparaît dans les deux barres.
- **Utilisation :** ces barres ne sont pas additives ; le rapprochement ne démontre ni discipline scientifique ni transfert. Les droits de diffusion et la qualité du classement restent à vérifier.

### 5.3 Détails techniques : brevets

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

#### Diagnostic préalable des liens science–brevet

Choix retenus : comptage entier par déposant et périmètre brevets scanR qualifié.
Le seuil minimal de publication reste à fixer après examen des effectifs. L'année de référence
visée est la priorité si elle est vérifiable, sinon le dépôt selon une règle
à valider ; aucune date de priorité n'est déduite automatiquement d'`isPriority`.
Ces choix ne rendent pas les résultats directement comparables à ceux de l'article.

Un export officiel existe à
`https://scanr-data.s3.gra.io.cloud.ovh.net/production/patents_denormalized.jsonl.gz`
(dernière modification observée le 10 juin 2026 ; vérifier sa fraîcheur et ses
droits). Après téléchargement complet dans un emplacement de travail :

```python
from project.server.main.brevets import diagnostiquer_export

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
from project.server.main.brevets import normaliser_export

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
ni la nature des liens ; ils ne constituent pas encore le calcul des indicateurs
de liaison science–brevet.

#### Rattachement exploratoire des déposants

Construire au préalable les référentiels Paysage et de tutelles scanR avec les
étapes Athena existantes, puis utiliser les sorties normalisées :

```python
from project.server.main.brevets import rattacher_deposants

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

Les tutelles scanR sont distinctes du lien direct. Pour les établissements
français, la lignée OpenAlex n'ajoute pas de tutelles ; les établissements
étrangers peuvent relever de la règle de lignée prévue par le contrat. Ces
liens représentent un rattachement analytique, pas une propriété juridique.
Les liens sont conservés par déposant source : les familles sans identifiant
et les doublons doivent être exclus ou dédoublonnés avant tout comptage.
Ce traitement est exploratoire : il ne publie aucun indicateur.

Contrôle du 1er décembre sur l'export du 10 juin et les référentiels Paysage et
scanR alors disponibles, sans lignée OpenAlex : 96 952 occurrences de
déposants sont rattachées, 31 829 ambiguës et 216 691 non résolues ; 112 164
ont un type non éligible. Ces occurrences ne sont pas des déposants distincts.
Les liens couvrent 75 377 familles distinctes, y compris celles d'entreprises :
ce n'est ni un nombre de brevets de l'ESR ni un indicateur publiable.

#### Calcul local des indicateurs science–brevet

L'étape facultative enchaîne la normalisation, le rattachement commun,
et le calcul des indicateurs à partir des données scanR :

```python
from project.server.main.brevets import compute_brevets

resultat = compute_brevets(data_dir=snapshot)
```

L'URL de l'export est configurée par `PATENTS_SCANR_URL` et sa copie locale
est conservée dans `PATENTS_DIR` (téléchargement seulement si elle n'existe pas).
La fonction ne prend ni chemin d'export ni dossier de sortie. Les résultats
sont écrits dans `<DATA_DIR>/innovation/brevets/indicateurs` ; les fichiers
existants de même nom sont remplacés après calcul, comme les sorties startups.
Les référentiels de rattachement Athena sont requis. La normalisation et le
rattachement existants ne sont réutilisés qu'avec des
entrées identiques ; changer l'export ou les référentiels exige de supprimer
ou archiver les intermédiaires brevets du dossier de snapshot avant de relancer.
Les anciennes sorties de rattachement sans empreintes sont à recalculer.
Les agrégats sont pris en charge par `publish()` et `publish_mongo()`. Le
consommateur et les vues du dépôt Tableaux ne sont pas intégrés dans ce dépôt.

L'étape est également disponible via le pipeline ou `/compute` :

```python
from project.server.main.pipeline import run
run(steps=["brevets"], data_dir=snapshot)
```

Les fichiers produits sous `innovation/brevets/indicateurs` sont :

- `brevets_science.parquet` : familles, familles avec DOI et DOI distincts,
  taux science, intensité et RSI par entité, année de dépôt, sous-classe CPC
  ou toutes CPC et liste de panels ERC candidats ;
- `brevets_science_panels.parquet` : mêmes effectifs ventilés par panel ERC candidat ;
- `brevets_technologies_panels.parquet` : ventilation candidate par panel et
  spécialisation technologique relative à la France, pour l'alignement ;
- `brevets_alignement.parquet`, si les effectifs bibliométriques par panel
  existent : spécialisations scientifique et technologique relatives à la France ;
- `brevets_publications.parquet`, si les works OpenAlex avec DOI sont extraits :
  part des publications reliées à une famille brevet par DOI unique, par
  établissement, année et panel ERC ;
- `brevets_inventeurs.parquet` : paires de pays inventeur-déposant ;
- `brevets_meta.json` : provenance, méthode et contrôles.

La France comprend les familles ayant au moins un déposant situé en France ou
outre-mer ; seuls les déposants rattachés de ces familles contribuent aux
entités. L'année est celle de la date de dépôt minimale valide des membres,
**pas** une date de priorité. Les familles sans date sont exclues et comptées
dans les contrôles. Seuls les DOI valides sont retenus pour le lien scanR.
Chaque famille compte une fois par entité et catégorie ; les catégories CPC ou
entités ne sont pas additives. Les liens scanR sont utilisés comme liens
bibliographiques ; leur nature exacte comme citations reste à confirmer.

Les panels candidats sont l'union des panels des topics des sous-domaines
OpenAlex associés aux CPC de la famille, tous rangs et niveaux de confiance
confondus. Ils ne constituent pas une classification certaine ; une liste
vide ne signifie pas une absence de recherche. Les familles peuvent relever de
plusieurs panels : filtrer les listes sans les déplier pour éviter les doubles
comptes. Les DOI distincts ne sont pas additifs entre listes de panels.
Les contrôles indiquent les familles classées, les CPC non associées, les
sous-domaines sans topic et les empreintes des fichiers de correspondance.

Le taux science est le nombre de familles avec DOI divisé par le nombre de
familles ; l'intensité est le nombre de DOI distincts divisé par le nombre de
familles avec DOI. Le RSI est le taux science de la catégorie divisé par le
taux de l'ensemble France pour la même année. Les résultats restent provisoires :
aucun seuil minimal de publication n'est fixé et la couverture ainsi que la nature des liens
doivent être validées. `brevets_publications` exclut les DOI OpenAlex ambigus ;
un DOI commun ne prouve pas une citation. Les ratios sont publiables avec leur
statut provisoire ; ne pas moyenner les années pour obtenir une période
pluriannuelle, car un DOI peut apparaître dans plusieurs années.

La ventilation ERC utilise les correspondances plusieurs-à-plusieurs CPC →
sous-domaines OpenAlex → topics/panels. Les panels candidats peuvent se
recouper ; ne pas additionner leurs effectifs. L'alignement compare des RTA
technologiques et scientifiques et n'est pas une mesure causale. Les citations
reçues par les familles de brevets et la classification public/privé ne sont
pas disponibles dans les entrées actuelles.

### 5.4 Quatre propositions exploratoires à étudier

Ces croisements ne sont **ni calculés ni affichés** : mise en place
`unstarted`, même si certains de leurs indicateurs élémentaires existent déjà.
Elles comparent prioritairement des établissements français, et non des pays :
les brevets actuellement mobilisés et le recensement ESR sont centrés sur la
France. Une comparaison internationale exigerait des sources harmonisées,
des droits et une couverture comparables, non démontrés aujourd'hui.

Pour tous les cadrans, chaque point représente un établissement ; les lignes
de séparation pourraient être les médianes du groupe comparable, calculées sur
les seuls établissements éligibles et indiquées sur le graphique. Une autre
référence doit être explicitée. Afficher période, groupe, volumes, dénominateurs,
couverture et exclusions ; signaler ou masquer les faibles effectifs selon un
seuil à valider. Un quadrant n'est pas intrinsèquement meilleur : éviter
classements et conclusions causales.

#### Piste 1 — Brevets et créations de startups rapportés aux publications

- **Question et graphique :** cadran des profils de production de brevets et de créations de startups liées à l'ESR, en tenant compte d'une approximation commune de la taille scientifique.
- **Calcul :** pour chaque établissement et une même période, axe horizontal = familles distinctes / publications OpenAlex extraites et classées ; axe vertical = SIREN distincts créés / ces mêmes publications, par exemple pour 1 000 publications. Afficher aussi les trois volumes. Exclure les dénominateurs nuls et expliciter les filtres, la date des données et la population d'établissements.
- **Sources et rapprochement :** familles scanR, startups ESR, publications OpenAlex et référentiels Paysage/scanR/ROR ; jointure par établissement résolu, pas entre inventions, entreprises et articles.
- **France :** envisageable pour les établissements français, après contrôle des rattachements et de la représentativité du dénominateur. **International :** non comparable avec les sources actuelles, centrées sur la France.
- **Lecture :** un point au-dessus et à droite des médianes présente, dans le périmètre observé, davantage de familles et de créations par publication que la moitié du groupe sur chaque axe.
- **Limites :** la publication n'est qu'un indicateur imparfait de taille, défavorable à certains profils disciplinaires ; les règles de rattachement des trois sources peuvent différer. Une même fenêtre ne prouve aucun lien entre les objets et ignore les décalages de valorisation. Comparer des groupes et domaines pertinents ; si les périmètres ne sont pas suffisamment cohérents, ne pas publier le ratio.

#### Piste 2 — Publications avec mention d'entreprise et publications liées à un brevet

- **Question et graphique :** cadran comparant les signaux de mention d'entreprise et de lien bibliographique brevet au sein des publications d'un établissement.
- **Calcul :** constituer d'abord un même ensemble de publications de l'établissement, pour une période et des filtres donnés, appariées sans ambiguïté et dont les remerciements sont effectivement observables. Axe horizontal = part avec au moins une entreprise privée détectée dans les remerciements ; axe vertical = part dont le DOI est relié à au moins une famille scanR. Utiliser ce même dénominateur pour les deux axes et afficher le nombre de publications cumulant les deux signaux.
- **Sources et rapprochement :** `scanr-publications` pour les mentions, OpenAlex pour les publications et affiliations, `scanr-patents` pour les DOI liés ; identifiant OpenAlex vérifié ou DOI normalisé unique et non ambigu, puis établissement résolu.
- **France :** envisageable par établissement après contrôle de l'observabilité et de la couverture des deux liens. **International :** non comparable : le corpus de brevets est sélectionné sur la France et la couverture mondiale des remerciements n'est pas démontrée.
- **Lecture :** 20 % sur l'axe horizontal signifie que 20 publications sur 100 publications comparables ont une mention détectée ; 10 % sur l'axe vertical signifie que 10 sur ces mêmes 100 ont un lien brevet. Les deux groupes peuvent se recouper.
- **Limites :** si texte absent, extraction indisponible et absence de mention ne sont pas distinguables, ne pas publier la part. Une mention ne prouve ni financement ni co-signature ; le DOI ne prouve ni citation ni transfert. Un établissement positionné sur les deux axes n'implique pas que la même entreprise participe au brevet.

#### Piste 3 — Startups déposantes et startups remerciées

- **Question et graphique :** cadran des établissements selon la présence de leurs startups ESR dans les dépôts de brevets et les remerciements de publications.
- **Calcul :** définir une cohorte de SIREN ESR distincts créés sur une même période, liés à l'établissement, puis une fenêtre d'observation commune et une date de coupure. Axe horizontal = part de la cohorte identifiée comme déposante d'au moins une famille ; axe vertical = part identifiée dans au moins un remerciement. Montrer aussi le nombre de startups présentes sur les deux axes et les effectifs exclus ou non résolus.
- **Sources et rapprochement :** recensement ESR par SIREN ; déposants `scanr-patents` par identifiant ; mentions `scanr-publications` reliées à une entreprise via référentiel scanR/SIREN et désambiguïsation contrôlée. Les SIREN sont des chaînes de neuf chiffres, zéros initiaux compris.
- **France :** faisabilité exploratoire par établissement, à condition de mesurer l'identification des entreprises et la couverture des deux sources sur la cohorte. **International :** non : les startups ESR et brevets observés ne constituent pas une population mondiale comparable.
- **Lecture :** un point à 30 % et 10 % indique que 30 startups sur 100 sont identifiées comme déposantes et 10 sur les mêmes 100 comme remerciées ; cela ne signifie pas que ces 10 sont aussi déposantes.
- **Limites :** une entreprise non retrouvée n'est pas nécessairement sans brevet ou sans mention ; ne publier des proportions qu'après qualification de la couverture et du statut des non-appariés. Cohortes récentes censurées, changements de nom ou de SIREN, filiales et doublons exigent des règles documentées. Le lien à l'ESR ne prouve pas une spin-off ni un transfert.

#### Piste 4 — Brevets liés à des publications remerciant des entreprises

- **Question et graphique :** pour chaque établissement, comparer dans des barres empilées les familles associées à au moins une publication observable remerciant une entreprise, puis distinguer celles pour lesquelles une entreprise remerciée est aussi déposante et, parmi elles, celles identifiées comme startup ESR.
- **Calcul :** dédoublonner les familles INPADOC sur la sélection ; relier une famille à ses publications par DOI unique, puis à une mention et, seulement après résolution fiable, à l'identifiant du déposant. Pour les familles avec mention, appliquer une priorité exclusive : startup ESR également déposante ; sinon autre entreprise identifiée également déposante ; sinon identité non résolue ; sinon aucune entreprise remerciée identique au déposant. Afficher séparément les familles sans mention détectée et celles dont l'observabilité est insuffisante. Si plusieurs publications sont liées, une famille n'est négative que si toutes les publications retenues sont observables et sans mention ; sinon son état est inconnu. Publier effectifs et exclusions ; pour une part, définir un dénominateur de familles dont toutes les publications liées retenues sont observables, sans sélection différente selon le résultat.
- **Sources et rapprochement :** `scanr-patents` (famille, DOI, déposants), `scanr-publications` (DOI et mentions), référentiel d'organisations et SIREN du recensement ESR. Fixer la fenêtre de dépôt, la fenêtre de publication liée et la date de coupure : une publication peut précéder ou suivre le dépôt.
- **France :** potentiel par établissement français ou sous-classe CPC, après contrôle de l'appariement et de la couverture ; les CPC peuvent se recouper. **International :** non : familles sélectionnées sur un déposant français, sans base mondiale comparable.
- **Lecture :** si 12 familles ont une publication remerciant une entreprise et que 3 ont la même entreprise identifiée comme déposante, ces 3 constituent un sous-ensemble des 12, pas nécessairement des transferts avérés.
- **Limites :** le nom d'une entreprise remerciée ne suffit pas à établir son identité juridique ; une correspondance incertaine reste non résolue. Le lien famille–publication est bibliographique : il ne prouve pas une citation, une licence ou la propriété du résultat. Un déposant identique et une mention ne démontrent ni contrat ni financement.

#### Conditions communes de faisabilité

Le schéma ScanR contient `structured_acknowledgments.private_companies` avec
notamment `mention`, `name` et `role`, ainsi que les identifiants des
déposants. Une exploration limitée du MCP a trouvé des rôles autres que le
financement et une organisation dont la classification privée est douteuse.
Le champ n'est pas un identifiant SIREN garanti : qualifier les noms et la
nature privée, désambiguïser, conserver les preuves et vérifier manuellement
un échantillon avant toute attribution. Mesurer précision, couverture,
ambiguïtés et exclusions, sans extrapoler cet échantillon à l'ensemble.

Une mention n'est pas automatiquement un financement, une co-publication ou
un partenariat direct. Pour un indicateur de financement, valider la
sémantique de `role` et constituer un échantillon annoté. Distinguer texte
absent, extraction indisponible, extraction sans mention et résultat positif.
La co-signature avec une entreprise est une autre information, à identifier
dans les affiliations, et ne démontre pas non plus un transfert.

Surveiller les doublons, les DOI ambigus et les défauts de rattachement ; les
exclure des appariements fiables et publier leur nombre. Contrôler les droits
de réutilisation, notamment BPI, ainsi que les petites cellules avant diffusion.
Les financements, levées, survies, licences et spin-offs vérifiées restent des
besoins distincts : ces propositions ne remplacent pas leurs sources ni leur
validation.

## 6. Comparaison internationale

Ne pas activer automatiquement la vue par axe : une source « internationale »
peut n'être qu'un sous-ensemble sélectionné sur la France. Mesurer la couverture
par pays, année, discipline et type d'objet ; vérifier les licences et comparer
avec une référence indépendante avant publication.

| Axe           | Décision proposée                                                                                                                                                                                                                                          |
| ------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Brevets       | Le calcul actuel sélectionne les familles ayant un déposant français. Explorer une source mondiale telle que PATSTAT, sous réserve de droits, coûts, accès et méthode homogène. Ne pas promettre une comparaison partageable à ce stade. |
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
Ne pas comparer directement des indicateurs de sources
ayant des populations différentes.

## 7. Lots et critères de passage

| Étape | État ou piste | Porte de passage |
| --- | --- | --- |
| Qualification | Sources et premiers contrôles décrits en §4 ; calculs et vues existants au §5.1–5.2 | Compléter les mesures de rattachement et confirmer les droits de redistribution et l'activation des données |
| Croisements | Quatre propositions au §5.4, non commencées | Valider observabilité, appariements, dénominateurs et effectifs avant publication |
| Extensions | Spin-offs avec preuve de valorisation, survie/croissance, financements, licences, Labcom/Carnot/Cifre et brevets internationaux | Obtenir sources et droits, valider définitions et couverture ; ne pas faire des financements ou créations un résultat d'innovation en soi |

Les lots sont indépendants par source : l'échec d'une source optionnelle ne doit
pas empêcher la production des autres, mais doit apparaître dans les métadonnées
et dans l'interface. Une source explicitement demandée et absente fait échouer
son étape ; pas de succès factice. Les seuils de qualité et le niveau de risque
acceptable sont à arrêter avec les utilisateurs après qualification des sources.

## 8. Proposition d'implémentation technique

### 8.1 Chaîne de traitement

```text
sources versionnées → copies brutes → objets et liens normalisés
                    → résolution identifiants / tutelles → classification éventuelle
                    → contrôles et quarantaines → effectifs + métadonnées
                    → publication Athena → API / vues tableaux
```

Réutiliser DuckDB/Parquet, `utils_ods.get_ods_data`, les référentiels de
`referentiel.py` et la table `disciplines/erc.parquet`. Préférer
les dumps ou exports officiels documentés pour un traitement reproductible :
le MCP scanR sert ici à l'exploration, pas de contrat d'ingestion de production.
La pagination Elasticsearch, si retenue, doit être complète et stable, avec
snapshot/version, reprise, contrôles de volume et erreurs explicites ; ne pas
prendre les premiers résultats d'une recherche pour le jeu complet.

### 8.2 Fonctions existantes et pistes techniques

Noms indicatifs, à ajuster aux interfaces du dépôt ; pas d'obligation de créer
tous les modules dès le premier lot.

| Module proposé                | Fonction et responsabilité                                                                                                                  | Entrées / sorties principales                                                                       |
| ----------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------- |
| `startups.py`                 | `lire_startups()` : télécharger ou relire une copie datée, vérifier le schéma et normaliser SIREN/dates/listes                              | Export ESR → Parquet brut normalisé ; alias de colonnes documentés                                  |
| idem                          | Résoudre les structures avec la règle commune et contrôler les non-rattachés                                                               | Startups + référentiels → ROR de rattachement et non-rattachés                                       |
| idem                          | `compute_startups()` : créations annuelles et contrôles ; autres mesures conditionnelles                                                   | Liens dédoublonnés → effectifs et métadonnées                                                       |
| `brevets.py`                  | `compute_brevets()` : téléchargement scanR, normalisation, rattachement et calcul local des indicateurs science–brevet                    | Export scanR → effectifs, indicateurs provisoires et contrôles locaux |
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

### 8.3 Contrat de sortie

Le [contrat existant](../CONTRAT_DONNEES.md) définit les sorties startups et
brevets. Pour les autres axes, privilégier des noms par sujet,
sans collection générique ni clé `indicateur_id` dans les nouveaux schémas.
Fichiers startups dans `<DATA_DIR>/innovation/` :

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

1. Les sources, chemins et options sont déclarés dans `config.py` ; aucun
   secret ne doit apparaître dans les fichiers ou métadonnées publiées.
2. Les étapes brevets et startups sont sélectionnables dans `pipeline.py` et
   `tasks.py`, avec leurs dépendances et un ordre avant `publish`.
3. `publish.py` déclare les collections d'effectifs et de métadonnées, leurs
   index, fichiers versionnés et manifeste. Les collections startups réutilisent
   le registre `entites` et filtrent leur sélecteur par les ROR des effectifs,
   sans élargir les sélecteurs des autres onglets.
4. Maintenir le contrat et le consommateur **tableaux** dans son propre dépôt :
   API, filtres et vues. Ne pas supposer que l'aperçu HTML Athena constitue
   le dashboard final. Les lignes individuelles BPI restent internes ; confirmer
   les droits de diffusion des agrégats pour chaque jeu BPI utilisé.
5. Pour chaque carte ou tableau : libellé de mesure, unité, année de référence,
   source/millésime, comptage entier, état, discipline et couverture ; donner
   accès à la méthode. Périodes, panels et pays indisponibles doivent être
   désactivés ou marqués indisponibles, jamais remplis par zéro.

### 8.5 Startups ESR

Le calcul joint également le jeu BPI infos entreprises par SIREN et conserve ses
technologies, secteurs et sous-secteurs au grain agrégé. Une union des panels
associés aux topics correspondants fournit des `panels_erc_candidats`
exploratoires : ces panels ne constituent pas une attribution scientifique et
ne sont pas additifs. Les totaux restent inchangés ; aucune ligne individuelle
n'est publiée. Les droits de diffusion de cette nouvelle source et les risques
liés aux petites cellules restent à vérifier avant activation.

L'onglet Innovation présente l'évolution annuelle de `INN-STU-01` : SIREN distincts
créés pendant la période commune `ANNEE_MIN`–`ANNEE_MAX`, dans la limite de la
couverture de la source (repérage plus fiable depuis 2012). Les filtres d'année et
d'établissement sont ceux des autres onglets ; une donnée absente ne vaut pas
zéro. Les panels ERC candidats sont exploratoires. Une startup compte une fois
par ROR auquel elle est rattachée selon Paysage et scanR ; les effectifs par
établissement ne sont donc pas additifs. France compte une fois chaque SIREN
valide, y compris les startups sans lien exploitable.

Le pipeline facultatif `startups` télécharge
`fr-esr-startup-esr-france` et deux jeux BPI privés via `utils_ods` (`ODS_API_KEY`
requis), joint les SIREN exacts et applique aux SIRET la règle commune
Paysage (repli SIREN et successeurs), puis les tutelles scanR. Il n'ajoute pas
la lignée OpenAlex aux établissements français ; une vue distincte inclut
éventuellement les établissements composantes.
Il garde localement les lignes brutes et les contrôles, puis
produit des agrégats, une liste de ROR résolus et des métadonnées. Les
collections publiables sont `startups` et `startups_meta` ; les
établissements sont dans `entites`. L'API en lecture seule expose
`/suivi-recherche/innovation/startups/meta`, `/entites` et `/evolution` avec
`{ data, provenance }` ; le client utilise le sélecteur d'établissement et
de période commun et peut filtrer sur les panels ERC candidats exploratoires.

L'étape ne fait pas partie du calcul par défaut. `publish()` écrit les fichiers ;
aucune exécution de `publish_mongo()`, activation de collections, inscription
ou déploiement n'est faite automatiquement par la pipeline startups.
L'exécution sur le jeu complet et la validation humaine du tableau restent à faire après génération locale des
agrégats.

La jointure BPI est comprise dans le calcul : les startups sans correspondance
conservent des secteurs non renseignés et `is_deeptech` null. Les agrégats
sont dans `startups` et leurs contrôles dans `startups_meta.bpi`. Le contrat et
les précautions de millésime sont décrits dans [le contrat](../CONTRAT_DONNEES.md).
Le profil affiche la répartition par secteur économique (`INN-STU-05`) ;
la répartition détaillée par `secteur_deeptech` est fournie par l'API sans
graphique dédié. Ces vues sont descriptives : la classification provient de
l'instantané BPI, pas nécessairement de l'année de création. Le champ
incubateur public renseigné n'est pas affiché comme indicateur d'innovation :
il ne mesure ni l'innovation ni l'effet d'un accompagnement, et son absence
n'établit pas l'absence d'accompagnement. L'API de profil exige les agrégats
actualisés ; le calcul, la publication et l'activation doivent être exécutés
avant leur utilisation.

### 8.6 Tests et recette

Prévoir des jeux synthétiques et quelques contrôles manuels reproductibles :

- Une famille avec deux documents et deux déposants liés à deux ROR : un objet
  par ROR, un seul pour France et `MONDE` si le périmètre le permet ; CPC
  multiple non additif. Famille ou date absente mise en contrôle.
- Une startup multi-liée, SIREN à zéro initial, date manquante ou SIRET non
  résolu : dédoublonnage par ROR et conservation des exclusions ; statut actuel
  non extrapolé aux années précédentes.
- Pour une future mesure de mentions, une publication avec plusieurs mentions
  d'une même entreprise compte une fois ;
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
2. Confirmer la définition de l'année pour chaque mesure : année de création
   des startups, et priorité ou dépôt des brevets selon la disponibilité réelle.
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
