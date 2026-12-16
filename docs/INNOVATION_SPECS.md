# Innovation — fiches indicateurs

## Périmètre

- Le volet couvre les familles de brevets et les start-ups liées à l’ESR.
- La maille est l’établissement, pas l’institut d’un organisme.
- Les données et graphiques existent dans le code. Leur présence ne garantit pas leur activation en production.
- La vue internationale est inactive : les sources actuelles ne permettent pas de comparaison fiable.
- Une donnée absente ou indisponible n’est pas zéro.

## Statut des sources

- **SB — Brevets scanR** → calcul intégré. Corpus français : familles avec au moins un déposant situé en France. Couverture et nature des liens bibliographiques à confirmer.
- **OA — OpenAlex** → intégré sous conditions. Works extraits et classés, appariés par DOI ; les DOI ambigus ou les works absents sont exclus.
- **SESR — Start-ups ESR** → source intégrée, France uniquement. Recensement incomplet ; plus fiable depuis 2012. Les SIREN non rattachés restent dans le total France.
- **BPI-P — Périmètres Bpifrance** → enrichissement intégré par SIREN. Données privées ; droits de diffusion des agrégats à confirmer.
- **BPI-I — Informations entreprises Bpifrance** → enrichissement et correspondances de panels intégrés. Données privées ; droits, millésime et couverture à confirmer.
- **REF — Paysage, scanR, ROR** → référentiels utilisés pour les rattachements d’établissements. Certains rattachements sont indirects et ne sont pas datés.

Les statuts ci-dessous décrivent le code Athena et l’interface Tableaux, pas l’activation ou la qualité d’un jeu en production.

## Indicateurs

### Brevets

#### Familles de brevets

- **Contexte** : suivre les dépôts observés dans la recherche française.
- **En clair** : une famille regroupe des demandes de brevet liées à la même invention.
- **Statut**
  - France : disponible.
  - Établissements : disponible après rattachement ; les rattachements manquants sont exclus de la ventilation.
  - International : indisponible ; le corpus est sélectionné sur les déposants français.
  - Lien panel ERC : filtre possible via des panels candidats issus des CPC ; classement exploratoire.
- **Sources** : SB + REF.
- **Collection MongoDB** : `brevets_science`.
- **Graphique Tableaux** : chiffre clé ; évolution annuelle.
- **Notes** : année = premier dépôt valide observé, pas nécessairement la priorité. Années récentes possiblement incomplètes. Les établissements peuvent se recouper.

#### Familles avec lien scientifique et taux de lien

- **Contexte** : décrire la présence de références scientifiques dans les données de brevets.
- **En clair** : part des familles avec au moins un DOI associé dans scanR.
- **Statut**
  - France : disponible, sous réserve de couverture scanR.
  - Établissements : disponible pour les familles rattachées.
  - International : indisponible ; corpus centré sur les déposants français.
  - Lien panel ERC : filtre possible via les panels candidats des familles.
- **Sources** : SB + REF.
- **Collection MongoDB** : `brevets_science`.
- **Graphique Tableaux** : chiffre clé ; évolution annuelle ; comparaison d’établissements.
- **Notes** : un DOI associé ne prouve ni citation ni transfert. Les petits effectifs sont signalés comme peu fiables.

#### Intensité des liens NPR

- **Contexte** : compléter le taux de lien par le nombre de références observées.
- **En clair** : DOI distincts rapportés aux familles ayant au moins un DOI.
- **Statut**
  - France : disponible si les DOI peuvent être dédoublonnés.
  - Établissements : disponible sous la même condition.
  - International : indisponible.
  - Lien panel ERC : filtre possible via les panels candidats ; résultat exploratoire.
- **Sources** : SB.
- **Collection MongoDB** : `brevets_science`.
- **Graphique Tableaux** : chiffre clé.
- **Notes** : indisponible lorsque le dédoublonnage des DOI n’est pas possible. Ce n’est pas une mesure de qualité.

#### Sous-classes CPC, taux de lien et RSI

- **Contexte** : décrire les domaines technologiques observés dans les brevets.
- **En clair** : les CPC classent les brevets par technologie ; le RSI compare le taux de lien d’une sous-classe au taux français.
- **Statut**
  - France : disponible ; le taux français sert de référence au RSI.
  - Établissements : disponible.
  - International : indisponible.
  - Lien panel ERC : filtre possible via des panels candidats ; CPC et ERC ne sont pas équivalents.
- **Sources** : SB + REF.
- **Collection MongoDB** : `brevets_science`.
- **Graphique Tableaux** : barres par sous-classe CPC.
- **Notes** : une famille peut apparaître dans plusieurs CPC. Les sous-classes ne s’additionnent pas.

#### Publications OpenAlex reliées à des brevets

- **Contexte** : mesurer le chevauchement DOI entre les familles de brevets et les publications extraites.
- **En clair** : part des publications OpenAlex de la sélection dont le DOI est relié à une famille.
- **Statut**
  - France : partiel ; dépend des works extraits et classés.
  - Établissements : partiel ; dépend des affiliations disponibles.
  - International : indisponible ; le corpus brevet est français.
  - Lien panel ERC : disponible pour les panels candidats ; leur attribution reste exploratoire.
- **Sources** : SB + OA + REF.
- **Collection MongoDB** : `brevets_publications`.
- **Graphique Tableaux** : part des publications reliées.
- **Notes** : DOI ambigus exclus. Vue avec établissements composantes indisponible. Un DOI commun ne prouve ni citation ni transfert.

#### Alignement des spécialisations scientifiques et technologiques

- **Contexte** : comparer le profil de publications au profil technologique des brevets.
- **En clair** : pour chaque panel candidat, comparer la spécialisation de l’établissement à celle de la France.
- **Statut**
  - France : disponible comme référence de comparaison.
  - Établissements : partiel ; nécessite les agrégats bibliométriques et brevets.
  - International : indisponible.
  - Lien panel ERC : central, mais fondé sur des correspondances candidates non validées.
- **Sources** : OA + SB + REF.
- **Collection MongoDB** : `brevets_alignement` et `brevets_technologies_panels`.
- **Graphique Tableaux** : nuage de points par établissement.
- **Notes** : panels multiples et non additifs. Un alignement n’est pas une preuve de transfert ni un lien causal.

#### Pays des inventeurs et déposants

- **Contexte** : décrire les combinaisons de pays observées dans les familles de brevets.
- **En clair** : compter les familles associant des inventeurs et déposants de pays donnés.
- **Statut**
  - France : disponible dans le corpus français.
  - Établissements : disponible si les familles sont rattachées.
  - International : pas de comparaison de portefeuilles nationaux.
  - Lien panel ERC : filtre possible via les panels candidats.
- **Sources** : SB + REF.
- **Collection MongoDB** : `brevets_inventeurs`.
- **Graphique Tableaux** : carte de chaleur des paires de pays.
- **Notes** : une famille peut apparaître dans plusieurs paires. Le pays déclaré ne prouve pas une captation économique.

#### Comparaison des établissements — brevets

- **Contexte** : comparer les établissements selon le taux de lien scientifique et son évolution.
- **En clair** : chaque point représente un établissement ; les axes montrent son niveau et son évolution entre deux périodes.
- **Statut**
  - France : disponible comme périmètre de comparaison.
  - Établissements : disponible pour les établissements avec données comparables.
  - International : indisponible.
  - Lien panel ERC : filtre possible via les panels candidats.
- **Sources** : SB + REF.
- **Collection MongoDB** : `brevets_science`.
- **Graphique Tableaux** : nuage de points et tableau des établissements.
- **Notes** : les établissements peuvent se recouper. Valeur absente ou période de départ nulle → évolution indisponible.

### Start-ups

#### Créations annuelles de start-ups ESR

- **Contexte** : suivre les créations recensées comme liées à l’enseignement supérieur et à la recherche.
- **En clair** : compter les SIREN distincts par année de création.
- **Statut**
  - France : disponible ; inclut les SIREN sans rattachement exploitable.
  - Établissements : disponible après rapprochement ; un SIREN peut être rattaché à plusieurs établissements.
  - International : indisponible ; recensement français uniquement.
  - Lien panel ERC : filtre candidat disponible ; classement exploratoire.
- **Sources** : SESR + REF.
- **Collection MongoDB** : `startups`.
- **Graphique Tableaux** : colonnes par année, avec statut deeptech.
- **Notes** : recensement incomplet, plus fiable depuis 2012. L’année récente peut être provisoire. Une création recensée ne prouve pas une spin-off.

#### Statut deeptech

- **Contexte** : distinguer les start-ups classées deeptech par Bpifrance.
- **En clair** : répartir les créations entre deeptech, non-deeptech et statut inconnu.
- **Statut**
  - France : disponible, selon le rapprochement Bpifrance.
  - Établissements : disponible si les start-ups sont rattachées.
  - International : indisponible.
  - Lien panel ERC : filtre possible via les panels candidats ; non validé scientifiquement.
- **Sources** : SESR + BPI-P + REF.
- **Collection MongoDB** : `startups`.
- **Graphique Tableaux** : ventilation de l’évolution annuelle.
- **Notes** : classification Bpifrance observée à la date du jeu, pas nécessairement à la création. « Inconnu » n’est pas « non-deeptech ».

#### Secteurs économiques

- **Contexte** : décrire l’activité économique des start-ups recensées.
- **En clair** : répartir les créations par secteur Bpifrance.
- **Statut**
  - France : disponible, si la correspondance Bpifrance existe.
  - Établissements : disponible après rattachement.
  - International : indisponible.
  - Lien panel ERC : filtre candidat disponible ; les secteurs ne sont pas des disciplines.
- **Sources** : SESR + BPI-P + REF.
- **Collection MongoDB** : `startups`.
- **Graphique Tableaux** : anneau par secteur économique.
- **Notes** : absences et conflits Bpifrance restent distincts des secteurs renseignés. Droits de diffusion des agrégats à confirmer.

#### Secteurs deeptech détaillés

- **Contexte** : détailler les secteurs des start-ups classées deeptech.
- **En clair** : ventiler les créations selon les sous-secteurs fournis par Bpifrance.
- **Statut**
  - France : données API, selon la couverture Bpifrance.
  - Établissements : données API après rattachement.
  - International : indisponible.
  - Lien panel ERC : filtre candidat possible ; classement exploratoire.
- **Sources** : SESR + BPI-P + BPI-I + REF.
- **Collection MongoDB** : `startups`.
- **Graphique Tableaux** : aucun graphique dédié ; données disponibles dans l’API du profil.
- **Notes** : droits, couverture et millésime à confirmer.

#### Panels ERC candidats des start-ups

- **Contexte** : proposer une segmentation des start-ups selon les correspondances Bpifrance → topics OpenAlex → panels ERC.
- **En clair** : associer une start-up à un ou plusieurs panels candidats, à partir de ses technologies et secteurs déclarés.
- **Statut**
  - France : partiel, selon les informations Bpifrance disponibles.
  - Établissements : partiel, après rattachement.
  - International : indisponible.
  - Lien panel ERC : disponible à titre exploratoire ; ce n’est pas une discipline validée.
- **Sources** : SESR + BPI-I + REF.
- **Collection MongoDB** : `startups_panels`.
- **Graphique Tableaux** : barres par panel candidat.
- **Notes** : une start-up peut apparaître dans plusieurs panels. Les effectifs ne s’additionnent pas. Droits de diffusion et qualité de classement à confirmer.

## Indicateurs non développés

- Comparaison internationale → source mondiale harmonisée et droits manquants ; aucune collection ni graphique.
- Mentions d’entreprises dans les publications → rôle et identités à qualifier ; aucune collection ni graphique.
- Codépôts start-up–recherche publique → données à relier au même document de brevet ; aucune collection ni graphique.
- Liens dirigeant–inventeur → données d’identité et de fonction manquantes ; aucune collection ni graphique.
- Libre accès, licences, financements, survie des start-ups et spin-offs vérifiées → sources et définitions à établir ; aucune collection ni graphique dédié.

## Références de code

- Athena : [brevets.py](../project/server/main/brevets.py), [startups.py](../project/server/main/startups.py), [publish.py](../project/server/main/publish.py).
- Tableaux : [page Innovation](../../tableaux/client/src/boards/suivi-recherche/pages/innovation/index.tsx), [API brevets](../../tableaux/server/src/routes/boards/suivi-recherche/routes/brevets.js), [API start-ups](../../tableaux/server/src/routes/boards/suivi-recherche/routes/startups.js).
