# ETL Yelp — Data Warehouse

Pipeline ETL Spark/Scala qui alimente un Data Warehouse Oracle (schéma en constellation) à partir de données Yelp.

## Sources de données

| Source | Format | Contenu |
|--------|--------|---------|
| `data/yelp_academic_dataset_business.json` | JSON | Restaurants |
| `data/yelp_academic_dataset_checkin.json` | JSON | Check-ins |
| PostgreSQL (`stendhal.iem`) | JDBC | Reviews, Users |

## Schéma du DW

**Dimensions** : `DIM_TIME`, `DIM_LOCATION`, `DIM_CATEGORY`, `DIM_RESTAURANT_ATTRIBUTE`, `DIM_RATING`, `DIM_USER`, `DIM_RESTAURANT`

**Pont** : `BRIDGE_RESTAURANT_CATEGORY`

**Faits** : `FACT_RESTAURANT_ACTIVITY`, `FACT_RESTAURANT_POTENTIAL`

## Prérequis

- Java 17+
- SBT
- Accès réseau à `stendhal.iem` (PostgreSQL + Oracle)

## Lancement

```bash
# Créer les tables Oracle
sqlplus user/pwd@stendhal.iem:1521/enss2025 @sql/dw.sql
```
Sinon, les tables pourront être créées automatiquement en lançant la feuille de calcul `dw.sql` grâce à l'extension [Oracle SQL Developer](https://www.oracle.com/database/technologies/appdev/sql-developer.html)
```bash
# Lancer l'ETL
sbt run
```

## Configuration

Modifier les identifiants de connexion directement dans [src/main/scala/Yelp_ETL.scala](src/main/scala/Yelp_ETL.scala) (variables `pgUser`, `pgPassword`, `oraUser`, `oraPassword`).

## Metabase (visualisation)

Créer un dossier  `metabase/` ainsi qu'un sous-dossier `metabase/plugins/`. Le dossier `metabase/` contient un Metabase embarqué avec une base H2 préconfigurée (dashboards et connexion Oracle).

```bash
cd metabase
java -jar metabase.jar
```

Metabase démarre sur [http://localhost:3000](http://localhost:3000). La base H2 (`metabase.db.mv.db`) conserve la configuration, les dashboards et la connexion au DW Oracle. Il suffit de vérifier que les identifiants Oracle sont corrects dans **Admin → Databases**.