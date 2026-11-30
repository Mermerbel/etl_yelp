import org.apache.spark.sql.{DataFrame, SaveMode, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.jdbc.{JdbcDialect, JdbcDialects, JdbcType}
import org.apache.spark.sql.expressions.Window
import java.util.Properties

/**
 * Dialecte JDBC personnalisé pour mapper les types Spark vers les types Oracle.
 * Nécessaire car les types par défaut de Spark ne correspondent pas directement
 * aux types Oracle (ex: BooleanType -> NUMBER(1), StringType -> VARCHAR2(4000)).
 */
class OracleDialect extends JdbcDialect {
  override def getJDBCType(dt: DataType): Option[JdbcType] = dt match {
    case BooleanType   => Some(JdbcType("NUMBER(1)", java.sql.Types.INTEGER))
    case IntegerType   => Some(JdbcType("NUMBER(10)", java.sql.Types.INTEGER))
    case LongType      => Some(JdbcType("NUMBER(19)", java.sql.Types.BIGINT))
    case FloatType     => Some(JdbcType("NUMBER(19, 4)", java.sql.Types.FLOAT))
    case DoubleType    => Some(JdbcType("NUMBER(19, 4)", java.sql.Types.DOUBLE))
    case StringType    => Some(JdbcType("VARCHAR2(4000)", java.sql.Types.VARCHAR))
    case DateType      => Some(JdbcType("DATE", java.sql.Types.DATE))
    case TimestampType => Some(JdbcType("DATE", java.sql.Types.DATE))
    case _             => None
  }
  override def canHandle(url: String): Boolean = url.startsWith("jdbc:oracle")
}

/**
 * ETL Yelp : Pipeline Spark qui alimente un Data Warehouse Oracle en constellation
 * à partir de fichiers JSON locaux (business, checkin) et de tables PostgreSQL (review, user).
 *
 * Schéma cible :
 *   Dimensions : DIM_TIME, DIM_LOCATION, DIM_CATEGORY, DIM_RESTAURANT_ATTRIBUTE,
 *                DIM_RATING, DIM_USER, DIM_RESTAURANT
 *   Pont       : BRIDGE_RESTAURANT_CATEGORY (relation N-N restaurant <-> catégorie)
 *   Faits      : FACT_RESTAURANT_ACTIVITY  (métriques mensuelles : reviews, checkins)
 *                FACT_RESTAURANT_POTENTIAL  (snapshot statique : note globale, checkins cumulés)
 */
object YelpETL {

  /** Ajoute une colonne d'identifiant auto-incrémenté à un DataFrame. */
  def withId(df: DataFrame, idColName: String): DataFrame =
    df.withColumn(idColName, monotonically_increasing_id() + 1)

  def main(args: Array[String]): Unit = {

    // ========================== INITIALISATION ==========================

    val spark = SparkSession
      .builder()
      .appName("Yelp ETL Project")
      .master("local[*]")
      .config("spark.sql.legacy.timeParserPolicy", "LEGACY")
      .getOrCreate()

    spark.conf.set("spark.sql.shuffle.partitions", "16")
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")

    import spark.implicits._

    JdbcDialects.registerDialect(new OracleDialect)

    // ========================== PARAMÈTRES À MODIFIER ==========================
    val pgUrl      = "jdbc:postgresql://stendhal.iem:5432/tpid2020"
    val pgUser     = "tpid"
    val pgPassword = "tpid"

    val oraUrl      = "jdbc:oracle:thin:@stendhal.iem:1521:enss2025"
    val oraUser     = "lm174023"   // <- Remplacer par votre identifiant Oracle
    val oraPassword = "lm174023"   // <- Remplacer par votre mot de passe Oracle

    val pathDataset = "data"       // <- Chemin vers le dossier contenant les fichiers JSON
    // =========================================================================

    val pgProps = new Properties()
    pgProps.put("user", pgUser)
    pgProps.put("password", pgPassword)
    pgProps.put("driver", "org.postgresql.Driver")

    val oraProps = new Properties()
    oraProps.put("user", oraUser)
    oraProps.put("password", oraPassword)
    oraProps.put("driver", "oracle.jdbc.driver.OracleDriver")
    oraProps.put("batchsize", "5000")

    // =================== NETTOYAGE DES TABLES ORACLE ====================
    // Ordre important : les tables de faits d'abord, puis les dimensions
    // pour respecter les contraintes de clés étrangères.

    val tablesToClean = Seq(
      "FACT_USER", "FACT_REVIEW", "FACT_RESTAURANT_POTENTIAL", "FACT_RESTAURANT_ACTIVITY",
      "DIM_INFLUENCE", "DIM_USER", "DIM_RATING",
      "BRIDGE_RESTAURANT_CATEGORY", "DIM_RESTAURANT", "DIM_RESTAURANT_ATTRIBUTE",
      "DIM_CATEGORY", "DIM_LOCATION", "DIM_TIME"
    )

    /** Désactive les FK, tronque les tables puis réactive les FK. */
    def cleanTable(url: String, props: Properties, tables: Seq[String]): Unit = {
      val connection = java.sql.DriverManager.getConnection(url, props.getProperty("user"), props.getProperty("password"))
      val statement = connection.createStatement()
      try {
        statement.execute("BEGIN FOR c IN (SELECT constraint_name, table_name FROM user_constraints WHERE constraint_type = 'R') LOOP EXECUTE IMMEDIATE 'ALTER TABLE ' || c.table_name || ' DISABLE CONSTRAINT ' || c.constraint_name; END LOOP; END;")
        tables.foreach { table =>
          try { statement.execute(s"TRUNCATE TABLE $table") }
          catch { case _: Exception => }
        }
        statement.execute("BEGIN FOR c IN (SELECT constraint_name, table_name FROM user_constraints WHERE constraint_type = 'R') LOOP EXECUTE IMMEDIATE 'ALTER TABLE ' || c.table_name || ' ENABLE CONSTRAINT ' || c.constraint_name; END LOOP; END;")
      } finally {
        statement.close()
        connection.close()
      }
    }

    cleanTable(oraUrl, oraProps, tablesToClean)

    // =================== LECTURE DES SOURCES DE DONNÉES ==================

    val checkinRawFull = spark.read.json(s"$pathDataset/yelp_academic_dataset_checkin.json")

    // Lecture parallèle de PostgreSQL grâce à la colonne spark_partition
    val reviewRawFull = spark.read
      .format("jdbc")
      .option("url", pgUrl)
      .option("dbtable", "yelp.review")
      .option("user", pgUser)
      .option("password", pgPassword)
      .option("driver", "org.postgresql.Driver")
      .option("partitionColumn", "spark_partition")
      .option("lowerBound", "0")
      .option("upperBound", "99")
      .option("numPartitions", "50")
      .option("fetchsize", "10000")
      .load()

    val relevantBusinessIds = reviewRawFull.select("business_id").distinct()

    // Catégories hors périmètre restaurant (animalerie, auto, santé, etc.)
    val exclu = Seq("Pet", "Grocery", "Automotive", "Health", "Shopping", "Home Services",
      "Vape", "Convenience Stores", "Fitness", "Beauty & Spas", "Event Planning",
      "Hotels & Travel", "Arts & Entertainment", "Education", "Local Services")
    val regexExclusion = s"(?i)(${exclu.mkString("|")})"

    // Filtrage des business : on ne garde que les restaurants ayant au moins une review
    val businessRaw = spark.read.json(s"$pathDataset/yelp_academic_dataset_business.json")
      .filter($"categories".isNotNull)
      .filter($"categories".contains("Restaurants") || $"categories".contains("Food"))
      .filter(!$"categories".rlike(regexExclusion))
      .join(relevantBusinessIds, Seq("business_id"), "left_semi")
      .cache()

    // Restriction des reviews / checkins / users aux seuls restaurants retenus
    val validRestaurantIds = businessRaw.select("business_id").cache()
    val reviewRaw  = reviewRawFull.join(validRestaurantIds, Seq("business_id"), "inner")
    val checkinRaw = checkinRawFull.join(validRestaurantIds, Seq("business_id"), "inner")

    val relevantUserIds = reviewRaw.select("user_id").distinct()
    val userRaw = spark.read.jdbc(pgUrl, "yelp.user", pgProps)
      .join(relevantUserIds, Seq("user_id"), "left_semi")

    // ====================== CHARGEMENT DES DIMENSIONS ====================

    // --- DIM_TIME : calendrier jour par jour de 2004 à 2026 ---
    val dimTime = withId(spark.range(0, 8500).select(
      date_add(lit("2004-01-01"), col("id").cast("int")).as("date_val")
    ).filter(year($"date_val") <= 2026)
     .select(
      $"date_val".as("date_value"),
      date_format($"date_val", "yyyyMMdd").as("date_key"),
      year($"date_val").as("year"),
      month($"date_val").as("month"),
      dayofmonth($"date_val").as("day"),
      date_format($"date_val", "MMMM").as("month_name"),
      date_format($"date_val", "EEEE").as("day_name"),
      quarter($"date_val").as("quarter")
    ), "time_id").cache()

    dimTime.write.mode(SaveMode.Append).jdbc(oraUrl, "DIM_TIME", oraProps)

    // --- DIM_LOCATION : adresse unique par business ---
    val dimLocation = withId(businessRaw.select(
      $"address", $"city", $"state", $"postal_code", $"latitude", $"longitude"
    ).distinct(), "location_id").cache()

    dimLocation.write.mode(SaveMode.Append).jdbc(oraUrl, "DIM_LOCATION", oraProps)

    // --- DIM_CATEGORY : catégories culinaires nettoyées ---
    // Catégories trop génériques ou hors sujet à exclure de la dimension
    val noiseCategories = Seq(
      "Restaurants", "Food", "Bars", "Nightlife", "Specialty Food",
      "Event Planning & Services", "Caterers", "Local Services",
      "Grocery", "Fast Food", "Shopping", "Delivery", "Take Out",
      "Active Life", "Arts & Entertainment", "Automotive", "Health & Medical",
      "American (Traditional)", "American (New)", "Food Court", "Dance Clubs",
      "Buffets", "Sports Bars", "Golf", "Pool Halls", "Karaoke", "Wine Bars",
      "Chocolatiers & Shops", "Farmers Market", "Popcorn Shops",
      "Coffee & Tea Supplies", "Desserts", "Ice Cream & Frozen Yogurt",
      "Organic Stores", "Cheese Shops",
      "Hookah Bars", "Food Delivery Services", "Wine & Spirits"
    )

    // Éclatement de la colonne CSV "categories" en lignes individuelles, puis élimination du bruit
    val cleanCategoriesDf = businessRaw
      .select($"business_id", explode(split($"categories", ",\\s*")).as("category_name"))
      .select($"business_id", trim($"category_name").as("category_name"))
      .filter($"category_name".isNotNull && $"category_name" =!= "")
      .filter(!$"category_name".isin(noiseCategories: _*))
      .cache()

    val dimCategory = withId(cleanCategoriesDf.select("category_name").distinct(), "category_id").cache()

    dimCategory.write.mode(SaveMode.Append).jdbc(oraUrl, "DIM_CATEGORY", oraProps)

    // --- DIM_RESTAURANT_ATTRIBUTE : services et caractéristiques du restaurant ---
    val dimAttributes = withId(businessRaw.select(
      $"attributes.RestaurantsPriceRange2".cast("int").as("price_range"),
      when($"attributes.RestaurantsDelivery" === "True", 1).otherwise(0).as("has_delivery"),
      when($"attributes.RestaurantsTakeOut" === "True", 1).otherwise(0).as("has_takeaway"),
      when($"attributes.DietaryRestrictions".isNotNull && $"attributes.DietaryRestrictions".cast("string").contains("vegetarian"), 1).otherwise(0).as("vegetarian"),
      when($"attributes.DietaryRestrictions".isNotNull && $"attributes.DietaryRestrictions".cast("string").contains("gluten-free"), 1).otherwise(0).as("gluten_free"),
      when($"attributes.DietaryRestrictions".isNotNull && $"attributes.DietaryRestrictions".cast("string").contains("halal"), 1).otherwise(0).as("halal"),
      when($"attributes.BusinessParking".isNotNull && $"attributes.BusinessParking".cast("string").contains("True"), 1).otherwise(0).as("has_parking"),
      when($"attributes.WiFi".cast("string").contains("free"), 1).otherwise(0).as("has_wifi"),
      when($"attributes.BusinessAcceptsCreditCards" === "True", 1).otherwise(0).as("accepts_card"),
      when($"attributes.Alcohol".cast("string").contains("none") === false, 1).otherwise(0).as("has_alcohol"),
      concat_ws(" | ",
        when($"hours.Monday".isNotNull, concat(lit("Mon: "), $"hours.Monday")).otherwise(lit(null)),
        when($"hours.Tuesday".isNotNull, concat(lit("Tue: "), $"hours.Tuesday")).otherwise(lit(null)),
        when($"hours.Wednesday".isNotNull, concat(lit("Wed: "), $"hours.Wednesday")).otherwise(lit(null)),
        when($"hours.Thursday".isNotNull, concat(lit("Thu: "), $"hours.Thursday")).otherwise(lit(null)),
        when($"hours.Friday".isNotNull, concat(lit("Fri: "), $"hours.Friday")).otherwise(lit(null)),
        when($"hours.Saturday".isNotNull, concat(lit("Sat: "), $"hours.Saturday")).otherwise(lit(null)),
        when($"hours.Sunday".isNotNull, concat(lit("Sun: "), $"hours.Sunday")).otherwise(lit(null))
      ).as("opening_hours")
    ).distinct(), "restaurant_attribute_id").cache()

    dimAttributes.write.mode(SaveMode.Append).jdbc(oraUrl, "DIM_RESTAURANT_ATTRIBUTE", oraProps)

    // --- DIM_RATING : dimension fixe (1 à 5 étoiles) ---
    val ratingData = Seq(
      (1, "Terrible", "Negative"), (2, "Bad", "Negative"),
      (3, "Average", "Neutral"),   (4, "Good", "Positive"),
      (5, "Excellent", "Positive")
    ).toDF("rating_value", "rating_label", "rating_sentiment")
    val dimRating = withId(ratingData, "rating_id").cache()

    dimRating.write.mode(SaveMode.Append).jdbc(oraUrl, "DIM_RATING", oraProps)

    // --- DIM_USER : profil utilisateur Yelp ---
    val dimUser = withId(userRaw.select(
      $"user_id".as("original_user_id"),
      $"name".as("user_name"),
      to_date($"yelping_since").as("account_creation_date"),
      year(to_date($"yelping_since")).as("yelping_since_year"),
      $"review_count",
      $"average_stars"
    ), "user_id").cache()

    dimUser.drop("original_user_id").write.mode(SaveMode.Append).jdbc(oraUrl, "DIM_USER", oraProps)

    // --- DIM_RESTAURANT ---
    val dimRestaurant = withId(businessRaw.select(
      $"business_id", $"name", $"is_open"
    ).distinct(), "restaurant_id").cache()

    dimRestaurant.select("restaurant_id", "business_id", "name", "is_open")
      .write.mode(SaveMode.Append).jdbc(oraUrl, "DIM_RESTAURANT", oraProps)

    // --- BRIDGE_RESTAURANT_CATEGORY : table pont N-N restaurant <-> catégorie ---
    // La première catégorie (par ordre alphabétique) est marquée comme primaire (is_primary = 1)
    val allCategoriesWithRow = cleanCategoriesDf
      .withColumn("row_num", row_number().over(Window.partitionBy("business_id").orderBy("category_name")))

    val bridgeRestaurantCategory = allCategoriesWithRow
      .join(dimRestaurant.select($"restaurant_id", $"business_id".as("b_id")), $"business_id" === $"b_id")
      .join(dimCategory, Seq("category_name"))
      .select(
        $"restaurant_id",
        $"category_id",
        when($"row_num" === 1, 1).otherwise(0).as("is_primary")
      )
      .distinct()

    // Dédoublonnage : un seul lien par couple (restaurant, catégorie), on garde le max de is_primary
    val bridgeRestaurantCategoryDedup = bridgeRestaurantCategory
      .groupBy("restaurant_id", "category_id")
      .agg(max("is_primary").as("is_primary"))

    bridgeRestaurantCategoryDedup.write.mode(SaveMode.Append).jdbc(oraUrl, "BRIDGE_RESTAURANT_CATEGORY", oraProps)

    // ====================== CHARGEMENT DES FAITS =========================

    // Jointure enrichie business -> restaurant_id + location_id + attribute_id
    // Dédoublonnage par price_range / (address, city) pour éviter les doublons de jointure
    val uniqueAttributes = dimAttributes
      .withColumn("rn", row_number().over(Window.partitionBy(col("price_range")).orderBy(col("restaurant_attribute_id"))))
      .filter(col("rn") === 1).drop("rn").cache()

    val uniqueLocations = dimLocation
      .withColumn("rn", row_number().over(Window.partitionBy("address", "city").orderBy("location_id")))
      .filter(col("rn") === 1).drop("rn").cache()

    val businessEnriched = businessRaw.alias("b")
      .join(broadcast(dimRestaurant).alias("dr"), col("b.business_id") === col("dr.business_id"))
      .join(broadcast(uniqueLocations).alias("dl"), col("b.address") === col("dl.address") && col("b.city") === col("dl.city"), "left")
      .join(broadcast(uniqueAttributes).alias("da"), col("b.attributes.RestaurantsPriceRange2").cast("int") === col("da.price_range"), "left")
      .select(
        col("dr.restaurant_id"), col("b.business_id").as("be_business_id"),
        col("dl.location_id"), col("da.restaurant_attribute_id"),
        col("b.stars").as("b_stars"), col("b.review_count").as("b_review_count")
      ).distinct().cache()

    // --- FACT_RESTAURANT_ACTIVITY : agrégation mensuelle des reviews et checkins ---
    val reviewsAgg = reviewRaw
      .withColumn("r_date", to_date($"date"))
      .withColumn("month_start", trunc($"r_date", "MM"))
      .groupBy("business_id", "month_start")
      .agg(
        count("review_id").cast("int").as("cnt_review"),
        sum("stars").cast("double").as("sum_stars"),
        count("stars").cast("int").as("cnt_stars")
      )

    val checkinsAgg = checkinRaw
      .withColumn("date_str", explode(split($"date", ",")))
      .withColumn("c_date", to_timestamp(trim($"date_str"), "yyyy-MM-dd HH:mm:ss"))
      .withColumn("month_start", trunc($"c_date", "MM"))
      .groupBy("business_id", "month_start")
      .agg(count("*").cast("int").as("cnt_checkin"))

    // Full outer join pour conserver les mois avec seulement des reviews ou seulement des checkins
    val factActivity = reviewsAgg.alias("r")
      .join(checkinsAgg.alias("c"), Seq("business_id", "month_start"), "full_outer")
      .alias("rc")
      .join(broadcast(dimRestaurant.alias("dr")), col("rc.business_id") === col("dr.business_id"))
      .withColumn("month_start_date", col("rc.month_start").cast("date"))
      .join(broadcast(dimTime), col("month_start_date") === col("date_value"))
      .select(
        col("dr.restaurant_id"),
        col("time_id"),
        coalesce(col("cnt_review"), lit(0)).as("review_count"),
        coalesce(col("sum_stars"), lit(0)).as("rating_sum"),
        coalesce(col("cnt_stars"), lit(0)).as("rating_count"),
        coalesce(col("cnt_checkin"), lit(0)).as("checkin_count")
      )

    withId(factActivity, "fact_activity_id")
      .repartition(16)
      .write.mode(SaveMode.Append).jdbc(oraUrl, "FACT_RESTAURANT_ACTIVITY", oraProps)

    // --- FACT_RESTAURANT_POTENTIAL : snapshot statique des métriques cumulées par restaurant ---
    val potentialTimeId = dimTime.filter(col("date_key") === "20241201").select("time_id").first().getLong(0)

    val totalCheckins = checkinRaw
      .withColumn("total_ck", size(split(col("date"), ",")))
      .select("business_id", "total_ck")

    val factPotential = businessEnriched.alias("be")
      .join(totalCheckins.alias("tc"), col("be.be_business_id") === col("tc.business_id"), "left")
      .select(
        col("be.restaurant_id"),
        lit(potentialTimeId).as("time_id"),
        coalesce(col("be.location_id"), lit(1)).as("location_id"),
        coalesce(col("be.restaurant_attribute_id"), lit(1)).as("restaurant_attribute_id"),
        col("be.b_review_count").cast("int").as("review_count_total"),
        ($"b_stars" * $"b_review_count").as("rating_sum"),
        col("be.b_stars").as("average_rating_category"),
        coalesce(col("total_ck"), lit(0)).cast("int").as("total_checkins")
      )

    withId(factPotential, "fact_restaurant_id")
      .repartition(8)
      .write.mode(SaveMode.Append).jdbc(oraUrl, "FACT_RESTAURANT_POTENTIAL", oraProps)

    spark.stop()
  }
}