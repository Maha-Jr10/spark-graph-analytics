package tp.sparkgraphx

import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.functions._
import org.graphframes.GraphFrame
import scala.collection.mutable.ListBuffer

object AirlinesAnalysis {

  def create_Airlines_Graphes(spark: SparkSession, airportsPath: String, flightsPath: String): GraphFrame = {
    import spark.implicits._
    val airports = spark.read.option("header", "false").csv(airportsPath)
    val cleaned_nodes = airports.select("_c1", "_c3", "_c4", "_c6", "_c7")
      .filter("_c3 = 'United States'")
      .withColumnRenamed("_c1", "name")
      .withColumnRenamed("_c4", "id")
      .withColumnRenamed("_c6", "latitude")
      .withColumnRenamed("_c7", "longitude")
      .drop("_c3")
      .filter("id != '\\N'")
    val relationships = spark.read.option("header", "true").csv(flightsPath)
    val cleaned_relationships = relationships
      .select("ORIGIN", "DEST", "FL_DATE", "DEP_DELAY", "ARR_DELAY", "DISTANCE",
        "TAIL_NUM", "FL_NUM", "CRS_DEP_TIME", "CRS_ARR_TIME", "UNIQUE_CARRIER")
      .withColumnRenamed("ORIGIN", "src")
      .withColumnRenamed("DEST", "dst")
      .withColumnRenamed("DEP_DELAY", "deptDelay")
      .withColumnRenamed("ARR_DELAY", "arrDelay")
      .withColumnRenamed("TAIL_NUM", "tailNumber")
      .withColumnRenamed("FL_NUM", "flightNumber")
      .withColumnRenamed("FL_DATE", "date")
      .withColumnRenamed("CRS_DEP_TIME", "time")
      .withColumnRenamed("CRS_ARR_TIME", "arrivalTime")
      .withColumnRenamed("DISTANCE", "distance")
      .withColumnRenamed("UNIQUE_CARRIER", "airline")
      .withColumn("deptDelay", col("deptDelay").cast("double"))
      .withColumn("arrDelay", col("arrDelay").cast("double"))
      .withColumn("time", col("time").cast("int"))
      .withColumn("arrivalTime", col("arrivalTime").cast("int"))
    GraphFrame(cleaned_nodes, cleaned_relationships)
  }

  def airlines_reference_DF(spark: SparkSession, airlinesPath: String): DataFrame = {
    import spark.implicits._
    spark.read.csv(airlinesPath)
      .select("_c1", "_c3")
      .withColumnRenamed("_c1", "name")
      .withColumnRenamed("_c3", "code")
      .filter('code =!= "null" && 'code =!= "-")
  }

  def popular_departing_airports(spark: SparkSession, graph: GraphFrame): Unit = {
    import spark.implicits._
    val airports_degree = graph.outDegrees.withColumnRenamed("id", "oId")
    val result = airports_degree.join(graph.vertices, airports_degree.col("oId") === graph.vertices.col("id"))
      .sort('outDegree.desc)
      .select("id", "name", "outDegree")
    result.show(10, false)
  }

  def delay_from_ORD(spark: SparkSession, graph: GraphFrame): Unit = {
    import spark.implicits._
    val delayed_flights = graph.edges.filter('src === "ORD" && 'deptDelay > 0)
      .groupBy("dst")
      .agg(avg('deptDelay), count('deptDelay))
      .withColumn("averageDelay", round(col("avg(deptDelay)"), 2))
      .withColumn("numberOfDelays", col("count(deptDelay)"))
    val result = delayed_flights.join(graph.vertices, delayed_flights.col("dst") === graph.vertices.col("id"))
      .sort('averageDelay.desc)
      .select("dst", "name", "averageDelay", "numberOfDelays")
    result.show(10, false)
  }

  def delay_details_ORD_CKB(spark: SparkSession, graph: GraphFrame): Unit = {
    import spark.implicits._
    val vols_ord_to_ckb = graph.bfs.fromExpr("id = 'ORD'").toExpr("id = 'CKB'").run()
    vols_ord_to_ckb.select(col("e0.date"), col("e0.time"), col("e0.flightNumber"), col("e0.deptDelay"))
      .sort("date").show(20, false)
  }

  def bad_day_SFO(spark: SparkSession, graph: GraphFrame): Unit = {
    import spark.implicits._
    val motifs = graph.find("(a)-[ab]->(b); (b)-[bc]->(c)")
      .filter("b.id == 'SFO'")
      .filter("ab.date == '2018-05-11' and bc.date == '2018-05-11'")
      .filter("ab.arrDelay > 30 or bc.deptDelay > 30")
      .filter("ab.flightNumber == bc.flightNumber")
      .filter("ab.airline == bc.airline")
      .filter("ab.time < bc.time")
    val result = motifs.withColumn("diff", motifs.col("bc").getItem("deptDelay") - motifs.col("ab").getItem("arrDelay"))
      .select("ab", "bc", "diff")
      .sort('diff.desc)
    result.select(
      col("ab.src").alias("a1"), col("ab.time").alias("a1DeptTime"),
      col("ab.arrDelay"), col("ab.dst").alias("a2"),
      col("bc.time").alias("a2DeptTime"), col("bc.deptDelay"),
      col("bc.dst").alias("a3"), col("ab.airline"), col("ab.flightNumber"), col("diff")
    ).show(false)
  }

  def interconnected_airlines(spark: SparkSession, graph: GraphFrame): DataFrame = {
    import spark.implicits._
    val airlines = graph.edges.groupBy("airline")
      .agg(count("airline").alias("flights"))
      .sort('flights.desc)
    val airlines_reference = airlines_reference_DF(spark, "src/main/resources/data/airlines.csv")
    val full_name_airlines = airlines_reference.join(airlines, airlines.col("airline") === airlines_reference.col("code"))
      .select("code", "name", "flights")
    full_name_airlines
  }

  def find_large_scc_by_airline(spark: SparkSession, graph: GraphFrame, airL: String, checkpointDir: String): Row = {
    import spark.implicits._
    spark.sparkContext.setCheckpointDir(checkpointDir)
    val airline_relationships = graph.edges.filter('airline === airL)
    val airline_graph = GraphFrame(graph.vertices, airline_relationships)
    val scc = airline_graph.stronglyConnectedComponents.maxIter(10).run()
    val result = scc.groupBy("component").agg(count("id").alias("size")).sort('size.desc).first()
    result
  }

  def find_scc(spark: SparkSession, graph: GraphFrame, airLines: DataFrame, checkpointDir: String): Unit = {
    import spark.implicits._
    val lines = airLines.select("code").collectAsList()
    val air_ssc = ListBuffer[(String, Long)]()
    lines.forEach { l =>
      val code = l.getString(0)
      val size = find_large_scc_by_airline(spark, graph, code, checkpointDir).getLong(1)
      air_ssc += ((code, size))
    }
    val airline_scc_DF = air_ssc.toSeq.toDF("codeAirline", "sccCount")
    val airline_reach = airline_scc_DF.join(airLines, airLines.col("code") === airline_scc_DF.col("codeAirline"))
      .select("code", "name", "flights", "sccCount")
      .sort('sccCount.desc)
    airline_reach.show(false)
  }

  def airports_community(spark: SparkSession, graph: GraphFrame, checkpointDir: String): DataFrame = {
    import spark.implicits._
    spark.sparkContext.setCheckpointDir(checkpointDir)

    val airline_relationships = graph.edges.filter("airline == 'DL'")
    val airline_graph = GraphFrame(graph.vertices, airline_relationships)

    val clusters = airline_graph.labelPropagation.maxIter(10).run()

    val summary = clusters.groupBy("label")
      .agg(collect_set("id").alias("airports"), count("id").alias("count"))
      .where(size($"airports") > 1)
      .orderBy($"count".desc)

    summary.show(10, 60)   // optional: show the summary
    summary                // return the summary DataFrame, not the raw clusters
  }

  def airports_clusters_detail(spark: SparkSession, graph: GraphFrame, communitiesSummary: DataFrame, checkpointDir: String): Unit = {
    import spark.implicits._
    spark.sparkContext.setCheckpointDir(checkpointDir)

    val degrees = graph.degrees.withColumnRenamed("id", "degreeId")
    val vertices = graph.vertices.select($"id", $"name")   // get airport names

    communitiesSummary.collect().foreach { row =>
      val label = row.getLong(0)
      val airports = row.getSeq[String](1)                 // list of airport IDs in this community
      println(s"Top airports for community $label:")

      val airportsDF = airports.toDF("airportId")
      airportsDF
        .join(vertices, $"airportId" === $"id")            // add name
        .join(degrees, $"airportId" === $"degreeId")      // add degree
        .select($"airportId".as("id"), $"name", $"degree")
        .orderBy($"degree".desc)
        .show(20, false)
    }
  }
}