package tp.sparkgraphx

import org.apache.spark.sql.{DataFrame, Row, SparkSession, Column}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.{StructType, StructField, StringType, FloatType, IntegerType}
import org.graphframes.GraphFrame
import org.graphframes.lib.AggregateMessages

object GraphFrameExamples {

  // ---------- Friends graph ----------
  def create_grapheFrame(spark: SparkSession): GraphFrame = {
    import spark.implicits._
    val vertices_DF = Seq(
      ("a", "Alice", 34), ("b", "Bob", 36), ("c", "Charlie", 30),
      ("d", "David", 29), ("e", "Esther", 32), ("f", "Fanny", 36), ("g", "Gabby", 60)
    ).toDF("id", "name", "age")
    val edges_DF = Seq(
      ("a", "b", "friend"), ("b", "c", "follow"), ("c", "b", "follow"),
      ("f", "c", "follow"), ("e", "f", "follow"), ("e", "d", "friend"),
      ("d", "a", "friend"), ("a", "e", "friend")
    ).toDF("src", "dst", "relationship")
    GraphFrame(vertices_DF, edges_DF)
  }

  def basic_queries(graph: GraphFrame): Unit = {
    graph.vertices.show()
    graph.edges.show()
    graph.degrees.show()
    graph.inDegrees.show()
    graph.outDegrees.show()
    graph.inDegrees.filter("inDegree >= 2").show()
    graph.vertices.groupBy().min("age").show()
    println(graph.vertices.filter("age > 35").count())
    println(graph.edges.filter("relationship = 'follow'").count())
  }

  def find_motif(graph: GraphFrame): Unit = {
    val motifs = graph.find("(a)-[e]->(b); (b)-[e2]->(a)")
    motifs.show()
    motifs.printSchema()
    motifs.filter("b.age > 30").show()
    val motifs2 = graph.find("(1)-[edge]->(2)")
    motifs2.show()
    motifs2.printSchema()
    motifs2.select("edge.relationship").show()
  }

  def sumFriends(cnt: Column, relationship: Column): Column = {
    when(relationship === "friend", cnt + 1).otherwise(cnt)
  }

  def stateful_queries(graph: GraphFrame): Unit = {
    val chain = graph.find("(a)-[ab]->(b); (b)-[bc]->(c); (c)-[cd]->(d)")
    val condition = Seq("ab", "bc", "cd").foldLeft(lit(0))((cnt, e) =>
      sumFriends(cnt, col(e)("relationship")))
    val chainWith2Friends = chain.where(condition >= 2)
    chainWith2Friends.show()
  }

  def sub_graph(graph: GraphFrame): Unit = {
    val subgraph = graph.filterEdges("relationship = 'friend'")
      .filterVertices("age > 30")
      .dropIsolatedVertices()
    subgraph.vertices.show()
    subgraph.edges.show()
  }

  def Complex_triplet_filters(graph: GraphFrame): Unit = {
    val filtered = graph.find("(a)-[e]->(b)")
      .filter("e.relationship = 'follow'")
      .filter("a.age < b.age")
    val edges_extrait = filtered.select("e.src", "e.dst", "e.relationship")
    val graph_filtered = GraphFrame(graph.vertices, edges_extrait)
    graph_filtered.vertices.show()
    graph_filtered.edges.show()
  }

  // ---------- Transport graph ----------
  def create_transport_graph(spark: SparkSession, nodesPath: String, relsPath: String): GraphFrame = {
    import spark.implicits._
    val nodes_schema = StructType(Array(
      StructField("id", StringType, true),
      StructField("latitude", FloatType, true),
      StructField("longitude", FloatType, true),
      StructField("population", IntegerType, true)
    ))
    val nodes_DF = spark.read.schema(nodes_schema).option("header", "true").csv(nodesPath)
    val relations_DF = spark.read.option("header", "true").csv(relsPath)
    val reversed_rels = relations_DF
      .withColumn("newSrc", col("dst"))
      .withColumn("newDst", col("src"))
      .drop("dst", "src")
      .withColumnRenamed("newSrc", "src")
      .withColumnRenamed("newDst", "dst")
      .select("src", "dst", "relationship", "cost")
    val relationships_DF = relations_DF.union(reversed_rels)
    GraphFrame(nodes_DF, relationships_DF)
  }

  def BFS_Application(spark: SparkSession, graph: GraphFrame): Unit = {
    import spark.implicits._
    graph.vertices.filter("population > 100000 and population < 300000")
      .sort("population").show()
    val result = graph.bfs
      .fromExpr("id='Den Haag'")
      .toExpr("population > 100000 and population < 300000 and id <> 'Den Haag'")
      .run()
    println(result.columns.toList)
    val columns = result.columns.filter(!_.startsWith("e")).toList
    println(columns)
    result.select(columns.map(col): _*).show()
  }

  def shortest_path_graph_Transport(graph: GraphFrame, landmark: String): DataFrame = {
    graph.shortestPaths.landmarks(Seq(landmark)).run()
  }

  // Weighted shortest path – exactly as in TP with fixes for Column operations
  def add_path(path: List[String], id: String): List[String] = {
    path :+ id
  }

  def Weighted_shortestPath(spark: SparkSession, graph: GraphFrame, origine: String, dest: String): DataFrame = {
    import spark.implicits._
    val AM = AggregateMessages
    val column_name = "cost"

    if (graph.vertices.filter($"id" === dest).count() == 0) {
      println("Destination inconnue")
      return spark.emptyDataFrame
    }

    var vertices = graph.vertices
      .withColumn("visited", lit(false))
      .withColumn("distance", when($"id" === origine, 0.0).otherwise(Double.PositiveInfinity))
      .withColumn("path", array())
      .cache()

    val cached_vertices = AM.getCachedDataFrame(vertices)
    var newGraph = GraphFrame(cached_vertices, graph.edges)
    val add_path_udf = udf(add_path _)

    while (newGraph.vertices.filter($"visited" === false).count() != 0) {
      val current_node_id = newGraph.vertices.filter($"visited" === false).sort($"distance").first().get(0)

      val msg_distance = AM.edge(column_name) + AM.src("distance")
      val msg_path = add_path_udf(AM.src("path"), AM.src("id"))
      val msg_for_dst = when(AM.src("id") === current_node_id, struct(msg_distance, msg_path))

      val new_distances = newGraph.aggregateMessages
        .sendToDst(msg_for_dst)
        .agg(min(AM.msg).alias("aggMess"))

      val new_visited_col = when(
        newGraph.vertices.col("visited") === true || newGraph.vertices.col("id") === current_node_id, true
      ).otherwise(false)

      val new_distance_col = when(
        new_distances.col("aggMess").isNotNull &&
          new_distances.col("aggMess").getItem("col1") < newGraph.vertices.col("distance"),
        new_distances.col("aggMess").getItem("col1")
      ).otherwise(newGraph.vertices.col("distance"))

      val new_path_col = when(
        new_distances.col("aggMess").isNotNull &&
          new_distances.col("aggMess").getItem("col1") < newGraph.vertices.col("distance"),
        new_distances.col("aggMess").getItem("col2").cast("array<string>")
      ).otherwise(newGraph.vertices.col("path"))

      val new_vertices = newGraph.vertices
        .join(new_distances, newGraph.vertices.col("id") === new_distances.col("id"), "left_outer")
        .drop(new_distances.col("id"))
        .withColumn("visited", new_visited_col)
        .withColumn("newDistance", new_distance_col)
        .withColumn("newPath", new_path_col)
        .drop("aggMess", "distance", "path")
        .withColumnRenamed("newDistance", "distance")
        .withColumnRenamed("newPath", "path")

      val cached_new_vertices = AM.getCachedDataFrame(new_vertices)
      newGraph = GraphFrame(cached_new_vertices, newGraph.edges)

      if (newGraph.vertices.filter($"id" === dest).first().getAs[Boolean]("visited")) {
        return newGraph.vertices.filter($"id" === dest)
          .withColumn("newPath", add_path_udf(col("path"), col("id")))
          .drop("visited", "path")
          .withColumnRenamed("newPath", "path")
      }
    }

    val emptyRDD = spark.sparkContext.parallelize(Seq(Row("0", Double.NaN, Double.NaN, null)))
    spark.createDataFrame(emptyRDD, graph.vertices.schema)
      .withColumn("path", array())
      .withColumn("distance", lit(0))
  }

  // ---------- Twitter graph ----------
  def create_twitter_graph(spark: SparkSession, nodesPath: String, edgesPath: String): GraphFrame = {
    val nodes = spark.read.option("header", "true").csv(nodesPath)
    val edges = spark.read.option("header", "true").csv(edgesPath)
    GraphFrame(nodes, edges)
  }

  def degreeCentrality(graph: GraphFrame): DataFrame = {
    val total_degree = graph.degrees
    val in_degree = graph.inDegrees.withColumnRenamed("id", "join_id")
    val out_degree = graph.outDegrees.withColumnRenamed("id", "join_id")
    val JoinExpression1 = total_degree.col("id") === in_degree.col("join_id")
    val JoinExpression2 = total_degree.col("id") === out_degree.col("join_id")
    val result = total_degree.join(in_degree, JoinExpression1, "left_outer")
      .drop("join_id")
      .join(out_degree, JoinExpression2, "left_outer")
      .drop("join_id")
      .na.fill(0)
      .sort("inDegree")
    result
  }

  def page_rank(spark: SparkSession, graph: GraphFrame): Unit = {
    import spark.implicits._
    val results = graph.pageRank.resetProbability(0.15).tol(0.01).run()
    results.vertices.sort($"pagerank".desc).show()
  }

  def PPR_twitter(spark: SparkSession, graph: GraphFrame): Unit = {
    import spark.implicits._
    val user = "Doug"
    val results = graph.pageRank.maxIter(20).resetProbability(0.15).sourceId(user).run()
    val already_follows = graph.edges.filter($"src" === user).select("dst")
    already_follows.createOrReplaceTempView("persons")
    results.vertices.where($"id" =!= user).createOrReplaceTempView("results")
    val res = spark.sql("""select * from results where id not in (select dst from persons)""")
    res.show()
  }

  // ---------- Dependency graph ----------
  def create_dependence_graph(spark: SparkSession, nodesPath: String, edgesPath: String): GraphFrame = {
    val nodes = spark.read.option("header", "true").csv(nodesPath)
    val edges = spark.read.option("header", "true").csv(edgesPath)
    GraphFrame(nodes, edges)
  }

  def triangle_count(spark: SparkSession, graph: GraphFrame): Unit = {
    import spark.implicits._
    val result = graph.triangleCount.run()
    result.sort($"count".desc).filter($"count" > 0).show()
  }

  def connected_components_DG(spark: SparkSession, graph: GraphFrame, checkpointDir: String): Unit = {
    spark.sparkContext.setCheckpointDir(checkpointDir)
    val result = graph.connectedComponents.run()
    result.sort("component").groupBy("component").agg(collect_list("id").alias("libraries")).show(false)
  }

  def SSC_DG(spark: SparkSession, graph: GraphFrame, maxIter: Int = 10, checkpointDir: String): Unit = {
    spark.sparkContext.setCheckpointDir(checkpointDir)
    val result = graph.stronglyConnectedComponents.maxIter(maxIter).run()
    result.sort("component").groupBy("component").agg(collect_list("id").alias("libraries")).show(false)
  }
}