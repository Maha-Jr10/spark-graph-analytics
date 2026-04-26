package tp.sparkgraphx

import org.apache.spark.sql.SparkSession
import org.graphframes.GraphFrame

object Main {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("TP Spark GraphX - Complete")
      .master("local[*]")
      .config("spark.sql.warehouse.dir", "spark-warehouse")
      .config("spark.executor.heartbeatInterval", "60s")      // increase heartbeat interval
      .config("spark.network.timeout", "600s")                // increase overall timeout
      .config("spark.sql.broadcastTimeout", "1200")           // for large joins
      .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.shuffle.partitions", "4")
    val checkpointDir = "checkpoint"
    spark.sparkContext.setCheckpointDir(checkpointDir)

    try {
      // ========== Part 1: GraphX ==========
      println("\n=== Part 1: GraphX (Simpsons) ===")
      val sc = spark.sparkContext
      val graph = GraphXExamples.create_Graph(sc)
      println(s"Edges: ${graph.edges.count()}, Vertices: ${graph.vertices.count()}")

      val edgeTransformed = GraphXExamples.transform_Edges(graph)
      val vertexTransformed = GraphXExamples.transform_Vertices(edgeTransformed)
      val updates = GraphXExamples.update_Graph(vertexTransformed)
      val finalGraph = GraphXExamples.join_Graph(vertexTransformed, updates)
      finalGraph.vertices.collect().foreach(println)

      val parents = GraphXExamples.select_subgraph(finalGraph)
      println("Parents (children > 0):")
      parents.vertices.collect().foreach(println)

      println("\n=== : Wikipedia graph algorithms ===")
      val wikiGraph = GraphXExamples.atelier_graphX_creation(sc,
        "src/main/resources/data/articles.tsv",
        "src/main/resources/data/links.tsv")
      GraphXExamples.atelier_graphX_shortpath(sc, wikiGraph)
      GraphXExamples.atelier_graphX_pageRank(sc, wikiGraph)
      GraphXExamples.atelier_graphX_CC(sc, wikiGraph)
      GraphXExamples.atelier_graphX_SCC(sc, wikiGraph)

      // ========== Part 2: GraphFrames ==========
      println("\n=== Part 2: Friends graph ===")
      val friends = GraphFrameExamples.create_grapheFrame(spark)
      GraphFrameExamples.basic_queries(friends)
      GraphFrameExamples.find_motif(friends)
      GraphFrameExamples.stateful_queries(friends)
      GraphFrameExamples.sub_graph(friends)
      GraphFrameExamples.Complex_triplet_filters(friends)

      println("\n=== Part 2: Transport graph ===")
      val transport = GraphFrameExamples.create_transport_graph(spark,
        "src/main/resources/data/transport-nodes.csv",
        "src/main/resources/data/transport-relationships.csv")
      GraphFrameExamples.BFS_Application(spark, transport)
      GraphFrameExamples.shortest_path_graph_Transport(transport, "Amsterdam").show(false)
      val weighted = GraphFrameExamples.Weighted_shortestPath(spark, transport, "Den Haag", "Utrecht")
      weighted.show(false)

      println("\n=== Part 2: Twitter graph ===")
      val twitter = GraphFrameExamples.create_twitter_graph(spark,
        "src/main/resources/data/social-nodes.csv",
        "src/main/resources/data/social-relationships.csv")
      val degCent = GraphFrameExamples.degreeCentrality(twitter)
      degCent.show()
      GraphFrameExamples.page_rank(spark, twitter)
      GraphFrameExamples.PPR_twitter(spark, twitter)

      println("\n=== Part 2: Dependency graph ===")
      val deps = GraphFrameExamples.create_dependence_graph(spark,
        "src/main/resources/data/sw-nodes.csv",
        "src/main/resources/data/sw-relationships.csv")
      GraphFrameExamples.triangle_count(spark, deps)
      GraphFrameExamples.connected_components_DG(spark, deps, checkpointDir)
      GraphFrameExamples.SSC_DG(spark, deps, 10, checkpointDir)

      // ========== Part 3: Airlines analysis ==========
      println("\n=== Part 3: Airlines analysis ===")
      val airlinesGraph = AirlinesAnalysis.create_Airlines_Graphes(spark,
        "src/main/resources/data/airports.csv",
        "src/main/resources/data/relationships.csv")
      println(s"Airports: ${airlinesGraph.vertices.count()}, Flights: ${airlinesGraph.edges.count()}")
      AirlinesAnalysis.popular_departing_airports(spark, airlinesGraph)
      AirlinesAnalysis.delay_from_ORD(spark, airlinesGraph)
      AirlinesAnalysis.delay_details_ORD_CKB(spark, airlinesGraph)
      AirlinesAnalysis.bad_day_SFO(spark, airlinesGraph)

      val airlinesRef = AirlinesAnalysis.airlines_reference_DF(spark, "src/main/resources/data/airlines.csv")
      val interconnected = AirlinesAnalysis.interconnected_airlines(spark, airlinesGraph)
      interconnected.show(false)

      AirlinesAnalysis.find_scc(spark, airlinesGraph, interconnected, checkpointDir)

      val communities = AirlinesAnalysis.airports_community(spark, airlinesGraph, checkpointDir)
      AirlinesAnalysis.airports_clusters_detail(spark, airlinesGraph, communities, checkpointDir)

      println("\nAll components executed successfully.")
    } finally {
      spark.stop()
    }
  }
}