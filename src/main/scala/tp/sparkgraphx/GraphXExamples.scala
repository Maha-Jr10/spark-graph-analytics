package tp.sparkgraphx

import org.apache.spark.SparkContext
import org.apache.spark.graphx._
import org.apache.spark.graphx.lib.ShortestPaths
import org.apache.spark.rdd.RDD

case class Person(name: String, age: Int)
case class Relationship(relation: String)
case class PersonExt(name: String, age: Int, children: Int = 0, friends: Int = 0, married: Boolean = false)

object GraphXExamples {

  def create_Graph(sc: SparkContext): Graph[Person, String] = {
    val vertices: RDD[(VertexId, Person)] = sc.parallelize(Array(
      (1L, Person("Homer", 39)),
      (2L, Person("Marge", 39)),
      (3L, Person("Bart", 12)),
      (4L, Person("Milhouse", 12))
    ))
    val edges: RDD[Edge[String]] = sc.parallelize(Array(
      Edge(4L, 3L, "friend"),
      Edge(3L, 1L, "father"),
      Edge(3L, 2L, "mother"),
      Edge(1L, 2L, "marriedTo")
    ))
    Graph(vertices, edges)
  }

  def transform_Edges(graph: Graph[Person, String]): Graph[Person, Relationship] = {
    graph.mapEdges(e => Relationship(e.attr))
  }

  def transform_Vertices(graph: Graph[Person, Relationship]): Graph[PersonExt, Relationship] = {
    graph.mapVertices((_, person) => PersonExt(person.name, person.age))
  }

  def update_Graph(graph: Graph[PersonExt, Relationship]): VertexRDD[(Int, Int, Boolean)] = {
    graph.aggregateMessages[(Int, Int, Boolean)](
      ctx => {
        if (ctx.attr.relation == "marriedTo") {
          ctx.sendToSrc((0, 0, true))
          ctx.sendToDst((0, 0, true))
        } else if (ctx.attr.relation == "mother" || ctx.attr.relation == "father") {
          ctx.sendToDst((1, 0, false))
        } else if (ctx.attr.relation == "friend") {
          ctx.sendToDst((0, 1, false))
          ctx.sendToSrc((0, 1, false))
        }
      },
      (msg1, msg2) =>
        (msg1._1 + msg2._1, msg1._2 + msg2._2, msg1._3 || msg2._3)
    )
  }

  def join_Graph(graph: Graph[PersonExt, Relationship], updatedV: VertexRDD[(Int, Int, Boolean)]): Graph[PersonExt, Relationship] = {
    graph.outerJoinVertices(updatedV) {
      (_, origPerson, optMsg) => optMsg match {
        case Some(msg) => PersonExt(origPerson.name, origPerson.age, msg._1, msg._2, msg._3)
        case None => origPerson
      }
    }
  }

  def select_subgraph(graph: Graph[PersonExt, Relationship]): Graph[PersonExt, Relationship] = {
    graph.subgraph(vpred = (_, person) => person.children > 0)
  }

  // --- Wiki Helper to load articles once ---
  def load_Articles(sc: SparkContext, path: String): RDD[(VertexId, String)] = {
    sc.textFile(path)
      .filter(line => line.trim.nonEmpty && !line.startsWith("#"))
      .zipWithIndex()
      .map { case (name, id) => (id, name) } // Map to (Long, String) for easier joining
      .cache()
  }

  def atelier_graphX_creation(sc: SparkContext, articlesPath: String, linksPath: String): Graph[Int, Int] = {
    val articles = sc.textFile(articlesPath)
      .filter(line => line.trim.nonEmpty && !line.startsWith("#"))
      .zipWithIndex()
      .cache()

    val links = sc.textFile(linksPath)
      .filter(line => line.trim.nonEmpty && !line.startsWith("#"))

    val linkIndexes = links.map { line =>
      val spl = line.split("\t")
      (spl(0), spl(1))
    }.join(articles).map(_._2).join(articles).map(_._2)

    val wikigraph = Graph.fromEdgeTuples(linkIndexes, 0)
    println(s"Wiki vertices: ${wikigraph.vertices.count()}")
    wikigraph
  }

  def atelier_graphX_shortpath(sc: SparkContext, graph: Graph[Int, Int]): Unit = {
    val articles = load_Articles(sc, "src/main/resources/data/articles.tsv")

    // Example lookup
    articles.filter { case (_, name) => name == "Rainbow" || name == "14th_century" }.collect().foreach(println)

    val shortest = ShortestPaths.run(graph, Seq(10))
    shortest.vertices.filter(_._1 == 3425).collect().foreach(println)
  }

  def atelier_graphX_pageRank(sc: SparkContext, graph: Graph[Int, Int]): Unit = {
    val articles = load_Articles(sc, "src/main/resources/data/articles.tsv")
    val page_ranked = graph.pageRank(0.001)

    val top10_pages = page_ranked.vertices.top(10)(Ordering.by(_._2))

    val top10_rdd = sc.parallelize(top10_pages)
    val result = top10_rdd.join(articles)
      .map { case (id, (rank, name)) => (name, rank) }
      .collect()
      .sortWith(_._2 > _._2)

    result.foreach(println)
  }

  def atelier_graphX_CC(sc: SparkContext, graph: Graph[Int, Int]): Unit = {
    val articles = load_Articles(sc, "src/main/resources/data/articles.tsv")
    val pagesCC = graph.connectedComponents()

    val result = pagesCC.vertices.map { case (id, ccId) => (ccId, id) }

    result.distinct().join(articles).collect().foreach(println)
    result.countByKey().foreach(println)
  }

  def atelier_graphX_SCC(sc: SparkContext, graph: Graph[Int, Int]): Unit = {
    val articles = load_Articles(sc, "src/main/resources/data/articles.tsv")
    val pagesSCC = graph.stronglyConnectedComponents(100)

    val SCC_count = pagesSCC.vertices.map(_._2).distinct().count()
    println(s"Number of SCCs: $SCC_count")

    val largest = pagesSCC.vertices.map { case (id, sccId) => (sccId, id) }
      .countByKey().filter(_._2 > 1).toList.sortWith((x, y) => x._2 > y._2)

    largest.foreach(println)

    // FIXED: Corrected the join logic from image_0b7bff.png
    pagesSCC.vertices
      .filter { case (_, sccId) => sccId == 2488L }
      .join(articles)
      .collect()
      .foreach(println)
  }
}