# 📊 Spark Graph Analytics – GraphX & GraphFrames

[![Apache Spark](https://img.shields.io/badge/Spark-3.5.8-orange.svg)](https://spark.apache.org/)
[![Scala](https://img.shields.io/badge/Scala-2.12.15-red.svg)](https://www.scala-lang.org/)
[![GraphFrames](https://img.shields.io/badge/GraphFrames-0.10.0-blue.svg)](https://graphframes.github.io/)

A comprehensive implementation of **graph analytics with Apache Spark**, combining:

* 🔷 **GraphX** (RDD-based API)
* 🔶 **GraphFrames** (DataFrame-based API)

This project demonstrates classical graph algorithms and real-world analytical use cases.

---

## 📁 Project Structure

```bash
spark-graph-analytics/
├── build.sbt
├── src/main/scala/tp/sparkgraphx/
│   ├── Main.scala
│   ├── GraphXExamples.scala
│   ├── GraphFrameExamples.scala
│   ├── AirlinesAnalysis.scala
│   └── data/   # External datasets (CSV / TSV)
```

---

## 🚀 Getting Started

### 🧰 Prerequisites

* Java **8 or 11**
* **sbt**
* Datasets (provided or from course materials)

### ⚙️ Build & Run

```bash
git clone https://github.com/Maha-Jr10/spark-graph-analytics.git
cd spark-graph-analytics
sbt compile
sbt run
```

> The `Main.scala` file runs **all parts sequentially**.

---

## 📚 Part I – GraphX (RDD-based)

Implemented in `GraphXExamples.scala`.

### 👨‍👩‍👦 Simpsons Graph

* Models relationships between characters (family + friends)
* Demonstrates:

    * `mapVertices`, `mapEdges`
    * `aggregateMessages`
* Computes:

    * Number of children
    * Number of friends
    * Marital status

**Sample Output**

```text
(1,PersonExt(Homer,39,1,0,true))
(2,PersonExt(Marge,39,1,0,true))
(3,PersonExt(Bart,12,0,1,false))
(4,PersonExt(Milhouse,12,0,1,false))
```

---

### 🌐 Wikispeedia Graph

Graph of Wikipedia hyperlinks.

* 🔍 **Shortest Paths**
* ⭐ **PageRank**
* 🧩 **Connected Components**
* 🔁 **Strongly Connected Components (SCC)**

**Top PageRank Results**

```text
(United States, 151.7)
(France, 98.2)
(English language, 87.4)
```

---

## 📚 Part II – GraphFrames (DataFrame-based)

Implemented in `GraphFrameExamples.scala`.

### 👥 Social Network

* Degree centrality (in/out/total)
* Motif finding (reciprocal relationships)
* Stateful pattern queries
* Subgraph filtering

---

### 🚆 Transport Network

* **BFS** traversal
* **Shortest paths** (unweighted)
* **Custom Dijkstra (weighted)** using `aggregateMessages`

**Example**

```text
Distance: 67.0 km
Path: [Den Haag, Gouda, Utrecht]
```

---

### 🐦 Twitter Graph

* Degree centrality analysis
* **PageRank** & **Personalized PageRank (PPR)**
* Connection recommendation (Alice suggested for Doug)

---

### 📦 Dependency Graph

* 🔺 Triangle count (circular dependencies)
* 🔗 Connected components (clusters)
* 🔁 SCC (no cycles detected)

---

## 📚 Part III – Airlines Flight Analysis

Implemented in `AirlinesAnalysis.scala`.

📊 Dataset:

* 1,435 airports
* 616,529 flights (May 2018)

---

### ✈️ Key Analyses

#### 🏆 Popular Airports

* ATL (Atlanta) = busiest
* ORD (Chicago) = second

#### ⏱️ Delay Analysis

* Worst delays from ORD → CKB (~145 min avg)

#### 🔍 Motif Detection (SFO delays)

* Identifies cascading delays across flights
* Example: early arrival but heavily delayed departure

#### 🌐 Connectivity (SCC)

* SkyWest: largest strongly connected network
* Southwest: many flights but smaller connectivity

#### 🧠 Community Detection

* Label Propagation on Delta Airlines
* Distinguishes hubs vs regional airports

---

## 📊 Algorithms & Features

| Category      | Techniques                                   |
| ------------- | -------------------------------------------- |
| Shortest Path | BFS, unweighted, Dijkstra (custom)           |
| Centrality    | Degree, PageRank, Personalized PageRank      |
| Communities   | Connected components, SCC, label propagation |
| Graph Ops     | Subgraph, motif finding, aggregateMessages   |

---

## 🛠️ Build Configuration

```scala
name := "spark-graph-analytics"

scalaVersion := "2.12.15"
val sparkVersion = "3.5.8"

libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-core" % sparkVersion,
  "org.apache.spark" %% "spark-sql"  % sparkVersion,
  "org.graphframes"  % "graphframes" % "0.10.0-spark3.2"
)
```

---

## 👤 Author

**John Muhammed**
