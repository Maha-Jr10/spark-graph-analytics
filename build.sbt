name := "spark-graphx-tp"
version := "1.0"
scalaVersion := "2.13.14"

val sparkVersion = "3.5.8"

libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-core" % sparkVersion,
  "org.apache.spark" %% "spark-sql" % sparkVersion,
  "org.apache.spark" %% "spark-graphx" % sparkVersion
)

unmanagedJars in Compile += file("lib/graphframes-0.8.3-spark3.4-s_2.13.jar")