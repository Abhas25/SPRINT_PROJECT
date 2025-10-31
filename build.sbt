name := "APSRTC_ETL"

version := "0.1"

scalaVersion := "2.12.18" // or match your Spark version

libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-core" % "3.4.1",
  "org.apache.spark" %% "spark-sql" % "3.4.1",
  "org.postgresql" % "postgresql" % "42.6.0"
)