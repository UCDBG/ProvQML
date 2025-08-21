package org.apache.spark.examples.sql.rasql


import java.util.Calendar
import java.io.File

import org.apache.log4j.{Level, LogManager, Logger}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.rasql.RaSQLContext
import org.apache.spark.{SparkConf, SparkContext}

object RaSQLExperiments extends Serializable {

    /**
     * Loads a csv file, using the first row as header and inferring each column’s type.
     */
    def loadDynamicCSVDF(
                          filePath: String,
                          numPartitions: Int,
                          rasqlContext: RaSQLContext,
                          delimiter: String = ",",
                          hasHeader: Boolean = true
                        ): DataFrame = {

        val df = rasqlContext.read
          .format("com.databricks.spark.csv")
          .option("header", "true")
          .option("inferSchema", "true")
          .option("delimiter", delimiter)
          .load(filePath)

        println(s"→ Loaded CSV table with ${df.columns.length} columns: ${df.columns.mkString(", ")}")
        df
    }

    // Create a File object and use the getName() method
    def getFileName(path: String): String = {
        // Get the full file name
        val fileName = new File(path).getName

        // TODO: Find the index of the last period
        val lastDotIndex = fileName.lastIndexOf('.')

        // Return the substring before the last dot if it exists.
        if (lastDotIndex > 0) {
            fileName.substring(0, lastDotIndex)
        } else {
            // If no dot is found, the file has no extension. Return the full name.
            fileName
        }
    }

    def main(args: Array[String]): Unit = {
        // --- logging setup ---
        Logger.getLogger("org").setLevel(Level.INFO)
        Logger.getLogger("akka").setLevel(Level.INFO)
        val log = LogManager.getRootLogger
        log.setLevel(Level.INFO)

        // --- parse input args ---
        type OptMap = Map[String,String]
        @scala.annotation.tailrec
        def nextOpt(map: OptMap, list: List[String]): OptMap = list match {
            case Nil => map
            case ("-g"|"--graph")   :: v :: tail => nextOpt(map + ("graph" -> v), tail)
            case ("-q"|"--query")   :: v :: tail => nextOpt(map + ("query" -> v), tail)
            case ("-p"|"--parts")   :: v :: tail => nextOpt(map + ("parts" -> v), tail)
            case ("-v"|"--vertex")  :: v :: tail => nextOpt(map + ("vertex"-> v), tail)
            case _ :: tail                     => nextOpt(map, tail)
        }
        val options    = nextOpt(Map(), args.toList)
        val graphPath  = options.getOrElse("graph", null)
        val partitions = options.getOrElse("parts", "12").toInt
        if (graphPath == null) {
            log.error("Usage: -g <path> -q <query> [-p <partitions>]")
            return
        }

        // --- build your recursive SQL query ---
        val vertex = options.getOrElse("vertex","1")
        var isSSSP = false
        val query  = options.get("query") match {
            case Some("SSSP") =>
                /***
                 * Single-Source Ghortest Path (SSSP):
                 *      Given a source vertex, find the shortest paths to all reachable vertices
                 *
                 *  Query:
                 *      WITH recursive path(Dst, mmin AS Cost) AS
                 *      | (SELECT 1, 0)
                 *      | UNION
                 *      | (SELECT edge.Dst, path.Cost + edge.Cost FROM path, edge WHERE path.Dst = edge.Src)
                 *      | SELECT Dst, Cost FROM path
                 */
                isSSSP = false  //change true to false JEN
                raw"""WITH recursive path(Dst, mmin AS Cost) AS (SELECT $vertex, 0) UNION (SELECT edge.Dst, path.Cost + edge.Cost FROM path, edge WHERE path.Dst = edge.Src) SELECT Dst, Cost FROM path"""

            case Some("REACH") =>
                /** REACH
                 *      Find all reachable vertices from given source. Typically implements a DFS
                 *
                 *  Query:
                 *       WITH recursive  $(Dst) AS
                 *       | (SELECT $vertex)
                 *       | UNION
                 *       | (SELECT edge.Dst FROM reach, edge WHERE reach.Dst = edge.Src)
                 *       | SELECT Dst FROM reach
                 **/
                raw"""WITH recursive reach(Dst) AS (SELECT $vertex) UNION ( SELECT edge.Dst FROM reach, edge WHERE reach.Dst = edge.Src) SELECT Dst FROM reach"""

            case Some("CC") =>
                /**
                 * Connected Components
                 *      Connected Components compromises all the induced sub-graph in which any two vertices are
                 *      connected to each other by paths. In our case, we consider the graphs to be directed.
                 *
                 * Query:
                 *      WITH recursive cc(Src, mmin AS CmpId) AS
                 *      | (SELECT Src, Src FROM edge)
                 *      | UNION
                 *      | (SELECT edge.Dst, cc.CmpId FROM cc, edge WHERE cc.Src = edge.Src)
                 *      | SELECT count(distinct cc.CmpId) FROM cc
                 */
                raw""" WITH recursive cc(Src, mmin AS CmpId) AS (SELECT Src, Src FROM edge) UNION (SELECT edge.Dst, cc.CmpId FROM cc, edge WHERE cc.Src = edge.Src) SELECT count(distinct cc.CmpId) FROM cc"""

            case Some(q) => q /** Read query from input */

            case _ =>
                log.error("No query specified.")
                return
        }

        // --- init Spark & RaSQL ---
        val sparkConf         = new SparkConf()
          .setAppName("RaSQL-Experiment")
          .set("spark.default.parallelism", partitions.toString)
          .set("spark.shuffle.sort.bypassMergeThreshold", partitions.toString)
          .set("spark.sql.shuffle.partitions", partitions.toString)
        val sc           = new SparkContext(sparkConf)
        val rasqlContext = new RaSQLContext(sc)
        val startMs      = Calendar.getInstance().getTimeInMillis

        // --- load with CSV reader ---
        val edgesDF = loadDynamicCSVDF(graphPath, partitions, rasqlContext, ",", true)
        val tableName = getFileName(graphPath)
        println("Table Name: ", tableName)

        edgesDF.registerTempTable(tableName)
        edgesDF.cache()

        // --- run SQL and inspect output ---
        val dfResults = rasqlContext.sql(query)
        println(s"→ Query returned ${dfResults.columns.length} columns: ${dfResults.columns.mkString(", ")}")
        dfResults.show(truncate = false)
        //add print: val df = sparsk.sql("SELECT name, age FROM people WHERE age > 30")
        //df.explain()

        val results = dfResults.collect()

        // Get the correct column headers in the same order as data
        val headers = dfResults.columns.mkString("\t")


        // Print the headers followed by the results
        log.info("Here are the results, here: \n")
        println("Query Result:")
        println(headers) // Print column headers
        println(results.map(row => row.toSeq.mkString("\t")).mkString("\n")) // Print each row as a tab-separated string

        log.info(s"Total rows: ${results.length}")
        val endMs = Calendar.getInstance().getTimeInMillis
        log.info(f"Background Time: ${(endMs - startMs) / 1000.0}%.2f s")


        println("Print execution plan (dfResults.explain):")
        // print the execution plan
        dfResults.explain(true)

        sc.stop()


    }
}
