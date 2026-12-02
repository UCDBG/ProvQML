package org.apache.spark.examples.sql.rasql

import java.util.Calendar
import java.io.{PrintWriter, File}
import java.nio.charset.StandardCharsets
import java.nio.file.{Paths, Files}
import java.time.LocalDateTime
import java.time.format.DateTimeFormatter

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.log4j.{Level, LogManager, Logger}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.rasql.RaSQLContext
import org.apache.spark.{SparkConf, SparkContext}

import org.apache.spark.sql.functions.col


object RaSQLExperiments extends Serializable {

    /**
     * Loads a csv file, using the first row as header and inferring each column’s type.
     * use -g for single file path
     * -g /file path/file_name1.csv
     *
     * use -t for multiple input file paths
     * -t file_name1=/file path/file_name1.csv -t file_name2 =/file path/file_name2.csv
     */
//    def loadDynamicCSVDF(
//                          filePath: String,
//                          numPartitions: Int,
//                          rasqlContext: RaSQLContext,
//                          delimiter: String = ",",
//                          hasHeader: Boolean = true
//                        ): DataFrame = {
//
//        val df = rasqlContext.read
//          .format("com.databricks.spark.csv")
//          .option("header", "true")
//          .option("inferSchema", "true")
//          .option("delimiter", delimiter)
//          .load(filePath)
//
//        println(s"→ Loaded CSV file with ${df.columns.length} columns: ${df.columns.mkString(", ")}")
//        df.repartition(numPartitions)
//        df
//    }

    def loadDynamicDF(
                       filePath: String,
                       numPartitions: Int,
                       rasqlContext: RaSQLContext,
                       delimiter: String = ",",
                       hasHeader: Boolean = true
                     ): DataFrame = {

        val p = filePath.trim.toLowerCase

        // Heuristic: treat as Parquet if path ends with ".parquet" OR points to a parquet directory name
        val isParquet =
              p.endsWith(".parquet") ||
              p.contains("/parquet") || p.endsWith("/parquet") ||
              p.endsWith("_parquet") || p.contains("_parquet/")

        val df =
            if (isParquet) {
                rasqlContext.read.parquet(filePath)
            } else {
                rasqlContext.read
                  .format("com.databricks.spark.csv")
                  .option("header", hasHeader.toString)
                  .option("inferSchema", "true")
                  .option("delimiter", delimiter)
                  .load(filePath)
            }

        println(s"→ Loaded ${if (isParquet) "Parquet" else "CSV"} with ${df.columns.length} columns: ${df.columns.mkString(", ")}")
//        df.show()

        // Control parallelism
        val repartDf = df.repartition(numPartitions)
        repartDf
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
        Logger.getLogger("org").setLevel(Level.ERROR)
        Logger.getLogger("akka").setLevel(Level.ERROR)
        val log = LogManager.getRootLogger
        log.setLevel(Level.ERROR)

        // --- parse input args ---
        type OptMap = Map[String, List[String]]
        @scala.annotation.tailrec
        def nextOpt(map: OptMap, list: List[String]): OptMap = list match {
            case Nil => map
            case ("-g" | "--graph")  :: v :: tail => nextOpt(map + ("graph"  -> (map.getOrElse("graph",  Nil) :+ v)), tail)
            case ("-q" | "--query")  :: v :: tail => nextOpt(map + ("query"  -> (map.getOrElse("query",  Nil) :+ v)), tail)
            case ("-p" | "--parts")  :: v :: tail => nextOpt(map + ("parts"  -> (map.getOrElse("parts",  Nil) :+ v)), tail)
            case ("-v" | "--vertex") :: v :: tail => nextOpt(map + ("vertex" -> (map.getOrElse("vertex", Nil) :+ v)), tail)
            case ("-t" | "--table")  :: v :: tail => //multiple input file
                nextOpt(map + ("table"  -> (map.getOrElse("table",  Nil) :+ v)), tail)
            case ("-m" | "--model")  :: v :: tail => nextOpt(map + ("model"  -> (map.getOrElse("model",  Nil) :+ v)), tail)
            case "--json-output" :: v :: tail => nextOpt(map + ("json-output" -> List(v)), tail)
            case _ :: tail => nextOpt(map, tail)
        }
        val options     = nextOpt(Map(), args.toList)
        def first(key: String, default: String = null): String =
            options.getOrElse(key, Nil).headOption.getOrElse(default)

        val partitions  = first("parts", "12").toInt
        val vertex      = first("vertex", "1")
        val queryOpt    = first("query", null)
        val jsonOutput  = Option(first("json-output")).map(path => Paths.get(path))
        require(queryOpt != null, "No query specified. Use -q <query> or -q SSSP|REACH|CC")


        // --- build your recursive SQL query ---
        //val vertex = options.getOrElse("vertex","1")
        var isSSSP = false
        val query: String = queryOpt match {
            case "SSSP" =>
                /*Single-Source Ghortest Path (SSSP):
                 *      Given a source vertex, find the shortest paths to all reachable vertices
                 *  Query: WITH recursive path(Dst, mmin AS Cost) AS
                 *      | (SELECT 1, 0)  UNION
                 *      | (SELECT edge.Dst, path.Cost + edge.Cost FROM path, edge WHERE path.Dst = edge.Src)
                 *      | SELECT Dst, Cost FROM path  */
                isSSSP = false  //change true to false JEN
                raw"""WITH recursive path(Dst, mmin AS Cost) AS (SELECT $vertex, 0) UNION (SELECT edge.Dst, path.Cost + edge.Cost FROM path, edge WHERE path.Dst = edge.Src) SELECT Dst, Cost FROM path"""

            case "REACH" =>
                /** REACH - Find all reachable vertices from given source. Typically implements a DFS
                 *  Query: WITH recursive  $(Dst) AS
                 *       | (SELECT $vertex) UNION
                 *       | (SELECT edge.Dst FROM reach, edge WHERE reach.Dst = edge.Src)
                 *       | SELECT Dst FROM reach  **/
                raw"""WITH recursive reach(Dst) AS (SELECT $vertex) UNION ( SELECT edge.Dst FROM reach, edge WHERE reach.Dst = edge.Src) SELECT Dst FROM reach"""

            case "CC" =>
                /**Connected Components
                 *      Connected Components compromises all the induced sub-graph in which any two vertices are
                 *      connected to each other by paths. In our case, we consider the graphs to be directed.
                 * Query: WITH recursive cc(Src, mmin AS CmpId) AS
                 *      | (SELECT Src, Src FROM edge) UNION
                 *      | (SELECT edge.Dst, cc.CmpId FROM cc, edge WHERE cc.Src = edge.Src)
                 *      | SELECT count(distinct cc.CmpId) FROM cc */
                raw""" WITH recursive cc(Src, mmin AS CmpId) AS (SELECT Src, Src FROM edge) UNION (SELECT edge.Dst, cc.CmpId FROM cc, edge WHERE cc.Src = edge.Src) SELECT count(distinct cc.CmpId) FROM cc"""

            case other => other
            case _ =>
                log.error("No query specified.")
                return
        }

        // --- init Spark & RaSQL ---
        val sparkConf = new SparkConf()
          .setAppName("RaSQL-Experiment")
          .set("spark.default.parallelism", partitions.toString)
          .set("spark.shuffle.sort.bypassMergeThreshold", partitions.toString)
          .set("spark.sql.shuffle.partitions", partitions.toString)
        val sc = new SparkContext(sparkConf)
        val rasqlContext = new RaSQLContext(sc)


        // Parse -t multiple relation paths if any
        val graphPaths: Seq[(String, String)] = options.getOrElse("table", Nil).map { nv =>
            val i = nv.indexOf("=") //finds the position of the first
            require(i > 0 && i < nv.length - 1, s"Invalid -t entry: '$nv' (expected name=path)") //validates
            val name = nv.substring(0, i)  //everything before = is the relation name
            val path = nv.substring(i + 1) //everything after  = is the path
            require(name.matches("[A-Za-z_][A-Za-z0-9_]*"), s"Invalid table name '$name'")
            name -> path
        }

        // Fallback to -g (single table 'edge') if no -t provided
        val graphPath: String = first("graph", null)
        if (graphPaths.isEmpty && graphPath == null) {
            System.err.println("Usage: -g <path>  OR  one or more -t name=path  plus  -q <query>  [-p <partitions>] [-v <vertex>]")
            System.exit(1)
        }

        // --- load CSV(s) ---
        // If user supplies -t name=path, register each as its own table (name)
        // Multiple named tables: each -t is one table
        if (graphPaths.nonEmpty) {
            graphPaths.foreach { case (name, path) =>
//                val df = loadDynamicCSVDF(path, partitions, rasqlContext, ",", hasHeader = true)
                val df = loadDynamicDF(path, partitions, rasqlContext, ",", hasHeader = true)
//                df.show()

                // Force materialization so source scan happens ONCE here (not inside recursion)
                println("input data: " + name)
                if(name.contains("trainv")) {
                  val trainv = df.repartition(col("I"), col("CF")).cache()
                  trainv.registerTempTable(name)
                } else {
                  df.registerTempTable(name)
                  df.cache()
                }
                println(s"Registered table '$name' from $path with columns: ${df.columns.mkString(", ")}")

                val ct = rasqlContext.table(name).cache()
                val meterialize = ct.count()
                println(s"Cached '$name' with $meterialize rows")
            }
        } else {
            // Single -g path and dynamic table naming, not 'edge'
            require(graphPath != null && graphPath.trim.nonEmpty, "Empty -g path")
            val tableName = getFileName(graphPath)
//            val tableDF = loadDynamicCSVDF(graphPath, partitions, rasqlContext, ",", hasHeader = true)
            val tableDF = loadDynamicDF(graphPath, partitions, rasqlContext, ",", hasHeader = true)
//            tableDF.show()
            tableDF.registerTempTable(tableName)
            tableDF.cache()
            println(s"Registered table '$tableName' from $graphPath with columns: ${tableDF.columns.mkString(", ")}")
        }

      // Get the table name(s)
        var inputFileNameForQueryResult = if (graphPaths.nonEmpty) {
//            graphPaths.head._1 // Use initial table name
            getFileName(graphPaths.head._2)
        } else {
            getFileName(graphPath)
        }

        // Add the model to the result file name
        val model: String = first("model", null)
        inputFileNameForQueryResult = s"${inputFileNameForQueryResult}_${model}"

        // Initialize variables
        val executionTimes = scala.collection.mutable.ArrayBuffer[String]()
        val timestamp = LocalDateTime.now.format(DateTimeFormatter.ofPattern("yyyyMMdd_HHmmss"))
        val fileName = s"${inputFileNameForQueryResult}_query_results_$timestamp.txt" //file name saved with timestamp & input filename
        val rowCounts = scala.collection.mutable.ArrayBuffer[String]()

        // If `--warmup` passed in spark-submit args
        if (args.contains("--warmup")) {
            println("Running warm-up stage...")
            rasqlContext.range(0, 10000).count()  // dummy action to warm executors
        }

        //run experiment for 3 times
        val repeatCount = 1
        for (repeat <- 1 to repeatCount ) {
            if (repeat == 1) {
                println(s"=== Run $repeat ===")
            } else if (repeat == 2) {
                println(s"=== Run $repeat ===")
            } else {
                println(s"=== Run $repeat ===")
            }

            // --- run SQL and inspect output ---
            val dfResults = rasqlContext.sql(query)
            println(s"→ Query returned ${dfResults.columns.length} columns: ${dfResults.columns.mkString(", ")}")

            val startMs = Calendar.getInstance().getTimeInMillis //time start
            val columns = dfResults.columns
            val keys = columns.indices.map(index => s"column_$index")
            val jsonRows = jsonOutput.map(_ => dfResults.toDF(keys: _*).toJSON.collect())
            val rowCount = jsonRows.map(_.length).getOrElse(dfResults.collect().length)
            val endMs = Calendar.getInstance().getTimeInMillis       //time ends

            jsonOutput.zip(jsonRows).foreach { case (path, rows) =>
                val mapper = new ObjectMapper()
                val writer = mapper.getFactory.createGenerator(
                    Files.newBufferedWriter(path, StandardCharsets.UTF_8))
                try {
                    writer.writeStartObject()
                    writer.writeArrayFieldStart("columns")
                    columns.foreach(writer.writeString)
                    writer.writeEndArray()
                    writer.writeArrayFieldStart("rows")
                    rows.foreach { row =>
                        val values = mapper.readTree(row)
                        writer.writeStartArray()
                        keys.foreach(key => writer.writeTree(values.path(key)))
                        writer.writeEndArray()
                    }
                    writer.writeEndArray()
                    writer.writeEndObject()
                } finally {
                    writer.close()
                }
            }

            log.info("Query executed successfully: \n")

//            val headers = dfResults.columns.mkString("\t")
//            println(headers) // Print column headers
//            println(results.map(row => row.toSeq.mkString("\t")).mkString("\n")) // Print each row as a tab-separated string
            rowCounts += s"Iteration $repeat: $rowCount rows"
            log.info(s"Total rows: $rowCount")


            val executionTime = f"${(endMs - startMs) / 1000.0}%.2f"
            val executionTimeFormatted = f"Run $repeat execution time: ${(endMs - startMs) / 1000.0}%.2f s"
            log.info(executionTimeFormatted)
            executionTimes += s"Run $repeat: $executionTime seconds"
//             println("Print execution plan (dfResults.explain):")
//            dfResults.explain(true) //execution plan

            // Clear everything before timed runs
            println("Cleaning cache before next iteration...")
            rasqlContext.clearCache()
            System.gc()  //  garbage collection
            Thread.sleep(2000) //delay between iterations
            println("Cache cleared.")
        }


        //absolute path to output directory
        val outputDir = Paths.get("../mlsqlprov-results")
        //val outputDir = Paths.get("/Users/username/Documents/mlsqlprov-QueryResults")

        // Ensure directory exists
        Files.createDirectories(outputDir)

        // Build full file path
        val resultFilePath = outputDir.resolve(fileName).toString

        // Save all execution times to a single file
        val outputContent = s"""Query Execution Results:
        for ${inputFileNameForQueryResult}_query_results_$timestamp.txt
        Total repetition: $repeatCount
        Row Counts: ${rowCounts.mkString("\n")}

        Total Execution Time:
        ${executionTimes.mkString("\n")}
        Average execution time: ${f"${executionTimes.map(_.split(": ")(1).split(" ")(0).toDouble).sum / repeatCount}%.2f"} seconds
        """

        val pw = new PrintWriter(new File(resultFilePath))
        pw.write(outputContent)
        pw.close()

        println(s"All results saved to: $resultFilePath")
        println(outputContent)

        sc.stop()
    }
}
