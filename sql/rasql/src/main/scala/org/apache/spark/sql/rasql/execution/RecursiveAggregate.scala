package org.apache.spark.sql.rasql.execution

import java.util.Calendar
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.SQLContext
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.execution.{BinaryNode, SparkPlan}
import org.apache.spark.sql.rasql.{PreMapFunction, RaSQLContext}
import org.apache.spark.sql.rasql.datamodel.setrdd.SetRDD
import org.apache.spark.unsafe.types.UTF8String

import scala.reflect.ClassTag

/**
 * Recursive Aggregate, the core of the whole implementation.
 * Simply, first executes the left query which is the base query, and stores it as the recursive RDD.
 * Then applies the right query, which is the recursive one, that joins the base relation with the recursive RDD
 * Both left, and right, contain partial aggregation
 *
 * Then we find the new records by differentiate the old form the new, and adding the to the old
 * We repeat until we have no new records
 * Both new (delta) and old (all) are stored as SetRDD which applies the Pre-Map functions within.
 * @param name  name
 * @param left the base query
 * @param right the recursive query
 */
//case class RecursiveAggregate(name : String, left : SparkPlan, right : SparkPlan) extends BinaryNode {
case class RecursiveAggregate(
                                   name: String,
                                   left: SparkPlan,
                                   right: SparkPlan,
                                   historyRight: Option[SparkPlan] = None
                                 ) extends BinaryNode {

  override def output: Seq[Attribute] = right.output

  var all: SetRDD = _
  var delta: SetRDD = _
  var iteration: Int = 0

  // NEW! Stores all recursive results across iterations
  var history: RDD[InternalRow] = _
  //NEW
  @transient
  private var resolvedHistorySource: Option[SparkPlan] = None

  @transient
  final val rasqlContext: RaSQLContext = SQLContext.getActive().get.asInstanceOf[RaSQLContext]

  final lazy val premFunction: PreMapFunction = rasqlContext.preMapF

  def partitionNotEmpty[U: ClassTag](iter: Iterator[_]): Boolean = iter.nonEmpty


  /** - Applies the base query
   * - Sets the recursive RDD
   * - Start the recursion
   *
   * @return the results
   */
  def doExecute(): RDD[InternalRow] = {
    val rowRDD: RDD[InternalRow] = left.execute() //left.execute() is the base case

    /* DEBUGGING: retrieve the tuples in the query result */
    //        println("Return the result of the base relation")
    //        val allRowsArray: Array[InternalRow] = rowRDD.collect()
    //        allRowsArray.foreach(row => println("br tuple: ", row.toString()))
    //        println("Results of the base relation: ", left.asInstanceOf[SparkPlan].toString())
    ////        println("Left RDD Lineage: ", rowRDD.toDebugString)
    //        println("Base relation query schema: ", left.schema.treeString)

    all = SetRDD(rowRDD, premFunction).setName("all" + iteration)
    all.persist()
    delta = all

    history = rowRDD
    val items = all.collect()

    rasqlContext.setRecursiveRDD(rasqlContext.recursiveTable, rowRDD)
    doRecursion(items.length)
    println("Total row count: " + history.count())
    //return history instead of all
    //all
    history
  }


  /**
   * Iteratively do
   *      - Calculate the new records, using the recursive RDD
   *      - Differentiate to find the new records
   *      - Union them to the old ones
   *      - Update the recursive RDD
   *        Iteration stops when no new records were discovered
   *
   * @param items new items before the iteration
   */
  def doRecursion(items: Long): Unit = {
    var newItems = items
    while (newItems > 0) {
      val startMs = Calendar.getInstance().getTimeInMillis //time start
      iteration += 1
      println(s"##loopcnt## $iteration")

      //right.execute() is the recursive case; keeps rows produced by right.execute() for the current recursive iteration
      //RDD can contain duplicate rows
      val candidateRows: RDD[InternalRow] = right.execute().map(_.copy()).setName("candidateRows_" + iteration)
      candidateRows.persist()
      val candidateCount = candidateRows.count()

      //passes the premFunction into the SetRDD
      val delta_ = SetRDD(candidateRows, premFunction).setName("delta_" + iteration)
      delta_.persist()
      //val deltaCount = delta_.count()
      //println("delta_ count at iteration " + iteration + " = " + deltaCount)

      val historySourcePlan: SparkPlan = resolveHistorySource(candidateCount)

      //creates a new RDD containing only the valid rows
      val expandedHistoryRows: RDD[InternalRow] =
        historySourcePlan
          .execute()
          .map(_.copy())
          .filter {
            row => isCompleteHistoryRow(row, historySourcePlan.output.length)
            //for each row in the RDD: call isCompleteHistoryRow(row, countofcolumn), keep the row if the function returns true
          }.setName("expandedHistoryRows_" + iteration)
      expandedHistoryRows.persist()
      val expandedHistoryCount = expandedHistoryRows.count()
      println("expandedHistoryRows count at iteration " + iteration + " = " + expandedHistoryCount)


      // Add expanded rows to history
      val newHistory: RDD[InternalRow] = history.union(expandedHistoryRows.map(_.copy()))
      newHistory.setName("history_" + iteration)
      newHistory.persist()
      val newHistoryCount = newHistory.count()
      println("history count after iteration " + iteration + " = " + newHistoryCount)

      history = newHistory
      /////////*NEW CODE ABOVE********/////////


      //delta and delta_ return same result
      delta = all.diff(delta_).setName("delta" + iteration)
      newItems = delta.count() //keep for main loop condition
      //      println(s"delta count: ${delta.count()}")
      //      delta.take(20).foreach { row =>
      //        println(s"delta row: " + s"c=${row.getString(0)}, " + s"cf=${row.getString(1)}, " + s"YP=${row.getDouble(2)}, " +
      //          s"G0=${row.getDouble(3)}, " + s"gradient=${row.getDouble(4)}, " + s"p=${row.getDouble(5)}, " + s"j=${row.getDouble(6)}")
      //      }
      //      // all = all U delta;
      //      // all is same as delta except for terminating row, i.e for 20 itr, at 21 itr, all repeats its values from the previous itr i.e 20, while delta count = 0
      //      all = all.union(delta).setName("all" + iteration)
      //      all.cache()
      //      all.take(20).foreach { row =>
      //        println(s"all row: " + s"c=${row.getString(0)}, " + s"cf=${row.getString(1)}, " + s"YP=${row.getDouble(2)}, " +
      //          s"G0=${row.getDouble(3)}, " + s"gradient=${row.getDouble(4)}, " + s"p=${row.getDouble(5)}, " + s"j=${row.getDouble(6)}")
      //      }


      // delta_ becomes the new Recursive RDD for the next iteration
      //sample:
      //delta_ row: c="10", cf="11", YP=0.0115, G0=-1587.4074666, gradient=-3882.3747725086, p=64.71624620847668, j=1.0
      //delta_ row: c="01", cf="11", YP=0.006337000000000001, G0=-678.0660834, gradient=-1790.2700909343998, p=29.84783484890667, j=1.0
      rasqlContext.setRecursiveRDD(rasqlContext.recursiveTable, delta_) //delta_ is the one used
      val endMs = Calendar.getInstance().getTimeInMillis
      val executionTimeFormatted = (endMs - startMs)
      println(s"Recursive Iterations: $executionTimeFormatted")

      if (iteration >= 4 && newItems > 0)
        sparkContext.
          getPersistentRDDs.values
          .filter(rdd => rdd.name == "delta" + (iteration - 2) || rdd.name == "delta" + (iteration - 3) ||
            rdd.name == "all" + (iteration - 2) || rdd.name == "all" + (iteration - 3) ||
            rdd.name == "delta_" + (iteration - 2) || rdd.name == "delta_" + (iteration - 3) ||
            rdd.name == "candidateRows_" + (iteration - 2) || rdd.name == "candidateRows_" + (iteration - 3))
          .foreach(_.unpersist())
      logInfo("Aggregate Recursion iteration: " + iteration)
      logInfo("New Delta RDD size = " + newItems)
    }
  }

//METHODS
  //Filters out rows with null values
  //rejects rows like this -> 01  11  0.0115 null  null null null
  private def isCompleteHistoryRow(
                                    row: InternalRow,
                                    numberOfColumns: Int
                                  ): Boolean = {
    var i = 0
    while (i < numberOfColumns) {
      if (row.isNullAt(i)) {
        return false
      }
      i += 1
    }
    true
  }

  /**Returns the physical Spark plan that should be used to produce history rows
   * Finds the SparkPlan that:
   *      1.has the same output schema as right
   *      2. produces complete rows
   *      3. produces MORE rows than the collapsed right plan
   */
  private def resolveHistorySource(
                                    collapsedCount: Long
                                  ): SparkPlan = {
    resolvedHistorySource match {
      case Some(plan) => return plan
      case None =>
    }

    //checks if historyRight (that was explicitly provided) returns Spark plan that can be used to produce history rows
    historyRight.foreach {
      plan =>
      if (sameHistorySchema(plan)) {
        val testRows = plan.execute().map(_.copy()).persist()
        val completeCount = testRows.filter { row =>
          isCompleteHistoryRow(row, plan.output.length)
        }.count() //counts how many rows are complete

        testRows.unpersist(blocking = false) //cleanup - drop the cached rows but dont pause execution
        println(s"explicit historyRight complete rows = $completeCount")

        if (completeCount > collapsedCount) {
          resolvedHistorySource = Some(plan)
          return plan
        }
      }
    }

    //search downward, through right's SparkPlan tree to find a better SparkPlan candidate
    var currentLevel: Seq[SparkPlan] = right.children
    var depth = 1

    while (currentLevel.nonEmpty) {
      println(s"Searching history source in SparkPlan tree at depth $depth")

      val successful = currentLevel.flatMap {
        plan =>
          //check if matching correct output schema
          if (!sameHistorySchema(plan)) {
            println(s"SKIP this SparkPlan:- ${plan.nodeName}: " + s"schema=[" + plan.output.map(_.name).mkString(",") + "]")
            None
          }
          else {
            val rows = plan.execute().map(_.copy()).persist()
            val totalCount = rows.count()
            val completeCount =
              rows
                .filter { row =>
                  isCompleteHistoryRow(
                    row, plan.output.length
                  )
                }.count()
            rows.unpersist(blocking = false) //cleanup - drop the cached rows but dont pause execution
            println(s"CANDIDATE SparkPlan:- ${plan.nodeName}: " + s"total=$totalCount, " + s"complete=$completeCount")

            /* right has 2 collapsed rows in our case. * The correct history source must expand that into more complete rows
            * i.e. right = 2 collapsed rows; expected history = 6 rows and 6 > 2*/
            //desired should contain more complete rows than the collapsed
            if (completeCount > collapsedCount) {
              Some(
                (plan, completeCount) //return candidate plan and number of complete rows
              )
            } else {
              None
            }
          }
      }
      //Stop at the first depth containing an expanded, complete representation
      //Check whether at least one candidate at this depth passed, with the highest completeCount
      if (successful.nonEmpty) {
        val best = successful.maxBy {
          case (_, count) => count
        }
        val selected = best._1 //Extract the SparkPlan
        resolvedHistorySource = Some(selected)
        return selected
      }
      currentLevel = currentLevel.flatMap(_.children)
      depth += 1
    }

    throw new RuntimeException(
      "Could not find an expanded complete history relation. The expected history tuples are not materialized anywhere in this physical subtree.")
  }

  //Check that a candidate Spark plan returns the same column structure as right
  private def sameHistorySchema(plan: SparkPlan): Boolean = {
    val expected = right.output
    val actual = plan.output
    actual.length == expected.length &&
      actual.zip(expected).forall {
        case (a, e) => a.name.equalsIgnoreCase(e.name) && a.dataType == e.dataType
      }
  }
}