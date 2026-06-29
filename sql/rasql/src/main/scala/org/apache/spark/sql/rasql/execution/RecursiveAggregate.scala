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

import scala.reflect.ClassTag

/**
 * Recursive Aggregate, the core of the whole implementation.
 *
 * Simply, first executes the left query which is the base query, and stores it as the recursive RDD.
 * Then applies the right query, which is the recursive one, that joins the base relation with the recursive RDD
 * Both left, and right, contain partial aggregation
 *
 * Then we find the new records by differentiate the old form the new, and adding the to the old
 * We repeat until we have no new records
 *
 * Both new (delta) and old (all) are stored as SetRDD which applies the Pre-Map functions within.
 *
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

    // NEW! Stores all accepted recursive results across iterations
    var history: RDD[InternalRow] = _

    @transient
    final val rasqlContext: RaSQLContext = SQLContext.getActive().get.asInstanceOf[RaSQLContext]

    final lazy val premFunction: PreMapFunction= rasqlContext.preMapF

    def partitionNotEmpty[U: ClassTag](iter: Iterator[_]): Boolean = iter.nonEmpty

    /**
     * - Applies the base query
     * - Sets the recursive RDD
     * - Start the recursion
     * @return the results
     */
    def doExecute(): RDD[InternalRow] = {

        val rowRDD: RDD[InternalRow] = left.execute()

        /* DEBUGGING: retrieve the tuples in the query result */
//        println("Return the result of the base relation")
//        val allRowsArray: Array[InternalRow] = rowRDD.collect()
//        allRowsArray.foreach(row => println("br tuple: ", row.toString()))
//        println("Results of the base relation: ", left.asInstanceOf[SparkPlan].toString())
////        println("Left RDD Lineage: ", rowRDD.toDebugString)
//        println("Base relation query schema: ", left.schema.treeString)

        //commenting out all, not useful for now
        all = SetRDD(rowRDD, premFunction).setName("all"+iteration)
        //all.cache()
        all.persist()
        delta = all

        history = rowRDD
        val items = all.collect()

        /* DEBUGGING: retrieve the tuples in the query result */
//        val allRowsArray2: Array[InternalRow] = items
//            allRowsArray2.foreach(row => println("Tuples in the base relation RDD: ", row.toString()))

        rasqlContext.setRecursiveRDD(rasqlContext.recursiveTable, rowRDD)
        doRecursion(items.length)
        println("Total row count: " + history.count())
        //return history instead of all
        //all
        history
    }


    /**
     *  Iteratively do
     *      - Calculate the new records, using the recursive RDD
     *      - Differentiate to find the new records
     *      - Union them to the old ones
     *      - Update the recursive RDD
     * Iteration stops when no new records were discovered
     * All RDDs are stored as SetRDDs
     *
     * @param items new items before the iteration
     */
    def doRecursion(items: Long): Unit = {
        var newItems = items
        while(newItems > 0){
            val startMs = Calendar.getInstance().getTimeInMillis //time start
            iteration += 1
            println(s"##loopcnt## $iteration")

            /* DEBUGGING: retrieve the tuples in the query result */
//            println("Return the result of the recursive relation")
//            val rrowRDD: RDD[InternalRow] = right.execute()
//            val allRowsArray2: Array[InternalRow] = rrowRDD.collect()
//            allRowsArray2.foreach(row => println("rr tuple: ", row.toString()))
//            println("Results of the recursive relation: ", right.asInstanceOf[SparkPlan].toString())
//            println("Recursive relation query schema: ", right.schema.treeString)

            // NEW - Execute recursive query once as raw rows
//            val candidateRows = right.execute().setName("candidateRows_" + iteration)
//            println("candidate rows: ", candidateRows)
//            candidateRows.cache()
//            val candidateCount = candidateRows.count()
//            println(s"##candidateRows## iteration=$iteration count=$candidateCount")
//            candidateRows.take(20).foreach { row =>
//                println(
//                    s"##candidateRows## iteration=$iteration row=" +
//                      s"c=${row.getString(0)}, " +
//                      s"cf=${row.getString(1)}, " +
//                      s"p=${row.getDouble(2)}, " +
//                      s"j=${row.getDouble(3)}"
//                ) }
//
//            history = history.union(candidateRows)
//            history.cache()
//            val rawCandidateRows =
//                if (historyRight != null) {
//                    historyRight.execute().setName("rawCandidateRows_" + iteration)
//                } else {
//                    right.execute().setName("rawCandidateRows_" + iteration)
//                }
//            rawCandidateRows.cache()
//            println(s"##rawCandidateRows## iteration=$iteration count=${rawCandidateRows.count()}")
//            rawCandidateRows.take(20).foreach { row =>
//                println(
//                    s"##rawCandidateRows## iteration=$iteration row=" + ","
//                )}
//            val candidateRows = right.execute().setName("candidateRows_" + iteration)
//            candidateRows.cache()
//            println(s"##candidateRows## iteration=$iteration count=${candidateRows.count()}")
//            candidateRows.take(20).foreach { row =>
//                println(
//                    s"##candidateRows## iteration=$iteration row=" + ","
//                )}
//            val rawCandidateRows =
//                historyRight match {
//                    case Some(plan) =>
//                        plan.execute().setName("rawCandidateRows_" + iteration)
//                    case None =>
//                        right.execute().setName("rawCandidateRows_" + iteration)
//                }
//            rawCandidateRows.cache()

            //copy the rows before caching it
            val rawCandidateRows =
                historyRight match {
                    case Some(plan) =>
                        plan.execute().map(_.copy()).setName("rawCandidateRows_ some plan" + iteration)
                    case None =>
                        right.execute().map(_.copy()).setName("rawCandidateRows_right execute " + iteration)
                }
//            rawCandidateRows.cache()
            rawCandidateRows.persist()
            val rawCnt = rawCandidateRows.count()
            println(s"##rawCandidateRows materialized## iteration=$iteration count=$rawCnt")

            println("## HISTORY RIGHT PLAN ##")
            historyRight.foreach { p =>
                println(p.treeString)
            }

//            val rawCount = rawCandidateRows.count()
//            println(s"##rawCandidateRows## iteration=$iteration count=$rawCount")
            rawCandidateRows.take(20).foreach { row =>
                println(
                    s"##rawCandidateRows## iteration=$iteration row=" +
                      s"c=${row.getString(0)}, "        + s"cf=${row.getString(1)}, " +
                      s"YP=${row.getDouble(2)}, "       + s"G0=${row.getDouble(3)}, " +
                      s"gradient=${row.getDouble(4)}, " + s"p=${row.getDouble(5)}, " +
                      s"j=${row.getDouble(6)}"
                )}

//            val candidateRows = right.execute().setName("candidateRows_" + iteration)
//            candidateRows.cache()
//            println(s"##candidateRows## iteration=$iteration count=${candidateRows.count()}")

            val candidateRows = right.execute().map(_.copy()).setName("candidateRows_" + iteration)
//            candidateRows.cache()
            candidateRows.persist()
            println(s"##candidateRows## iteration=$iteration count=${candidateRows.count()}")

            // Save raw rows to history.
            // These are the rows before partial aggregation collapses YP/G0
//            history = history.union(rawCandidateRows)
//            history.cache()
            history = history.union(rawCandidateRows).setName("history_" + iteration)
            history.persist()

            ///////////changed above/////////////

            // calculate the new items
            val delta_ = SetRDD(candidateRows, premFunction).setName("delta_"+iteration)
            //val delta_ = SetRDD(right.execute(), premFunction).setName("delta_"+iteration)
            delta_.persist()

            /* DEBUGGING: retrieve the tuples in the query result */
//            println("Return the result of the recursive relation RDD")
//            val allRowsArray: Array[InternalRow] = delta_.collect()
//            allRowsArray.foreach(row => println("rr tuple in RDD: ", row.toString()))
//            println("Results of the recursive relation from RDD: ", right.asInstanceOf[SparkPlan].toString())
////            println("Delta RDD Lineage: ", delta_.toDebugString)

            //might comment out delta
            // delta = all - new
            println(s"all count: ${all.count()}")
            all.take(20).foreach { row =>
                println(
                    s"all row: " +
                      s"c=${row.getString(0)}, " +
                      s"cf=${row.getString(1)}, " +
                      s"YP=${row.getDouble(2)}, " +
                      s"G0=${row.getDouble(3)}, " +
                      s"gradient=${row.getDouble(4)}, " +
                      s"p=${row.getDouble(5)}, " +
                      s"j=${row.getDouble(6)}")}
            println(s"delta_ count: ${delta_.count()}")
            delta_.take(20).foreach { row =>
                println(
                    s"delta_ row: " +
                      s"c=${row.getString(0)}, " +
                      s"cf=${row.getString(1)}, " +
                      s"YP=${row.getDouble(2)}, " +
                      s"G0=${row.getDouble(3)}, " +
                      s"gradient=${row.getDouble(4)}, " +
                      s"p=${row.getDouble(5)}, " +
                      s"j=${row.getDouble(6)}")}

            delta = all.diff(delta_).setName("delta"+iteration)
            delta.persist()
            newItems = delta.count()
            println("new Items: " + newItems)
            println(s"delta count: ${delta.count()}")
            delta.take(20).foreach { row =>
                println(
                    s"delta row: " +
                      s"c=${row.getString(0)}, " +
                      s"cf=${row.getString(1)}, " +
                      s"YP=${row.getDouble(2)}, " +
                      s"G0=${row.getDouble(3)}, " +
                      s"gradient=${row.getDouble(4)}, " +
                      s"p=${row.getDouble(5)}, " +
                      s"j=${row.getDouble(6)}")}

            println("history=: history.union(rawCandidateRows)")
            history.take(20).foreach { row =>
                println(
                    s"##history## row=" +
                     s"c=${row.getString(0)}, " +
                     s"cf=${row.getString(1)}, " +
                     s"YP=${row.getDouble(2)}, " +
                     s"G0=${row.getDouble(3)}, " +
                     s"gradient=${row.getDouble(4)}, " +
                     s"p=${row.getDouble(5)}, " +
                     s"j=${row.getDouble(6)}")}


            //all not useful for now
            // all = all U delta
            all = all.union(delta_).setName("all"+iteration)
            all.persist()

            // delta_ becomes the new Recursive RDD for the next iteration
            rasqlContext.setRecursiveRDD(rasqlContext.recursiveTable, delta_) //delta_ is the one used
            val endMs = Calendar.getInstance().getTimeInMillis
            val executionTimeFormatted = (endMs - startMs)
            println(s"Recursive Iterations: $executionTimeFormatted")

            if (iteration >= 4 && newItems > 0)
                sparkContext.
                    getPersistentRDDs.values
                    .filter(rdd => rdd.name == "delta"+(iteration-2) || rdd.name == "delta"+(iteration-3) ||
                        rdd.name == "all"+(iteration-2) || rdd.name == "all"+(iteration-3) ||
                        rdd.name == "delta_"+(iteration-2) || rdd.name == "delta_"+(iteration-3) ||
                        rdd.name == "candidateRows_" + (iteration - 2) ||
                        rdd.name == "candidateRows_" + (iteration - 3))
                    .foreach(_.unpersist())
            logInfo("Aggregate Recursion iteration: " + iteration)
            logInfo("New Delta RDD size = " + newItems)
        }
    }

}
