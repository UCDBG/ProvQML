package org.apache.spark.sql.rasql.datamodel.internalset
import org.apache.spark.sql.catalyst.InternalRow
import scala.collection.mutable
import org.apache.spark.sql.rasql.{MCount, MLatest, MMax, MMin, MSum, PreMapFunction}
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String
import scala.math.Numeric
import java.io.Serializable

/**
 * The inner structure that each partition contains
 *  Consist of a HashMap that is updated only when new keys are given, or when shouldInsert holds
 * @param prem the Pre-Map Function
 */
class InnerHashMap(prem: PreMapFunction) extends Serializable {
    //// the core structure
    // key = (c,cf), value = (mlatest p, mmax j) --> (c, cf, p, j)
    //adding YP, G0, Grad, so value = (mlatest YP, mlatest G0, mlatest Grad, mlatest p, mmax j)
    //updatd to: key = (c,cf) and the rest as values (YP, G0, gradient, p,j)
    var map: mutable.HashMap[(String, String), (Double, Double, Double, Double, Double)] = mutable.HashMap()

    // applies the Pre-Map function
    def applyPreM(
                   newValue: (Double, Double, Double, Double,Double),
                   oldValue: (Double, Double, Double, Double,Double)): (Double, Double, Double, Double,Double)  = {

        prem match {
            case MMin   => //newValue
                if (newValue._5 < oldValue._5) newValue else oldValue //was oldValue._2 now oldValue._5, cos j is now _5
            case MMax   => //newValue
                if (newValue._5 < oldValue._5) newValue else oldValue
            case MSum   => (
              oldValue._1 + newValue._1,
              oldValue._2 + newValue._2,
              oldValue._3 + newValue._3,
              oldValue._4 + newValue._4,
              oldValue._5 + newValue._5)
            case MCount => (
              oldValue._1,
              oldValue._2,
              oldValue._3,
              oldValue._4,
              oldValue._5 + 1)
            case MLatest => newValue // always take latest
        }
    }

    def shouldInsert(
                      newValue: (Double, Double, Double, Double,Double),
                      oldValue: (Double, Double, Double, Double, Double)
                    ): Boolean = {
        prem match {
            case MMin     => //true
                newValue._5 < oldValue._5
            case MMax     => //true
                newValue._5 > oldValue._5
            case MSum     => true
            case MCount   => true
            case MLatest  => true
        }
    }

    // inserts a new record, if it satisfies some requirements
    def insert(row: InternalRow): Unit = {
        val key = getKey(row)
        val value = (
          row.getDouble(2), // YP
          row.getDouble(3), // G0
          row.getDouble(4), // gradient
          row.getDouble(5), // p
          row.getDouble(6)  // j
        )

        if (map.contains(key)) {map += key -> applyPreM(value, map(key))}
        else map += key -> value
    }

    // updates the give HashMap if the requirements are satisfied
    def ifNotExistsInsert(row: InternalRow, diffSet: InnerHashMap): Unit = {
        val key = getKey(row)
        val value = (
          row.getDouble(2), // YP
          row.getDouble(3), // G0
          row.getDouble(4), // gradient
          row.getDouble(5), // p
          row.getDouble(6)  // j
        )
        if (!map.contains(key))
            diffSet.insert(row)
        else if (shouldInsert(value, map(key)))
            diffSet.insert(row)
    }

    def getKey(row: InternalRow): (String, String) =
    { (row.getString(0), row.getString(1))} //key c,cf

    def union(other: InnerHashMap): Unit = map ++= other.map

    def iterator: Iterator[((String, String), (Double, Double, Double, Double,Double))] = map.iterator

    def size(): Int = map.size

}




