package org.apache.spark.sql.rasql.datamodel.internalset

import org.apache.spark.sql.catalyst.InternalRow

import scala.collection.mutable
import org.apache.spark.sql.rasql.{MCount, MMax, MMin, MSum, MLatest, PreMapFunction}
import org.apache.spark.sql.types._
import scala.math.Numeric
import java.io.Serializable


/**
 * The inner structure that each partition contains
 *  Consist of a HashMap that is updated only when new keys are given, or when shouldInsert holds
 *  For model(c, cf, p, j):
 *   key   = (c, cf, j)
 *   value = p
 * @param prem the Pre-Map Function
 */
//class InnerHashMap(prem: PreMapFunction) extends Serializable {
//
//    //// the core structure
//    // old key = (c, cf), value = (p,j)
//    //make key (c,cf,j) value (p)
//    var map: mutable.HashMap[(String, String), (Double,Double)] = mutable.HashMap()
//
//    // applies the Pre-Map function
//    //def applyPreM(newValue: (Double, Double), oldValue: (Double, Double)): (Double, Double) = {
//    def applyPreM(newValue: (Double,Double), oldValue: (Double,Double)): (Double,Double) = {
//        println("new values:", newValue)
//        println("old values:", oldValue)
//
//        prem match {
//            case MMin   => if (newValue._2 < oldValue._2) newValue else oldValue
//            case MMax   => if (newValue._2 > oldValue._2) newValue else oldValue
//            case MSum   => (oldValue._2 + newValue._2, oldValue._2 + newValue._2)
//            case MCount => (oldValue._2 + 1, oldValue._2)
//            case MLatest => newValue // always take latest
//        }
////        prem match {
////            case MMin    => if (newValue < oldValue) newValue else oldValue
////            case MMax    => if (newValue > oldValue) newValue else oldValue
////            case MSum    => oldValue + newValue
////            case MCount  => oldValue + 1.0
////            case MLatest => newValue
////        }
//    }
//
//    def shouldInsert(newValue: (Double, Double), oldValue: (Double, Double)): Boolean = {
//        prem match {
//            case MMin   => true//newValue._2 < oldValue._2
//            case MMax   => true//newValue._2 > oldValue._2
//            case MSum   => true
//            case MCount => true
//            case MLatest => true
//        }
//    }
//
////    def shouldInsert(newValue: Double, oldValue: Double): Boolean = {
////        prem match {
////            case MMin    => true //newValue < oldValue
////            case MMax    => true //newValue > oldValue
////            case MSum    => true
////            case MCount  => true
////            case MLatest => true
////        }
////    }
//    //inserts a new record, if it satisfies some requirements
//    def insert(row: InternalRow): Unit = {
//        val key = getKey(row)
//        val value = (row.getDouble(2), row.getDouble(3)) // (Max, p) //val value = getValue(row)
//        //val value = (row.getDouble(3)) // (Max, p) //val value = getValue(row)
//        if (map.contains(key)) {map += key -> applyPreM(value, map(key))}
//        else map += key -> value
//    }
//
//    // updates the give HashMap if the requirements are satisfied
//    def ifNotExistsInsert(row: InternalRow, diffSet: InnerHashMap): Unit = {
//        val key = getKey(row)
//        val value = (row.getDouble(2), row.getDouble(3)) //val value = getValue(row)
//        //val value = (row.getDouble(3)) //val value = getValue(row)
//        if (!map.contains(key))
//            diffSet.insert(row)
//        else if (shouldInsert(value, map(key)))
//            diffSet.insert(row)
//    }
//
////    def insert(row: InternalRow): Unit = {
////        val key = getKey(row)
////
////        // CHANGED:
////        // Old value: (row.getDouble(2), row.getDouble(3)) = (p, j)
////        // New value: row.getDouble(2) = p
////        val value = getValue(row)
////
////        if (map.contains(key)) {
////            map += key -> applyPreM(value, map(key))
////        } else {
////            map += key -> value
////        }
////    }
////    def ifNotExistsInsert(row: InternalRow, diffSet: InnerHashMap): Unit = {
////        val key = getKey(row)
////
////        // CHANGED:
////        // Old value: (p, j)
////        // New value: p
////        val value = getValue(row)
////
////        if (!map.contains(key)) {
////            diffSet.insert(row)
////        } else if (shouldInsert(value, map(key))) {
////            diffSet.insert(row)
////        }
////    }
//
//    // ADDED:
//    // value = p
//    def getValue(row: InternalRow): Double = {
//        row.getDouble(2)
//    }
//
//
////    def getKey(row: InternalRow): (String, String) = {
////        val c = row.getString(0)
////        val cf = row.getString(1)
////        val j = row.getDouble(3).toInt
////
////        // Internal-only key.
////        // This makes (c, cf) unique per iteration.
////        (s"${c}#j=${j}", cf)
////    }
//
//   def getKey(row: InternalRow): (String, String) =
//    { (row.getString(0), row.getString(1))} //c,cf ; alternative 3 for j, key c,cf,j
//
//    def union(other: InnerHashMap): Unit = map ++= other.map
//
//    def iterator: Iterator[((String, String), (Double,Double))] = map.iterator
//
//    def size(): Int = map.size
//
//}
//

class InnerHashMap(prem: PreMapFunction) extends Serializable {
    //// the core structure
    // key = (c,cf), value = (mlatest p, mmax j) --> (c, cf, p, j)
    //adding YP, G0, Grad, so value = (mlatest YP, mlatest G0, mlatest Grad, mlatest p, mmax j)
    //updatd to: key = (c,cf) and the rest as values (YP, G0, gradient, p,j)
    //adding i -> (c,cf, i,YP, G0, gradient, p,j) //removing i cos its breaking correct values for p
    var map: mutable.HashMap[(String, String), (Double, Double, Double, Double, Double)] = mutable.HashMap()


    // applies the Pre-Map function
    def applyPreM(
                   newValue: (Double, Double, Double, Double,Double),
                   oldValue: (Double, Double, Double, Double,Double)): (Double, Double, Double, Double,Double)  = {
        // newKey: (String, String),
        //oldKey: (String, String))


        prem match {
            case MMin   => //newValue
                if (newValue._5 < oldValue._5) newValue else oldValue //was oldValue._2 now oldValue._5, cos j is now _5
            //if (newKey._3 < oldKey._3) newValue else oldValue
            case MMax   => //newValue
                //if (newKey._3 > oldKey._3) newValue else oldValue  //was oldValue._2 now oldValue._5, cos j is now _5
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
        //val value = (row.getDouble(2), row.getDouble(3)) // (Max, p) //val value = getValue(row)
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

    // inserts a new record, if it satisfies some requirements
    //    def insert(row: InternalRow): Unit = {
    //        val key = getKey(row)
    //        val value = (
    //          row.getDouble(2), // YP
    //          row.getDouble(3), // G0
    //          row.getDouble(4), // gradient
    //          row.getDouble(5), // p
    //          row.getDouble(6)  // j
    //        )
    //        map += key -> value
    //        if (map.contains(key)) {
    //            map += key -> applyPreM(value, map(key))}
    //        else
    //            map += key -> value
    //    }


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




