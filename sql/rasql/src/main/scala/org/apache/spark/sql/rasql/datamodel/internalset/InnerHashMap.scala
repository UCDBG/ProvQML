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
 *
 * @param prem the Pre-Map Function
 */
class InnerHashMap(prem: PreMapFunction) extends Serializable {

    //// the core structure
    // key = (Dst, Dstt), value = (Max, p)
    var map: mutable.HashMap[(String, String), (Double, Double)] = mutable.HashMap()

    // applies the Pre-Map function
    def applyPreM(newValue: (Double, Double), oldValue: (Double, Double)): (Double, Double) = {
        println("new values:", newValue)
        println("old values:", oldValue)

        prem match {
            case MMin   => if (newValue._2 < oldValue._2) newValue else oldValue
            case MMax   => if (newValue._2 > oldValue._2) newValue else oldValue
            case MSum   => (oldValue._1 + newValue._1, oldValue._2 + newValue._2)
            case MCount => (oldValue._1 + 1, oldValue._2)
            case MLatest => newValue // always take latest
        }
    }
    /*
    def applyPreM(newValue: Double, value: Double): Double ={
            prem match {
                case MMin => math.min(newValue, value)
                case MMax => math.max(newValue, value)
                case MSum | MCount => newValue + value
                case MLatest => newValue //new
            }}
   def shouldInsert(newValue: Double, value: Double): Boolean =
            prem match {
                case MMin => newValue < value
                case MMax => newValue > value
                case MSum | MCount => true
                case MLatest => true //true, always insert
            }
     */

    def shouldInsert(newValue: (Double, Double), oldValue: (Double, Double)): Boolean = {
        prem match {
            case MMin   => newValue._2 < oldValue._2
            case MMax   => newValue._2 > oldValue._2
            case MSum   => true
            case MCount => true
            case MLatest => true
        }
    }

    // inserts a new record, if it satisfies some requirements
    def insert(row: InternalRow): Unit = {
        val key = getKey(row)
        val value = (row.getDouble(2), row.getDouble(3)) // (Max, p) //val value = getValue(row)
        if (map.contains(key)) {map += key -> applyPreM(value, map(key))}
        else map += key -> value
    }

    // updates the give HashMap if the requirements are satisfied
    def ifNotExistsInsert(row: InternalRow, diffSet: InnerHashMap): Unit = {
        val key = getKey(row)
        val value = (row.getDouble(2), row.getDouble(3)) //val value = getValue(row)
        if (!map.contains(key))
            diffSet.insert(row)
        else if (shouldInsert(value, map(key)))
            diffSet.insert(row)
    }

   def getKey(row: InternalRow): (String, String) =
    { (row.getString(0), row.getString(1)) }

    def union(other: InnerHashMap): Unit = map ++= other.map

    def iterator: Iterator[((String, String), (Double, Double))] = map.iterator

    def size(): Int = map.size

}

/*
def getValue(row: InternalRow): Double = {
        if (row.numFields > 0) {
            val idx = row.numFields - 1
            if (!row.isNullAt(idx)) row.getDouble(idx) else 0
        } else {
            0
        }
    }
 */
