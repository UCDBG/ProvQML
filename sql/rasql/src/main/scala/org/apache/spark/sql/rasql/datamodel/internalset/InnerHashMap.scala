package org.apache.spark.sql.rasql.datamodel.internalset

import org.apache.spark.sql.catalyst.InternalRow

import scala.collection.mutable
import org.apache.spark.sql.rasql.{MCount, MMax, MMin, MSum, MLatest, PreMapFunction}
import org.apache.spark.sql.types._
import scala.math.Numeric


/**
 * The inner structure that each partition contains
 *  Consist of a HashMap that is updated only when new keys are given, or when shouldInsert holds
 *
 * @param prem the Pre-Map Function
 */
class InnerHashMap(prem: PreMapFunction) {

    // the core structure
    var map: mutable.HashMap[(Int, Int), (Double, Double)] = mutable.HashMap()
    // applies the Pre-Map function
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
    // inserts a new record, if it satisfies some requirements
    def insert(row: InternalRow): Unit = {
        val key = getKey(row)
        val value = getValue(row)
        if (map.contains(key)) map += key -> applyPreM(value, map(key))
        else map += key -> value
    }
    // updates the give HashMap if the requirements are satisfied
    def ifNotExistsInsert(row: InternalRow, diffSet: InnerHashMap): Unit = {
        val key = getKey(row)
        val value = getValue(row)
        if (!map.contains(key))
            diffSet.insert(row)
        else if (shouldInsert(value, map(key)))
            diffSet.insert(row)
    }

    def union(other: InnerHashMap): Unit = map ++= other.map

    def getKey(row: InternalRow): (Int, Int, Double) =
    { (row.getInt(0), row.getInt(1), row.getDouble(2)) }

    //    def getValue(row: InternalRow): Int = if (row.numFields == 2)  row.getInt(1) else 0
    def getValue(row: InternalRow): Double = {
        if (row.numFields > 0) {
            val idx = row.numFields - 1
            if (!row.isNullAt(idx)) row.getDouble(idx) else 0
        } else {
            0
        }
    }
/*
    def getValue(row: InternalRow): Any = {
        if (row.numFields > 0) {
            val idx = row.numFields - 1
            if (!row.isNullAt(idx)) {
                // Try to get as Int first, then Double
                try {
                    row.getInt(idx)
                } catch {
                    case _: Exception => row.getDouble(idx)
                }
            }
            else {
                0  }
        }
        else {
            0 }
    }
*/
    def iterator: Iterator[((Int, Int, Double), Double)] = map.iterator

    def size(): Int = map.size

}

