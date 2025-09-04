package org.apache.spark.sql.rasql.datamodel.internalset

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.UnsafeRow
import org.apache.spark.sql.catalyst.expressions.codegen.{BufferHolder, UnsafeRowWriter}
import org.apache.spark.sql.types._

import scala.collection.mutable
import scala.collection.mutable.ListBuffer

/**
 *  Provides an iterator for the given InnerHashMap.
 *  Used mostly for writing the InnerHashMap into Internal Rows
 *
 * @param map InnerHashMap
 */
class InnerIterator(map: InnerHashMap) extends Iterator[InternalRow]{

    val rawIter: Iterator[((Int, Int, Double), Double)] = map.iterator
    val uRow = new UnsafeRow()
    val bufferHolder = new BufferHolder()
    val rowWriter = new UnsafeRowWriter()
    val numFields: Int =  4

    override final def hasNext(): Boolean = {
        rawIter.hasNext
    }

    // write the (K, V) into Row
    override final def next(): InternalRow = {
        bufferHolder.reset()
        rowWriter.initialize(bufferHolder, numFields)

        val value = rawIter.next()
        val k = value._1
        val v = value._2

        rowWriter.write(0, k._1)
        rowWriter.write(1, k._2)
        rowWriter.write(2, k._3)
        rowWriter.write(3, v)
        /*rowWriter.write(3, v match {
            case i: Int => i
            case l: Long => l
            case d: Double => d
            case f: Float => f})

         */
        uRow.pointTo(bufferHolder.buffer, numFields, bufferHolder.totalSize())
        uRow
    }

    def get(): Seq[InternalRow] ={
        val rows: ListBuffer[InternalRow] = mutable.ListBuffer()
        while(hasNext()) rows.append(next())
        rows
    }
}