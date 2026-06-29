package org.apache.spark.sql.rasql.logical

import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.catalyst.plans.logical._

/**
 * New logical plans
 * */

/**
 * Recursive relation
 */
case class RecursiveRelation(tableIdentifier: TableIdentifier, var output: Seq[Attribute]) extends LeafNode {

    def tableName: String = tableIdentifier.unquotedString

    override def statistics: Statistics = Statistics(Long.MaxValue)
}


/**
 *  Recursive Aggregate
 */ //BinaryNode
//case class RecursiveAggregate(name: String, left: LogicalPlan, right: LogicalPlan) extends BinaryNode {
//    // left is exitRules plan
//    // right is recursive rules plan
//    override def output: Seq[Attribute] = right.output
//}

case class RecursiveAggregate(
                               name: String,
                               left: LogicalPlan,
                               right: LogicalPlan,
                               historyRight: Option[LogicalPlan] = None
                             ) extends LogicalPlan {

    override def output: Seq[Attribute] = right.output

    override def children: Seq[LogicalPlan] =
        Seq(left, right) ++ historyRight.toSeq

    override def withNewChildren(newChildren: Seq[LogicalPlan]): LogicalPlan = {
        val newLeft = newChildren(0)
        val newRight = newChildren(1)
        val newHistoryRight =
            if (newChildren.length > 2) Some(newChildren(2)) else None

        copy(
            left = newLeft,
            right = newRight,
            historyRight = newHistoryRight
        )
    }
}

/**
 * A hint for the optimizer that we should cache the `child` if used in a join operator.
 */
case class CacheHint(child: LogicalPlan) extends UnaryNode {
    override def output: Seq[Attribute] = child.output
}