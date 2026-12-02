/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.spark.sql.rasql.logical

import org.apache.spark.sql.catalyst.analysis.{UnresolvedAlias, UnresolvedAttribute, UnresolvedRelation}
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.logical._

import java.util.Locale
import scala.annotation.tailrec
import scala.collection.mutable

object RaSQLProvRewriter {
  def rewrite(cte: MutRecCTE): MutRecCTE = {
    val modelDefinition = cte.from
    val Union(initialPlan, stepPlan) = modelDefinition.child
    val stepProject = stepPlan.asInstanceOf[Project]
    val relationDefs = cte.definitions.map { definition =>
      normalizeName(definition.name) -> definition
    }.toMap

    val finalDependencyRelation = planRelations(stepProject).find {
      relation => relationDefs.contains(relationName(relation))
    }.get
    val orderedDefinitions = dependencyChain(
      relationDefs(relationName(finalDependencyRelation)), relationDefs)
    val firstDefinitionProject = orderedDefinitions.head.child.asInstanceOf[Project]
    val sourceQualifiersByRelation = planRelations(firstDefinitionProject).map { relation =>
      relationName(relation) -> relation.alias.getOrElse(relation.tableIdentifier.table)
    }.toMap

    val sourceColumnsByName = mutable.LinkedHashMap.empty[String, Alias]
    val outputLineByDefinition = mutable.Map.empty[String, Map[String, Expression]]

    def translateExpression(expression: Expression, plan: LogicalPlan): Expression = {
      val relationNamesByQualifier = planRelations(plan).map { relation =>
        normalizeName(relation.alias.getOrElse(relation.tableIdentifier.table)) ->
          relationName(relation)
      }.toMap
      stripAliases(expression).transformUp {
        case UnresolvedAttribute(Seq(qualifier, columnName)) =>
          val referencedRelationName = relationNamesByQualifier(
            normalizeName(qualifier))
          if (outputLineByDefinition.contains(referencedRelationName)) {
            outputLineByDefinition(referencedRelationName)(normalizeName(columnName))
          } else {
            val sourceColumnAlias = sourceColumnsByName.getOrElseUpdate(normalizeName(columnName),
              Alias(UnresolvedAttribute(Seq(sourceQualifiersByRelation(referencedRelationName),
                columnName)), columnName)())
            UnresolvedAttribute.quoted(sourceColumnAlias.name)
          }
      }
    }

    def translatePredicates(plan: LogicalPlan): Seq[Expression] = collectPredicates(plan).map {
      predicate =>
        translateExpression(predicate, plan) match {
          case EqualTo(left, right) if left == right => IsNotNull(left)
          case other => other
        }
    }.distinct

    collectPredicates(firstDefinitionProject).foreach { predicate =>
      translateExpression(predicate, firstDefinitionProject)
    }
    case class Stage(name: String, aggregate: Alias, filters: Seq[Expression])
    val windowStages = orderedDefinitions.zipWithIndex
      .map {
        case (definition, definitionIndex) =>
          val definitionProject = definition.child.asInstanceOf[Project]
          val stagePredicates = if (definitionIndex == 0) Nil
          else translatePredicates(definitionProject)
          val translatedProjection = definitionProject.projectList.map { expression =>
            translateExpression(expression, definitionProject)
          }
          val aggregateColumnIndex = definition.cols.indexWhere(_.aggregate.isDefined)
          val aggregateColumn = definition.cols(aggregateColumnIndex)
          val partitionExpressions = definition.cols.zip(translatedProjection)
            .collect {
              case (declaredColumn, expression) if declaredColumn.aggregate.isEmpty => expression
            }
          val aggregateWindow = WindowExpression(
            UnresolvedWindowFunction(aggregateColumn.aggregate.get,
              Seq(translatedProjection(aggregateColumnIndex))),
            WindowSpecDefinition(partitionExpressions, Nil, UnspecifiedFrame))

          outputLineByDefinition(normalizeName(definition.name)) = definition.cols
            .map(declaredColumn => normalizeName(declaredColumn.name))
            .zip(translatedProjection.updated(aggregateColumnIndex,
              UnresolvedAttribute.quoted(aggregateColumn.name)))
            .toMap
          Stage(definition.name, Alias(aggregateWindow, aggregateColumn.name)(), stagePredicates)
      }
    val modelStepPredicates = translatePredicates(stepProject)
    val translatedModelExpressions = stepProject.projectList.map { expression =>
      translateExpression(expression, stepProject)
    }

    var provenancePipeline: LogicalPlan = Project(sourceColumnsByName.values.toList,
      firstDefinitionProject.child)
    var carriedColumnNames = sourceColumnsByName.values.toList.map(_.name)

    def applyFilters(inputPlan: LogicalPlan, conditions: Seq[Expression]): LogicalPlan =
      if (conditions.isEmpty) inputPlan else Filter(conditions.reduceLeft(And), inputPlan)

    windowStages.foreach {
      case (stage) =>
        val stageInput = applyFilters(Subquery(stage.name, provenancePipeline), stage.filters)
        provenancePipeline = Project(carriedColumnNames.map { columnName =>
          Alias(UnresolvedAttribute.quoted(columnName), columnName)()
        } :+ stage.aggregate, stageInput)
        carriedColumnNames :+= stage.aggregate.name
    }

    val rewrittenModelStep = Project(translatedModelExpressions.zip(modelDefinition.cols)
      .map {
        case (expression, modelColumn) => Alias(expression, modelColumn.name)()
      },
      applyFilters(Subquery("x", provenancePipeline), modelStepPredicates))

    cte.copy(from = modelDefinition.copy(child = Union(initialPlan, rewrittenModelStep)),
      definitions = Nil)
  }

  private def normalizeName(name: String): String = name.toLowerCase(Locale.ROOT)

  @tailrec private def stripAliases(expression: Expression): Expression = expression match {
    case Alias(child, _) => stripAliases(child)
    case UnresolvedAlias(child) => stripAliases(child)
    case other => other
  }

  private def planRelations(plan: LogicalPlan): Seq[UnresolvedRelation] = plan
    .collect { case relation: UnresolvedRelation => relation
    }

  private def relationName(relation: UnresolvedRelation): String = normalizeName(
    relation.tableIdentifier.unquotedString)

  private def splitConjuncts(expression: Expression): Seq[Expression] = expression match {
    case And(left, right) => splitConjuncts(left) ++ splitConjuncts(right)
    case other => Seq(other)
  }

  private def collectPredicates(plan: LogicalPlan): Seq[Expression] = plan
    .collect { case Filter(condition, _) => condition
    case Join(_, _, _, Some(condition)) => condition
    }.flatMap(splitConjuncts)

  private def dependencyChain(definition: RecMLRelation,
                              definitionsByName: Map[String, RecMLRelation]): Seq[RecMLRelation] = {
    val dependencyRelation = planRelations(definition.child).find { relation =>
      definitionsByName.contains(relationName(relation))
    }
    dependencyRelation.toSeq.flatMap { relation =>
      dependencyChain(definitionsByName(relationName(relation)), definitionsByName)
    } :+ definition
  }
}
