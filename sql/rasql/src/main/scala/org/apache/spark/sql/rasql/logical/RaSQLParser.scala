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

import org.apache.spark.sql.catalyst.analysis.{UnresolvedAlias, UnresolvedAttribute, UnresolvedExtractValue, UnresolvedFunction, UnresolvedRelation, UnresolvedStar}
import org.apache.spark.sql.catalyst.expressions.aggregate._
import org.apache.spark.sql.catalyst.expressions.{Add, Alias, And, Ascending, AttributeReference, BitwiseAnd, BitwiseNot, BitwiseOr, BitwiseXor, Cast, CurrentRow, CaseWhen, Descending, Divide, EqualNullSafe, EqualTo, Expression, GreaterThan, GreaterThanOrEqual, In, IsNotNull, IsNull, LessThan, LessThanOrEqual, Like, Literal, Multiply, NamedExpression, Not, Or, RLike, Remainder, SortDirection, SortOrder, SpecifiedWindowFrame, Subtract, UnaryMinus, UnboundedPreceding, UnresolvedWindowExpression, UnresolvedWindowFunction, UnspecifiedFrame, ValuePreceding, WindowExpression, WindowFunction, WindowSpecDefinition, aggregate}
import org.apache.spark.sql.catalyst.plans.Inner
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.util.DataTypeParser
import org.apache.spark.sql.catalyst.{AbstractSparkSQLParser, InternalRow, TableIdentifier}
import org.apache.spark.sql.hive._
import org.apache.spark.sql.rasql.RaSQLContext
import org.apache.spark.sql.types._
import org.apache.spark.sql.{AnalysisException, SQLContext} //new
import org.apache.spark.sql.catalyst.plans.logical.BroadcastHint
//import org.apache.spark.sql.catalyst.analysis.UnresolvedWindowExpression


/**
 *  RaSQL Parser
 *
 *  Parses recursive queries into a Spark Logical plans
 *  //Takes the query as a string and create the logical plan
 *  The input queries must look like
 *
 *        WITH recursive recursive_table_name ( fields, (mmin|msum|mcount) AS name) AS
 *        | (BASE SELECT QUERY)
 *        | UNION
 *        | (RECURSIVE SELECT QUERIES)
 *        | (SELECT QUERY)
 */

object RaSQLParser extends AbstractSparkSQLParser with DataTypeParser {

  val DISTINCT: Keyword = Keyword("DISTINCT")
  val SELECT: Keyword = Keyword("SELECT")
  val FROM: Keyword = Keyword("FROM")
  val WHERE: Keyword = Keyword("WHERE")
  val AS: Keyword = Keyword("AS")
  val UNION: Keyword = Keyword("UNION")
  val ORDER: Keyword = Keyword("ORDER")
  val SORT: Keyword = Keyword("SORT")
  val GROUP: Keyword = Keyword("GROUP")
  val HAVING: Keyword = Keyword("HAVING")
  val BY: Keyword = Keyword("BY")
  val ASC: Keyword = Keyword("ASC")
  val DESC: Keyword = Keyword("DESC")
  val LIMIT: Keyword = Keyword("LIMIT")

  val OR: Keyword = Keyword("OR")
  val AND: Keyword = Keyword("AND")
  val NOT: Keyword = Keyword("NOT")
  val LIKE: Keyword = Keyword("LIKE")
  val BETWEEN: Keyword = Keyword("BETWEEN")
  val IN: Keyword = Keyword("IN")
  val IS: Keyword = Keyword("IS")
  val NULL: Keyword = Keyword("NULL")
  val TRUE: Keyword = Keyword("TRUE")
  val FALSE: Keyword = Keyword("FALSE")

  //new
  val OVER: Keyword = Keyword("OVER")
  val PARTITION: Keyword = Keyword("PARTITION")
  val CAST: Keyword = Keyword("CAST")
  val ROW_NUMBER: Keyword = Keyword("ROW_NUMBER")
  val CASE: Keyword = Keyword("CASE")
  val WHEN: Keyword = Keyword("WHEN")
  val END: Keyword = Keyword("END")
  val ELSE: Keyword = Keyword("ELSE")
  val THEN: Keyword = Keyword("THEN")

  val MMIN: Keyword = Keyword("mmin")
  val MMAX: Keyword = Keyword("mmax")
  val MSUM: Keyword = Keyword("msum")
  val MCOUNT: Keyword = Keyword("mcount")
  val MLATEST: Keyword = Keyword("mlatest") //new

  protected val WITH: Keyword = Keyword("with")
  protected val RECURSIVE: Keyword = Keyword("recursive")
  protected val REGEXP: Keyword = Keyword("REGEXP")

  @transient
  private final val rasqlContext: RaSQLContext = SQLContext.getActive().get.asInstanceOf[RaSQLContext]

  protected override lazy val start: Parser[LogicalPlan] = rasql
  var attributes: Seq[AttributeReference] = _
  var aggregateFunction: AggregateFunction = _
  var partialPremF: AggregateExpression = _
  var finalPremF: AggregateExpression = _
  var premKey: UnresolvedAttribute = _
  var functionName: String =_

  var groupingKey: Seq[UnresolvedAttribute] = _ //For a better name fit, renamed from aggregationKey to groupingKey
  var aggregationKey: UnresolvedAttribute = _

  var restAttributes: Seq[UnresolvedAttribute] = _
  var aggregationAttributes: Seq[UnresolvedAttribute] = _  //appropriate renaming of restAttributes to aggrgeationAttributes because i.e. mmax is aggregation
  var aggregationAttributes2: Seq[AggregateExpression] = _

  // (j, c, sum() as g) or (c, cf, mlatest as p, mmax as j)
  lazy val mlAttrs: Parser[List[RecMLAttr]] =
    "(" ~> rep1sep(
      (ident <~ "(" <~ ")") ~ (AS ~> ident) ^^ {
        case func ~ name => RecMLAttr(name, Some(lexical.normalizeKeyword(func)))
      } | premFunctionName ~ (AS ~> ident) ^^ {
        case func ~ name => RecMLAttr(name, Some(lexical.normalizeKeyword(func)))
      } | ident ^^ { name => RecMLAttr(name) }, ",") <~ ")"

  lazy val premFunctionName: Parser[String] = MMIN | MMAX | MSUM | MCOUNT | MLATEST

  // gradient(j, c, sum() as g)
  lazy val mlDef: Parser[(String, List[RecMLAttr])] =
    ident ~ mlAttrs ^^ { case name ~ attrs => (name, attrs) }

  lazy val mlBegin: Parser[RecMLRelation] =
    (WITH ~> RECURSIVE ~> mlDef) ~
      (AS ~> "(" ~> simple_select <~ ")") <~ UNION <~ "(" <~ "(" ^^ {
      case (name, attrs) ~ base => RecMLRelation(name, attrs, base)
    }

  lazy val recursive_ctes: Parser[RecMLRelation] =
    (RECURSIVE ~> mlDef) ~ (AS ~> "(" ~> simple_select <~ ")") ^^ {
      case (name, attrs) ~ body => RecMLRelation(name, attrs, body)
    }

  lazy val raSQLMLQuery: Parser[LogicalPlan] =
    mlBegin ~! (
      (simple_select <~ ")") ~
        ("," ~> rep1sep(recursive_ctes, ",") <~ ")") ~
        (opt(",") ~> simple_select)) ^^ {
      case base ~ (step ~ definitions ~ query) =>
        val from = base.copy(child = Union(base.child, step))
        MutRecCTE(from, definitions, query)
    }

  /** Starts Parsing */
  lazy val rasql: Parser[LogicalPlan] =
    recursive_cte ~
      (AS ~> ( "(" ~> simple_select <~ ")")) ~
      (UNION ~> ("(" ~> (recursive_select) <~ ")")) ~
      simple_select ^^{
      case t ~ base ~ recursive ~ s =>

        println(s"Simple Select from rasql code header: $s")
        rasqlContext.recursiveTable = t

        if(partialPremF != null) {
          // partial aggregate the recursive query
          val aggrKeyUa1 = groupingKey
          println("aggrKeyUa1 = groupingKey: "+ aggrKeyUa1)

          val recPartialArgr = UnresolvedAlias(Alias(partialPremF, premKey.name)())
          println("recPartialArgr: "+recPartialArgr)
          //recPartialArgr unresolvedalias((mmax('Max),mode=Partial,isDistinct=true) AS Max#74)
          val recPartialAggregate = Aggregate(aggrKeyUa1, aggrKeyUa1 :+ recPartialArgr, Subquery("RR", recursive))
          println("recPartialAggregate: "+ recPartialAggregate)


          val recPartialAggr2 = aggregationAttributes2.map { agg =>
            // Extract the field name from the aggregate expression
            val fieldName = agg.aggregateFunction.children.collectFirst {
              case ua: UnresolvedAttribute => ua.name}.getOrElse(agg.aggregateFunction.prettyName)
            UnresolvedAlias(Alias(agg, fieldName)())
          }
          println("TEST recPartialAggr2: " + recPartialAggr2.mkString(", ")) //-- the correct # is obtained
          //recPartialAggr2: unresolvedalias((mlatest('p),mode=Partial,isDistinct=true) AS p#75), unresolvedalias((mmax('Max),mode=Partial,isDistinct=true) AS Max#76)

          val recPartialAggregate2 = Aggregate(aggrKeyUa1, aggrKeyUa1 ++ recPartialAggr2, Subquery("RR", recursive))
          println("TEST recPartialAggregate2: "+ recPartialAggregate2)
          /*
         recPartialAggregate2:
          'Aggregate ['Dst,'Dstt], ['Dst,'Dstt,unresolvedalias((mmax('Max),mode=Partial,isDistinct=true) AS Max#73),unresolvedalias((mlatest('p),mode=Partial,isDistinct=true) AS p#74)]

          +- 'Subquery RR
             +- 'Project [unresolvedalias('edge3.Dst AS Dst#64),
             unresolvedalias('edge3.Dstt AS Dstt#65),
             unresolvedalias('edge3.Max AS p#67), --- incorrect #
             unresolvedalias(('cpaths.p + 0.01) AS p#66)]
                +- 'Join Inner, Some((('cpaths.Dst = 'edge3.Src) && ('cpaths.p < 0.2)))
                   :- Subquery cpaths
                   :  +- RecursiveRelation `cpaths`, [Dst#48,Dstt#49,Max#50,p#51]
                   +- 'UnresolvedRelation `edge3`, None

           */

          // partial aggregate the base query
          val basePremKey = base.projectList.last
          println("basePremKey: " + basePremKey)
          //basePremKey: unresolvedalias('Max AS Max#63)
          val basePartialAgr = AggregateExpression(getFunction(basePremKey, functionName), mode = Partial, isDistinct = true)
          println("basePartialAgr: " + basePartialAgr)

          val basePartialAgrAliased = UnresolvedAlias(Alias(basePartialAgr, premKey.name)())
          println("basePartialAgrAliased: " + basePartialAgrAliased)
          //basePartialAgrAliased: unresolvedalias((mlatest(unresolvedalias('p AS p#63)),mode=Partial,isDistinct=true) AS p#77)
          val basePartialAggregate = Aggregate(aggrKeyUa1, aggrKeyUa1 :+ basePartialAgrAliased, base)
          println("basePartialAggregate: "+ basePartialAggregate)

          //Test Values
          println("TEST VALUES NOW FOR PARTIAL AGGREGATE")
          val basePremKey2 = base.projectList.takeRight(2)
          println("basePremKey2: " + basePremKey2)
          //return List(unresolvedalias('Max AS Max#62), unresolvedalias('p AS p#63)) //good

          val basePartialAgrTemp = basePremKey2.map {
            premKey => AggregateExpression(getFunction(premKey, functionName), mode = Partial, isDistinct = true)}
          //println("basePartialAgrTemp: " + basePartialAgrTemp)
          // basePartialAgrTemp: List((mlatest(unresolvedalias('Max AS Max#62)),mode=Partial,isDistinct=true), (mlatest(unresolvedalias('p AS p#63)),mode=Partial,isDistinct=true))

          //ensure function name is correct
          val expectedFunctions = aggregationAttributes2.map(_.aggregateFunction.getClass)
          val basePartialAgr2 = basePartialAgrTemp.zip(expectedFunctions).map {
            case (aggExpr, expectedFuncClass) =>
              if (aggExpr.aggregateFunction.getClass != expectedFuncClass) {
                // Function types don't match, need to create correct function
                val correctFunc = expectedFuncClass.getConstructors.head.newInstance(aggExpr.aggregateFunction.children: _*).asInstanceOf[AggregateFunction]
                AggregateExpression(correctFunc, mode = Partial, isDistinct = true)}
              else {
                aggExpr
              }
          }
          println("basePartialAgr2: " + basePartialAgr2)
          // basePartialAgr22: List((mmax(unresolvedalias('Max AS Max#62)),mode=Partial,isDistinct=true), (mlatest(unresolvedalias('p AS p#63)),mode=Partial,isDistinct=true))

          println()
          println("TO CHECK VALUES FROM HERE BELOW")
          //expecting
          //basePartialAgrAliased2: List(unresolvedalias((mmax(unresolvedalias('Max AS Max#62)),mode=Partial,isDistinct=true) AS Max#78),
          // unresolvedalias((mlatest(unresolvedalias('p AS p#63)),mode=Partial,isDistinct=true) AS p#79)

          val basePartialAgrAliased2 = basePartialAgr2.zip(basePremKey2).map {
            case (aggExpr, premKey: UnresolvedAlias) =>
              // Extract the alias name from the UnresolvedAlias
              val aliasName = premKey.child match {
                case alias: Alias => alias.name
                case _ => premKey.toString.replaceAll(".*AS ([^#]+)#\\d+.*", "$1") // regex extraction - p#63 -> extracts p
              }
              UnresolvedAlias(Alias(aggExpr, aliasName)())
            case (aggExpr, premKey) =>
              UnresolvedAlias(Alias(aggExpr, premKey.toString)())
          }
          println("basePartialAgrAliased2: " + basePartialAgrAliased2)

          val basePartialAggregate2 = Aggregate(aggrKeyUa1, aggrKeyUa1 ++ basePartialAgrAliased2, base)
          println("basePartialAggregate2: "+ basePartialAggregate2)


          // Recursive Aggregation
          val ra = RecursiveAggregate(t, basePartialAggregate, recPartialAggregate)
          println(s"Created RecursiveAggregate: $ra")
          val ra2 = RecursiveAggregate(t, basePartialAggregate2, recPartialAggregate2)
          println(s"Created RecursiveAggregate 2: $ra2")

          // Final Aggregation (not partial) to the results after recursive aggregate
          val finalAggregation = UnresolvedAlias(Alias(finalPremF, premKey.name)())
          println("finalAggregation: " + finalAggregation)
          val finalAggregation2 = aggregationAttributes2.map { agg =>
            val fieldName = agg.aggregateFunction.children.collectFirst {
              case ua: UnresolvedAttribute => ua.name}.getOrElse(agg.aggregateFunction.prettyName)
            UnresolvedAlias(Alias(agg, fieldName)())
          }
          println("finalAggregation2: " + finalAggregation2)


          val raMA = Aggregate(aggrKeyUa1, aggrKeyUa1 :+ finalAggregation, Subquery(t + "_RA", ra))
          println("raMA: "+raMA)
          val raMA2 = Aggregate(aggrKeyUa1, aggrKeyUa1 ++ finalAggregation2, Subquery(t + "_RA", ra2))
          println("raMA 2: "+raMA2)

          // After initializing the Recursive CTE we apply the select query
          val w = With(s, Map(t -> Subquery(t, raMA)))
          val w2 = With(s, Map(t -> Subquery(t, raMA2)))

          //w
          w2
        }
        else {
          // Similar but for cases we don't have a PreM (like in REACH)
//          val recAggrKey = UnresolvedAttribute(aggregationKey.name)
          val recAggrKey = groupingKey
//          println("recAggrKey = UnresolvedAttribute(aggregationKey.name): "+ recAggrKey)

          val recAggregateArgs = recAggrKey.map(key => UnresolvedAlias(Alias(key, key.name)()))
//          val recAggregateArgs = Seq(UnresolvedAlias(Alias(recAggrKey, groupingKey.name)()))
//          println("recAggregateArgs = Seq(UnresolvedAlias(Alias(recAggrKey, aggregationKey.name)())): "+ recAggregateArgs)

          val recAggregate = Aggregate(recAggrKey, recAggregateArgs, Subquery("RR", recursive))
          val recursiveMAPartitioned =  RepartitionByExpression(recAggrKey, recAggregate, Option(rasqlContext.partitions))

//          val basePartitionKey = UnresolvedAttribute(attributes.head.name)
          val basePartitionKey = groupingKey
          val baseMAPartitioned =  RepartitionByExpression(basePartitionKey, base, Option(rasqlContext.partitions))

          val ra = RecursiveAggregate(t, baseMAPartitioned, recursiveMAPartitioned)
          val w = With(s, Map(t -> Subquery(t, ra)))
          w
        }
    }


  /**
   * Defining the Recursive CTE
   */
  lazy val recursive_cte : Parser[String] =
    (WITH ~> (RECURSIVE ~> ident)) ~ ("(" ~> rep1sep( premFunction|projection, ",") <~ ")")  ^^{
      case t ~ p =>
        println("p is: " + p)
        //p is: List('Dst, (mmax(‘Cnt),mode=Partial,isDistinct=true))

//        // Debug: Print all parsed attributes
//        println(s"DEBUG: Parsed attributes: ${p.map {
//          case ua: UnresolvedAttribute => s"UnresolvedAttribute(${ua.name})"
//          case ae: AggregateExpression => s"AggregateExpression(${ae.toString})"
//          case other => s"Other(${other.getClass.getSimpleName}): ${other.toString}"
//        }.mkString(", ")}")

        //aggregationKey = p.head.asInstanceOf[UnresolvedAttribute] //replaced with groupingKey
        //println("Comparing result of aggregationKey and result of groupingKey")
//        groupingKey = p.dropRight(1).map(_.asInstanceOf[UnresolvedAttribute])
        //groupingKey = p.dropRight(1).asInstanceOf[Seq[UnresolvedAttribute]]
        groupingKey = p.take(2).asInstanceOf[Seq[UnresolvedAttribute]] //to retrieve first 2 attributes
        println("GroupingKey: "+ groupingKey)


//        //original code for rest attribute (i.e aggregate attribute)
//        //restAttributes is even of less value/not contributing any value in the recursive_select code block
//        restAttributes = p.drop(1).asInstanceOf[Seq[UnresolvedAttribute]]
//        println("restAttributes:"+ restAttributes)
//        //restAttributes: List((mmax('Cnt),mode=Partial,isDistinct=true))

        //recPartialAggr2: unresolvedalias((mmax('Max),mode=Partial,isDistinct=true) AS Max#75)

        //p is: List('Dst, 'Dstt, (mlatest('p),mode=Partial,isDistinct=true), (mmax('Max),mode=Partial,isDistinct=true))
        val aggExprs: Seq[AggregateExpression] = p.collect {
          case agg: AggregateExpression => agg
        }
        aggregationAttributes2 = aggExprs
        println("aggregationAttributes2 is " + aggregationAttributes2)
        //aggregationAttributes2 is List((mlatest('p),mode=Partial,isDistinct=true), (mmax('Max),mode=Partial,isDistinct=true))


        //no update needed, value is not used beyond this code block - new
        val lastAttr: UnresolvedAttribute = p.last match {
          case ua: UnresolvedAttribute => ua
          case alias: UnresolvedAlias  => UnresolvedAttribute(alias.name)
          case agg: AggregateExpression => premKey
          // e.g. mmax(...) AS Cnt → UnresolvedAttribute("Cnt"), picks Cnt
          //premKey is the alias given to the aggregate result, so premKey = UnresolvedAttribute("Cnt")
        }
        println("lastAttr: "+lastAttr)
        //aggregationAttributes redundant, not used, might remove
        aggregationAttributes = Seq(lastAttr)
        println ("aggregation attributes (formally called rest attributes) is: " + aggregationAttributes)
        //to delete this code block (value is not used beyond this code block)

        /* original
        val structFields2 = {
          if (premKey != null)
            p.dropRight(1)
              .map(ua => StructField(ua.asInstanceOf[UnresolvedAttribute].name, IntegerType, nullable = false))  :+
              StructField(premKey.name, DoubleType, nullable = false)
          else p.map(ua => StructField(ua.asInstanceOf[UnresolvedAttribute].name, IntegerType, nullable = false))
        }
        println("struct Fields is ", structFields2)
        */

        //p is: List('Dst, 'Dstt, (mlatest('p),mode=Partial,isDistinct=true), (mmax('Max),mode=Partial,isDistinct=true))
        val structFields = {
          val attributeFields = p.collect { case ua: UnresolvedAttribute => StructField(ua.name, StringType, nullable = false)} //updated IntegerType to StringType
          val aggregateFields = p.collect {
            case agg: AggregateExpression =>
              // Extract the original column name from the aggregate
              val premKeyName = agg.aggregateFunction.children.collectFirst {
                case ua: UnresolvedAttribute => ua.name
              }.getOrElse(agg.aggregateFunction.prettyName)
              println("premKeyName: "+ premKeyName)

              val functionName = agg.aggregateFunction.prettyName.toLowerCase
              println("functionName: " + functionName)

//              val premKeyType = if (functionName == "mlatest") //configuring only mlatest as doubleType
//              {DoubleType} else {IntegerType}
              //println("premKeyType: "+ premKeyType)

              StructField(premKeyName, DoubleType, nullable = false)
              //StructField(premKeyName, premKeyType, nullable = false)
          }
          attributeFields ++ aggregateFields
        }
        println("struct Fields2 is ", structFields)


        // Initializing an empty RDD as the Recursive Table, in order the Analyzer to resolve its attributes
        val schema = StructType(structFields)
        attributes = structFields.map(sf => AttributeReference(sf.name, sf.dataType, nullable = false)())
        val rrdd = rasqlContext.sparkContext.emptyRDD[InternalRow]
        val rdf = rasqlContext.internalCreateDataFrame(t, rrdd, schema).toDF(attributes.map(_.name):_*)
        print("schema is ", schema)
        print("rdf is ", rdf)

        rasqlContext.setRecursiveRDD(t, rrdd)
        rasqlContext.registerDataFrameAsTable(rdf, t)

        println("=== SCHEMA DEBUG ===")
        println("Schema: ${schema.treeString}")
        attributes.foreach { attr =>
          println(s"Attribute: ${attr.name} -> ${attr.dataType} (nullable: ${attr.nullable})")
        }
//
//        // Check if the DataFrame registration is working
//        try {
//          val testQuery = rasqlContext.sql(s"SELECT * FROM cpaths LIMIT 5")
//          println(s"Table $t registered successfully")
//          println(s"Schema from registration: ${testQuery.schema.treeString}")
//        } catch {
//          case e: Exception => println(s"Error accessing table $t: ${e.getMessage}")
//        }
        t
    }

  /* Computing Recursive Select - the base relation (input table) joins with the recursive
   */
  lazy val recursive_select: Parser[Project] =
    SELECT ~> repsep(projection, ",") ~
      (AS ~> expression).? ~
      (FROM   ~> (recursive_subquery | recursive_subquery_opt | recursive_relations)) ~
      (WHERE  ~> expression).? ^^ {
      case p ~ a ~ rr ~ c =>

        println(s"=== RECURSIVE SELECT DEBUG ===")
        println(s"Join condition: $c")
        println(s"Projections: ${p.mkString(", ")}")

        val recRelation = rr._1
        val rel = rr._2

        println(s"Recursive relation: $recRelation")
        println(s"Base relation: $rel")

        // the base table does not change during the iterations, so we instruct to cache it
        val cachedRelation = CacheHint(rel)
//        val joined  = Join(cachedRelation, recRelation, Inner, c)

        //NEW
        //removing cache relation for debugging recursive_subquery (with the cache relation the new subquery is throwing errors)
        // caching the base relation is basically to improve performance as it’s referenced multiple times (as in recursive queries).
        val joined = rel match {
          case _: Project => recRelation
          case _ => Join(cachedRelation, BroadcastHint(recRelation), Inner, c)
        }

        println ("Join condition : "+ c)
        println ("joined is: "+ joined)
        println (" === End of joined ===")
        /* 2 input
        (joined is:'Join Inner, Some(('cpaths.Dst = 'edge.Src))
          :- 'UnresolvedRelation `edge`, None
          +- Subquery cpaths
          +- RecursiveRelation `cpaths`, [Dst#24,Cnt#25]
      )*/
        /* 3 input
        (joined is: 'Join Inner, Some(('cpaths.Dst = 'edge.Src))
          :- 'UnresolvedRelation `edge`, None
          +- Subquery cpaths
          +- RecursiveRelation `cpaths`, [Dst#24,Dummy#25,Cnt#26]
      )*/

        // - Original implementation
        // assign aliases to the projection, according to the target schema of the recursive CTE
        //picks on the 1st attribute, hence replacing this. Doesnt cater for > 2 input attribute
       // val uaAggregationKey = UnresolvedAlias(Alias(p.head, aggregationKey.name)())
        //println("uaAggregationKey = UnresolvedAlias(Alias(p.head, aggregationKey.name)()): "+ uaAggregationKey)
        //(uaAggregationKey = UnresolvedAlias(Alias(p.head, aggregationKey.name)()): unresolvedalias('edge.Dst AS Dst#32))

        val uaGroupingKey: Seq[UnresolvedAlias] = p.take(2).collect{
          case ua: UnresolvedAttribute =>
            val parts = ua.name.split("\\.")
            val simple = parts.last // "Dst"
            val namedExpr = Alias(ua, simple)() //() calls Alias.apply and generates the exprId (#n)
            UnresolvedAlias(namedExpr)
        }
        println("uaGroupingKey = " + uaGroupingKey)
        //uaGroupingKey = List(unresolvedalias('edge3.Dst AS Dst#64), unresolvedalias('edge3.Dstt AS Dstt#65))

//        var restKeys: Seq[UnresolvedAlias] = Seq.empty
//        if (!rel.isInstanceOf[Project]) {
//          //restKeys = p.drop(2).dropRight(2).collect{
//          restKeys = p.drop(4).collect{
//            case ua: UnresolvedAttribute =>
//              val parts = ua.name.split("\\.")
//              val simple = parts.last // "Dst"
//              val namedExpr = Alias(ua, simple)()
//              UnresolvedAlias(namedExpr)
//          }
//        }

        var restKeys: Seq[UnresolvedAlias] = Seq.empty
        if (!rel.isInstanceOf[Project]) {
          restKeys = p.drop(4).map {
            // Case 1: already wrapped as UnresolvedAlias(Alias(..., "YP"))
            case UnresolvedAlias(a: Alias) =>
              // KEEP the Alias so name stays "YP"
              UnresolvedAlias(a)

            // Case 2: already wrapped as Alias(..., "YP")
            case a: Alias =>
              UnresolvedAlias(a)

            // Case 3: plain attribute edge3.Dst -> Dst
            case ua: UnresolvedAttribute =>
              val simple = ua.name.split("\\.").last
              UnresolvedAlias(Alias(ua, simple)())

            // Case 4: window expr with no alias wrapper (rare): give it a deterministic name
            case uwe: UnresolvedWindowExpression =>
              UnresolvedAlias(Alias(uwe, "YP")())   // or better: generate a fresh name if you can’t know it

            case we: WindowExpression =>
              UnresolvedAlias(Alias(we, "YP")())   // or better: generate a fresh name if you can’t know it

            // Case 5: anything else
            case other =>
              UnresolvedAlias(Alias(other, getExpressionName(other))())
          }
        }

        // edge3.Dst, edge3.Dstt, cpaths.p+1.0, cpaths.Max+1.0
        // Extract the actual expression from UnresolvedAlias or Alias
        def extractExpression(aliasExpr: Expression): Expression = aliasExpr match {
          case UnresolvedAlias(alias: Alias) => alias.child
          case alias: Alias => alias.child
          case other => other
        }

        // Extract just the alias name, not the expression
        def extractAliasName(aliasExpr: Expression): String = aliasExpr match {
          case UnresolvedAlias(alias: Alias) => alias.name
          case alias: Alias => alias.name
          case _ =>
            val exprString = aliasExpr.toString
            val dotIndex   = exprString.indexOf(".") + 1
            val spaceIndex = exprString.indexOf(" ", dotIndex) match {
              case -1 => exprString.length
              case i  => i
            }
            exprString.substring(dotIndex, spaceIndex)
        }

        val toProject =
          if (partialPremF != null) {
           //val secondLastExpr = p(p.length - 2)
            //secondLastExpr 'edge3.Max
            val firstFunc = p(2) //3rd element in p
            println("firstFunc: " + firstFunc)
            val funcName1 = extractAliasName(firstFunc)
            val premfunction1 = UnresolvedAlias(Alias(extractExpression(firstFunc), funcName1)())
            //unresolvedalias('edge3.Max AS Max#68)

            /*
            val value = UnresolvedAlias(Alias(p.dropRight(1).last, premKey.name)()) //---incorrect
            println("second Prem Function: "+ value)
            //this is incorrect
            //second Prem Function: unresolvedalias('edge3.Max AS p#67)
            //this is where the problem is coming from
          */

            //val lastExpr = p.last
            //('cpaths.p + 0.01)
            val secondFunc = p(3) //4th element in p
            println("secondFunc: " + secondFunc)
            val funcName2 = extractAliasName(secondFunc)
            val premfunction2 = UnresolvedAlias(Alias(extractExpression(secondFunc), funcName2)())
            //unresolvedalias(('cpaths.p + 0.01) AS p#69)

            /* works as well
            val premfunction2 = UnresolvedAlias(Alias(p.last, premKey.name)())
            println("premfunction2: "+ premfunction2)
            //last Prem Function: unresolvedalias(('cpaths.p + 0.01) AS p#66)
            */

            //original
//            val restKeys = p.drop(1).dropRight(1).zip(aggregationAttributes).map { case (e, ua) => UnresolvedAlias(Alias(e, ua.name)()) } //yields Seq().zip(restAttributes).map { case (e, ua) => UnresolvedAlias(Alias(e, ua.name)())
            //result is = Seq.empty[UnresolvedAlias], so why not just assign this to restKeys
            //val restKeys = Seq.empty[UnresolvedAlias] //updating restkeys to this since it always yields Seq.empty[UnresolvedAlias] KEY
            //uaAggregationKey +: restKeys :+ last //original
            //println(s"toProject - uaAggregationKey1 ++ restKeys :+ last is: ${uaGroupingKey :+ last}")
            //toProject - uaAggregationKey1 ++ restKeys :+ last is: List(unresolvedalias('edge.Dst AS Dst#32), unresolvedalias('cpaths.Cnt AS Cnt#33))
            //(last value: ,unresolvedalias('cpaths.Cnt AS Cnt#38))
            //toProject - uaAggregationKey1 ++ restKeys :+ last is: List(unresolvedalias('edge.Dst AS Dst#36), unresolvedalias('edge.Dummy AS Dummy#37), unresolvedalias('cpaths.Cnt AS Cnt#38))
            (uaGroupingKey :+ premfunction1 :+ premfunction2) ++ restKeys  //new
          }

          else {
            uaGroupingKey ++ restKeys
          }

        Project(toProject, joined)
    }


  /* Joining the Recursive Relation with the other relations
    * The Recursive Relation is always the first.*/
  //...UNION (SELECT edge.Dst, cpaths.Cnt FROM --- cpaths, edge WHERE cpaths.Dst = edge.Src)
  lazy val recursive_relations: Parser[(Subquery, LogicalPlan)] =
  tableIdentifier ~ ("," ~> relation) ^^ {
    case rr ~ rel =>
      // Print each variable for debugging
      println(s"rr: $rr")
      println(s"relation: $rel")
      val recursiveRelation = Subquery(rr.unquotedString, RecursiveRelation(rr, attributes))
      println(s"recursiveRelation: $recursiveRelation")
      println(s"LogicalPlan (rel): $rel")
      (recursiveRelation, rel)
  }


  //!WORKING - For subquery *using the extended version below (didnt use)
  //"WITH recursive cpaths (Dst, mmax AS Cnt) AS (SELECT 1, 1)  UNION (SELECT e.Dst, e.Cnt FROM e, (SELECT edge.Dst, cpaths.Cnt FROM cpaths, edge WHERE cpaths.Dst = edge.Src)) SELECT Dst, Cnt AS CountX FROM cpaths"

  //Project node is a subclass of UnaryNode, which in turn extends LogicalPlan, meaning Project is by extension, a LogicalPlan
  lazy val recursive_subquery_1st: Parser[(Subquery, LogicalPlan)] = {
    //  tableIdentifier ~ ("," ~> ("(" ~> recursive_select <~ ")")) ^^ {
    ("(" ~> recursive_select <~ ")") ~ tableIdentifier ^^ {
      case proj ~ tableIdentifier =>
        // Print each value for debugging purposes
        println(s"tableName: $tableIdentifier")
        println(s"project: $proj")

        val subquery = Subquery(tableIdentifier.unquotedString, proj)
        println(s"subquery: $subquery")
        (subquery, proj)
    }
  }


//extended recursive_subquery - suited for ML regression query
  lazy val recursive_subquery_2nd: Parser[(Subquery, LogicalPlan)] =
  ("(" ~> (
    (WITH ~> tableIdentifier)
      ~ (AS ~> ("(" ~> recursive_select <~ ")"))
      ~ ("," ~> (tableIdentifier ~ (AS ~> ("(" ~> simple_select <~ ")"))))
      ~ ("," ~> (tableIdentifier ~ (AS ~> ("(" ~> simple_select <~ ")"))))
      ~ ("," ~> (tableIdentifier ~ (AS ~> ("(" ~> simple_select <~ ")"))))
      ~ simple_select
    ) <~ ")" )  ~ tableIdentifier ^^ {
    case (((((innerId ~ recSelect) ~ (tableId1 ~ simpleSel1)) ~ (tableId2 ~ simpleSel2)) ~ (tableId3 ~ simpleSel3)) ~ simpleSelFinal) ~ outerId =>

      // Build the subquery
      val subquery1: Subquery = Subquery(innerId.unquotedString, recSelect)
      // rewritten select - resolves the UnresolvedRelation referencing 'e' with innerSubquery.
      //unresolved references to the table alias (like "e"), those references are replaced by the innerSubquery
      val rewrittenSimpleSel1: LogicalPlan = simpleSel1 transform {
        case ur: UnresolvedRelation
          if ur.tableIdentifier.unquotedString == innerId.unquotedString => subquery1
      }
      println(s"subquery1: $rewrittenSimpleSel1")

      val subquery2: Subquery = Subquery(tableId1.unquotedString, rewrittenSimpleSel1)
      val rewrittenSimpleSel2: LogicalPlan = simpleSel2 transform {
        case ur: UnresolvedRelation
          if ur.tableIdentifier.unquotedString == tableId1.unquotedString => subquery2
      }
      println(s"subquery2: $rewrittenSimpleSel2")

      val subquery3: Subquery = Subquery(tableId2.unquotedString, rewrittenSimpleSel2)
      val rewrittenSimpleSel3: LogicalPlan = simpleSel3 transform {
        case ur: UnresolvedRelation
          if ur.tableIdentifier.unquotedString == tableId2.unquotedString => subquery3
      }
      println(s"subquery3: $rewrittenSimpleSel3")

      val subquery4: Subquery = Subquery(tableId3.unquotedString, rewrittenSimpleSel3)
      val rewrittenSimpleSelFinal: LogicalPlan = simpleSelFinal transform {
        case ur: UnresolvedRelation
          if ur.tableIdentifier.unquotedString == tableId3.unquotedString => subquery4
      }
      println(s"subquery4: $rewrittenSimpleSelFinal")

      // Wrap the overall union with the outer alias.
      val outerSubquery: Subquery = Subquery(outerId.unquotedString, rewrittenSimpleSelFinal)
      println(s"outerSubquery: $outerSubquery")

      (outerSubquery, rewrittenSimpleSelFinal)
  }

  // NEW: flexible number of views up to 4
  lazy val viewDef: Parser[(TableIdentifier, Project)] =
    tableIdentifier ~ (AS ~> ("(" ~> simple_select <~ ")")) ^^ {
      case id ~ plan =>
        plan match {
          case p: Project => (id, p)
          case other =>
            sys.error(s"Expected Project in view definition for ${id.unquotedString}, but got: ${other.nodeName}")
        }
    }

  // Parse a comma-separated list of view defs, but enforce size <= 4
  private def Views(views: List[(TableIdentifier, Project)]): List[(TableIdentifier, Project)] = {
    require(views.length <= 4, s"Expected at most 4 views, but got ${views.length}")
    views
  }

  lazy val recursive_subquery: Parser[(Subquery, LogicalPlan)] =
    ("(" ~> (
      (WITH ~> tableIdentifier) ~
        (AS ~> ("(" ~> recursive_select <~ ")")) ~
        (("," ~> rep1sep(viewDef, ",")) ?) ~
        simple_select
      ) <~ ")") ~ tableIdentifier ^^ {

      case (((innerId ~ recSel) ~ viewsOpt) ~ finalSel) ~ outerId =>

        // subquery for the recursive name
        var lastName: String = innerId.unquotedString
        var lastSubq: Subquery = Subquery(lastName, recSel)

        // rewrite each view in order (chain semantics: each view can reference the immediately previous one)
        val views: List[(TableIdentifier, Project)] = viewsOpt.map(Views).getOrElse(Nil)

        views.foreach { case (viewId, viewProj) =>
          val rewrittenView: LogicalPlan = viewProj transform {
            case ur: UnresolvedRelation if ur.tableIdentifier.unquotedString == lastName =>
              lastSubq
          }

          println(s"subquery(${viewId.unquotedString}): $rewrittenView")

          lastName = viewId.unquotedString
          lastSubq = Subquery(lastName, rewrittenView)
        }

        // rewrite the final select against the last view name (or the inner recursive name if no views)
        val rewrittenFinal: LogicalPlan = finalSel transform {
          case ur: UnresolvedRelation if ur.tableIdentifier.unquotedString == lastName =>
            lastSubq
        }

        val outerSubquery: Subquery = Subquery(outerId.unquotedString, rewrittenFinal)
        (outerSubquery, rewrittenFinal)
    }

  lazy val recursive_subquery_opt: Parser[(Subquery, LogicalPlan)] =
    ("(" ~> (
      (WITH ~> tableIdentifier) ~
        (AS ~> ("(" ~> simple_select <~ ")")) ~
        recursive_select
      ) <~ ")") ~ tableIdentifier ^^ {

      case ((innerId ~ innerSel) ~ recSel) ~ outerId =>

        // subquery for the recursive name
        var lastName: String = innerId.unquotedString
        var lastSubq: Subquery = Subquery(lastName, innerSel)

        // rewrite the final select against the last view name (or the inner recursive name if no views)
        val rewrittenFinal: LogicalPlan = recSel transform {
          case ur: UnresolvedRelation if ur.tableIdentifier.unquotedString == lastName =>
            lastSubq
        }

        val outerSubquery: Subquery = Subquery(outerId.unquotedString, rewrittenFinal)
        (outerSubquery, rewrittenFinal)
    }


  //testing simple extended query - didnt use
  lazy val recursive_subquery_single: Parser[(Subquery, LogicalPlan)] =
    ("(" ~> ( (WITH ~> tableIdentifier) ~ (AS ~> ("(" ~> recursive_select <~ ")")) ~ simple_select ) <~ ")" )  ~ tableIdentifier ^^ {
      case ((innerId ~ recSelect) ~ simpleSel) ~ outerId =>
        println(s"Inner tableName: $innerId")
        println(s"project recursive select: $recSelect")
        println(s"simple select: $simpleSel")
        println(s"Outer tableName: $outerId")

//        val innerSubquery: Subquery = Subquery(innerId.unquotedString, recSelect)
//        println(s"innerSubquery: $innerSubquery")

        // resolves the UnresolvedRelation referencing 'e' with innerSubquery.
        //unresolved references to the table alias (like "e"), those references are replaced by the innerSubquery
        val rewrittenSimpleSel: LogicalPlan = simpleSel transform {
          case ur: UnresolvedRelation
            if ur.tableIdentifier.unquotedString == innerId.unquotedString => recSelect
        }
        println(s"rewrittenSimpleSel: $rewrittenSimpleSel")

//        val combinedPlan: LogicalPlan = Union(innerSubquery, rewrittenSimpleSel)
//        println(s"combinedPlan: $combinedPlan")

        // Wrap the union with the outer alias.
        val outerSubquery: Subquery = Subquery(outerId.unquotedString, rewrittenSimpleSel)
        println(s"outerSubquery: $outerSubquery")

//        (outerSubquery, combinedPlan)
        (outerSubquery, rewrittenSimpleSel)
    }

  //initial simple select implementation
  protected lazy val simple_select_initial: Parser[Project] =
    SELECT ~> rep1sep(expression, ",") ~  //testing window function
      (FROM   ~> relations).? ~
      (WHERE  ~> expression).? ^^ {
      case p ~ r ~ f =>
        val base = r.getOrElse(OneRowRelation)
        val withFilter = f.map(Filter(_, base)).getOrElse(base)

        // assign aliases to the projection, according to the target schema of the recursive CTE
        val withProject = Project(p.zip(attributes).map{case (e, ua) => UnresolvedAlias(Alias(e, ua.name)())}, withFilter)
        withProject
    }


  // Alias + Distinct + SortType implementation for simple_select  - working
// parser returns a tuple (projection, Option[alias])
  //i.e returns 'n' 2 tuples
  // (Expression(dst), None), (Expression(cnt), Some(Expression(countX)))
  protected lazy val projectionWithAlias: Parser[(Expression, Option[Expression])] =
  {
    projection ~ opt(AS ~> expression) ^^ {
      case expr ~ optionAlias => (expr, optionAlias)
    }
  }

  protected lazy val simple_select: Parser[Project] =
    SELECT ~>
      DISTINCT.? ~
      rep1sep(projectionWithAlias, ",") ~
      (FROM   ~> relations).? ~
      (WHERE  ~> expression).? ~
      groupByClause.? ~
      havingClause.? ~
      sortType.? ^^ {
      case distinctOpt ~ projList ~ r ~ f ~ groupByOpt ~ havingOpt ~ orderOpt =>

        println(s"=== BASE QUERY DEBUG ===")
        println(s"Projections: ${projList.mkString(", ")}")
        println(s"Expected attributes: ${attributes.map(_.name).mkString(", ")}")

        val base = r.getOrElse(OneRowRelation)
        val withFilter = f.map(Filter(_, base)).getOrElse(base)   //if a WHERE clause exist

        //(A) if Distinct keyword is used, wraps plan in a Distinct class, which will eliminate duplicate rows
        val selectDistinct = if (distinctOpt.isDefined) Distinct(withFilter) else withFilter
//
//        //(B) if Order By is used, return a new plan with Order By applied
//        val optClause = orderOpt.map(fn => fn(selectDistinct)).getOrElse(selectDistinct)

        //(C) Build aliasList for each projectionWithALias:
        val aliasList: List[Option[String]] =
          projList.map {                                              //maps over the projection (tuple list)
            case (_, optionAlias) => optionAlias.map(extractAliasName)  //_ means ignore the first part i.e the expr, focus on optionAlias, extract aliasName if provided
          }

        println("aliasList-: " + aliasList)
        //i.e. aliasList-: List(None, Some(CountX))

        //(D) Compute pIndex: indices where an alias exists.
        val pIndex: List[Int] = projList.zipWithIndex.collect //zips projection with the index
        {
          case ((_, Some(_)), idx) => idx                     // selects only projections that have alias; get the index where the alias is defined
        }
        println("pIndex is - " + pIndex)
        //for aliasList-: List(None, Some(CountX))
        //  pIndex is - List(1)
        //for aliasList: List(Some(DistanceX), None, Some(CountX))
        //pIndex is - List(0,2)

        //(E) Build the final projections using aliasList:
        val finalProjections = projList.zipWithIndex.map { case ((expr, _), idx) =>
          aliasList(idx) match {
            case Some(alias) =>
              // Apply alias if present
              Alias(expr, alias)()
            case None if expr.isInstanceOf[UnresolvedStar] =>
              expr.asInstanceOf[UnresolvedStar]
            case None =>
              // Fall back to the default name from your attributes array
//              UnresolvedAlias(Alias(expr, attributes(idx).name)())

//              println("attribute name: ", expr.toString)
//              UnresolvedAlias(Alias(expr, expr.toString)())
              val aliasName = getExpressionName(expr)
              Alias(expr, aliasName)()
          }
        }

        println("Final projection: " + finalProjections)

//        Project(finalProjections, optClause)

        // If GROUP BY exists, wrap in Aggregate
        groupByOpt match {
          case Some(groupExprs) =>
            // Aggregate expects the "aggregate expressions" (project list) as NamedExpressions
            val agg = Aggregate(groupExprs, finalProjections, selectDistinct)

            // HAVING is applied AFTER aggregation
            val withHaving = havingOpt.map(h => Filter(h, agg)).getOrElse(agg)

            // ORDER BY applies after HAVING (and after projection)
            val ordered = orderOpt.map(fn => fn(withHaving)).getOrElse(withHaving)

            // IMPORTANT: Return Project (as required), projecting aggregate output attrs
            // (Aggregate output are Attributes, which are also NamedExpressions)
            Project(ordered.output, ordered)

          case None =>
            // No GROUP BY: regular Project
            Project(finalProjections, selectDistinct)
        }
    }

//new
  def getExpressionName(expr: Expression): String = expr match {
    case a: Alias => a.name
    case u: UnresolvedAttribute => u.name
    case other => other.nodeName // Fallback for other expression types
  }

  def extractAliasName(expr: Expression): String = expr match {
      case UnresolvedAttribute(nameParts) => nameParts.mkString(".") // For aliases parsed as attributes
      case Literal(name, _) if name.isInstanceOf[String] => name.asInstanceOf[String] // For string literals
      case other => other.toString.trim // Fallback: use the expression's string representation
    }


  /**
   * Parsing PreM Function declaration
   */
  lazy val premFunction: Parser[AggregateExpression] =
    ( (MCOUNT| MMAX | MSUM | MMIN | MLATEST ) ~ (AS ~> expression)) ^^ { case premF ~ e =>

      println(s"=== AGGREGATE FUNCTION DEBUG ===")
      val normalizedFunction = lexical.normalizeKeyword(premF)
      println(s"Function name: $normalizedFunction")
      println(s"Target expression: $e")

      // defining the partial PreM for the partial Aggregation
      partialPremF = lexical.normalizeKeyword(premF) match {
        case "mcount" => AggregateExpression(MCount(e), mode = Partial, isDistinct = true)
        case "msum" => AggregateExpression(MSum(e), mode = Partial, isDistinct = true)
        case "mmin" => AggregateExpression(MMin(e), mode = Partial, isDistinct = true)
        case "mmax" => AggregateExpression(MMax(e), mode = Partial, isDistinct = true)
        case "mlatest" => AggregateExpression(MLatest(e), mode = Partial, isDistinct = true) //new
        case _ => throw new AnalysisException(s"invalid expression $premF")
      }

      // defining the final PreM for the final Aggregation
      finalPremF = lexical.normalizeKeyword(premF) match {
        case "mcount" => AggregateExpression(MCount(e), mode = Complete, isDistinct = true)
        case "msum" => AggregateExpression(MSum(e), mode = Complete, isDistinct = true)
        case "mmin" => AggregateExpression(MMin(e), mode = Complete, isDistinct = true)
        case "mmax" => AggregateExpression(MMax(e), mode = Complete, isDistinct = true)
        case "mlatest" => AggregateExpression(MLatest(e), mode = Complete, isDistinct = true) //new
        case _ => throw new AnalysisException(s"invalid expression $premF")
      }

      // stores it for later
      functionName = lexical.normalizeKeyword(premF)
      premKey = UnresolvedAttribute(e.asInstanceOf[UnresolvedAttribute].name)

      // Validate aggregate expressions
      partialPremF.aggregateFunction match {
        case MMax(expr) => println(s"Partial MMax correctly configured: expr=$expr")
        case other => println(s"ERROR: Partial aggregate is not MMax: ${other.getClass}")
      }

      println(s"=== END AGGREGATE FUNCTION DEBUG ===")

      rasqlContext.setPremF(partialPremF.aggregateFunction)
      partialPremF
    }

  /**
   * get aggregate function, given a string
   */
  def getFunction(e: Expression, f: String): AggregateFunction ={
    f match {
      case "mcount" => MCount(e)
      case "msum" => MSum(e)
      case "mmin" => MMin(e)
      case "mmax" => MMax(e)
      case "mlatest" => MLatest(e)
    }
  }




  /** Regular SQL Parsers  */

  lazy val projection: Parser[Expression] = expression

  lazy val relations: Parser[LogicalPlan] =
    (relation ~ rep1("," ~> relation) ^^ {case r1 ~ joins => joins.foldLeft(r1) { case(lhs, r) => Join(lhs, r, Inner, None) } }
      | relation)

  lazy val relation: Parser[LogicalPlan] =
    tableIdentifier ~ (opt(AS) ~> opt(ident)) ^^ {case tableIdent ~ alias => UnresolvedRelation(tableIdent, alias)}

  lazy val tableIdentifier: Parser[TableIdentifier] =
    (ident <~ ".").? ~ ident ^^ { case maybeDbName ~ tableName => TableIdentifier(tableName, maybeDbName) }

  lazy val sortType: Parser[LogicalPlan => LogicalPlan] =
    (ORDER ~ BY  ~> ordering ^^ { case o => l: LogicalPlan => Sort(o, true, l) } | SORT ~ BY  ~> ordering ^^ { case o => l: LogicalPlan => Sort(o, false, l) } )

  lazy val ordering: Parser[Seq[SortOrder]] = rep1sep(expression ~ direction.? , ",") ^^ {case exps => exps.map(pair => SortOrder(pair._1, pair._2.getOrElse(Ascending)))}

  lazy val direction: Parser[SortDirection] = ASC  ^^^ Ascending | DESC ^^^ Descending

  lazy val expression: Parser[Expression] = orExpression

  lazy val orExpression: Parser[Expression] = andExpression * (OR ^^^ { (e1: Expression, e2: Expression) => Or(e1, e2) })

  lazy val andExpression: Parser[Expression] = notExpression * (AND ^^^ { (e1: Expression, e2: Expression) => And(e1, e2) })

  lazy val notExpression: Parser[Expression] = NOT.? ~ comparisonExpression ^^ { case maybeNot ~ e => maybeNot.map(_ => Not(e)).getOrElse(e) }

  lazy val comparisonExpression: Parser[Expression] =
    ( termExpression ~ ("="  ~> termExpression) ^^ { case e1 ~ e2 => EqualTo(e1, e2) }
      | termExpression ~ ("<"  ~> termExpression) ^^ { case e1 ~ e2 => LessThan(e1, e2) }
      | termExpression ~ ("<=" ~> termExpression) ^^ { case e1 ~ e2 => LessThanOrEqual(e1, e2) }
      | termExpression ~ (">"  ~> termExpression) ^^ { case e1 ~ e2 => GreaterThan(e1, e2) }
      | termExpression ~ (">=" ~> termExpression) ^^ { case e1 ~ e2 => GreaterThanOrEqual(e1, e2) }
      | termExpression ~ ("!=" ~> termExpression) ^^ { case e1 ~ e2 => Not(EqualTo(e1, e2)) }
      | termExpression ~ ("<>" ~> termExpression) ^^ { case e1 ~ e2 => Not(EqualTo(e1, e2)) }
      | termExpression ~ ("<=>" ~> termExpression) ^^ { case e1 ~ e2 => EqualNullSafe(e1, e2) }
      | termExpression ~ NOT.? ~ (BETWEEN ~> termExpression) ~ (AND ~> termExpression) ^^ {
      case e ~ not ~ el ~ eu =>
        val betweenExpr: Expression = And(GreaterThanOrEqual(e, el), LessThanOrEqual(e, eu))
        not.fold(betweenExpr)(f => Not(betweenExpr))
    }
      | termExpression ~ (REGEXP ~> termExpression) ^^ { case e1 ~ e2 => RLike(e1, e2) }
      | termExpression ~ (LIKE   ~> termExpression) ^^ { case e1 ~ e2 => Like(e1, e2) }
      | termExpression ~ (NOT ~ LIKE ~> termExpression) ^^ { case e1 ~ e2 => Not(Like(e1, e2)) }
      | termExpression ~ (IN ~ "(" ~> rep1sep(termExpression, ",")) <~ ")" ^^ {
      case e1 ~ e2 => In(e1, e2)
    }
      | termExpression ~ (NOT ~ IN ~ "(" ~> rep1sep(termExpression, ",")) <~ ")" ^^ {
      case e1 ~ e2 => Not(In(e1, e2))
    }
      | termExpression <~ IS ~ NULL ^^ { case e => IsNull(e) }
      | termExpression <~ IS ~ NOT ~ NULL ^^ { case e => IsNotNull(e) }
      | termExpression
      )

  lazy val termExpression: Parser[Expression] =
    productExpression *
      ( "+" ^^^ { (e1: Expression, e2: Expression) => Add(e1, e2) }
        | "-" ^^^ { (e1: Expression, e2: Expression) => Subtract(e1, e2) }
        )

  lazy val productExpression: Parser[Expression] =
    baseExpression *
      ( "*" ^^^ { (e1: Expression, e2: Expression) => Multiply(e1, e2) }
        | "/" ^^^ { (e1: Expression, e2: Expression) => Divide(e1, e2) }
        | "%" ^^^ { (e1: Expression, e2: Expression) => Remainder(e1, e2) }
        | "&" ^^^ { (e1: Expression, e2: Expression) => BitwiseAnd(e1, e2) }
        | "|" ^^^ { (e1: Expression, e2: Expression) => BitwiseOr(e1, e2) }
        | "^" ^^^ { (e1: Expression, e2: Expression) => BitwiseXor(e1, e2) }
        )

  lazy val baseExpression: Parser[Expression] =
    ( "*" ^^^ UnresolvedStar(None)
      | rep1(ident <~ ".") <~ "*" ^^ { case target => UnresolvedStar(Option(target))}
      | primary
      )

  lazy val primary: PackratParser[Expression] =
    ( caseExpression
      | literal
      | expression ~ ("[" ~> expression <~ "]") ^^{ case base ~ ordinal => UnresolvedExtractValue(base, ordinal) }
      | (expression <~ ".") ~ ident ^^
      { case base ~ fieldName => UnresolvedExtractValue(base, Literal(fieldName)) }
      | "(" ~> expression <~ ")"
      | function
      | dotExpressionHeader
      | signedPrimary
      | "~" ~> expression ^^ BitwiseNot
      | attributeName ^^ UnresolvedAttribute.quoted
      )


  // NEW Group By support
  lazy val groupByClause: Parser[Seq[Expression]] = GROUP ~ BY ~> rep1sep(expression, ",")
  lazy val havingClause: Parser[Expression] = HAVING ~> expression

  //NEW Case When support
  lazy val caseExpression: PackratParser[Expression] =
    (CASE ~> rep1(whenThenClause) ~ (ELSE ~> expression) <~ END) ^^ {
      case whens ~ elseExpr =>
        val flattened: Seq[Expression] = whens.flatMap { case (cond, res) => Seq(cond, res) } :+ elseExpr
        CaseWhen(flattened)
    }
  lazy val whenThenClause: PackratParser[(Expression, Expression)] =
    (WHEN ~> expression) ~ (THEN ~> expression) ^^ { case cond ~ result => (cond, result) }


  //New Window specification support (Partition By, Order By)
  lazy val windowSpec: Parser[WindowSpecDefinition] =
    "(" ~>
      opt(PARTITION ~> BY ~> repsep(expression, ",")) ~
      opt(ORDER ~ BY ~> ordering)  <~
      ")" ^^ {
      case partOpt ~ orderOpt  =>
        WindowSpecDefinition(
          partOpt.getOrElse(Nil), orderOpt.getOrElse(Nil), UnspecifiedFrame
        )
    }

  protected lazy val function: Parser[Expression] = {
    (ident <~ ("(" ~ "*" ~ ")") ^^ { case udfName =>
      if (lexical.normalizeKeyword(udfName) == "count") {
        AggregateExpression(Count(Literal(1)), mode = Complete, isDistinct = false)
      } else {
        throw new AnalysisException(s"invalid expression $udfName(*)")
      }
    }
      //new support for CAST
    | (CAST ~>
      "(" ~> expression ~ ("AS" ~> dataType) <~ ")") ^^ {
      case expr ~ targetType => Cast(expr, targetType)
    }
      | //New --- window‐function case: name(args...) OVER ( ... ) --
      (ident ~ ("(" ~> repsep(expression, ",") <~ ")") ~ (OVER ~> windowSpec)) ^^ {
        case funcName ~ args ~ spec =>
          // wrap a normal UnresolvedFunction into a WindowExpression
          WindowExpression(
            UnresolvedWindowFunction(funcName, args),
            spec
          )
      }

      | ident ~ ("(" ~> repsep(expression, ",")) <~ ")" ^^ { case udfName ~ exprs => UnresolvedFunction(udfName, exprs, isDistinct = false) }

      | ident ~ ("(" ~ DISTINCT ~> repsep(expression, ",")) <~ ")" ^^ { case udfName ~ exprs =>
      lexical.normalizeKeyword(udfName) match {
        case "count" =>
          aggregate.Count(exprs).toAggregateExpression(isDistinct = true)
        case _ => UnresolvedFunction(udfName, exprs, isDistinct = true)
      }
    }
      )
  }


  lazy val dotExpressionHeader: Parser[Expression] = (ident <~ ".") ~ ident ~ rep("." ~> ident) ^^ { case i1 ~ i2 ~ rest => UnresolvedAttribute(Seq(i1, i2) ++ rest) }

  lazy val sign: Parser[String] = ("+" | "-")

  lazy val signedPrimary: Parser[Expression] = sign ~ primary ^^ { case s ~ e => if (s == "-") UnaryMinus(e) else e }

  lazy val literal: Parser[Literal] =
    ( numericLiteral
      | booleanLiteral
      | stringLit ^^ { case s => Literal.create(s, StringType) }
      | NULL ^^^ Literal.create(null, NullType)
      )
  lazy val booleanLiteral: Parser[Literal] =
    ( TRUE ^^^ Literal.create(true, BooleanType)
      | FALSE ^^^ Literal.create(false, BooleanType)
      )
  lazy val attributeName: Parser[String] = acceptMatch("attribute name", {
    case lexical.Identifier(str) => str
    case lexical.Keyword(str) if !lexical.delimiters.contains(str) => str
  })

  lazy val numericLiteral: Parser[Literal] =
    ( integral  ^^ { case i => Literal(toNarrowestIntegerType(i))}
      | sign.? ~ unsignedFloat ^^
      { case s ~ f => Literal(toDecimalOrDouble(s.getOrElse("") + f)) }
      )

  private def toNarrowestIntegerType(value: String): Any = {
    val bigIntValue = BigDecimal(value)

    bigIntValue match {
      case v if bigIntValue.isValidInt => v.toIntExact
      case v if bigIntValue.isValidLong => v.toLongExact
      case v => v.underlying()
    }
  }

  lazy val unsignedFloat: Parser[String] = ( "." ~> numericLit ^^ { u => "0." + u } | elem("decimal", _.isInstanceOf[lexical.DecimalLit]) ^^ (_.chars))

  lazy val integral: Parser[String] = sign.? ~ numericLit ^^ { case s ~ n => s.getOrElse("") + n }

  private def toDecimalOrDouble(value: String): Any = {
    val decimal = BigDecimal(value)
    // TODO: Consider the input literal as Double due to the columns in Double data type of the base relation
    // follow the behavior in MS SQL Server
    // https://msdn.microsoft.com/en-us/library/ms179899.aspx
//    if (value.contains('E') || value.contains('e')) {
      decimal.doubleValue()
//    } else {
//      decimal.underlying()
//    }
  }


  /**
   * Debug method to trace aggregation operations
   */
  //  def debugAggregation(stage: String, keys: Seq[Expression], aggregateExpr: Option[Expression] = None): Unit = {
  //    println(s"=== AGGREGATION DEBUG: $stage ===")
  //    println(s"Grouping expressions: ${keys.map(_.toString).mkString(", ")}")
  //    aggregateExpr.foreach { expr =>
  //      println(s"Aggregate expression: $expr")
  //    }
  //    println(s"=== END $stage ===")
  //  }

}
