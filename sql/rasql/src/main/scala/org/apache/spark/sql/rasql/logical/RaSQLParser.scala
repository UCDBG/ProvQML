package org.apache.spark.sql.rasql.logical

import org.apache.spark.sql.catalyst.analysis.{UnresolvedAlias, UnresolvedAttribute, UnresolvedExtractValue, UnresolvedFunction, UnresolvedRelation, UnresolvedStar}
import org.apache.spark.sql.catalyst.expressions.aggregate._
import org.apache.spark.sql.catalyst.expressions.{Add, Alias, And, Ascending, AttributeReference, BitwiseAnd, BitwiseNot, BitwiseOr, BitwiseXor, Descending, Divide, EqualNullSafe, EqualTo, Expression, GreaterThan, GreaterThanOrEqual, In, IsNotNull, IsNull, LessThan, LessThanOrEqual, Like, Literal, Multiply, Not, Or, RLike, Remainder, SortDirection, SortOrder, Subtract, UnaryMinus, aggregate}
import org.apache.spark.sql.catalyst.plans.Inner
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.util.DataTypeParser
import org.apache.spark.sql.catalyst.{AbstractSparkSQLParser, InternalRow, TableIdentifier}
import org.apache.spark.sql.rasql.RaSQLContext
import org.apache.spark.sql.types._
import org.apache.spark.sql.{AnalysisException, SQLContext}
import org.apache.spark.sql.Dataset

import scala.collection.mutable.ListBuffer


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
  val CAST: Keyword = Keyword("CAST")

  val MMIN: Keyword = Keyword("mmin")
  val MMAX: Keyword = Keyword("mmax")
  val MSUM: Keyword = Keyword("msum")
  val MCOUNT: Keyword = Keyword("mcount")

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
  var aggregationKey: UnresolvedAttribute = _
  var restAttributes: Seq[UnresolvedAttribute] = _


  /** Starts Parsing */
  lazy val rasql: Parser[LogicalPlan] =
    recursive_cte ~
      (AS ~> ( "(" ~> simple_select <~ ")")) ~
      (UNION ~> ("(" ~> (recursive_select) <~ ")")) ~
      simple_select ^^{
      case t ~ base ~ recursive ~ s =>

        rasqlContext.recursiveTable = t
        if(partialPremF != null) {

          // partial aggregate the recursive query
          val aggrKeyUa = Seq(UnresolvedAttribute(aggregationKey.name))
          val recPartialArgr = UnresolvedAlias(Alias(partialPremF, premKey.name)())
          val recPartialAggregate = Aggregate(aggrKeyUa, aggrKeyUa :+ recPartialArgr, Subquery("RR", recursive))

          // partial aggregate the base query
          val basePremKey = base.projectList.last
          val basePartialAgr = AggregateExpression(getFunction(basePremKey, functionName), mode = Partial, isDistinct = true)
          val basePartialAgrAliased = UnresolvedAlias(Alias(basePartialAgr, premKey.name)())
          val basePartialAggregate = Aggregate(aggrKeyUa, aggrKeyUa :+ basePartialAgrAliased, base)

          // Recursive Aggregation
          val ra = RecursiveAggregate(t, basePartialAggregate, recPartialAggregate)

          // Final Aggregation (not partial) to the results after recursive aggregate
          val finalAggregation = UnresolvedAlias(Alias(finalPremF, premKey.name)())
          val raMA = Aggregate(aggrKeyUa, aggrKeyUa :+ finalAggregation, Subquery(t + "_RA", ra))

          // After initializing the Recursive CTE we apply the select query
          val w = With(s, Map(t -> Subquery(t, raMA)))
          w
        }
        else {
          // Similar but for cases we don't have a PreM (like in REACH)
          val recAggrKey = UnresolvedAttribute(aggregationKey.name)
          val recAggregateArgs = Seq(UnresolvedAlias(Alias(recAggrKey, aggregationKey.name)()))
          val recAggregate = Aggregate(Seq(recAggrKey), recAggregateArgs, Subquery("RR", recursive))
          val recursiveMAPartitioned =  RepartitionByExpression(Seq(recAggrKey), recAggregate, Option(rasqlContext.partitions))

          val basePartitionKey = UnresolvedAttribute(attributes.head.name)
          val baseMAPartitioned =  RepartitionByExpression(Seq(basePartitionKey), base, Option(rasqlContext.partitions))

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
        // setting main attributes
        aggregationKey = p.head.asInstanceOf[UnresolvedAttribute]
        restAttributes = p.drop(1).asInstanceOf[Seq[UnresolvedAttribute]]
        val structFields =
          if (premKey != null)
            p.dropRight(1)
              .map(ua => StructField(ua.asInstanceOf[UnresolvedAttribute].name, IntegerType, nullable = false))  :+
              StructField(premKey.name, IntegerType, nullable = false)
          else p.map(ua => StructField(ua.asInstanceOf[UnresolvedAttribute].name, IntegerType, nullable = false))

        // Initializing an empty RDD as the Recursive Table, in order the Analyzer to resolve its attributes
        val schema = StructType(structFields)
        attributes = structFields.map(sf => AttributeReference(sf.name, sf.dataType, nullable = false)())
        val rrdd = rasqlContext.sparkContext.emptyRDD[InternalRow]
        val rdf = rasqlContext.internalCreateDataFrame(t, rrdd, schema).toDF(attributes.map(_.name):_*)

        rasqlContext.setRecursiveRDD(t, rrdd)
        rasqlContext.registerDataFrameAsTable(rdf, t)
        t
    }


  /* Computing Recursive Select - the base relation (input table) joins with the recursive
   */
  lazy val recursive_select: Parser[Project] =
    SELECT ~> repsep(projection, ",") ~
      (AS ~> expression).? ~
      (FROM   ~> (recursive_subquery | recursive_relations)) ~ //(FROM   ~> recursive_relations | sub_recursive_relations) subquery could be defined here
      (WHERE  ~> expression).? ^^ {
      case p ~ a ~ rr ~ c =>
        val recRelation = rr._1
        val rel = rr._2

        // the base table does not change during the iterations, so we instruct to cache it
        val cachedRelation = CacheHint(rel)
        val joined  = Join(cachedRelation, recRelation, Inner, c)

        // - Original implementation
        // assign aliases to the projection, according to the target schema of the recursive CTE
        val uaAggregationKey = UnresolvedAlias(Alias(p.head, aggregationKey.name)())
        val toProject =
          if (partialPremF != null) {
            val last = UnresolvedAlias(Alias(p.last, premKey.name)())
            val restKeys = p.drop(1).dropRight(1)
              .zip(restAttributes).map{ case (e, ua) => UnresolvedAlias(Alias(e, ua.name)())}
            uaAggregationKey +: restKeys :+ last
          }
          else {
            val restKeys = p.drop(1).zip(restAttributes).map{ case (e, ua) => UnresolvedAlias(Alias(e, ua.name)())}
            uaAggregationKey +: restKeys
          }

        Project(toProject, joined)
    }




  /*
  //original code for recursive relations
   */
  /* Joining the Recursive Relation with the other relations
    * The Recursive Relation is always the first.*/
  lazy val recursive_relations: Parser[(Subquery, LogicalPlan)] =
    tableIdentifier ~ ("," ~> relation)^^ {
      case rr ~ rel =>
        val recursiveRelation = Subquery(rr.unquotedString, RecursiveRelation(rr, attributes))
        (recursiveRelation, rel)
    }

  lazy val recursive_subqueryy: Parser[(Subquery, LogicalPlan)] =
    (("(" ~> recursive_select <~ ")") ~ (AS ~> ident)) ^^ {
      case query ~ alias =>
        println("Alias table name: " + alias)
        val sub: LogicalPlan = UnresolvedRelation(TableIdentifier(alias))
        (Subquery(alias, query), sub)
    }




  //convert LogicalPlan to SQL string.
  def planToSQLz(plan: LogicalPlan): String = {
    plan.toString
  }
  /*current subquery: (select Dst, Cnt from cpath, edge where Dst = Src)
Equivalent: with sub1 as (select Dst, Cnt from cpath, edge where Dst = Src) select Dst, Cnt from sub1;
*/
  //make the code header as Equivalent: with sub1 as (select Dst, Cnt from cpath, edge where Dst = Src) select Dst, Cnt from sub1;
  //with ident AS (recursive_select) (see recursive_cte)
  lazy val recursive_subqueryz: Parser[(Subquery, LogicalPlan)] = {
    (("(" ~> recursive_select <~ ")") ~ (AS ~> expression)) ^^ {
      case subQuery ~ aliasExpr =>
        // Convert the alias expression to a String.
        val aliasStr: String = extractAliasName(aliasExpr)
        println("Alias table name: " + aliasStr)

        // Convert the subquery LogicalPlan to a SQL string.
        val subPlanSQL: String = planToSQLz(subQuery)
        println("Original SQL from subquery: " + subPlanSQL)

        // Wrap the generated SQL into a WITH clause so that it starts with "WITH".
        // This forces the SQL string to be valid for rasqlContext.sql.
        //WITH recursive cpaths (Dst, mmax AS Cnt) AS (SELECT 1, 1)
        val sqlString: String = s"WITH RECURSIVE $aliasStr (Dst, mmax AS Cnt) AS ($subPlanSQL) SELECT * FROM $aliasStr"
        println("Modified SQL for subquery: " + sqlString)
        //WITH aliasStr AS (subPlanSQL) SELECT * FROM aliasStr

        // Execute the SQL to obtain a DataFrame.
        //problem is here
        val df = rasqlContext.sql(sqlString)

        // Register the DataFrame as a temporary table under the alias.
        rasqlContext.registerDataFrameAsTable(df, aliasStr)

        // Create an UnresolvedRelation that references the registered table.
        val sub: LogicalPlan = UnresolvedRelation(TableIdentifier(aliasStr))
        println("Subquery table data: " + sub)

        // Return a tuple: first element is a Subquery wrapping the original subQuery with the alias,
        // second element is the registered table referenced as an UnresolvedRelation.
        (Subquery(aliasStr, subQuery), sub)
    }
  }

  // A testing helper: if the plan is a Project, return a hardcoded valid SQL string.
  // In production, you must implement a proper conversion from LogicalPlan to SQL.
  def planToSQL(plan: LogicalPlan): String = plan match {
    case _: Project =>
      "SELECT edge.Dst, cpaths.Cnt FROM cpaths, edge WHERE cpaths.Dst = edge.Src"
    case _ =>
      plan.toString
  }
//Equivalent: with sub1 as (select Dst, Cnt from cpath, edge where Dst = Src) select Dst, Cnt from sub1;
  lazy val recursive_subqueryxxx: Parser[(Subquery, LogicalPlan)] =
    (("(" ~> recursive_select <~ ")") ~ (AS ~> ident)) ^^ {
      case query ~ alias =>
        println("Alias table name: " + alias)
        // Use our helper to get a valid SQL string.
        val sqlString: String = s"WITH RECURSIVE $alias (Dst, mmax AS Cnt) AS (${planToSQL(query)}) SELECT * FROM $alias"
        println("Modified SQL for subquery: " + sqlString)
        // Execute the SQL string to produce a DataFrame.
        val df = rasqlContext.sql(sqlString) //BREAKING HERE
        println("df: " + df)

        // Register the DataFrame as a temporary table under the alias.
        rasqlContext.registerDataFrameAsTable(df, alias)
        // Create an UnresolvedRelation that references the registered table.
        val sub: LogicalPlan = UnresolvedRelation(TableIdentifier(alias))
        println("Subquery table data: " + sub)
        // Return a tuple:
        // - First element: a Subquery wrapping the original query with the alias.
        // - Second element: the table reference.
        (Subquery(alias, query), sub)
    }
  lazy val recursive_subquery: Parser[(Subquery, LogicalPlan)] =
    "(" ~> recursive_select <~ ")" ^^ { selectPlan =>
      selectPlan match {
        case Project(_, Join(recursiveTable: UnresolvedRelation, normalTable: UnresolvedRelation, _, _)) =>
          recursiveTable match {
            case UnresolvedRelation(tableId, _) =>
              // Use the extracted table identifier (tableId) in place of the unresolved relation.
              val recursiveSubquery = Subquery(tableId.unquotedString, RecursiveRelation(tableId, attributes))
              (recursiveSubquery, normalTable)
            case _ =>
              sys.error("Expected recursive relation to be an UnresolvedRelation")
          }
        case _ =>
          sys.error("The SELECT does not have the expected structure with two relations in the FROM clause")
      }
    }



  /*
val schema = StructType(structFields)
attributes = structFields.map(sf => AttributeReference(sf.name, sf.dataType, nullable = false)())
val rrdd = rasqlContext.sparkContext.emptyRDD[InternalRow]
val rdf = rasqlContext.internalCreateDataFrame(t, rrdd, schema).toDF(attributes.map(_.name):_*)

rasqlContext.setRecursiveRDD(t, rrdd)
rasqlContext.registerDataFrameAsTable(rdf, t)
t*/


  //works for the table not select query
  //not using yet
  lazy val recursive_relationsd: Parser[(Subquery, LogicalPlan)] =
    tableIdentifier ~ ("," ~> (relation.map(Left(_))) | ("(" ~> recursive_select <~ ")").map(Right(_)) ) ^^ {
      case rr ~ rel =>
        val recursiveRelation = Subquery(rr.unquotedString, RecursiveRelation(rr, attributes))
        rel match {
          case Left(rel) => (recursiveRelation, rel)
          case Right(recursiveSelect) => (recursiveRelation, recursiveSelect)
        }
    }




  //This does not throw errros (first run)
  //works for selecting from 2 tables (like the original)
  //debugging now to make it work for selecting 'FROM (SELECT from cpaths, SELECT Src, Dst FROM edge) AS e'
  //subquery - recursive relation, LogicalPlan - table or subquery
  //-tableidentofoercasuing issues from the start so cant do OR when table identofoer is looking for ,
  lazy val recursive_relationsf: Parser[(Subquery, LogicalPlan)] =
    tableIdentifier ~ ("," ~> (
      relation.map(Left(_)) |
        (("(" ~> recursive_select <~ ")") ~ (AS ~> expression)).map {
          case subQuery ~ alias => Right((subQuery, alias))
        }
      )) ^^ {
      case rr ~ rel =>
        // Create the recursive relation from the first table identifier (e.g. "cpaths")
        val recursiveRelation: Subquery = Subquery(rr.unquotedString, RecursiveRelation(rr, attributes))
        rel match {
          // Case 1: The second relation is a normal table.
        //calls the relation parser, which parses a regular table (e.g., edge).
        //The result is wrapped in a Left to indicate it is a normal relation.
          case Left(rel) =>
            println("table data: " + rel) // Print the relation
            //printed: table data: 'UnresolvedRelation `edge`, None
        (recursiveRelation, rel)

          // Case 2: The second relation is a subquery with an alias.
          case Right((subQuery, aliasExpr)) =>
            // Convert the alias expression into a String.
            val aliasStr: String = extractAliasName(aliasExpr)
            println("alias table name: " + aliasStr)
            // Register as a table

            val sqlString: String = subQuery.toString
            println("SQL for subquery: " + sqlString)

            val df = rasqlContext.sql(subQuery.toString) //executes via rasqlContext.sql to produce a DataFrame
            rasqlContext.registerDataFrameAsTable(df, aliasStr) //register DataFrame as a temporary table with the alias name
            val sub: LogicalPlan = UnresolvedRelation(TableIdentifier(aliasStr)) // create an UnresolvedRelation that references the registered table
            println("Subquery table data: " + sub)
            (recursiveRelation, sub)

        }
    }






  //NEW
  //Defining recursive CTE without the aggregation
  //using simple_select was throwing stack overflow error
  //using recursive_select instead of simple_select because the query header already has recursion defined and
  // there needs to be a recursive condition breaker, which is handled already by recursive_select

  //throwing errors - for recursive_select to work, it needs a recursive header
  lazy val recursive_cte_no_aggregation: Parser[String] =
    (WITH ~> ident) ~ (AS ~> ("(" ~> recursive_select <~ ")")) ^^ {
      case t ~ _ =>
        t // return the CTE name, no need to process recursive_select here
    }



  /*
      //original simple_select_implementation
      protected lazy val simple_select: Parser[Project] =
      SELECT ~> rep1sep(projection, ",") ~
        //(AS ~> expression ).? ~
        rep((AS ~> expression)).? ~  // Capture multiple aliases
        (FROM   ~> relations).? ~
        (WHERE  ~> expression).? ^^ {
        case p ~ a ~ r ~ f =>
          val base = r.getOrElse(OneRowRelation)
          val withFilter = f.map(Filter(_, base)).getOrElse(base)
          // assign aliases to the projection, according to the target schema of the recursive CTE
          val withProject = Project(p.zip(attributes).map{case (e, ua) => UnresolvedAlias(Alias(e, ua.name)())}, withFilter) //original code
          withProject
      }
  */

  // WORKING simple_select with Alias implementation
// parser returns a tuple (projection, Option[alias])
  //i.e returns 'n' 2 tuples
  // (Expression(dst), None), (Expression(cnt), Some(Expression(countX)))
  protected lazy val projectionWithAlias: Parser[(Expression, Option[Expression])] =
  {
  projection ~ opt(AS ~> expression) ^^ {
    case expr ~ optionAlias => (expr, optionAlias)}
  }

  protected lazy val simple_select: Parser[Project] =
    SELECT ~> rep1sep(projectionWithAlias, ",") ~
      (FROM   ~> relations).? ~
      (WHERE  ~> expression).? ^^ {
      case projList ~ r ~ f =>
        val base = r.getOrElse(OneRowRelation)
        val withFilter = f.map(Filter(_, base)).getOrElse(base)   //if a WHERE clause exist

        // (A) Build aliasList for each projectionWithALias:
        val aliasList: List[Option[String]] =
          projList.map {                                              //maps over the projection (tuple list)
          case (_, optionAlias) => optionAlias.map(extractAliasName)  //_ means ignore the first part i.e the expr, focus on optionAlias, extract aliasName if provided
        }
        println("aliasList-: " + aliasList)
        //i.e. aliasList-: List(None, Some(CountX))


        // (B) Compute pIndex: indices where an alias exists.
        val pIndex: List[Int] = projList.zipWithIndex.collect //zips projection with the index
        {
          case ((_, Some(_)), idx) => idx                     // selects only projections that have alias; get the index where the alias is defined
        }
        println("pIndex is - " + pIndex)
        //for aliasList-: List(None, Some(CountX))
            //  pIndex is - List(1)
        //for aliasList: List(Some(DistanceX), None, Some(CountX))
            //pIndex is - List(0,2)


        // (C) Build the final projections using aliasList:
        val finalProjections = projList.zipWithIndex.map { case ((expr, _), idx) =>
          aliasList(idx) match {
            case Some(alias) =>
              // Apply alias if present
              UnresolvedAlias(Alias(expr, alias)())
            case None =>
              // Fall back to the default name from your attributes array
              UnresolvedAlias(Alias(expr, attributes(idx).name)())
          }
        }
        Project(finalProjections, withFilter)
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
    ( (MCOUNT| MMAX | MSUM | MMIN ) ~ (AS ~> expression)) ^^ { case premF ~ e =>

      // defining the partial PreM for the partial Aggregation
      partialPremF = lexical.normalizeKeyword(premF) match {
        case "mcount" => AggregateExpression(MCount(e), mode = Partial, isDistinct = true)
        case "msum" => AggregateExpression(MSum(e), mode = Partial, isDistinct = true)
        case "mmin" => AggregateExpression(MMin(e), mode = Partial, isDistinct = true)
        case "mmax" => AggregateExpression(MMax(e), mode = Partial, isDistinct = true)
        case _ => throw new AnalysisException(s"invalid expression $premF")
      }

      // defining the final PreM for the final Aggregation
      finalPremF = lexical.normalizeKeyword(premF) match {
        case "mcount" => AggregateExpression(MCount(e), mode = Complete, isDistinct = true)
        case "msum" => AggregateExpression(MSum(e), mode = Complete, isDistinct = true)
        case "mmin" => AggregateExpression(MMin(e), mode = Complete, isDistinct = true)
        case "mmax" => AggregateExpression(MMax(e), mode = Complete, isDistinct = true)
        case _ => throw new AnalysisException(s"invalid expression $premF")
      }

      // stores it for later
      functionName = lexical.normalizeKeyword(premF)
      premKey = UnresolvedAttribute(e.asInstanceOf[UnresolvedAttribute].name)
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
    ( literal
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

  protected lazy val function: Parser[Expression] =
    ( ident <~ ("(" ~ "*" ~ ")") ^^ { case udfName =>
      if (lexical.normalizeKeyword(udfName) == "count") {
        AggregateExpression(Count(Literal(1)), mode = Complete, isDistinct = false)
      } else {
        throw new AnalysisException(s"invalid expression $udfName(*)")
      }
    }
      | ident ~ ("(" ~> repsep(expression, ",")) <~ ")" ^^
      { case udfName ~ exprs => UnresolvedFunction(udfName, exprs, isDistinct = false) }
      | ident ~ ("(" ~ DISTINCT ~> repsep(expression, ",")) <~ ")" ^^ { case udfName ~ exprs =>
      lexical.normalizeKeyword(udfName) match {
        case "count" =>
          aggregate.Count(exprs).toAggregateExpression(isDistinct = true)
        case _ => UnresolvedFunction(udfName, exprs, isDistinct = true)
      }
    }
      )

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
    // follow the behavior in MS SQL Server
    // https://msdn.microsoft.com/en-us/library/ms179899.aspx
    if (value.contains('E') || value.contains('e')) {
      decimal.doubleValue()
    } else {
      decimal.underlying()
    }
  }

}