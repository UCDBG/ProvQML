package org.apache.spark.sql.rasql;

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.FunctionRegistry
import org.apache.spark.sql.catalyst.analysis.FunctionRegistry.FunctionBuilder
import org.apache.spark.sql.catalyst.expressions.ExpressionInfo
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateFunction
import org.apache.spark.sql.execution.ui.SQLListener
import org.apache.spark.sql.execution.{CacheManager, SparkSQLParser}
import org.apache.spark.sql.rasql.logical._
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.{DataFrame, SQLContext}
import org.apache.spark.{HashPartitioner, Logging, SparkContext}
import org.apache.spark.sql.hive.HiveContext
import org.apache.spark.sql.catalyst.analysis.Analyzer


/**
 * RaSQL Context: From here everything starts.
 * Defines RaSQL parser, Analyzer, Planner, recursive RDD, monotonic functions, etc
 *
 * @param sparkContext  sparkContext
 * @param cacheManager  cacheManager
 * @param listener      listener
 * @param isRootContext isRootContext
 */

class RaSQLContext(@transient override val sparkContext: SparkContext,
                   @transient override val cacheManager: CacheManager,
                   @transient override val listener: SQLListener,
                   override val isRootContext: Boolean)
  extends HiveContext(sparkContext)
    with Serializable
    with Logging {

    self => def this(sparkContext: SparkContext) = { this(sparkContext, new CacheManager, SQLContext.createListenerAndUI(sparkContext), true)}

    /** PARSER, ANALYZER, PLANNER */
    @transient
    protected[sql] override val sqlParser = new SparkSQLParser(RaSQLParser.parse)


    //Commenting out, to inherit HiveContext/Catalyst’s analyzer for window function
    // @transient
    //  override lazy val analyzer: Analyzer = new Analyzer(catalog, functionRegistry, conf) {}


    //override val planner: RaSQLPlanner = new RaSQLPlanner(this)
    //requires planner to extend HiveStrategies.
    //Problem because HiveStrategies is a private trait in the Hive folder and rasql folder is not in Hive Folder so cannot access HiveStrategies
    //instead of overidding planner, add the rasqlplanner planning rules into the existing HiveContext planner
    @transient
    private val raSqlPlanner = new RaSQLPlanner(this)
    experimental.extraStrategies = raSqlPlanner.strategies.toList ++ experimental.extraStrategies
    // sparks experimental.extraStrategies allows extra strategies to be injected into the query planner at runtime.


    /** PARTITIONS ORIENTED */
    var partitions: Int = this.sparkContext.getConf.get("spark.default.parallelism").toInt

    val hashPartitioner: HashPartitioner = new HashPartitioner(partitions)

    /** RECURSIVE RDD ORIENTED  */
    val relationCatalog: RelationCatalog = RelationCatalog()

    var recursiveTable: String = _

    /**
     * Create a Dataframe and store it in relation catalog
     * @param name      name
     * @param rdd       rdd
     * @param schema    schema
     * @return
     */
    def internalCreateDataFrame(name: String, rdd: RDD[InternalRow], schema: StructType): DataFrame = {
        relationCatalog.addRelation(name, schema, rdd)
        internalCreateDataFrame(rdd, schema)
    }

    /**
     *  Store the recursive RDD in the catalog, which will be update after each iteration
     * @param name name
     * @param rdd  rdd
     */
    def setRecursiveRDD(name: String, rdd: RDD[InternalRow]): Unit = {
        relationCatalog.setRDD(name, rdd)
    }

    /**
     * return a stored RDD (mostly the recursive)
     * @param name  name
     * @return      an rdd
     */
    def getRDD(name: String): RDD[InternalRow] = {
        val relationInfo = relationCatalog.getRelationInfo(name)
        if (relationInfo != null)
            relationInfo.rdd
        else null
    }

    /**
     * Stores the Pre-Map Function
     * RaSQL Context instructs inner structures for which function to apply
     */
    var preMapF: PreMapFunction = MMin
    def setPremF(f: AggregateFunction): Unit =
        preMapF = f match {
            case logical.MMax(_) => MMax
            case logical.MMin(_) => MMin
            case logical.MSum(_) => MSum
            case logical.MCount(_) => MCount
            case logical.MLatest(_) => MLatest
        }

    /**
     * Declaring monotonic Functions
     */
    @transient
    val mmin: (String, (ExpressionInfo, FunctionBuilder)) = FunctionRegistry.expression[MMin](name="mmin")
    functionRegistry.registerFunction("mmin", info = mmin._2._1, builder = mmin._2._2)

    @transient
    val mmax: (String, (ExpressionInfo, FunctionBuilder)) = FunctionRegistry.expression[MMax](name="mmax")
    functionRegistry.registerFunction("mmax", info = mmax._2._1, builder = mmax._2._2)

    @transient
    val msum: (String, (ExpressionInfo, FunctionBuilder)) = FunctionRegistry.expression[MSum](name="msum")
    functionRegistry.registerFunction("msum", info = msum._2._1, builder = msum._2._2)

    @transient
    val mcount: (String, (ExpressionInfo, FunctionBuilder)) = FunctionRegistry.expression[MCount](name="mcount")
    functionRegistry.registerFunction("mcount", info = mcount._2._1, builder = mcount._2._2)

    //new
    @transient
    val mlatest: (String, (ExpressionInfo, FunctionBuilder)) = FunctionRegistry.expression[MLatest](name="mlatest")
    functionRegistry.registerFunction("mlatest", info = mlatest._2._1, builder = mlatest._2._2)

}

