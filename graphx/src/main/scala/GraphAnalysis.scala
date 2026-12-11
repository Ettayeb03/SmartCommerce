package smartcommerce

import org.apache.spark.graphx.{Edge, Graph, VertexId}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

object GraphAnalysis {
  def main(args: Array[String]): Unit = {
    require(args.length == 2, "Usage: GraphAnalysis <parquet-entree> <dossier-sortie>")
    val spark = SparkSession.builder.appName("SmartCommerce GraphX")
      .master(sys.env.getOrElse("SPARK_MASTER", "local[*]"))
      .config("spark.driver.bindAddress", "127.0.0.1")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", sys.env.getOrElse("SPARK_SHUFFLE_PARTITIONS", "16"))
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    import spark.implicits._

    def save(df: DataFrame, name: String): Unit =
      df.write.mode("errorifexists").option("header", "true").csv(s"${args(1)}/$name")

    try {
      val purchases = spark.read.parquet(args(0))
        .select("order_id", "customer_id", "product_id", "quantity")
        .filter($"quantity" > 0).cache()
      val clients = purchases.where($"customer_id".isNotNull).select(concat(lit("C:"), $"customer_id").as("label"))
      val products = purchases.select(concat(lit("P:"), $"product_id").as("label"))
      val vertices = clients.union(products).distinct()
        .as[String].rdd.zipWithUniqueId().map { case (label, id) => (id, label) }.cache()
      val labels = vertices.toDF("id", "label")
      val links = purchases.where($"customer_id".isNotNull)
        .groupBy("customer_id", "product_id").agg(sum($"quantity").cast("long").as("weight"))
        .select(concat(lit("C:"), $"customer_id").as("origin"),
          concat(lit("P:"), $"product_id").as("target"), $"weight")
      val indexed = links
        .join(labels.withColumnRenamed("label", "origin").withColumnRenamed("id", "src"), Seq("origin"))
        .join(labels.withColumnRenamed("label", "target").withColumnRenamed("id", "dst"), Seq("target"))
        .select($"src", $"dst", $"weight").as[(Long, Long, Long)].rdd
      val undirected = indexed.flatMap { case (src, dst, weight) =>
        Iterator(Edge(src, dst, weight), Edge(dst, src, weight))
      }
      val graph = Graph(vertices, undirected, "").cache()
      val degree = graph.outDegrees.toDF("id", "degree")
      val ranks = graph.staticPageRank(15).vertices.toDF("id", "pagerank")
      val components = graph.connectedComponents().vertices.toDF("id", "component")
      val weightedDegree = graph.aggregateMessages[Long](ctx => ctx.sendToSrc(ctx.attr), _ + _)
        .toDF("id", "weighted_degree")
      save(labels.join(degree, Seq("id"), "left").join(ranks, Seq("id"), "left")
        .join(components, Seq("id"), "left").join(weightedDegree, Seq("id"), "left")
        .na.fill(0, Seq("degree", "weighted_degree")), "vertices")
      save(links, "edges")

      val basket = purchases.select("order_id", "product_id").distinct()
      val pairs = basket.alias("a").join(basket.alias("b"),
        $"a.order_id" === $"b.order_id" && $"a.product_id" < $"b.product_id")
        .groupBy($"a.product_id".as("product_a"), $"b.product_id".as("product_b"))
        .agg(count(lit(1)).as("baskets"))
      save(pairs, "co_purchase")
    } finally spark.stop()
  }
}
