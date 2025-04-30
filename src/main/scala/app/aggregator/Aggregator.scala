package app.aggregator

import org.apache.spark.{HashPartitioner, SparkContext}
import org.apache.spark.rdd.RDD
import org.apache.spark.storage.StorageLevel.MEMORY_AND_DISK

/**
 * Class for computing the aggregates
 *
 * @param sc The Spark context for the given application
 */
class Aggregator(sc: SparkContext) extends Serializable {

  private var state = null
  private var partitioner = null

  private var aggregate: RDD[(String, (Double, List[String]))] = null

  /**
   * Use the initial ratings and titles to compute the average rating for each title.
   * The average rating for unrated titles is 0.0
   *
   * @param ratings The RDD of ratings in the file
   *        format: (user_id: Int, title_id: Int, old_rating: Option[Double], rating: Double, timestamp: Int)
   * @param title   The RDD of titles in the file
   */
  def init(
            ratings: RDD[(Int, Int, Option[Double], Double, Int)],
            title: RDD[(Int, String, List[String])]
          ): Unit = {

    aggregate = ratings
      .map( (userId, titleId, option, rating, timestamp) => (titleId, (userId, rating, timestamp, 1)) )
      .reduceByKey((a, b) => (a._1, a._2 + b._2, a._3, a._4 + b._4)) // (_(unused), SumOfGrades, _(unused) , countNumberOfGrades)
      .map((titleId, agg) => (titleId, agg._2 / agg._4)) //After this we have : (Id, AverageGrade)
      .join( title
        .map((id, title, genres) => (id, (title, genres)) )) //Join with titles and genres.
      .map((a, b) =>  (b._2._1, (b._1, b._2._2))) // mapping to have (Title, (rating, genres))


  }

  /**
   * Return pre-computed title-rating pairs.
   *
   * @return The pairs of titles and ratings
   */
  def getResult(): RDD[(String, Double)] = {
    aggregate.map((title, avgAndGenres) => (title, avgAndGenres._1))
  }

  /**
   * Compute the average rating across all (rated titles) that contain the
   * given keywords.
   *
   * @param keywords A list of keywords. The aggregate is computed across
   *                 titles that contain all the given keywords
   * @return The average rating for the given keywords. Return 0.0 if no
   *         such titles are rated and -1.0 if no such titles exist.
   */
  def getKeywordQueryResult(keywords: List[String]): Double = {
    val avg_And_Count = aggregate.aggregate((0.0, 0))((tuple, agg) =>
      if (keywords.forall(item => (agg._1 :: agg._2._2).exists(a => a.equals(item) || a.contains(item)))) {
        (tuple._1 + agg._2._1, tuple._2 + 1)
      } else {
        tuple
      },
      (tupleA, tupleB) => (tupleA._1 + tupleB._1, tupleA._2 + tupleB._2)
    )

    if (avg_And_Count._2 == 0) {
      -1.0
    } else {
      avg_And_Count._1 / avg_And_Count._2
    }
  }

  /**
   * Use the "delta"-ratings to incrementally maintain the aggregate ratings
   *
   *  @param delta Delta ratings that haven't been included previously in aggregates
   *        format: (user_id: Int, title_id: Int, old_rating: Option[Double], rating: Double, timestamp: Int)
   */
  def updateResult(delta_ : Array[(Int, Int, Option[Double], Double, Int)]): Unit = ???
}
