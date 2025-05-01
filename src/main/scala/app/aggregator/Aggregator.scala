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

  // After init, will become a mapping of (id, (Title, SumOfRatings, NumberOfRatings, genres))
  private var aggregate: RDD[(Int, (String, Double, Int, List[String]))] = null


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
      .map((titleId, agg) => (titleId, (agg._2, agg._4))) //After this we have : (Id, SumOfGrades, NumberOfGrades)
      .fullOuterJoin(title
        .map((id, title, genres) => (id, (title, genres)) )) //Join with titles and genres.
      .map((a, b) =>
        val sumOfGrade = if (b._1.isDefined) b._1.get._1 else 0.0
        val numberOfRatings = if (b._1.isDefined) b._1.get._2 else 0
        (a, (b._2.get._1, sumOfGrade, numberOfRatings, b._2.get._2))) // mapping to have (Id, (Title, SumOfRating, NumberOfRatings, genres))
  }

  /**
   * Return pre-computed title-rating pairs.
   *
   * @return The pairs of titles and ratings
   */
  def getResult(): RDD[(String, Double)] = {
    //GCG = (Sum Of grades, Number of grades, list of Genres)
    aggregate.map((id, agg) =>
      if (agg._3 != 0) {
        (agg._1, agg._2 / agg._3)
      } else {
        (agg._1, 0.0)
      })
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
      if (keywords.forall(item => (agg._2._1 :: agg._2._4).exists(a => a.equals(item) || a.contains(item)))) {
        val avg = if (agg._2._3 != 0) (agg._2._2 / agg._2._3) else 0.0

        (tuple._1 + avg, tuple._2 + 1)
      } else {
        tuple
      },
      (tupleA, tupleB) => (tupleA._1 + tupleB._1, tupleA._2 + tupleB._2)
    )

    if (avg_And_Count._2 == 0) {
      -1.0
    } else {
      (avg_And_Count._1 / avg_And_Count._2)
    }
  }

  /**
   * Use the "delta"-ratings to incrementally maintain the aggregate ratings
   *
   *  @param delta Delta ratings that haven't been included previously in aggregates
   *        format: (user_id: Int, title_id: Int, old_rating: Option[Double], rating: Double, timestamp: Int)
   */
  def updateResult(delta_ : Array[(Int, Int, Option[Double], Double, Int)]): Unit = {
    val temp = sc.parallelize(delta_).map( (userId, titleId, option, rating, timestamp) =>

        val ratingChange = if (option.isDefined) (rating -option.get) else rating
        val nmbrOfRatingChange = if (option.isDefined) 0 else 1
        (titleId, (userId, ratingChange, timestamp, nmbrOfRatingChange)) )
      .reduceByKey((a, b) => (a._1, a._2+b._2, a._3, a._4+b._4)) // (_(unused), updateToSumOfGrades, _(unused) , UpdateToNumberOfGrades)
      .map((titleId, agg) => (titleId, (agg._2, agg._4))) //After this we have : (Id, SumOfGrades, NumberOfGrades)

    aggregate = aggregate.fullOuterJoin(temp)
      .map((id, bulk) =>
        val title = bulk._1.get._1
        val aggRatings = bulk._1.get._2
        val tpRatings = if (bulk._2.isDefined) bulk._2.get._1 else 0.0
        val aggRatCount = bulk._1.get._3
        val tpRatCount = if (bulk._2.isDefined) bulk._2.get._2 else 0

        (id, (title, tpRatings + aggRatings, tpRatCount + aggRatCount, bulk._1.get._4))
       //id, (title,     SumOfRatings      ,     NumberOfRatings     ,   genres      )
    )

  }
}
