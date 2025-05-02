package app.recommender

import app.recommender.baseline.BaselinePredictor
import app.recommender.collaborativeFiltering.CollaborativeFiltering
import app.recommender.LSH.{LSHIndex, NNLookup}
import org.apache.spark.SparkContext
import org.apache.spark.rdd.RDD

/**
 * Class for performing recommendations
 */
class Recommender(sc: SparkContext, index: LSHIndex, ratings: RDD[(Int, Int, Option[Double], Double, Int)]) extends Serializable {
  private val nn_lookup = new NNLookup(index)
  private val collaborativePredictor = new CollaborativeFiltering(10, 0.1, 0, 4)
  collaborativePredictor.init(ratings)

  private val baselinePredictor = new BaselinePredictor()
  baselinePredictor.init(ratings)
  private val aggregatedRatings = aggRatings(ratings) // "Map" (UserId, List[(MoviesId, Ratings)])

  private def aggRatings(data: RDD[(Int, Int, Option[Double], Double, Int)]): RDD[(Int, List[(Int, Double)])] = {
    data
      .map((userId, movieId, _, grade,_) => (userId, (movieId, grade)))
      .aggregateByKey(Nil:List[(Int, Double)])(
        (array, tuple) => tuple :: array,
        (arrayA, arrayB) => arrayB ::: arrayA)
  }

  private def getSimilarUseenFilms(userId:Int, genre: List[String]): RDD[Int] = {
    val idsOfSimilarFilms = nn_lookup.lookup(sc.parallelize(Seq(genre))).map((data) => data._2.map(data2 => data2._1)).flatMap(a => a)
    val alreadySeenFilms = aggregatedRatings.filter((user, _) => user == userId).first()._2.map((movieId, rating) => movieId)
    idsOfSimilarFilms.filter(filmId => !alreadySeenFilms.contains(filmId))
  }

  /**
   * Returns the top K recommendations for movies similar to the List of genres
   * for userID using the BaseLinePredictor
   */
  def recommendBaseline(userId: Int, genre: List[String], K: Int): List[(Int, Double)] = {
    val idsToPredict = getSimilarUseenFilms(userId, genre)
    baselinePredictor
      .predict(userId, idsToPredict)
      .sortBy((id, score) => score, ascending = false)
      .take(K)
      .toList
  }

  /**
   * The same as recommendBaseline, but using the CollaborativeFiltering predictor
   */
  /**
   * Returns the top K recommendations for movies similar to the List of genres
   * for userID using the CollaborativeFiltering
   */
  def recommendCollaborative(userId: Int, genre: List[String], K: Int): List[(Int, Double)] = {
    val idsToPredict = getSimilarUseenFilms(userId, genre)
    collaborativePredictor
      .predict(userId, idsToPredict)
      .sortBy((id, score) => score, ascending = false)
      .take(K)
      .toList
  }
}
