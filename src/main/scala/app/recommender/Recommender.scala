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


  /**
   * Returns the top K recommendations for movies similar to the List of genres
   * for userID using the BaseLinePredictor
   */
  def recommendBaseline(userId: Int, genre: List[String], K: Int): List[(Int, Double)] = {
    val idsOfSimilarFilms = nn_lookup.lookup(sc.parallelize(Seq(genre))).map((data) => data._2.map(data2 => data2._1)).flatMap(a => a)
    baselinePredictor.predict(userId, idsOfSimilarFilms).sortBy((id, score) => score, ascending = false).take(K).toList
  }

  /**
   * The same as recommendBaseline, but using the CollaborativeFiltering predictor
   */
  /**
   * Returns the top K recommendations for movies similar to the List of genres
   * for userID using the CollaborativeFiltering
   */
  def recommendCollaborative(userId: Int, genre: List[String], K: Int): List[(Int, Double)] = {
    val idsOfSimilarFilms = nn_lookup.lookup(sc.parallelize(Seq(genre))).map((data) => data._2.map(data2 => data2._1)).flatMap(a => a)
    val temp = collaborativePredictor
      .predict(userId, idsOfSimilarFilms)
      .sortBy((id, score) => score, ascending = false)

    print("\n -=-=-=-=-=-=-=-=-=-=-=-=-=- \n")
    temp.foreach(a => print(a))
    print("\n ----- \n")

    temp.take(K)
      .toList.map((a,b) =>
        print( "(" + a + ", " + b + ")")
        Console.flush()
        (a,b)
      )

  }
}
