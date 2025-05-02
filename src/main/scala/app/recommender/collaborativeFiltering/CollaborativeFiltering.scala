package app.recommender.collaborativeFiltering

import org.apache.spark.mllib.recommendation.{ALS, MatrixFactorizationModel, Rating}
import org.apache.spark.rdd.RDD


class CollaborativeFiltering(rank: Int,
                             regularizationParameter: Double,
                             seed: Long,
                             n_parallel: Int) extends Serializable {

  // NOTE: set the parameters according to the project description to get reproducible (deterministic) results.
  private val maxIterations = 20
  private var model: MatrixFactorizationModel = null

  def init(ratingsRDD: RDD[(Int, Int, Option[Double], Double, Int)]): Unit = {
    val ratings = ratingsRDD.map((userId,titleId, _, rating,_) => Rating.apply(userId, titleId, rating))
    val als = (new ALS()).setSeed(seed).setLambda(regularizationParameter).setIterations(maxIterations).setRank(rank).setBlocks(n_parallel)
    model = als.run(ratings)
  }

  def predict(userId: Int, movieIds: RDD[Int]): RDD[(Int, Double)] = {
    val input = movieIds.map(movieId => (userId,movieId))
    model.predict(input)
      .map(rating => (rating.product,rating.rating) )
  }

}
