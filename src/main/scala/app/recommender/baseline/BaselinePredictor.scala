package app.recommender.baseline

import org.apache.spark.rdd.RDD

import scala.collection.mutable


class BaselinePredictor() extends Serializable {
  private var state = null
  private var userBias: RDD[(Int, (Double, Int))] = null //(userID, (SumOfRatings, NumberOfRatings))
  private var normalizedDeviationTuple: RDD[(Int, (Double, Int))] = null //(movieId, (sumOfGrades, NumberOfRatings))
  private var allMoviesGlobalAverage:Double = 0.0

  private def scale(x:Double, r:Double): Double = {
    print("Scale : x=" + x + " r="+r )
    x.compareTo(r) match
      case a if a<0 =>
        print("cas x < r\n")
        r - 1 // case x < r
      case a if a>0 =>
        print("cas x > r, output = " + (5-r) + "\n")
        5 - r // case x > r

      case a if a==0 => 1.0
      case _ =>
        print("NHP0 : Unexpected Scale error")
        1.0
  }

  private def normalized_deviation(rui:Double, ruDot:Double):Double = {
    (rui - ruDot) / scale(rui, ruDot)
  }

  // In init, make avgRating_U for every User + GlobalGradeAverageForMovie_M for every movie

  def init(ratingsRDD: RDD[(Int, Int, Option[Double], Double, Int)]): Unit = {
    userBias = ratingsRDD
      .map((userId, _, _, grade, _) => (userId, (grade, 1)))
      .aggregateByKey((0.0, 0))(
        (a,b) => (a._1 + b._1, a._2 + b._2),
        (a,b) => (a._1 + b._1, a._2 + b._2))

    // Need userAvg VS this Grade.


    // Becomes a RDD[(Int, (Double, Int))] that is (movieId, (sumOfGrades, totalNumberOfGrades))
    normalizedDeviationTuple = ratingsRDD.
      map((userId,titleId,_,grade,_) => (userId, (titleId,grade, 1)))
      .join(userBias)
      .map(data =>
        val userId = data._1
        val bias = data._2._2._1 / data._2._2._2
        val titleId = data._2._1._1
        val ratingForMovie = data._2._1._2 / data._2._1._3
        val normDev = (ratingForMovie - bias) / scale(ratingForMovie, bias)
        (titleId, (normDev, 1)))
      .aggregateByKey((0.0, 0))(
        (tuple, data) => (tuple._1 + data._1, tuple._2 + data._2),
        (tupleA, tupleB) => (tupleA._1 + tupleB._1 , tupleA._2 + tupleB._2))

  }

  def predict(userId: Int, movieIds: RDD[Int]): RDD[(Int, Double)] = {
    val userData = userBias.filter((id, _) => id == userId).first()._2
    val userAverage = if (userData != null) {userData._1 / userData._2} else 0.0

    // TODO : take into account avg == 0.0, data not defined, and nbrOfRating == 0
    val movieData = normalizedDeviationTuple.join(movieIds.map(id => (id, null)))
      .map((id, dataAndNull) => (id, dataAndNull._1._1 / dataAndNull._1._2)) // now, RDD[(Id, AverageGrade)]

    movieData
      .map((id, avg) =>
        val predict = userAverage +  avg * scale(userAverage + avg, userAverage)
        print("User average = " + userAverage + " movieAverage = " + avg + "\n")
        (id, predict))
  }
}
