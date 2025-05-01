package app.recommender.LSH

import org.apache.spark.HashPartitioner
import org.apache.spark.rdd.RDD
import org.apache.spark.rdd.RDD.rddToPairRDDFunctions

import scala.reflect.ClassTag

/**
 * Class for indexing the data for LSH
 *
 * @param data The title data to index
 * @param seed The seed to use for hashing keyword lists
 */
class LSHIndex(data: RDD[(Int, String, List[String])], seed : IndexedSeq[Int]) extends Serializable {
  private val minhash = new MinHash(seed)

  private var bucketsCached: RDD[(IndexedSeq[Int], List[(Int, String, List[String])])] = null

  /**
   * Hash function for an RDD of queries.
   *
   * @param input The RDD of keyword lists
   * @return The RDD of (signature, keyword list) pairs
   */
  def hash(input: RDD[List[String]]) : RDD[(IndexedSeq[Int], List[String])] = {
    input.map(x => (minhash.hash(x), x))
  }

  /**
   * Return data structure of LSH index for testing
   *
   * @return Data structure of LSH index
   */
  def getBuckets()
  : RDD[(IndexedSeq[Int], List[(Int, String, List[String])])] = {
    // data: RDD[(Int, String, List[String])]
    // Hash:                   list[str] -> (IndexedSeq[Int], List[String])
    // agg : RDD[(Int, String, IDX, list[Str])]
    //TODO Test
    if (bucketsCached == null) {
      bucketsCached = data
        .map(idTitleGenres =>
          val bucketId = minhash.hash(idTitleGenres._3)
          (bucketId, (idTitleGenres._1, idTitleGenres._2, idTitleGenres._3)))
        .aggregateByKey(Nil: List[(Int, String, List[String])])((a, b) =>
          b :: a,
          (a, b) => b ::: a)
    }
    bucketsCached
  }

  /**
   * Lookup operation on the LSH index
   *
   * @param queries The RDD of queries. Each query contains the pre-computed signature
   *                and a payload
   * @return The RDD of (signature, payload, result) triplets after performing the lookup.
   *         If no match exists in the LSH index, return an empty result list.
   */
  def lookup[T: ClassTag](queries: RDD[(IndexedSeq[Int], T)])
  : RDD[(IndexedSeq[Int], T, List[(Int, String, List[String])])] = {
    //TODO Test
    queries.join(getBuckets()).map(a => (a._1, a._2._1, a._2._2))
  }
}
