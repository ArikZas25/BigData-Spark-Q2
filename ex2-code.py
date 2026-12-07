import sys
from pyspark import SparkContext, SparkConf

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: wordcount <input_folder>", file=sys.stderr)
        sys.exit(-1)

    conf = SparkConf().setAppName("python-word-count")
    sc = SparkContext(conf=conf)

    text_file = sc.textFile("hdfs://" + sys.argv[1])
    all_word_counts = text_file.flatMap(lambda line: line.split(" ")) \
        .map(lambda word: (word, 1)) \
        .reduceByKey(lambda a, b: a + b) \
        .cache()

    distinct_word_count = all_word_counts.count()

    filtered_counts = all_word_counts.filter(lambda x: len(x[0]) > 5) \
        .repartition(5)

    top_words = filtered_counts.takeOrdered(40, key=lambda x: -x[1])

    print("--------------------------------------------")
    print(*top_words, sep="\n")
    print("--------------------------------------------")
    print(f"Total distinct words: {distinct_word_count}")
