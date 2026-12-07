import sys
from pyspark import SparkContext, SparkConf

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: longest_word <input_folder>", file=sys.stderr)
        sys.exit(-1)

    conf = SparkConf().setAppName("python-longest-word")
    sc = SparkContext(conf=conf)

    text_file = sc.textFile("s3a://" + sys.argv[1])

    alpha_words = text_file.flatMap(lambda line: line.split()) \
        .map(lambda w: w.rstrip(",.")) \
        .filter(lambda w: len(w) > 0 and w.isalpha())

    longest_word = alpha_words.reduce(lambda a, b: a if len(a) >= len(b) else b)

    print("--------------------------------------------")
    print(f"Longest word: {longest_word} (length: {len(longest_word)})")
    print("--------------------------------------------")

    sc.stop()
