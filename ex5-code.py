import sys
from pyspark import SparkContext, SparkConf

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: count_words_in_line <input_path>", file=sys.stderr)
        sys.exit(-1)

    conf = SparkConf().setAppName("count_words_in_line")
    sc = SparkContext(conf=conf)

    lines = sc.textFile(sys.argv[1])
    non_empty_lines = lines.filter(lambda line: len(line.strip()) > 0)

    max_line = non_empty_lines.reduce(
        lambda a, b: a if len(a.split()) >= len(b.split()) else b
    )
    max_word_count = len(max_line.split())

    print("--------------------------------------------")
    print(f"Max words in a line: {max_word_count}")
    print(f"Line: {max_line}")
    print("--------------------------------------------")

    sc.stop()
