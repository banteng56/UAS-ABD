import csv
import sys

pembaca = csv.reader(sys.stdin)
for baris in pembaca:
    if len(baris) > 14 and baris[14] != "State" and baris[14] != "":
        print(f"{baris[14]}\t1")
