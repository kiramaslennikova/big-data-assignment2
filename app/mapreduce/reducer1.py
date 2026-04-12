#!/usr/bin/env python3
# mapreduce/reducer1.py

import sys
from collections import Counter

current_word = None
items = []

for line in sys.stdin:
    word, val = line.strip().split('\t', 1)
    if current_word == word:
        items.append(val)
    else:
        if current_word:
            if current_word == "__STAT__":
                for v in items: print(f"STAT\t{v}")
            else:
                counts = Counter(items)
                postings = ",".join([f"{d}:{tf}" for d, tf in counts.items()])
                print(f"TERM\t{current_word}\t{postings}\t{len(counts)}")
        current_word, items = word, [val]

if current_word == "__STAT__":
    for v in items: print(f"STAT\t{v}")
elif current_word:
    counts = Counter(items)
    postings = ",".join([f"{d}:{tf}" for d, tf in counts.items()])
    print(f"TERM\t{current_word}\t{postings}\t{len(counts)}")
