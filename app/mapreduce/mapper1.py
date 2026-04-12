#!/usr/bin/env python3
# mapreduce/mapper1.py

import sys
import re

for line in sys.stdin:
    parts = line.strip().split('\t')
    if len(parts) < 3: continue
    doc_id, title, text = parts[0], parts[1], parts[2]
    
    words = re.findall(r'\w+', text.lower())
    print(f"__STAT__\t{doc_id}:{title}:{len(words)}")
    for word in words:
        print(f"{word}\t{doc_id}")
