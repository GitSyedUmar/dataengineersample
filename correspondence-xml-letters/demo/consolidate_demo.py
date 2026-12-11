"""
Demo: merge many XML files into one file, one letter per row.
In the real flow, this step runs in a Lambda triggered when files land in S3.

Run:  cd demo && python consolidate_demo.py   (after xml_demo.py)
"""
import glob
import os

SRC = "output/xml"
OUT = "output/consolidated_letters.txt"

files = sorted(glob.glob(os.path.join(SRC, "*.xml")))
with open(OUT, "w") as out:
    for path in files:
        with open(path) as f:
            one_line = " ".join(f.read().split())   # collapse each XML to a single row
        out.write(one_line + "\n")

print(f"Consolidated {len(files)} XML files into {OUT}")
