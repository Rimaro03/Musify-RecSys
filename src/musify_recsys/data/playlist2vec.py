import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import re
from pathlib import Path

def extract_pairs(filePath: str, outPath: str) -> None:
    schema = pa.schema([
        ("playlist_id", pa.string()),
        ("track_id", pa.string()),
        ("dump_pos", pa.int64()),
    ])

    ROW = re.compile(r"\('([^']*)','([^']*)'\)")

    out_file = Path(outPath) / "p2v.parquet"
    out_file.parent.mkdir(parents=True, exist_ok=True)  
    with pq.ParquetWriter(out_file, schema) as writer:
        with open(filePath, "r", encoding="latin-1") as db_dump:
            pl_buf = list()
            tr_buf = list()
            pos_buf = list()
            pos_count = 0
            for line in db_dump:
                if not line.startswith("INSERT INTO `track_playlist1` VALUES"):
                    continue
                pairs = ROW.findall(line)
                for pair in pairs:
                    tr_buf.append(pair[0])
                    pl_buf.append(pair[1])
                    pos_buf.append(pos_count)
                    pos_count += 1

                    if(len(pl_buf) >= 1_000_000):
                        batch = pa.table({"playlist_id": pl_buf, "track_id": tr_buf, "dump_pos": pos_buf}, schema=schema)
                        writer.write_table(batch)
                        pl_buf.clear()
                        tr_buf.clear()
                        pos_buf.clear()

        batch = pa.table({"playlist_id": pl_buf, "track_id": tr_buf, "dump_pos": pos_buf}, schema=schema)
        writer.write_table(batch)


if __name__ == "__main__":
    import sys
    extract_pairs(sys.argv[1], sys.argv[2])