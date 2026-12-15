"""Tests du job Bronze : lecture brute, lignes illisibles conservées, comptage indépendant."""
import gzip

from jobs.bronze_files import count_records, read_file, sha256_file


def _write_gz(path, lines):
    with gzip.open(path, "wb") as f:
        f.write("".join(lines).encode())


def test_jsonl_keeps_unparseable_lines(spark, tmp_path):
    p = str(tmp_path / "Pet_Supplies.jsonl.gz")
    _write_gz(p, ['{"rating": 5.0, "text": "ok"}\n', '{"rating": 4.0, "text": "tronque\n', '{"rating": 1.0}\n'])
    df = read_file(spark, p, "jsonl")
    rows = df.collect()
    assert len(rows) == count_records(p, "jsonl") == 3
    assert [r._parse_error for r in rows] == [None, "invalid_json", None]
    assert rows[1]._raw == '{"rating": 4.0, "text": "tronque'


def test_csv_multiline_records(spark, tmp_path):
    p = tmp_path / "fake.csv"
    p.write_text('category,rating,label,text_\nPet_Supplies_5,5.0,CG,"deux\nlignes"\nToys_and_Games_5,1.0,OR,simple\n',
                 encoding="utf-8")
    df = read_file(spark, str(p), "csv")
    assert df.count() == count_records(str(p), "csv") == 2
    assert df.where("_parse_error IS NOT NULL").count() == 0
    assert '"text_":"deux\\nlignes"' in df.collect()[0]._raw


def test_sha256_stable(tmp_path):
    p = tmp_path / "f.txt"
    p.write_bytes(b"abc")
    assert sha256_file(str(p)) == "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
