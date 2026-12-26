import gzip
from collections import Counter
from datetime import datetime

import orjson
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq

from etlbench.sources import load_sources
from etlbench.transform import INVALID_JSON, OUTSIDE, Cleaner, read_batches


def taxi_file(path, rows):
    cols = ["tpep_pickup_datetime", "tpep_dropoff_datetime", "passenger_count", "trip_distance", "PULocationID",
            "DOLocationID", "payment_type", "fare_amount", "tip_amount", "tolls_amount", "total_amount"]  # fmt: skip
    pq.write_table(pa.table({c: [r[i] for r in rows] for i, c in enumerate(cols)}), path)


def row(pick="2023-01-05 10:00", drop="2023-01-05 10:30", dist=5.0, pu=100, do=200, fare=20.0, total=25.0):
    return (datetime.fromisoformat(pick), datetime.fromisoformat(drop), 1, dist, pu, do, 1, fare, 2.0, 0.0, total)


def run(src, part, path, batch=1000):
    bad, rej, out = Counter(), Counter(), []
    c = Cleaner(src, part)
    for df in read_batches(src, path, batch, bad):
        out.append(c.clean(df, rej))
    return pl.concat(out) if out else None, rej, bad


def test_taxi_rules_first_match_wins_and_derived(tmp_path, sources_dir):
    taxi = load_sources(sources_dir)["taxi"]
    f = tmp_path / "t.parquet"
    taxi_file(f, [
        row(),                                                   # good: 5 mi in 30 min = 10 mph
        row(fare=-5.0, total=-3.0),                              # negative fare (also negative total)
        row(drop="2023-01-05 09:00"),                            # drop-off before pick-up
        row(dist=0.0),                                           # zero distance
        row(dist=90.0, drop="2023-01-05 10:10"),                 # 540 mph
        row(pu=264),                                             # unknown pickup zone
        row(pick="2023-02-01 00:00", drop="2023-02-01 00:20"),   # next month: outside partition
    ])  # fmt: skip
    df, rej, _ = run(taxi, taxi.partition_of("2023-01"), f)
    assert len(df) == 1
    assert df["duration_min"][0] == 30.0 and abs(df["speed_mph"][0] - 10.0) < 1e-9
    assert rej == Counter({"negative fare": 1, "drop-off before pick-up": 1, "zero distance": 1,
                           "speed over 100 mph": 1, "unknown pickup zone": 1, OUTSIDE: 1})  # fmt: skip


def test_batches_bound_memory_and_count_everything(tmp_path, sources_dir):
    taxi = load_sources(sources_dir)["taxi"]
    f = tmp_path / "t.parquet"
    taxi_file(f, [row() for _ in range(2500)])
    bad, sizes = Counter(), [len(df) for df in read_batches(taxi, f, 1000, Counter())]
    assert sizes == [1000, 1000, 500] and not bad


def test_github_nested_fields_missing_values_and_bad_json(tmp_path, sources_dir):
    gh = load_sources(sources_dir)["github"]
    events = [
        {"id": "1", "type": "PushEvent", "created_at": "2025-09-08T05:00:01Z", "actor": {"login": "alice"},
         "repo": {"name": "a/b"}, "payload": {"size": 3, "commits": [{"author": {"email": "x@y.z"}}]}},
        {"id": "2", "type": "PullRequestEvent", "created_at": "2025-09-08T05:59:59Z",
         "actor": {"login": "dependabot[bot]"}, "repo": {"name": "c/d"}, "payload": {"action": "opened"}},
        {"id": "3", "type": "WatchEvent", "created_at": "2025-09-08T06:00:00Z", "actor": {"login": "bob"},
         "repo": {"name": "e/f"}, "payload": {}},                                    # next hour
        {"id": "4", "type": "WatchEvent", "created_at": "2025-09-08T05:10:00Z", "actor": {"login": "bob"},
         "payload": {}},                                                             # no repo
        {"id": "5", "type": "BrandNewEvent", "created_at": "2025-09-08T05:10:00Z", "actor": {"login": "bob"},
         "repo": {"name": "e/f"}, "payload": {}},
    ]  # fmt: skip
    f = tmp_path / "g.json.gz"
    with gzip.open(f, "wb") as fh:
        for e in events:
            fh.write(orjson.dumps(e) + b"\n")
        fh.write(b"{not json\n")
    df, rej, bad = run(gh, gh.partition_of("2025-09-08T05"), f, batch=2)
    assert df["id"].to_list() == [1, 2]
    assert df["push_size"].to_list() == [3, None] and df["action"].to_list() == [None, "opened"]
    assert df["is_bot"].to_list() == [False, True]
    assert rej == Counter({OUTSIDE: 1, "missing repo": 1, "unknown event type": 1})
    assert bad == Counter({INVALID_JSON: 1})
    assert "email" not in " ".join(df.columns)  # data minimisation: commit authors never extracted
