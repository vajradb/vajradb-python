# vajradb

The Python client for [VajraDB](https://vajradb.github.io), a time-series historian for industrial data, free to run. The client itself is open source, under the Apache License 2.0. Pure Python over `pyarrow`: the historian queries and SQL answer as Arrow tables (`.to_pandas()`, `polars.from_arrow`), and it writes readings and defines, creates, deletes and purges tags.

```sh
pip install vajradb
```

```python
import vajradb

db = vajradb.Client("http://127.0.0.1:8650")
db.define("plant/area1/TI-101", codec="swinging_door", dev=0.5, step=0.1, unit="degC")
db.write([{"tag": "plant/area1/TI-101", "t": 1767225600000, "v": 21.37}])
table = db.recorded("plant/area1/TI-101", "2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z")
df = db.sql("SELECT * FROM snapshot").to_pandas()
```

See the [user guide](https://vajradb.github.io/docs/user/python/). Apache 2.0.

## Development

The tests run the server: point `VAJRADB_SERVER` at a `vajradb-server` binary.

```sh
VAJRADB_SERVER=/path/to/vajradb-server uv run --python 3.12 pytest
```

A release: set `version` in `pyproject.toml`, commit, and push a tag `vX.Y.Z` equal to it; the release workflow publishes it to PyPI by Trusted Publishing.
