"""The client against a server binary: `VAJRADB_SERVER`, its path (a release's `vajradb-server`
or a build of it)."""

import datetime
import hashlib
import os
import pathlib
import re
import subprocess

import pyarrow as pa
import pytest

import vajradb

ROOT = pathlib.Path(__file__).resolve().parents[1]
SERVER = os.environ.get("VAJRADB_SERVER")
if not SERVER:
    pytest.exit("set VAJRADB_SERVER to a vajradb-server binary", returncode=2)
UTC = datetime.timezone.utc


def start(tmp, *args):
    """The server on free ports in a scratch directory, and its HTTP address."""
    p = subprocess.Popen(
        [
            SERVER,
            "--dir",
            str(tmp / "data"),
            "--listen",
            "127.0.0.1:0",
            "--flight",
            "127.0.0.1:0",
            *args,
        ],
        stdout=subprocess.PIPE,
        text=True,
    )
    for line in p.stdout:
        if line.startswith("listening on "):
            return p, line.split()[-1]
    p.wait()
    raise RuntimeError(f"the server stopped before listening: {p.returncode}")


def stop(p):
    p.terminate()
    p.wait(30)


@pytest.fixture(scope="module")
def client(tmp_path_factory):
    p, addr = start(tmp_path_factory.mktemp("plain"))
    c = vajradb.Client(f"http://{addr}")
    c.define(
        "plant/a/TI-101", codec="lossless", description="Inlet", unit="degC", labels={"area": "a"}
    )
    c.define("plant/a/TI-102", codec="swinging_door", dev=0.5, step=0.1)
    c.define("plant/b/FT-201", codec="lossless", stale_after=1000, retention=10**12)
    yield c
    c.close()
    stop(p)


def test_version_is_the_package_version():
    pyproject = (ROOT / "pyproject.toml").read_text()
    version = re.search(r'^version = "([^"]+)"', pyproject, re.M)[1]

    # Python spells a pre-release its own way (PEP 440): a built wheel of 0.3.0-rc.1 is
    # 0.3.0rc1, an editable install keeps it as written; compare both normalised.
    def pep440(v):
        return re.sub(r"-?(?:(a)lpha|(b)eta|(rc))\.?(\d+)$", r"\1\2\3\4", v)

    assert pep440(vajradb.__version__) == pep440(version)


def test_catalog(client):
    tags = client.tags()
    assert tags["tag"].to_pylist() == ["plant/a/TI-101", "plant/a/TI-102", "plant/b/FT-201"]
    row = tags.to_pylist()[0]
    assert row["description"] == "Inlet" and row["unit"] == "degC"
    assert row["labels"] == [("area", "a")]
    assert tags.to_pylist()[1]["dev"] == 0.5
    assert tags["retention"].to_pylist() == [None, None, 10**12]

    assert client.find_tags("inlet")["tag"].to_pylist() == ["plant/a/TI-101"]
    assert client.find_tags(path="plant/b")["tag"].to_pylist() == ["plant/b/FT-201"]
    stale = client.find_tags(stale=True)
    assert stale["tag"].to_pylist() == ["plant/b/FT-201"]
    assert stale["last"].to_pylist() == [None]

    root = client.browse()
    assert root["paths"].to_pylist() == [{"path": "plant", "tags": 3}]
    a = client.browse("plant/a")
    assert a["tags"].num_rows == 2 and not a["truncated"]
    assert client.unit == "ms"


def test_write_and_query(client):
    t0 = datetime.datetime(2026, 1, 1, tzinfo=UTC)
    ms = int(t0.timestamp() * 1000)
    client.write([{"tag": "plant/a/TI-101", "t": ms + i * 1000, "v": float(i)} for i in range(10)])
    # A table, timestamps and a Bad reading.
    client.write(
        pa.table(
            {
                "tag": ["plant/b/FT-201"] * 3,
                "t": pa.array([ms, ms + 1000, ms + 2000], pa.timestamp("ms", tz="UTC")),
                "v": [1.0, 2.0, 3.0],
                "q": [0, 0, 0x80000000],
            }
        )
    )
    end = t0 + datetime.timedelta(seconds=9)

    rec = client.recorded("plant/a/TI-101", t0, end)
    assert rec.column_names == ["tag", "t", "v", "q"]
    assert rec.schema.field("t").type == pa.timestamp("ms", tz="UTC")
    assert rec["v"].to_pylist() == [float(i) for i in range(10)]
    assert rec["t"].to_pylist()[0] == t0

    both = client.recorded(["plant/a/TI-101", "plant/b/FT-201"], "2026-01-01T00:00:00Z", ms + 9000)
    assert both.num_rows == 13
    bad = both.filter(pa.compute.equal(both["tag"], "plant/b/FT-201")).to_pylist()[2]
    assert bad["v"] is None and bad["q"] == 0x80000000

    interp = client.interpolated("plant/a/TI-101", t0, end, datetime.timedelta(milliseconds=500))
    assert interp["v"].to_pylist()[:3] == [0.0, 0.5, 1.0]

    plot = client.plot(["plant/a/TI-101", "plant/b/FT-201"], ms, ms + 9000, intervals=1)
    assert set(plot["tag"].to_pylist()) == {"plant/a/TI-101", "plant/b/FT-201"}
    assert client.plot("plant/a/TI-101", ms, ms + 9000, interval=3000).num_rows > 0

    tw = client.time_weighted("plant/a/TI-101", ms, ms + 9000).to_pylist()[0]
    assert tw["average"] == 4.5 and tw["duration"] == datetime.timedelta(seconds=9)

    snap = client.snapshot(["plant/a/TI-101", "plant/b/FT-201"]).to_pylist()
    assert snap[0]["v"] == 9.0 and snap[1]["v"] is None

    df = rec.to_pandas()
    assert list(df.columns) == ["tag", "t", "v", "q"]


def test_wide(client, monkeypatch):
    t0 = datetime.datetime(2026, 1, 1, tzinfo=UTC)
    ms = int(t0.timestamp() * 1000)
    tags = ["plant/a/TI-101", "plant/b/FT-201"]
    want = client._get(
        "/wide",
        [("tag", t) for t in tags] + [("start", ms), ("end", ms + 9000), ("interval", 500)],
    )
    w = client.wide(tags, t0, "2026-01-01T00:00:09Z", datetime.timedelta(milliseconds=500))
    assert w.column_names == ["t", *[c for t in tags for c in (t, t + ".q")]]
    assert w.schema.field("t").type == pa.timestamp("ms", tz="UTC")
    assert w.schema.field("plant/a/TI-101.q").type == pa.int64()
    assert w.num_rows == 19
    assert w["t"].to_pylist()[0] == t0
    rows = w.to_pylist()
    for r in rows:
        r["t"] = int(r["t"].timestamp() * 1000)
    assert rows == want
    assert rows[4]["plant/b/FT-201"] is None and rows[4]["plant/b/FT-201.q"] == 0x80000000
    assert rows[-1]["plant/b/FT-201.q"] is None  # after its last point
    # In pages of 3 rows (6 values over 2 tags): the same table.
    monkeypatch.setattr(vajradb, "MAX_VALUES", 6)
    assert client.wide(tags, ms, ms + 9000, 500) == w
    with pytest.raises(ValueError):
        client.wide(tags, datetime.datetime(2026, 1, 1, 0, 0, 0, 1), ms + 9000, 500)


def test_recorded_in_pages(client, monkeypatch):
    monkeypatch.setattr(vajradb, "MAX_VALUES", 6)
    t = client.recorded(["plant/a/TI-101", "plant/b/FT-201"], 0, 2**62)
    assert t.num_rows == 13
    assert t.filter(pa.compute.equal(t["tag"], "plant/a/TI-101"))["v"].to_pylist() == [
        float(i) for i in range(10)
    ]


def test_sql(client):
    t = client.sql("SELECT tag, codec FROM tags ORDER BY tag")
    assert t["tag"].to_pylist()[0] == "plant/a/TI-101"
    assert client.sql(
        "SELECT count(*) AS n FROM recorded('plant/a/TI-101', 0, 9223372036854775807)"
    )["n"].to_pylist() == [10]


def test_errors(client):
    with pytest.raises(vajradb.Error) as e:
        client.recorded("no/such", 0, 1)
    assert e.value.status == 404 and "no/such" in e.value.message
    with pytest.raises(vajradb.Error) as e:
        client.write([{"tag": "no/such", "t": 1, "v": 1.0}])
    assert e.value.status == 400
    with pytest.raises(ValueError):
        client.write(
            [{"tag": "plant/a/TI-101", "t": datetime.datetime(2026, 1, 1, 0, 0, 0, 1), "v": 1.0}]
        )


def test_tokens_and_tls(tmp_path):
    subprocess.run(
        [
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "ec",
            "-pkeyopt",
            "ec_paramgen_curve:P-256",
            "-nodes",
            "-days",
            "1",
            "-subj",
            "/CN=localhost",
            "-addext",
            "subjectAltName=DNS:localhost,IP:127.0.0.1",
            "-keyout",
            tmp_path / "key.pem",
            "-out",
            tmp_path / "cert.pem",
        ],
        check=True,
        capture_output=True,
    )
    tokens = {"admin": "a" * 64, "read": "r" * 64}
    (tmp_path / "tokens").write_text(
        "".join(f"{hashlib.sha256(t.encode()).hexdigest()} {role}\n" for role, t in tokens.items())
    )
    p, addr = start(
        tmp_path,
        "--tokens",
        str(tmp_path / "tokens"),
        "--tls-cert",
        str(tmp_path / "cert.pem"),
        "--tls-key",
        str(tmp_path / "key.pem"),
    )
    try:
        url, ca = f"https://{addr}", str(tmp_path / "cert.pem")
        admin = vajradb.Client(url, token=tokens["admin"], ca=ca)
        admin.define("x", codec="lossless")
        admin.write([{"tag": "x", "t": 1, "v": 2.0}])
        reader = vajradb.Client(url, token=tokens["read"], ca=ca)
        assert reader.recorded("x", 0, 10)["v"].to_pylist() == [2.0]
        assert reader.sql("SELECT value FROM snapshot")["value"].to_pylist() == [2.0]
        with pytest.raises(vajradb.Error) as e:
            reader.write([{"tag": "x", "t": 2, "v": 3.0}])
        assert e.value.status == 403
        with pytest.raises(vajradb.Error) as e:
            vajradb.Client(url, ca=ca).tags()
        assert e.value.status == 401
        # Deleting and purging take an admin token.
        with pytest.raises(vajradb.Error) as e:
            reader.delete_tag("x")
        assert e.value.status == 403
        with pytest.raises(vajradb.Error) as e:
            reader.purge()
        assert e.value.status == 403
        admin.delete_tag("x")
        assert admin.tags().num_rows == 0
        with pytest.raises(vajradb.Error) as e:
            admin.delete_tag("x")
        assert e.value.status == 404
        purged = admin.purge()
        assert purged["tags"] == ["x"] and purged["files"] >= 1, purged
        assert admin.purge() == {"tags": [], "files": 0, "bytes": 0}
        reader.close()
        admin.close()
    finally:
        stop(p)


def test_create_tags_with_a_token_limited_to_a_prefix(tmp_path):
    tokens = {"admin": "a" * 64, "write:plant/": "w" * 64, "write": "u" * 64}
    (tmp_path / "tokens").write_text(
        "".join(f"{hashlib.sha256(t.encode()).hexdigest()} {role}\n" for role, t in tokens.items())
    )
    p, addr = start(tmp_path, "--tokens", str(tmp_path / "tokens"))
    try:
        url = f"http://{addr}"
        admin = vajradb.Client(url, token=tokens["admin"])
        admin.define("plant/kept", codec="swinging_door", dev=0.5, description="by hand")
        plant = vajradb.Client(url, token=tokens["write:plant/"])
        created = plant.create_tags(
            [
                {"tag": "plant/a", "codec": "lossless", "unit": "degC"},
                {"tag": "plant/b", "codec": "pla", "dev": 0.2, "step": None},
                {"tag": "plant/kept", "codec": "lossless", "description": "changed"},
            ]
        )
        assert created.schema == pa.schema([("tag", pa.string()), ("created", pa.bool_())])
        assert created.to_pylist() == [
            {"tag": "plant/a", "created": True},
            {"tag": "plant/b", "created": True},
            {"tag": "plant/kept", "created": False},
        ]
        tags = {t["tag"]: t for t in admin.tags().to_pylist()}
        assert tags["plant/a"]["unit"] == "degC" and tags["plant/b"]["dev"] == 0.2
        # A tag already defined keeps its settings and metadata.
        kept = tags["plant/kept"]
        assert (kept["codec"], kept["dev"], kept["description"]) == (
            "swinging_door",
            0.5,
            "by hand",
        )
        # Again: nothing created.
        again = plant.create_tags([{"tag": "plant/a", "codec": "lossless"}])
        assert again["created"].to_pylist() == [False]
        # Outside the prefix, or with a write token covering every tag: refused, nothing created.
        for client, tag in [
            (plant, "other/x"),
            (vajradb.Client(url, token=tokens["write"]), "plant/c"),
        ]:
            with pytest.raises(vajradb.Error) as e:
                client.create_tags([{"tag": tag, "codec": "lossless"}])
            assert e.value.status == 403
        assert admin.tags()["tag"].to_pylist() == ["plant/a", "plant/b", "plant/kept"]
        # The token writes what it created.
        plant.write([{"tag": "plant/a", "t": 1, "v": 2.0}])
        plant.close()
        admin.close()
    finally:
        stop(p)


def test_define_tags_from_a_list_and_a_table(tmp_path, monkeypatch):
    p, addr = start(tmp_path)
    try:
        with vajradb.Client(f"http://{addr}") as c:
            c.define_tags(
                [
                    {"tag": "line/TI-1", "codec": "swinging_door", "dev": 0.5, "unit": "degC"},
                    {"tag": "line/FT-2", "codec": "lossless", "labels": {"area": "1"}},
                    # Metadata alone, for a tag defined earlier in the list.
                    {"tag": "line/TI-1", "description": "inlet", "step": None},
                ]
            )
            tags = {t["tag"]: t for t in c.tags().to_pylist()}
            assert (tags["line/TI-1"]["dev"], tags["line/TI-1"]["unit"]) == (0.5, "degC")
            assert tags["line/TI-1"]["description"] == "inlet"
            assert dict(tags["line/FT-2"]["labels"]) == {"area": "1"}
            # A table: nulls are keys left out, a map column is labels.
            table = pa.table(
                {
                    "tag": ["line/PT-3", "line/TI-1"],
                    "codec": ["pla", None],
                    "dev": [0.1, None],
                    "labels": pa.array([[("unit", "a")], None], pa.map_(pa.string(), pa.string())),
                    "description": [None, "outlet"],
                }
            )
            c.define_tags(table)
            tags = {t["tag"]: t for t in c.tags().to_pylist()}
            assert tags["line/PT-3"]["codec"] == "pla" and dict(tags["line/PT-3"]["labels"]) == {
                "unit": "a"
            }
            assert (tags["line/TI-1"]["codec"], tags["line/TI-1"]["description"]) == (
                "swinging_door",
                "outlet",
            )
            assert c.create_tags(table.slice(0, 1))["created"].to_pylist() == [False]
            # In batches: a refusal names the entry by its index in the whole list, and the
            # batches before it stay applied.
            monkeypatch.setattr(vajradb, "DEFINE_BATCH", 2)
            bad = [{"tag": f"more/{i}", "codec": "lossless"} for i in range(4)]
            bad[3] = {"tag": "more/3", "codec": "pla", "dev": -1}
            with pytest.raises(vajradb.Error) as e:
                c.define_tags(bad)
            assert e.value.status == 400 and e.value.message.startswith('entry 3 ("more/3")')
            more = [t for t in c.tags()["tag"].to_pylist() if t.startswith("more/")]
            assert more == ["more/0", "more/1"]
    finally:
        stop(p)


def test_find_tags_warns_when_truncated(client):
    with pytest.warns(UserWarning, match="more tags match"):
        assert client.find_tags("plant", limit=1).num_rows == 1


def test_state_and_string_tags(tmp_path):
    p, addr = start(tmp_path)
    try:
        with vajradb.Client(f"http://{addr}") as c:
            # A dry run of a new set changes nothing.
            plan = c.define_states("PumpState", {"Stopped": 0, "Running": 1}, dry_run=True)
            assert (plan["set"], plan["change"]) == ("PumpState", "new")
            assert plan["states"]["Running"] == {"old": None, "new": 1}
            assert c.states().num_rows == 0
            c.define_states("PumpState", {"Stopped": 0, "Running": 1, "Tripped": 2})
            plan = c.define_states("PumpState", {"Stopped": 0, "Running": 1, "Tripped": 2}, True)
            assert plan["change"] == "unchanged"
            assert c.states().to_pylist()[1] == {"set": "PumpState", "state": "Running", "code": 1}
            c.define("pump/state", codec="state", states="PumpState")
            c.define("batch/recipe", codec="string")
            c.define("flow", codec="lossless")
            row = next(r for r in c.tags().to_pylist() if r["tag"] == "pump/state")
            assert row["codec"] == "state" and row["states"] == "PumpState"
            c.write(
                [
                    {"tag": "pump/state", "t": 10, "v": "Running"},
                    {"tag": "pump/state", "t": 20, "v": 2},
                    {"tag": "batch/recipe", "t": 10, "v": "Recipe A"},
                    {"tag": "flow", "t": 10, "v": 1.5},
                ]
            )
            r = c.recorded(["pump/state", "flow"], 0, 100)
            assert r["text"].to_pylist() == ["Running", "Tripped", None]
            assert r["v"].to_pylist() == [None, None, 1.5]
            # Numeric tags alone: the columns as before.
            assert c.recorded("flow", 0, 100).column_names == ["tag", "t", "v", "q"]
            assert c.snapshot("batch/recipe")["text"].to_pylist() == ["Recipe A"]
            w = c.wide(["pump/state", "flow"], 10, 20, 10)
            assert w["pump/state"].to_pylist() == ["Running", "Tripped"]
            assert w["flow"].to_pylist() == [1.5, None]  # none after its last point
            with pytest.raises(vajradb.Error) as e:
                c.time_weighted("pump/state", 0, 100)
            assert e.value.status == 400
            t = c.sql("SELECT text('pump/state', value) AS s FROM recorded('pump/state', 0, 100)")
            assert t["s"].to_pylist() == ["Running", "Tripped"]
            # Running from 10, Tripped from 20, held until now: cut at 100.
            r = c.time_in_state("pump/state", 0, 100)
            assert r.column_names == ["t", "t_end", "value", "bad", "time", "entries"]
            assert r["value"].to_pylist() == ["Running", "Tripped"]
            assert r["time"].cast(pa.int64()).to_pylist() == [10, 80]
            assert r["entries"].to_pylist() == [1, 1]
            per = c.time_in_state("pump/state", 0, 100, interval=50)
            assert per["t"].cast(pa.int64()).to_pylist() == [0, 0, 50]
            assert per["entries"].to_pylist() == [1, 1, 0]
            with pytest.raises(vajradb.Error) as e:
                c.time_in_state("flow", 0, 100)
            assert e.value.status == 400
    finally:
        stop(p)
