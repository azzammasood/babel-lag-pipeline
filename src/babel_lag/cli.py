"""`babel` command line. Scheduled jobs and orchestrators call this CLI; DAGs hold no logic."""

from __future__ import annotations

import json
import shutil
from pathlib import Path

import psutil
import typer

from babel_lag import __version__
from babel_lag.env import load_dotenv
from babel_lag.paths import DATA, ROOT
from babel_lag.policy import load_policy, load_slice, slice_wikis

app = typer.Typer(no_args_is_help=True, help="Babel Lag pipeline.")
dumps_app = typer.Typer(no_args_is_help=True, help="History, pageview and sitelink dumps.")
app.add_typer(dumps_app, name="dumps")


@app.callback()
def _setup() -> None:
    load_dotenv()


@dumps_app.command("slice")
def dumps_slice(
    history: bool = True, pageviews: bool = True, sitelinks: bool = True, redo: bool = False
) -> None:
    """Download, parse and delete the milestone 2 slice dumps (resumable: done files skipped)."""
    from babel_lag.dumps import fetch

    jobs, names = [], []
    if sitelinks:
        names.append(("sitelinks", "wb_items_per_site"))
        jobs.append(fetch.sitelinks_job())
    if history:
        for w in slice_wikis():
            names.append(("history", w))
            jobs.append(fetch.history_job(w))
    if pageviews:
        for d in load_slice()["pageview_days"]:
            names.append(("pageviews", d))
            jobs.append(fetch.pageview_job(d))
    todo = [
        j for j, (src, n) in zip(jobs, names, strict=True)
        if redo or not (fetch.STAGING / src / f"{n}.parquet").exists()
    ]  # fmt: skip
    typer.echo(f"{len(todo)} of {len(jobs)} files to fetch")
    fetch.run_jobs(todo, DATA / "staging" / "fetch_log.jsonl")


@app.command()
def version() -> None:
    """Print the package version."""
    typer.echo(__version__)


@app.command()
def machine(as_json: bool = typer.Option(False, "--json")) -> None:
    """Disk, RAM, CPUs, Docker and the bulk-data disk budget (brief section 1)."""
    policy = load_policy()
    disk = shutil.disk_usage(ROOT.anchor or ROOT)
    mem = psutil.virtual_memory()
    info = {
        "free_disk_gb": round(disk.free / 1e9, 1),
        "disk_budget_gb": round(disk.free * policy["disk_budget_fraction"] / 1e9, 1),
        "ram_total_gb": round(mem.total / 1e9, 1),
        "ram_available_gb": round(mem.available / 1e9, 1),
        "cpus": psutil.cpu_count(logical=True),
        "docker": shutil.which("docker") is not None,
        "data_dir": str(DATA),
    }
    if as_json:
        typer.echo(json.dumps(info, indent=2))
    else:
        for k, v in info.items():
            typer.echo(f"{k:18} {v}")


lake_app = typer.Typer(no_args_is_help=True, help="Delta lake and the core SQL.")
app.add_typer(lake_app, name="lake")
metadata_app = typer.Typer(no_args_is_help=True, help="Contracts, catalog, lineage, glossary.")
app.add_typer(metadata_app, name="metadata")


@app.command()
def run(
    max_seconds: float = typer.Option(900, help="Collector time box (0: no collection)."),
    dumps: bool = typer.Option(False, help="Also reload the slice dumps into silver/gold."),
    kafka: bool = typer.Option(False, help="Also send events to Kafka (compose `stream`)."),
) -> None:
    """Collect, roll up, test and export: the job every scheduled publish runs."""
    from babel_lag import pipeline

    pipeline.run(max_seconds, dumps, kafka)


@lake_app.command("rollup")
def lake_rollup(dumps: bool = typer.Option(False, help="Reload staging dumps first.")) -> None:
    """Load landing batches (and optionally dumps) and run the core SQL on DuckDB."""
    from babel_lag import pipeline

    pipeline.ingest_and_rollup(dumps)


@lake_app.command("update-lag")
def lake_update_lag() -> None:
    """Update lag on the slice (daily edit series) -> gold_update_lag (+ Parquet for data-gold)."""
    from babel_lag.rollup.analysis import update_lag
    from babel_lag.telemetry.runlog import Stage

    with Stage("update_lag", "duckdb", "analysis", "rollup_gold_update_lag") as st:
        st.records_out = update_lag()
    typer.echo(f"{st.records_out} languages")


@lake_app.command("import-gold")
def lake_import_gold(src: Path) -> None:
    """Load the backfill's per-language gold (release `data-gold`) into the lake."""
    from babel_lag.lake import delta

    typer.echo(json.dumps(delta.import_gold(src)))


@metadata_app.command("build")
def metadata_build(
    gate: float = typer.Option(95.0, help="Fail below this completeness %."),
) -> None:
    """Write contracts/*.odcs.yaml and metadata/*.json; enforce the completeness gate."""
    from babel_lag.export import meta

    res = meta.build()
    comp = res["completeness"]
    typer.echo(f"completeness {comp['documented_pct']}% ({comp['documented']}/{comp['items']}); "
               f"lineage {res['nodes']} nodes, {res['edges']} edges")  # fmt: skip
    if comp["missing"]:
        typer.echo("undocumented: " + ", ".join(comp["missing"][:20]))
    if comp["documented_pct"] < gate:
        raise typer.Exit(1)


lineage_app = typer.Typer(no_args_is_help=True, help="Marquez and OpenMetadata.")
app.add_typer(lineage_app, name="lineage")
spark_app = typer.Typer(no_args_is_help=True, help="Spark Structured Streaming (compose stream).")
app.add_typer(spark_app, name="spark")


@lineage_app.command("replay")
def lineage_replay() -> None:
    """Re-send data/lineage/events.jsonl to Marquez (OPENLINEAGE_URL)."""
    import orjson

    from babel_lag.lineage.emit import events_path, write

    events = [orjson.loads(x) for x in events_path().read_bytes().splitlines() if x]
    bak = events_path().with_suffix(".jsonl.bak")
    events_path().replace(bak)  # write() appends; keep one copy
    failed = write(events)
    bak.unlink()
    typer.echo(f"{len(events)} events sent, {failed} failed")


@lineage_app.command("openmetadata")
def lineage_openmetadata() -> None:
    """Push datasets, columns, owners, domain, glossary and lineage to OpenMetadata."""
    from babel_lag.lineage.openmetadata import push

    typer.echo(push())


@spark_app.command("stream")
def spark_stream() -> None:
    """Kafka -> Delta bronze, watermarked windows and the core SQL on Spark, in Docker."""
    import subprocess

    from babel_lag.telemetry.runlog import Stage

    pkgs = ",".join([
        "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1",
        "org.apache.spark:spark-avro_2.13:4.0.1",
        "io.delta:delta-spark_2.13:4.0.0",
    ])  # fmt: skip
    cmd = ["docker", "compose", "-f", "compose/docker-compose.yml", "--profile", "stream", "run",
           "--rm", "spark", "/opt/spark/bin/spark-submit", "--driver-memory", "1g",
           "--conf", "spark.jars.ivy=/tmp/.ivy2", "--packages", pkgs,
           "src/babel_lag/stream/spark_stream.py"]  # fmt: skip
    with Stage("spark_stream", "spark", "4.0.1", "rollup_silver_live_events") as st:
        p = subprocess.run(cmd, cwd=ROOT, capture_output=True,
                           encoding="utf-8", errors="replace", check=False)  # fmt: skip
        summary = DATA / "spark" / "summary.json"
        if p.returncode != 0 or not summary.exists():
            raise RuntimeError(p.stderr[-1500:])
        st.detail.update(json.loads(summary.read_text("utf-8")))
        st.records_out = st.detail.get("bronze_rows_this_run")
    typer.echo(summary.read_text("utf-8"))


backfill_app = typer.Typer(no_args_is_help=True, help="Milestone 3 backfill (Actions runners).")
app.add_typer(backfill_app, name="backfill")


@backfill_app.command("plan")
def backfill_plan(done: str = typer.Option("", help="Comma-separated wikis already done.")) -> None:
    """Print the chunk matrix as JSON (largest wikis first, <= ~25 GB of bz2 per chunk)."""
    from babel_lag import backfill

    chunks = backfill.plan({w for w in done.split(",") if w})
    typer.echo(json.dumps([{"id": i, "wikis": ",".join(c)} for i, c in enumerate(chunks)]))


@backfill_app.command("chunk")
def backfill_chunk(wikis: str) -> None:
    """History of the given wikis -> data/backfill/pages_<wiki>.parquet + stats_<wiki>.json."""
    from babel_lag import backfill
    from babel_lag.telemetry.runlog import Stage

    with Stage("backfill_chunk", "duckdb", "backfill", "fetch_history") as st:
        stats = backfill.chunk([w for w in wikis.split(",") if w])
        st.records_out = sum(s["pages"] for s in stats)
        st.bytes_in = sum(s["bytes_in"] for s in stats)
        st.detail.update(wikis=[s["wiki"] for s in stats])


@backfill_app.command("assemble")
def backfill_assemble(days: int = 7) -> None:
    """All-language gold from every pages_<wiki>.parquet + sitelinks + recent pageviews."""
    from babel_lag import backfill
    from babel_lag.telemetry.runlog import Stage

    with Stage("backfill_assemble", "duckdb", "backfill", "rollup_gold_coverage_lag") as st:
        counts = backfill.assemble(days)
        st.records_out = counts.get("coverage_rows")
        st.detail.update(counts)
    typer.echo(json.dumps(counts))


coverage_app = typer.Typer(no_args_is_help=True, help="Time to coverage (docs/ai-design.md).")
app.add_typer(coverage_app, name="coverage")


@coverage_app.command("prepare")
def coverage_prepare(pages: Path) -> None:
    """First eligible article per topic and Wikipedia, from the page facts and the latest links."""
    from babel_lag.coverage.prepare import prepare
    from babel_lag.dumps.fetch import DOWNLOADS, download
    from babel_lag.policy import load_slice

    name = "wikidatawiki-latest-wb_items_per_site.sql.gz"
    dump = DOWNLOADS / "sitelinks-all.sql.gz"
    download(f"{load_slice()['mirrors']['latest']}/wikidatawiki/latest/{name}", dump)
    typer.echo(prepare(pages, dump))


@coverage_app.command("fit")
def coverage_fit() -> None:
    """Choose, backtest and apply the model; writes the gold tables and summary.json."""
    from babel_lag.coverage.fit import fit

    typer.echo(json.dumps(fit()))


themes_app = typer.Typer(no_args_is_help=True, help="Theme gap map (docs/ai-design.md).")
app.add_typer(themes_app, name="themes")


@themes_app.command("prepare")
def themes_prepare(pages: Path, days: int = 7) -> None:
    """Topics with their English descriptions, coverage by language and recent views."""
    from babel_lag.dumps.fetch import DOWNLOADS, download
    from babel_lag.policy import load_slice
    from babel_lag.themes.prepare import prepare

    base, files = load_slice()["mirrors"]["latest"], []
    for wiki, name in (("wikidatawiki", "wb_items_per_site"), ("enwiki", "page_props")):
        files.append(DOWNLOADS / f"{wiki}-{name}.sql.gz")
        download(f"{base}/{wiki}/latest/{wiki}-latest-{name}.sql.gz", files[-1])
    typer.echo(prepare(pages, *files, days))


@themes_app.command("encode")
def themes_encode(k: int) -> None:
    """Vectors of one shard of the distinct descriptions (pinned LaBSE)."""
    from babel_lag.links.retrieve import labse
    from babel_lag.themes import OUT
    from babel_lag.themes.cluster import encode

    typer.echo(encode(k, labse(OUT / "model")))


@themes_app.command("cluster")
def themes_cluster() -> None:
    """Themes, their stability test and the gap map; writes the gold tables and summary.json."""
    from babel_lag.themes.cluster import cluster

    typer.echo(json.dumps(cluster()))


links_app = typer.Typer(no_args_is_help=True, help="Missing-link finder (docs/ai-design.md).")
app.add_typer(links_app, name="links")


@links_app.command("prepare")
def links_prepare(pages: Path, november: Path) -> None:
    """Queries, pool and lag inputs from the page facts, the frozen links and the latest dump."""
    from babel_lag.dumps.fetch import DOWNLOADS, download
    from babel_lag.links.prepare import prepare
    from babel_lag.policy import load_slice

    name = "wikidatawiki-latest-wb_items_per_site.sql.gz"
    dump = DOWNLOADS / "sitelinks-all.sql.gz"
    download(f"{load_slice()['mirrors']['latest']}/wikidatawiki/latest/{name}", dump)
    typer.echo(prepare(pages, november, dump))


@links_app.command("truth")
def links_truth() -> None:
    """Answers known from outside: Content Translation sources and links added since."""
    from babel_lag.links.truth import collect

    typer.echo(collect())


@links_app.command("queries")
def links_queries() -> None:
    """Encode the article titles once, for every shard."""
    from babel_lag.links import OUT, retrieve

    typer.echo(retrieve.encode_queries(retrieve.labse(OUT / "model")))


@links_app.command("shard")
def links_shard(k: int) -> None:
    """Candidates from one shard of the pool."""
    from babel_lag.links import OUT, retrieve

    typer.echo(retrieve.shard(k, retrieve.labse(OUT / "model")))


@links_app.command("decide")
def links_decide() -> None:
    """Score, test and accept candidates; writes the three gold_link tables."""
    from babel_lag.links.decide import decide

    typer.echo(decide())


@app.command()
def report() -> None:
    """Weekly Babel report: LLM prose over exported numbers, validated (local model, then Groq)."""
    from babel_lag.narrate.report import write

    doc = write()
    typer.echo("report written" if doc else "no report written")
    if not doc:
        raise typer.Exit(1)


def _du(p: Path) -> int:
    return sum(f.stat().st_size for f in p.rglob("*") if f.is_file()) if p.exists() else 0


@app.command()
def clean(
    yes: bool = typer.Option(False, "--yes", help="Delete for real (owner only)."),
) -> None:
    """Project-end cleanup: data/, this project's Compose volumes and images, and .venv.

    Dry run by default: lists what would go and its size. `--yes` deletes data/ and runs
    `docker compose down -v --rmi all` for every profile; .venv is in use by this command, so it
    prints the line to remove it afterwards."""
    import subprocess

    compose = ["docker", "compose", "-f", "compose/docker-compose.yml", "--profile", "*"]
    for name in ("data", ".venv"):
        typer.echo(f"{name + '/':10} {_du(ROOT / name) / 1e9:6.2f} GB")
    docker = shutil.which("docker") is not None
    if docker:

        def out(cmd: list[str]) -> list[str]:
            p = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, check=False)
            return p.stdout.split() if p.returncode == 0 else []

        vols = out(["docker", "volume", "ls", "-q", "--filter",
                    "label=com.docker.compose.project=babel-lag"])  # fmt: skip
        imgs = sorted(set(out([*compose, "config", "--images"])))
        typer.echo(f"volumes    {', '.join(vols) or '-'}")
        typer.echo(f"images     {', '.join(imgs) or '-'} (only if present locally)")
    else:
        typer.echo("docker     not found (nothing to remove there)")
    if not yes:
        typer.echo("dry run: nothing deleted. The owner runs `babel clean --yes` to delete.")
        return
    shutil.rmtree(DATA, ignore_errors=True)
    if docker:
        subprocess.run([*compose, "down", "-v", "--rmi", "all"], cwd=ROOT, check=False)
    typer.echo("deleted data/ and the Compose stack. Remove .venv with: "
               "Remove-Item -Recurse -Force .venv  (or rm -rf .venv)")  # fmt: skip


def main() -> None:  # pragma: no cover
    app()


if __name__ == "__main__":  # pragma: no cover
    app()
