from __future__ import annotations

import json
from argparse import Namespace
from pathlib import Path

import bioflow.cli as cli
import bioflow.project_batch as project_batch
from bioflow.config import ConfigError, load_project_config, merge_project_sample_defaults


def test_load_project_config_accepts_wrapped_project_section(tmp_path: Path) -> None:
    config_path = tmp_path / "project.yml"
    config_path.write_text(
        "\n".join(
            [
                "project:",
                "  outdir: runs/project-001",
                "  continue_on_error: true",
                "  report_title: Demo",
                "  profile: workstation",
                "  threads: 8",
                "  memory: 16G",
                "  backend: conda",
                "  conda_env: bioflow-env",
                "  samples:",
                "    - sample_id: sample-qc",
                "      workflow: qc",
                "      input: reads.fastq",
                "    - sample_id: sample-search",
                "      workflow: search",
                "      db: ref.fa",
                "      query: query.fa",
            ]
        ),
        encoding="utf-8",
    )

    config = load_project_config(config_path)

    assert config["outdir"] == "runs/project-001"
    assert config["continue_on_error"] is True
    assert config["report_title"] == "Demo"
    assert config["profile"] == "workstation"
    assert config["threads"] == 8
    assert config["memory"] == "16G"
    assert config["backend"] == "conda"
    assert config["conda_env"] == "bioflow-env"
    assert len(config["samples"]) == 2


def test_load_project_config_rejects_duplicate_sample_id(tmp_path: Path) -> None:
    config_path = tmp_path / "project.yml"
    config_path.write_text(
        "\n".join(
            [
                "samples:",
                "  - sample_id: dup",
                "    workflow: qc",
                "    input: reads.fastq",
                "  - sample_id: dup",
                "    workflow: search",
                "    db: ref.fa",
                "    query: query.fa",
            ]
        ),
        encoding="utf-8",
    )

    try:
        load_project_config(config_path)
    except ConfigError as exc:
        assert "Duplicate sample_id" in str(exc)
    else:
        raise AssertionError("expected ConfigError")


def test_load_project_config_rejects_mixed_single_and_paired_inputs(tmp_path: Path) -> None:
    config_path = tmp_path / "project.yml"
    config_path.write_text(
        "\n".join(
            [
                "samples:",
                "  - sample_id: mixed",
                "    workflow: qc",
                "    input: reads.fastq",
                "    input_r1: reads_1.fastq",
                "    input_r2: reads_2.fastq",
            ]
        ),
        encoding="utf-8",
    )

    try:
        load_project_config(config_path)
    except ConfigError as exc:
        assert "cannot mix" in str(exc)
    else:
        raise AssertionError("expected ConfigError")


def test_load_project_config_rejects_missing_align_ref(tmp_path: Path) -> None:
    config_path = tmp_path / "project.yml"
    config_path.write_text(
        "\n".join(
            [
                "samples:",
                "  - sample_id: no-ref",
                "    workflow: align",
                "    input: reads.fastq",
            ]
        ),
        encoding="utf-8",
    )

    try:
        load_project_config(config_path)
    except ConfigError as exc:
        assert "requires non-empty ref" in str(exc)
    else:
        raise AssertionError("expected ConfigError")


def test_load_project_config_rejects_container_backend_without_image(tmp_path: Path) -> None:
    config_path = tmp_path / "project.yml"
    config_path.write_text(
        "\n".join(
            [
                "project:",
                "  backend: container",
                "  samples:",
                "    - sample_id: sample-search",
                "      workflow: search",
                "      db: ref.fa",
                "      query: query.fa",
            ]
        ),
        encoding="utf-8",
    )

    try:
        load_project_config(config_path)
    except ConfigError as exc:
        assert "requires 'container_image'" in str(exc)
    else:
        raise AssertionError("expected ConfigError")


def test_load_project_config_rejects_sample_schema_type_error(tmp_path: Path) -> None:
    config_path = tmp_path / "project.yml"
    config_path.write_text(
        "\n".join(
            [
                "samples:",
                "  - sample_id: bad-search",
                "    workflow: search",
                "    db: ref.fa",
                "    query: query.fa",
                "    top: five",
            ]
        ),
        encoding="utf-8",
    )

    try:
        load_project_config(config_path)
    except ConfigError as exc:
        assert "'top' must be an integer" in str(exc)
    else:
        raise AssertionError("expected ConfigError")


def test_run_project_batch_writes_summary_and_report(tmp_path: Path, monkeypatch) -> None:
    project_root = tmp_path / "runs" / "project-001"
    config_path = tmp_path / "project.yml"
    config_path.write_text("samples: []\n", encoding="utf-8")
    project_config = {
        "outdir": str(project_root),
        "continue_on_error": False,
        "report_title": "Demo Project",
        "profile": "workstation",
        "threads": 4,
        "memory": "8G",
        "queue": "short",
        "time_limit": "02:00:00",
        "backend": "conda",
        "conda_env": "bioflow-env",
        "container_image": None,
        "samples": [
            {"sample_id": "sample-qc", "workflow": "qc", "input": "reads.fastq"},
            {"sample_id": "sample-search", "workflow": "search", "db": "ref.fa", "query": "query.fa"},
        ],
    }

    def fake_qc(_input: Path | None, **kwargs: object) -> bool:
        outdir = kwargs["outdir"]
        outdir.mkdir(parents=True, exist_ok=True)
        (outdir / "metadata.json").write_text(
            json.dumps(
                {
                    "workflow": "qc",
                    "status": "success",
                    "started_at": "2026-05-21T00:00:00Z",
                    "outputs": {"trimmed": str(outdir / "results" / "reads.trimmed.fastq")},
                    "stats": {"reads": 4, "trimmed_reads": 4},
                }
            ),
            encoding="utf-8",
        )
        return True

    def fake_search(_db: Path, _query: Path, **kwargs: object) -> dict[str, object]:
        outdir = kwargs["outdir"]
        outdir.mkdir(parents=True, exist_ok=True)
        (outdir / "metadata.json").write_text(
            json.dumps(
                {
                    "workflow": "search",
                    "status": "success",
                    "started_at": "2026-05-21T00:01:00Z",
                    "outputs": {"tsv": str(outdir / "results" / "hits.tsv")},
                    "summary": {"hit_count": 1, "best_hit": {"subject_id": "refA"}},
                }
            ),
            encoding="utf-8",
        )
        return {"status": "success"}

    def fake_report(input_path: Path, output_path: Path, title: str | None = None) -> Path:
        output_path.write_text(f"{input_path.name}|{title}", encoding="utf-8")
        return output_path

    monkeypatch.setattr(project_batch, "run_qc_pipeline", fake_qc)
    monkeypatch.setattr(project_batch, "run_blast_search", fake_search)
    monkeypatch.setattr(project_batch, "generate_report", fake_report)

    result = project_batch.run_project_batch(
        config_path=config_path,
        project_config=project_config,
        quiet=True,
    )

    assert result["status"] == "success"
    assert result["planned_sample_count"] == 2
    assert result["sample_count"] == 2
    assert Path(result["summary"]).exists()
    assert Path(result["summary_json"]).exists()
    assert Path(result["summary_tsv"]).exists()
    assert Path(result["report"]).exists()
    assert Path(result["report"]).read_text(encoding="utf-8") == "project-001|Demo Project"

    summary = json.loads(Path(result["summary"]).read_text(encoding="utf-8"))
    assert summary["status"] == "success"
    assert summary["planned_sample_count"] == 2
    assert summary["report"] == result["report"]
    assert summary["summary_json"] == result["summary_json"]
    assert summary["summary_tsv"] == result["summary_tsv"]
    assert [sample["workflow"] for sample in summary["samples"]] == ["qc", "search"]

    aggregate = json.loads(Path(result["summary_json"]).read_text(encoding="utf-8"))
    assert aggregate["schema_version"] == "bioflow.summary.v1"
    assert aggregate["project"]["planned_sample_count"] == 2
    assert aggregate["workflow_counts"] == {"qc": 1, "search": 1}
    assert aggregate["runs"][0]["metrics"]["trimmed_reads"] == 4
    assert aggregate["runs"][1]["metrics"]["hit_count"] == 1
    assert "\tqc\tsuccess\t" in Path(result["summary_tsv"]).read_text(encoding="utf-8")


def test_run_project_batch_passes_execution_to_workflows(tmp_path: Path, monkeypatch) -> None:
    config_path = tmp_path / "project.yml"
    project_root = tmp_path / "runs" / "project-execution"
    project_config = {
        "outdir": str(project_root),
        "continue_on_error": False,
        "report_title": None,
        "profile": "workstation",
        "threads": 8,
        "memory": "16G",
        "queue": "short",
        "time_limit": "04:00:00",
        "backend": "conda",
        "conda_env": "bioflow-env",
        "container_image": None,
        "samples": [
            {"sample_id": "sample-qc", "workflow": "qc", "input": "reads.fastq"},
        ],
    }
    seen_execution: dict[str, object] = {}

    def fake_qc(_input: Path | None, **kwargs: object) -> bool:
        seen_execution.update(kwargs["execution"])
        outdir = kwargs["outdir"]
        outdir.mkdir(parents=True, exist_ok=True)
        (outdir / "metadata.json").write_text(
            json.dumps({"workflow": "qc", "status": "success", "started_at": "2026-05-21T00:00:00Z", "outputs": {}}),
            encoding="utf-8",
        )
        return True

    monkeypatch.setattr(project_batch, "run_qc_pipeline", fake_qc)
    monkeypatch.setattr(project_batch, "generate_report", lambda input_path, output_path, title=None: output_path)

    result = project_batch.run_project_batch(
        config_path=config_path,
        project_config=project_config,
        quiet=True,
    )

    assert result["status"] == "success"
    assert seen_execution["backend"] == "conda"
    assert seen_execution["conda_env"] == "bioflow-env"
    assert seen_execution["resources"]["threads"] == 8
    assert seen_execution["source"] == "project_config"


def test_run_project_batch_continue_on_error_keeps_running(tmp_path: Path, monkeypatch) -> None:
    config_path = tmp_path / "project.yml"
    project_root = tmp_path / "runs" / "project-continue"
    project_config = {
        "outdir": str(project_root),
        "continue_on_error": True,
        "report_title": None,
        "profile": "workstation",
        "threads": 2,
        "memory": "4G",
        "queue": None,
        "time_limit": None,
        "backend": "system",
        "conda_env": None,
        "container_image": None,
        "samples": [
            {"sample_id": "sample-qc", "workflow": "qc", "input": "reads.fastq"},
            {"sample_id": "sample-align", "workflow": "align", "ref": "ref.fa", "input": "reads.fastq"},
        ],
    }
    calls: list[str] = []

    def fake_qc(_input: Path | None, **kwargs: object) -> bool:
        outdir = kwargs["outdir"]
        calls.append(outdir.name)
        outdir.mkdir(parents=True, exist_ok=True)
        (outdir / "metadata.json").write_text(
            json.dumps(
                {
                    "workflow": "qc",
                    "status": "failed",
                    "started_at": "2026-05-21T00:00:00Z",
                    "failure_summary": "qc failed",
                    "outputs": {},
                }
            ),
            encoding="utf-8",
        )
        return False

    def fake_align(_ref: Path, _input: Path | None, **kwargs: object) -> dict[str, object]:
        outdir = kwargs["outdir"]
        calls.append(outdir.name)
        outdir.mkdir(parents=True, exist_ok=True)
        (outdir / "metadata.json").write_text(
            json.dumps(
                {
                    "workflow": "align",
                    "status": "success",
                    "started_at": "2026-05-21T00:01:00Z",
                    "outputs": {"bam": str(outdir / "results" / "reads.sorted.bam")},
                }
            ),
            encoding="utf-8",
        )
        return {"mapped": 1}

    def fake_report(_input_path: Path, output_path: Path, title: str | None = None) -> Path:
        output_path.write_text(title or "", encoding="utf-8")
        return output_path

    monkeypatch.setattr(project_batch, "run_qc_pipeline", fake_qc)
    monkeypatch.setattr(project_batch, "run_alignment_pipeline", fake_align)
    monkeypatch.setattr(project_batch, "generate_report", fake_report)

    result = project_batch.run_project_batch(
        config_path=config_path,
        project_config=project_config,
        quiet=True,
    )

    assert result["status"] == "partial_failed"
    assert result["continue_on_error"] is True
    assert result["failed_count"] == 1
    assert result["success_count"] == 1
    assert len(result["samples"]) == 2
    assert calls == ["001-sample-qc-qc", "002-sample-align-align"]


def test_merge_project_sample_defaults_inherits_execution_values() -> None:
    project_config = {
        "profile": "workstation",
        "threads": 8,
        "memory": "16G",
        "queue": "short",
        "time_limit": "04:00:00",
        "backend": "container",
        "conda_env": None,
        "container_image": "ghcr.io/demo/bioflow:latest",
    }
    sample = {"sample_id": "sample-qc", "workflow": "qc", "input": "reads.fastq"}

    merged = merge_project_sample_defaults(project_config, sample)

    assert merged["profile"] == "workstation"
    assert merged["threads"] == 8
    assert merged["memory"] == "16G"
    assert merged["queue"] == "short"
    assert merged["time_limit"] == "04:00:00"
    assert merged["backend"] == "container"
    assert merged["container_image"] == "ghcr.io/demo/bioflow:latest"


def test_cmd_project_json_outputs_payload(tmp_path: Path, monkeypatch, capsys) -> None:
    config_path = tmp_path / "project.yml"
    config_path.write_text("samples: []\n", encoding="utf-8")
    project_root = tmp_path / "runs" / "project-001"

    monkeypatch.setattr(
        cli,
        "load_project_config",
        lambda _path: {
            "outdir": None,
            "continue_on_error": False,
            "report_title": None,
            "samples": [{"sample_id": "sample-qc", "workflow": "qc", "input": "reads.fastq"}],
        },
    )
    monkeypatch.setattr(
        cli,
        "run_project_batch",
        lambda **kwargs: {
            "status": "success",
            "project_root": str(project_root),
            "config": str(config_path),
            "summary": str(project_root / "project_summary.json"),
            "report": str(project_root / "project_report.html"),
            "sample_count": 1,
            "planned_sample_count": 1,
            "success_count": 1,
            "failed_count": 0,
            "continue_on_error": False,
            "samples": [],
        },
    )

    exit_code = cli.cmd_project(
        Namespace(
            quiet=False,
            json=True,
            config=str(config_path),
            outdir=None,
            continue_on_error=False,
            profile=None,
            threads=None,
            memory=None,
            queue=None,
            time_limit=None,
            backend=None,
            conda_env=None,
            container_image=None,
        )
    )

    assert exit_code == cli.EXIT_SUCCESS
    payload = json.loads(capsys.readouterr().out)
    assert payload["project_root"] == str(project_root)
    assert payload["planned_sample_count"] == 1


def test_cmd_project_returns_runtime_error_when_failure_stops_batch(tmp_path: Path, monkeypatch) -> None:
    config_path = tmp_path / "project.yml"
    config_path.write_text("samples: []\n", encoding="utf-8")

    monkeypatch.setattr(
        cli,
        "load_project_config",
        lambda _path: {
            "outdir": None,
            "continue_on_error": False,
            "report_title": None,
            "samples": [{"sample_id": "sample-qc", "workflow": "qc", "input": "reads.fastq"}],
        },
    )
    monkeypatch.setattr(
        cli,
        "run_project_batch",
        lambda **kwargs: {
            "status": "failed",
            "project_root": str(tmp_path / "runs" / "project-stop"),
            "config": str(config_path),
            "summary": str(tmp_path / "runs" / "project-stop" / "project_summary.json"),
            "report": "",
            "sample_count": 1,
            "planned_sample_count": 1,
            "success_count": 0,
            "failed_count": 1,
            "continue_on_error": False,
            "samples": [],
        },
    )

    exit_code = cli.cmd_project(
        Namespace(
            quiet=True,
            json=False,
            config=str(config_path),
            outdir=None,
            continue_on_error=False,
            profile=None,
            threads=None,
            memory=None,
            queue=None,
            time_limit=None,
            backend=None,
            conda_env=None,
            container_image=None,
        )
    )

    assert exit_code == cli.EXIT_RUNTIME_ERROR


def test_cmd_project_overrides_execution_defaults_from_cli(tmp_path: Path, monkeypatch) -> None:
    config_path = tmp_path / "project.yml"
    config_path.write_text("samples: []\n", encoding="utf-8")
    captured: dict[str, object] = {}

    monkeypatch.setattr(
        cli,
        "load_project_config",
        lambda _path: {
            "outdir": None,
            "continue_on_error": False,
            "report_title": None,
            "profile": "local",
            "threads": 1,
            "memory": None,
            "queue": None,
            "time_limit": None,
            "samples": [{"sample_id": "sample-qc", "workflow": "qc", "input": "reads.fastq"}],
        },
    )

    def fake_run_project_batch(**kwargs: object) -> dict[str, object]:
        captured.update(kwargs["project_config"])
        return {
            "status": "success",
            "project_root": str(tmp_path / "runs" / "project-override"),
            "config": str(config_path),
            "summary": str(tmp_path / "runs" / "project-override" / "project_summary.json"),
            "report": "",
            "sample_count": 1,
            "planned_sample_count": 1,
            "success_count": 1,
            "failed_count": 0,
            "continue_on_error": True,
            "samples": [],
        }

    monkeypatch.setattr(cli, "run_project_batch", fake_run_project_batch)

    exit_code = cli.cmd_project(
        Namespace(
            quiet=True,
            json=False,
            config=str(config_path),
            outdir=None,
            continue_on_error=True,
            profile="workstation",
            threads=8,
            memory="16G",
            queue="short",
            time_limit="04:00:00",
            backend="conda",
            conda_env="bioflow-env",
            container_image=None,
        )
    )

    assert exit_code == cli.EXIT_SUCCESS
    assert captured["continue_on_error"] is True
    assert captured["profile"] == "workstation"
    assert captured["threads"] == 8
    assert captured["memory"] == "16G"
    assert captured["queue"] == "short"
    assert captured["time_limit"] == "04:00:00"
    assert captured["backend"] == "conda"
    assert captured["conda_env"] == "bioflow-env"


def test_run_project_batch_parses_each_run_metadata_once(tmp_path: Path, monkeypatch) -> None:
    project_root = tmp_path / "runs" / "project-001"
    config_path = tmp_path / "project.yml"
    config_path.write_text("samples: []\n", encoding="utf-8")
    project_config = {
        "outdir": str(project_root),
        "continue_on_error": False,
        "report_title": "Demo",
        "profile": "workstation",
        "threads": 1,
        "memory": "1G",
        "queue": "short",
        "time_limit": "01:00:00",
        "backend": "system",
        "conda_env": None,
        "container_image": None,
        "samples": [{"sample_id": f"s{i}", "workflow": "qc", "input": "reads.fastq"} for i in range(4)],
    }

    def fake_qc(_input: Path | None, **kwargs: object) -> bool:
        outdir = kwargs["outdir"]
        outdir.mkdir(parents=True, exist_ok=True)
        (outdir / "metadata.json").write_text(
            json.dumps({"workflow": "qc", "status": "success", "started_at": "2026-05-21T00:00:00Z"}),
            encoding="utf-8",
        )
        return True

    monkeypatch.setattr(project_batch, "run_qc_pipeline", fake_qc)
    project_batch.run_project_batch(config_path=config_path, project_config=project_config, quiet=True)

    reads: list[str] = []
    original = Path.read_text

    def counting(self: Path, *args, **kwargs):
        if self.name == "metadata.json":
            reads.append(str(self))
        return original(self, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", counting)
    result = project_batch.run_project_batch(config_path=config_path, project_config=project_config, quiet=True)
    assert Path(result["report"]).is_file()
    assert Path(result["summary_json"]).is_file()
    metadata_reads = [path for path in reads if "project-001" in path]
    # Two reads per run in total: the batch's own per-sample status read, plus ONE shared
    # parse for the HTML report and the aggregate summary (previously two separate parses).
    assert len(metadata_reads) == 8
    assert all(metadata_reads.count(path) == 2 for path in set(metadata_reads))
